//! Downloads by CID, on two listeners. No authentication: artifacts are
//! public.
//!
//! - The public listener (`[public]`), behind the platform's
//!   HTTP proxy for the shared download domain: `GET` and `HEAD
//!   /{cid}/{name}`, a blob saved as `name`'s last segment or a
//!   collection's member named `name`, and `/{cid}/`, a collection's file
//!   list. Anything else is 404.
//! - The node's own listener, behind its own proxy name,
//!   serves the same downloads.
//!
//! On the public listener only, a miss this node has no source for, or
//! whose fill found none, is `302` to the same path on the proxy name of a
//! node whose backing store holds the CID
//! ([`fill::redirect`]). Before a fill this is decided from what the node
//! has cached alone ([`fill::redirect_cached`]). The own listener never
//! redirects, so a redirect never loops.
//!
//! A CID whose upload is staged and not yet imported is 503
//! `filling` with `Retry-After` on both, before any fill or redirect: no
//! other node holds it yet.
//!
//! A single `Range` is served. A miss joins or starts the CID's fill
//! ([`fill::start`]) and streams the bytes the store verified while the
//! fill runs: its headers wait at most [`FIRST_BYTE_WAIT`] for the size
//! and the chunk group of the first byte sent, or the answer is 503
//! `filling` with `Retry-After`. A `HEAD` of a miss never starts a fill:
//! it joins a running one, or takes a blob's size from the backend; a
//! collection the backend knows is then 503 `filling`. A body that finds
//! nothing new verified for [`STALL`], or whose fill failed, ends short of
//! its length. Only verified bytes are ever sent: the store keeps a chunk
//! group once it matches the CID's BLAKE3 tree. The listener logs no
//! address, path or header; an hourly line counts what it served
//! ([`Counters`]).
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, Uri, header};
use axum::response::{IntoResponse as _, Response};
use bytes::{Bytes, BytesMut};
use futures_util::{Stream, StreamExt as _};
use ghostrack_artifact_wire::{Kind, Peer, parse_cid};
use iroh_blobs::api::TempTag;
use iroh_blobs::api::proto::{Bitfield, BlobStatus, ExportRangesItem};
use iroh_blobs::protocol::ChunkRanges;
use iroh_blobs::{Hash, HashAndFormat};
use tokio::sync::{OwnedSemaphorePermit, mpsc};
use tokio::time::Instant;

use super::Node;
use super::fill::{self, FillError, Flight, Progress};
use super::local::ReadGuard;
use super::upload::refusal;

/// The most a response's headers wait for a fill: the proxy before the
/// node waits 10 s without a byte, upstream `rad-artifact` 10 s for
/// headers.
pub const FIRST_BYTE_WAIT: Duration = Duration::from_secs(8);
/// A body that finds nothing new verified for this long ends.
pub const STALL: Duration = Duration::from_secs(30);
/// What a `503 filling` asks the client to wait.
const RETRY_AFTER: &str = "5";
/// The most bytes of one body frame.
const FRAME: usize = 64 * 1024;
/// The most bytes read from the store at once.
const SLICE: u64 = 1 << 20;
/// How often a wait looks at the store again, beside its updates.
const LOOK_AGAIN: Duration = Duration::from_millis(250);
/// iroh's chunk, the unit of a blob's bitfield.
const CHUNK: u64 = 1024;
const IMMUTABLE: &str = "public, max-age=31536000, immutable";

/// What the downloads did since the last hourly line: no CID, path or
/// address.
#[derive(Debug, Default)]
pub struct Counters {
    /// 200 and 206 answers.
    pub responses: AtomicU64,
    /// Body bytes sent.
    pub bytes: AtomicU64,
    /// Bodies that streamed from a running fill.
    pub streamed_misses: AtomicU64,
    /// Bodies that ended before their length: a client gone, the proxy's
    /// close, or a fill that failed or stalled.
    pub cut_short: AtomicU64,
    /// 503 answers.
    pub busy: AtomicU64,
    /// 404 answers.
    pub not_found: AtomicU64,
    /// 302 answers to a node that can fill the CID.
    pub redirected: AtomicU64,
}

impl Counters {
    fn add(counter: &AtomicU64, value: u64) {
        counter.fetch_add(value, Ordering::Relaxed);
    }

    /// Log the counts and start again.
    pub fn log_hour(&self) {
        let take = |counter: &AtomicU64| counter.swap(0, Ordering::Relaxed);
        tracing::info!(
            responses = take(&self.responses),
            bytes = take(&self.bytes),
            streamed_misses = take(&self.streamed_misses),
            cut_short = take(&self.cut_short),
            busy = take(&self.busy),
            not_found = take(&self.not_found),
            redirected = take(&self.redirected),
            "artifact downloads in the last hour"
        );
    }

    fn count(&self, response: &Response) {
        match response.status() {
            StatusCode::OK | StatusCode::PARTIAL_CONTENT => Self::add(&self.responses, 1),
            StatusCode::NOT_FOUND => Self::add(&self.not_found, 1),
            StatusCode::SERVICE_UNAVAILABLE => Self::add(&self.busy, 1),
            StatusCode::FOUND => Self::add(&self.redirected, 1),
            _ => {}
        }
    }
}

/// A `Range` that cannot be served.
#[derive(Debug, PartialEq, Eq)]
pub struct Unsatisfiable;

/// The byte range a `Range` header asks for within `size`: none for the
/// whole.
///
/// # Errors
/// A range that cannot be served: several, outside the blob, or malformed.
pub fn range(headers: &HeaderMap, size: u64) -> Result<Option<(u64, u64)>, Unsatisfiable> {
    let Some(value) = headers.get(header::RANGE) else {
        return Ok(None);
    };
    let text = value.to_str().map_err(|_| Unsatisfiable)?;
    let spec = text.strip_prefix("bytes=").ok_or(Unsatisfiable)?;
    if spec.contains(',') {
        return Err(Unsatisfiable);
    }
    let (start, end) = spec.split_once('-').ok_or(Unsatisfiable)?;
    let (start, end) = match (start.trim(), end.trim()) {
        ("", suffix) => {
            let suffix: u64 = suffix.parse().map_err(|_| Unsatisfiable)?;
            if suffix == 0 || size == 0 {
                return Err(Unsatisfiable);
            }
            (size.saturating_sub(suffix), size - 1)
        }
        (start, "") => (
            start.parse().map_err(|_| Unsatisfiable)?,
            size.saturating_sub(1),
        ),
        (start, end) => {
            let start: u64 = start.parse().map_err(|_| Unsatisfiable)?;
            let end: u64 = end.parse().map_err(|_| Unsatisfiable)?;
            (start, end.min(size.saturating_sub(1)))
        }
    };
    if start >= size || end < start {
        return Err(Unsatisfiable);
    }
    Ok(Some((start, end)))
}

/// A URL path's percent-decoding as UTF-8, or none for a malformed escape
/// or bytes that are not UTF-8.
pub fn decode_path(path: &str) -> Option<String> {
    let bytes = path.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            let hex = path.get(index + 1..index + 3)?;
            if !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                return None;
            }
            decoded.push(u8::from_str_radix(hex, 16).ok()?);
            index += 3;
        } else {
            decoded.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(decoded).ok()
}

/// The name a download is saved as: the path's last non-empty segment.
fn file_name(path: &str) -> Option<&str> {
    path.rsplit('/').find(|segment| !segment.is_empty())
}

/// `Content-Disposition: attachment` for `name` (RFC 6266 and 8187): an
/// ASCII `filename` with anything else as `_`, and the name itself in
/// `filename*`, percent-encoded.
pub fn content_disposition(name: &str) -> String {
    use std::fmt::Write as _;
    let fallback: String = name
        .chars()
        .map(|c| {
            if c.is_ascii() && !c.is_ascii_control() && c != '"' && c != '\\' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let mut encoded = String::with_capacity(name.len());
    for byte in name.bytes() {
        if byte.is_ascii_alphanumeric()
            || matches!(
                byte,
                b'!' | b'#' | b'$' | b'&' | b'+' | b'-' | b'.' | b'^' | b'_' | b'`' | b'|' | b'~'
            )
        {
            encoded.push(char::from(byte));
        } else {
            let _ = write!(encoded, "%{byte:02X}");
        }
    }
    format!("attachment; filename=\"{fallback}\"; filename*=UTF-8''{encoded}")
}

/// A collection's file list: the short CID, then each member's name as a
/// link and its size, or no size while it is not known yet.
pub fn list_page(cid: &str, members: &[(String, Option<u64>)]) -> String {
    let short = cid.get(..ghostrack_artifact_wire::SHORT_CID).unwrap_or(cid);
    maud::html! {
        (maud::DOCTYPE)
        html lang="en" {
            head {
                meta charset="utf-8";
                meta name="viewport" content="width=device-width, initial-scale=1";
                title { (short) }
                style {
                    ":root{color-scheme:light dark}\
                     body{margin:0 auto;max-width:60rem;padding:1rem;font:1rem/1.5 system-ui,sans-serif;background:#fff;color:#1f1f1f}\
                     a{color:#0b57d0}\
                     @media (prefers-color-scheme:dark){body{background:#121212;color:#e3e3e3}a{color:#8ab4f8}}\
                     h1{margin:0 0 1rem;font:600 1.25rem/1.4 ui-monospace,monospace}\
                     table{border-collapse:collapse;width:100%}\
                     td{padding:.25rem .5rem;vertical-align:middle}\
                     td:first-child{padding-left:0;overflow-wrap:anywhere}\
                     td:last-child{padding-right:0;text-align:right;white-space:nowrap;font-variant-numeric:tabular-nums}"
                }
            }
            body {
                h1 { (short) }
                table {
                    tbody {
                        @for (name, bytes) in members {
                            tr {
                                td { a href={ "./" (ghostrack_artifact_wire::url_path(name)) } { (name) } }
                                td {
                                    @if let Some(bytes) = bytes {
                                        (ghostrack_artifact_wire::size(i64::try_from(*bytes).unwrap_or(i64::MAX)))
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    .into_string()
}

/// An answer that no cache keeps.
fn uncached(mut response: Response) -> Response {
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

fn not_found() -> Response {
    uncached(refusal(StatusCode::NOT_FOUND, "not_found"))
}

fn unavailable(code: &str) -> Response {
    uncached(refusal(StatusCode::SERVICE_UNAVAILABLE, code))
}

/// `503 filling`: the fill goes on; the client asks again.
fn filling() -> Response {
    let mut response = unavailable("filling");
    response
        .headers_mut()
        .insert(header::RETRY_AFTER, HeaderValue::from_static(RETRY_AFTER));
    response
}

fn fill_refusal(error: FillError) -> Response {
    match error {
        FillError::NotAdmitted => not_found(),
        FillError::Full => uncached(refusal(
            StatusCode::INSUFFICIENT_STORAGE,
            "insufficient_storage",
        )),
        FillError::Busy => unavailable("busy"),
        FillError::Unavailable => unavailable("unavailable"),
    }
}

/// A fill a request waited on, or a `HEAD`'s lookup, that ended badly:
/// redirected when it found no source and a node elsewhere can fill the
/// CID, else its refusal.
async fn fill_failed(
    node: &Node,
    cid: &str,
    error: FillError,
    redirect: Option<&str>,
    deadline: Instant,
) -> Response {
    if error == FillError::Unavailable
        && let Some(response) = redirected(node, cid, true, redirect, deadline).await
    {
        return response;
    }
    fill_refusal(error)
}

/// A running fill that verified nothing of what the request asks by the
/// first-byte deadline: `302` to a node whose store holds the CID, when
/// one is online in the cached lists, else `503 filling`. A local holder
/// whose iroh port does not answer keeps a fill dialling it longer than
/// the deadline, so the client goes elsewhere rather than retry here.
async fn still_filling(
    node: &Node,
    cid: &str,
    redirect: Option<&str>,
    deadline: Instant,
) -> Response {
    // The deadline has passed: only the cached object and peers are read.
    redirected(node, cid, true, redirect, deadline)
        .await
        .unwrap_or_else(filling)
}

/// `302` to a node that can fill the CID ([`fill::redirect`]), when the
/// request may be redirected (`redirect`, its raw path).
async fn redirected(
    node: &Node,
    cid: &str,
    failed: bool,
    redirect: Option<&str>,
    deadline: Instant,
) -> Option<Response> {
    let path = redirect?;
    let peer = fill::redirect(node, cid, failed, deadline).await?;
    redirect_to(&peer, path)
}

/// Where a redirect to a node's own proxy name goes: its origin and the
/// request's raw path.
pub fn location(origin: &str, path: &str) -> String {
    format!("{}{path}", origin.trim_end_matches('/'))
}

/// `302` to the same path on `peer`'s proxy name, never cached: the next
/// request goes to the nearest node again. None for a location that is no
/// header value, such as a path with raw non-ASCII bytes (clients
/// percent-encode them): that request is not redirected.
fn redirect_to(peer: &Peer, path: &str) -> Option<Response> {
    let location = HeaderValue::from_str(&location(&peer.origin, path)).ok()?;
    let mut response = uncached(StatusCode::FOUND.into_response());
    response.headers_mut().insert(header::LOCATION, location);
    Some(response)
}

/// The public listener's routes: `GET /healthz`, and `GET` or `HEAD` of
/// `/{cid}/{name}` and `/{cid}/`. Anything else is 404, a query string
/// included.
pub fn public_router(node: Arc<Node>) -> axum::Router {
    axum::Router::new()
        .route("/healthz", axum::routing::get(|| async { "ok" }))
        .fallback(public)
        .with_state(node)
}

/// The public listener's downloads: a miss no source here can fill is
/// redirected.
async fn public(
    State(node): State<Arc<Node>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let response = public_answer(&node, &method, &uri, &headers, true).await;
    node.downloads.count(&response);
    response
}

/// The same downloads on the node's own listener, where a redirect lands:
/// never redirected, so no redirect loops.
pub async fn named(
    State(node): State<Arc<Node>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let response = public_answer(&node, &method, &uri, &headers, false).await;
    node.downloads.count(&response);
    response
}

async fn public_answer(
    node: &Arc<Node>,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    redirect: bool,
) -> Response {
    if !matches!(*method, Method::GET | Method::HEAD) || uri.query().is_some() {
        return not_found();
    }
    let Some((cid, path)) = uri
        .path()
        .strip_prefix('/')
        .and_then(|path| path.split_once('/'))
    else {
        return not_found();
    };
    let Some((kind, _)) = parse_cid(cid) else {
        return not_found();
    };
    let Some(path) = decode_path(path) else {
        return not_found();
    };
    let what = match (kind, path.is_empty()) {
        (Kind::Blob, true) => return not_found(),
        (Kind::Blob, false) => match file_name(&path) {
            Some(name) => What::Blob(Some(name)),
            None => return not_found(),
        },
        (Kind::Collection, true) => What::List,
        (Kind::Collection, false) => What::Member(&path),
    };
    let redirect = redirect.then(|| uri.path());
    serve(node, method, headers, cid, what, redirect).await
}

/// What an answer serves of a CID.
#[derive(Clone, Copy, Debug)]
enum What<'a> {
    /// The blob, saved as the name when one is given.
    Blob(Option<&'a str>),
    /// The collection's member of this name.
    Member(&'a str),
    /// The collection's file list.
    List,
}

/// Where an answer's bytes come from.
enum Source {
    /// A local entry, held open.
    Local(ReadGuard),
    /// A running fill: its progress, and the temporary tag that keeps what
    /// it verified from the garbage collector while the answer lasts.
    Filling(Flight),
    /// A `HEAD` of a miss no fill covers: none is started for it.
    Unfilled,
}

/// One blob an answer serves: its hash, size and `ETag`.
struct Target {
    hash: Hash,
    size: u64,
    etag: String,
    name: Option<String>,
}

/// Wait until the deadline for `look` to find something, given the
/// fill's progress, waking on its change or every [`LOOK_AGAIN`]. A fill
/// that ended badly is why.
async fn wait_for<T, F, Fut>(
    flight: &mut Flight,
    deadline: Instant,
    mut look: F,
) -> Result<Option<T>, FillError>
where
    F: FnMut(Progress) -> Fut,
    Fut: Future<Output = Option<T>>,
{
    // Once the fill's sender is gone `changed()` answers at once: only the
    // timer paces the loop then.
    let mut ended = false;
    loop {
        let progress = *flight.borrow_and_update();
        if let Some(found) = look(progress).await {
            return Ok(Some(found));
        }
        if let Progress::Done(Err(error)) = progress {
            return Err(error);
        }
        if Instant::now() >= deadline {
            return Ok(None);
        }
        tokio::select! {
            changed = flight.changed(), if !ended => {
                if changed.is_err() {
                    if matches!(*flight.borrow(), Progress::Running { .. }) {
                        return Err(FillError::Unavailable);
                    }
                    ended = true;
                }
            }
            () = tokio::time::sleep(LOOK_AGAIN) => {}
            () = tokio::time::sleep_until(deadline) => {}
        }
    }
}

/// The blob's bitfield as the store has it now.
async fn bitfield(node: &Node, hash: Hash) -> Bitfield {
    node.local
        .store
        .blobs()
        .observe(hash)
        .await
        .unwrap_or_else(|_| Bitfield::empty())
}

/// The size a complete blob has, or none.
async fn complete_size(node: &Node, hash: Hash) -> Option<u64> {
    match node.local.store.blobs().status(hash).await {
        Ok(BlobStatus::Complete { size }) => Some(size),
        _ => None,
    }
}

/// A partial blob's size as its first BAO header said it, once known.
async fn known_size(node: &Node, hash: Hash) -> Option<u64> {
    if hash == Hash::EMPTY {
        return Some(0);
    }
    if let Some(size) = complete_size(node, hash).await {
        return Some(size);
    }
    let bitfield = bitfield(node, hash).await;
    (bitfield.size() > 0).then(|| bitfield.size())
}

/// The end, in chunks, of the verified run that holds `chunk`: none when
/// it is not verified, `u64::MAX` when the run has no end.
fn run_end(ranges: &ChunkRanges, chunk: u64) -> Option<u64> {
    let bounds = ranges.boundaries();
    bounds.chunks(2).find_map(|run| {
        let start = run[0].0;
        let end = run.get(1).map_or(u64::MAX, |end| end.0);
        (start <= chunk && chunk < end).then_some(end)
    })
}

/// The end of the verified bytes from `position` on, `position` itself
/// when its chunk is not verified.
fn verified_end(bitfield: &Bitfield, position: u64) -> u64 {
    run_end(&bitfield.ranges, position / CHUNK).map_or(position, |end| {
        end.saturating_mul(CHUNK).min(bitfield.size()).max(position)
    })
}

/// Serve `what` of `cid`, from the local copy or a fill. With `redirect`,
/// the request's raw path, a miss no source here can fill is redirected
/// to a node that can ([`fill::redirect`]).
#[allow(
    clippy::too_many_lines,
    reason = "each kind of answer and source in its order"
)]
async fn serve(
    node: &Arc<Node>,
    method: &Method,
    headers: &HeaderMap,
    cid: &str,
    what: What<'_>,
    redirect: Option<&str>,
) -> Response {
    let Some((_, digest)) = parse_cid(cid) else {
        return not_found();
    };
    let root = Hash::from_bytes(digest);
    let Ok(permit) = Arc::clone(&node.readers).try_acquire_owned() else {
        return unavailable("busy");
    };
    let deadline = Instant::now() + FIRST_BYTE_WAIT;
    let first = match what {
        What::Member(name) => Some(name),
        What::Blob(_) | What::List => None,
    };
    let mut source = match node.local.read(cid).await {
        Ok(Some(guard)) => Source::Local(guard),
        Ok(None) => {
            // An upload staged here and not yet imported: no other node
            // holds it, and the backend has not admitted it.
            match node.local.catalog.staged_by(cid) {
                Ok(Some(_)) => return filling(),
                Ok(None) => {}
                Err(error) => {
                    tracing::warn!(error = %format!("{error:#}"), "reading an artifact failed");
                    return unavailable("unavailable");
                }
            }
            // A miss no source here can fill goes to a node that can,
            // unless a fill already runs: decided from what the node has
            // cached, so the fill waits on no backend call.
            if let Some(path) = redirect
                && fill::running(node, cid).is_none()
                && let Some(peer) = fill::redirect_cached(node, cid)
                && let Some(response) = redirect_to(&peer, path)
            {
                return response;
            }
            // A `HEAD` is no reason to fetch the CID: it only joins.
            let flight = if *method == Method::HEAD {
                fill::running(node, cid)
            } else {
                match fill::start(node, cid, fill::Purpose::Read, first) {
                    Ok(flight) => Some(flight),
                    Err(error) => return fill_refusal(error),
                }
            };
            match flight {
                None => Source::Unfilled,
                Some(flight) if matches!(*flight.borrow(), Progress::Done(Ok(()))) => {
                    match node.local.read(cid).await {
                        Ok(Some(guard)) => Source::Local(guard),
                        _ => return unavailable("unavailable"),
                    }
                }
                Some(flight) => Source::Filling(flight),
            }
        }
        Err(error) => {
            tracing::warn!(error = %format!("{error:#}"), "reading an artifact failed");
            return unavailable("unavailable");
        }
    };
    // The blob it serves: known at once from a local copy, waited for
    // from a fill.
    let target = match what {
        What::Blob(name) => {
            let size = match &mut source {
                Source::Local(_) => match complete_size(node, root).await {
                    Some(size) => size,
                    None => return unavailable("unavailable"),
                },
                Source::Filling(flight) => {
                    let found = wait_for(flight, deadline, |progress| async move {
                        if let Progress::Running { bytes: Some(bytes) } = progress {
                            return Some(bytes);
                        }
                        complete_size(node, root).await
                    })
                    .await;
                    match found {
                        Ok(Some(size)) => size,
                        Ok(None) => return still_filling(node, cid, redirect, deadline).await,
                        Err(error) => {
                            return fill_failed(node, cid, error, redirect, deadline).await;
                        }
                    }
                }
                // A `HEAD`'s lookup also tells whether to redirect it.
                Source::Unfilled => match fill::content_bytes(node, cid).await {
                    Ok(size) => {
                        if let Some(response) =
                            redirected(node, cid, false, redirect, deadline).await
                        {
                            return response;
                        }
                        size
                    }
                    Err(error) => return fill_failed(node, cid, error, redirect, deadline).await,
                },
            };
            Target {
                hash: root,
                size,
                etag: cid.to_owned(),
                name: name.map(str::to_owned),
            }
        }
        What::Member(_) | What::List => {
            let found = match &mut source {
                Source::Local(_) => Ok(fill::members(&node.local, root).await),
                Source::Filling(flight) => {
                    wait_for(flight, deadline, |_| fill::members(&node.local, root)).await
                }
                // Its members are known only once a `GET` fills it.
                Source::Unfilled => {
                    return match fill::content_bytes(node, cid).await {
                        Ok(_) => redirected(node, cid, false, redirect, deadline)
                            .await
                            .unwrap_or_else(filling),
                        Err(error) => fill_failed(node, cid, error, redirect, deadline).await,
                    };
                }
            };
            let filling_now = matches!(source, Source::Filling(_));
            let members = match found {
                Ok(Some(members)) => members,
                Ok(None) if filling_now => {
                    return still_filling(node, cid, redirect, deadline).await;
                }
                Ok(None) => return unavailable("unavailable"),
                Err(error) => return fill_failed(node, cid, error, redirect, deadline).await,
            };
            let What::Member(name) = what else {
                return list(node, method, cid, &members, permit, source).await;
            };
            let Some(hash) = members
                .iter()
                .find(|(member, _)| member == name)
                .map(|(_, hash)| *hash)
            else {
                return not_found();
            };
            let size = match &mut source {
                Source::Local(_) => complete_size(node, hash).await,
                Source::Filling(flight) => {
                    match wait_for(flight, deadline, |_| known_size(node, hash)).await {
                        Ok(size) => size,
                        Err(error) => {
                            return fill_failed(node, cid, error, redirect, deadline).await;
                        }
                    }
                }
                Source::Unfilled => None,
            };
            let Some(size) = size else {
                return if filling_now {
                    still_filling(node, cid, redirect, deadline).await
                } else {
                    unavailable("unavailable")
                };
            };
            Target {
                hash,
                size,
                etag: hash.to_hex(),
                name: file_name(name).map(str::to_owned),
            }
        }
    };
    let Ok(wanted) = range(headers, target.size) else {
        let mut response = uncached(refusal(StatusCode::RANGE_NOT_SATISFIABLE, "range"));
        if let Ok(value) = HeaderValue::from_str(&format!("bytes */{}", target.size)) {
            response.headers_mut().insert(header::CONTENT_RANGE, value);
        }
        return response;
    };
    let (status, start, length) = match wanted {
        None => (StatusCode::OK, 0, target.size),
        Some((start, end)) => (StatusCode::PARTIAL_CONTENT, start, end - start + 1),
    };
    let mut response = if *method == Method::HEAD {
        Response::new(Body::empty())
    } else {
        let streaming = match source {
            Source::Local(guard) => Streaming {
                node: Arc::clone(node),
                hash: target.hash,
                position: start,
                end: start + length,
                flight: None,
                _guard: Some(guard),
                _tag: None,
                _permit: permit,
            },
            Source::Filling(mut flight) => {
                // Held before the wait: the garbage collector keeps what
                // verified for this answer.
                let Ok(tag) = node
                    .local
                    .store
                    .tags()
                    .temp_tag(HashAndFormat::raw(target.hash))
                    .await
                else {
                    return unavailable("unavailable");
                };
                if length > 0 {
                    let first_byte = wait_for(&mut flight, deadline, |_| async {
                        (verified_end(&bitfield(node, target.hash).await, start) > start)
                            .then_some(())
                    })
                    .await;
                    match first_byte {
                        Ok(Some(())) => {}
                        Ok(None) => return still_filling(node, cid, redirect, deadline).await,
                        Err(error) => {
                            return fill_failed(node, cid, error, redirect, deadline).await;
                        }
                    }
                }
                Counters::add(&node.downloads.streamed_misses, 1);
                Streaming {
                    node: Arc::clone(node),
                    hash: target.hash,
                    position: start,
                    end: start + length,
                    flight: Some(flight),
                    _guard: None,
                    _tag: Some(tag),
                    _permit: permit,
                }
            }
            // Only a `HEAD` has no source.
            Source::Unfilled => return unavailable("unavailable"),
        };
        Response::new(Body::from_stream(streaming.body()))
    };
    *response.status_mut() = status;
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    headers.insert(header::CONTENT_LENGTH, HeaderValue::from(length));
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    if let Ok(etag) = HeaderValue::from_str(&format!("\"{}\"", target.etag)) {
        headers.insert(header::ETAG, etag);
    }
    if let Some(name) = &target.name
        && let Ok(value) = HeaderValue::from_str(&content_disposition(name))
    {
        headers.insert(header::CONTENT_DISPOSITION, value);
    }
    if status == StatusCode::PARTIAL_CONTENT
        && let Ok(value) = HeaderValue::from_str(&format!(
            "bytes {start}-{}/{}",
            start + length - 1,
            target.size
        ))
    {
        headers.insert(header::CONTENT_RANGE, value);
    }
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static(IMMUTABLE));
    response.into_response()
}

/// A collection's file list. Members whose size is not known yet (their
/// fill has not reached them) have none. The page is cached only once
/// every member is complete: a partial member's size is its unverified
/// BAO header's.
async fn list(
    node: &Arc<Node>,
    method: &Method,
    cid: &str,
    members: &[(String, Hash)],
    permit: OwnedSemaphorePermit,
    source: Source,
) -> Response {
    let mut rows = Vec::with_capacity(members.len());
    let mut complete = true;
    for (name, hash) in members {
        let size = match complete_size(node, *hash).await {
            Some(size) => Some(size),
            None if *hash == Hash::EMPTY => Some(0),
            None => {
                complete = false;
                known_size(node, *hash).await
            }
        };
        rows.push((name.clone(), size));
    }
    drop((permit, source));
    let page = list_page(cid, &rows);
    let length = page.len();
    let mut response = if *method == Method::HEAD {
        Response::new(Body::empty())
    } else {
        Counters::add(&node.downloads.bytes, length as u64);
        Response::new(Body::from(page))
    };
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/html; charset=utf-8"),
    );
    headers.insert(header::CONTENT_LENGTH, HeaderValue::from(length));
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static("default-src 'none'; style-src 'unsafe-inline'"),
    );
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static(if complete { IMMUTABLE } else { "no-store" }),
    );
    response
}

/// A body being sent: from `position` to `end` of the blob, each range as
/// the store verifies it. What it holds lasts as long as the body.
struct Streaming {
    node: Arc<Node>,
    hash: Hash,
    position: u64,
    end: u64,
    /// The running fill it streams from; none for a local copy.
    flight: Option<Flight>,
    _guard: Option<ReadGuard>,
    _tag: Option<TempTag>,
    _permit: OwnedSemaphorePermit,
}

/// Why a body ended short.
#[derive(Debug)]
enum Short {
    /// The client went away.
    Gone,
    /// The fill failed, stalled, or the store did.
    Failed,
}

impl Drop for Streaming {
    fn drop(&mut self) {
        // A partial blob this held is collected once no fill installs it.
        if self.flight.is_some() {
            self.node.local.want_gc();
        }
    }
}

/// The blob's bitfield as it changes: its updates, and a fresh look every
/// [`LOOK_AGAIN`] in case they stop.
struct Watch {
    node: Arc<Node>,
    hash: Hash,
    updates: Option<Pin<Box<dyn Stream<Item = Bitfield> + Send>>>,
    current: Bitfield,
}

impl Watch {
    async fn new(node: Arc<Node>, hash: Hash) -> Self {
        let updates = match node.local.store.blobs().observe(hash).stream().await {
            Ok(stream) => Some(Box::pin(stream) as Pin<Box<dyn Stream<Item = Bitfield> + Send>>),
            Err(_) => None,
        };
        let current = bitfield(&node, hash).await;
        Self {
            node,
            hash,
            updates,
            current,
        }
    }

    /// Wait for an update or the next look.
    async fn next(&mut self) {
        let update = async {
            match self.updates.as_mut() {
                Some(updates) => updates.next().await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            update = update => match update {
                Some(bitfield) => self.current = bitfield,
                None => self.updates = None,
            },
            () = tokio::time::sleep(LOOK_AGAIN) => {
                self.current = bitfield(&self.node, self.hash).await;
            }
        }
    }
}

impl Streaming {
    fn body(self) -> impl Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static {
        let (sender, receiver) = mpsc::channel::<Result<Bytes, std::io::Error>>(4);
        tokio::spawn(async move {
            let mut streaming = self;
            let sent = streaming.send(&sender).await;
            if let Err(short) = sent {
                Counters::add(&streaming.node.downloads.cut_short, 1);
                if matches!(short, Short::Failed) {
                    let _ = sender
                        .send(Err(std::io::Error::other("the download ended short")))
                        .await;
                }
            }
        });
        futures_util::stream::unfold(receiver, |mut receiver| async move {
            receiver.recv().await.map(|item| (item, receiver))
        })
    }

    async fn send(
        &mut self,
        sender: &mpsc::Sender<Result<Bytes, std::io::Error>>,
    ) -> Result<(), Short> {
        let mut watch = Watch::new(Arc::clone(&self.node), self.hash).await;
        let mut progressed = Instant::now();
        while self.position < self.end {
            let available = verified_end(&watch.current, self.position).min(self.end);
            if available > self.position {
                let to = available.min(self.position + SLICE);
                self.send_range(sender, to).await?;
                progressed = Instant::now();
                continue;
            }
            // A blob verified to the end that is shorter than promised.
            if watch.current.is_validated() && watch.current.size() <= self.position {
                return Err(Short::Failed);
            }
            let failed = self
                .flight
                .as_ref()
                .is_some_and(|flight| matches!(*flight.borrow(), Progress::Done(Err(_))));
            if failed {
                // What verified before the end is still sent.
                watch.current = bitfield(&self.node, self.hash).await;
                if verified_end(&watch.current, self.position) > self.position {
                    continue;
                }
                return Err(Short::Failed);
            }
            if self.flight.is_none() {
                // A local copy is complete: a gap is the store failing.
                return Err(Short::Failed);
            }
            let stall = progressed + STALL;
            if Instant::now() >= stall {
                return Err(Short::Failed);
            }
            tokio::select! {
                () = watch.next() => {}
                () = tokio::time::sleep_until(stall) => {}
                () = sender.closed() => return Err(Short::Gone),
            }
        }
        Ok(())
    }

    /// Send the verified bytes from the position to `to`.
    async fn send_range(
        &mut self,
        sender: &mpsc::Sender<Result<Bytes, std::io::Error>>,
        to: u64,
    ) -> Result<(), Short> {
        let mut items = self
            .node
            .local
            .store
            .blobs()
            .export_ranges(self.hash, self.position..to)
            .stream();
        let mut frame = BytesMut::new();
        while let Some(item) = items.next().await {
            match item {
                ExportRangesItem::Size(_) => {}
                ExportRangesItem::Data(leaf) => {
                    if leaf.offset != self.position + frame.len() as u64 {
                        return Err(Short::Failed);
                    }
                    frame.extend_from_slice(&leaf.data);
                    if frame.len() >= FRAME {
                        self.flush(sender, &mut frame).await?;
                    }
                }
                ExportRangesItem::Error(_) => return Err(Short::Failed),
            }
        }
        self.flush(sender, &mut frame).await?;
        if self.position < to {
            return Err(Short::Failed);
        }
        Ok(())
    }

    async fn flush(
        &mut self,
        sender: &mpsc::Sender<Result<Bytes, std::io::Error>>,
        frame: &mut BytesMut,
    ) -> Result<(), Short> {
        if frame.is_empty() {
            return Ok(());
        }
        let bytes = frame.split().freeze();
        let length = bytes.len() as u64;
        sender.send(Ok(bytes)).await.map_err(|_| Short::Gone)?;
        self.position += length;
        Counters::add(&self.node.downloads.bytes, length);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn header(value: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(header::RANGE, HeaderValue::from_str(value).unwrap());
        headers
    }

    #[test]
    fn single_ranges_are_served_and_others_refused() {
        assert_eq!(range(&HeaderMap::new(), 10), Ok(None));
        assert_eq!(range(&header("bytes=2-4"), 10), Ok(Some((2, 4))));
        assert_eq!(range(&header("bytes=2-"), 10), Ok(Some((2, 9))));
        assert_eq!(range(&header("bytes=-3"), 10), Ok(Some((7, 9))));
        assert_eq!(range(&header("bytes=8-20"), 10), Ok(Some((8, 9))));
        for wrong in [
            "bytes=10-",
            "bytes=4-2",
            "bytes=0-1,3-4",
            "items=0-1",
            "bytes=-0",
        ] {
            assert_eq!(range(&header(wrong), 10), Err(Unsatisfiable), "{wrong}");
        }
    }

    #[test]
    fn content_disposition_keeps_the_name_and_an_ascii_fallback() {
        assert_eq!(
            content_disposition("tool-1.2.tar.gz"),
            "attachment; filename=\"tool-1.2.tar.gz\"; filename*=UTF-8''tool-1.2.tar.gz"
        );
        assert_eq!(
            content_disposition("übung 1.txt"),
            "attachment; filename=\"_bung 1.txt\"; filename*=UTF-8''%C3%BCbung%201.txt"
        );
        assert_eq!(
            content_disposition("a\"b\\c;d"),
            "attachment; filename=\"a_b_c;d\"; filename*=UTF-8''a%22b%5Cc%3Bd"
        );
        // Control characters never reach the header.
        let injected = content_disposition("x\r\nSet-Cookie: a=b\0");
        assert!(!injected.contains(['\r', '\n', '\0']), "{injected}");
        assert!(HeaderValue::from_str(&injected).is_ok());
        assert!(injected.ends_with("x%0D%0ASet-Cookie%3A%20a%3Db%00"));
    }

    #[test]
    fn paths_decode_to_names_and_files_to_their_last_segment() {
        assert_eq!(decode_path("dist/a%20b").as_deref(), Some("dist/a b"));
        assert_eq!(decode_path("%C3%BC").as_deref(), Some("ü"));
        assert_eq!(decode_path("a%2Fb").as_deref(), Some("a/b"));
        assert_eq!(decode_path("%2E%2E/x").as_deref(), Some("../x"));
        for wrong in ["%", "%2", "%zz", "%FF", "a%2"] {
            assert_eq!(decode_path(wrong), None, "{wrong}");
        }
        assert_eq!(file_name("dist/tool"), Some("tool"));
        assert_eq!(file_name("dist/tool/"), Some("tool"));
        assert_eq!(file_name("../.."), Some(".."));
        assert_eq!(file_name("//"), None);
        // What the backend writes decodes back to the name.
        for name in [
            "dist/a b.tar.gz",
            "ü/%?#",
            "../x",
            "a//b",
            "dist/..",
            "a/./b",
        ] {
            assert_eq!(
                decode_path(&ghostrack_artifact_wire::url_path(name)).as_deref(),
                Some(name)
            );
        }
        // A lone dot part gains a `/`, and saves under the same name.
        let lone = decode_path(&ghostrack_artifact_wire::url_path("..")).unwrap();
        assert_eq!(file_name(&lone), Some(".."));
    }

    #[test]
    fn the_list_page_escapes_names_and_links_each_segment() {
        let page = list_page(
            "bafkreiexampleexampleexample",
            &[
                ("<b>&x".to_owned(), Some(1536)),
                ("dir/a b".to_owned(), None),
            ],
        );
        assert!(page.starts_with("<!DOCTYPE html>"));
        assert!(page.contains("<title>bafkreiexamp</title>"));
        assert!(
            page.contains(r#"<a href="./%3Cb%3E%26x">&lt;b&gt;&amp;x</a>"#),
            "{page}"
        );
        assert!(page.contains("<td>1.5\u{a0}KiB</td>"));
        assert!(
            page.contains(r#"<a href="./dir/a%20b">dir/a b</a></td><td></td>"#),
            "{page}"
        );
        assert!(!page.contains("<script") && !page.contains("<link"));
    }

    /// Write a collection's file list with a long member name and sizes
    /// not yet known, for screenshots.
    #[test]
    #[ignore = "generates local browser QA fixtures"]
    fn artifact_list_preview_pages() {
        let dir = std::path::PathBuf::from(
            std::env::var_os("ARTIFACT_LIST_PREVIEW")
                .expect("set ARTIFACT_LIST_PREVIEW to the output directory"),
        );
        let cid = ghostrack_artifact_wire::cid_text(Kind::Collection, &[2; 32]);
        let long = format!(
            "target/x86_64-unknown-linux-gnu/release/{}tool",
            "very-long-segment-".repeat(8)
        );
        let members = [
            ("README.md".to_owned(), Some(2_345)),
            (long, Some(9_876_543_210)),
            ("bin/tool".to_owned(), Some(3_145_728)),
            ("share/doc/<notes> & more.txt".to_owned(), None),
            ("empty".to_owned(), Some(0)),
        ];
        std::fs::write(dir.join("list.html"), list_page(&cid, &members)).unwrap();
    }

    #[test]
    fn a_location_is_the_origin_and_the_raw_path() {
        let origin = "https://node-b.proxy.example.org";
        assert_eq!(
            location(origin, "/bafk/tool.tar.gz"),
            "https://node-b.proxy.example.org/bafk/tool.tar.gz"
        );
        assert_eq!(
            location(&format!("{origin}/"), "/c/"),
            format!("{origin}/c/")
        );
        // The path byte for byte, escapes undecoded.
        for path in ["/bafk/a%2Fb", "/bafk/..%2Fx", "/bafy/", "/bafy/dir/a%20b"] {
            assert_eq!(location(origin, path), format!("{origin}{path}"));
        }
    }

    #[test]
    fn a_verified_run_ends_where_its_chunks_do() {
        use iroh_blobs::protocol::ChunkRangesExt as _;
        let mut ranges = ChunkRanges::chunks(0..16);
        ranges |= ChunkRanges::chunks(32..48);
        assert_eq!(run_end(&ranges, 0), Some(16));
        assert_eq!(run_end(&ranges, 15), Some(16));
        assert_eq!(run_end(&ranges, 16), None);
        assert_eq!(run_end(&ranges, 40), Some(48));
        assert_eq!(run_end(&ChunkRanges::all(), 7), Some(u64::MAX));
    }
}
