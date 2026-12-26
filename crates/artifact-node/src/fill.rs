//! A miss filled as its own task, which readers stream from while it runs.
//! Only CIDs the backend admitted are filled (`GET /objects/{cid}`, kept for
//! 10 minutes, a CID it does not know for a minute; while the backend is down
//! only the own backing store is tried), from:
//!
//! 1. the own backing store, when `v1/<cid>/done` is there
//! 2. the nodes of the own store holding it locally, over iroh-blobs
//! 3. any other node holding it locally, the same way
//!
//! Peers are dialled at their address and iroh port first, then through
//! relay discovery, nearest first by the last measured round trip. A miss
//! none of these can fill is redirected to a node whose own store holds
//! it ([`redirect`]).
//!
//! A fill is a task keyed by CID ([`start`]): it holds its fill permit
//! and runs on when the request that started it goes away, and others
//! asking for the CID join it. A reader's fill that no reader has
//! followed for [`READ_GRACE`] stops, so a client that left keeps no
//! permit, room or egress, while one that asks again within it (after a
//! `503 filling`) joins. The node's stop ends every fill that still
//! fetches. A `HEAD` never starts a fill ([`running`],
//! [`content_bytes`]). The backend's lookup takes a fill permit too, so
//! misses never call the backend more than `max_fills` at once. Its
//! progress ([`Progress`]) tells readers the content's size once known and
//! how the fill ended; they serve the bytes the store verified meanwhile. A
//! collection's `HashSeq` and metadata come first, then the member a
//! request started the fill for, then the rest. A fill that switches from a bad
//! backing copy to a peer keeps what verified: the peer fetch takes only what
//! is missing.
//!
//! The filled entry is stored now, reported as a local holding and, with a
//! backing store, persisted (only `stored` is called when the store has
//! the copy already). A read fill also counts as synced, so the sync does
//! not fetch an evicted CID again. A sync's fill never evicts a held
//! upload for its room.
use std::collections::HashMap;
use std::hash::BuildHasher;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, TimeDelta, Utc};
use ghostrack_artifact_wire::{Kind, MAX_PEERS, ObjectInfo, Peer, codes, parse_cid};
use iroh_blobs::api::TempTag;
use iroh_blobs::api::proto::BlobStatus;
use iroh_blobs::protocol::{ChunkRanges, GetRequest};
use iroh_blobs::{Hash, HashAndFormat};
use tokio::sync::{OwnedSemaphorePermit, watch};
use uuid::Uuid;

use super::Node;
use super::client::CallError;
use super::local::{Entry, Evict, Full, Job, Local, Reservation, blob_disk_bytes, hash_and_format};
use super::queue::until;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// A fetch's time: a minute and a second per MiB.
const FETCH_BASE: Duration = Duration::from_mins(1);
/// What a collection's metadata and `HashSeq` may take beyond its members.
const COLLECTION_OVERHEAD: u64 = 4 << 20;
/// How long a CID the backend does not know is answered from memory.
const UNKNOWN_TTL: Duration = Duration::from_mins(1);
/// The most CIDs the backend does not know that are remembered.
const MAX_UNKNOWN: usize = 10_000;
/// How long a reader's fill runs on with no reader following it.
pub const READ_GRACE: Duration = Duration::from_secs(30);
/// How often a reader's fill counts its readers.
const FOLLOW_EVERY: Duration = Duration::from_secs(1);
/// A peer counts as online when seen this long before its list was
/// fetched.
const ONLINE: TimeDelta = TimeDelta::minutes(5);

/// A fill's progress, as the readers that joined it see it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Progress {
    /// Running; the CID's content bytes once known.
    Running { bytes: Option<u64> },
    /// Ended: installed, or why not.
    Done(Result<(), FillError>),
}

/// A fill a reader joined: its progress as it changes.
pub type Flight = watch::Receiver<Progress>;

/// Who wants the CID local.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Purpose {
    /// A reader.
    Read,
    /// The sync.
    Sync,
}

impl Purpose {
    /// Room for a fill never comes from a held upload: on a node without a
    /// backing store it may be the only copy, and the CID being filled is
    /// one another node has.
    fn evict(self) -> Evict {
        match self {
            Self::Read | Self::Sync => Evict::Unheld,
        }
    }
}

/// The local disk a fetched CID of `bytes` takes: its content and outboard,
/// and for a collection room for its metadata and `HashSeq`.
pub fn disk_bytes(kind: Kind, bytes: u64) -> u64 {
    let extra = if kind == Kind::Collection {
        COLLECTION_OVERHEAD
    } else {
        0
    };
    blob_disk_bytes(bytes).saturating_add(extra)
}

/// Why a miss was not filled.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FillError {
    /// No grant admitted the CID: never fetched.
    NotAdmitted,
    /// The local tier has no room.
    Full,
    /// Too many fills at once.
    Busy,
    /// No source had it, or none answered.
    Unavailable,
}

impl From<anyhow::Error> for FillError {
    fn from(error: anyhow::Error) -> Self {
        if error.downcast_ref::<Full>().is_some() {
            Self::Full
        } else {
            tracing::warn!(error = %format!("{error:#}"), "an artifact fill failed");
            Self::Unavailable
        }
    }
}

/// The CID's object and holders, kept for 10 minutes; none while the
/// backend does not answer.
async fn object(node: &Node, cid: &str) -> Result<Option<ObjectInfo>, FillError> {
    if let Some(info) = cached_object(node, cid) {
        return Ok(Some(info));
    }
    match node.api().object(cid).await {
        Ok(info) => {
            let mut objects = node
                .objects
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            objects.retain(|_, (at, _)| at.elapsed() < super::OBJECT_TTL);
            objects.insert(cid.to_owned(), (Instant::now(), info.clone()));
            Ok(Some(info))
        }
        Err(CallError::Refused { code, .. }) if code == codes::UNKNOWN_OBJECT => {
            let mut unknown = node
                .unknown
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if unknown.len() >= MAX_UNKNOWN {
                unknown.retain(|_, at| at.elapsed() < UNKNOWN_TTL);
            }
            if unknown.len() < MAX_UNKNOWN {
                unknown.insert(cid.to_owned(), Instant::now());
            }
            Err(FillError::NotAdmitted)
        }
        Err(CallError::Refused { .. }) => Err(FillError::Unavailable),
        Err(CallError::Unavailable) => Ok(None),
    }
}

/// The CID's object as the backend gave it in the last 10 minutes.
fn cached_object(node: &Node, cid: &str) -> Option<ObjectInfo> {
    let objects = node
        .objects
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    objects
        .get(cid)
        .filter(|(at, _)| at.elapsed() < super::OBJECT_TTL)
        .map(|(_, info)| info.clone())
}

/// A CID's content bytes without filling it, for a `HEAD` no fill covers:
/// the backend's, looked up within a fill permit as a fill's lookup is.
///
/// # Errors
/// [`FillError::NotAdmitted`] for a CID the backend does not know,
/// [`FillError::Busy`] when every fill permit is taken, or
/// [`FillError::Unavailable`] while the backend does not answer or for a
/// CID beyond `max_object_bytes`.
pub async fn content_bytes(node: &Arc<Node>, cid: &str) -> Result<u64, FillError> {
    if known_unknown(node, cid) {
        return Err(FillError::NotAdmitted);
    }
    let info = if let Some(info) = cached_object(node, cid) {
        info
    } else {
        let _permit = permit(node)?;
        object(node, cid).await?.ok_or(FillError::Unavailable)?
    };
    if info.bytes > node.limits.max_object_bytes {
        return Err(FillError::Unavailable);
    }
    Ok(info.bytes)
}

/// Whether `peer` was online when its list was fetched (`as_of`): seen in
/// the 5 minutes before, as builders count a node online. Heartbeats run
/// every minute.
fn online(peer: &Peer, as_of: DateTime<Utc>) -> bool {
    peer.seen_at.is_some_and(|seen| seen > as_of - ONLINE)
}

/// Whether `info` gives the node a source to fill the CID from: a copy
/// on its own backing store, or another node holding it locally that a
/// fill can dial and that was online when `peers` was fetched (`as_of`).
/// A holder that is down is no source: a fill would wait on its dial.
pub fn has_source(
    node_id: Uuid,
    own_store: Option<Uuid>,
    info: &ObjectInfo,
    peers: &[Peer],
    as_of: DateTime<Utc>,
) -> bool {
    info.holders
        .iter()
        .any(|holder| match holder.tier.as_str() {
            "backing" => own_store.is_some() && holder.store_id == own_store,
            "local" => {
                holder.node_id != node_id
                    && peers.iter().any(|peer| {
                        peer.node_id == holder.node_id
                            && endpoint_addr(peer).is_some()
                            && online(peer, as_of)
                    })
            }
            _ => false,
        })
}

/// Where a miss the node has no source for is redirected: a peer on the store
/// of a backing holder, other than the node's own, online when `peers` was
/// fetched (`as_of`); the nearest by round trip, then by name. None while the
/// node itself has a source ([`has_source`]).
pub fn redirect_target<S: BuildHasher>(
    node_id: Uuid,
    own_store: Option<Uuid>,
    info: &ObjectInfo,
    peers: &[Peer],
    rtts: &HashMap<Uuid, Duration, S>,
    as_of: DateTime<Utc>,
) -> Option<Peer> {
    if has_source(node_id, own_store, info, peers, as_of) {
        return None;
    }
    target_elsewhere(node_id, own_store, info, peers, rtts, as_of)
}

/// [`redirect_target`] whatever the node's own sources: for a miss whose
/// fill found none of them.
pub fn target_elsewhere<S: BuildHasher>(
    node_id: Uuid,
    own_store: Option<Uuid>,
    info: &ObjectInfo,
    peers: &[Peer],
    rtts: &HashMap<Uuid, Duration, S>,
    as_of: DateTime<Utc>,
) -> Option<Peer> {
    peers
        .iter()
        .filter(|peer| {
            peer.node_id != node_id
                && online(peer, as_of)
                && peer.store_id.is_some()
                && peer.store_id != own_store
                && info
                    .holders
                    .iter()
                    .any(|holder| holder.tier == "backing" && holder.store_id == peer.store_id)
        })
        .min_by(|a, b| {
            let rtt = |peer: &Peer| rtts.get(&peer.node_id).copied();
            match (rtt(a), rtt(b)) {
                (Some(x), Some(y)) => x.cmp(&y),
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (None, None) => std::cmp::Ordering::Equal,
            }
            .then_with(|| a.name.cmp(&b.name))
        })
        .cloned()
}

/// The redirect before a fill: from the object and the peer list the node
/// has cached alone, never asking the backend, so a miss waits on nothing
/// before its fill starts. Without them the fill starts, and one that
/// finds no source redirects after it ([`redirect`]).
pub fn redirect_cached(node: &Node, cid: &str) -> Option<Peer> {
    if known_unknown(node, cid) {
        return None;
    }
    let info = cached_object(node, cid)?;
    let (as_of, peers) = cached_peers(node)?;
    pick(node, &info, &peers, as_of, false)
}

/// The peer a miss of the CID is redirected to: when the node has no
/// source, or after a fill that found none (`failed`) whatever its
/// sources. From the object as the node cached it (none while the
/// backend did not answer, so no redirect then) and the peer list, which
/// is fetched again until `deadline` at most when older than 10 minutes.
pub async fn redirect(
    node: &Node,
    cid: &str,
    failed: bool,
    deadline: tokio::time::Instant,
) -> Option<Peer> {
    let info = cached_object(node, cid)?;
    let (as_of, peers) = if let Some(cached) = cached_peers(node) {
        cached
    } else {
        let peers = tokio::time::timeout_at(deadline, fetch_peers(node))
            .await
            .ok()??;
        (Utc::now(), peers)
    };
    pick(node, &info, &peers, as_of, failed)
}

fn pick(
    node: &Node,
    info: &ObjectInfo,
    peers: &[Peer],
    as_of: DateTime<Utc>,
    failed: bool,
) -> Option<Peer> {
    let own_store = node.backing.as_ref().map(|backing| backing.store_id);
    let rtts = node
        .rtts
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if failed {
        target_elsewhere(node.node_id, own_store, info, peers, &*rtts, as_of)
    } else {
        redirect_target(node.node_id, own_store, info, peers, &*rtts, as_of)
    }
}

/// Whether the backend said lately that it does not know the CID.
fn known_unknown(node: &Node, cid: &str) -> bool {
    node.unknown
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(cid)
        .is_some_and(|at| at.elapsed() < UNKNOWN_TTL)
}

/// The other nodes, refreshed every 10 minutes; the last list while the
/// backend does not answer.
pub async fn peers(node: &Node) -> Vec<Peer> {
    if let Some((_, peers)) = cached_peers(node) {
        return peers;
    }
    if let Some(peers) = fetch_peers(node).await {
        return peers;
    }
    node.peers
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .as_ref()
        .map(|(_, peers)| peers.clone())
        .unwrap_or_default()
}

/// The peer list as the backend gave it in the last 10 minutes, and when
/// it did.
fn cached_peers(node: &Node) -> Option<(DateTime<Utc>, Vec<Peer>)> {
    let peers = node
        .peers
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let (at, peers) = peers.as_ref()?;
    let age = at.elapsed();
    if age >= super::PEERS_TTL {
        return None;
    }
    Some((Utc::now() - TimeDelta::from_std(age).ok()?, peers.clone()))
}

/// The peer list from the backend, kept for 10 minutes; none while the
/// backend does not answer.
async fn fetch_peers(node: &Node) -> Option<Vec<Peer>> {
    let found = node.api().peers().await.ok()?;
    if found.peers.len() >= MAX_PEERS {
        node.warn_once(
            "peers_capped",
            "the backend lists as many nodes as one answer holds; this node may not know them all",
        );
    }
    *node
        .peers
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) =
        Some((Instant::now(), found.peers.clone()));
    Some(found.peers)
}

/// One of the node's `max_fills`. Dropped, it wakes a sync that waits for
/// one ([`super::sync::pass`]).
pub(crate) struct Permit {
    node: Arc<Node>,
    held: Option<OwnedSemaphorePermit>,
}

impl Drop for Permit {
    fn drop(&mut self) {
        // Given back before the sync looks.
        drop(self.held.take());
        self.node.fill_wake.notify_one();
    }
}

/// A fill permit.
///
/// # Errors
/// [`FillError::Busy`] when every one is taken.
pub(crate) fn permit(node: &Arc<Node>) -> Result<Permit, FillError> {
    let held = Arc::clone(&node.fills)
        .try_acquire_owned()
        .map_err(|_| FillError::Busy)?;
    Ok(Permit {
        node: Arc::clone(node),
        held: Some(held),
    })
}

/// A fill that already ended, for a CID that is local.
fn ended(result: Result<(), FillError>) -> Flight {
    watch::channel(Progress::Done(result)).1
}

/// The CID's running fill, to join without starting one.
pub fn running(node: &Node, cid: &str) -> Option<Flight> {
    node.flights
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(cid)
        .filter(|flight| flight.has_changed().is_ok())
        .cloned()
}

/// Join the CID's fill, or start one: `first` names the member of a
/// collection a reader wants before the rest. A CID that is local already
/// is a fill that ended well.
///
/// # Errors
/// [`FillError::NotAdmitted`] for a CID that does not parse or that the
/// backend said lately it does not know, [`FillError::Busy`] when every
/// fill permit is taken, or a catalog failure.
pub fn start(
    node: &Arc<Node>,
    cid: &str,
    purpose: Purpose,
    first: Option<&str>,
) -> Result<Flight, FillError> {
    let (kind, _) = parse_cid(cid).ok_or(FillError::NotAdmitted)?;
    let mut flights = node
        .flights
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    // A fill whose task died without its end is never joined.
    if let Some(flight) = flights.get(cid)
        && flight.has_changed().is_ok()
    {
        return Ok(flight.clone());
    }
    flights.remove(cid);
    if node.local.is_local(cid)? {
        return Ok(ended(Ok(())));
    }
    if known_unknown(node, cid) {
        return Err(FillError::NotAdmitted);
    }
    let permit = permit(node)?;
    let (progress, flight) = watch::channel(Progress::Running { bytes: None });
    flights.insert(cid.to_owned(), flight.clone());
    drop(flights);
    let tasks = &node.tasks;
    let node = Arc::clone(node);
    let cid = cid.to_owned();
    let first = first.map(str::to_owned);
    tasks.spawn("fill", async move {
        let result = run(&node, &cid, kind, purpose, first.as_deref(), &progress).await;
        // The permit goes first, so a reader the end wakes may start the
        // next fill; then the flight, so a new request starts afresh.
        drop(permit);
        node.flights
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&cid);
        progress.send_replace(Progress::Done(result));
    });
    Ok(flight)
}

/// Wait for the fill's end.
///
/// # Errors
/// Why it did not install the CID.
pub async fn finished(flight: &mut Flight) -> Result<(), FillError> {
    loop {
        if let Progress::Done(result) = *flight.borrow_and_update() {
            return result;
        }
        if flight.changed().await.is_err() {
            return match *flight.borrow() {
                Progress::Done(result) => result,
                Progress::Running { .. } => Err(FillError::Unavailable),
            };
        }
    }
}

/// Make the CID local, or say why not: join or start its fill and wait
/// for its end.
///
/// # Errors
/// [`FillError`].
pub async fn ensure_local(node: &Arc<Node>, cid: &str, purpose: Purpose) -> Result<(), FillError> {
    let mut flight = start(node, cid, purpose, None)?;
    finished(&mut flight).await
}

/// The fill's task, holding its permit. The node's stop ends it while it
/// looks for the CID or fetches it; an install runs to its end.
async fn run(
    node: &Arc<Node>,
    cid: &str,
    kind: Kind,
    purpose: Purpose,
    first: Option<&str>,
    progress: &watch::Sender<Progress>,
) -> Result<(), FillError> {
    if node.local.is_local(cid)? {
        return Ok(());
    }
    let mut stopped = node.stopped.clone();
    let info = tokio::select! {
        info = object(node, cid) => info?,
        () = until(&mut stopped) => return Err(FillError::Unavailable),
    };
    // What a failed or stopped fill wrote is collected, once no reader
    // holds it.
    let leftovers = node.local.leftovers();
    let fetching = fill_from(node, cid, kind, info, purpose.evict(), first, progress);
    // Stopped only while fetching: an install runs to its end.
    let fetched = tokio::select! {
        fetched = fetching => fetched,
        () = unfollowed(progress, node.read_grace), if purpose == Purpose::Read => {
            tracing::info!(%cid, "a fill no reader followed was stopped");
            Err(FillError::Unavailable)
        }
        () = until(&mut stopped) => Err(FillError::Unavailable),
    };
    let filled = match fetched {
        Ok(fetched) => install(node, cid, kind, fetched).await,
        Err(error) => Err(error),
    };
    if filled.is_ok() {
        leftovers.installed();
        // A read fill counts as synced: an evicted CID is not fetched
        // again by the sync.
        if purpose == Purpose::Read {
            if let Err(error) = node.local.catalog.enqueue(&Job::Synced {
                cid: cid.to_owned(),
            }) {
                tracing::warn!(error = %format!("{error:#}"), "a read fill's sync report was not queued");
            }
            node.queue_wake.notify_one();
        }
    }
    filled
}

/// Ends once no reader has followed the fill for `grace`: the running
/// fills' map holds the only receiver of its progress left.
async fn unfollowed(progress: &watch::Sender<Progress>, grace: Duration) {
    let mut alone_since: Option<tokio::time::Instant> = None;
    loop {
        if progress.receiver_count() > 1 {
            alone_since = None;
        } else if alone_since
            .get_or_insert_with(tokio::time::Instant::now)
            .elapsed()
            >= grace
        {
            return;
        }
        tokio::time::sleep(FOLLOW_EVERY.min(grace)).await;
    }
}

/// A CID verified in the store and not installed yet: the temporary tag
/// and the room that keep it until it is.
struct Fetched {
    bytes: u64,
    disk_bytes: u64,
    _tag: TempTag,
    _room: Reservation,
}

/// The members of a collection the local store has the `HashSeq` and
/// metadata of: each name with its hash, in collection order. None while
/// either is not complete, or when they do not parse.
pub async fn members(local: &Local, root: Hash) -> Option<Vec<(String, Hash)>> {
    let blobs = local.store.blobs();
    if !matches!(blobs.status(root).await, Ok(BlobStatus::Complete { .. })) {
        return None;
    }
    let hashseq = blobs.get_bytes(root).await.ok()?;
    if !hashseq.len().is_multiple_of(32) || hashseq.len() > 32 * (super::backing::MAX_MEMBERS + 1) {
        return None;
    }
    let mut hashes = hashseq
        .chunks_exact(32)
        .map(|chunk| Hash::from_bytes(chunk.try_into().unwrap_or([0; 32])));
    let meta = hashes.next()?;
    if !matches!(blobs.status(meta).await, Ok(BlobStatus::Complete { .. })) {
        return None;
    }
    let names = ghostrack_artifact_cid::parse_meta(&blobs.get_bytes(meta).await.ok()?)?;
    let hashes: Vec<Hash> = hashes.collect();
    (names.len() == hashes.len()).then(|| names.into_iter().zip(hashes).collect())
}

async fn hold(node: &Node, value: HashAndFormat, cid: &str) -> Result<TempTag, FillError> {
    node.local
        .store
        .tags()
        .temp_tag(value)
        .await
        .map_err(|error| FillError::from(anyhow::anyhow!("hold {cid}: {error}")))
}

#[allow(
    clippy::too_many_lines,
    reason = "the sources in their order, each a few steps"
)]
async fn fill_from(
    node: &Arc<Node>,
    cid: &str,
    kind: Kind,
    info: Option<ObjectInfo>,
    evict: Evict,
    first: Option<&str>,
    progress: &watch::Sender<Progress>,
) -> Result<Fetched, FillError> {
    let own_copy = match &node.backing {
        Some(backing) => match backing.copy_bytes(cid).await {
            Ok(bytes) => bytes,
            Err(error) => {
                tracing::warn!(%cid, %error, "the backing store could not be read for a fill");
                None
            }
        },
        None => None,
    };
    let bytes = match (&info, own_copy) {
        (Some(info), _) => info.bytes,
        (None, Some(bytes)) => bytes,
        (None, None) => return Err(FillError::Unavailable),
    };
    if bytes > node.limits.max_object_bytes {
        return Err(FillError::Unavailable);
    }
    progress.send_replace(Progress::Running { bytes: Some(bytes) });
    let disk_bytes = disk_bytes(kind, bytes);
    let value = hash_and_format(cid).ok_or(FillError::NotAdmitted)?;
    let limit = FETCH_BASE + Duration::from_secs(bytes >> 20);
    // The room and the temporary tag last the whole fill: what verified
    // from one source is kept for the next.
    let mut room: Option<Reservation> = None;
    let mut tag: Option<TempTag> = None;
    // 1. The own backing store, streamed into the store.
    if let (Some(backing), Some(_)) = (&node.backing, own_copy) {
        let reserved = node.local.reserve_evicting(disk_bytes, evict).await?;
        tag = Some(hold(node, value, cid).await?);
        match tokio::time::timeout(limit, backing.read_copy(&node.local, cid, bytes, first)).await {
            Ok(Ok(Some(restored))) => {
                return Ok(Fetched {
                    bytes: restored.bytes,
                    disk_bytes: restored.disk_bytes,
                    _tag: restored.tag,
                    _room: reserved,
                });
            }
            Ok(Ok(None)) => {}
            Ok(Err(error)) => {
                tracing::warn!(%cid, %error, "an artifact's backing copy could not be read");
            }
            Err(_) => {
                tracing::warn!(%cid, "reading an artifact's backing copy took too long");
            }
        }
        room = Some(reserved);
    }
    // 2 and 3. Peers holding it locally.
    let Some(info) = info else {
        return Err(FillError::Unavailable);
    };
    let Some(endpoint) = node.endpoint.clone() else {
        return Err(FillError::Unavailable);
    };
    let holders: Vec<Uuid> = info
        .holders
        .iter()
        .filter(|holder| holder.tier == "local" && holder.node_id != node.node_id)
        .map(|holder| holder.node_id)
        .collect();
    if holders.is_empty() {
        return Err(FillError::Unavailable);
    }
    let own_store = node.backing.as_ref().map(|backing| backing.store_id);
    let mut candidates: Vec<Peer> = peers(node)
        .await
        .into_iter()
        .filter(|peer| holders.contains(&peer.node_id) && peer.endpoint_key.is_some())
        .collect();
    {
        let rtts = node
            .rtts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        candidates.sort_by_key(|peer| {
            (
                own_store.is_none() || peer.store_id != own_store,
                rtts.get(&peer.node_id).copied().unwrap_or(Duration::MAX),
            )
        });
    }
    let room = match room {
        Some(room) => room,
        None => node.local.reserve_evicting(disk_bytes, evict).await?,
    };
    let tag = match tag {
        Some(tag) => tag,
        None => hold(node, value, cid).await?,
    };
    for peer in candidates {
        let Some(address) = endpoint_addr(&peer) else {
            continue;
        };
        let started = Instant::now();
        let Ok(Ok(connection)) =
            tokio::time::timeout(CONNECT_TIMEOUT, endpoint.connect(address, iroh_blobs::ALPN))
                .await
        else {
            tracing::info!(%cid, peer = %peer.name, "a peer did not answer for a fill");
            continue;
        };
        node.rtts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(peer.node_id, started.elapsed());
        let fetched = tokio::time::timeout(limit, async {
            if let (Kind::Collection, Some(first)) = (kind, first) {
                fetch_first(node, &connection, value.hash, first).await;
            }
            node.local
                .store
                .remote()
                .fetch(connection, value)
                .complete()
                .await
        })
        .await;
        let complete = node
            .local
            .store
            .remote()
            .local(value)
            .await
            .is_ok_and(|local| local.is_complete());
        if !complete {
            tracing::info!(%cid, peer = %peer.name, ok = matches!(fetched, Ok(Ok(_))), "a fill from a peer did not complete");
            continue;
        }
        return Ok(Fetched {
            bytes,
            disk_bytes,
            _tag: tag,
            _room: room,
        });
    }
    Err(FillError::Unavailable)
}

/// A collection's `HashSeq`, metadata and the member `first` names, each
/// with an explicit request, before the complete fetch takes the rest.
async fn fetch_first(
    node: &Node,
    connection: &iroh::endpoint::Connection,
    root: Hash,
    first: &str,
) {
    let remote = node.local.store.remote();
    if members(&node.local, root).await.is_none() {
        let request = GetRequest::builder()
            .root(ChunkRanges::all())
            .child(0, ChunkRanges::all())
            .build(root);
        if remote
            .execute_get(connection.clone(), request)
            .complete()
            .await
            .is_err()
        {
            return;
        }
    }
    let Some(index) = members(&node.local, root)
        .await
        .and_then(|members| members.iter().position(|(name, _)| name == first))
    else {
        return;
    };
    let request = GetRequest::builder()
        .child(index as u64 + 1, ChunkRanges::all())
        .build(root);
    let _ = remote
        .execute_get(connection.clone(), request)
        .complete()
        .await;
}

/// The peer's endpoint, with its direct address when the backend has it.
fn endpoint_addr(peer: &Peer) -> Option<iroh::EndpointAddr> {
    let key = ghostrack_artifact_wire::key_bytes(peer.endpoint_key.as_deref()?)?;
    let id = iroh::EndpointId::from_bytes(&key).ok()?;
    let mut address = iroh::EndpointAddr::new(id);
    if let (Some(ip), Some(port)) = (
        peer.ipv4
            .as_deref()
            .and_then(|ip| ip.parse::<Ipv4Addr>().ok()),
        peer.iroh_port,
    ) {
        address = address.with_ip_addr(SocketAddr::from((ip, port)));
    }
    Some(address)
}

/// The blobs a filled CID stored: a blob's hash, or a collection's
/// `HashSeq` with every hash it lists (its metadata and its members).
async fn stored_blobs(local: &Local, cid: &str, kind: Kind) -> Vec<Hash> {
    let Some((_, digest)) = parse_cid(cid) else {
        return Vec::new();
    };
    let root = Hash::from_bytes(digest);
    let mut hashes = vec![root];
    if kind == Kind::Collection
        && let Ok(hashseq) = local.store.blobs().get_bytes(root).await
    {
        hashes.extend(
            hashseq
                .chunks_exact(32)
                .filter_map(|chunk| <[u8; 32]>::try_from(chunk).ok())
                .map(Hash::from_bytes),
        );
    }
    hashes
}

async fn install(
    node: &Arc<Node>,
    cid: &str,
    kind: Kind,
    fetched: Fetched,
) -> Result<(), FillError> {
    let entry = Entry {
        cid: cid.to_owned(),
        kind,
        bytes: fetched.bytes,
        disk_bytes: fetched.disk_bytes,
        stored_at: Utc::now(),
        local: true,
        backing: None,
        persist_pending: node.backing.is_some(),
        backing_stored_at: None,
    };
    // iroh-blobs never syncs what it writes: the files are made durable
    // before the install tells the backend the node holds the CID.
    node.local
        .make_durable(stored_blobs(&node.local, cid, kind).await)
        .await?;
    node.local
        .install(&entry, None, node.backing.is_some())
        .await?;
    drop(fetched);
    node.queue_wake.notify_one();
    tracing::info!(%cid, "artifact filled");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use ghostrack_artifact_wire::Holder;

    fn peer(name: &str, store: Option<Uuid>, seen: Option<DateTime<Utc>>) -> Peer {
        Peer {
            node_id: Uuid::now_v7(),
            name: name.to_owned(),
            origin: format!("https://radicle-ci-artifacts-{name}.example.org"),
            endpoint_key: None,
            store_id: store,
            ipv4: None,
            iroh_port: None,
            seen_at: seen,
        }
    }

    fn info(holders: Vec<Holder>) -> ObjectInfo {
        ObjectInfo {
            cid: "bafk".to_owned(),
            kind: Kind::Blob,
            bytes: 1,
            holders,
        }
    }

    fn holder(node_id: Uuid, tier: &str, store_id: Option<Uuid>) -> Holder {
        Holder {
            node_id,
            tier: tier.to_owned(),
            store_id,
        }
    }

    /// A peer a fill can dial: with an endpoint key.
    fn dialable(name: &str, seen: Option<DateTime<Utc>>) -> Peer {
        let mut peer = peer(name, None, seen);
        let secret = iroh::SecretKey::from_bytes(&[7; 32]);
        peer.endpoint_key = Some(ghostrack_artifact_wire::key_hex(secret.public().as_bytes()));
        peer
    }

    #[test]
    fn a_redirect_goes_only_where_a_store_holds_it_and_never_while_a_source_is_here() {
        let me = Uuid::now_v7();
        let own = Uuid::now_v7();
        let other = Uuid::now_v7();
        let now = Utc::now();
        let b = peer("b", Some(other), Some(now));
        let target = |own_store, info: &ObjectInfo, peers: &[Peer]| {
            redirect_target(me, own_store, info, peers, &HashMap::new(), now).map(|peer| peer.name)
        };
        let elsewhere = holder(b.node_id, "backing", Some(other));
        let peers = [b.clone()];
        assert_eq!(
            target(None, &info(vec![elsewhere.clone()]), &peers).as_deref(),
            Some("b")
        );
        // The own store holds it, or another node online locally: filled
        // here.
        let own_copy = holder(Uuid::now_v7(), "backing", Some(own));
        let held = info(vec![elsewhere.clone(), own_copy.clone()]);
        assert_eq!(target(Some(own), &held, &peers), None);
        assert!(has_source(me, Some(own), &held, &peers, now));
        let x = dialable("x", Some(now - TimeDelta::minutes(4)));
        let local = info(vec![elsewhere.clone(), holder(x.node_id, "local", None)]);
        assert_eq!(target(Some(own), &local, &[b.clone(), x.clone()]), None);
        // But not one that is down, that a fill cannot dial, or that is
        // not listed: the miss goes to b.
        let mut down = x.clone();
        down.seen_at = Some(now - TimeDelta::minutes(20));
        let mut keyless = x.clone();
        keyless.endpoint_key = None;
        for holders in [
            vec![b.clone(), down],
            vec![b.clone(), keyless],
            vec![b.clone()],
        ] {
            assert!(!has_source(me, Some(own), &local, &holders, now));
            assert_eq!(target(Some(own), &local, &holders).as_deref(), Some("b"));
        }
        // Only the own store, or only the node itself, holds it.
        let mine = peer("mine", Some(own), Some(now));
        assert_eq!(
            target(Some(own), &info(vec![own_copy.clone()]), &[mine]),
            None
        );
        let me_holding = info(vec![
            holder(me, "local", None),
            holder(me, "backing", Some(other)),
        ]);
        let mut itself = peer("itself", Some(other), Some(now));
        itself.node_id = me;
        assert_eq!(target(None, &me_holding, &[itself]), None);
        // But a fill that found nothing here goes past its own sources.
        assert_eq!(
            target_elsewhere(me, Some(own), &held, &peers, &HashMap::new(), now)
                .map(|peer| peer.name)
                .as_deref(),
            Some("b")
        );
        // A target is online when its list was fetched: seen in the 5
        // minutes before it. Not one seen earlier, or never.
        for (seen, found) in [
            (Some(now - TimeDelta::minutes(4)), Some("b")),
            (Some(now - TimeDelta::minutes(6)), None),
            (None, None),
        ] {
            let b = peer("b", Some(other), seen);
            let held = info(vec![holder(b.node_id, "backing", Some(other))]);
            assert_eq!(target(None, &held, &[b]).as_deref(), found, "{seen:?}");
        }
        // Another node on the holder's store serves it too.
        let writer = Uuid::now_v7();
        let shared = peer("c", Some(other), Some(now));
        assert_eq!(
            target(
                None,
                &info(vec![holder(writer, "backing", Some(other))]),
                &[shared]
            )
            .as_deref(),
            Some("c")
        );
        // A peer that only holds it locally is no target.
        let local_only = peer("d", None, Some(now));
        assert_eq!(
            target(
                None,
                &info(vec![holder(local_only.node_id, "local", None)]),
                &[local_only]
            ),
            None
        );
    }

    #[test]
    fn the_nearest_target_is_taken_then_the_first_by_name() {
        let me = Uuid::now_v7();
        let store = Uuid::now_v7();
        let now = Utc::now();
        let [x, y, z] = ["x", "y", "z"].map(|name| peer(name, Some(store), Some(now)));
        let held = info(vec![holder(Uuid::now_v7(), "backing", Some(store))]);
        let peers = [z.clone(), y.clone(), x.clone()];
        let pick = |rtts: &HashMap<Uuid, Duration>| {
            redirect_target(me, None, &held, &peers, rtts, now).map(|peer| peer.name)
        };
        assert_eq!(pick(&HashMap::new()).as_deref(), Some("x"));
        let mut rtts = HashMap::from([(z.node_id, Duration::from_millis(30))]);
        assert_eq!(pick(&rtts).as_deref(), Some("z"));
        rtts.insert(y.node_id, Duration::from_millis(10));
        assert_eq!(pick(&rtts).as_deref(), Some("y"));
    }
}
