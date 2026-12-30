//! The node in-process: its local tier, a fake S3 server on a loopback
//! port, a fake node API with the backend's store-reference rules, and
//! peers over iroh on loopback with relays off.
use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Body;
use axum::extract::{Path as UrlPath, Query, State};
use axum::http::{Method, Request, StatusCode, header};
use axum::response::IntoResponse as _;
use bytes::Bytes;
use chrono::{TimeDelta, Utc};
use ed25519_dalek::SigningKey;
use futures_util::future::BoxFuture;
use ghostrack_artifact_cid::Collection;
use ghostrack_artifact_wire::grants::{self, Grant, GrantArtifact};
use ghostrack_artifact_wire::{
    Added, Deletions, Failure, Holder, Holdings, Kind, ObjectInfo, Orphan, Orphans, Peer, Peers,
    Released, Retained, StoreCall, SyncDone, UploadComplete, Want, Wants, cid_text,
};
use iroh_blobs::Hash;
use tower::ServiceExt as _;
use uuid::Uuid;

use super::address::DirectAddress;
use super::backing::{Backing, BackingError, Lane, ObjectStore};
use super::client::{Backend, CallError};
use super::config::Limits;
use super::local::{Commit, Deletion, Entry, Full, Job, Local, Staged, blob_disk_bytes};
use super::s3::S3;
use super::upload::{Refused, Uploaded, parse_tar};
use super::{GrantKeyCache, Node, Parts, queue, router};

// The fake S3 server.

#[derive(Default)]
struct S3State {
    objects: BTreeMap<String, Vec<u8>>,
    /// Every request: method and key.
    log: Vec<(String, String)>,
}

#[derive(Clone, Default)]
struct FakeS3 {
    state: Arc<Mutex<S3State>>,
    down: Arc<AtomicBool>,
    /// PUTs answer 507 while set.
    full: Arc<AtomicBool>,
    /// PUTs answer 507 until the next DELETE frees room.
    full_until_delete: Arc<AtomicBool>,
}

impl FakeS3 {
    fn keys(&self) -> Vec<String> {
        self.state.lock().unwrap().objects.keys().cloned().collect()
    }

    fn log(&self) -> Vec<(String, String)> {
        self.state.lock().unwrap().log.clone()
    }

    fn clear_log(&self) {
        self.state.lock().unwrap().log.clear();
    }
}

async fn s3_object(
    State(s3): State<FakeS3>,
    method: Method,
    UrlPath((_bucket, key)): UrlPath<(String, String)>,
    body: Bytes,
) -> axum::response::Response {
    if s3.down.load(Ordering::SeqCst) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let mut state = s3.state.lock().unwrap();
    state.log.push((method.to_string(), key.clone()));
    match method {
        Method::PUT => {
            if s3.full.load(Ordering::SeqCst) || s3.full_until_delete.load(Ordering::SeqCst) {
                return StatusCode::INSUFFICIENT_STORAGE.into_response();
            }
            state.objects.insert(key, body.to_vec());
            StatusCode::OK.into_response()
        }
        Method::GET => match state.objects.get(&key) {
            Some(bytes) => (StatusCode::OK, bytes.clone()).into_response(),
            None => StatusCode::NOT_FOUND.into_response(),
        },
        Method::HEAD => match state.objects.get(&key) {
            Some(bytes) => (
                StatusCode::OK,
                [(header::CONTENT_LENGTH, bytes.len().to_string())],
            )
                .into_response(),
            None => StatusCode::NOT_FOUND.into_response(),
        },
        Method::DELETE => {
            s3.full_until_delete.store(false, Ordering::SeqCst);
            state.objects.remove(&key);
            StatusCode::NO_CONTENT.into_response()
        }
        _ => StatusCode::METHOD_NOT_ALLOWED.into_response(),
    }
}

async fn s3_list(
    State(s3): State<FakeS3>,
    Query(query): Query<HashMap<String, String>>,
) -> axum::response::Response {
    if s3.down.load(Ordering::SeqCst) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let prefix = query.get("prefix").cloned().unwrap_or_default();
    let state = s3.state.lock().unwrap();
    let mut xml = String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
    for key in state.objects.keys().filter(|key| key.starts_with(&prefix)) {
        let _ = write!(xml, "<Contents><Key>{key}</Key></Contents>");
    }
    xml.push_str("</ListBucketResult>");
    (StatusCode::OK, xml).into_response()
}

async fn fake_s3() -> (FakeS3, Arc<dyn ObjectStore>) {
    let s3 = FakeS3::default();
    let app = axum::Router::new()
        .route("/{bucket}", axum::routing::get(s3_list))
        .route("/{bucket}/{*key}", axum::routing::any(s3_object))
        .layer(axum::extract::DefaultBodyLimit::max(64 << 20))
        .with_state(s3.clone());
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await });
    let client = S3::new(
        &format!("http://{address}/"),
        "artifacts",
        "test-1",
        "access".to_owned().into(),
        "secret".to_owned().into(),
    )
    .unwrap();
    (s3, Arc::new(client))
}

// The fake node API, with the backend's store-reference rules.

#[derive(Clone, Debug)]
struct FakeNode {
    name: String,
    store: Option<Uuid>,
    endpoint_key: Option<String>,
    iroh_port: Option<u16>,
    revoked: bool,
    /// When it was made, on the fake's clock.
    created: u64,
    /// Its address in `GET /node`; none as an older backend answers.
    ipv4: Option<Ipv4Addr>,
    /// Its last heartbeat.
    seen: Option<chrono::DateTime<Utc>>,
    /// Each heartbeat's IPFS peer ID.
    ipfs_peer_ids: Vec<Option<String>>,
}

#[derive(Default)]
struct ApiState {
    nodes: HashMap<Uuid, FakeNode>,
    grants: HashMap<Uuid, Vec<GrantArtifact>>,
    keys: Vec<(Uuid, ed25519_dalek::VerifyingKey)>,
    objects: HashMap<String, (Kind, u64)>,
    /// (node, cid, tier) → state.
    holdings: HashMap<(Uuid, String, String), String>,
    /// (store, cid) → deleting node, or none while live.
    copies: HashMap<(Uuid, String), Option<Uuid>>,
    /// Every call: node and path.
    log: Vec<(Uuid, String)>,
    /// Listed as orphans whatever their row says: a listing the rows
    /// changed after.
    stale_orphans: Vec<Orphan>,
    /// The fake's clock, a step per node made or CID published.
    clock: u64,
    /// Publications: CID and when, in order.
    published: Vec<(String, u64)>,
    /// (node, cid) → `done` or `skipped`.
    syncs: HashMap<(Uuid, String), String>,
    /// Offered to every node whatever the rows say.
    extra_wants: Vec<Want>,
    /// Released everywhere: `GET /objects` answers 404, and `GET /deletions`
    /// lists those a node holds.
    released: Vec<String>,
    /// `POST /ipfs`: each CID's `UnixFS` root, and the nodes that reported it
    /// while holding it.
    ipfs: HashMap<String, String>,
    ipfs_indexes: std::collections::HashSet<(Uuid, String)>,
}

#[derive(Default)]
struct FakeApi {
    state: Mutex<ApiState>,
    down: AtomicBool,
    /// What each call waits first, in milliseconds: with `down`, a
    /// backend that does not answer.
    silent_ms: std::sync::atomic::AtomicU64,
}

struct FakeClient {
    api: Arc<FakeApi>,
    node: Uuid,
}

fn refused(status: u16, code: &str) -> CallError {
    CallError::Refused {
        status,
        code: code.to_owned(),
    }
}

impl FakeApi {
    fn client(self: &Arc<Self>, node: Uuid) -> Arc<dyn Backend> {
        Arc::new(FakeClient {
            api: Arc::clone(self),
            node,
        })
    }

    fn add_node(&self, node: Uuid, name: &str, store: Option<Uuid>) {
        let mut state = self.state.lock().unwrap();
        state.clock += 1;
        let created = state.clock;
        state.nodes.insert(
            node,
            FakeNode {
                name: name.to_owned(),
                store,
                endpoint_key: None,
                iroh_port: None,
                revoked: false,
                created,
                ipv4: None,
                seen: None,
                ipfs_peer_ids: Vec::new(),
            },
        );
    }

    /// The IPFS peer IDs a node's heartbeats carried.
    fn ipfs_peer_ids(&self, node: Uuid) -> Vec<Option<String>> {
        self.state.lock().unwrap().nodes[&node]
            .ipfs_peer_ids
            .clone()
    }

    fn sync_of(&self, node: Uuid, cid: &str) -> Option<String> {
        self.state
            .lock()
            .unwrap()
            .syncs
            .get(&(node, cid.to_owned()))
            .cloned()
    }

    /// The backend's `GET /sync/wants` rules over the fake's rows: what
    /// another unrevoked node with an endpoint key holds locally, a page
    /// of `limit` after the CID `after`, and the next page's CID.
    fn wants(state: &ApiState, node: Uuid, limit: usize, after: Option<&str>) -> Wants {
        let me = &state.nodes[&node];
        let fetchable = |cid: &str| {
            state.holdings.iter().any(|((holder, held, tier), live)| {
                held == cid
                    && *holder != node
                    && tier == "local"
                    && live == "live"
                    && state
                        .nodes
                        .get(holder)
                        .is_some_and(|n| !n.revoked && n.endpoint_key.is_some())
            })
        };
        let mut seen = std::collections::HashSet::new();
        let mut wants: Vec<Want> = state.extra_wants.clone();
        for (cid, at) in state.published.iter().rev() {
            if !seen.insert(cid.clone()) {
                continue;
            }
            let own = state
                .holdings
                .iter()
                .any(|((holder, held, _), live)| *holder == node && held == cid && live == "live");
            let in_store = me
                .store
                .is_some_and(|store| state.copies.get(&(store, cid.clone())) == Some(&None));
            if state.syncs.contains_key(&(node, cid.clone()))
                || own
                || in_store
                || !fetchable(cid)
                || (me.store.is_none() && *at < me.created)
            {
                continue;
            }
            let (kind, bytes) = state.objects[cid];
            wants.push(Want {
                cid: cid.clone(),
                kind,
                bytes,
            });
        }
        if let Some(after) = after {
            let at = wants
                .iter()
                .position(|want| want.cid == after)
                .map_or(0, |at| at + 1);
            wants.drain(..at);
        }
        let next = (wants.len() > limit).then(|| wants[limit - 1].cid.clone());
        wants.truncate(limit);
        Wants { wants, next }
    }

    fn calls(&self, path_prefix: &str) -> usize {
        self.state
            .lock()
            .unwrap()
            .log
            .iter()
            .filter(|(_, path)| path.starts_with(path_prefix))
            .count()
    }

    fn holding(&self, node: Uuid, cid: &str, tier: &str) -> Option<String> {
        self.state
            .lock()
            .unwrap()
            .holdings
            .get(&(node, cid.to_owned(), tier.to_owned()))
            .cloned()
    }

    /// The store's copy: `Some(None)` live, `Some(Some(node))` being deleted.
    #[allow(clippy::option_option)]
    fn copy(&self, store: Uuid, cid: &str) -> Option<Option<Uuid>> {
        self.state
            .lock()
            .unwrap()
            .copies
            .get(&(store, cid.to_owned()))
            .copied()
    }

    #[allow(clippy::too_many_lines)]
    fn answer(
        &self,
        node: Uuid,
        method: &Method,
        path: &str,
        body: Option<&[u8]>,
    ) -> Result<Vec<u8>, CallError> {
        let mut state = self.state.lock().unwrap();
        state.log.push((node, path.to_owned()));
        let me = state
            .nodes
            .get(&node)
            .cloned()
            .ok_or(refused(401, "unauthorized"))?;
        if me.revoked {
            return Err(refused(401, "unauthorized"));
        }
        let json = |value: &dyn erased::Json| Ok(value.bytes());
        let parse_call = || -> Result<StoreCall, CallError> {
            serde_json::from_slice(body.unwrap_or_default())
                .map_err(|_| refused(400, "invalid_request"))
        };
        if let Some(rest) = path.strip_prefix("/stores/") {
            let (store, call) = rest.split_once('/').unwrap();
            let store: Uuid = store.parse().unwrap();
            if me.store != Some(store) {
                return Err(refused(403, "wrong_store"));
            }
            let held_by_others = |state: &ApiState, cid: &str| {
                state.holdings.iter().any(|((holder, held, tier), _)| {
                    *holder != node
                        && held == cid
                        && tier == "backing"
                        && state
                            .nodes
                            .get(holder)
                            .is_some_and(|other| other.store == Some(store) && !other.revoked)
                })
            };
            return match call {
                "retain" => {
                    let call = parse_call()?;
                    match state.objects.get(&call.cid) {
                        None => return Err(refused(404, "unknown_object")),
                        Some((_, bytes)) if Some(*bytes) != call.bytes => {
                            return Err(refused(400, "invalid_request"));
                        }
                        Some(_) => {}
                    }
                    let key = (store, call.cid.clone());
                    match state.copies.get(&key).copied() {
                        Some(Some(deleting)) => {
                            let gone = state.nodes.get(&deleting).is_none_or(|n| n.revoked);
                            if deleting == node || gone {
                                state.copies.insert(key, Some(node));
                                return Err(refused(409, "finish_delete"));
                            }
                            return Err(refused(409, "deleting"));
                        }
                        _ => {
                            state.copies.insert(key, None);
                        }
                    }
                    let holding = state
                        .holdings
                        .entry((node, call.cid, "backing".into()))
                        .or_insert_with(|| "writing".into())
                        .clone();
                    json(&Retained { state: holding })
                }
                "stored" => {
                    let call = parse_call()?;
                    if state.copies.get(&(store, call.cid.clone())) != Some(&None) {
                        return Err(refused(409, "not_retained"));
                    }
                    match state.holdings.get_mut(&(node, call.cid, "backing".into())) {
                        Some(holding) => *holding = "live".into(),
                        None => return Err(refused(409, "not_retained")),
                    }
                    json(&serde_json::json!({}))
                }
                "release" => {
                    let call = parse_call()?;
                    state
                        .holdings
                        .remove(&(node, call.cid.clone(), "backing".into()));
                    let key = (store, call.cid.clone());
                    let delete = match state.copies.get(&key).copied() {
                        None => false,
                        Some(Some(deleting)) => deleting == node,
                        Some(None) => {
                            let held = held_by_others(&state, &call.cid);
                            if !held {
                                state.copies.insert(key, Some(node));
                            }
                            !held
                        }
                    };
                    json(&Released { delete })
                }
                "deleted" => {
                    let call = parse_call()?;
                    let key = (store, call.cid);
                    match state.copies.get(&key).copied() {
                        None => {}
                        Some(Some(deleting)) if deleting == node => {
                            state.copies.remove(&key);
                        }
                        Some(_) => return Err(refused(409, "not_deleting")),
                    }
                    json(&serde_json::json!({}))
                }
                "orphans" => {
                    let orphans = state
                        .copies
                        .iter()
                        .filter(|((s, _), deleting)| {
                            *s == store
                                && deleting.is_some_and(|deleting| {
                                    state.nodes.get(&deleting).is_none_or(|n| n.revoked)
                                })
                        })
                        .map(|((_, cid), _)| Orphan {
                            cid: cid.clone(),
                            bytes: state.objects[cid].1,
                        })
                        .chain(state.stale_orphans.iter().cloned())
                        .collect();
                    json(&Orphans { orphans })
                }
                _ => Err(refused(404, "not_found")),
            };
        }
        if let Some(cid) = path.strip_prefix("/objects/") {
            let Some((kind, bytes)) = state
                .objects
                .get(cid)
                .copied()
                .filter(|_| !state.released.iter().any(|released| released == cid))
            else {
                return Err(refused(404, "unknown_object"));
            };
            let holders = state
                .holdings
                .iter()
                .filter(|((holder, held, _), live)| {
                    held == cid
                        && *live == "live"
                        && state.nodes.get(holder).is_some_and(|n| !n.revoked)
                })
                .map(|((holder, _, tier), _)| Holder {
                    node_id: *holder,
                    tier: tier.clone(),
                    store_id: state.nodes[holder].store,
                })
                .collect();
            return json(&ObjectInfo {
                cid: cid.to_owned(),
                kind,
                bytes,
                holders,
            });
        }
        if path.starts_with("/deletions?limit=") {
            let cids = state
                .released
                .iter()
                .filter(|cid| {
                    state
                        .holdings
                        .keys()
                        .any(|(holder, held, _)| *holder == node && held == *cid)
                })
                .cloned()
                .collect();
            return json(&Deletions { cids });
        }
        if let Some(query) = path.strip_prefix("/sync/wants?limit=") {
            let (limit, after) = match query.split_once("&after=") {
                Some((limit, after)) => (limit, Some(after)),
                None => (query, None),
            };
            let limit: usize = limit.parse().map_err(|_| refused(400, "invalid_request"))?;
            return json(&Self::wants(&state, node, limit, after));
        }
        match (method.as_str(), path) {
            ("POST", "/sync/done") => {
                let report: SyncDone = serde_json::from_slice(body.unwrap_or_default()).unwrap();
                let reported = report
                    .done
                    .into_iter()
                    .map(|cid| (cid, "done"))
                    .chain(report.skipped.into_iter().map(|cid| (cid, "skipped")));
                for (cid, how) in reported {
                    state
                        .syncs
                        .entry((node, cid))
                        .or_insert_with(|| how.to_owned());
                }
                json(&serde_json::json!({}))
            }
            ("GET", "/node") => json(&ghostrack_artifact_wire::NodeIdentity {
                node_id: node,
                name: me.name.clone(),
                origin: format!("https://radicle-ci-artifacts-{}.example.org", me.name),
                store_id: me.store,
                store_kind: me.store.map(|_| "s3".to_owned()),
                ipv4: me.ipv4,
            }),
            ("POST", "/heartbeat") => {
                let beat: ghostrack_artifact_wire::Heartbeat =
                    serde_json::from_slice(body.unwrap_or_default()).unwrap();
                let record = state.nodes.get_mut(&node).unwrap();
                if record
                    .endpoint_key
                    .as_ref()
                    .is_some_and(|key| *key != beat.endpoint_key)
                {
                    return Err(refused(409, "endpoint_key_changed"));
                }
                record.endpoint_key = Some(beat.endpoint_key);
                record.iroh_port = beat.iroh_port;
                record.seen = Some(Utc::now());
                record.ipfs_peer_ids.push(beat.ipfs_peer_id);
                json(&serde_json::json!({}))
            }
            ("GET", "/grant-keys") => json(&super::grant_keys_of(&state.keys)),
            ("GET", "/peers") => json(&Peers {
                peers: state
                    .nodes
                    .iter()
                    .filter(|(id, n)| **id != node && !n.revoked)
                    .map(|(id, n)| Peer {
                        node_id: *id,
                        name: n.name.clone(),
                        origin: format!("https://radicle-ci-artifacts-{}.example.org", n.name),
                        endpoint_key: n.endpoint_key.clone(),
                        store_id: n.store,
                        ipv4: Some("127.0.0.1".into()),
                        iroh_port: n.iroh_port,
                        seen_at: n.seen,
                    })
                    .collect(),
            }),
            ("POST", "/holdings") => {
                let report: Holdings = serde_json::from_slice(body.unwrap_or_default()).unwrap();
                for cid in report.removed {
                    state.holdings.remove(&(node, cid, "local".into()));
                }
                for Added { cid, .. } in report.added {
                    if state.objects.contains_key(&cid) {
                        state
                            .holdings
                            .insert((node, cid, "local".into()), "live".into());
                    }
                }
                json(&serde_json::json!({}))
            }
            ("POST", "/ipfs") => {
                let report: ghostrack_artifact_wire::IpfsReport =
                    serde_json::from_slice(body.unwrap_or_default()).unwrap();
                let mut differs = false;
                for indexed in report.indexed {
                    if !state.objects.contains_key(&indexed.cid) {
                        continue;
                    }
                    let stored = state
                        .ipfs
                        .entry(indexed.cid.clone())
                        .or_insert_with(|| indexed.ipfs_cid.clone());
                    if *stored != indexed.ipfs_cid {
                        differs = true;
                        continue;
                    }
                    if state
                        .holdings
                        .contains_key(&(node, indexed.cid.clone(), "local".into()))
                    {
                        state.ipfs_indexes.insert((node, indexed.cid));
                    }
                }
                if differs {
                    return Err(refused(409, "ipfs_cid_differs"));
                }
                json(&serde_json::json!({}))
            }
            ("POST", "/uploads/complete") => {
                let complete: UploadComplete =
                    serde_json::from_slice(body.unwrap_or_default()).unwrap();
                let Some(artifacts) = state.grants.get(&complete.grant_id) else {
                    return Err(refused(404, "unknown_grant"));
                };
                let Some(artifact) = artifacts.iter().find(|a| a.cid == complete.cid).cloned()
                else {
                    return Err(refused(404, "unknown_object"));
                };
                state
                    .objects
                    .entry(artifact.cid.clone())
                    .or_insert((artifact.kind, artifact.bytes));
                state.clock += 1;
                let at = state.clock;
                state.published.push((artifact.cid, at));
                json(&serde_json::json!({}))
            }
            _ => Err(refused(404, "not_found")),
        }
    }
}

mod erased {
    pub trait Json {
        fn bytes(&self) -> Vec<u8>;
    }

    impl<T: serde::Serialize> Json for T {
        fn bytes(&self) -> Vec<u8> {
            serde_json::to_vec(self).unwrap()
        }
    }
}

impl Backend for FakeClient {
    fn call(
        &self,
        method: Method,
        path: String,
        body: Option<Vec<u8>>,
    ) -> BoxFuture<'_, Result<Vec<u8>, CallError>> {
        Box::pin(async move {
            let silent = self.api.silent_ms.load(Ordering::SeqCst);
            if silent > 0 {
                tokio::time::sleep(Duration::from_millis(silent)).await;
            }
            if self.api.down.load(Ordering::SeqCst) {
                return Err(CallError::Unavailable);
            }
            self.api.answer(self.node, &method, &path, body.as_deref())
        })
    }
}

// Nodes.

struct TestNode {
    node: Arc<Node>,
    router: axum::Router,
    /// The shared download domain's listener.
    public: axum::Router,
    root: tempfile::TempDir,
    iroh: Option<iroh::protocol::Router>,
    /// Whether the importer runs: an upload's helpers then wait for its import.
    importing: bool,
    /// Stops the node's tasks when sent or dropped.
    stop: tokio::sync::watch::Sender<bool>,
}

impl TestNode {
    /// Start the IPFS indexer.
    fn start_indexer(&self) {
        tokio::spawn(super::ipfs::indexer(
            Arc::clone(&self.node),
            self.stop.subscribe(),
        ));
    }

    /// Start the importer of a node made without one.
    fn start_importer(&mut self) {
        assert!(!self.importing);
        self.importing = true;
        tokio::spawn(super::upload::importer(
            Arc::clone(&self.node),
            self.stop.subscribe(),
        ));
    }
}

struct Setup<'a> {
    api: &'a Arc<FakeApi>,
    name: &'a str,
    limit: u64,
    backing: Option<(Uuid, Arc<dyn ObjectStore>, Option<u64>)>,
    iroh: bool,
    max_readers: usize,
    /// Each chunk group its iroh provider sends waits this long.
    throttle: Option<Duration>,
    /// How long a reader's fill runs on unfollowed, when not the node's.
    read_grace: Option<Duration>,
    /// Whether the importer starts with the node.
    importer: bool,
    /// Whether the IPFS indexer starts with the node: `[ipfs]`.
    ipfs: bool,
    /// The node's root, when not a new one: a restart.
    root: Option<tempfile::TempDir>,
}

async fn node(setup: Setup<'_>) -> TestNode {
    let root = setup.root.unwrap_or_else(|| tempfile::tempdir().unwrap());
    let node_id = Uuid::now_v7();
    setup
        .api
        .add_node(node_id, setup.name, setup.backing.as_ref().map(|b| b.0));
    let backing = setup
        .backing
        .map(|(store, objects, limit)| Arc::new(Backing::new(store, objects, "p", limit)));
    let (local, _) = Local::open(
        root.path(),
        setup.limit,
        backing.is_some(),
        Duration::from_secs(1),
    )
    .await
    .unwrap();
    let local = Arc::new(local);
    let readers = Arc::new(tokio::sync::Semaphore::new(setup.max_readers));
    let iroh = if setup.iroh {
        let mut seed = [0_u8; 32];
        rand_core::RngCore::fill_bytes(&mut rand_core::OsRng, &mut seed);
        let secret = iroh::SecretKey::from_bytes(&seed);
        Some(
            super::start_iroh_throttled(
                secret,
                SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
                &DirectAddress::new(None, 0),
                &[],
                &[],
                &local,
                Arc::clone(&readers),
                setup.max_readers,
                setup.throttle,
            )
            .await
            .unwrap(),
        )
    } else {
        None
    };
    let iroh_port = iroh
        .as_ref()
        .map_or(1, |router| router.endpoint().bound_sockets()[0].port());
    let keys = GrantKeyCache::load(Some(root.path().join("grant-keys.json")));
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let mut built = Node::new(Parts {
        node_id,
        name: setup.name.to_owned(),
        origin: format!("https://radicle-ci-artifacts-{}.example.org", setup.name),
        local,
        backing,
        backend: setup.api.client(node_id),
        keys,
        limits: Limits::default(),
        endpoint: iroh.as_ref().map(|router| router.endpoint().clone()),
        direct: DirectAddress::new(None, iroh_port),
        identity_file: Some(root.path().join(super::IDENTITY_FILE)),
        stopped,
        readers,
    });
    if let Some(grace) = setup.read_grace {
        built.read_grace = grace;
    }
    built.import_retry = Duration::from_millis(100);
    built.index_retry = Duration::from_millis(100);
    let node = Arc::new(built);
    node.heartbeat().await.unwrap();
    node.refresh_keys().await.unwrap();
    let mut made = TestNode {
        router: router(Arc::clone(&node)),
        public: super::public_router(Arc::clone(&node)),
        node,
        root,
        iroh,
        importing: false,
        stop,
    };
    if setup.importer {
        made.start_importer();
    }
    if setup.ipfs {
        made.start_indexer();
    }
    made
}

fn plain(api: &Arc<FakeApi>, name: &'static str, limit: u64) -> Setup<'static> {
    // The API outlives every node of a test.
    let api: &'static Arc<FakeApi> = Box::leak(Box::new(Arc::clone(api)));
    Setup {
        api,
        name,
        limit,
        backing: None,
        iroh: false,
        max_readers: Limits::default().max_readers,
        throttle: None,
        read_grace: None,
        importer: true,
        ipfs: false,
        root: None,
    }
}

/// A grant key the fake backend serves.
fn grant_key(api: &FakeApi) -> (Uuid, SigningKey) {
    let key = SigningKey::from_bytes(&[3; 32]);
    let key_id = Uuid::from_u128(77);
    let mut state = api.state.lock().unwrap();
    if !state.keys.iter().any(|(id, _)| *id == key_id) {
        state.keys.push((key_id, key.verifying_key()));
    }
    (key_id, key)
}

/// A grant for `artifact`: its ID and its authorization.
fn grant(api: &FakeApi, artifact: GrantArtifact, life: TimeDelta) -> (Uuid, String) {
    let (grant_id, mut authorizations) = grant_of_several(api, vec![artifact], life);
    (grant_id, authorizations.remove(0))
}

/// A grant for `artifacts`: its ID and each one's own authorization.
fn grant_of_several(
    api: &FakeApi,
    artifacts: Vec<GrantArtifact>,
    life: TimeDelta,
) -> (Uuid, Vec<String>) {
    let (key_id, key) = grant_key(api);
    let grant_id = Uuid::now_v7();
    let expires_at = Utc::now() + life;
    let authorizations = artifacts
        .iter()
        .map(|artifact| {
            let grant = Grant {
                v: grants::VERSION,
                grant_id,
                key_id,
                account: Some(Uuid::from_u128(5)),
                rid: None,
                commit: None,
                expires_at,
                artifact: artifact.clone(),
            };
            format!("Grant {}", grants::sign(&key, &grant).unwrap())
        })
        .collect();
    api.state.lock().unwrap().grants.insert(grant_id, artifacts);
    (grant_id, authorizations)
}

fn blob_artifact(data: &[u8]) -> GrantArtifact {
    GrantArtifact {
        cid: cid_text(Kind::Blob, blake3::hash(data).as_bytes()),
        kind: Kind::Blob,
        bytes: data.len() as u64,
        name: "a.bin".into(),
    }
}

async fn send(
    router: &axum::Router,
    method: Method,
    path: &str,
    headers: &[(&str, &str)],
    body: Vec<u8>,
) -> (StatusCode, axum::http::HeaderMap, Vec<u8>) {
    let mut request = Request::builder().method(method).uri(path);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let response = router
        .clone()
        .oneshot(request.body(Body::from(body)).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = axum::body::to_bytes(response.into_body(), 64 << 20)
        .await
        .unwrap();
    (status, headers, bytes.to_vec())
}

/// An upload, its import waited for when the importer runs.
async fn upload(
    node: &TestNode,
    cid: &str,
    authorization: &str,
    body: Vec<u8>,
) -> (StatusCode, String) {
    let answer = upload_staged(node, cid, authorization, body).await;
    if answer.0 == StatusCode::CREATED && node.importing {
        imported(node, cid).await;
    }
    answer
}

/// An upload, answered once it is staged.
async fn upload_staged(
    node: &TestNode,
    cid: &str,
    authorization: &str,
    body: Vec<u8>,
) -> (StatusCode, String) {
    let (status, _, body) = send(
        &node.router,
        Method::PUT,
        &format!("/v1/uploads/{cid}"),
        &[("authorization", authorization)],
        body,
    )
    .await;
    let code = serde_json::from_slice::<Failure>(&body)
        .map(|failure| failure.code)
        .unwrap_or_default();
    (status, code)
}

/// Wait for the importer to take the CID's staged upload.
async fn imported(node: &TestNode, cid: &str) {
    for _ in 0..400 {
        if node.node.local.catalog.staged_by(cid).unwrap().is_none() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("{cid} was never imported");
}

/// A blob's download on the node's own listener, which never redirects.
async fn download(node: &TestNode, cid: &str) -> (StatusCode, Vec<u8>) {
    let (status, _, body) = send(
        &node.router,
        Method::GET,
        &format!("/{cid}/a.bin"),
        &[],
        vec![],
    )
    .await;
    (status, body)
}

/// Put `data` in the local tier directly, as an upload or fill would.
async fn put(local: &Local, data: &[u8], pending: bool, at: chrono::DateTime<Utc>) -> String {
    let tag = local.store.add_slice(data).temp_tag().await.unwrap();
    let cid = cid_text(Kind::Blob, tag.hash().as_bytes());
    let entry = Entry {
        cid: cid.clone(),
        kind: Kind::Blob,
        bytes: data.len() as u64,
        disk_bytes: blob_disk_bytes(data.len() as u64),
        stored_at: at,
        local: true,
        backing: None,
        persist_pending: pending,
        backing_stored_at: None,
    };
    local.install(&entry, None, pending).await.unwrap();
    cid
}

fn bytes_of(seed: u8, length: usize) -> Vec<u8> {
    (0..length)
        .map(|i| seed.wrapping_add(u8::try_from(i % 251).unwrap()))
        .collect()
}

/// A tar of `members` as ghost-admin writes one.
fn tar_of(members: &[(&str, &[u8])]) -> Vec<u8> {
    let mut builder = tar::Builder::new(Vec::new());
    for (name, data) in members {
        let mut header = tar::Header::new_gnu();
        header.set_size(data.len() as u64);
        header.set_mode(0o644);
        header.set_entry_type(tar::EntryType::Regular);
        builder.append_data(&mut header, name, *data).unwrap();
    }
    builder.into_inner().unwrap()
}

/// A tar with one raw entry: its name's bytes as given, unchecked.
fn raw_tar(name: &[u8], kind: tar::EntryType, data: &[u8]) -> Vec<u8> {
    let mut header = tar::Header::new_old();
    header.as_old_mut().name[..name.len()].copy_from_slice(name);
    header.set_size(data.len() as u64);
    header.set_mode(0o644);
    header.set_entry_type(kind);
    header.set_cksum();
    let mut builder = tar::Builder::new(Vec::new());
    builder.append(&header, data).unwrap();
    builder.into_inner().unwrap()
}

fn collection_artifact(members: &[(&str, &[u8])]) -> GrantArtifact {
    let collection = Collection::new(
        members
            .iter()
            .map(|(name, data)| ((*name).to_owned(), *blake3::hash(data).as_bytes()))
            .collect(),
    );
    GrantArtifact {
        cid: collection.cid(),
        kind: Kind::Collection,
        bytes: members.iter().map(|(_, data)| data.len() as u64).sum(),
        name: "dir".into(),
    }
}

/// A blob's BAO encoding as iroh-blobs' own store writes it.
async fn bao_of(data: &[u8]) -> Vec<u8> {
    let store = iroh_blobs::store::mem::MemStore::new();
    let tag = store.add_slice(data).temp_tag().await.unwrap();
    store
        .blobs()
        .export_bao(tag.hash(), iroh_blobs::protocol::ChunkRanges::all())
        .bao_to_vec()
        .await
        .unwrap()
}

/// Wait for a fill to install the CID: its readers may finish first.
async fn installed(node: &TestNode, cid: &str) {
    for _ in 0..100 {
        if node.node.local.is_local(cid).unwrap() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{cid} was never installed");
}

/// An answer read frame by frame: its body so far, whether it ended at
/// its length, and when its headers and first bytes came.
struct Fetched {
    status: StatusCode,
    headers: axum::http::HeaderMap,
    body: Vec<u8>,
    complete: bool,
    headers_after: Duration,
    first_bytes_after: Option<Duration>,
    done_after: Duration,
}

async fn fetch_with(
    router: &axum::Router,
    method: Method,
    path: &str,
    headers: &[(&str, &str)],
) -> Fetched {
    use futures_util::StreamExt as _;
    let started = std::time::Instant::now();
    let mut request = Request::builder().method(method).uri(path);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let response = router
        .clone()
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let headers_after = started.elapsed();
    let status = response.status();
    let headers = response.headers().clone();
    let mut frames = response.into_body().into_data_stream();
    let mut body = Vec::new();
    let mut first_bytes_after = None;
    let mut complete = true;
    while let Some(frame) = frames.next().await {
        let Ok(bytes) = frame else {
            complete = false;
            break;
        };
        if !bytes.is_empty() && first_bytes_after.is_none() {
            first_bytes_after = Some(started.elapsed());
        }
        body.extend_from_slice(&bytes);
    }
    if let Some(length) = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok()?.parse::<usize>().ok())
    {
        complete &= body.len() == length;
    }
    Fetched {
        status,
        headers,
        body,
        complete,
        headers_after,
        first_bytes_after,
        done_after: started.elapsed(),
    }
}

async fn fetch(router: &axum::Router, path: &str, headers: &[(&str, &str)]) -> Fetched {
    fetch_with(router, Method::GET, path, headers).await
}

// The local tier.

#[tokio::test]
async fn eviction_takes_the_oldest_first_and_spares_pending_and_read_entries() {
    let root = tempfile::tempdir().unwrap();
    let size = 40_000_usize;
    let disk = blob_disk_bytes(size as u64);
    let (local, _) = Local::open(root.path(), disk * 4, true, Duration::from_secs(1))
        .await
        .unwrap();
    let now = Utc::now();
    let oldest = put(&local, &bytes_of(1, size), false, now - TimeDelta::hours(4)).await;
    let pending = put(&local, &bytes_of(2, size), true, now - TimeDelta::hours(3)).await;
    let read = put(&local, &bytes_of(3, size), false, now - TimeDelta::hours(2)).await;
    let newest = put(&local, &bytes_of(4, size), false, now - TimeDelta::hours(1)).await;
    assert_eq!(local.used().unwrap(), disk * 4);
    let reader = local.read(&read).await.unwrap().unwrap();
    // One more takes the oldest, which is neither pending nor being read.
    let first = local.reserve(disk).await.unwrap();
    assert!(!local.is_local(&oldest).unwrap());
    assert!(local.is_local(&pending).unwrap() && local.is_local(&read).unwrap());
    // Staging counts: the next reservation passes over the pending entry
    // and the open reader, and takes the newest.
    let second = local.reserve(disk).await.unwrap();
    assert!(!local.is_local(&newest).unwrap());
    assert!(local.is_local(&pending).unwrap() && local.is_local(&read).unwrap());
    assert_eq!(local.used().unwrap(), disk * 4);
    // Nothing more can go while the reader holds its entry.
    let refused = local.reserve(disk).await.unwrap_err();
    assert!(refused.downcast_ref::<Full>().is_some());
    // Once the read ends, it can.
    drop(reader);
    assert_eq!(local.readers(&read), 0);
    let third = local.reserve(disk).await.unwrap();
    assert!(!local.is_local(&read).unwrap());
    // The pending entry is never evicted.
    assert!(local.reserve(disk).await.is_err());
    assert!(local.is_local(&pending).unwrap());
    drop((first, second, third));
    // The removals are queued as holding reports, the evicted rows gone.
    let removed: Vec<Job> = local
        .catalog
        .queued()
        .unwrap()
        .into_iter()
        .filter(|job| matches!(job, Job::Removed { .. }))
        .collect();
    assert_eq!(removed.len(), 3);
    assert!(local.catalog.entry(&oldest).unwrap().is_none());
    assert!(local.gc_wanted());
    local.shutdown().await;
}

#[tokio::test]
async fn a_restart_drops_a_tag_written_before_its_catalog_row_and_a_row_without_data() {
    let root = tempfile::tempdir().unwrap();
    let (kept, orphan, lost);
    {
        let (local, _) = Local::open(root.path(), 1 << 30, false, Duration::from_secs(1))
            .await
            .unwrap();
        kept = put(&local, b"kept", false, Utc::now()).await;
        lost = put(&local, b"lost", false, Utc::now()).await;
        // A stop between the import and the catalog write: tagged, no row.
        let tag = local.store.add_slice(b"orphan").temp_tag().await.unwrap();
        orphan = cid_text(Kind::Blob, tag.hash().as_bytes());
        local
            .store
            .tags()
            .set(super::local::tag(&orphan), tag.hash_and_format())
            .await
            .unwrap();
        // A row whose data went: its tag removed behind the catalog's back.
        local
            .store
            .tags()
            .delete(super::local::tag(&lost))
            .await
            .unwrap();
        local.shutdown().await;
    }
    let (local, reconciled) = Local::open(root.path(), 1 << 30, false, Duration::from_secs(1))
        .await
        .unwrap();
    assert_eq!(reconciled.tags, vec![orphan.clone()]);
    assert_eq!(reconciled.entries, vec![lost.clone()]);
    assert!(local.is_local(&kept).unwrap());
    assert!(!local.is_local(&lost).unwrap());
    assert!(local.catalog.entry(&orphan).unwrap().is_none());
    assert!(
        local
            .store
            .tags()
            .get(super::local::tag(&orphan))
            .await
            .unwrap()
            .is_none()
    );
    local.shutdown().await;
}

// Grants and uploads.

#[tokio::test]
async fn uploads_are_refused_without_a_valid_unused_grant_for_the_exact_bytes() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let a = node(plain(&api, "a", 1 << 30)).await;
    let data = bytes_of(9, 100_000);
    let artifact = blob_artifact(&data);
    let cid = artifact.cid.clone();
    // Expired.
    let (_, expired) = grant(&api, artifact.clone(), TimeDelta::seconds(-1));
    assert_eq!(
        upload(&a, &cid, &expired, data.clone()).await,
        (StatusCode::UNAUTHORIZED, "grant_expired".into())
    );
    // An unknown key.
    let unknown = {
        let key = SigningKey::from_bytes(&[4; 32]);
        let grant = Grant {
            v: grants::VERSION,
            grant_id: Uuid::now_v7(),
            key_id: Uuid::from_u128(78),
            account: None,
            rid: None,
            commit: None,
            expires_at: Utc::now() + TimeDelta::minutes(5),
            artifact: artifact.clone(),
        };
        format!("Grant {}", grants::sign(&key, &grant).unwrap())
    };
    assert_eq!(
        upload(&a, &cid, &unknown, data.clone()).await,
        (StatusCode::UNAUTHORIZED, "unknown_grant_key".into())
    );
    // No grant at all.
    assert_eq!(
        upload(&a, &cid, "Bearer x", data.clone()).await,
        (StatusCode::UNAUTHORIZED, "grant_required".into())
    );
    // The wrong CID: one the grant does not name, and bytes that are not
    // the named CID's.
    let (_, valid) = grant(&api, artifact.clone(), TimeDelta::minutes(5));
    let other = cid_text(Kind::Blob, &[1; 32]);
    assert_eq!(
        upload(&a, &other, &valid, data.clone()).await,
        (StatusCode::FORBIDDEN, "cid_not_granted".into())
    );
    let mut changed = data.clone();
    changed[0] ^= 1;
    assert_eq!(
        upload(&a, &cid, &valid, changed).await,
        (StatusCode::UNPROCESSABLE_ENTITY, "cid_mismatch".into())
    );
    // The wrong size, shorter and longer.
    assert_eq!(
        upload(&a, &cid, &valid, data[1..].to_vec()).await,
        (StatusCode::UNPROCESSABLE_ENTITY, "wrong_size".into())
    );
    let mut longer = data.clone();
    longer.push(0);
    assert_eq!(
        upload(&a, &cid, &valid, longer).await,
        (StatusCode::UNPROCESSABLE_ENTITY, "wrong_size".into())
    );
    // The right bytes are taken and served from the local copy at once.
    assert_eq!(
        upload(&a, &cid, &valid, data.clone()).await.0,
        StatusCode::CREATED
    );
    assert_eq!(download(&a, &cid).await, (StatusCode::OK, data.clone()));
    // The same grant and CID again, while the node has it, is a retry
    // after a lost answer: answered again, and taken no second time.
    let queued = a.node.local.catalog.queued().unwrap().len();
    assert_eq!(
        upload(&a, &cid, &valid, data.clone()).await.0,
        StatusCode::CREATED
    );
    assert_eq!(a.node.local.catalog.queued().unwrap().len(), queued);
    // Another grant's upload of a CID the node has is taken without
    // storing it twice.
    let (second, again) = grant(&api, artifact.clone(), TimeDelta::minutes(5));
    assert_eq!(
        upload(&a, &cid, &again, data.clone()).await.0,
        StatusCode::CREATED
    );
    // The queue reports the completions before the holding.
    let jobs = a.node.local.catalog.queued().unwrap();
    assert!(matches!(jobs[0], Job::Complete { .. }));
    assert!(matches!(jobs[1], Job::Added { .. }));
    assert!(jobs.contains(&Job::Complete {
        grant_id: second,
        cid: cid.clone()
    }));
    queue::drain(&a.node).await.unwrap();
    assert_eq!(
        api.holding(a.node.node_id, &cid, "local").as_deref(),
        Some("live")
    );
    assert!(a.node.local.catalog.queued().unwrap().is_empty());
    // Once the node no longer has it, the grant's replay is refused.
    a.node.local.evict(&cid).await.unwrap();
    assert_eq!(
        upload(&a, &cid, &valid, data.clone()).await,
        (StatusCode::CONFLICT, "grant_replayed".into())
    );
    assert!(!a.node.local.is_local(&cid).unwrap());
}

/// Each token of a grant brings its own artifact and no other of the grant.
#[tokio::test]
async fn a_grants_tokens_each_bring_their_own_artifact_only() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let a = node(plain(&api, "a", 1 << 30)).await;
    let files = [bytes_of(31, 50_000), bytes_of(32, 60_000)];
    let artifacts: Vec<GrantArtifact> = files.iter().map(|data| blob_artifact(data)).collect();
    let cids: Vec<String> = artifacts.iter().map(|a| a.cid.clone()).collect();
    let (grant_id, tokens) = grant_of_several(&api, artifacts, TimeDelta::minutes(5));
    for (own, other) in [(0, 1), (1, 0)] {
        assert_eq!(
            upload(&a, &cids[own], &tokens[other], files[own].clone()).await,
            (StatusCode::FORBIDDEN, "cid_not_granted".into())
        );
        // The second is a retry after a lost answer.
        for _ in 0..2 {
            assert_eq!(
                upload(&a, &cids[own], &tokens[own], files[own].clone())
                    .await
                    .0,
                StatusCode::CREATED
            );
        }
    }
    let jobs = a.node.local.catalog.queued().unwrap();
    for cid in cids {
        assert_eq!(
            jobs.iter()
                .filter(|job| **job
                    == Job::Complete {
                        grant_id,
                        cid: cid.clone()
                    })
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn grants_verify_offline_from_the_cached_keys() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let a = node(plain(&api, "a", 1 << 30)).await;
    // The keys are on disk: a cache loaded from the file verifies too.
    let cached = GrantKeyCache::load(Some(a.root.path().join("grant-keys.json")));
    assert!(cached.get(Uuid::from_u128(77)).is_some());
    api.down.store(true, Ordering::SeqCst);
    let data = bytes_of(5, 3_000);
    let artifact = blob_artifact(&data);
    let (_, valid) = grant(&api, artifact.clone(), TimeDelta::minutes(5));
    let (status, _, body) = send(
        &a.router,
        Method::PUT,
        &format!("/v1/uploads/{}", artifact.cid),
        &[("authorization", &valid)],
        data.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let uploaded: Uploaded = serde_json::from_slice(&body).unwrap();
    assert_eq!(uploaded.node, "a");
    // No HTTPS download of its own: the node is reached through the proxy.
    assert!(!String::from_utf8_lossy(&body).contains("https"));
    imported(&a, &artifact.cid).await;
    // The backend's steps wait in the queue meanwhile, all still due and in
    // their order however many passes fail, and go in it once it is back:
    // the holding report never overtakes the completion.
    for _ in 0..3 {
        assert!(!queue::drain(&a.node).await.unwrap());
    }
    let due = a.node.local.catalog.due(10).unwrap();
    assert_eq!(due.len(), 2);
    assert!(matches!(due[0].job, Job::Complete { .. }));
    assert!(matches!(due[1].job, Job::Added { .. }));
    api.down.store(false, Ordering::SeqCst);
    assert!(queue::drain(&a.node).await.unwrap());
    assert!(a.node.local.catalog.queued().unwrap().is_empty());
    let state = api.state.lock().unwrap();
    let calls: Vec<&str> = state
        .log
        .iter()
        .map(|(_, path)| path.as_str())
        .filter(|path| ["/uploads/complete", "/holdings"].contains(path))
        .collect();
    assert_eq!(calls, ["/uploads/complete", "/holdings"]);
}

/// Drain until the queue is empty: jobs put off by a backoff become due.
async fn drain_all(node: &Node) {
    for _ in 0..100 {
        queue::drain(node).await.unwrap();
        if node.local.catalog.due(1000).unwrap().is_empty()
            && node.local.catalog.queued().unwrap().is_empty()
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

// Collections.

#[test]
fn our_collection_encoding_is_iroh_blobs() {
    let members = vec![
        ("b/c.txt".to_owned(), *blake3::hash(b"c").as_bytes()),
        ("a".to_owned(), *blake3::hash(b"a").as_bytes()),
        ("\u{e9}".to_owned(), *blake3::hash(b"e").as_bytes()),
    ];
    let ours = Collection::new(members.clone());
    let theirs: iroh_blobs::format::collection::Collection = ours
        .members()
        .iter()
        .map(|(name, digest)| (name.clone(), Hash::from_bytes(*digest)))
        .collect();
    let blobs: Vec<Bytes> = theirs.to_blobs().collect();
    assert_eq!(blobs[0].as_ref(), ours.meta().as_slice());
    assert_eq!(blobs[1].as_ref(), ours.hash_seq().as_slice());
    assert_eq!(super::upload::iroh_root(&ours), ours.root());
}

#[tokio::test]
async fn a_collections_tar_has_the_cid_of_its_directory() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let a = node(plain(&api, "a", 1 << 30)).await;
    let dir = tempfile::tempdir().unwrap();
    let members: [(&str, &[u8]); 4] = [
        ("B.txt", b"upper"),
        ("a.txt", b"lower"),
        ("sub/deep/\u{fc}.bin", b"deep"),
        ("empty", b""),
    ];
    for (name, data) in members {
        let path = dir.path().join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, data).unwrap();
    }
    std::os::unix::fs::symlink("a.txt", dir.path().join("link")).unwrap();
    let computed = ghostrack_artifact_cid::compute(dir.path()).unwrap();
    let artifact = collection_artifact(&members);
    assert_eq!(artifact.cid, computed.cid);
    let (_, valid) = grant(&api, artifact.clone(), TimeDelta::minutes(5));
    let mut sorted = members;
    sorted.sort_by(|a, b| a.0.cmp(b.0));
    assert_eq!(
        upload(&a, &artifact.cid, &valid, tar_of(&sorted)).await.0,
        StatusCode::CREATED
    );
    // Collections are not served over HTTPS; the store holds the root.
    assert_eq!(download(&a, &artifact.cid).await.0, StatusCode::NOT_FOUND);
    let loaded = iroh_blobs::format::collection::Collection::load(
        Hash::from_bytes(ghostrack_artifact_cid::parse(&artifact.cid).unwrap().1),
        a.node.local.store.as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(loaded.len(), 4);
}

#[test]
fn tars_with_links_traversal_absolute_paths_devices_or_too_much_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let refused = |tar: Vec<u8>, bytes: u64| {
        parse_tar(tar.as_slice(), dir.path(), bytes)
            .map(|_| ())
            .unwrap_err()
    };
    assert_eq!(
        refused(raw_tar(b"link", tar::EntryType::Symlink, b""), 0),
        Refused::Entry("unsupported_entry")
    );
    assert_eq!(
        refused(raw_tar(b"hard", tar::EntryType::Link, b""), 0),
        Refused::Entry("unsupported_entry")
    );
    assert_eq!(
        refused(raw_tar(b"dev", tar::EntryType::Char, b""), 0),
        Refused::Entry("unsupported_entry")
    );
    assert_eq!(
        refused(raw_tar(b"fifo", tar::EntryType::Fifo, b""), 0),
        Refused::Entry("unsupported_entry")
    );
    assert_eq!(
        refused(raw_tar(b"../x", tar::EntryType::Regular, b"x"), 1),
        Refused::Entry("invalid_name")
    );
    assert_eq!(
        refused(raw_tar(b"a/../../x", tar::EntryType::Regular, b"x"), 1),
        Refused::Entry("invalid_name")
    );
    assert_eq!(
        refused(raw_tar(b"/etc/x", tar::EntryType::Regular, b"x"), 1),
        Refused::Entry("invalid_name")
    );
    assert_eq!(
        refused(raw_tar(b"./x", tar::EntryType::Regular, b"x"), 1),
        Refused::Entry("invalid_name")
    );
    // More bytes than the grant's, and a file that is also a directory.
    assert_eq!(refused(tar_of(&[("a", b"abc")]), 2), Refused::WrongSize);
    assert_eq!(
        refused(tar_of(&[("a", b"a"), ("a/b", b"b")]), 2),
        Refused::Entry("invalid_name")
    );
    // Also with a name sorted between the two, which no directory tree
    // has either.
    assert_eq!(
        refused(tar_of(&[("a", b"a"), ("a.b", b"b"), ("a/b", b"c")]), 3),
        Refused::Entry("invalid_name")
    );
    // Trailing bytes past the end are refused.
    let mut padded = tar_of(&[("a", b"a")]);
    padded.extend_from_slice(&[1; 600]);
    assert_eq!(refused(padded, 1), Refused::TooLarge);
    // A plain one passes.
    let (members, _) = parse_tar(
        tar_of(&[("a", b"a"), ("b/c", b"bc")]).as_slice(),
        dir.path(),
        3,
    )
    .unwrap();
    assert_eq!(members.len(), 2);
}

// The backing tier.

#[tokio::test]
async fn done_is_written_last_and_deleted_first_and_a_partial_copy_is_never_read() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let (s3, objects) = fake_s3().await;
    let store = Uuid::now_v7();
    let mut setup = plain(&api, "a", 1 << 30);
    setup.backing = Some((store, Arc::clone(&objects), None));
    let a = node(setup).await;
    let backing = a.node.backing.clone().unwrap();
    let blob = put(&a.node.local, &bytes_of(1, 50_000), false, Utc::now()).await;
    backing.write_copy(&a.node.local, &blob).await.unwrap();
    let puts: Vec<String> = s3
        .log()
        .into_iter()
        .filter(|(m, _)| m == "PUT")
        .map(|(_, k)| k)
        .collect();
    assert_eq!(
        puts,
        [format!("p/v1/{blob}/bao"), format!("p/v1/{blob}/done")]
    );
    // `done` holds the content bytes; `bao` the encoding, its size first.
    {
        let state = s3.state.lock().unwrap();
        assert_eq!(state.objects[&format!("p/v1/{blob}/done")], b"50000\n");
        let bao = &state.objects[&format!("p/v1/{blob}/bao")];
        assert_eq!(bao.len() as u64, super::backing::bao_bytes(50_000));
        assert_eq!(bao[..8], 50_000_u64.to_le_bytes());
    }
    // A collection: every member, the metadata and the root, then done.
    let members: [(&str, &[u8]); 2] = [("x", b"xx"), ("y/z", b"zz")];
    let artifact = collection_artifact(&members);
    let (_, valid) = grant(&api, artifact.clone(), TimeDelta::minutes(5));
    assert_eq!(
        upload(&a, &artifact.cid, &valid, tar_of(&members)).await.0,
        StatusCode::CREATED
    );
    s3.clear_log();
    backing
        .write_copy(&a.node.local, &artifact.cid)
        .await
        .unwrap();
    let puts: Vec<String> = s3
        .log()
        .into_iter()
        .filter(|(m, _)| m == "PUT")
        .map(|(_, k)| k)
        .collect();
    assert_eq!(puts.len(), 5);
    assert_eq!(puts.last().unwrap(), &format!("p/v1/{}/done", artifact.cid));
    assert!(backing.has_copy(&artifact.cid).await.unwrap());
    // Deleting takes done first.
    s3.clear_log();
    backing.delete_copy(&artifact.cid).await.unwrap();
    let deletes: Vec<String> = s3
        .log()
        .into_iter()
        .filter(|(m, _)| m == "DELETE")
        .map(|(_, k)| k)
        .collect();
    assert_eq!(deletes[0], format!("p/v1/{}/done", artifact.cid));
    assert!(s3.keys().iter().all(|key| !key.contains(&artifact.cid)));
    // A copy without done is never read: as if it were not there.
    s3.state
        .lock()
        .unwrap()
        .objects
        .remove(&format!("p/v1/{blob}/done"));
    assert!(!backing.has_copy(&blob).await.unwrap());
    assert!(
        backing
            .read_copy(&a.node.local, &blob, 1 << 20, None)
            .await
            .unwrap()
            .is_none()
    );
    // A copy of the older layout is never read either.
    s3.state.lock().unwrap().objects.insert(
        format!("p/v1/{blob}/done"),
        format!("ghostrack-artifact-copy v1 {blob}\n").into_bytes(),
    );
    assert!(!backing.has_copy(&blob).await.unwrap());
    // A complete copy with other bytes is never installed, nor one whose
    // `done` disagrees with its size.
    let other = bao_of(&bytes_of(2, 50_000)).await;
    let fresh = node(plain(&api, "c", 1 << 30)).await;
    for (done, bao) in [
        (&b"50000\n"[..], other),
        (&b"50001\n"[..], bao_of(&bytes_of(1, 50_000)).await),
    ] {
        {
            let mut state = s3.state.lock().unwrap();
            state
                .objects
                .insert(format!("p/v1/{blob}/done"), done.to_vec());
            state.objects.insert(format!("p/v1/{blob}/bao"), bao);
        }
        assert!(matches!(
            backing
                .read_copy(&fresh.node.local, &blob, 1 << 20, None)
                .await,
            Err(super::backing::ReadError::Corrupt)
        ));
    }
    assert!(!matches!(
        fresh
            .node
            .local
            .store
            .blobs()
            .status(Hash::from_bytes(
                *blake3::hash(&bytes_of(1, 50_000)).as_bytes()
            ))
            .await,
        Ok(iroh_blobs::api::proto::BlobStatus::Complete { .. })
    ));
}

// Copies several members at once.

/// A store whose member transfers (`blobs/` puts and gets) each wait
/// `delay`, counted while in flight; one put may answer `Full` instead.
struct Counted {
    inner: Arc<dyn ObjectStore>,
    delay: Duration,
    now: std::sync::atomic::AtomicUsize,
    most: std::sync::atomic::AtomicUsize,
    started: std::sync::atomic::AtomicUsize,
    finished: std::sync::atomic::AtomicUsize,
    /// The member put, counted from 1, that answers `Full`; 0 for none.
    full_at: std::sync::atomic::AtomicUsize,
}

impl Counted {
    fn new(inner: Arc<dyn ObjectStore>, delay: Duration) -> Arc<Self> {
        Arc::new(Self {
            inner,
            delay,
            now: 0.into(),
            most: 0.into(),
            started: 0.into(),
            finished: 0.into(),
            full_at: 0.into(),
        })
    }

    fn most(&self) -> usize {
        self.most.load(Ordering::SeqCst)
    }

    fn reset(&self) {
        for counter in [&self.most, &self.started, &self.finished, &self.full_at] {
            counter.store(0, Ordering::SeqCst);
        }
    }

    fn transfer<'a, T: Send + 'a>(
        &'a self,
        key: &str,
        put: bool,
        call: BoxFuture<'a, Result<T, BackingError>>,
    ) -> BoxFuture<'a, Result<T, BackingError>> {
        if !key.contains("/blobs/") {
            return call;
        }
        Box::pin(async move {
            let number = self.started.fetch_add(1, Ordering::SeqCst) + 1;
            let now = self.now.fetch_add(1, Ordering::SeqCst) + 1;
            self.most.fetch_max(now, Ordering::SeqCst);
            tokio::time::sleep(self.delay).await;
            let result = if put && self.full_at.load(Ordering::SeqCst) == number {
                Err(BackingError::Full)
            } else {
                call.await
            };
            self.now.fetch_sub(1, Ordering::SeqCst);
            self.finished.fetch_add(1, Ordering::SeqCst);
            result
        })
    }
}

impl ObjectStore for Counted {
    fn put_reader<'a>(
        &'a self,
        key: &'a str,
        length: u64,
        source: super::s3::Source<'a>,
    ) -> BoxFuture<'a, Result<(), BackingError>> {
        self.transfer(key, true, self.inner.put_reader(key, length, source))
    }

    fn put_bytes<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
    ) -> BoxFuture<'a, Result<(), BackingError>> {
        self.inner.put_bytes(key, bytes)
    }

    fn get_into<'a>(
        &'a self,
        key: &'a str,
        limit: u64,
        lane: Lane,
        output: &'a mut (dyn tokio::io::AsyncWrite + Send + Unpin),
    ) -> BoxFuture<'a, Result<u64, BackingError>> {
        self.transfer(key, false, self.inner.get_into(key, limit, lane, output))
    }

    fn get_bytes<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Vec<u8>, BackingError>> {
        self.inner.get_bytes(key)
    }

    fn head<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<u64>, BackingError>> {
        self.inner.head(key)
    }

    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), BackingError>> {
        self.inner.delete(key)
    }

    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<String>, BackingError>> {
        self.inner.list(prefix)
    }
}

/// `count` members of `size` bytes each, named `m00`, `m01`, ...
fn many_members(count: u8, size: usize) -> Vec<(String, Vec<u8>)> {
    (0..count)
        .map(|index| (format!("m{index:02}"), bytes_of(index, size)))
        .collect()
}

fn as_members(members: &[(String, Vec<u8>)]) -> Vec<(&str, &[u8])> {
    members
        .iter()
        .map(|(name, data)| (name.as_str(), data.as_slice()))
        .collect()
}

/// The S3 requests of `method` whose key has `part` in it.
fn requests(s3: &FakeS3, method: &str, part: &str) -> usize {
    s3.log()
        .iter()
        .filter(|(m, key)| m == method && key.contains(part))
        .count()
}

#[tokio::test]
async fn a_collections_members_go_three_at_a_time_to_s3_and_back() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let (s3, objects) = fake_s3().await;
    let counted = Counted::new(objects, Duration::from_millis(100));
    let store = Uuid::now_v7();
    let mut setup = plain(&api, "a", 1 << 30);
    setup.backing = Some((store, Arc::clone(&counted) as Arc<dyn ObjectStore>, None));
    let a = node(setup).await;
    let backing = a.node.backing.clone().unwrap();
    let owned = many_members(8, 20_000);
    let members = as_members(&owned);
    let cid = upload_collection(&api, &a, &members).await;
    backing.write_copy(&a.node.local, &cid).await.unwrap();
    assert_eq!(counted.most(), super::backing::COPIES);
    assert_eq!(requests(&s3, "PUT", "/blobs/"), 8);
    assert_eq!(s3.log().last().unwrap().1, format!("p/v1/{cid}/done"));
    // Read back, three at a time too.
    counted.reset();
    let b = node(plain(&api, "b", 1 << 30)).await;
    let restored = backing
        .read_copy(&b.node.local, &cid, 1 << 30, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(restored.bytes, 8 * 20_000);
    assert_eq!(counted.most(), super::backing::COPIES);
    for (_, member) in &members {
        let hash = Hash::from_bytes(*blake3::hash(member).as_bytes());
        assert_eq!(local_bytes(&b.node.local, hash).await, *member);
    }
}

#[tokio::test]
async fn a_collection_with_two_identical_files_puts_and_reads_their_content_once() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let (s3, objects) = fake_s3().await;
    let store = Uuid::now_v7();
    let mut setup = plain(&api, "a", 1 << 30);
    setup.backing = Some((store, Arc::clone(&objects), None));
    let a = node(setup).await;
    let backing = a.node.backing.clone().unwrap();
    let same = bytes_of(4, 30_000);
    let other = bytes_of(5, 10_000);
    let members: [(&str, &[u8]); 3] = [("a", &same), ("b", &same), ("c", &other)];
    let cid = upload_collection(&api, &a, &members).await;
    s3.clear_log();
    backing.write_copy(&a.node.local, &cid).await.unwrap();
    assert_eq!(requests(&s3, "PUT", "/blobs/"), 2);
    // Both files count in `done`, as in the total.
    assert_eq!(
        s3.state.lock().unwrap().objects[&format!("p/v1/{cid}/done")],
        b"70000\n"
    );
    s3.clear_log();
    let b = node(plain(&api, "b", 1 << 30)).await;
    let restored = backing
        .read_copy(&b.node.local, &cid, 1 << 30, Some("b"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(restored.bytes, 70_000);
    assert_eq!(requests(&s3, "GET", "/blobs/"), 2);
    // The file asked for comes first.
    let first = s3
        .log()
        .into_iter()
        .find(|(m, key)| m == "GET" && key.contains("/blobs/"))
        .unwrap()
        .1;
    assert!(first.ends_with(&format!("{}.bao", blake3::hash(&same).to_hex())));
}

#[tokio::test]
async fn a_done_smaller_than_its_members_fails_before_more_is_imported() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let (s3, objects) = fake_s3().await;
    let store = Uuid::now_v7();
    let mut setup = plain(&api, "a", 1 << 30);
    setup.backing = Some((store, Arc::clone(&objects), None));
    let a = node(setup).await;
    let backing = a.node.backing.clone().unwrap();
    let owned = many_members(6, 100_000);
    let members = as_members(&owned);
    let cid = upload_collection(&api, &a, &members).await;
    backing.write_copy(&a.node.local, &cid).await.unwrap();
    s3.state
        .lock()
        .unwrap()
        .objects
        .insert(format!("p/v1/{cid}/done"), b"150000\n".to_vec());
    let b = node(plain(&api, "b", 1 << 30)).await;
    let read = backing.read_copy(&b.node.local, &cid, 1 << 30, None).await;
    assert!(
        matches!(read, Err(super::backing::ReadError::Corrupt)),
        "{:?}",
        read.map(|restored| restored.map(|restored| restored.bytes))
    );
    let mut imported = 0;
    for (_, member) in &members {
        let hash = Hash::from_bytes(*blake3::hash(member).as_bytes());
        // A member that does not fit is refused at its size, before any
        // of its content: none is left partial.
        match b.node.local.store.blobs().status(hash).await {
            Ok(iroh_blobs::api::proto::BlobStatus::Complete { size }) => imported += size,
            Ok(iroh_blobs::api::proto::BlobStatus::NotFound) => {}
            other => panic!("{other:?}"),
        }
    }
    assert!(imported <= 150_000, "{imported}");
}

#[tokio::test]
async fn a_full_store_mid_copy_lets_the_members_in_flight_finish_and_writes_no_done() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let (s3, objects) = fake_s3().await;
    let counted = Counted::new(objects, Duration::from_millis(100));
    let store = Uuid::now_v7();
    let mut setup = plain(&api, "a", 1 << 30);
    setup.backing = Some((store, Arc::clone(&counted) as Arc<dyn ObjectStore>, None));
    let a = node(setup).await;
    let backing = a.node.backing.clone().unwrap();
    let owned = many_members(10, 5_000);
    let members = as_members(&owned);
    let cid = upload_collection(&api, &a, &members).await;
    counted.full_at.store(2, Ordering::SeqCst);
    assert_eq!(
        backing.write_copy(&a.node.local, &cid).await,
        Err(BackingError::Full)
    );
    let started = counted.started.load(Ordering::SeqCst);
    assert_eq!(counted.finished.load(Ordering::SeqCst), started);
    assert!(started < 10, "{started}");
    // Every member that started but the full one was stored.
    let stored = s3
        .keys()
        .iter()
        .filter(|key| key.contains("/blobs/"))
        .count();
    assert_eq!(stored, started - 1);
    assert!(s3.keys().iter().all(|key| !key.ends_with("/done")));
    assert!(!backing.has_copy(&cid).await.unwrap());
    // The next try completes.
    counted.reset();
    backing.write_copy(&a.node.local, &cid).await.unwrap();
    assert!(backing.has_copy(&cid).await.unwrap());
    assert_eq!(backing.copy_bytes(&cid).await.unwrap(), Some(10 * 5_000));
}

/// Upload `data` to `node` under a fresh grant.
async fn uploaded(api: &FakeApi, node: &TestNode, data: &[u8]) -> String {
    let artifact = blob_artifact(data);
    let (_, valid) = grant(api, artifact.clone(), TimeDelta::minutes(5));
    assert_eq!(
        upload(node, &artifact.cid, &valid, data.to_vec()).await.0,
        StatusCode::CREATED
    );
    artifact.cid
}

#[tokio::test]
async fn each_node_purges_its_own_oldest_backing_entries_at_its_limit() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let (s3, objects) = fake_s3().await;
    let store = Uuid::now_v7();
    let size = 10_000_usize;
    let mut setup = plain(&api, "a", 1 << 30);
    setup.backing = Some((store, Arc::clone(&objects), Some(size as u64 * 2)));
    let a = node(setup).await;
    let mut setup = plain(&api, "b", 1 << 30);
    setup.backing = Some((store, Arc::clone(&objects), Some(size as u64 * 3)));
    let b = node(setup).await;
    // B holds three, A two of its own; one CID both hold.
    let shared = bytes_of(50, size);
    let mut b_cids = Vec::new();
    for seed in [51, 52] {
        b_cids.push(uploaded(&api, &b, &bytes_of(seed, size)).await);
        drain_all(&b.node).await;
    }
    let shared_b = uploaded(&api, &b, &shared).await;
    drain_all(&b.node).await;
    let first_a = uploaded(&api, &a, &bytes_of(60, size)).await;
    drain_all(&a.node).await;
    let shared_a = uploaded(&api, &a, &shared).await;
    assert_eq!(shared_a, shared_b);
    drain_all(&a.node).await;
    assert_eq!(
        api.holding(a.node.node_id, &shared_a, "backing").as_deref(),
        Some("live")
    );
    // A's third goes over its limit: its own oldest is released and, as no
    // other node held it, deleted from the store.
    let third_a = uploaded(&api, &a, &bytes_of(61, size)).await;
    drain_all(&a.node).await;
    assert_eq!(api.holding(a.node.node_id, &first_a, "backing"), None);
    assert!(s3.keys().iter().all(|key| !key.contains(&first_a)));
    assert_eq!(
        api.holding(a.node.node_id, &third_a, "backing").as_deref(),
        Some("live")
    );
    // B's entries are untouched.
    for cid in &b_cids {
        assert_eq!(
            api.holding(b.node.node_id, cid, "backing").as_deref(),
            Some("live")
        );
    }
    // A's next releases the shared one: B still holds it, so it stays.
    let fourth_a = uploaded(&api, &a, &bytes_of(62, size)).await;
    drain_all(&a.node).await;
    assert_eq!(api.holding(a.node.node_id, &shared_a, "backing"), None);
    assert_eq!(
        api.holding(b.node.node_id, &shared_a, "backing").as_deref(),
        Some("live")
    );
    assert!(s3.keys().contains(&format!("p/v1/{shared_a}/done")));
    assert_eq!(
        api.holding(a.node.node_id, &fourth_a, "backing").as_deref(),
        Some("live")
    );
    assert_eq!(api.copy(store, &shared_a), Some(None));
}

#[tokio::test]
async fn a_listed_deletion_removes_both_tiers_after_the_readers_and_reports_them() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let (s3, objects) = fake_s3().await;
    let store = Uuid::now_v7();
    let mut setup = plain(&api, "a", 1 << 30);
    setup.backing = Some((store, Arc::clone(&objects), None));
    let a = node(setup).await;
    let id = a.node.node_id;
    // Two uploads, held (a second copy never existed) and persisted.
    let gone = uploaded(&api, &a, &bytes_of(70, 10_000)).await;
    let kept = uploaded(&api, &a, &bytes_of(71, 10_000)).await;
    drain_all(&a.node).await;
    assert!(a.node.local.catalog.held_until(&gone).unwrap().is_some());
    assert_eq!(api.holding(id, &gone, "backing").as_deref(), Some("live"));
    // Released everywhere, while a reader has it open: the delete waits.
    api.state.lock().unwrap().released.push(gone.clone());
    let reader = a.node.local.read(&gone).await.unwrap().unwrap();
    assert_eq!(queue::deletions(&a.node).await.unwrap(), 1);
    // Listed again before it ran: queued once.
    assert_eq!(queue::deletions(&a.node).await.unwrap(), 0);
    queue::drain(&a.node).await.unwrap();
    assert!(a.node.local.is_local(&gone).unwrap());
    assert_eq!(api.holding(id, &gone, "backing").as_deref(), Some("live"));
    assert_eq!(
        a.node.local.catalog.queued().unwrap(),
        vec![Job::Delete { cid: gone.clone() }]
    );
    // The reader done: both tiers go, and both are reported.
    drop(reader);
    a.node.local.catalog.hurry().unwrap();
    drain_all(&a.node).await;
    assert!(!a.node.local.is_local(&gone).unwrap());
    assert_eq!(a.node.local.catalog.entry(&gone).unwrap(), None);
    assert_eq!(api.holding(id, &gone, "local"), None);
    assert_eq!(api.holding(id, &gone, "backing"), None);
    assert_eq!(api.copy(store, &gone), None);
    assert!(s3.keys().iter().all(|key| !key.contains(&gone)));
    // The other CID is untouched.
    assert!(a.node.local.is_local(&kept).unwrap());
    assert_eq!(api.holding(id, &kept, "backing").as_deref(), Some("live"));
    // A CID published again after it was listed is kept.
    api.state.lock().unwrap().released.push(kept.clone());
    assert_eq!(queue::deletions(&a.node).await.unwrap(), 1);
    api.state
        .lock()
        .unwrap()
        .released
        .retain(|cid| *cid != kept);
    drain_all(&a.node).await;
    assert!(a.node.local.is_local(&kept).unwrap());
    assert_eq!(api.holding(id, &kept, "backing").as_deref(), Some("live"));
}

/// A grant bringing a CID again while the node deletes it: an
/// upload recorded before the delete takes the room keeps the entry, and
/// one that comes while the delete holds the room waits for it.
#[tokio::test]
async fn a_delete_keeps_a_cid_brought_again_and_uploads_wait_for_it() {
    let root = tempfile::tempdir().unwrap();
    let (local, _) = Local::open(root.path(), 1 << 30, false, Duration::from_hours(1))
        .await
        .unwrap();
    let local = Arc::new(local);
    let data = bytes_of(80, 10_000);
    let _bytes = local.store.add_slice(&data).temp_tag().await.unwrap();
    let cid = put(&local, &data, false, Utc::now()).await;
    let entry = local.catalog.entry(&cid).unwrap().unwrap();
    let tagged = |local: Arc<Local>, cid: String| async move {
        local
            .store
            .tags()
            .get(super::local::tag(&cid))
            .await
            .unwrap()
            .is_some()
    };
    // Brought again before the delete took the room: it stays, tagged.
    assert!(local.record_upload(&cid, Uuid::now_v7()).await.unwrap());
    assert_eq!(local.delete(&cid).await.unwrap(), Deletion::Published);
    assert!(local.is_local(&cid).unwrap());
    assert!(tagged(Arc::clone(&local), cid.clone()).await);
    // Its completion sent, the delete goes on.
    let ids: Vec<i64> = local
        .catalog
        .due(100)
        .unwrap()
        .into_iter()
        .map(|queued| queued.id)
        .collect();
    local.catalog.done(&ids).unwrap();
    assert_eq!(local.delete(&cid).await.unwrap(), Deletion::Deleted);
    assert!(!local.is_local(&cid).unwrap());
    assert!(!tagged(Arc::clone(&local), cid.clone()).await);
    // A grant for what is gone records nothing: its retry stores it.
    assert!(!local.record_upload(&cid, Uuid::now_v7()).await.unwrap());
    assert!(!local.catalog.completion_queued(&cid).unwrap());
    // While a delete holds the room, an upload's install waits, then
    // tags and records the entry.
    let deleting = local.hold_room().await;
    let installing = tokio::spawn({
        let local = Arc::clone(&local);
        let entry = entry.clone();
        async move { local.install(&entry, Some(Uuid::now_v7()), false).await }
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!installing.is_finished());
    assert!(!local.is_local(&cid).unwrap());
    drop(deleting);
    installing.await.unwrap().unwrap();
    assert!(local.is_local(&cid).unwrap());
    assert!(tagged(Arc::clone(&local), cid.clone()).await);
    assert!(local.catalog.completion_queued(&cid).unwrap());
    local.shutdown().await;
}

/// A local entry whose backing copy went while a grant brought it again is
/// persisted again, once; one with a copy is not.
#[tokio::test]
async fn an_entry_brought_again_during_its_backing_release_is_persisted_again() {
    let root = tempfile::tempdir().unwrap();
    let (local, _) = Local::open(root.path(), 1 << 30, true, Duration::from_hours(1))
        .await
        .unwrap();
    let cid = put(&local, &bytes_of(81, 1_000), false, Utc::now()).await;
    let persists = |local: &Local| {
        local
            .catalog
            .queued()
            .unwrap()
            .into_iter()
            .filter(|job| matches!(job, Job::Persist { .. }))
            .count()
    };
    local
        .catalog
        .set_backing(&cid, Some(super::local::BackingState::Live))
        .unwrap();
    local.catalog.persist_again(&cid).unwrap();
    assert_eq!(persists(&local), 0);
    local.catalog.set_backing(&cid, None).unwrap();
    local.catalog.persist_again(&cid).unwrap();
    local.catalog.persist_again(&cid).unwrap();
    assert_eq!(persists(&local), 1);
    assert!(local.catalog.entry(&cid).unwrap().unwrap().persist_pending);
    local.shutdown().await;
}

#[tokio::test]
async fn a_full_store_releases_the_oldest_and_retries_once() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let (s3, objects) = fake_s3().await;
    let store = Uuid::now_v7();
    let mut setup = plain(&api, "a", 1 << 30);
    setup.backing = Some((store, Arc::clone(&objects), None));
    let a = node(setup).await;
    let old = uploaded(&api, &a, &bytes_of(1, 5_000)).await;
    drain_all(&a.node).await;
    assert_eq!(
        api.holding(a.node.node_id, &old, "backing").as_deref(),
        Some("live")
    );
    // The store refuses the next write once: the oldest goes, the write is
    // tried again and taken.
    let new = uploaded(&api, &a, &bytes_of(2, 5_000)).await;
    // The store frees room once the old copy's delete reaches it.
    s3.full_until_delete.store(true, Ordering::SeqCst);
    drain_all(&a.node).await;
    assert_eq!(api.holding(a.node.node_id, &old, "backing"), None);
    assert_eq!(
        api.holding(a.node.node_id, &new, "backing").as_deref(),
        Some("live")
    );
    // Still full after one release: the entry stays local and pending.
    let last = uploaded(&api, &a, &bytes_of(3, 5_000)).await;
    s3.full.store(true, Ordering::SeqCst);
    for _ in 0..3 {
        queue::drain(&a.node).await.unwrap();
    }
    let entry = a.node.local.catalog.entry(&last).unwrap().unwrap();
    assert!(entry.local && entry.persist_pending);
}

/// The fake S3 store as a store whose room others share, as an SFTP
/// server's filesystem.
struct SharedRoom(Arc<dyn ObjectStore>);

impl ObjectStore for SharedRoom {
    fn put_reader<'a>(
        &'a self,
        key: &'a str,
        length: u64,
        source: super::s3::Source<'a>,
    ) -> BoxFuture<'a, Result<(), BackingError>> {
        self.0.put_reader(key, length, source)
    }

    fn put_bytes<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
    ) -> BoxFuture<'a, Result<(), BackingError>> {
        self.0.put_bytes(key, bytes)
    }

    fn get_into<'a>(
        &'a self,
        key: &'a str,
        limit: u64,
        lane: Lane,
        output: &'a mut (dyn tokio::io::AsyncWrite + Send + Unpin),
    ) -> BoxFuture<'a, Result<u64, BackingError>> {
        self.0.get_into(key, limit, lane, output)
    }

    fn get_bytes<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Vec<u8>, BackingError>> {
        self.0.get_bytes(key)
    }

    fn head<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<u64>, BackingError>> {
        self.0.head(key)
    }

    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), BackingError>> {
        self.0.delete(key)
    }

    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<String>, BackingError>> {
        self.0.list(prefix)
    }

    fn room_is_shared(&self) -> bool {
        true
    }
}

#[tokio::test]
async fn a_full_store_whose_room_is_shared_releases_nothing() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let (s3, objects) = fake_s3().await;
    let objects: Arc<dyn ObjectStore> = Arc::new(SharedRoom(objects));
    let store = Uuid::now_v7();
    let mut setup = plain(&api, "a", 1 << 30);
    setup.backing = Some((store, Arc::clone(&objects), None));
    let a = node(setup).await;
    let old = uploaded(&api, &a, &bytes_of(1, 5_000)).await;
    drain_all(&a.node).await;
    // Another writer fills the filesystem: no write is taken, and the
    // node's own copies stay, however often the write is tried.
    let new = uploaded(&api, &a, &bytes_of(2, 5_000)).await;
    s3.full.store(true, Ordering::SeqCst);
    // The completion, the holding and the first try, then two more tries
    // as the queue makes them every ten minutes.
    queue::drain(&a.node).await.unwrap();
    for _ in 0..2 {
        assert_eq!(
            queue::persist(&a.node, &new).await.unwrap(),
            queue::Outcome::Later(Duration::from_mins(10))
        );
    }
    assert_eq!(
        api.holding(a.node.node_id, &old, "backing").as_deref(),
        Some("live")
    );
    assert!(s3.keys().contains(&format!("p/v1/{old}/done")));
    let entry = a.node.local.catalog.entry(&new).unwrap().unwrap();
    assert!(entry.local && entry.persist_pending);
    // Once the room is back the write is taken.
    s3.full.store(false, Ordering::SeqCst);
    assert_eq!(
        queue::persist(&a.node, &new).await.unwrap(),
        queue::Outcome::Done
    );
    assert_eq!(
        api.holding(a.node.node_id, &new, "backing").as_deref(),
        Some("live")
    );
}

#[tokio::test]
async fn a_backing_write_streams_from_the_store_and_stages_nothing() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let (s3, objects) = fake_s3().await;
    let store = Uuid::now_v7();
    let mut setup = plain(&api, "a", 1 << 30);
    setup.backing = Some((store, Arc::clone(&objects), None));
    let a = node(setup).await;
    let backing = a.node.backing.clone().unwrap();
    let data = bytes_of(20, 300_000);
    let blob = put(&a.node.local, &data, false, Utc::now()).await;
    let members: [(&str, &[u8]); 2] = [("m", b"mm"), ("n/o", b"oo")];
    let artifact = collection_artifact(&members);
    let (_, valid) = grant(&api, artifact.clone(), TimeDelta::minutes(5));
    assert_eq!(
        upload(&a, &artifact.cid, &valid, tar_of(&members)).await.0,
        StatusCode::CREATED
    );
    // Nothing can be staged: the staging directory is a file now.
    let staging = a.root.path().join("staging");
    std::fs::remove_dir_all(&staging).unwrap();
    std::fs::write(&staging, b"").unwrap();
    backing.write_copy(&a.node.local, &blob).await.unwrap();
    backing
        .write_copy(&a.node.local, &artifact.cid)
        .await
        .unwrap();
    let (data_bao, member_bao) = (bao_of(&data).await, bao_of(b"oo").await);
    {
        let state = s3.state.lock().unwrap();
        assert_eq!(state.objects[&format!("p/v1/{blob}/bao")], data_bao);
        let member = format!(
            "p/v1/{}/blobs/{}.bao",
            artifact.cid,
            blake3::hash(b"oo").to_hex()
        );
        assert_eq!(state.objects[&member], member_bao);
    }
    assert!(backing.has_copy(&blob).await.unwrap());
    assert!(backing.has_copy(&artifact.cid).await.unwrap());
}

// Fills.

#[tokio::test]
async fn a_miss_fills_from_the_own_store_with_the_backend_and_peers_down() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let (_s3, objects) = fake_s3().await;
    let store = Uuid::now_v7();
    let mut setup = plain(&api, "a", 1 << 30);
    setup.backing = Some((store, Arc::clone(&objects), None));
    let a = node(setup).await;
    let data = bytes_of(7, 70_000);
    let cid = uploaded(&api, &a, &data).await;
    drain_all(&a.node).await;
    a.node.local.evict(&cid).await.unwrap();
    assert!(!a.node.local.is_local(&cid).unwrap());
    api.down.store(true, Ordering::SeqCst);
    assert_eq!(download(&a, &cid).await, (StatusCode::OK, data));
    installed(&a, &cid).await;
    // Ranges are served from it.
    let (status, headers, body) = send(
        &a.router,
        Method::GET,
        &format!("/{cid}/a.bin"),
        &[("range", "bytes=10-19")],
        vec![],
    )
    .await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(body, bytes_of(7, 70_000)[10..20]);
    assert_eq!(headers[header::CONTENT_RANGE], "bytes 10-19/70000");
    assert_eq!(headers[header::ETAG], format!("\"{cid}\"").as_str());
}

#[tokio::test]
async fn a_miss_fills_from_a_peer_over_iroh_and_an_unknown_cid_is_never_fetched() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let mut setup = plain(&api, "a", 1 << 30);
    setup.iroh = true;
    let a = node(setup).await;
    let mut setup = plain(&api, "b", 1 << 30);
    setup.iroh = true;
    let b = node(setup).await;
    let data = bytes_of(8, 200_000);
    let cid = uploaded(&api, &a, &data).await;
    drain_all(&a.node).await;
    assert_eq!(download(&b, &cid).await, (StatusCode::OK, data));
    drain_all(&b.node).await;
    assert_eq!(
        api.holding(b.node.node_id, &cid, "local").as_deref(),
        Some("live")
    );
    // A CID no grant admitted is 404 and nobody is asked for it.
    let unknown = cid_text(Kind::Blob, &[42; 32]);
    let peers_before = api.calls("/peers");
    assert_eq!(download(&b, &unknown).await.0, StatusCode::NOT_FOUND);
    assert_eq!(api.calls("/peers"), peers_before);
    assert!(!b.node.local.is_local(&unknown).unwrap());
    drop((a.iroh, b.iroh));
}

#[tokio::test]
async fn misses_of_unknown_cids_ask_the_backend_once_and_within_the_fill_slots() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let a = node(plain(&api, "a", 1 << 30)).await;
    let unknown = cid_text(Kind::Blob, &[42; 32]);
    assert_eq!(download(&a, &unknown).await.0, StatusCode::NOT_FOUND);
    assert_eq!(download(&a, &unknown).await.0, StatusCode::NOT_FOUND);
    assert_eq!(api.calls("/objects/"), 1);
    // With every fill slot taken, a miss does not reach the backend.
    let held: Vec<_> = (0..Limits::default().max_fills)
        .map(|_| Arc::clone(&a.node.fills).try_acquire_owned().unwrap())
        .collect();
    let other = cid_text(Kind::Blob, &[43; 32]);
    assert_eq!(
        download(&a, &other).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(api.calls("/objects/"), 1);
    drop(held);
    assert_eq!(download(&a, &other).await.0, StatusCode::NOT_FOUND);
    assert_eq!(api.calls("/objects/"), 2);
}

#[tokio::test]
async fn a_failed_fill_and_a_start_have_the_garbage_collector_run() {
    // A start: a stop may have come between an eviction and its collection.
    let root = tempfile::tempdir().unwrap();
    let (local, _) = Local::open(root.path(), 1 << 30, false, Duration::from_hours(1))
        .await
        .unwrap();
    assert!(local.gc_wanted());
    local.shutdown().await;
    // A fill that imported a corrupt copy and failed.
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let (s3, objects) = fake_s3().await;
    let store = Uuid::now_v7();
    let mut setup = plain(&api, "a", 1 << 30);
    setup.backing = Some((store, Arc::clone(&objects), None));
    let a = node(setup).await;
    let cid = uploaded(&api, &a, &bytes_of(21, 50_000)).await;
    drain_all(&a.node).await;
    a.node.local.evict(&cid).await.unwrap();
    for _ in 0..100 {
        if !a.node.local.gc_wanted() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(!a.node.local.gc_wanted());
    // The copy's second half does not verify: the first verifies.
    let hash = Hash::from_bytes(*blake3::hash(&bytes_of(21, 50_000)).as_bytes());
    {
        let mut state = s3.state.lock().unwrap();
        let bao = state.objects.get_mut(&format!("p/v1/{cid}/bao")).unwrap();
        let last = bao.len() - 1;
        bao[last] ^= 1;
    }
    api.down.store(true, Ordering::SeqCst);
    let fetched = fetch(&a.router, &format!("/{cid}/a.bin"), &[]).await;
    assert!(!fetched.complete || fetched.status != StatusCode::OK);
    // The bytes the fill verified are collected once nothing holds them.
    let present = || async {
        !matches!(
            a.node.local.store.blobs().status(hash).await,
            Ok(iroh_blobs::api::proto::BlobStatus::NotFound)
        )
    };
    for _ in 0..100 {
        if !present().await {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(!present().await);
    assert!(!a.node.local.is_local(&cid).unwrap());
}

/// Download until the answer is 200, for a peer's closed connection to
/// reach it.
async fn download_soon(node: &TestNode, cid: &str) -> (StatusCode, Vec<u8>) {
    let mut answer = download(node, cid).await;
    for _ in 0..50 {
        if answer.0 == StatusCode::OK {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        answer = download(node, cid).await;
    }
    answer
}

#[tokio::test]
async fn a_nodes_iroh_readers_and_connections_are_bounded() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let mut setup = plain(&api, "a", 1 << 30);
    setup.iroh = true;
    setup.max_readers = 1;
    let a = node(setup).await;
    let mut setup = plain(&api, "b", 1 << 30);
    setup.iroh = true;
    let b = node(setup).await;
    let data = bytes_of(23, 100_000);
    let cid = uploaded(&api, &a, &data).await;
    drain_all(&a.node).await;
    // A's one reader permit is taken: B's request is refused.
    let held = Arc::clone(&a.node.readers).try_acquire_owned().unwrap();
    assert_eq!(download(&b, &cid).await.0, StatusCode::SERVICE_UNAVAILABLE);
    assert!(!b.node.local.is_local(&cid).unwrap());
    drop(held);
    // A's one connection is held by C after a fetch: B's is refused.
    let mut setup = plain(&api, "c", 1 << 30);
    setup.iroh = true;
    let c = node(setup).await;
    let a_address = iroh::EndpointAddr::new(a.node.endpoint.as_ref().unwrap().id())
        .with_ip_addr(SocketAddr::from((Ipv4Addr::LOCALHOST, a.node.iroh_port)));
    let c_endpoint = c.node.endpoint.clone().unwrap();
    let value = super::local::hash_and_format(&cid).unwrap();
    let mut open = None;
    for _ in 0..50 {
        if let Ok(connection) = c_endpoint
            .connect(a_address.clone(), iroh_blobs::ALPN)
            .await
            && c.node
                .local
                .store
                .remote()
                .fetch(connection.clone(), value)
                .complete()
                .await
                .is_ok()
        {
            open = Some(connection);
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let open = open.unwrap();
    assert_eq!(download(&b, &cid).await.0, StatusCode::SERVICE_UNAVAILABLE);
    drop(open);
    // Free again, B's fill goes through.
    assert_eq!(download_soon(&b, &cid).await, (StatusCode::OK, data));
    drop((a.iroh, b.iroh, c.iroh));
}

#[tokio::test]
async fn ping_answers_204_without_a_grant() {
    let api = Arc::new(FakeApi::default());
    let a = node(plain(&api, "a", 1 << 20)).await;
    let (status, _, body) = send(&a.router, Method::GET, "/v1/ping", &[], vec![]).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(body.is_empty());
}

#[tokio::test]
async fn an_upload_is_served_from_the_local_copy_while_the_store_is_down() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let (s3, objects) = fake_s3().await;
    let store = Uuid::now_v7();
    let mut setup = plain(&api, "a", 1 << 30);
    setup.backing = Some((store, Arc::clone(&objects), None));
    let a = node(setup).await;
    let data = bytes_of(9, 123_456);
    let cid = uploaded(&api, &a, &data).await;
    drain_all(&a.node).await;
    assert!(s3.keys().contains(&format!("p/v1/{cid}/done")));
    assert_eq!(
        api.holding(a.node.node_id, &cid, "backing").as_deref(),
        Some("live")
    );
    s3.down.store(true, Ordering::SeqCst);
    assert_eq!(download(&a, &cid).await, (StatusCode::OK, data));
    let (status, headers, body) = send(
        &a.router,
        Method::HEAD,
        &format!("/{cid}/a.bin"),
        &[],
        vec![],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.is_empty());
    assert_eq!(headers[header::CONTENT_LENGTH], "123456");
    assert_eq!(headers[header::CONTENT_TYPE], "application/octet-stream");
}

#[tokio::test]
async fn a_revoked_nodes_orphaned_copy_is_deleted_by_the_next_node_of_the_store() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let (s3, objects) = fake_s3().await;
    let store = Uuid::now_v7();
    let mut setup = plain(&api, "a", 1 << 30);
    setup.backing = Some((store, Arc::clone(&objects), None));
    let a = node(setup).await;
    let mut setup = plain(&api, "b", 1 << 30);
    setup.backing = Some((store, Arc::clone(&objects), None));
    let b = node(setup).await;
    let cid = uploaded(&api, &a, &bytes_of(4, 1_000)).await;
    drain_all(&a.node).await;
    // A is revoked as the copy's only holder: the backend orphans it.
    {
        let mut state = api.state.lock().unwrap();
        state.nodes.get_mut(&a.node.node_id).unwrap().revoked = true;
        state
            .copies
            .insert((store, cid.clone()), Some(a.node.node_id));
        state
            .holdings
            .retain(|(node, _, _), _| *node != a.node.node_id);
    }
    assert_eq!(queue::orphans(&b.node).await.unwrap(), 1);
    // Listed again before the queue ran: queued once.
    assert_eq!(queue::orphans(&b.node).await.unwrap(), 0);
    drain_all(&b.node).await;
    assert_eq!(api.copy(store, &cid), None);
    assert!(s3.keys().iter().all(|key| !key.contains(&cid)));
}

/// Two nodes of one store, and the store's fake S3.
async fn shared_store(api: &Arc<FakeApi>) -> (FakeS3, Uuid, TestNode, TestNode) {
    let (s3, objects) = fake_s3().await;
    let store = Uuid::now_v7();
    let mut setup = plain(api, "a", 1 << 30);
    setup.backing = Some((store, Arc::clone(&objects), None));
    let a = node(setup).await;
    let mut setup = plain(api, "b", 1 << 30);
    setup.backing = Some((store, Arc::clone(&objects), None));
    let b = node(setup).await;
    (s3, store, a, b)
}

#[tokio::test]
async fn an_orphan_claim_whose_delete_fails_is_finished_from_the_queue() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let (s3, store, a, b) = shared_store(&api).await;
    let data = bytes_of(14, 3_000);
    let cid = uploaded(&api, &a, &data).await;
    drain_all(&a.node).await;
    {
        let mut state = api.state.lock().unwrap();
        state.nodes.get_mut(&a.node.node_id).unwrap().revoked = true;
        state
            .copies
            .insert((store, cid.clone()), Some(a.node.node_id));
        state
            .holdings
            .retain(|(node, _, _), _| *node != a.node.node_id);
    }
    // B claims the copy while the store refuses the delete: the claim is
    // B's now, and B's queue keeps it.
    s3.down.store(true, Ordering::SeqCst);
    assert_eq!(queue::orphans(&b.node).await.unwrap(), 1);
    queue::drain(&b.node).await.unwrap();
    assert_eq!(api.copy(store, &cid), Some(Some(b.node.node_id)));
    // Another node of the store waits for the delete meanwhile.
    let mut setup = plain(&api, "c", 1 << 30);
    let objects = Arc::clone(&a.node.backing.as_ref().unwrap().store);
    setup.backing = Some((store, objects, None));
    let c = node(setup).await;
    assert_eq!(uploaded(&api, &c, &data).await, cid);
    queue::drain(&c.node).await.unwrap();
    assert!(
        c.node
            .local
            .catalog
            .entry(&cid)
            .unwrap()
            .unwrap()
            .persist_pending
    );
    // Once the store answers, B finishes the delete, and C's copy follows.
    s3.down.store(false, Ordering::SeqCst);
    b.node.local.catalog.hurry().unwrap();
    drain_all(&b.node).await;
    assert_eq!(api.copy(store, &cid), None);
    c.node.local.catalog.hurry().unwrap();
    drain_all(&c.node).await;
    assert_eq!(
        api.holding(c.node.node_id, &cid, "backing").as_deref(),
        Some("live")
    );
    assert!(s3.keys().contains(&format!("p/v1/{cid}/done")));
}

#[tokio::test]
async fn an_orphan_listing_never_drops_what_the_node_or_another_retains() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let (s3, store, a, b) = shared_store(&api).await;
    // B persisted X itself; A holds Y. A listing from before both lists them.
    let x = uploaded(&api, &b, &bytes_of(15, 2_000)).await;
    drain_all(&b.node).await;
    let y = uploaded(&api, &a, &bytes_of(16, 2_000)).await;
    drain_all(&a.node).await;
    api.state.lock().unwrap().stale_orphans = vec![
        Orphan {
            cid: x.clone(),
            bytes: 2_000,
        },
        Orphan {
            cid: y.clone(),
            bytes: 2_000,
        },
    ];
    assert_eq!(queue::orphans(&b.node).await.unwrap(), 2);
    drain_all(&b.node).await;
    // B keeps its own holding of X, and its copy.
    assert_eq!(
        api.holding(b.node.node_id, &x, "backing").as_deref(),
        Some("live")
    );
    assert_eq!(api.copy(store, &x), Some(None));
    assert!(s3.keys().contains(&format!("p/v1/{x}/done")));
    // The holding of Y its retain took goes back; A's copy stays.
    assert_eq!(api.holding(b.node.node_id, &y, "backing"), None);
    assert_eq!(
        api.holding(a.node.node_id, &y, "backing").as_deref(),
        Some("live")
    );
    assert_eq!(api.copy(store, &y), Some(None));
    assert!(s3.keys().contains(&format!("p/v1/{y}/done")));
}

#[tokio::test]
async fn a_persist_tried_again_while_the_backend_is_down_queues_one_release() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let (s3, objects) = fake_s3().await;
    let store = Uuid::now_v7();
    let size = 10_000_usize;
    let mut setup = plain(&api, "a", 1 << 30);
    setup.backing = Some((store, Arc::clone(&objects), Some(size as u64)));
    let a = node(setup).await;
    let first = uploaded(&api, &a, &bytes_of(17, size)).await;
    drain_all(&a.node).await;
    let second = uploaded(&api, &a, &bytes_of(18, size)).await;
    api.down.store(true, Ordering::SeqCst);
    for _ in 0..5 {
        assert_eq!(
            queue::persist(&a.node, &second).await.unwrap(),
            queue::Outcome::Down
        );
    }
    let releases = a
        .node
        .local
        .catalog
        .queued()
        .unwrap()
        .into_iter()
        .filter(|job| matches!(job, Job::Release { .. }))
        .collect::<Vec<_>>();
    assert_eq!(releases, [Job::Release { cid: first.clone() }]);
    api.down.store(false, Ordering::SeqCst);
    a.node.local.catalog.hurry().unwrap();
    drain_all(&a.node).await;
    assert_eq!(api.holding(a.node.node_id, &first, "backing"), None);
    assert!(s3.keys().iter().all(|key| !key.contains(&first)));
    assert_eq!(
        api.holding(a.node.node_id, &second, "backing").as_deref(),
        Some("live")
    );
}

#[tokio::test]
async fn an_upload_the_backend_never_admits_stops_waiting_to_be_persisted() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let (_s3, objects) = fake_s3().await;
    let store = Uuid::now_v7();
    let mut setup = plain(&api, "a", 1 << 30);
    setup.backing = Some((store, Arc::clone(&objects), None));
    let a = node(setup).await;
    // While its completion is queued, the persist waits for it.
    let data = bytes_of(19, 4_000);
    let artifact = blob_artifact(&data);
    let (grant_id, valid) = grant(&api, artifact.clone(), TimeDelta::minutes(5));
    assert_eq!(
        upload(&a, &artifact.cid, &valid, data.clone()).await.0,
        StatusCode::CREATED
    );
    assert!(matches!(
        queue::persist(&a.node, &artifact.cid).await.unwrap(),
        queue::Outcome::Later(_)
    ));
    assert!(
        a.node
            .local
            .catalog
            .entry(&artifact.cid)
            .unwrap()
            .unwrap()
            .persist_pending
    );
    // The backend lost the grant (a failover): the completion is refused,
    // and the entry is kept as an evictable cache entry, not persisted.
    api.state.lock().unwrap().grants.remove(&grant_id);
    drain_all(&a.node).await;
    assert!(a.node.local.catalog.queued().unwrap().is_empty());
    let entry = a.node.local.catalog.entry(&artifact.cid).unwrap().unwrap();
    assert!(entry.local && !entry.persist_pending && entry.backing.is_none());
}

#[tokio::test]
async fn the_example_configuration_is_what_the_node_reads() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("artifact-node.example.toml");
    let config = super::config::Config::load(&path).unwrap();
    assert_eq!(config.name, "de-1");
    assert_eq!(config.local.limit_bytes, 100 << 30);
}

// The listeners' connection limits.

/// `router` on a loopback port with `limits`, until the sender is dropped.
async fn listening(
    router: axum::Router,
    limits: ghostrack_node_listener::Limits,
) -> (SocketAddr, tokio::sync::watch::Sender<bool>) {
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::watch::channel(false);
    tokio::spawn(ghostrack_node_listener::serve_plain(
        "test", listener, limits, router, stopped,
    ));
    (address, stop)
}

/// Read from `stream` until `end` arrived.
async fn read_until(stream: &mut tokio::net::TcpStream, end: &str) -> String {
    use tokio::io::AsyncReadExt as _;
    let mut text = Vec::new();
    let mut chunk = [0_u8; 1024];
    while !String::from_utf8_lossy(&text).contains(end) {
        let read = stream.read(&mut chunk).await.unwrap();
        assert!(read > 0, "closed after {}", String::from_utf8_lossy(&text));
        text.extend_from_slice(&chunk[..read]);
    }
    String::from_utf8(text).unwrap()
}

/// Longer than the shared listener's default idle time.
const PAUSE: Duration = Duration::from_secs(11);

#[test]
fn the_listeners_cut_no_transfer() {
    let limits = super::listener_limits(256);
    assert!(limits.idle > super::upload::BODY_IDLE);
    assert_eq!(limits.give_way_age, None);
    assert_eq!((limits.per_ipv4, limits.total), (0, 512));
}

#[tokio::test]
async fn an_upload_with_a_pause_and_the_largest_grant_is_taken() {
    use tokio::io::AsyncWriteExt as _;
    let api = Arc::new(FakeApi::default());
    let a = node(plain(&api, "a", 1 << 30)).await;
    let (address, _stop) = listening(a.router.clone(), super::listener_limits(256)).await;
    let data = bytes_of(21, 200_000);
    // JSON writes a control character in six bytes.
    let artifact = GrantArtifact {
        name: "\u{1}".repeat(grants::MAX_NAME_BYTES),
        ..blob_artifact(&data)
    };
    let cid = artifact.cid.clone();
    let (_, authorization) = grant(&api, artifact, TimeDelta::minutes(5));
    a.node.refresh_keys().await.unwrap();
    assert!(
        (2_500..=grants::MAX_HEADER_VALUE_BYTES).contains(&authorization.len()),
        "{}",
        authorization.len()
    );
    let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
    let head = format!(
        "PUT /v1/uploads/{cid} HTTP/1.1\r\nhost: a\r\nauthorization: {authorization}\r\n\
         content-length: {}\r\n\r\n",
        data.len()
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    let (first, rest) = data.split_at(70_000);
    stream.write_all(first).await.unwrap();
    tokio::time::sleep(PAUSE).await;
    stream.write_all(rest).await.unwrap();
    let answer = read_until(&mut stream, "\r\n\r\n").await;
    assert!(answer.starts_with("HTTP/1.1 201 "), "{answer}");
    imported(&a, &cid).await;
    assert_eq!(download(&a, &cid).await, (StatusCode::OK, data));
}

#[tokio::test]
async fn a_long_download_outlives_a_pause_and_a_full_listener() {
    use tokio::io::AsyncWriteExt as _;
    let router = axum::Router::new().route(
        "/slow",
        axum::routing::get(|| async {
            Body::from_stream(futures_util::stream::unfold(0, |sent| async move {
                if sent == 2 {
                    return None;
                }
                if sent > 0 {
                    tokio::time::sleep(PAUSE).await;
                }
                Some((
                    Ok::<_, std::io::Error>(Bytes::from(format!("piece-{sent}"))),
                    sent + 1,
                ))
            }))
        }),
    );
    let limits = ghostrack_node_listener::Limits {
        total: 1,
        ..super::listener_limits(256)
    };
    let (address, _stop) = listening(router, limits).await;
    let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
    stream
        .write_all(b"GET /slow HTTP/1.1\r\nhost: a\r\n\r\n")
        .await
        .unwrap();
    read_until(&mut stream, "piece-0").await;
    // Another connection is refused and does not cut the transfer.
    let mut other = tokio::net::TcpStream::connect(address).await.unwrap();
    let refused = tokio::io::AsyncReadExt::read(&mut other, &mut [0_u8; 1]).await;
    assert!(matches!(refused, Ok(0) | Err(_)), "{refused:?}");
    read_until(&mut stream, "piece-1").await;
}

#[tokio::test]
async fn a_connection_idle_for_the_proxys_reuse_takes_another_request() {
    use tokio::io::AsyncWriteExt as _;
    let api = Arc::new(FakeApi::default());
    let a = node(plain(&api, "a", 1 << 30)).await;
    let (address, _stop) = listening(a.router.clone(), super::listener_limits(256)).await;
    let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
    for wait in [6, 0] {
        stream
            .write_all(b"GET /healthz HTTP/1.1\r\nhost: a\r\n\r\n")
            .await
            .unwrap();
        let answer = read_until(&mut stream, "\r\n\r\nok").await;
        assert!(answer.starts_with("HTTP/1.1 200 "), "{answer}");
        tokio::time::sleep(Duration::from_secs(wait)).await;
    }
}

/// Every line and span of the iroh stack that may name a peer is off,
/// the blob store's errors are not.
#[test]
fn the_log_filter_keeps_peer_addresses_out() {
    let (lines, _logs) = log_lines();
    macro_rules! logs {
        ($($target:literal),*) => {$(
            tracing::error!(target: $target, "peer of {}", $target);
        )*};
    }
    macro_rules! passes {
        ($level:ident, $target:literal) => {{
            let before = lines.text().len();
            tracing::$level!(target: $target, "a line");
            lines.text().len() > before
        }};
    }
    // The address a client sent as its server name, and the runs of the
    // garbage collector the node has no use for, are dropped.
    assert!(!passes!(warn, "rustls::msgs::handshake"));
    assert!(passes!(error, "rustls::common_state"));
    assert!(!passes!(info, "iroh_blobs::store::gc"));
    assert!(passes!(warn, "iroh_blobs::store::gc"));
    assert!(passes!(error, "iroh_blobs::store::gc"));
    assert!(passes!(info, "iroh_blobs::store::fs"));
    assert!(passes!(info, "ghostrack_artifact_node::queue"));
    // The backing stores' clients keep their warnings.
    assert!(passes!(warn, "russh::client"));
    assert!(passes!(warn, "hyper_util::client"));
    lines.0.lock().unwrap().clear();
    logs!(
        "iroh::socket::transports",
        "iroh::protocol",
        "iroh::_events::link_change",
        "iroh_relay::client",
        "noq::endpoint",
        "noq_proto::connection",
        "noq_udp",
        "libp2p_swarm",
        "quinn::endpoint"
    );
    assert_eq!(lines.text(), "");
    logs!("iroh_blobs::store::fs", "ghostrack_artifact_node::queue");
    let text = lines.text();
    assert!(
        text.contains("peer of iroh_blobs::store::fs")
            && text.contains("peer of ghostrack_artifact_node::queue"),
        "{text}"
    );
}

#[test]
fn the_catalogs_scratch_stays_in_memory() {
    let root = tempfile::tempdir().unwrap();
    let catalog = super::local::Catalog::open(&root.path().join("catalog.sqlite")).unwrap();
    assert_eq!(catalog.temp_store(), 2);
}

// The SFTP backing store, on the shared client's test server in
// front of the installed OpenSSH sftp-server.

/// A store on `server`'s `store` directory for a node of its own ID.
fn sftp_store(server: &ghostrack_sftp::fixture::Server) -> (Uuid, Arc<dyn ObjectStore>) {
    let node_id = Uuid::now_v7();
    let store = super::sftp::Sftp::new(server.target(), "store", node_id);
    (node_id, Arc::new(store))
}

async fn sftp_server() -> ghostrack_sftp::fixture::Server {
    let server = ghostrack_sftp::fixture::Server::start().await.unwrap();
    std::fs::create_dir(server.work().join("store")).unwrap();
    server
}

/// A node backed by `objects`.
async fn sftp_node(
    api: &Arc<FakeApi>,
    name: &'static str,
    store: Uuid,
    objects: &Arc<dyn ObjectStore>,
) -> TestNode {
    let mut setup = plain(api, name, 1 << 30);
    setup.backing = Some((store, Arc::clone(objects), None));
    node(setup).await
}

async fn upload_collection(api: &FakeApi, node: &TestNode, members: &[(&str, &[u8])]) -> String {
    let artifact = collection_artifact(members);
    let (_, valid) = grant(api, artifact.clone(), TimeDelta::minutes(5));
    assert_eq!(
        upload(node, &artifact.cid, &valid, tar_of(members)).await.0,
        StatusCode::CREATED
    );
    artifact.cid
}

/// The names in a copy's directory and its `blobs`.
fn files_of(server: &ghostrack_sftp::fixture::Server, cid: &str) -> Vec<String> {
    let directory = server.work().join("store/p/v1").join(cid);
    let mut names = Vec::new();
    for path in [directory.clone(), directory.join("blobs")] {
        let Ok(entries) = std::fs::read_dir(&path) else {
            continue;
        };
        for entry in entries {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_file() {
                names.push(entry.file_name().into_string().unwrap());
            }
        }
    }
    names.sort();
    names
}

async fn local_bytes(local: &Local, hash: Hash) -> Vec<u8> {
    local.store.blobs().get_bytes(hash).await.unwrap().to_vec()
}

#[tokio::test]
#[ignore = "requires the installed OpenSSH sftp-server subsystem"]
async fn openssh_artifact_copies_are_written_and_read_back_exactly() {
    use std::os::unix::fs::PermissionsExt as _;
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let server = sftp_server().await;
    let (_, objects) = sftp_store(&server);
    let store = Uuid::now_v7();
    let a = sftp_node(&api, "a", store, &objects).await;
    let backing = a.node.backing.clone().unwrap();
    // Larger than a window of default requests: the limits' request size.
    let data = bytes_of(7, 3 << 20);
    let blob = put(&a.node.local, &data, false, Utc::now()).await;
    let big = bytes_of(9, 700_000);
    let members: [(&str, &[u8]); 3] = [("x", b"xx"), ("y/z", &big), ("e", b"")];
    let collection = upload_collection(&api, &a, &members).await;
    backing.write_copy(&a.node.local, &blob).await.unwrap();
    backing
        .write_copy(&a.node.local, &collection)
        .await
        .unwrap();
    assert!(backing.has_copy(&blob).await.unwrap());
    assert!(backing.has_copy(&collection).await.unwrap());
    assert_eq!(backing.copy_bytes(&blob).await.unwrap(), Some(3 << 20));
    assert_eq!(
        backing.copy_bytes(&collection).await.unwrap(),
        Some(700_002)
    );
    let stored = server.work().join("store/p/v1").join(&blob).join("bao");
    assert_eq!(std::fs::read(&stored).unwrap(), bao_of(&data).await);
    assert_eq!(
        std::fs::metadata(&stored).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_eq!(
        std::fs::metadata(stored.parent().unwrap())
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o700
    );

    // Read back into a fresh local store.
    let b = node(plain(&api, "b", 1 << 30)).await;
    let reader = Backing::new(store, Arc::clone(&objects), "p", None);
    let restored = reader
        .read_copy(&b.node.local, &blob, 1 << 30, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(restored.bytes, 3 << 20);
    assert_eq!(local_bytes(&b.node.local, restored.tag.hash()).await, data);
    let restored = reader
        .read_copy(&b.node.local, &collection, 1 << 30, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(restored.bytes, 700_002);
    for (_, member) in members {
        let hash = Hash::from_bytes(*blake3::hash(member).as_bytes());
        assert_eq!(local_bytes(&b.node.local, hash).await, member);
    }
    // Nothing staged is left.
    assert!(
        files_of(&server, &collection)
            .iter()
            .all(|name| !name.starts_with('.'))
    );
}

#[tokio::test]
#[ignore = "requires the installed OpenSSH sftp-server subsystem"]
async fn openssh_artifact_two_nodes_write_one_cid_at_once() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let server = sftp_server().await;
    let store = Uuid::now_v7();
    let (_, first) = sftp_store(&server);
    let (_, second) = sftp_store(&server);
    let a = sftp_node(&api, "a", store, &first).await;
    let b = sftp_node(&api, "b", store, &second).await;
    let data = bytes_of(3, 4 << 20);
    let blob = put(&a.node.local, &data, false, Utc::now()).await;
    assert_eq!(put(&b.node.local, &data, false, Utc::now()).await, blob);
    let members: [(&str, &[u8]); 2] = [("m", &data[..600_000]), ("n", b"nn")];
    let collection = upload_collection(&api, &a, &members).await;
    assert_eq!(upload_collection(&api, &b, &members).await, collection);
    let (backing_a, backing_b) = (
        a.node.backing.clone().unwrap(),
        b.node.backing.clone().unwrap(),
    );
    let (one, two, three, four) = tokio::join!(
        backing_a.write_copy(&a.node.local, &blob),
        backing_b.write_copy(&b.node.local, &blob),
        backing_a.write_copy(&a.node.local, &collection),
        backing_b.write_copy(&b.node.local, &collection),
    );
    for result in [one, two, three, four] {
        result.unwrap();
    }
    let c = node(plain(&api, "c", 1 << 30)).await;
    for cid in [&blob, &collection] {
        assert!(backing_a.has_copy(cid).await.unwrap());
        assert!(
            backing_b
                .read_copy(&c.node.local, cid, 1 << 30, None)
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            files_of(&server, cid)
                .iter()
                .all(|name| !name.starts_with('.'))
        );
    }
    assert_eq!(
        std::fs::read(server.work().join("store/p/v1").join(&blob).join("bao")).unwrap(),
        bao_of(&data).await
    );
}

/// How long after `started` `local` held `data` complete, polled for at
/// most `most`.
async fn complete_after(
    local: &Local,
    data: &[u8],
    started: std::time::Instant,
    most: Duration,
) -> Duration {
    let hash = Hash::from_bytes(*blake3::hash(data).as_bytes());
    while started.elapsed() < most {
        if let Ok(iroh_blobs::api::proto::BlobStatus::Complete { .. }) =
            local.store.blobs().status(hash).await
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    started.elapsed()
}

/// Wait until `count()` reaches `at_least`, for at most two seconds.
async fn reaches(count: impl Fn() -> usize, at_least: usize) {
    for _ in 0..200 {
        if count() >= at_least {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
#[ignore = "requires the installed OpenSSH sftp-server subsystem"]
async fn openssh_artifact_writes_take_three_channels_and_a_read_finds_the_fourth() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let server = sftp_server().await;
    let (_, objects) = sftp_store(&server);
    let store = Uuid::now_v7();
    let a = sftp_node(&api, "a", store, &objects).await;
    let backing = a.node.backing.clone().unwrap();
    let small: [(&str, &[u8]); 2] = [("x", b"xx"), ("y", b"yy")];
    let ready = upload_collection(&api, &a, &small).await;
    backing.write_copy(&a.node.local, &ready).await.unwrap();
    // Two copies at once: six members want a channel, more than one copy
    // ever puts at once.
    let (one, other) = (many_members(16, 2_000), many_members(16, 3_000));
    let one = upload_collection(&api, &a, &as_members(&one)).await;
    let other = upload_collection(&api, &a, &as_members(&other)).await;
    let delay = Duration::from_millis(1500);
    server.fsync_delay(Some(delay));
    let writing: Vec<_> = [one.clone(), other.clone()]
        .into_iter()
        .map(|cid| {
            let (backing, local) = (Arc::clone(&backing), Arc::clone(&a.node.local));
            tokio::spawn(async move { backing.write_copy(&local, &cid).await })
        })
        .collect();
    reaches(|| server.most_fsyncs(), 3).await;
    assert_eq!(server.most_fsyncs(), 3);
    // A reader meanwhile gets its member on the channel the writes leave
    // it, with no wait for an fsync; the other member waits its turn.
    let b = node(plain(&api, "b", 1 << 30)).await;
    let started = std::time::Instant::now();
    let reading = {
        let (backing, local) = (Arc::clone(&backing), Arc::clone(&b.node.local));
        let ready = ready.clone();
        tokio::spawn(async move {
            let restored = backing.read_copy(&local, &ready, 1 << 30, Some("y")).await;
            restored.unwrap().map(|restored| restored.bytes)
        })
    };
    let got = complete_after(&b.node.local, b"yy", started, delay * 4).await;
    assert!(got < delay, "{got:?}");
    assert_eq!(reading.await.unwrap(), Some(4));
    for writing in writing {
        writing.await.unwrap().unwrap();
    }
    // Three writes at once, never four, whatever the copies want.
    assert_eq!(server.most_fsyncs(), 3);
    server.fsync_delay(None);
    assert!(backing.has_copy(&one).await.unwrap());
    assert!(backing.has_copy(&other).await.unwrap());
}

#[tokio::test]
#[ignore = "requires the installed OpenSSH sftp-server subsystem"]
async fn openssh_artifact_members_no_reader_asked_for_leave_a_reader_its_channel() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let server = sftp_server().await;
    let (_, objects) = sftp_store(&server);
    let store = Uuid::now_v7();
    let a = sftp_node(&api, "a", store, &objects).await;
    let backing = a.node.backing.clone().unwrap();
    let small: [(&str, &[u8]); 1] = [("y", b"yy")];
    let ready = upload_collection(&api, &a, &small).await;
    let owned = many_members(6, 2_000);
    let big = upload_collection(&api, &a, &as_members(&owned)).await;
    for cid in [&ready, &big] {
        backing.write_copy(&a.node.local, cid).await.unwrap();
    }
    // Every member of `big` downloads slowly, and two fills of it that
    // name no member want six channels at once.
    let delay = Duration::from_millis(1500);
    server.slow_reads(Some((&format!("{big}/blobs/"), delay)));
    let mut readers = Vec::new();
    let mut fills = Vec::new();
    for name in ["b", "c"] {
        let reader = node(plain(&api, name, 1 << 30)).await;
        let (backing, local) = (Arc::clone(&backing), Arc::clone(&reader.node.local));
        let big = big.clone();
        fills.push(tokio::spawn(async move {
            let restored = backing.read_copy(&local, &big, 1 << 30, None).await;
            restored.unwrap().map(|restored| restored.bytes)
        }));
        readers.push(reader);
    }
    reaches(|| server.most_held_reads(), 3).await;
    // A reader's calls meanwhile (`done`, the roots, its member) find the
    // channel those reads leave them, with no wait for a download.
    let d = node(plain(&api, "d", 1 << 30)).await;
    let started = std::time::Instant::now();
    let restored = backing
        .read_copy(&d.node.local, &ready, 1 << 30, Some("y"))
        .await
        .unwrap()
        .unwrap();
    assert!(started.elapsed() < delay, "{:?}", started.elapsed());
    assert_eq!(restored.bytes, 2);
    for fill in fills {
        assert_eq!(fill.await.unwrap(), Some(6 * 2_000));
    }
    // Three such reads at once, never four.
    assert_eq!(server.most_held_reads(), 3);
}

#[tokio::test]
#[ignore = "requires the installed OpenSSH sftp-server subsystem"]
async fn openssh_artifact_a_retried_persist_skips_what_it_published() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let server = sftp_server().await;
    let (node_id, objects) = sftp_store(&server);
    let store = Uuid::now_v7();
    let a = sftp_node(&api, "a", store, &objects).await;
    let backing = a.node.backing.clone().unwrap();
    // Three members of four default requests each, then meta, the hash
    // sequence and done of one each.
    let (one, two, three) = (
        bytes_of(1, 100_000),
        bytes_of(2, 100_000),
        bytes_of(3, 100_000),
    );
    let members: [(&str, &[u8]); 3] = [("one", &one), ("two", &two), ("three", &three)];
    let collection = upload_collection(&api, &a, &members).await;
    // Another node's staged file, from a write it never finished.
    let directory = server.work().join("store/p/v1").join(&collection);
    std::fs::create_dir_all(&directory).unwrap();
    let foreign = format!(".meta.tmp-{}-{}", Uuid::now_v7(), Uuid::now_v7());
    std::fs::write(directory.join(&foreign), b"partial").unwrap();

    // The connection drops at the sixth write, with the members written
    // three at once: none or one is published, the others staged in part.
    let connections = server.connections();
    server.drop_after_writes(5);
    assert!(
        backing
            .write_copy(&a.node.local, &collection)
            .await
            .is_err()
    );
    let own = format!(".tmp-{node_id}-");
    let names = files_of(&server, &collection);
    let staged = names.iter().filter(|name| name.contains(&own)).count();
    let published = names
        .iter()
        .filter(|name| {
            !name.starts_with('.') && !["done", "meta", "hashseq"].contains(&name.as_str())
        })
        .count();
    assert!(staged >= 1, "{names:?}");
    assert!(published <= 1, "{names:?}");
    assert!(!names.contains(&"done".to_owned()), "{names:?}");

    // The dropped connection's other channels may still count the writes
    // they had sent: wait until the count settles.
    let mut before = server.writes();
    loop {
        tokio::time::sleep(Duration::from_millis(200)).await;
        if server.writes() == before {
            break;
        }
        before = server.writes();
    }
    backing
        .write_copy(&a.node.local, &collection)
        .await
        .unwrap();
    // Only what was not published is written again.
    assert_eq!(server.writes() - before, 4 * (3 - published) + 1 + 1 + 1);
    // The first write's connection, then the retry's.
    assert_eq!(server.connections(), connections + 2);
    let names = files_of(&server, &collection);
    assert!(names.iter().all(|name| !name.contains(&own)), "{names:?}");
    assert!(names.contains(&foreign));
    assert!(backing.has_copy(&collection).await.unwrap());
    // Deleting the CID takes every file, the other node's too.
    backing.delete_copy(&collection).await.unwrap();
    assert!(!directory.exists());
}

#[tokio::test]
#[ignore = "requires the installed OpenSSH sftp-server subsystem"]
async fn openssh_artifact_a_delete_removes_files_then_directories() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let server = sftp_server().await;
    let (_, objects) = sftp_store(&server);
    let store = Uuid::now_v7();
    let a = sftp_node(&api, "a", store, &objects).await;
    let backing = a.node.backing.clone().unwrap();
    let members: [(&str, &[u8]); 2] = [("p", b"pp"), ("q", b"qq")];
    let collection = upload_collection(&api, &a, &members).await;
    backing
        .write_copy(&a.node.local, &collection)
        .await
        .unwrap();
    let v1 = server.work().join("store/p/v1");
    let blobs = v1.join(&collection).join("blobs");
    std::fs::write(
        blobs.join(format!(".x.tmp-{}-{}", Uuid::now_v7(), Uuid::now_v7())),
        b"x",
    )
    .unwrap();
    assert_eq!(files_of(&server, &collection).len(), 6);
    backing.delete_copy(&collection).await.unwrap();
    assert!(!v1.join(&collection).exists());
    assert!(v1.is_dir() && server.work().join("store/p").is_dir());
    assert!(!backing.has_copy(&collection).await.unwrap());
    backing.delete_copy(&collection).await.unwrap();
}

#[tokio::test]
#[ignore = "requires the installed OpenSSH sftp-server subsystem"]
async fn openssh_artifact_full_only_from_free_space() {
    use ghostrack_sftp::russh_sftp::extensions::Statvfs;
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let server = sftp_server().await;
    let (_, objects) = sftp_store(&server);
    let store = Uuid::now_v7();
    let a = sftp_node(&api, "a", store, &objects).await;
    let backing = a.node.backing.clone().unwrap();
    let blob = put(&a.node.local, &bytes_of(5, 50_000), false, Utc::now()).await;
    server.statvfs(Some(Statvfs {
        block_size: 4096,
        fragment_size: 4096,
        blocks: 1_000_000,
        blocks_free: 2,
        blocks_avail: 2,
        inodes: 0,
        inodes_free: 0,
        inodes_avail: 0,
        fs_id: 0,
        flags: 0,
        name_max: 255,
    }));
    let before = server.writes();
    assert_eq!(
        backing.write_copy(&a.node.local, &blob).await,
        Err(BackingError::Full)
    );
    assert_eq!(server.writes(), before, "nothing is written");

    // Without statvfs a refused write says nothing about the room. The
    // refused call closed its channel, so the next one is new and has no
    // statvfs.
    server.statvfs(None);
    server.without_statvfs(true);
    server.fail_writes(true);
    assert_eq!(
        backing.write_copy(&a.node.local, &blob).await,
        Err(BackingError::Unavailable)
    );
    server.fail_writes(false);
    backing.write_copy(&a.node.local, &blob).await.unwrap();
    assert!(backing.has_copy(&blob).await.unwrap());
}

#[tokio::test]
#[ignore = "requires the installed OpenSSH sftp-server subsystem"]
async fn openssh_artifact_calls_take_the_channel_the_last_left() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let server = sftp_server().await;
    let (_, objects) = sftp_store(&server);
    let store = Uuid::now_v7();
    let a = sftp_node(&api, "a", store, &objects).await;
    let backing = a.node.backing.clone().unwrap();
    let data: Vec<(String, Vec<u8>)> = (0..12_u8)
        .map(|index| {
            (
                format!("m{index}"),
                bytes_of(index, 1_000 + usize::from(index)),
            )
        })
        .collect();
    let members: Vec<(&str, &[u8])> = data
        .iter()
        .map(|(name, bytes)| (name.as_str(), bytes.as_slice()))
        .collect();
    let collection = upload_collection(&api, &a, &members).await;
    let before = server.channels();
    // Three calls at once: the copies open three channels and
    // keep them, and every later call takes one of those, the members'
    // writes and reads too.
    backing
        .write_copy(&a.node.local, &collection)
        .await
        .unwrap();
    assert!(backing.has_copy(&collection).await.unwrap());
    assert_eq!(
        backing.copy_bytes(&collection).await.unwrap(),
        Some((0..12).map(|index| 1_000 + index).sum())
    );
    let c = node(plain(&api, "c", 1 << 30)).await;
    assert!(
        backing
            .read_copy(&c.node.local, &collection, 1 << 30, None)
            .await
            .unwrap()
            .is_some()
    );
    let kept = server.channels() - before;
    assert_eq!(kept, super::backing::COPIES);

    // A failed call closes its channel, with what it left open there:
    // once each kept channel failed a write, the next call opens one.
    let blob = put(&a.node.local, &bytes_of(40, 50_000), false, Utc::now()).await;
    server.fail_writes(true);
    for _ in 0..kept {
        assert_eq!(
            backing.write_copy(&a.node.local, &blob).await,
            Err(BackingError::Unavailable)
        );
    }
    assert_eq!(server.channels() - before, kept);
    server.fail_writes(false);
    let before = server.channels();
    backing.write_copy(&a.node.local, &blob).await.unwrap();
    assert_eq!(server.channels(), before + 1);
    assert_eq!(server.connections(), 1);
}

#[tokio::test]
#[ignore = "requires the installed OpenSSH sftp-server subsystem"]
async fn openssh_artifact_symlinks_are_refused_and_never_read() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let server = sftp_server().await;
    let (_, objects) = sftp_store(&server);
    let store = Uuid::now_v7();
    let a = sftp_node(&api, "a", store, &objects).await;
    let backing = a.node.backing.clone().unwrap();
    let data = bytes_of(6, 10_000);
    let blob = put(&a.node.local, &data, false, Utc::now()).await;
    let outside = server.work().join("outside");
    std::fs::create_dir(&outside).unwrap();
    std::fs::write(outside.join("done"), "10000\n").unwrap();
    let bao = bao_of(&data).await;
    std::fs::write(outside.join("bao"), &bao).unwrap();
    let v1 = server.work().join("store/p/v1");
    std::fs::create_dir_all(&v1).unwrap();

    // A link as a component of the copy's path.
    std::os::unix::fs::symlink(&outside, v1.join(&blob)).unwrap();
    assert!(backing.has_copy(&blob).await.is_err());
    assert!(backing.write_copy(&a.node.local, &blob).await.is_err());
    assert!(backing.delete_copy(&blob).await.is_err());
    let c = node(plain(&api, "c", 1 << 30)).await;
    assert!(
        backing
            .read_copy(&c.node.local, &blob, 1 << 30, None)
            .await
            .is_err()
    );

    // A link at a key.
    std::fs::remove_file(v1.join(&blob)).unwrap();
    std::fs::create_dir(v1.join(&blob)).unwrap();
    std::os::unix::fs::symlink(outside.join("done"), v1.join(&blob).join("done")).unwrap();
    std::os::unix::fs::symlink(outside.join("bao"), v1.join(&blob).join("bao")).unwrap();
    assert!(backing.has_copy(&blob).await.is_err());
    assert!(backing.write_copy(&a.node.local, &blob).await.is_err());
    assert!(
        backing
            .read_copy(&c.node.local, &blob, 1 << 30, None)
            .await
            .is_err()
    );
    let mut outside_files: Vec<_> = std::fs::read_dir(&outside)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    outside_files.sort();
    assert_eq!(outside_files, ["bao", "done"]);
    assert_eq!(std::fs::read(outside.join("bao")).unwrap(), bao);
}

#[tokio::test]
#[ignore = "requires the installed OpenSSH sftp-server subsystem"]
async fn openssh_artifact_a_host_key_mismatch_is_refused() {
    use ghostrack_sftp::russh::keys::ssh_key::Fingerprint;
    let server = sftp_server().await;
    let mut target = server.target();
    target.host_key = Fingerprint::Sha256([0; 32]);
    let error = ghostrack_sftp::Connections::<super::sftp::ArtifactStore>::default()
        .get(&target, &ghostrack_sftp::Options::default())
        .await
        .err()
        .unwrap();
    assert_eq!(
        error.to_string(),
        "artifact store SSH host key does not match"
    );
    let store = super::sftp::Sftp::new(target, "store", Uuid::now_v7());
    assert_eq!(
        ObjectStore::head(&store, "p/v1/x/done").await,
        Err(BackingError::Unavailable)
    );
}

#[tokio::test]
#[ignore = "requires the installed OpenSSH sftp-server subsystem"]
async fn openssh_artifact_a_dropped_read_fails_and_the_next_reconnects() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let server = sftp_server().await;
    let (_, objects) = sftp_store(&server);
    let store = Uuid::now_v7();
    let a = sftp_node(&api, "a", store, &objects).await;
    let backing = a.node.backing.clone().unwrap();
    let data = bytes_of(8, 2 << 20);
    let blob = put(&a.node.local, &data, false, Utc::now()).await;
    backing.write_copy(&a.node.local, &blob).await.unwrap();
    let c = node(plain(&api, "c", 1 << 30)).await;
    let connections = server.connections();
    server.drop_after_reads(2);
    assert!(
        backing
            .read_copy(&c.node.local, &blob, 1 << 30, None)
            .await
            .is_err()
    );
    let restored = backing
        .read_copy(&c.node.local, &blob, 1 << 30, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(local_bytes(&c.node.local, restored.tag.hash()).await, data);
    assert_eq!(server.connections(), connections + 1);
}

#[test]
fn a_node_refuses_an_identity_whose_store_kind_differs() {
    let text = include_str!("../artifact-node.example.toml");
    let config: super::config::Config = toml::from_str(text).unwrap();
    let backing = config.backing.as_ref().unwrap();
    let mut identity = ghostrack_artifact_wire::NodeIdentity {
        node_id: config.node_id,
        name: config.name.clone(),
        origin: "https://radicle-ci-artifacts-de-1.example.org".to_owned(),
        store_id: Some(backing.store_id),
        store_kind: Some("s3".to_owned()),
        ipv4: None,
    };
    super::check_identity(&identity, &config).unwrap();
    identity.store_kind = Some("sftp".to_owned());
    let error = super::check_identity(&identity, &config).unwrap_err();
    assert!(error.to_string().contains("store kind"), "{error}");
    // An identity without a kind, kept from or given by an older backend, still
    // starts the node.
    identity.store_kind = None;
    super::check_identity(&identity, &config).unwrap();
    let kept: ghostrack_artifact_wire::NodeIdentity = serde_json::from_value(serde_json::json!({
        "node_id": config.node_id,
        "name": config.name,
        "origin": "https://radicle-ci-artifacts-de-1.example.org",
        "port": 443,
        "store_id": backing.store_id,
    }))
    .unwrap();
    super::check_identity(&kept, &config).unwrap();
    identity.store_kind = Some("s3".to_owned());
    identity.store_id = Some(Uuid::nil());
    assert!(super::check_identity(&identity, &config).is_err());
}

// Sync between nodes and the ingest hold.

/// A node with iroh, and without a store unless one is given.
async fn iroh_node(
    api: &Arc<FakeApi>,
    name: &'static str,
    limit: u64,
    backing: Option<(Uuid, Arc<dyn ObjectStore>, Option<u64>)>,
) -> TestNode {
    let mut setup = plain(api, name, limit);
    setup.iroh = true;
    setup.backing = backing;
    node(setup).await
}

fn stopped() -> tokio::sync::watch::Receiver<bool> {
    let (stop, stopped) = tokio::sync::watch::channel(false);
    std::mem::forget(stop);
    stopped
}

#[tokio::test]
async fn sync_fetches_the_wants_from_a_peer_and_reports_them() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let a = iroh_node(&api, "a", 1 << 30, None).await;
    let b = iroh_node(&api, "b", 1 << 30, None).await;
    let first = bytes_of(30, 100_000);
    let second = bytes_of(31, 50_000);
    let first_cid = uploaded(&api, &a, &first).await;
    let second_cid = uploaded(&api, &a, &second).await;
    drain_all(&a.node).await;
    // A CID the backend lists but no grant admitted is passed over.
    let unknown = cid_text(Kind::Blob, &[44; 32]);
    api.state.lock().unwrap().extra_wants.push(Want {
        cid: unknown.clone(),
        kind: Kind::Blob,
        bytes: 10,
    });
    let pass = super::sync::pass(&b.node, &stopped()).await.unwrap();
    assert_eq!(
        (pass.end, pass.done, pass.skipped),
        (super::sync::PassEnd::CaughtUp, 2, 1)
    );
    assert!(b.node.local.is_local(&first_cid).unwrap());
    assert!(b.node.local.is_local(&second_cid).unwrap());
    drain_all(&b.node).await;
    let b_id = b.node.node_id;
    assert_eq!(api.sync_of(b_id, &first_cid).as_deref(), Some("done"));
    assert_eq!(api.sync_of(b_id, &second_cid).as_deref(), Some("done"));
    assert_eq!(api.sync_of(b_id, &unknown).as_deref(), Some("skipped"));
    assert_eq!(
        api.holding(b_id, &first_cid, "local").as_deref(),
        Some("live")
    );
    // A node never syncs what it took itself; a CID synced and evicted is
    // not offered again.
    api.state.lock().unwrap().extra_wants.clear();
    assert_eq!(
        super::sync::pass(&a.node, &stopped()).await.unwrap().done,
        0
    );
    b.node.local.evict(&first_cid).await.unwrap();
    drain_all(&b.node).await;
    let again = super::sync::pass(&b.node, &stopped()).await.unwrap();
    assert_eq!((again.done, again.skipped), (0, 0));
    assert!(!b.node.local.is_local(&first_cid).unwrap());
    drop((a.iroh, b.iroh));
}

#[tokio::test]
async fn a_cache_only_node_syncs_only_what_was_published_since_it_was_made_within_half_its_limit() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let a = iroh_node(&api, "a", 1 << 30, None).await;
    let before = uploaded(&api, &a, &bytes_of(32, 10_000)).await;
    drain_all(&a.node).await;
    let size = 40_000_usize;
    let disk = blob_disk_bytes(size as u64);
    // Half of B's limit holds two of the sizes below, not three.
    let b = iroh_node(&api, "b", disk * 5, None).await;
    let big = uploaded(&api, &a, &bytes_of(33, size * 3)).await;
    let mut small = Vec::new();
    for seed in 34..38 {
        small.push(uploaded(&api, &a, &bytes_of(seed, size)).await);
    }
    drain_all(&a.node).await;
    let pass = super::sync::pass(&b.node, &stopped()).await.unwrap();
    drain_all(&b.node).await;
    let b_id = b.node.node_id;
    // Published before B: never offered.
    assert_eq!(api.sync_of(b_id, &before), None);
    // Above half its limit: skipped.
    assert_eq!(api.sync_of(b_id, &big).as_deref(), Some("skipped"));
    // Newest first: the two newest fit half the limit, the rest of the
    // pass is skipped.
    assert_eq!(api.sync_of(b_id, &small[3]).as_deref(), Some("done"));
    assert_eq!(api.sync_of(b_id, &small[2]).as_deref(), Some("done"));
    assert_eq!(api.sync_of(b_id, &small[1]).as_deref(), Some("skipped"));
    assert_eq!(api.sync_of(b_id, &small[0]).as_deref(), Some("skipped"));
    assert_eq!((pass.done, pass.skipped), (2, 3));
    assert!(b.node.local.used().unwrap() <= disk * 5 / 2);
    drop((a.iroh, b.iroh));
}

#[tokio::test]
async fn a_node_with_a_store_waits_for_its_persists_beyond_half_its_limit() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let a = iroh_node(&api, "a", 1 << 30, None).await;
    let size = 40_000_usize;
    let disk = blob_disk_bytes(size as u64);
    let (s3, objects) = fake_s3().await;
    let b = iroh_node(&api, "b", disk * 5, Some((Uuid::now_v7(), objects, None))).await;
    let mut cids = Vec::new();
    for seed in 40..44 {
        cids.push(uploaded(&api, &a, &bytes_of(seed, size)).await);
    }
    drain_all(&a.node).await;
    // The store refuses: B's synced copies stay to be persisted.
    s3.down.store(true, Ordering::SeqCst);
    let pass = super::sync::pass(&b.node, &stopped()).await.unwrap();
    assert_eq!(pass.end, super::sync::PassEnd::Budget);
    assert_eq!(pass.done, 2);
    assert!(b.node.local.catalog.unpersisted_bytes().unwrap() <= disk * 5 / 2);
    // Persisted, the rest follows.
    s3.down.store(false, Ordering::SeqCst);
    b.node.local.catalog.hurry().unwrap();
    drain_all(&b.node).await;
    let pass = super::sync::pass(&b.node, &stopped()).await.unwrap();
    assert_eq!(pass.end, super::sync::PassEnd::CaughtUp);
    assert_eq!(pass.done, 2);
    drain_all(&b.node).await;
    for cid in &cids {
        assert_eq!(api.sync_of(b.node.node_id, cid).as_deref(), Some("done"));
    }
    drop((a.iroh, b.iroh));
}

#[tokio::test]
async fn sync_leaves_the_last_fill_permits_to_readers() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let a = iroh_node(&api, "a", 1 << 30, None).await;
    let b = iroh_node(&api, "b", 1 << 30, None).await;
    let cid = uploaded(&api, &a, &bytes_of(45, 20_000)).await;
    drain_all(&a.node).await;
    // Readers hold all but one permit: the sync waits.
    let mut held: Vec<_> = (1..Limits::default().max_fills)
        .map(|_| super::fill::permit(&b.node).unwrap())
        .collect();
    let node = Arc::clone(&b.node);
    let pass = tokio::spawn(async move { super::sync::pass(&node, &stopped()).await.unwrap() });
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(!pass.is_finished());
    assert!(!b.node.local.is_local(&cid).unwrap());
    // One given back leaves two free: it wakes the pass.
    drop(held.pop());
    let pass = tokio::time::timeout(Duration::from_secs(20), pass)
        .await
        .unwrap();
    assert_eq!(pass.unwrap().done, 1);
    assert!(b.node.local.is_local(&cid).unwrap());
    drop((a.iroh, b.iroh));
}

#[tokio::test]
async fn sync_reports_survive_a_backend_outage_and_the_node_catches_up() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let a = iroh_node(&api, "a", 1 << 30, None).await;
    let b = iroh_node(&api, "b", 1 << 30, None).await;
    let first = uploaded(&api, &a, &bytes_of(46, 20_000)).await;
    drain_all(&a.node).await;
    assert_eq!(
        super::sync::pass(&b.node, &stopped()).await.unwrap().done,
        1
    );
    // The backend goes down before the report: it stays queued.
    api.down.store(true, Ordering::SeqCst);
    assert!(!queue::drain(&b.node).await.unwrap());
    assert_eq!(
        super::sync::pass(&b.node, &stopped()).await.unwrap().end,
        super::sync::PassEnd::Down
    );
    assert!(
        b.node
            .local
            .catalog
            .queued()
            .unwrap()
            .contains(&Job::Synced { cid: first.clone() })
    );
    // Back up: the report goes, and what was published meanwhile is
    // synced.
    api.down.store(false, Ordering::SeqCst);
    let second = uploaded(&api, &a, &bytes_of(47, 20_000)).await;
    drain_all(&a.node).await;
    b.node.local.catalog.hurry().unwrap();
    drain_all(&b.node).await;
    assert_eq!(api.sync_of(b.node.node_id, &first).as_deref(), Some("done"));
    assert_eq!(
        super::sync::pass(&b.node, &stopped()).await.unwrap().done,
        1
    );
    drain_all(&b.node).await;
    assert_eq!(
        api.sync_of(b.node.node_id, &second).as_deref(),
        Some("done")
    );
    drop((a.iroh, b.iroh));
}

#[tokio::test]
async fn sync_against_a_backend_without_it_syncs_nothing() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let a = node(plain(&api, "a", 1 << 30)).await;
    // The fake answers 404 for the calls; an old backend's 404 has no code.
    let backend: Arc<dyn Backend> = Arc::new(NoSync(api.client(a.node.node_id)));
    let api_of = super::client::Api(&*backend);
    assert_eq!(
        api_of.sync_wants(10, None).await,
        Err(CallError::Refused {
            status: 404,
            code: "not_found".into()
        })
    );
    let b = Node::new(Parts {
        node_id: a.node.node_id,
        name: "a".into(),
        origin: a.node.origin.clone(),
        local: Arc::clone(&a.node.local),
        backing: None,
        backend,
        keys: GrantKeyCache::load(None),
        limits: Limits::default(),
        endpoint: None,
        direct: DirectAddress::new(None, 1),
        identity_file: None,
        stopped: stopped(),
        readers: Arc::new(tokio::sync::Semaphore::new(1)),
    });
    let pass = super::sync::pass(&Arc::new(b), &stopped()).await.unwrap();
    assert_eq!(pass.end, super::sync::PassEnd::NoRoute);
}

#[tokio::test]
async fn an_old_backends_404_without_a_code_is_no_route_for_sync_calls() {
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, axum::Router::new()).await });
    let remote =
        super::client::Remote::new(&origin, zeroize::Zeroizing::new("t".repeat(43))).unwrap();
    assert_eq!(
        super::client::Api(&remote).sync_wants(10, None).await,
        Err(CallError::Refused {
            status: 404,
            code: super::client::NO_ROUTE.into()
        })
    );
}

/// An older backend, without the `/sync/` calls.
struct NoSync(Arc<dyn Backend>);

impl Backend for NoSync {
    fn call(
        &self,
        method: Method,
        path: String,
        body: Option<Vec<u8>>,
    ) -> BoxFuture<'_, Result<Vec<u8>, CallError>> {
        if path.starts_with("/sync/") {
            return Box::pin(async { Err(refused(404, "not_found")) });
        }
        self.0.call(method, path, body)
    }
}

#[tokio::test]
async fn an_upload_is_evicted_after_unheld_entries_and_an_expired_hold_is_none() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let size = 40_000_usize;
    let disk = blob_disk_bytes(size as u64);
    let a = node(plain(&api, "a", disk * 3)).await;
    let now = Utc::now();
    let uploaded_cid = uploaded(&api, &a, &bytes_of(48, size)).await;
    let held = a
        .node
        .local
        .catalog
        .held_until(&uploaded_cid)
        .unwrap()
        .unwrap();
    assert!(held > now + TimeDelta::days(6));
    // Two cache entries, both newer than the upload.
    let first = put(
        &a.node.local,
        &bytes_of(49, size),
        false,
        now + TimeDelta::seconds(1),
    )
    .await;
    let second = put(
        &a.node.local,
        &bytes_of(50, size),
        false,
        now + TimeDelta::seconds(2),
    )
    .await;
    // Room for one more takes the oldest unheld entry, not the upload.
    drop(a.node.local.reserve(disk).await.unwrap());
    assert!(a.node.local.is_local(&uploaded_cid).unwrap());
    assert!(!a.node.local.is_local(&first).unwrap());
    // Held entries go last, never refusing room: the next two take the
    // other cache entry, then the upload.
    let room = a.node.local.reserve(disk * 2).await.unwrap();
    assert!(!a.node.local.is_local(&second).unwrap());
    assert!(a.node.local.is_local(&uploaded_cid).unwrap());
    drop(room);
    let room = a.node.local.reserve(disk * 3).await.unwrap();
    assert!(!a.node.local.is_local(&uploaded_cid).unwrap());
    drop(room);
    // An expired hold counts as none: the older upload goes first.
    let old = uploaded(&api, &a, &bytes_of(51, size)).await;
    let newer = put(
        &a.node.local,
        &bytes_of(52, size),
        false,
        Utc::now() + TimeDelta::seconds(5),
    )
    .await;
    a.node
        .local
        .catalog
        .set_held_until(&old, Some(Utc::now() - TimeDelta::seconds(1)))
        .unwrap();
    assert!(a.node.local.catalog.held(10).unwrap().is_empty());
    drop(a.node.local.reserve(disk * 2).await.unwrap());
    assert!(!a.node.local.is_local(&old).unwrap());
    assert!(a.node.local.is_local(&newer).unwrap());
}

#[tokio::test]
async fn a_hold_is_released_only_once_another_node_holds_a_copy() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let a = iroh_node(&api, "a", 1 << 30, None).await;
    let b = iroh_node(&api, "b", 1 << 30, None).await;
    let cid = uploaded(&api, &a, &bytes_of(53, 30_000)).await;
    drain_all(&a.node).await;
    // Its own local copy is not a second one.
    assert_eq!(super::sync::release_holds(&a.node).await.unwrap(), 0);
    assert_eq!(a.node.local.catalog.held(10).unwrap(), vec![cid.clone()]);
    // B syncs it and reports its holding: A's hold goes.
    assert_eq!(
        super::sync::pass(&b.node, &stopped()).await.unwrap().done,
        1
    );
    drain_all(&b.node).await;
    assert_eq!(super::sync::release_holds(&a.node).await.unwrap(), 1);
    assert!(a.node.local.catalog.held(10).unwrap().is_empty());
    assert_eq!(a.node.local.catalog.held_until(&cid).unwrap(), None);
    drop((a.iroh, b.iroh));
}

#[tokio::test]
async fn a_hold_is_released_once_the_own_store_has_the_copy() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let (_s3, objects) = fake_s3().await;
    let mut setup = plain(&api, "a", 1 << 30);
    setup.backing = Some((Uuid::now_v7(), objects, None));
    let a = node(setup).await;
    let cid = uploaded(&api, &a, &bytes_of(54, 30_000)).await;
    // Not persisted yet: held.
    assert_eq!(super::sync::release_holds(&a.node).await.unwrap(), 0);
    drain_all(&a.node).await;
    assert_eq!(
        api.holding(a.node.node_id, &cid, "backing").as_deref(),
        Some("live")
    );
    assert_eq!(super::sync::release_holds(&a.node).await.unwrap(), 1);
    assert_eq!(a.node.local.catalog.held_until(&cid).unwrap(), None);
}

#[tokio::test]
async fn sync_pages_past_the_wants_it_cannot_fetch() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let a = iroh_node(&api, "a", 1 << 30, None).await;
    let b = iroh_node(&api, "b", 1 << 30, None).await;
    let cid = uploaded(&api, &a, &bytes_of(55, 20_000)).await;
    drain_all(&a.node).await;
    // More than a page of admitted CIDs that no node holds, listed first.
    {
        let mut state = api.state.lock().unwrap();
        for seed in 0..120_u8 {
            let unheld = cid_text(Kind::Blob, &[seed; 32]);
            state.objects.insert(unheld.clone(), (Kind::Blob, 10));
            state.extra_wants.push(Want {
                cid: unheld,
                kind: Kind::Blob,
                bytes: 10,
            });
        }
    }
    let pass = super::sync::pass(&b.node, &stopped()).await.unwrap();
    assert_eq!(
        (pass.end, pass.done, pass.skipped),
        (super::sync::PassEnd::CaughtUp, 1, 0)
    );
    assert!(b.node.local.is_local(&cid).unwrap());
    drain_all(&b.node).await;
    // Backed off: the next pass asks about none of them.
    let asked = api.calls("/objects/");
    let again = super::sync::pass(&b.node, &stopped()).await.unwrap();
    assert_eq!(
        (again.end, again.done, again.skipped),
        (super::sync::PassEnd::CaughtUp, 0, 0)
    );
    assert_eq!(api.calls("/objects/"), asked);
    drop((a.iroh, b.iroh));
}

#[tokio::test]
async fn a_want_beyond_half_the_local_tier_is_skipped_and_evicts_nothing() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let a = iroh_node(&api, "a", 1 << 30, None).await;
    let size = 40_000_usize;
    let disk = blob_disk_bytes(size as u64);
    let (_s3, objects) = fake_s3().await;
    let b = iroh_node(&api, "b", disk * 4, Some((Uuid::now_v7(), objects, None))).await;
    // B's cache: two entries it may evict.
    let now = Utc::now();
    let cached = [
        put(&b.node.local, &bytes_of(60, size), false, now).await,
        put(&b.node.local, &bytes_of(61, size), false, now).await,
    ];
    // Above B's whole tier, and between half of it and all of it.
    let whole = uploaded(&api, &a, &bytes_of(62, size * 5)).await;
    let most = uploaded(&api, &a, &bytes_of(63, size * 3)).await;
    drain_all(&a.node).await;
    // Above the largest object: never fetched.
    let huge = cid_text(Kind::Blob, &[64; 32]);
    api.state.lock().unwrap().extra_wants.push(Want {
        cid: huge.clone(),
        kind: Kind::Blob,
        bytes: Limits::default().max_object_bytes + 1,
    });
    let asked = api.calls("/objects/");
    let pass = super::sync::pass(&b.node, &stopped()).await.unwrap();
    assert_eq!(
        (pass.end, pass.done, pass.skipped),
        (super::sync::PassEnd::CaughtUp, 0, 3)
    );
    assert_eq!(api.calls("/objects/"), asked);
    for cid in &cached {
        assert!(b.node.local.is_local(cid).unwrap());
    }
    drain_all(&b.node).await;
    for cid in [&whole, &most, &huge] {
        assert_eq!(api.sync_of(b.node.node_id, cid).as_deref(), Some("skipped"));
    }
    drop((a.iroh, b.iroh));
}

#[tokio::test]
async fn room_that_eviction_cannot_make_is_refused_with_nothing_evicted() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let size = 40_000_usize;
    let disk = blob_disk_bytes(size as u64);
    let a = node(plain(&api, "a", disk * 3)).await;
    let held = uploaded(&api, &a, &bytes_of(65, size)).await;
    let cached = put(
        &a.node.local,
        &bytes_of(66, size),
        false,
        Utc::now() + TimeDelta::seconds(1),
    )
    .await;
    // Evicting the cached entry would not make room for three: refused,
    // and it stays.
    let refused = a
        .node
        .local
        .reserve_evicting(disk * 3, super::local::Evict::Unheld)
        .await
        .unwrap_err();
    assert!(refused.downcast_ref::<Full>().is_some());
    assert!(a.node.local.is_local(&cached).unwrap());
    // More than the whole tier: refused, nothing evicted, held or not.
    let refused = a.node.local.reserve(disk * 4).await.unwrap_err();
    assert!(refused.downcast_ref::<Full>().is_some());
    assert!(a.node.local.is_local(&cached).unwrap());
    assert!(a.node.local.is_local(&held).unwrap());
    // Room for two takes the cached entry only.
    drop(
        a.node
            .local
            .reserve_evicting(disk * 2, super::local::Evict::Unheld)
            .await
            .unwrap(),
    );
    assert!(!a.node.local.is_local(&cached).unwrap());
    assert!(a.node.local.is_local(&held).unwrap());
}

#[tokio::test]
async fn a_fill_never_evicts_a_held_upload() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let a = iroh_node(&api, "a", 1 << 30, None).await;
    let size = 40_000_usize;
    let disk = blob_disk_bytes(size as u64);
    let b = iroh_node(&api, "b", disk * 5, None).await;
    // B took three uploads nobody else has: held.
    let mut uploads = Vec::new();
    for seed in 67..70 {
        uploads.push(uploaded(&api, &b, &bytes_of(seed, size)).await);
    }
    drain_all(&b.node).await;
    // A want within half of B's tier, with room only where the holds are.
    let wanted = uploaded(&api, &a, &bytes_of(70, size * 2 + size / 5)).await;
    drain_all(&a.node).await;
    let pass = super::sync::pass(&b.node, &stopped()).await.unwrap();
    assert_eq!(pass.end, super::sync::PassEnd::Full);
    assert!(!b.node.local.is_local(&wanted).unwrap());
    for cid in &uploads {
        assert!(b.node.local.is_local(cid).unwrap());
    }
    // Nor does a reader: it is told the node has no room, and the uploads
    // stay.
    assert_eq!(
        download(&b, &wanted).await.0,
        StatusCode::INSUFFICIENT_STORAGE
    );
    assert!(!b.node.local.is_local(&wanted).unwrap());
    for cid in &uploads {
        assert!(b.node.local.is_local(cid).unwrap());
    }
    drop((a.iroh, b.iroh));
}

#[tokio::test]
async fn holds_are_released_while_a_sync_pass_waits_for_a_fill_permit() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let a = node(plain(&api, "a", 1 << 30)).await;
    let b = node(plain(&api, "b", 1 << 30)).await;
    let cid = uploaded(&api, &a, &bytes_of(71, 30_000)).await;
    drain_all(&a.node).await;
    // A want for A, whose fill waits: readers hold all but one permit.
    let other = cid_text(Kind::Blob, &[72; 32]);
    {
        let mut state = api.state.lock().unwrap();
        state.objects.insert(other.clone(), (Kind::Blob, 10));
        state.extra_wants.push(Want {
            cid: other,
            kind: Kind::Blob,
            bytes: 10,
        });
    }
    let readers = Arc::clone(&a.node.fills)
        .acquire_many_owned(u32::try_from(Limits::default().max_fills - 1).unwrap())
        .await
        .unwrap();
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let running = tokio::spawn(super::sync::run(
        Arc::clone(&a.node),
        stopped.clone(),
        Duration::from_hours(1),
    ));
    let checks = tokio::spawn(super::sync::check_holds(
        Arc::clone(&a.node),
        stopped,
        Duration::from_millis(100),
    ));
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(a.node.local.catalog.held(10).unwrap(), vec![cid.clone()]);
    // B holds a copy now: A's hold goes, though the pass still waits.
    api.state
        .lock()
        .unwrap()
        .holdings
        .insert((b.node.node_id, cid.clone(), "local".into()), "live".into());
    let mut released = false;
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if a.node.local.catalog.held(10).unwrap().is_empty() {
            released = true;
            break;
        }
    }
    assert!(released);
    assert!(!running.is_finished());
    stop.send(true).unwrap();
    running.await.unwrap();
    checks.await.unwrap();
    drop(readers);
}

#[tokio::test]
async fn a_catalog_of_version_1_is_migrated_with_its_rows() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("catalog.sqlite");
    {
        let connection = rusqlite::Connection::open(&path).unwrap();
        connection
            .execute_batch(
                "CREATE TABLE entries (
                    cid TEXT PRIMARY KEY, kind TEXT NOT NULL, bytes INTEGER NOT NULL,
                    disk_bytes INTEGER NOT NULL, stored_at INTEGER NOT NULL,
                    local INTEGER NOT NULL, backing_state TEXT,
                    persist_pending INTEGER NOT NULL, backing_stored_at INTEGER);
                 CREATE INDEX entries_local ON entries (stored_at) WHERE local = 1;
                 CREATE TABLE uploads (grant_id TEXT NOT NULL, cid TEXT NOT NULL,
                    at INTEGER NOT NULL, PRIMARY KEY (grant_id, cid));
                 CREATE TABLE queue (id INTEGER PRIMARY KEY AUTOINCREMENT,
                    kind TEXT NOT NULL, cid TEXT NOT NULL, detail TEXT,
                    not_before INTEGER NOT NULL DEFAULT 0,
                    attempts INTEGER NOT NULL DEFAULT 0);
                 INSERT INTO entries VALUES ('bkept', 'blob', 5, 69, 1000, 1, 'live', 0, 1000);
                 INSERT INTO uploads VALUES ('g', 'bkept', 1000);
                 INSERT INTO queue (kind, cid) VALUES ('persist', 'bkept');",
            )
            .unwrap();
    }
    for _ in 0..2 {
        let catalog = super::local::Catalog::open(&path).unwrap();
        let entry = catalog.entry("bkept").unwrap().unwrap();
        assert_eq!((entry.bytes, entry.disk_bytes, entry.local), (5, 69, true));
        assert_eq!(catalog.held_until("bkept").unwrap(), None);
        assert_eq!(
            catalog.queued().unwrap(),
            vec![Job::Persist {
                cid: "bkept".into()
            }]
        );
        drop(catalog);
        let connection = rusqlite::Connection::open(&path).unwrap();
        let version: i64 = connection
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version, super::local::CATALOG_VERSION);
    }
}

/// The interop probe (`tools/radiroh-probe`, upstream rad-artifact 0.23.3's
/// iroh and iroh-blobs): `RADIROH_PROBE`, or built into the target
/// directory's `probe`.
fn radiroh_probe() -> std::path::PathBuf {
    if let Some(path) = std::env::var_os("RADIROH_PROBE") {
        return path.into();
    }
    let repository = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let target = std::env::var_os("CARGO_TARGET_DIR")
        .map_or_else(|| repository.join("target"), std::path::PathBuf::from)
        .join("probe");
    let status = std::process::Command::new(std::env::var_os("CARGO").unwrap_or("cargo".into()))
        .args(["build", "--locked", "--manifest-path"])
        .arg(repository.join("tools/radiroh-probe/Cargo.toml"))
        .env("CARGO_TARGET_DIR", &target)
        .status()
        .unwrap();
    assert!(status.success(), "the probe does not build");
    target.join("debug/radiroh-probe")
}

#[tokio::test]
#[ignore = "builds tools/radiroh-probe, upstream's iroh stack, from crates.io"]
async fn upstream_interop() {
    let probe = radiroh_probe();
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let mut setup = plain(&api, "a", 1 << 30);
    setup.iroh = true;
    let a = node(setup).await;
    let radiroh = a.node.radiroh().unwrap();
    let address = format!("127.0.0.1:{}", a.node.iroh_port);
    // The node's location is upstream's form of its key.
    let url = tokio::process::Command::new(&probe)
        .args(["url", &a.node.endpoint_key])
        .output()
        .await
        .unwrap();
    assert!(url.status.success());
    assert_eq!(String::from_utf8(url.stdout).unwrap().trim(), radiroh);

    let blob = bytes_of(9, 1 << 20);
    let blob_cid = uploaded(&api, &a, &blob).await;
    let members: [(&str, &[u8]); 3] = [
        ("bin/tool", &bytes_of(1, 70_000)),
        ("README", b"read me\n"),
        ("share/data.txt", &bytes_of(2, 300_000)),
    ];
    let collection_cid = upload_collection(&api, &a, &members).await;
    let out = tempfile::tempdir().unwrap();
    for (cid, dir) in [(&blob_cid, "blob"), (&collection_cid, "collection")] {
        let fetched = tokio::process::Command::new(&probe)
            .args(["fetch", &radiroh, &address, cid])
            .arg(out.path().join(dir))
            .output()
            .await
            .unwrap();
        assert!(
            fetched.status.success(),
            "the probe failed for {cid}: {}",
            String::from_utf8_lossy(&fetched.stderr)
        );
    }
    assert_eq!(std::fs::read(out.path().join("blob/blob")).unwrap(), blob);
    for (name, data) in members {
        assert_eq!(
            std::fs::read(out.path().join("collection").join(name)).unwrap(),
            data,
            "{name}"
        );
    }
    drop(a.iroh);
}

// Streamed misses and the shared download domain.

/// A backing store whose `bao` objects stream slowly and only as far as
/// the gate lets them, or fail there.
struct Gated {
    inner: Arc<dyn ObjectStore>,
    /// The bytes of each `bao` object that may pass.
    open: Arc<std::sync::atomic::AtomicU64>,
    /// Fail an object at the gate instead of waiting.
    fail: Arc<AtomicBool>,
    moved: Arc<tokio::sync::Notify>,
    /// What each piece of 16 KiB waits.
    delay: Duration,
}

impl Gated {
    fn new(inner: Arc<dyn ObjectStore>, delay: Duration) -> Arc<Self> {
        Arc::new(Self {
            inner,
            open: Arc::new(std::sync::atomic::AtomicU64::new(u64::MAX)),
            fail: Arc::new(AtomicBool::new(false)),
            moved: Arc::new(tokio::sync::Notify::new()),
            delay,
        })
    }

    fn open_to(&self, bytes: u64) {
        self.open.store(bytes, Ordering::SeqCst);
        self.moved.notify_waiters();
    }

    fn fail_at_gate(&self) {
        self.fail.store(true, Ordering::SeqCst);
        self.moved.notify_waiters();
    }
}

impl ObjectStore for Gated {
    fn put_reader<'a>(
        &'a self,
        key: &'a str,
        length: u64,
        source: super::s3::Source<'a>,
    ) -> BoxFuture<'a, Result<(), BackingError>> {
        self.inner.put_reader(key, length, source)
    }

    fn put_bytes<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
    ) -> BoxFuture<'a, Result<(), BackingError>> {
        self.inner.put_bytes(key, bytes)
    }

    fn get_into<'a>(
        &'a self,
        key: &'a str,
        limit: u64,
        lane: Lane,
        output: &'a mut (dyn tokio::io::AsyncWrite + Send + Unpin),
    ) -> BoxFuture<'a, Result<u64, BackingError>> {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        if !key.ends_with("bao") {
            return self.inner.get_into(key, limit, lane, output);
        }
        Box::pin(async move {
            let (mut writer, mut reader) = tokio::io::duplex(1 << 20);
            let inner = Arc::clone(&self.inner);
            let owned = key.to_owned();
            let got =
                tokio::spawn(async move { inner.get_into(&owned, limit, lane, &mut writer).await });
            let mut sent = 0_u64;
            let mut piece = vec![0_u8; 16 * 1024];
            loop {
                let read = reader
                    .read(&mut piece)
                    .await
                    .map_err(|_| BackingError::Unavailable)?;
                if read == 0 {
                    break;
                }
                loop {
                    let moved = self.moved.notified();
                    if sent + read as u64 <= self.open.load(Ordering::SeqCst) {
                        break;
                    }
                    if self.fail.load(Ordering::SeqCst) {
                        return Err(BackingError::Unavailable);
                    }
                    moved.await;
                }
                tokio::time::sleep(self.delay).await;
                output
                    .write_all(&piece[..read])
                    .await
                    .map_err(|_| BackingError::Unavailable)?;
                sent += read as u64;
            }
            got.await.map_err(|_| BackingError::Unavailable)??;
            Ok(sent)
        })
    }

    fn get_bytes<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Vec<u8>, BackingError>> {
        self.inner.get_bytes(key)
    }

    fn head<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<u64>, BackingError>> {
        self.inner.head(key)
    }

    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), BackingError>> {
        self.inner.delete(key)
    }

    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<String>, BackingError>> {
        self.inner.list(prefix)
    }
}

/// A node backed by `gated`, with `data` uploaded, persisted, and evicted
/// from its local tier: the next download is a miss from the store.
async fn evicted_from(
    api: &Arc<FakeApi>,
    name: &'static str,
    store: Uuid,
    gated: &Arc<Gated>,
    data: &[u8],
) -> (TestNode, String) {
    evicted_from_with(api, name, store, gated, data, None).await
}

/// [`evicted_from`], with the node's grace for unfollowed fills.
async fn evicted_from_with(
    api: &Arc<FakeApi>,
    name: &'static str,
    store: Uuid,
    gated: &Arc<Gated>,
    data: &[u8],
    read_grace: Option<Duration>,
) -> (TestNode, String) {
    let mut setup = plain(api, name, 1 << 30);
    setup.read_grace = read_grace;
    let objects: Arc<dyn ObjectStore> = Arc::clone(gated) as Arc<dyn ObjectStore>;
    setup.backing = Some((store, objects, None));
    let a = node(setup).await;
    let cid = uploaded(api, &a, data).await;
    drain_all(&a.node).await;
    assert!(
        a.node
            .backing
            .as_ref()
            .unwrap()
            .has_copy(&cid)
            .await
            .unwrap()
    );
    a.node.local.evict(&cid).await.unwrap();
    // The collector takes the evicted bytes before the miss.
    let hash = Hash::from_bytes(*blake3::hash(data).as_bytes());
    for _ in 0..100 {
        if matches!(
            a.node.local.store.blobs().status(hash).await,
            Ok(iroh_blobs::api::proto::BlobStatus::NotFound)
        ) {
            return (a, cid);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("the evicted bytes were never collected");
}

fn counted(node: &TestNode) -> (u64, u64, u64) {
    let downloads = &node.node.downloads;
    (
        downloads.responses.load(Ordering::SeqCst),
        downloads.streamed_misses.load(Ordering::SeqCst),
        downloads.cut_short.load(Ordering::SeqCst),
    )
}

#[tokio::test]
async fn a_miss_streams_from_a_slow_peer_before_its_fill_ends() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let mut setup = plain(&api, "a", 1 << 30);
    setup.iroh = true;
    setup.throttle = Some(Duration::from_millis(20));
    let a = node(setup).await;
    let mut setup = plain(&api, "b", 1 << 30);
    setup.iroh = true;
    let b = node(setup).await;
    let data = bytes_of(31, 2 << 20);
    let cid = uploaded(&api, &a, &data).await;
    drain_all(&a.node).await;
    let fetched = fetch(&b.public, &format!("/{cid}/dist/tool%20v1.bin"), &[]).await;
    assert_eq!(fetched.status, StatusCode::OK);
    assert!(fetched.headers_after < super::serve::FIRST_BYTE_WAIT);
    // 128 chunk groups at 20 ms: the first bytes come long before the end.
    let first = fetched.first_bytes_after.unwrap();
    assert!(
        first + Duration::from_secs(1) < fetched.done_after,
        "{first:?} {:?}",
        fetched.done_after
    );
    assert!(fetched.complete);
    assert_eq!(fetched.body, data);
    let headers = &fetched.headers;
    assert_eq!(
        headers[header::CONTENT_DISPOSITION],
        "attachment; filename=\"tool v1.bin\"; filename*=UTF-8''tool%20v1.bin"
    );
    assert_eq!(headers[header::CONTENT_TYPE], "application/octet-stream");
    assert_eq!(headers[header::X_CONTENT_TYPE_OPTIONS], "nosniff");
    assert_eq!(headers[header::ETAG], format!("\"{cid}\"").as_str());
    assert_eq!(headers[header::ACCEPT_RANGES], "bytes");
    assert_eq!(
        headers[header::CACHE_CONTROL],
        "public, max-age=31536000, immutable"
    );
    assert_eq!(counted(&b), (1, 1, 0));
    installed(&b, &cid).await;
    // A read fill counts as synced.
    assert!(
        b.node
            .local
            .catalog
            .queued()
            .unwrap()
            .contains(&Job::Synced { cid: cid.clone() })
    );
    // The local copy now, by either listener.
    let local = fetch(&b.public, &format!("/{cid}/x"), &[("range", "bytes=10-19")]).await;
    assert_eq!(local.status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(local.body, data[10..20]);
    assert_eq!(download(&b, &cid).await, (StatusCode::OK, data));
    assert_eq!(counted(&b), (3, 1, 0));
    drop((a.iroh, b.iroh));
}

/// A miss filled from the own store's slow copy streams as it verifies.
async fn streams_from_the_own_store(objects: Arc<dyn ObjectStore>) {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let gated = Gated::new(objects, Duration::from_millis(15));
    let data = bytes_of(32, 2 << 20);
    let (a, cid) = evicted_from(&api, "a", Uuid::now_v7(), &gated, &data).await;
    api.down.store(true, Ordering::SeqCst);
    let fetched = fetch(&a.public, &format!("/{cid}/tool"), &[]).await;
    assert_eq!(fetched.status, StatusCode::OK);
    assert!(fetched.headers_after < super::serve::FIRST_BYTE_WAIT);
    let first = fetched.first_bytes_after.unwrap();
    assert!(
        first + Duration::from_secs(1) < fetched.done_after,
        "{first:?} {:?}",
        fetched.done_after
    );
    assert!(fetched.complete);
    assert_eq!(fetched.body, data);
    installed(&a, &cid).await;
}

#[tokio::test]
async fn a_miss_streams_from_a_slow_s3_copy() {
    let (_s3, objects) = fake_s3().await;
    streams_from_the_own_store(objects).await;
}

#[tokio::test]
#[ignore = "requires the installed OpenSSH sftp-server subsystem"]
async fn openssh_artifact_a_miss_streams_from_a_slow_sftp_copy() {
    let server = sftp_server().await;
    let (_, objects) = sftp_store(&server);
    streams_from_the_own_store(objects).await;
}

#[tokio::test]
async fn a_corrupt_copy_streams_its_verified_prefix_and_a_peer_gives_the_rest() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let (s3, objects) = fake_s3().await;
    let store = Uuid::now_v7();
    let gated = Gated::new(Arc::clone(&objects), Duration::from_millis(5));
    let a = iroh_node(
        &api,
        "a",
        1 << 30,
        Some((store, Arc::clone(&objects), None)),
    )
    .await;
    let b = iroh_node(
        &api,
        "b",
        1 << 30,
        Some((store, Arc::clone(&gated) as Arc<dyn ObjectStore>, None)),
    )
    .await;
    let data = bytes_of(33, 1 << 20);
    let cid = uploaded(&api, &a, &data).await;
    drain_all(&a.node).await;
    // The copy's last chunk group does not verify.
    {
        let mut state = s3.state.lock().unwrap();
        let bao = state.objects.get_mut(&format!("p/v1/{cid}/bao")).unwrap();
        let last = bao.len() - 1;
        bao[last] ^= 1;
    }
    let fetched = fetch(&b.public, &format!("/{cid}/tool"), &[]).await;
    assert_eq!(fetched.status, StatusCode::OK);
    assert!(fetched.complete);
    assert_eq!(fetched.body, data);
    installed(&b, &cid).await;
    drop((a.iroh, b.iroh));
}

#[tokio::test]
async fn a_range_inside_the_verified_prefix_is_served_at_once_and_one_beyond_waits() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let (_s3, objects) = fake_s3().await;
    let gated = Gated::new(objects, Duration::ZERO);
    let data = bytes_of(34, 1 << 20);
    let (a, cid) = evicted_from(&api, "a", Uuid::now_v7(), &gated, &data).await;
    gated.open_to(300 << 10);
    let covered = fetch(
        &a.public,
        &format!("/{cid}/t"),
        &[("range", "bytes=1000-1999")],
    )
    .await;
    assert_eq!(covered.status, StatusCode::PARTIAL_CONTENT);
    assert!(covered.headers_after < Duration::from_secs(5));
    assert_eq!(covered.body, data[1000..2000]);
    assert_eq!(
        covered.headers[header::CONTENT_RANGE],
        format!("bytes 1000-1999/{}", 1 << 20).as_str()
    );
    // Nothing reaches the end within the wait: 503 filling, never cached.
    let beyond = fetch(&a.public, &format!("/{cid}/t"), &[("range", "bytes=-100")]).await;
    assert_eq!(beyond.status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(beyond.headers_after >= super::serve::FIRST_BYTE_WAIT);
    assert_eq!(beyond.headers[header::RETRY_AFTER], "5");
    assert_eq!(beyond.headers[header::CACHE_CONTROL], "no-store");
    assert!(String::from_utf8_lossy(&beyond.body).contains("filling"));
    // The fill went on: once the gate opens, it ends and is installed.
    gated.open_to(u64::MAX);
    installed(&a, &cid).await;
    let end = fetch(&a.public, &format!("/{cid}/t"), &[("range", "bytes=-100")]).await;
    assert_eq!(end.status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(end.body, data[data.len() - 100..]);
    assert_eq!(a.node.downloads.busy.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_client_that_leaves_stops_no_fill_at_once_nor_frees_what_another_reads() {
    use futures_util::StreamExt as _;
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let (_s3, objects) = fake_s3().await;
    let gated = Gated::new(objects, Duration::ZERO);
    let data = bytes_of(35, 1 << 20);
    let (a, cid) = evicted_from(&api, "a", Uuid::now_v7(), &gated, &data).await;
    let hash = Hash::from_bytes(*blake3::hash(&data).as_bytes());
    gated.open_to(512 << 10);
    let request = |path: String| {
        let router = a.public.clone();
        async move {
            router
                .oneshot(Request::get(path).body(Body::empty()).unwrap())
                .await
                .unwrap()
        }
    };
    // The first reader takes a frame and goes; the second holds its body
    // unread.
    let first = request(format!("/{cid}/t")).await;
    assert_eq!(first.status(), StatusCode::OK);
    let mut frames = first.into_body().into_data_stream();
    assert!(!frames.next().await.unwrap().unwrap().is_empty());
    drop(frames);
    let held = request(format!("/{cid}/t")).await;
    assert_eq!(held.status(), StatusCode::OK);
    // The store fails at the gate: the fill ends without installing.
    gated.fail_at_gate();
    for _ in 0..100 {
        if a.node.flights.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(a.node.flights.lock().unwrap().is_empty());
    assert!(!a.node.local.is_local(&cid).unwrap());
    // The collector runs, and keeps what the unread body holds.
    a.node.local.want_gc();
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert!(matches!(
        a.node.local.store.blobs().status(hash).await,
        Ok(iroh_blobs::api::proto::BlobStatus::Partial { .. })
    ));
    // Once nothing holds it, it is collected.
    drop(held);
    let mut gone = false;
    for _ in 0..100 {
        if matches!(
            a.node.local.store.blobs().status(hash).await,
            Ok(iroh_blobs::api::proto::BlobStatus::NotFound)
        ) {
            gone = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(gone);
    // Every reader's and fill's permit is back.
    assert_eq!(
        a.node.readers.available_permits(),
        Limits::default().max_readers
    );
    assert_eq!(
        a.node.fills.available_permits(),
        Limits::default().max_fills
    );
    // A reader that leaves a fill that works: the fill installs.
    gated.fail.store(false, Ordering::SeqCst);
    gated.open_to(512 << 10);
    let leaving = request(format!("/{cid}/t")).await;
    assert_eq!(leaving.status(), StatusCode::OK);
    drop(leaving);
    gated.open_to(u64::MAX);
    installed(&a, &cid).await;
    assert_eq!(fetch(&a.public, &format!("/{cid}/t"), &[]).await.body, data);
}

#[tokio::test]
async fn a_head_starts_no_fill_and_a_fill_no_reader_follows_stops_after_the_grace() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let (_s3, objects) = fake_s3().await;
    let gated = Gated::new(objects, Duration::ZERO);
    let data = bytes_of(40, 1 << 20);
    let grace = Duration::from_secs(1);
    let (a, cid) = evicted_from_with(&api, "a", Uuid::now_v7(), &gated, &data, Some(grace)).await;
    let fills = Limits::default().max_fills;
    let length = data.len().to_string();
    gated.open_to(0);
    // A HEAD of a miss: the blob's size from the backend, and no fill.
    for (router, path) in [
        (&a.public, format!("/{cid}/t")),
        (&a.router, format!("/{cid}/a.bin")),
    ] {
        let head = fetch_with(router, Method::HEAD, &path, &[]).await;
        assert_eq!(head.status, StatusCode::OK, "{path}");
        assert!(head.body.is_empty());
        assert_eq!(head.headers[header::CONTENT_LENGTH], length.as_str());
        assert_eq!(head.headers[header::ETAG], format!("\"{cid}\"").as_str());
        assert!(a.node.flights.lock().unwrap().is_empty(), "{path}");
        assert_eq!(a.node.fills.available_permits(), fills);
    }
    // One the backend does not know is 404; a collection it knows waits
    // for a GET to fill it.
    let unknown = blob_artifact(&bytes_of(41, 10)).cid;
    let head = fetch_with(&a.public, Method::HEAD, &format!("/{unknown}/t"), &[]).await;
    assert_eq!(head.status, StatusCode::NOT_FOUND);
    let c = node(plain(&api, "c", 1 << 30)).await;
    let collection = upload_collection(&api, &c, &[("x", b"xx")]).await;
    drain_all(&c.node).await;
    for path in [format!("/{collection}/"), format!("/{collection}/x")] {
        let head = fetch_with(&a.public, Method::HEAD, &path, &[]).await;
        assert_eq!(head.status, StatusCode::SERVICE_UNAVAILABLE, "{path}");
        assert_eq!(head.headers[header::RETRY_AFTER], "5");
    }
    assert!(a.node.flights.lock().unwrap().is_empty());
    assert_eq!(a.node.fills.available_permits(), fills);
    let get = |path: String| {
        let router = a.public.clone();
        async move {
            router
                .oneshot(Request::get(path).body(Body::empty()).unwrap())
                .await
                .unwrap()
        }
    };
    // A GET whose client leaves at once: the fill runs on for the grace,
    // then stops and gives its permit back.
    gated.open_to(300 << 10);
    let leaving = get(format!("/{cid}/t")).await;
    assert_eq!(leaving.status(), StatusCode::OK);
    drop(leaving);
    assert_eq!(a.node.fills.available_permits(), fills - 1);
    let mut stopped = false;
    for _ in 0..100 {
        if a.node.flights.lock().unwrap().is_empty() && a.node.fills.available_permits() == fills {
            stopped = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(stopped, "the unfollowed fill never stopped");
    assert!(!a.node.local.is_local(&cid).unwrap());
    // A client back within the grace joins the fill (a HEAD too, which
    // starts none), and it ends and installs.
    let leaving = get(format!("/{cid}/t")).await;
    assert_eq!(leaving.status(), StatusCode::OK);
    drop(leaving);
    let head = fetch_with(&a.public, Method::HEAD, &format!("/{cid}/t"), &[]).await;
    assert_eq!(head.status, StatusCode::OK);
    assert_eq!(a.node.fills.available_permits(), fills - 1);
    let back = {
        let router = a.public.clone();
        let path = format!("/{cid}/t");
        tokio::spawn(async move { fetch(&router, &path, &[]).await })
    };
    gated.open_to(u64::MAX);
    let back = back.await.unwrap();
    assert!(back.complete);
    assert_eq!(back.body, data);
    installed(&a, &cid).await;
}

#[tokio::test]
async fn a_failed_fill_ends_the_body_short() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let (_s3, objects) = fake_s3().await;
    let gated = Gated::new(objects, Duration::ZERO);
    let data = bytes_of(36, 1 << 20);
    let (a, cid) = evicted_from(&api, "a", Uuid::now_v7(), &gated, &data).await;
    api.down.store(true, Ordering::SeqCst);
    gated.open_to(200 << 10);
    let failing = {
        let gated = Arc::clone(&gated);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(500)).await;
            gated.fail_at_gate();
        })
    };
    let fetched = fetch(&a.public, &format!("/{cid}/t"), &[]).await;
    failing.await.unwrap();
    assert_eq!(fetched.status, StatusCode::OK);
    assert!(!fetched.complete);
    // What came is the blob's start: only verified bytes are sent.
    assert!(!fetched.body.is_empty() && fetched.body.len() < data.len());
    assert_eq!(fetched.body, data[..fetched.body.len()]);
    assert_eq!(counted(&a), (1, 1, 1));
}

#[tokio::test]
async fn a_member_comes_before_the_rest_of_its_collection_then_the_list() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let mut setup = plain(&api, "a", 1 << 30);
    setup.iroh = true;
    setup.throttle = Some(Duration::from_millis(10));
    let a = node(setup).await;
    let mut setup = plain(&api, "b", 1 << 30);
    setup.iroh = true;
    let b = node(setup).await;
    let big = bytes_of(37, 2 << 20);
    let wanted = bytes_of(38, 100_000);
    let members: [(&str, &[u8]); 3] = [
        ("a/big.bin", &big),
        ("b <x>.txt", b"small"),
        ("z/wanted.bin", &wanted),
    ];
    let collection = upload_collection(&api, &a, &members).await;
    drain_all(&a.node).await;
    let fetched = fetch(&b.public, &format!("/{collection}/z/wanted.bin"), &[]).await;
    assert_eq!(fetched.status, StatusCode::OK);
    assert!(fetched.complete);
    assert_eq!(fetched.body, wanted);
    assert_eq!(
        fetched.headers[header::ETAG],
        format!("\"{}\"", blake3::hash(&wanted).to_hex()).as_str()
    );
    assert_eq!(
        fetched.headers[header::CONTENT_DISPOSITION],
        "attachment; filename=\"wanted.bin\"; filename*=UTF-8''wanted.bin"
    );
    // The member came first: the big one is still on its way.
    let big_hash = Hash::from_bytes(*blake3::hash(&big).as_bytes());
    assert!(!matches!(
        b.node.local.store.blobs().status(big_hash).await,
        Ok(iroh_blobs::api::proto::BlobStatus::Complete { .. })
    ));
    // A name that is not a member, or a path into one, is 404.
    for path in ["z", "z/wanted", "z/wanted.bin/x", "%2E%2E/a/big.bin"] {
        let missing = fetch(&b.public, &format!("/{collection}/{path}"), &[]).await;
        assert_eq!(missing.status, StatusCode::NOT_FOUND, "{path}");
        assert_eq!(missing.headers[header::CACHE_CONTROL], "no-store");
    }
    // The list, once the fill is done: every member, linked and sized.
    installed(&b, &collection).await;
    let list = fetch(&b.public, &format!("/{collection}/"), &[]).await;
    assert_eq!(list.status, StatusCode::OK);
    assert_eq!(
        list.headers[header::CONTENT_TYPE],
        "text/html; charset=utf-8"
    );
    assert_eq!(
        list.headers[header::CACHE_CONTROL],
        "public, max-age=31536000, immutable"
    );
    let page = String::from_utf8(list.body).unwrap();
    assert!(
        page.contains("<a href=\"./a/big.bin\">a/big.bin</a></td><td>2.0\u{a0}MiB</td>"),
        "{page}"
    );
    assert!(
        page.contains("<a href=\"./b%20%3Cx%3E.txt\">b &lt;x&gt;.txt</a></td><td>5\u{a0}B</td>"),
        "{page}"
    );
    assert!(page.find("a/big.bin").unwrap() < page.find("z/wanted.bin").unwrap());
    let head = fetch_with(&b.public, Method::HEAD, &format!("/{collection}/"), &[]).await;
    assert_eq!(head.status, StatusCode::OK);
    assert!(head.body.is_empty());
    assert_eq!(
        head.headers[header::CONTENT_LENGTH],
        page.len().to_string().as_str()
    );
    drop((a.iroh, b.iroh));
}

#[tokio::test]
async fn the_public_listener_serves_only_downloads() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let a = node(plain(&api, "a", 1 << 30)).await;
    let data = bytes_of(39, 1000);
    let cid = uploaded(&api, &a, &data).await;
    let collection = upload_collection(&api, &a, &[("x", b"xx")]).await;
    let (status, _, body) = send(&a.public, Method::GET, "/healthz", &[], vec![]).await;
    assert_eq!((status, body.as_slice()), (StatusCode::OK, &b"ok"[..]));
    let artifact = blob_artifact(&data);
    let (_, valid) = grant(&api, artifact, TimeDelta::minutes(5));
    for (method, path, headers) in [
        (
            Method::PUT,
            format!("/v1/uploads/{cid}"),
            vec![("authorization", valid.as_str())],
        ),
        (Method::GET, "/v1/ping".to_owned(), vec![]),
        (Method::GET, format!("/{cid}"), vec![]),
        (Method::GET, format!("/{cid}/"), vec![]),
        (Method::GET, format!("/{cid}/a?x=1"), vec![]),
        (Method::POST, format!("/{cid}/a"), vec![]),
        (Method::DELETE, format!("/{cid}/a"), vec![]),
        (Method::GET, format!("/{cid}/%ZZ"), vec![]),
        (Method::GET, format!("/{collection}/y"), vec![]),
        (Method::GET, "/bnotacid/a".to_owned(), vec![]),
        (Method::GET, "/".to_owned(), vec![]),
    ] {
        let (status, headers, _) = send(&a.public, method.clone(), &path, &headers, vec![]).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{method} {path}");
        assert_eq!(headers[header::CACHE_CONTROL], "no-store", "{path}");
    }
    // A blob by any name; HEAD has its headers alone.
    let fetched = fetch(&a.public, &format!("/{cid}/%C3%BCber%22.bin"), &[]).await;
    assert_eq!(fetched.body, data);
    assert_eq!(
        fetched.headers[header::CONTENT_DISPOSITION],
        "attachment; filename=\"_ber_.bin\"; filename*=UTF-8''%C3%BCber%22.bin"
    );
    let head = fetch_with(&a.public, Method::HEAD, &format!("/{cid}/a"), &[]).await;
    assert_eq!(head.status, StatusCode::OK);
    assert!(head.body.is_empty());
    assert_eq!(head.headers[header::CONTENT_LENGTH], "1000");
    let unsatisfiable = fetch(&a.public, &format!("/{cid}/a"), &[("range", "bytes=1000-")]).await;
    assert_eq!(unsatisfiable.status, StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(unsatisfiable.headers[header::CACHE_CONTROL], "no-store");
    assert_eq!(a.node.downloads.not_found.load(Ordering::SeqCst), 11);
    // The node's own listener serves the same names.
    let (status, headers, body) =
        send(&a.router, Method::GET, &format!("/{cid}/a"), &[], vec![]).await;
    assert_eq!((status, body), (StatusCode::OK, data));
    assert_eq!(
        headers[header::CONTENT_DISPOSITION],
        "attachment; filename=\"a\"; filename*=UTF-8''a"
    );
}

// Redirects.

impl FakeApi {
    /// Forget that `node` holds `cid` locally, as if it evicted it.
    fn drop_local_holding(&self, node: Uuid, cid: &str) {
        self.state
            .lock()
            .unwrap()
            .holdings
            .remove(&(node, cid.to_owned(), "local".into()));
    }

    fn set_seen(&self, node: Uuid, seen: Option<chrono::DateTime<Utc>>) {
        self.state
            .lock()
            .unwrap()
            .nodes
            .get_mut(&node)
            .unwrap()
            .seen = seen;
    }

    /// Make `node` hold `cid` locally with an endpoint key a fill would
    /// dial, last seen at `seen`.
    fn hold_locally(&self, node: Uuid, cid: &str, seen: Option<chrono::DateTime<Utc>>) {
        let mut state = self.state.lock().unwrap();
        let record = state.nodes.get_mut(&node).unwrap();
        let secret = iroh::SecretKey::from_bytes(&[9; 32]);
        record.endpoint_key = Some(ghostrack_artifact_wire::key_hex(secret.public().as_bytes()));
        record.seen = seen;
        state
            .holdings
            .insert((node, cid.to_owned(), "local".into()), "live".into());
    }
}

/// A node on its own store `S` holding `data` and the collection of
/// `members` there, whose local copies the backend no longer lists.
async fn stored_elsewhere(
    api: &Arc<FakeApi>,
    data: &[u8],
    members: &[(&str, &[u8])],
) -> (TestNode, FakeS3, String, String) {
    let (s3, objects) = fake_s3().await;
    let mut setup = plain(api, "b", 1 << 30);
    setup.backing = Some((Uuid::now_v7(), objects, None));
    let b = node(setup).await;
    let cid = uploaded(api, &b, data).await;
    let collection = upload_collection(api, &b, members).await;
    drain_all(&b.node).await;
    for held in [&cid, &collection] {
        assert_eq!(
            api.holding(b.node.node_id, held, "backing").as_deref(),
            Some("live")
        );
        api.drop_local_holding(b.node.node_id, held);
    }
    (b, s3, cid, collection)
}

#[tokio::test]
async fn a_miss_no_source_here_fills_is_redirected_to_a_node_whose_store_holds_it() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let data = bytes_of(50, 3000);
    let (b, _s3, cid, collection) =
        stored_elsewhere(&api, &data, &[("x", b"xx"), ("dir/a b", b"ab")]).await;
    let a = node(plain(&api, "a", 1 << 30)).await;
    let fills = Limits::default().max_fills;
    let paths = [
        format!("/{cid}/tool.tar.gz"),
        format!("/{cid}/dir%2Fa%20b.bin"),
        format!("/{cid}/..%2Fx"),
        format!("/{collection}/"),
        format!("/{collection}/dir/a%20b"),
    ];
    // GET and HEAD on the public listener: 302 to b's own name, the raw
    // path kept, never cached, and no fill left here (a GET the node had
    // no lookup cached for redirects once its fill found no source).
    for method in [Method::GET, Method::HEAD] {
        for path in &paths {
            let fetched = fetch_with(&a.public, method.clone(), path, &[]).await;
            assert_eq!(fetched.status, StatusCode::FOUND, "{method} {path}");
            assert_eq!(
                fetched.headers[header::LOCATION],
                format!("https://radicle-ci-artifacts-b.example.org{path}").as_str()
            );
            assert_eq!(fetched.headers[header::CACHE_CONTROL], "no-store");
            assert!(fetched.body.is_empty());
            assert!(a.node.flights.lock().unwrap().is_empty(), "{path}");
            assert_eq!(a.node.fills.available_permits(), fills);
        }
    }
    let redirected = 2 * paths.len() as u64;
    assert_eq!(
        a.node.downloads.redirected.load(Ordering::SeqCst),
        redirected
    );
    // The node's HTTPS listener never redirects: it answers as before.
    for path in &paths {
        for method in [Method::GET, Method::HEAD] {
            let fetched = fetch_with(&a.router, method.clone(), path, &[]).await;
            assert_ne!(fetched.status, StatusCode::FOUND, "{method} {path}");
            assert!(!fetched.headers.contains_key(header::LOCATION));
        }
    }
    let fetched = fetch(&a.router, &format!("/{cid}/tool.tar.gz"), &[]).await;
    assert_eq!(fetched.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        a.node.downloads.redirected.load(Ordering::SeqCst),
        redirected
    );
    // Where the redirect lands: b's HTTPS listener serves the name.
    let fetched = fetch(&b.router, &format!("/{cid}/tool.tar.gz"), &[]).await;
    assert_eq!(fetched.status, StatusCode::OK);
    assert_eq!(fetched.body, data);
    assert_eq!(
        fetched.headers[header::CONTENT_DISPOSITION],
        "attachment; filename=\"tool.tar.gz\"; filename*=UTF-8''tool.tar.gz"
    );
    let fetched = fetch(&b.router, &format!("/{collection}/dir/a%20b"), &[]).await;
    assert_eq!(
        (fetched.status, fetched.body.as_slice()),
        (StatusCode::OK, &b"ab"[..])
    );
    // A node not seen in the 5 minutes before the peer list was fetched,
    // or never, is no target: 503 as before.
    for seen in [Some(Utc::now() - TimeDelta::minutes(6)), None] {
        api.set_seen(b.node.node_id, seen);
        *a.node.peers.lock().unwrap() = None;
        let fetched = fetch(&a.public, &format!("/{cid}/tool.tar.gz"), &[]).await;
        assert_eq!(fetched.status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(!fetched.headers.contains_key(header::LOCATION));
        let failure: Failure = serde_json::from_slice(&fetched.body).unwrap();
        assert_eq!(failure.code, "unavailable");
    }
    assert_eq!(
        a.node.downloads.redirected.load(Ordering::SeqCst),
        redirected
    );
}

#[tokio::test]
async fn a_fill_that_finds_no_source_redirects_the_request_waiting_on_it() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let data = bytes_of(51, 1 << 20);
    let (_b, _s3, _, _) = stored_elsewhere(&api, &data, &[("x", b"xx")]).await;
    let (_s3a, objects) = fake_s3().await;
    let gated = Gated::new(objects, Duration::ZERO);
    let (a, cid) = evicted_from(&api, "a", Uuid::now_v7(), &gated, &data).await;
    // a's own store holds the CID, so a fill starts; its read fails.
    gated.open_to(0);
    gated.fail_at_gate();
    let fetched = fetch(&a.public, &format!("/{cid}/t"), &[]).await;
    assert_eq!(fetched.status, StatusCode::FOUND);
    assert_eq!(
        fetched.headers[header::LOCATION],
        format!("https://radicle-ci-artifacts-b.example.org/{cid}/t").as_str()
    );
    assert_eq!(fetched.headers[header::CACHE_CONTROL], "no-store");
    assert_eq!(a.node.downloads.redirected.load(Ordering::SeqCst), 1);
    assert!(!a.node.local.is_local(&cid).unwrap());
}

#[tokio::test]
async fn a_backend_that_does_not_answer_delays_no_miss_the_own_store_fills() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let data = bytes_of(52, 3000);
    let (_s3, objects) = fake_s3().await;
    let gated = Gated::new(objects, Duration::ZERO);
    let (a, cid) = evicted_from(&api, "a", Uuid::now_v7(), &gated, &data).await;
    a.node.objects.lock().unwrap().clear();
    *a.node.peers.lock().unwrap() = None;
    // Each call waits 5 s and fails: only the fill looks the CID up,
    // once, so the own store's bytes come within the first byte's wait.
    api.silent_ms.store(5000, Ordering::SeqCst);
    api.down.store(true, Ordering::SeqCst);
    let fetched = fetch(&a.public, &format!("/{cid}/t"), &[]).await;
    assert_eq!(fetched.status, StatusCode::OK);
    assert_eq!(fetched.body, data);
    assert!(fetched.headers_after < super::serve::FIRST_BYTE_WAIT);
}

#[tokio::test]
async fn a_local_holder_that_is_down_is_no_source_and_the_miss_is_redirected() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let data = bytes_of(53, 3000);
    let (_b, _s3, cid, _) = stored_elsewhere(&api, &data, &[("x", b"xx")]).await;
    // With an iroh endpoint, so a fill dials x.
    let a = node(Setup {
        iroh: true,
        ..plain(&api, "a", 1 << 30)
    })
    .await;
    // x holds the CID locally, but was last seen 20 minutes ago: a fill
    // would wait on its dial.
    let x = Uuid::now_v7();
    api.add_node(x, "x", None);
    api.hold_locally(x, &cid, Some(Utc::now() - TimeDelta::minutes(20)));
    let path = format!("/{cid}/t");
    for method in [Method::HEAD, Method::GET] {
        let fetched = fetch_with(&a.public, method.clone(), &path, &[]).await;
        assert_eq!(fetched.status, StatusCode::FOUND, "{method}");
        assert_eq!(
            fetched.headers[header::LOCATION],
            format!("https://radicle-ci-artifacts-b.example.org{path}").as_str()
        );
        assert!(a.node.flights.lock().unwrap().is_empty(), "{method}");
    }
    // Online, x is a source: no redirect.
    api.set_seen(x, Some(Utc::now()));
    *a.node.peers.lock().unwrap() = None;
    let fetched = fetch_with(&a.public, Method::HEAD, &path, &[]).await;
    assert_eq!(fetched.status, StatusCode::OK);
    assert_eq!(
        fetched.headers[header::CONTENT_LENGTH],
        data.len().to_string().as_str()
    );
    // A GET fills from x, whose iroh port takes packets and never answers,
    // so the fill's dial outlasts the first-byte deadline: the client is
    // sent to b, whose store holds the CID, not told to retry here.
    let silent = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    api.state
        .lock()
        .unwrap()
        .nodes
        .get_mut(&x)
        .unwrap()
        .iroh_port = Some(silent.local_addr().unwrap().port());
    *a.node.peers.lock().unwrap() = None;
    let started = std::time::Instant::now();
    let fetched = fetch_with(&a.public, Method::GET, &path, &[]).await;
    assert!(
        started.elapsed() >= Duration::from_secs(7),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(fetched.status, StatusCode::FOUND);
    assert_eq!(
        fetched.headers[header::LOCATION],
        format!("https://radicle-ci-artifacts-b.example.org{path}").as_str()
    );
}

// Uploads answer once staged; the importer follows.

/// A node whose importer is held until the test starts it.
async fn held_importer(api: &Arc<FakeApi>, name: &'static str, limit: u64) -> TestNode {
    node(Setup {
        importer: false,
        ..plain(api, name, limit)
    })
    .await
}

/// The completions queued for `cid`.
fn completions(node: &TestNode, cid: &str) -> Vec<Uuid> {
    node.node
        .local
        .catalog
        .queued()
        .unwrap()
        .into_iter()
        .filter_map(|job| match job {
            Job::Complete {
                grant_id,
                cid: done,
            } if done == cid => Some(grant_id),
            _ => None,
        })
        .collect()
}

/// A staged CID's download on either listener: 503 `filling`, never a
/// redirect or a fill.
async fn assert_filling(node: &TestNode, path: &str) {
    for router in [&node.router, &node.public] {
        for method in [Method::GET, Method::HEAD] {
            let (status, headers, body) = send(router, method.clone(), path, &[], vec![]).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{method} {path}");
            assert_eq!(headers[header::RETRY_AFTER], "5");
            assert!(headers.get(header::LOCATION).is_none());
            if method == Method::GET {
                let failure: Failure = serde_json::from_slice(&body).unwrap();
                assert_eq!(failure.code, "filling");
            }
        }
    }
    assert!(node.node.flights.lock().unwrap().is_empty());
}

#[tokio::test]
async fn an_upload_answers_once_staged_and_the_import_installs_it_after() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let mut a = held_importer(&api, "a", 1 << 30).await;
    let data = bytes_of(61, 64 << 20);
    let artifact = blob_artifact(&data);
    let cid = artifact.cid.clone();
    let (grant_id, valid) = grant(&api, artifact, TimeDelta::minutes(5));
    assert_eq!(
        upload(&a, &cid, &valid, data.clone()).await,
        (StatusCode::CREATED, String::new())
    );
    // Staged: its row and directory, nothing installed or reported.
    assert_eq!(
        a.node.local.catalog.staged_by(&cid).unwrap(),
        Some(grant_id)
    );
    assert!(a.node.local.import_dir(&cid).join("blob").is_file());
    assert!(!a.node.local.is_local(&cid).unwrap());
    assert!(a.node.local.catalog.queued().unwrap().is_empty());
    assert_filling(&a, &format!("/{cid}/a.bin")).await;
    // Released, the import installs it with one completion of the grant.
    a.start_importer();
    imported(&a, &cid).await;
    assert!(a.node.local.is_local(&cid).unwrap());
    assert!(!a.node.local.import_dir(&cid).exists());
    assert_eq!(completions(&a, &cid), vec![grant_id]);
    assert_eq!(download(&a, &cid).await, (StatusCode::OK, data));
}

#[tokio::test]
async fn a_collection_answers_once_staged_with_its_file_list_after_the_import() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let mut a = held_importer(&api, "a", 1 << 30).await;
    let members: [(&str, &[u8]); 3] = [("x", b"xx"), ("dir/y", b"yyy"), ("z", b"")];
    let artifact = collection_artifact(&members);
    let cid = artifact.cid.clone();
    let (grant_id, valid) = grant(&api, artifact, TimeDelta::minutes(5));
    assert_eq!(
        upload(&a, &cid, &valid, tar_of(&members)).await.0,
        StatusCode::CREATED
    );
    let dir = a.node.local.import_dir(&cid);
    for index in 0..3 {
        assert!(dir.join(index.to_string()).is_file());
    }
    assert_filling(&a, &format!("/{cid}/")).await;
    assert_filling(&a, &format!("/{cid}/x")).await;
    a.start_importer();
    imported(&a, &cid).await;
    assert_eq!(completions(&a, &cid), vec![grant_id]);
    let list = fetch(&a.router, &format!("/{cid}/"), &[]).await;
    assert_eq!(list.status, StatusCode::OK);
    let page = String::from_utf8(list.body).unwrap();
    for name in ["x", "dir/y", "z"] {
        assert!(page.contains(&format!(">{name}<")), "{name}: {page}");
    }
    let (status, _, body) = send(
        &a.router,
        Method::GET,
        &format!("/{cid}/dir/y"),
        &[],
        vec![],
    )
    .await;
    assert_eq!((status, body.as_slice()), (StatusCode::OK, &b"yyy"[..]));
}

#[tokio::test]
async fn a_staged_upload_survives_a_stop_and_is_imported_once_after() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let a = held_importer(&api, "a", 1 << 30).await;
    let data = bytes_of(62, 300_000);
    let artifact = blob_artifact(&data);
    let cid = artifact.cid.clone();
    let (grant_id, valid) = grant(&api, artifact, TimeDelta::minutes(5));
    assert_eq!(
        upload(&a, &cid, &valid, data.clone()).await.0,
        StatusCode::CREATED
    );
    // The node stops before the import.
    let TestNode {
        node: stopped,
        router,
        public,
        root,
        ..
    } = a;
    drop((router, public));
    stopped.local.shutdown().await;
    drop(stopped);
    let b = node(Setup {
        root: Some(root),
        ..plain(&api, "b", 1 << 30)
    })
    .await;
    imported(&b, &cid).await;
    assert!(b.node.local.is_local(&cid).unwrap());
    assert_eq!(completions(&b, &cid), vec![grant_id]);
    assert_eq!(download(&b, &cid).await, (StatusCode::OK, data));
    // Imported once: the same grant again is answered from the local copy.
    assert_eq!(
        upload(&b, &cid, &valid, vec![]).await.0,
        StatusCode::CREATED
    );
    assert_eq!(completions(&b, &cid), vec![grant_id]);
}

#[tokio::test]
async fn a_start_removes_an_import_without_a_row_and_a_row_without_its_files() {
    let root = tempfile::tempdir().unwrap();
    let (local, _) = Local::open(root.path(), 1 << 30, false, Duration::from_secs(1))
        .await
        .unwrap();
    local.shutdown().await;
    drop(local);
    let unrowed = cid_text(Kind::Blob, &[1; 32]);
    let unfiled = cid_text(Kind::Blob, &[2; 32]);
    let dir = root.path().join("imports").join(&unrowed);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("blob"), b"left").unwrap();
    rusqlite::Connection::open(root.path().join("catalog.sqlite"))
        .unwrap()
        .execute(
            "INSERT INTO staged (cid, kind, bytes, disk_bytes, grant_id, staged_at)
             VALUES (?1, 'blob', 4, 1000, ?2, 1)",
            rusqlite::params![unfiled, Uuid::now_v7().to_string()],
        )
        .unwrap();
    let (local, _) = Local::open(root.path(), 1 << 30, false, Duration::from_secs(1))
        .await
        .unwrap();
    assert!(!dir.exists());
    assert!(local.catalog.staged().unwrap().is_empty());
    assert_eq!(local.used().unwrap(), 0);
    local.shutdown().await;
}

/// A staging directory with one file, as an upload leaves it.
fn staged_dir(local: &Local, data: &[u8]) -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = local.staging_dir().unwrap();
    std::fs::write(dir.path().join("blob"), data).unwrap();
    let path = dir.path().to_path_buf();
    (dir, path)
}

#[tokio::test]
async fn two_uploads_of_one_cid_stage_it_once() {
    let root = tempfile::tempdir().unwrap();
    let (local, _) = Local::open(root.path(), 1 << 30, false, Duration::from_secs(1))
        .await
        .unwrap();
    let cid = cid_text(Kind::Blob, &[3; 32]);
    let (first, other) = (Uuid::now_v7(), Uuid::now_v7());
    let staged = |grant_id: Uuid| Staged {
        cid: cid.clone(),
        kind: Kind::Blob,
        bytes: 4,
        disk_bytes: 1000,
        grant_id,
        members: None,
        staged_at: Utc::now(),
    };
    let (dir, _) = staged_dir(&local, b"one");
    assert_eq!(
        local.commit_staged(&staged(first), dir).await.unwrap(),
        Commit::Staged
    );
    // The same grant and another one, both while the first is staged: one
    // row, the first's files, and the later copies gone.
    for grant_id in [first, other] {
        let (dir, path) = staged_dir(&local, b"two");
        assert_eq!(
            local.commit_staged(&staged(grant_id), dir).await.unwrap(),
            Commit::StagedBy(first)
        );
        assert!(!path.exists());
    }
    let rows = local.catalog.staged().unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| (row.cid.as_str(), row.grant_id))
            .collect::<Vec<_>>(),
        vec![(cid.as_str(), first)]
    );
    assert_eq!(
        std::fs::read(local.import_dir(&cid).join("blob")).unwrap(),
        b"one"
    );
    assert_eq!(local.used().unwrap(), 1000);
    // A grant whose upload of a CID is recorded already records nothing.
    let recorded = cid_text(Kind::Blob, &[4; 32]);
    let entry = Entry {
        cid: recorded.clone(),
        kind: Kind::Blob,
        bytes: 4,
        disk_bytes: blob_disk_bytes(4),
        stored_at: Utc::now(),
        local: true,
        backing: None,
        persist_pending: false,
        backing_stored_at: None,
    };
    local.catalog.install(&entry, Some(first), false).unwrap();
    let (dir, path) = staged_dir(&local, b"three");
    let again = Staged {
        cid: recorded.clone(),
        ..staged(first)
    };
    assert_eq!(
        local.commit_staged(&again, dir).await.unwrap(),
        Commit::Recorded
    );
    assert!(!path.exists());
    assert!(!local.import_dir(&recorded).exists());
    assert_eq!(local.catalog.staged().unwrap().len(), 1);
    local.shutdown().await;
}

#[tokio::test]
async fn a_staged_cid_answers_its_grant_again_and_another_grant_busy() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let mut a = held_importer(&api, "a", 1 << 30).await;
    let data = bytes_of(63, 50_000);
    let artifact = blob_artifact(&data);
    let cid = artifact.cid.clone();
    let (first, valid) = grant(&api, artifact.clone(), TimeDelta::minutes(5));
    let (second, other) = grant(&api, artifact, TimeDelta::minutes(5));
    assert_eq!(
        upload(&a, &cid, &valid, data.clone()).await.0,
        StatusCode::CREATED
    );
    // The same grant again, after a lost answer: 201, its body drained.
    assert_eq!(
        upload(&a, &cid, &valid, data.clone()).await,
        (StatusCode::CREATED, String::new())
    );
    assert_eq!(a.node.local.catalog.staged().unwrap().len(), 1);
    // Another grant waits for the import.
    assert_eq!(
        upload(&a, &cid, &other, data.clone()).await,
        (StatusCode::SERVICE_UNAVAILABLE, "busy".into())
    );
    a.start_importer();
    imported(&a, &cid).await;
    // Imported, the other grant's upload is taken from the local copy.
    assert_eq!(
        upload(&a, &cid, &other, data.clone()).await.0,
        StatusCode::CREATED
    );
    assert_eq!(completions(&a, &cid), vec![first, second]);
}

#[tokio::test]
async fn staged_bytes_count_until_installed() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let size = 100_000_u64;
    let reserved = size + blob_disk_bytes(size);
    let mut a = held_importer(&api, "a", reserved + reserved / 2).await;
    let first = bytes_of(64, 100_000);
    let second = bytes_of(65, 100_000);
    let cid = uploaded(&api, &a, &first).await;
    assert_eq!(a.node.local.used().unwrap(), reserved);
    // A second upload does not fit beside the staged one: nothing can be
    // evicted.
    let artifact = blob_artifact(&second);
    let (_, valid) = grant(&api, artifact.clone(), TimeDelta::minutes(5));
    assert_eq!(
        upload(&a, &artifact.cid, &valid, second.clone()).await,
        (
            StatusCode::INSUFFICIENT_STORAGE,
            "insufficient_storage".into()
        )
    );
    assert_eq!(a.node.local.used().unwrap(), reserved);
    // Installed, the entry counts once and the staged room is free.
    a.start_importer();
    imported(&a, &cid).await;
    assert_eq!(a.node.local.used().unwrap(), blob_disk_bytes(size));
}

#[tokio::test]
async fn a_delete_skips_a_staged_cid_and_its_queued_completion_after() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let mut a = held_importer(&api, "a", 1 << 30).await;
    let data = bytes_of(66, 20_000);
    let cid = uploaded(&api, &a, &data).await;
    assert_eq!(
        a.node.local.delete(&cid).await.unwrap(),
        Deletion::Published
    );
    a.start_importer();
    imported(&a, &cid).await;
    assert_eq!(
        a.node.local.delete(&cid).await.unwrap(),
        Deletion::Published
    );
    assert!(a.node.local.is_local(&cid).unwrap());
}

#[tokio::test]
async fn a_failed_import_keeps_its_row_and_the_next_attempt_installs_it() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let mut a = held_importer(&api, "a", 1 << 30).await;
    let data = bytes_of(67, 30_000);
    let artifact = blob_artifact(&data);
    let cid = artifact.cid.clone();
    let (grant_id, valid) = grant(&api, artifact, TimeDelta::minutes(5));
    assert_eq!(
        upload(&a, &cid, &valid, data.clone()).await.0,
        StatusCode::CREATED
    );
    a.node.failing_imports.store(1, Ordering::SeqCst);
    a.start_importer();
    for _ in 0..200 {
        if a.node.failing_imports.load(Ordering::SeqCst) == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // The failed attempt kept the row; the next comes after the retry.
    assert_eq!(
        a.node.local.catalog.staged_by(&cid).unwrap(),
        Some(grant_id)
    );
    imported(&a, &cid).await;
    assert!(a.node.local.is_local(&cid).unwrap());
    assert_eq!(completions(&a, &cid), vec![grant_id]);
}

#[tokio::test]
async fn a_collection_iroh_blobs_would_store_under_another_root_fails_before_its_answer() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let a = held_importer(&api, "a", 1 << 30).await;
    let members: [(&str, &[u8]); 2] = [("x", b"xx"), ("y", b"yyy")];
    let artifact = collection_artifact(&members);
    let cid = artifact.cid.clone();
    let (_, valid) = grant(&api, artifact, TimeDelta::minutes(5));
    a.node.iroh_encoding_differs.store(true, Ordering::SeqCst);
    assert_eq!(
        upload(&a, &cid, &valid, tar_of(&members)).await,
        (StatusCode::SERVICE_UNAVAILABLE, "unavailable".into())
    );
    // Nothing staged that the import would drop after a 201.
    assert!(a.node.local.catalog.staged().unwrap().is_empty());
    assert!(!a.node.local.import_dir(&cid).exists());
    assert_eq!(a.node.local.used().unwrap(), 0);
}

#[tokio::test]
async fn an_import_is_synced_in_the_store_before_its_install() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let mut a = held_importer(&api, "a", 1 << 30).await;
    // Large enough for a data file and an outboard file of their own.
    let data = bytes_of(70, 8 << 20);
    let blob = uploaded(&api, &a, &data).await;
    a.start_importer();
    imported(&a, &blob).await;
    let member = bytes_of(71, 100_000);
    let members: [(&str, &[u8]); 2] = [("big", &member), ("small", b"s")];
    let collection = upload_collection(&api, &a, &members).await;
    let log = a.node.local.durable.lock().unwrap().clone();
    let at = |name: &str| {
        log.iter()
            .position(|done| done == name)
            .unwrap_or_else(|| panic!("{name} was not synced: {log:?}"))
    };
    // Each import's files, then the database, before the install.
    let installs: Vec<usize> = log
        .iter()
        .enumerate()
        .filter(|(_, done)| *done == "database")
        .map(|(index, _)| index)
        .collect();
    assert_eq!(installs.len(), 2, "{log:?}");
    let hex = blake3::hash(&data).to_hex();
    assert!(at(&format!("{hex}.data")) < installs[0]);
    assert!(at(&format!("{hex}.obao4")) < installs[0]);
    let hex = blake3::hash(&member).to_hex();
    assert!(installs[0] < at(&format!("{hex}.data")));
    assert!(at(&format!("{hex}.data")) < installs[1]);
    assert!(a.node.local.is_local(&blob).unwrap());
    assert!(a.node.local.is_local(&collection).unwrap());
}

#[tokio::test]
async fn a_fill_is_synced_in_the_store_before_its_install() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let mut setup = plain(&api, "a", 1 << 30);
    setup.iroh = true;
    let a = node(setup).await;
    let mut setup = plain(&api, "b", 1 << 30);
    setup.iroh = true;
    let b = node(setup).await;
    // Large enough for a data file and an outboard file of their own.
    let data = bytes_of(72, 8 << 20);
    let blob = uploaded(&api, &a, &data).await;
    let member = bytes_of(73, 100_000);
    let members: [(&str, &[u8]); 2] = [("big", &member), ("small", b"s")];
    let collection = upload_collection(&api, &a, &members).await;
    drain_all(&a.node).await;
    assert_eq!(download(&b, &blob).await, (StatusCode::OK, data.clone()));
    let (status, _, body) = send(
        &b.router,
        Method::GET,
        &format!("/{collection}/big"),
        &[],
        vec![],
    )
    .await;
    assert_eq!((status, body), (StatusCode::OK, member.clone()));
    for cid in [&blob, &collection] {
        for _ in 0..100 {
            if b.node.local.is_local(cid).unwrap() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(b.node.local.is_local(cid).unwrap(), "{cid}");
    }
    let log = b.node.local.durable.lock().unwrap().clone();
    let at = |name: &str| {
        log.iter()
            .position(|done| done == name)
            .unwrap_or_else(|| panic!("{name} was not synced: {log:?}"))
    };
    // Each fill's files, then the database, before its install.
    let installs: Vec<usize> = log
        .iter()
        .enumerate()
        .filter(|(_, done)| *done == "database")
        .map(|(index, _)| index)
        .collect();
    assert_eq!(installs.len(), 2, "{log:?}");
    let hex = blake3::hash(&data).to_hex();
    assert!(at(&format!("{hex}.data")) < installs[0]);
    assert!(at(&format!("{hex}.obao4")) < installs[0]);
    let hex = blake3::hash(&member).to_hex();
    assert!(installs[0] < at(&format!("{hex}.data")));
    assert!(at(&format!("{hex}.data")) < installs[1]);
    drop((a.iroh, b.iroh));
}

#[tokio::test]
async fn the_own_listener_serves_pings_uploads_and_downloads_but_no_blob_route() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let a = node(plain(&api, "a", 1 << 30)).await;
    let data = bytes_of(68, 4000);
    let cid = uploaded(&api, &a, &data).await;
    let (status, _, body) = send(&a.router, Method::GET, "/healthz", &[], vec![]).await;
    assert_eq!((status, body.as_slice()), (StatusCode::OK, &b"ok"[..]));
    let (status, _, _) = send(&a.router, Method::GET, "/v1/ping", &[], vec![]).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    for method in [Method::GET, Method::HEAD] {
        let (status, _, _) = send(
            &a.router,
            method.clone(),
            &format!("/v1/blobs/{cid}"),
            &[],
            vec![],
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{method}");
    }
    assert_eq!(download(&a, &cid).await, (StatusCode::OK, data));
    // A miss here is never redirected.
    let other = cid_text(Kind::Blob, &[9; 32]);
    let (status, headers, _) =
        send(&a.router, Method::GET, &format!("/{other}/a"), &[], vec![]).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(headers.get(header::LOCATION).is_none());
}

#[tokio::test]
async fn a_catalog_of_version_2_is_migrated_with_its_rows() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("catalog.sqlite");
    {
        let catalog = super::local::Catalog::open(&path).unwrap();
        catalog
            .install(
                &Entry {
                    cid: "bkept".into(),
                    kind: Kind::Blob,
                    bytes: 5,
                    disk_bytes: 69,
                    stored_at: Utc::now(),
                    local: true,
                    backing: None,
                    persist_pending: false,
                    backing_stored_at: None,
                },
                None,
                false,
            )
            .unwrap();
    }
    // Version 2: no staged uploads and no IPFS index.
    {
        let connection = rusqlite::Connection::open(&path).unwrap();
        connection
            .execute_batch(
                "DROP TABLE staged; DROP TABLE ipfs_blocks; DROP INDEX entries_unindexed;
                 DROP INDEX queue_cid;
                 ALTER TABLE entries DROP COLUMN ipfs_cid;
                 ALTER TABLE entries DROP COLUMN ipfs_unindexable; PRAGMA user_version = 2;",
            )
            .unwrap();
    }
    for _ in 0..2 {
        let catalog = super::local::Catalog::open(&path).unwrap();
        assert!(catalog.entry("bkept").unwrap().unwrap().local);
        assert!(catalog.staged().unwrap().is_empty());
        assert_eq!(catalog.local_bytes().unwrap(), 69);
        drop(catalog);
        let version: i64 = rusqlite::Connection::open(&path)
            .unwrap()
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version, super::local::CATALOG_VERSION);
    }
}

#[tokio::test]
async fn a_staged_upload_whose_files_changed_is_dropped_at_its_import() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let mut a = held_importer(&api, "a", 1 << 30).await;
    let data = bytes_of(69, 40_000);
    let cid = uploaded(&api, &a, &data).await;
    let file = a.node.local.import_dir(&cid).join("blob");
    let mut changed = std::fs::read(&file).unwrap();
    changed[0] ^= 1;
    std::fs::write(&file, changed).unwrap();
    a.start_importer();
    imported(&a, &cid).await;
    assert!(!a.node.local.is_local(&cid).unwrap());
    assert!(completions(&a, &cid).is_empty());
    assert!(!a.node.local.import_dir(&cid).exists());
    assert_eq!(a.node.local.used().unwrap(), 0);
}

// The IPFS index.

/// A node with `[ipfs]`.
fn ipfs_node(api: &Arc<FakeApi>, name: &'static str) -> Setup<'static> {
    Setup {
        ipfs: true,
        ..plain(api, name, 1 << 30)
    }
}

/// Wait for the indexer to index the CID: its `UnixFS` root.
async fn indexed(node: &TestNode, cid: &str) -> ghostrack_unixfs::Cid {
    for _ in 0..400 {
        if let Some(bytes) = node.node.local.catalog.ipfs_cid(cid).unwrap() {
            return ghostrack_unixfs::Cid::from_bytes(&bytes).unwrap();
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("{cid} was never indexed");
}

/// `data` as a `UnixFS` file, built here from its bytes.
fn unixfs_file(data: &[u8]) -> ghostrack_unixfs::File {
    let mut builder = ghostrack_unixfs::FileBuilder::new();
    for chunk in data.chunks(1 << 20) {
        builder.push_leaf(ghostrack_unixfs::leaf_cid(chunk), chunk.len() as u64);
    }
    builder.finish()
}

/// The disk an index of these files and directory blocks counts.
fn index_bytes(files: &[&ghostrack_unixfs::File], dirs: &[&ghostrack_unixfs::Block]) -> u64 {
    let blocks = files
        .iter()
        .flat_map(|file| &file.blocks)
        .chain(dirs.iter().copied());
    let leaves = files
        .iter()
        .map(|file| file.leaves.len() as u64)
        .sum::<u64>();
    blocks
        .map(|block| block.bytes.len() as u64 + super::ipfs::ROW_BYTES)
        .sum::<u64>()
        + leaves * super::ipfs::ROW_BYTES
}

#[tokio::test]
async fn a_blob_is_indexed_after_its_upload_and_its_leaves_cover_it() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let a = node(ipfs_node(&api, "a")).await;
    let data = bytes_of(31, (3 << 20) + 5);
    let cid = uploaded(&api, &a, &data).await;
    let file = unixfs_file(&data);
    assert_eq!(indexed(&a, &cid).await, file.root);
    let rows = a.node.local.catalog.ipfs_blocks(&cid).unwrap();
    let mut leaves: Vec<_> = rows.iter().filter(|row| row.hash.is_some()).collect();
    leaves.sort_by_key(|row| row.offset);
    let mut offset = 0;
    for (row, leaf) in leaves.iter().zip(&file.leaves) {
        assert_eq!(row.block, leaf.cid.to_bytes());
        assert_eq!(
            row.hash.as_deref(),
            Some(blake3::hash(&data).as_bytes().as_slice())
        );
        assert_eq!((row.offset, row.length), (Some(offset), Some(leaf.len)));
        assert!(row.node.is_none());
        offset += leaf.len;
    }
    assert_eq!((leaves.len(), offset), (4, data.len() as u64));
    let nodes: Vec<_> = rows.iter().filter(|row| row.node.is_some()).collect();
    assert_eq!(nodes.len(), 1);
    assert_eq!(nodes[0].block, file.root.to_bytes());
    assert_eq!(nodes[0].node.as_ref(), Some(&file.blocks[0].bytes));
    // The index's bytes count in the tier's use.
    assert_eq!(
        a.node.local.used().unwrap(),
        blob_disk_bytes(data.len() as u64) + index_bytes(&[&file], &[])
    );
    // The backend learns the root, and that this node indexed it.
    drain_all(&a.node).await;
    {
        let state = api.state.lock().unwrap();
        assert_eq!(state.ipfs.get(&cid), Some(&file.root.to_string()));
        assert!(state.ipfs_indexes.contains(&(a.node.node_id, cid.clone())));
    }
    // Evicted: the rows and the root go, and the room with them.
    a.node.local.evict(&cid).await.unwrap();
    assert_eq!(a.node.local.catalog.ipfs_cid(&cid).unwrap(), None);
    assert!(a.node.local.catalog.ipfs_blocks(&cid).unwrap().is_empty());
    assert_eq!(a.node.local.used().unwrap(), 0);
    // Installed again, it is indexed again.
    let again = put(&a.node.local, &data, false, Utc::now()).await;
    assert_eq!(again, cid);
    assert_eq!(indexed(&a, &cid).await, file.root);
    assert_eq!(
        a.node.local.catalog.ipfs_blocks(&cid).unwrap().len(),
        rows.len()
    );
}

#[tokio::test]
async fn empty_and_one_mib_blobs_are_single_raw_leaves() {
    let api = Arc::new(FakeApi::default());
    let a = node(ipfs_node(&api, "a")).await;
    for data in [Vec::new(), bytes_of(5, 1 << 20)] {
        let cid = put(&a.node.local, &data, false, Utc::now()).await;
        let root = indexed(&a, &cid).await;
        assert_eq!(root, ghostrack_unixfs::leaf_cid(&data));
        let rows = a.node.local.catalog.ipfs_blocks(&cid).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].block, root.to_bytes());
        assert_eq!(
            (rows[0].offset, rows[0].length),
            (Some(0), Some(data.len() as u64))
        );
    }
}

#[tokio::test]
async fn a_collection_is_indexed_as_its_nested_directories() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let a = node(ipfs_node(&api, "a")).await;
    let members: [(&str, &[u8]); 3] = [
        ("a", b"top"),
        ("dir/b", b"middle"),
        ("dir/sub/c", b"bottom"),
    ];
    let cid = upload_collection(&api, &a, &members).await;
    let files: Vec<_> = members.iter().map(|(_, data)| unixfs_file(data)).collect();
    let entry =
        |name: &str, file: &ghostrack_unixfs::File| (name.to_owned(), file.root, file.cumulative);
    let sub = ghostrack_unixfs::Directory::build(vec![entry("c", &files[2])]).unwrap();
    let dir = ghostrack_unixfs::Directory::build(vec![
        entry("b", &files[1]),
        ("sub".into(), sub.root, sub.cumulative),
    ])
    .unwrap();
    let root = ghostrack_unixfs::Directory::build(vec![
        entry("a", &files[0]),
        ("dir".into(), dir.root, dir.cumulative),
    ])
    .unwrap();
    assert_eq!(indexed(&a, &cid).await, root.root);
    let rows = a.node.local.catalog.ipfs_blocks(&cid).unwrap();
    for block in [&sub.blocks[0], &dir.blocks[0], &root.blocks[0]] {
        let row = rows
            .iter()
            .find(|row| row.block == block.cid.to_bytes())
            .unwrap();
        assert_eq!(row.node.as_ref(), Some(&block.bytes));
    }
    // Each member's leaf is in its own iroh blob.
    for ((_, data), file) in members.iter().zip(&files) {
        let row = rows
            .iter()
            .find(|row| row.block == file.root.to_bytes())
            .unwrap();
        assert_eq!(
            row.hash.as_deref(),
            Some(blake3::hash(data).as_bytes().as_slice())
        );
    }
    assert_eq!(rows.len(), 6);
}

#[tokio::test]
async fn a_fill_is_indexed() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let mut setup = plain(&api, "a", 1 << 30);
    setup.iroh = true;
    let a = node(setup).await;
    let mut setup = ipfs_node(&api, "b");
    setup.iroh = true;
    let b = node(setup).await;
    let data = bytes_of(9, 300_000);
    let cid = uploaded(&api, &a, &data).await;
    drain_all(&a.node).await;
    assert_eq!(download(&b, &cid).await, (StatusCode::OK, data.clone()));
    installed(&b, &cid).await;
    assert_eq!(indexed(&b, &cid).await, unixfs_file(&data).root);
    drop((a.iroh, b.iroh));
}

#[tokio::test]
async fn a_stop_mid_index_writes_nothing_and_the_next_start_indexes() {
    let api = Arc::new(FakeApi::default());
    let a = node(plain(&api, "a", 1 << 30)).await;
    // Every reader's permit is taken: the indexer waits for its first read.
    let permits = Arc::clone(&a.node.readers)
        .acquire_many_owned(u32::try_from(Limits::default().max_readers).unwrap())
        .await
        .unwrap();
    let data = bytes_of(11, 100_000);
    let cid = put(&a.node.local, &data, false, Utc::now()).await;
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let indexer = tokio::spawn(super::ipfs::indexer(Arc::clone(&a.node), stopped));
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(a.node.local.readers(&cid), 1, "the indexer holds a reader");
    stop.send(true).unwrap();
    indexer.await.unwrap();
    drop(permits);
    assert_eq!(a.node.local.readers(&cid), 0);
    assert_eq!(a.node.local.catalog.ipfs_cid(&cid).unwrap(), None);
    assert!(a.node.local.catalog.ipfs_blocks(&cid).unwrap().is_empty());
    assert!(
        !a.node
            .local
            .catalog
            .queued()
            .unwrap()
            .iter()
            .any(|job| matches!(job, Job::Indexed { .. }))
    );
    a.start_indexer();
    assert_eq!(indexed(&a, &cid).await, unixfs_file(&data).root);
}

#[tokio::test]
async fn without_ipfs_nothing_is_indexed_or_reported() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let a = node(plain(&api, "a", 1 << 30)).await;
    let data = bytes_of(13, 50_000);
    let cid = uploaded(&api, &a, &data).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    drain_all(&a.node).await;
    assert_eq!(a.node.local.catalog.ipfs_cid(&cid).unwrap(), None);
    assert!(a.node.local.catalog.ipfs_blocks(&cid).unwrap().is_empty());
    assert_eq!(api.calls("/ipfs"), 0);
    assert_eq!(a.node.local.used().unwrap(), blob_disk_bytes(50_000));
}

/// An index report never overtakes its CID's holding report: after an
/// outage the holding report is still first in the queue.
#[tokio::test]
async fn an_index_report_waits_for_its_holding_after_an_outage() {
    let api = Arc::new(FakeApi::default());
    let a = node(plain(&api, "a", 1 << 30)).await;
    let data = bytes_of(17, 70_000);
    let cid = put(&a.node.local, &data, false, Utc::now()).await;
    api.state
        .lock()
        .unwrap()
        .objects
        .insert(cid.clone(), (Kind::Blob, data.len() as u64));
    // The backend does not answer: the holding report stays first.
    api.down.store(true, Ordering::SeqCst);
    for _ in 0..5 {
        assert!(!queue::drain(&a.node).await.unwrap());
    }
    let entry = a.node.local.catalog.entry(&cid).unwrap().unwrap();
    let root = unixfs_file(&data).root;
    assert_eq!(
        super::ipfs::index(&a.node, &entry).await.unwrap(),
        super::ipfs::Indexed::Written(root)
    );
    // Back: the holding report goes first, then the index report.
    api.down.store(false, Ordering::SeqCst);
    let due = a.node.local.catalog.due(10).unwrap();
    assert_eq!(due.len(), 2);
    assert!(matches!(due[0].job, Job::Added { .. }));
    assert!(matches!(due[1].job, Job::Indexed { .. }));
    assert!(queue::drain(&a.node).await.unwrap());
    let state = api.state.lock().unwrap();
    let calls: Vec<&str> = state
        .log
        .iter()
        .map(|(_, path)| path.as_str())
        .filter(|path| ["/holdings", "/ipfs"].contains(path))
        .collect();
    assert_eq!(calls, ["/holdings", "/ipfs"]);
    assert_eq!(state.ipfs.get(&cid), Some(&root.to_string()));
    assert!(state.ipfs_indexes.contains(&(a.node.node_id, cid.clone())));
}

#[test]
fn an_index_report_waits_for_a_completion_or_holding_queued_before_it() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = super::local::Catalog::open(&dir.path().join("catalog.sqlite")).unwrap();
    let indexed = |cid: &str| Job::Indexed {
        cid: cid.into(),
        ipfs_cid: "bafkreia".into(),
    };
    catalog
        .enqueue(&Job::Complete {
            grant_id: Uuid::from_u128(1),
            cid: "bx".into(),
        })
        .unwrap();
    catalog
        .enqueue(&Job::Added {
            cid: "by".into(),
            stored_at: Utc::now(),
        })
        .unwrap();
    for cid in ["bx", "by", "bz"] {
        catalog.enqueue(&indexed(cid)).unwrap();
    }
    catalog
        .enqueue(&Job::Added {
            cid: "bz".into(),
            stored_at: Utc::now(),
        })
        .unwrap();
    let ids: Vec<i64> = catalog.due(10).unwrap().iter().map(|q| q.id).collect();
    assert!(catalog.holding_queued_before("bx", ids[2]).unwrap());
    assert!(catalog.holding_queued_before("by", ids[3]).unwrap());
    // Only what was queued before it counts.
    assert!(!catalog.holding_queued_before("bz", ids[4]).unwrap());
    catalog.done(&ids[..2]).unwrap();
    assert!(!catalog.holding_queued_before("bx", ids[2]).unwrap());
    assert!(!catalog.holding_queued_before("by", ids[3]).unwrap());
}

/// A collection put in the local tier directly, as a fill would, with
/// names no upload takes.
async fn put_collection(
    local: &Local,
    members: &[(&str, &[u8])],
    at: chrono::DateTime<Utc>,
) -> String {
    let collection = Collection::new(
        members
            .iter()
            .map(|(name, data)| ((*name).to_owned(), *blake3::hash(data).as_bytes()))
            .collect(),
    );
    let mut tags = Vec::new();
    for (_, data) in members {
        tags.push(local.store.add_slice(data).temp_tag().await.unwrap());
    }
    tags.push(
        local
            .store
            .add_slice(collection.meta())
            .temp_tag()
            .await
            .unwrap(),
    );
    tags.push(
        local
            .store
            .add_slice(collection.hash_seq())
            .temp_tag()
            .await
            .unwrap(),
    );
    let bytes = members.iter().map(|(_, data)| data.len() as u64).sum();
    let entry = Entry {
        cid: collection.cid(),
        kind: Kind::Collection,
        bytes,
        disk_bytes: super::fill::disk_bytes(Kind::Collection, bytes),
        stored_at: at,
        local: true,
        backing: None,
        persist_pending: false,
        backing_stored_at: None,
    };
    local.install(&entry, None, false).await.unwrap();
    drop(tags);
    entry.cid
}

#[tokio::test]
async fn a_collection_whose_names_make_no_tree_is_marked_and_not_tried_again() {
    let api = Arc::new(FakeApi::default());
    let a = node(ipfs_node(&api, "a")).await;
    // `a` is a file and a directory: an upload refuses that.
    let members: [(&str, &[u8]); 3] = [("a", b"file"), ("a.b", b"between"), ("a/b", b"below")];
    let cid = put_collection(&a.node.local, &members, Utc::now() - TimeDelta::seconds(1)).await;
    // The indexer goes on to the next, after it.
    let data = bytes_of(23, 2_000);
    let blob = put(&a.node.local, &data, false, Utc::now()).await;
    assert_eq!(indexed(&a, &blob).await, unixfs_file(&data).root);
    assert!(!a.node.local.catalog.needs_index(&cid).unwrap());
    assert!(a.node.local.catalog.unindexed(10).unwrap().is_empty());
    assert_eq!(a.node.local.catalog.ipfs_cid(&cid).unwrap(), None);
    assert!(a.node.local.catalog.ipfs_blocks(&cid).unwrap().is_empty());
    assert!(
        !a.node
            .local
            .catalog
            .queued()
            .unwrap()
            .iter()
            .any(|job| matches!(job, Job::Indexed { cid: indexed, .. } if *indexed == cid))
    );
    assert_eq!(
        a.node.local.used().unwrap(),
        super::fill::disk_bytes(Kind::Collection, 16)
            + blob_disk_bytes(2_000)
            + index_bytes(&[&unixfs_file(&data)], &[])
    );
}

/// The index's room never comes from a held upload, which may be the only
/// copy: with nothing else to evict, indexing waits for room.
#[tokio::test]
async fn an_index_never_evicts_a_held_upload_and_waits_for_room() {
    let api = Arc::new(FakeApi::default());
    let size = 60_000_usize;
    let disk = blob_disk_bytes(size as u64);
    let a = node(plain(&api, "a", disk * 2)).await;
    let held = Some(Utc::now() + TimeDelta::days(1));
    let first_data = bytes_of(24, size);
    let first = put(
        &a.node.local,
        &first_data,
        false,
        Utc::now() - TimeDelta::seconds(1),
    )
    .await;
    let second = put(&a.node.local, &bytes_of(25, size), false, Utc::now()).await;
    for cid in [&first, &second] {
        a.node.local.catalog.set_held_until(cid, held).unwrap();
    }
    assert_eq!(a.node.local.used().unwrap(), disk * 2);
    // Both held: no room, and nothing evicted.
    let entry = a.node.local.catalog.entry(&first).unwrap().unwrap();
    let error = super::ipfs::index(&a.node, &entry).await.unwrap_err();
    assert!(error.downcast_ref::<Full>().is_some(), "{error:#}");
    assert!(a.node.local.is_local(&second).unwrap());
    assert_eq!(a.node.local.catalog.ipfs_cid(&first).unwrap(), None);
    // The indexer waits meanwhile, and evicts nothing either.
    a.start_indexer();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(a.node.local.is_local(&second).unwrap());
    assert_eq!(a.node.local.catalog.ipfs_cid(&first).unwrap(), None);
    // Once the second is no longer held, its room is taken.
    a.node.local.catalog.set_held_until(&second, None).unwrap();
    assert_eq!(indexed(&a, &first).await, unixfs_file(&first_data).root);
    assert!(!a.node.local.is_local(&second).unwrap());
    assert!(a.node.local.used().unwrap() <= disk * 2);
}

// IPFS serving: the node's libp2p host against clients and DHT peers in this
// process, on loopback.

use super::bitswap::{Answer, PROTOCOLS, decode_answers, read_message};
use libp2p::futures::{AsyncWriteExt as _, StreamExt as _};
use libp2p::kad;
use libp2p::multiaddr::{Multiaddr, Protocol};
use libp2p::swarm::SwarmEvent;

/// The address the node's host announces in tests: not dialed.
const ANNOUNCE: &str = "/ip4/203.0.113.9/tcp/4001";

/// The host's settings on loopback, TCP and QUIC.
fn ipfs_settings(
    max_sends: usize,
    bootstrap: Vec<(libp2p::PeerId, Multiaddr)>,
) -> super::p2p::Settings {
    super::p2p::Settings {
        keypair: libp2p::identity::Keypair::generate_ed25519(),
        listen: vec![
            "/ip4/127.0.0.1/tcp/0".parse().unwrap(),
            "/ip4/127.0.0.1/udp/0/quic-v1".parse().unwrap(),
        ],
        announce: vec![ANNOUNCE.parse().unwrap()],
        bootstrap,
        max_connections: 64,
        max_sends,
        max_unanswered: 1000,
        dht: super::p2p::DHT,
        idle: super::p2p::IDLE,
        public_only: false,
    }
}

/// The node's host with these settings.
async fn ipfs_host_with(node: &TestNode, settings: super::p2p::Settings) -> super::p2p::Host {
    super::p2p::start(Arc::clone(&node.node), settings, node.stop.subscribe())
        .await
        .unwrap()
}

/// The node's host on loopback, TCP and QUIC.
async fn ipfs_host(
    node: &TestNode,
    max_sends: usize,
    bootstrap: Vec<(libp2p::PeerId, Multiaddr)>,
) -> super::p2p::Host {
    ipfs_host_with(node, ipfs_settings(max_sends, bootstrap)).await
}

/// A Bitswap client: it sends wantlists on one stream and reads the
/// answers from the streams the node opens, unless it never reads them.
struct Client {
    control: libp2p_stream::Control,
    outbound: libp2p::Stream,
    answers: tokio::sync::mpsc::UnboundedReceiver<Answer>,
    /// Whether it is connected to the node.
    connected: tokio::sync::watch::Receiver<bool>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Drop for Client {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

fn put_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push(u8::try_from(value & 0x7f).unwrap() | 0x80);
        value >>= 7;
    }
    out.push(u8::try_from(value).unwrap());
}

fn delimited(key: u8, bytes: &[u8]) -> Vec<u8> {
    let mut out = vec![key];
    put_varint(&mut out, bytes.len() as u64);
    out.extend_from_slice(bytes);
    out
}

/// A want: the block, want-have (else want-block), and sendDontHave.
type Wanted<'a> = (&'a [u8], bool, bool);

/// A wantlist message as boxo writes it, framed.
fn wantlist(wants: &[Wanted<'_>]) -> Vec<u8> {
    let list: Vec<u8> = wants
        .iter()
        .flat_map(|(block, have, dont_have)| {
            let mut entry = delimited(0x0a, block);
            entry.extend([0x10, 1]);
            if *have {
                entry.extend([0x20, 1]);
            }
            if *dont_have {
                entry.extend([0x28, 1]);
            }
            delimited(0x0a, &entry)
        })
        .collect();
    let message = delimited(0x0a, &list);
    let mut framed = Vec::new();
    put_varint(&mut framed, message.len() as u64);
    framed.extend(message);
    framed
}

impl Client {
    async fn new(host: &super::p2p::Host, quic: bool, reads: bool) -> Self {
        Self::connect(host, quic, reads, PROTOCOLS[0].clone())
            .await
            .expect("a connection to the node")
    }

    /// A client whose own stream to the node is of `protocol`, or none when
    /// the node takes no connection.
    async fn connect(
        host: &super::p2p::Host,
        quic: bool,
        reads: bool,
        protocol: libp2p::StreamProtocol,
    ) -> Option<Self> {
        let mut swarm = libp2p::SwarmBuilder::with_new_identity()
            .with_tokio()
            .with_tcp(
                libp2p::tcp::Config::default(),
                libp2p::noise::Config::new,
                libp2p::yamux::Config::default,
            )
            .unwrap()
            .with_quic()
            .with_behaviour(|_| libp2p_stream::Behaviour::new())
            .unwrap()
            .with_swarm_config(|config| config.with_idle_connection_timeout(Duration::from_mins(1)))
            .build();
        let mut control = swarm.behaviour().new_control();
        let mut incoming = control.accept(PROTOCOLS[0].clone()).unwrap();
        let address = host
            .listening
            .iter()
            .find(|address| address.iter().any(|part| matches!(part, Protocol::QuicV1)) == quic)
            .unwrap()
            .clone();
        swarm
            .dial(address.with(Protocol::P2p(host.peer_id)))
            .unwrap();
        loop {
            match swarm.select_next_some().await {
                SwarmEvent::ConnectionEstablished { .. } => break,
                SwarmEvent::OutgoingConnectionError { .. } => return None,
                _ => {}
            }
        }
        let (connection, connected) = tokio::sync::watch::channel(true);
        let driver = tokio::spawn(async move {
            loop {
                match swarm.select_next_some().await {
                    SwarmEvent::ConnectionEstablished { .. } => {
                        connection.send_replace(true);
                    }
                    SwarmEvent::ConnectionClosed {
                        num_established: 0, ..
                    } => {
                        connection.send_replace(false);
                    }
                    _ => {}
                }
            }
        });
        let (sender, answers) = tokio::sync::mpsc::unbounded_channel();
        let reader = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((_, mut stream)) = incoming.next().await {
                if !reads {
                    held.push(stream);
                    continue;
                }
                let sender = sender.clone();
                tokio::spawn(async move {
                    while let Ok(Some(message)) = read_message(&mut stream).await {
                        for answer in decode_answers(&message).unwrap() {
                            let _ = sender.send(answer);
                        }
                    }
                });
            }
        });
        let tasks = vec![driver, reader];
        let opened = tokio::time::timeout(
            Duration::from_secs(10),
            control.open_stream(host.peer_id, protocol),
        )
        .await;
        let Ok(Ok(outbound)) = opened else {
            for task in tasks {
                task.abort();
            }
            return None;
        };
        Some(Self {
            control,
            outbound,
            answers,
            connected,
            tasks,
        })
    }

    /// Whether the node closes the connection within `time`.
    async fn closed_within(&mut self, time: Duration) -> bool {
        tokio::time::timeout(time, self.connected.wait_for(|connected| !connected))
            .await
            .is_ok()
    }

    async fn want(&mut self, wants: &[Wanted<'_>]) {
        self.outbound.write_all(&wantlist(wants)).await.unwrap();
        self.outbound.flush().await.unwrap();
    }

    /// The next `count` answers.
    async fn answers(&mut self, count: usize) -> Vec<Answer> {
        let mut answers = Vec::new();
        while answers.len() < count {
            let answer = tokio::time::timeout(Duration::from_secs(20), self.answers.recv())
                .await
                .expect("an answer in time")
                .unwrap();
            answers.push(answer);
        }
        answers
    }

    /// The blocks of `blocks`, wanted at once, by CID.
    async fn blocks(&mut self, blocks: &[Vec<u8>]) -> HashMap<Vec<u8>, Vec<u8>> {
        let wants: Vec<Wanted<'_>> = blocks
            .iter()
            .map(|block| (block.as_slice(), false, false))
            .collect();
        self.want(&wants).await;
        self.answers(blocks.len())
            .await
            .into_iter()
            .map(|answer| match answer {
                Answer::Block { cid, data } => (cid.to_bytes().to_vec(), data),
                other => panic!("a block, not {other:?}"),
            })
            .collect()
    }
}

/// An entry's leaves' blocks in order, and its other blocks.
fn leaves_and_nodes(node: &TestNode, cid: &str) -> (Vec<Vec<u8>>, Vec<Vec<u8>>) {
    let rows = node.node.local.catalog.ipfs_blocks(cid).unwrap();
    let mut leaves: Vec<_> = rows.iter().filter(|row| row.hash.is_some()).collect();
    leaves.sort_by_key(|row| (row.hash.clone(), row.offset));
    let nodes = rows
        .iter()
        .filter(|row| row.node.is_some())
        .map(|row| row.block.clone())
        .collect();
    (
        leaves.into_iter().map(|row| row.block.clone()).collect(),
        nodes,
    )
}

#[tokio::test]
async fn bitswap_serves_indexed_blocks_over_tcp_and_quic() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let a = node(ipfs_node(&api, "a")).await;
    let data = bytes_of(41, (3 << 20) + 1);
    let blob = uploaded(&api, &a, &data).await;
    let root = indexed(&a, &blob).await.to_bytes().to_vec();
    let nested = bytes_of(42, 5000);
    let members: [(&str, &[u8]); 2] = [("top", b"top"), ("dir/sub/nested", &nested)];
    let collection = upload_collection(&api, &a, &members).await;
    let dir_root = indexed(&a, &collection).await.to_bytes().to_vec();
    let host = ipfs_host(&a, 16, Vec::new()).await;
    // The heartbeat carries the peer ID from here on.
    assert_eq!(a.node.ipfs_peer_id.get(), Some(&host.peer_id.to_base58()));
    a.node.heartbeat().await.unwrap();
    let (leaves, nodes) = leaves_and_nodes(&a, &blob);
    assert_eq!((leaves.len(), nodes), (4, vec![root.clone()]));
    let unknown = ghostrack_unixfs::leaf_cid(b"unknown").to_bytes().to_vec();
    for quic in [false, true] {
        let mut client = Client::new(&host, quic, true).await;
        // want-have of the root: HAVE, never the block. An unknown block
        // without sendDontHave: nothing.
        client
            .want(&[(&unknown, true, false), (&root, true, false)])
            .await;
        assert_eq!(client.answers(1).await, vec![Answer::Have(root.clone())]);
        // The root and every leaf: blocks that match their CIDs (the
        // client makes the CID of each block's bytes), which make the data.
        let mut wanted = leaves.clone();
        wanted.push(root.clone());
        let blocks = client.blocks(&wanted).await;
        assert_eq!(blocks.len(), 5);
        let joined: Vec<u8> = leaves
            .iter()
            .flat_map(|leaf| blocks[leaf].clone())
            .collect();
        assert_eq!(joined, data);
        // The collection's directories and files, the nested one too.
        let (files, dirs) = leaves_and_nodes(&a, &collection);
        assert_eq!(dirs.len(), 3);
        assert!(dirs.contains(&dir_root));
        let all: Vec<Vec<u8>> = files.iter().chain(&dirs).cloned().collect();
        let blocks = client.blocks(&all).await;
        assert_eq!(blocks.len(), 5);
        let mut contents: Vec<Vec<u8>> = files.iter().map(|file| blocks[file].clone()).collect();
        contents.sort();
        let mut expected = vec![b"top".to_vec(), nested.clone()];
        expected.sort();
        assert_eq!(contents, expected);
        // An unknown block with sendDontHave: DONT_HAVE, whichever want.
        client
            .want(&[(&unknown, true, true), (&unknown, false, true)])
            .await;
        assert_eq!(
            client.answers(1).await,
            vec![Answer::DontHave(unknown.clone())]
        );
    }
    // An evicted entry's blocks are never served.
    a.node.local.evict(&blob).await.unwrap();
    let mut client = Client::new(&host, false, true).await;
    client
        .want(&[(&leaves[0], false, true), (&root, true, true)])
        .await;
    let mut answers = client.answers(2).await;
    answers.sort_by_key(|answer| format!("{answer:?}"));
    let mut expected = vec![
        Answer::DontHave(leaves[0].clone()),
        Answer::DontHave(root.clone()),
    ];
    expected.sort_by_key(|answer| format!("{answer:?}"));
    assert_eq!(answers, expected);
}

#[tokio::test]
async fn one_send_slot_serves_every_peer_and_a_peer_that_never_reads_stops_none() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let a = node(ipfs_node(&api, "a")).await;
    let data = bytes_of(43, (3 << 20) + 1);
    let blob = uploaded(&api, &a, &data).await;
    indexed(&a, &blob).await;
    let host = ipfs_host(&a, 1, Vec::new()).await;
    let (leaves, _) = leaves_and_nodes(&a, &blob);
    let mut b = Client::new(&host, false, true).await;
    let mut c = Client::new(&host, false, true).await;
    let (from_b, from_c) = tokio::join!(b.blocks(&leaves), c.blocks(&leaves));
    assert_eq!((from_b.len(), from_c.len()), (4, 4));
    // A peer that takes no answer holds no slot: the others are served.
    let mut stalled = Client::new(&host, false, false).await;
    let wants: Vec<Wanted<'_>> = leaves
        .iter()
        .map(|leaf| (leaf.as_slice(), false, false))
        .collect();
    stalled.want(&wants).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let again = b.blocks(&leaves).await;
    assert_eq!(again, from_b);
    let joined: Vec<u8> = leaves.iter().flat_map(|leaf| again[leaf].clone()).collect();
    assert_eq!(joined, data);
}

/// Log lines, as a test's subscriber writes them.
#[derive(Clone, Default)]
struct Lines(Arc<Mutex<Vec<u8>>>);

impl Lines {
    fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

impl std::io::Write for Lines {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn a_corrupt_index_row_is_an_error_and_its_block_is_not_sent() {
    let (lines, _logs) = log_lines();
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let a = node(ipfs_node(&api, "a")).await;
    let data = bytes_of(44, (2 << 20) + 9);
    let blob = uploaded(&api, &a, &data).await;
    indexed(&a, &blob).await;
    let (leaves, _) = leaves_and_nodes(&a, &blob);
    // The first leaf's row points a byte off.
    rusqlite::Connection::open(a.root.path().join("catalog.sqlite"))
        .unwrap()
        .execute(
            "UPDATE ipfs_blocks SET offset = 1 WHERE cid = ?1 AND block = ?2",
            rusqlite::params![blob, leaves[0]],
        )
        .unwrap();
    let host = ipfs_host(&a, 16, Vec::new()).await;
    let mut client = Client::new(&host, false, true).await;
    client
        .want(&[(&leaves[0], false, true), (&leaves[1], false, true)])
        .await;
    let mut answers = client.answers(2).await;
    answers.sort_by_key(|answer| matches!(answer, Answer::Block { .. }));
    assert_eq!(answers[0], Answer::DontHave(leaves[0].clone()));
    assert!(
        matches!(&answers[1], Answer::Block { cid, .. } if cid.to_bytes().to_vec() == leaves[1])
    );
    let logged = String::from_utf8(lines.0.lock().unwrap().clone()).unwrap();
    let line = logged
        .lines()
        .find(|line| line.contains("does not match its CID"))
        .expect("an error line");
    assert!(line.contains("ERROR") && line.contains(&blob), "{line}");
    // No peer address or peer ID is logged above DEBUG.
    assert!(!logged.contains("127.0.0.1"), "{logged}");
    assert!(!logged.contains(&host.peer_id.to_base58()), "{logged}");
}

enum DhtCommand {
    Add(libp2p::PeerId, Multiaddr),
    Stored(
        kad::RecordKey,
        tokio::sync::oneshot::Sender<Vec<kad::ProviderRecord>>,
    ),
    Providers(
        kad::RecordKey,
        tokio::sync::oneshot::Sender<std::collections::HashSet<libp2p::PeerId>>,
    ),
}

/// A DHT server in this process: its peer ID, address and commands.
struct DhtPeer {
    peer: libp2p::PeerId,
    address: Multiaddr,
    commands: tokio::sync::mpsc::UnboundedSender<DhtCommand>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for DhtPeer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl DhtPeer {
    async fn new() -> Self {
        let mut swarm = libp2p::SwarmBuilder::with_new_identity()
            .with_tokio()
            .with_tcp(
                libp2p::tcp::Config::default(),
                libp2p::noise::Config::new,
                libp2p::yamux::Config::default,
            )
            .unwrap()
            .with_behaviour(|key| {
                let peer = key.public().to_peer_id();
                let mut kad = kad::Behaviour::with_config(
                    peer,
                    kad::store::MemoryStore::new(peer),
                    kad::Config::new(super::p2p::KAD),
                );
                kad.set_mode(Some(kad::Mode::Server));
                kad
            })
            .unwrap()
            .with_swarm_config(|config| config.with_idle_connection_timeout(Duration::from_mins(1)))
            .build();
        let peer = *swarm.local_peer_id();
        swarm
            .listen_on("/ip4/127.0.0.1/tcp/0".parse().unwrap())
            .unwrap();
        let address = loop {
            if let SwarmEvent::NewListenAddr { address, .. } = swarm.select_next_some().await {
                break address;
            }
        };
        let (commands, mut received) = tokio::sync::mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            let mut asked: HashMap<
                kad::QueryId,
                tokio::sync::oneshot::Sender<std::collections::HashSet<libp2p::PeerId>>,
            > = HashMap::new();
            loop {
                tokio::select! {
                    event = swarm.select_next_some() => {
                        if let SwarmEvent::Behaviour(kad::Event::OutboundQueryProgressed { id, result: kad::QueryResult::GetProviders(result), .. }) = event
                            && let Some(reply) = asked.remove(&id)
                        {
                            let found = match result {
                                Ok(kad::GetProvidersOk::FoundProviders { providers, .. }) => providers,
                                _ => std::collections::HashSet::new(),
                            };
                            let _ = reply.send(found);
                        }
                    }
                    command = received.recv() => match command {
                        Some(DhtCommand::Add(peer, address)) => {
                            swarm.behaviour_mut().add_address(&peer, address);
                        }
                        Some(DhtCommand::Stored(key, reply)) => {
                            let _ = reply.send(kad::store::RecordStore::providers(swarm.behaviour_mut().store_mut(), &key));
                        }
                        Some(DhtCommand::Providers(key, reply)) => {
                            asked.insert(swarm.behaviour_mut().get_providers(key), reply);
                        }
                        None => return,
                    },
                }
            }
        });
        Self {
            peer,
            address,
            commands,
            task,
        }
    }

    fn add(&self, other: &DhtPeer) {
        self.commands
            .send(DhtCommand::Add(other.peer, other.address.clone()))
            .unwrap();
    }

    async fn stored(&self, key: &kad::RecordKey) -> Vec<kad::ProviderRecord> {
        let (reply, answer) = tokio::sync::oneshot::channel();
        self.commands
            .send(DhtCommand::Stored(key.clone(), reply))
            .unwrap();
        answer.await.unwrap()
    }

    async fn providers(&self, key: &kad::RecordKey) -> std::collections::HashSet<libp2p::PeerId> {
        let (reply, answer) = tokio::sync::oneshot::channel();
        self.commands
            .send(DhtCommand::Providers(key.clone(), reply))
            .unwrap();
        answer.await.unwrap()
    }
}

#[tokio::test]
async fn an_indexed_root_is_provided_on_the_dht_with_the_announced_address_only() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let mut dht = Vec::new();
    for _ in 0..3 {
        dht.push(DhtPeer::new().await);
    }
    for (index, peer) in dht.iter().enumerate() {
        for (other_index, other) in dht.iter().enumerate() {
            if index != other_index {
                peer.add(other);
            }
        }
    }
    let a = node(ipfs_node(&api, "a")).await;
    let host = ipfs_host(
        &a,
        16,
        dht.iter()
            .map(|peer| (peer.peer, peer.address.clone()))
            .collect(),
    )
    .await;
    // Indexed after the host started: the indexer wakes it.
    let data = bytes_of(45, 70_000);
    let blob = uploaded(&api, &a, &data).await;
    let root = indexed(&a, &blob).await;
    let key = super::p2p::provider_key(&root);
    assert_eq!(key.to_vec()[..2], [0x12, 0x20]);
    let mut stored = Vec::new();
    for _ in 0..200 {
        for peer in &dht {
            stored.extend(peer.stored(&key).await);
        }
        if !stored.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(!stored.is_empty(), "no DHT peer took the provider record");
    for record in &stored {
        assert_eq!(record.provider, host.peer_id);
        // The announced address alone, with the peer ID kad appends.
        assert_eq!(
            record.addresses,
            vec![
                ANNOUNCE
                    .parse::<Multiaddr>()
                    .unwrap()
                    .with(Protocol::P2p(host.peer_id))
            ]
        );
    }
    // Another peer finds the node as its provider.
    let finder = DhtPeer::new().await;
    finder.add(&dht[0]);
    let mut found = std::collections::HashSet::new();
    for _ in 0..50 {
        found = finder.providers(&key).await;
        if found.contains(&host.peer_id) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(found.contains(&host.peer_id), "{found:?}");
    // The node itself serves no DHT: on a connection that takes Bitswap, a
    // DHT stream is refused.
    let mut client = Client::new(&host, false, true).await;
    let refused = client
        .control
        .open_stream(host.peer_id, super::p2p::KAD)
        .await;
    assert!(
        matches!(
            refused,
            Err(libp2p_stream::OpenStreamError::UnsupportedProtocol(_))
        ),
        "{refused:?}"
    );
    // The connection still takes Bitswap.
    client
        .control
        .open_stream(host.peer_id, PROTOCOLS[0].clone())
        .await
        .unwrap();
}

#[tokio::test]
async fn the_first_heartbeat_after_a_start_carries_the_ipfs_peer_id() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let a = node(Setup {
        importer: false,
        ..plain(&api, "a", 1 << 30)
    })
    .await;
    let id = a.node.node_id;
    // The test's own heartbeat, before the start.
    assert_eq!(api.ipfs_peer_ids(id), vec![None]);
    let settings = ipfs_settings(16, Vec::new());
    let peer = settings.keypair.public().to_peer_id().to_base58();
    super::start_tasks(&a.node, Some(settings)).await.unwrap();
    for _ in 0..400 {
        if api.ipfs_peer_ids(id).len() > 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    // The loops' first heartbeat already has it: the backend never clears
    // the node's `ipfs://` locations for a restart.
    assert_eq!(api.ipfs_peer_ids(id)[1], Some(peer));
}

#[tokio::test]
async fn an_open_bitswap_stream_keeps_no_connection_once_answers_stop() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let a = node(ipfs_node(&api, "a")).await;
    let mut settings = ipfs_settings(16, Vec::new());
    settings.idle = Duration::from_secs(1);
    let host = ipfs_host_with(&a, settings).await;
    let unknown = ghostrack_unixfs::leaf_cid(b"unknown").to_bytes().to_vec();
    let mut client = Client::new(&host, false, true).await;
    client.want(&[(&unknown, true, true)]).await;
    assert_eq!(
        client.answers(1).await,
        vec![Answer::DontHave(unknown.clone())]
    );
    // The client keeps its stream open and asks nothing more: the node's
    // own stream closes once quiet, then the connection idles out.
    assert!(client.closed_within(Duration::from_secs(15)).await);
}

#[tokio::test]
async fn near_the_cap_idle_connections_make_room_for_a_new_peer() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let a = node(ipfs_node(&api, "a")).await;
    let mut settings = ipfs_settings(16, Vec::new());
    settings.max_connections = 16;
    settings.idle = Duration::from_secs(1);
    // As a client the node refuses the DHT streams that hold these.
    settings.dht = kad::Mode::Server;
    let host = ipfs_host_with(&a, settings).await;
    // Peers that each hold a DHT stream open, as Kubo's DHT clients do:
    // their connections never idle out on their own.
    let mut holders = Vec::new();
    for _ in 0..16 {
        holders.push(
            Client::connect(&host, false, false, super::p2p::KAD)
                .await
                .expect("room below the cap"),
        );
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(holders.iter().all(|holder| *holder.connected.borrow()));
    // A new peer gets in once the oldest idle ones are closed.
    let unknown = ghostrack_unixfs::leaf_cid(b"unknown").to_bytes().to_vec();
    let mut served = None;
    for _ in 0..20 {
        if let Some(mut client) = Client::connect(&host, false, true, PROTOCOLS[0].clone()).await {
            client.want(&[(&unknown, true, true)]).await;
            if let Ok(answers) =
                tokio::time::timeout(Duration::from_secs(5), client.answers(1)).await
            {
                served = Some(answers);
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert_eq!(served, Some(vec![Answer::DontHave(unknown)]));
    // Down to three quarters of the cap.
    let closed = holders
        .iter()
        .filter(|holder| !*holder.connected.borrow())
        .count();
    assert!(closed >= 4, "{closed}");
}

// The stop.

/// How long a stop that waits for nothing may take here, on a slow machine.
const PROMPT: Duration = Duration::from_secs(10);

/// The node's log lines from here on, on this test's thread.
fn log_lines() -> (Lines, tracing::subscriber::DefaultGuard) {
    // A single dispatcher may cache the interest of a different test's
    // thread. Keep two inert dispatchers active and repair old callsites
    // whenever a capture begins, including sites reached at first setup.
    static KEEP_ALIVE: std::sync::LazyLock<[tracing::Dispatch; 2]> =
        std::sync::LazyLock::new(|| {
            std::array::from_fn(|_| {
                tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default())
            })
        });
    std::sync::LazyLock::force(&KEEP_ALIVE);
    let lines = Lines::default();
    let written = lines.clone();
    let guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_ansi(false)
            .with_env_filter(tracing_subscriber::EnvFilter::new(super::LOG_FILTER))
            .with_writer(move || written.clone())
            .finish(),
    );
    tracing::callsite::rebuild_interest_cache();
    (lines, guard)
}

#[test]
fn captures_an_event_first_reached_without_a_subscriber() {
    const EVENT: &str = "event first reached off the capturing thread";

    fn report() {
        tracing::info!("{EVENT}");
    }

    let (lines, _logs) = log_lines();
    // Register the fresh callsite after the capture's cache rebuild.
    std::thread::spawn(report).join().unwrap();
    report();
    assert_eq!(lines.text().matches(EVENT).count(), 1);
}

/// Stop the node's tasks with the node's own times, and require that they
/// all ended by themselves at once.
async fn stops_promptly(node: &TestNode) {
    let (lines, _logs) = log_lines();
    node.stop.send(true).unwrap();
    tokio::time::timeout(PROMPT, super::stop_node(&node.node, None, super::STOP))
        .await
        .expect("a wait did not see the stop")
        .unwrap();
    assert!(node.node.tasks.running().is_empty());
    assert_eq!(lines.text(), "");
}

/// Wait until `done`, 20 s at most.
async fn eventually(what: &str, done: impl Fn() -> bool) {
    for _ in 0..400 {
        if done() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("never: {what}");
}

#[tokio::test]
async fn a_stop_drops_a_copy_that_hangs_and_the_next_start_completes_it() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let (s3, objects) = fake_s3().await;
    let store = Uuid::now_v7();
    // Its members' transfers never move.
    let stuck = Counted::new(Arc::clone(&objects), Duration::from_hours(1));
    let mut setup = plain(&api, "a", 1 << 30);
    setup.backing = Some((store, Arc::clone(&stuck) as Arc<dyn ObjectStore>, None));
    let a = node(setup).await;
    let members = many_members(4, 5_000);
    let cid = upload_collection(&api, &a, &as_members(&members)).await;
    super::start_tasks(&a.node, None).await.unwrap();
    eventually("the copy starts", || {
        stuck.started.load(Ordering::SeqCst) > 0
    })
    .await;
    stops_promptly(&a).await;
    let persist = Job::Persist { cid: cid.clone() };
    assert!(a.node.local.catalog.queued().unwrap().contains(&persist));
    a.node.local.shutdown().await;
    let TestNode {
        node: stopped,
        router,
        public,
        root,
        ..
    } = a;
    drop((stopped, router, public));
    // The next start, on a store that answers.
    let mut setup = plain(&api, "a", 1 << 30);
    setup.backing = Some((store, objects, None));
    setup.root = Some(root);
    let a = node(setup).await;
    drain_all(&a.node).await;
    assert!(a.node.local.catalog.queued().unwrap().is_empty());
    assert!(s3.keys().contains(&format!("p/v1/{cid}/done")));
    assert_eq!(
        api.holding(a.node.node_id, &cid, "backing").as_deref(),
        Some("live")
    );
}

#[tokio::test]
async fn a_stop_ends_a_syncs_fill_from_a_peer_that_stopped_sending() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let mut setup = plain(&api, "a", 1 << 30);
    setup.iroh = true;
    setup.throttle = Some(Duration::from_hours(1));
    let a = node(setup).await;
    let b = iroh_node(&api, "b", 1 << 30, None).await;
    let cid = uploaded(&api, &a, &bytes_of(91, 1 << 20)).await;
    drain_all(&a.node).await;
    super::start_tasks(&b.node, None).await.unwrap();
    // Connected, and the peer sends nothing.
    eventually("the fill connects", || {
        !b.node.rtts.lock().unwrap().is_empty()
    })
    .await;
    assert_eq!(b.node.flights.lock().unwrap().len(), 1);
    assert!(b.node.tasks.running().contains(&"fill"));
    stops_promptly(&b).await;
    assert_eq!(
        b.node.fills.available_permits(),
        Limits::default().max_fills
    );
    assert!(b.node.flights.lock().unwrap().is_empty());
    assert!(!b.node.local.is_local(&cid).unwrap());
    tokio::time::timeout(PROMPT, b.node.local.shutdown())
        .await
        .unwrap();
}

#[tokio::test]
async fn a_stop_waits_for_no_call_the_backend_does_not_answer() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let a = node(plain(&api, "a", 1 << 30)).await;
    // An entry to check, so that every task has a call to make.
    let _ = uploaded(&api, &a, &bytes_of(92, 1_000)).await;
    api.silent_ms.store(3_600_000, Ordering::SeqCst);
    super::start_tasks(&a.node, None).await.unwrap();
    // A reader's fill whose lookup hangs too.
    let unknown = blob_artifact(&bytes_of(93, 10)).cid;
    let _flight = super::fill::start(&a.node, &unknown, super::fill::Purpose::Read, None).unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        a.node.tasks.running(),
        [
            "downloads line",
            "fill",
            "hold checks",
            "importer",
            "queue",
            "sync",
            "timed calls"
        ]
    );
    stops_promptly(&a).await;
}

#[tokio::test]
async fn a_task_that_ignores_the_stop_is_named_and_aborted_and_a_listeners_error_is_kept() {
    /// Whether the task holding it was dropped.
    struct Dropped(Arc<AtomicBool>);
    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let a = node(plain(&api, "a", 1 << 30)).await;
    super::start_tasks(&a.node, None).await.unwrap();
    let dropped = Arc::new(AtomicBool::new(false));
    let held = Dropped(Arc::clone(&dropped));
    // Started by another of the node's tasks, as a sync's fill is.
    let node = Arc::clone(&a.node);
    a.node.tasks.spawn("outer", async move {
        node.tasks.spawn("nested", async move {
            let _held = held;
            std::future::pending::<()>().await;
        });
    });
    a.node
        .tasks
        .spawn_fallible("artifact node", async { anyhow::bail!("the listener") });
    eventually("the nested task runs", || {
        a.node.tasks.running().contains(&"nested")
    })
    .await;
    let (lines, logs) = log_lines();
    a.stop.send(true).unwrap();
    let times = super::StopTimes {
        grace: Duration::from_secs(1),
        ..super::STOP
    };
    let ended = tokio::time::timeout(PROMPT, super::stop_node(&a.node, None, times))
        .await
        .unwrap();
    drop(logs);
    assert_eq!(ended.unwrap_err().to_string(), "the listener");
    assert!(dropped.load(Ordering::SeqCst));
    assert!(a.node.tasks.running().is_empty());
    let text = lines.text();
    assert_eq!(text.matches("artifact node stop timed out").count(), 1);
    assert!(text.contains(r#"running=["nested"]"#), "{text}");
    tokio::time::timeout(PROMPT, a.node.local.shutdown())
        .await
        .unwrap();
}

/// The configuration of a cache-only node of `api` under `root`, on
/// loopback, with no relay and no pkarr server.
fn loopback_config(
    api: &FakeApi,
    root: &Path,
    listen: SocketAddr,
) -> (super::config::Config, Uuid) {
    let node_id = Uuid::now_v7();
    api.add_node(node_id, "run", None);
    let config = toml::from_str(&format!(
        r#"
        core_origin = "https://core.example.org"
        node_id = "{node_id}"
        name = "run"
        token_file = "/nonexistent"
        node_key_file = "/nonexistent"
        listen = "{listen}"
        iroh_port = 0
        iroh_relays = []
        iroh_pkarr_urls = []
        root = "{}"
        [local]
        limit_bytes = 1073741824
        [public]
        listen = "127.0.0.1:0"
        "#,
        root.display()
    ))
    .unwrap();
    (config, node_id)
}

#[tokio::test]
async fn a_node_closes_its_stores_after_a_plain_stop_and_after_an_error() {
    let api = Arc::new(FakeApi::default());
    grant_key(&api);
    let taken = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let taken_iroh = std::net::UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).unwrap();
    let free = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    for (listen, iroh_port, serves) in [
        (free, 0, true),
        // A listener that does not bind, and an iroh endpoint.
        (taken.local_addr().unwrap(), 0, false),
        (free, taken_iroh.local_addr().unwrap().port(), false),
    ] {
        let root = tempfile::tempdir().unwrap();
        let (mut config, node_id) = loopback_config(&api, root.path(), listen);
        config.iroh_port = iroh_port;
        let (local, _) = Local::open(root.path(), 1 << 30, false, Duration::from_hours(1))
            .await
            .unwrap();
        let local = Arc::new(local);
        let backend = api.client(node_id);
        let identity = super::client::Api(&*backend).identity().await.unwrap();
        super::check_identity(&identity, &config).unwrap();
        let serving = Box::pin(super::serve(
            &config,
            identity,
            iroh::SecretKey::from_bytes(&[9; 32]),
            backend,
            None,
            Arc::clone(&local),
            async {
                tokio::time::sleep(Duration::from_millis(300)).await;
                Ok(())
            },
        ));
        let ran = tokio::time::timeout(PROMPT, super::closing(&local, serving))
            .await
            .expect("a plain stop is prompt");
        assert_eq!(ran.is_ok(), serves, "{ran:?}");
        // Closed, not only dropped: this handle to it is still held.
        assert!(local.store.blobs().add_slice(b"late").await.is_err());
    }
}

// The node's direct iroh address.

#[test]
fn only_the_relays_and_the_backends_address_are_published() {
    use iroh::TransportAddr;
    let relay = TransportAddr::Relay("https://relay.example.org".parse().unwrap());
    let ip = |address: &str| TransportAddr::Ip(address.parse().unwrap());
    let direct = ip("203.0.113.9:2043");
    let all = vec![
        relay.clone(),
        ip("10.0.0.5:2043"),
        ip("192.168.1.2:2043"),
        ip("169.254.7.7:2043"),
        ip("[fe80::1]:2043"),
        ip("[2001:db8::1]:2043"),
        direct.clone(),
        // The same address at the port a relay saw, and another one.
        ip("203.0.113.9:61000"),
        ip("198.51.100.4:2043"),
    ];
    let published = |ipv4: Option<&str>| {
        DirectAddress::new(ipv4.map(|ip| ip.parse().unwrap()), 2043)
            .filter()
            .apply(&all)
            .into_owned()
    };
    assert_eq!(published(Some("203.0.113.9")), [relay.clone(), direct]);
    // An older backend's identity, or an address that is not public: the
    // relays alone.
    assert_eq!(published(None), std::slice::from_ref(&relay));
    assert_eq!(published(Some("10.0.0.5")), [relay]);
}

#[tokio::test]
async fn the_endpoint_announces_the_backends_address_and_follows_it() {
    let api = Arc::new(FakeApi::default());
    let mut a = iroh_node(&api, "a", 1 << 30, None).await;
    let router = a.iroh.take().unwrap();
    router.shutdown().await.unwrap();
    // The endpoint made with an address in the node's identity.
    let direct = DirectAddress::new(Some(Ipv4Addr::new(203, 0, 113, 9)), 2043);
    let router = super::start_iroh(
        iroh::SecretKey::from_bytes(&[8; 32]),
        SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
        &direct,
        &[],
        &[],
        &a.node.local,
        Arc::clone(&a.node.readers),
        8,
    )
    .await
    .unwrap();
    let endpoint = router.endpoint().clone();
    let id = a.node.node_id;
    let identity_file = a.root.path().join(super::IDENTITY_FILE);
    let followed = Node::new(Parts {
        node_id: id,
        name: "a".into(),
        origin: a.node.origin.clone(),
        local: Arc::clone(&a.node.local),
        backing: None,
        backend: api.client(id),
        keys: GrantKeyCache::load(None),
        limits: Limits::default(),
        endpoint: Some(endpoint.clone()),
        direct,
        identity_file: Some(identity_file.clone()),
        stopped: stopped(),
        readers: Arc::clone(&a.node.readers),
    });
    let first: SocketAddr = "203.0.113.9:2043".parse().unwrap();
    let second: SocketAddr = "203.0.113.10:2043".parse().unwrap();
    let private: SocketAddr = "10.0.0.5:2043".parse().unwrap();
    let announces = |address: SocketAddr| endpoint.addr().ip_addrs().any(|ip| *ip == address);
    eventually("the first address", || announces(first)).await;
    let backend_has = |ipv4: Option<Ipv4Addr>| {
        api.state.lock().unwrap().nodes.get_mut(&id).unwrap().ipv4 = ipv4;
    };
    // Unchanged, nothing is written.
    backend_has(Some(Ipv4Addr::new(203, 0, 113, 9)));
    followed.refresh_address().await.unwrap();
    assert!(!identity_file.exists());
    // Another one replaces it, and is kept for a start without the backend.
    backend_has(Some(Ipv4Addr::new(203, 0, 113, 10)));
    followed.refresh_address().await.unwrap();
    eventually("the second address", || {
        announces(second) && !announces(first)
    })
    .await;
    api.down.store(true, Ordering::SeqCst);
    assert!(followed.refresh_address().await.is_err());
    let kept = super::identity(&*api.client(id), &identity_file)
        .await
        .unwrap();
    assert_eq!(kept.ipv4, Some(Ipv4Addr::new(203, 0, 113, 10)));
    assert!(announces(second));
    api.down.store(false, Ordering::SeqCst);
    // One that is not public is not used, and warned of once.
    let (lines, logs) = log_lines();
    backend_has(Some(Ipv4Addr::new(10, 0, 0, 5)));
    followed.refresh_address().await.unwrap();
    followed.refresh_address().await.unwrap();
    drop(logs);
    assert_eq!(lines.text().matches("not a public one").count(), 1);
    eventually("no address", || !announces(second)).await;
    assert!(!announces(private));
    assert_eq!(followed.direct.get(), None);
    router.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_peer_list_at_its_cap_is_warned_of_once() {
    let api = Arc::new(FakeApi::default());
    let a = node(plain(&api, "a", 1 << 30)).await;
    let (lines, _logs) = log_lines();
    let warned = || lines.text().matches("as many nodes as one answer").count();
    assert!(super::fill::peers(&a.node).await.is_empty());
    assert_eq!(warned(), 0);
    for n in 0..ghostrack_artifact_wire::MAX_PEERS {
        api.add_node(Uuid::now_v7(), &format!("n{n}"), None);
    }
    for _ in 0..2 {
        *a.node.peers.lock().unwrap() = None;
        assert_eq!(super::fill::peers(&a.node).await.len(), 256);
    }
    assert_eq!(warned(), 1);
}
