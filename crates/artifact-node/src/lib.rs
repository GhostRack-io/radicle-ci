//! The Radicle Artifact node, `ghostrack-artifact-node`: a local iroh-blobs
//! cache with a byte limit ([`local`]) in front of an optional S3 or SFTP
//! backing store ([`backing`]), shared with other nodes through the
//! backend's references. It takes uploads under backend-minted grants
//! ([`upload`]), and serves, behind the platform's HTTP proxy, the shared
//! download domain's `/<cid>/<name>` ([`serve`]) and the same downloads on
//! its own proxy name, and everything over iroh-blobs (`radiroh://<base32
//! endpoint key>`). It fills a miss from its backing store or a peer and
//! streams it while it fills ([`fill`]). It syncs every published artifact
//! from the others, and holds what it took until a second copy exists
//! ([`sync`]). With `[ipfs]` it indexes each local artifact as a `UnixFS`
//! DAG ([`ipfs`]), serves the blocks over Bitswap ([`bitswap`]) and
//! provides the roots on the Amino DHT ([`p2p`]).
//!
//! The data plane keeps serving through a backend outage: grants verify
//! with the keys cached on disk, and the steps that need the backend wait
//! in the catalog's queue ([`queue`]).
//!
//! A stop is bounded ([`STOP`]): every task sees it and ends by itself,
//! what still runs at the deadline is aborted, and the stores close.
pub mod address;
pub mod backing;
pub mod bitswap;
pub mod client;
pub mod config;
pub mod dial;
pub mod fill;
pub mod idle;
pub mod ipfs;
pub mod local;
pub mod p2p;
pub mod queue;
pub mod s3;
pub mod serve;
pub mod sftp;
pub mod sync;
pub mod tasks;
pub mod upload;

use std::collections::{HashMap, HashSet};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use anyhow::{Context as _, Result, ensure};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use ed25519_dalek::VerifyingKey;
use ghostrack_artifact_wire::{GrantKeys, Heartbeat, NodeIdentity, ObjectInfo, Peer, Usage};
use iroh::address_lookup::{PkarrPublisher, PkarrResolver};
use iroh::protocol::Router as IrohRouter;
use iroh_blobs::provider::events::{
    AbortReason, ConnectMode, EventMask, EventSender, ObserveMode, ProviderMessage, RequestMode,
    ThrottleMode,
};
use tokio::sync::{Notify, Semaphore, watch};
use uuid::Uuid;
use zeroize::Zeroizing;

use self::address::DirectAddress;
use self::backing::Backing;
use self::client::{Api, Backend, CallError, Remote};
use self::config::Config;
use self::local::Local;
use self::tasks::Tasks;

/// The node's log filter when `RUST_LOG` is unset: INFO, and nothing of
/// the libp2p and iroh stacks, whose lines and spans carry peer IDs and
/// addresses: the node logs no peer address, as its HTTP listeners do not.
/// A directive covers every target it is the start of, so `iroh_blobs`,
/// whose store errors name no peer, is turned on again. Two of the targets
/// that are on are held to a higher level:
///
/// - rustls warns of a client that sends an address as its server name, and
///   prints it. Its errors name no peer
/// - iroh-blobs' garbage collector has a line for every run the node has no
///   use for, every 30 s
///
/// The others stay on by default rather than off: the SSH and HTTP clients'
/// warnings tell why a backing store does not answer, and none of the
/// crates' lines at INFO and above holds a peer's address.
pub const LOG_FILTER: &str = "info,libp2p=off,libp2p_core=off,libp2p_swarm=off,\
    libp2p_tcp=off,libp2p_quic=off,libp2p_dns=off,libp2p_noise=off,libp2p_yamux=off,\
    libp2p_identify=off,libp2p_ping=off,libp2p_kad=off,libp2p_stream=off,\
    libp2p_connection_limits=off,multistream_select=off,yamux=off,quinn=off,\
    quinn_proto=off,quinn_udp=off,hickory_resolver=off,hickory_proto=off,hickory_net=off,\
    iroh=off,iroh_relay=off,iroh_blobs=info,iroh_blobs::store::gc=warn,noq=off,noq_proto=off,\
    noq_udp=off,rustls=error";

/// The longest a connection to either listener may move no byte: above an
/// upload body's own bound ([`upload::BODY_IDLE`]), which answers first. It
/// also bounds how long a stop waits for the requests in flight.
const LISTENER_IDLE: Duration = upload::BODY_IDLE.saturating_add(Duration::from_secs(15));

/// How long each step of a stop may take.
#[derive(Clone, Copy, Debug)]
pub struct StopTimes {
    /// The tasks, to end by themselves. What is left is aborted.
    pub grace: Duration,
    /// The aborted tasks, to end.
    pub aborts: Duration,
    /// The iroh endpoint, to close.
    pub iroh: Duration,
    /// The stores, to close.
    pub stores: Duration,
}

/// The node's stop: the grace is above what its listeners take to drain.
pub const STOP: StopTimes = StopTimes {
    grace: LISTENER_IDLE.saturating_add(Duration::from_secs(5)),
    aborts: Duration::from_secs(5),
    iroh: Duration::from_secs(10),
    stores: Duration::from_secs(10),
};

/// When systemd kills a node that has not stopped: `TimeoutStopSec` of the
/// unit in `nix/artifact-node.nix`.
const UNIT_STOP: Duration = Duration::from_mins(2);

const _: () = assert!(
    STOP.grace.as_secs() + STOP.aborts.as_secs() + STOP.iroh.as_secs() + STOP.stores.as_secs()
        < UNIT_STOP.as_secs()
);

/// The connection limits of both listeners, behind the platform's HTTP
/// proxy. No connection gives way to a new one, which would cut a long
/// upload or download: the total is above what the proxy opens to a node.
fn listener_limits(max_readers: usize) -> ghostrack_node_listener::Limits {
    ghostrack_node_listener::Limits {
        idle: LISTENER_IDLE,
        give_way_age: None,
        ..ghostrack_node_listener::Limits::behind_proxy(max_readers)
    }
}

/// How long an object's holders are kept before the backend is asked again.
const OBJECT_TTL: Duration = Duration::from_mins(10);
/// How long the peer list is kept.
const PEERS_TTL: Duration = Duration::from_mins(10);
const HEARTBEAT: Duration = Duration::from_mins(1);
const GRANT_KEYS: Duration = Duration::from_mins(5);
const ORPHANS: Duration = Duration::from_hours(1);
/// How often the node asks what is released everywhere.
const DELETIONS: Duration = Duration::from_mins(10);
/// The garbage collector's turn, which runs only after an eviction.
const GC_INTERVAL: Duration = Duration::from_secs(30);
/// How often the downloads' counts are logged.
const DOWNLOADS_LINE: Duration = Duration::from_hours(1);
/// Store-full and over-limit warnings, at most this often.
const WARN_EVERY: Duration = Duration::from_hours(1);

/// The backend's last identity for the node, under its root.
const IDENTITY_FILE: &str = "identity.json";

/// The grant keys the node verifies uploads with, cached on disk so that
/// uploads work through a backend outage.
pub struct GrantKeyCache {
    file: Option<PathBuf>,
    keys: RwLock<HashMap<Uuid, VerifyingKey>>,
}

impl GrantKeyCache {
    /// The cache, from `file` when it holds keys.
    pub fn load(file: Option<PathBuf>) -> Self {
        let cache = Self {
            file,
            keys: RwLock::default(),
        };
        if let Some(keys) = cache
            .file
            .as_ref()
            .and_then(|file| std::fs::read(file).ok())
            .and_then(|bytes| serde_json::from_slice::<GrantKeys>(&bytes).ok())
        {
            cache.set(&keys);
        }
        cache
    }

    /// Take the backend's keys, and keep them on disk.
    pub fn update(&self, keys: &GrantKeys) {
        self.set(keys);
        if let (Some(file), Ok(bytes)) = (&self.file, serde_json::to_vec(keys)) {
            let partial = file.with_extension("partial");
            if std::fs::write(&partial, bytes).is_ok() {
                let _ = std::fs::rename(&partial, file);
            }
        }
    }

    fn set(&self, keys: &GrantKeys) {
        let parsed = keys
            .keys
            .iter()
            .filter_map(|key| {
                Some((
                    key.key_id,
                    ghostrack_artifact_wire::grants::public_key(key)?,
                ))
            })
            .collect();
        *self
            .keys
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = parsed;
    }

    pub fn get(&self, key_id: Uuid) -> Option<VerifyingKey> {
        self.keys
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&key_id)
            .copied()
    }

    pub fn is_empty(&self) -> bool {
        self.keys
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_empty()
    }
}

/// The parts of a node its handlers and loops share.
pub struct Node {
    pub node_id: Uuid,
    pub name: String,
    pub origin: String,
    pub local: Arc<Local>,
    pub backing: Option<Arc<Backing>>,
    pub backend: Arc<dyn Backend>,
    pub keys: GrantKeyCache,
    pub limits: config::Limits,
    /// The iroh endpoint, when the node has one (tests may not).
    pub endpoint: Option<iroh::Endpoint>,
    /// The node's iroh endpoint ID, hex.
    pub endpoint_key: String,
    pub iroh_port: u16,
    /// The endpoint's direct address, as the backend has it.
    pub direct: DirectAddress,
    /// The backend's last identity on disk, when kept.
    identity_file: Option<PathBuf>,
    /// The node's running tasks: its loops, listeners and fills.
    pub tasks: Tasks,
    /// Whether the node stops.
    pub stopped: watch::Receiver<bool>,
    pub(crate) uploads: Arc<Semaphore>,
    pub(crate) fills: Arc<Semaphore>,
    pub(crate) readers: Arc<Semaphore>,
    /// The running fills, by CID: their readers join them.
    pub(crate) flights: Mutex<HashMap<String, fill::Flight>>,
    /// How long a reader's fill runs on with no reader following it
    /// ([`fill::READ_GRACE`]; tests shorten it).
    pub(crate) read_grace: Duration,
    /// What the downloads served since the last hourly line.
    pub downloads: serve::Counters,
    pub(crate) objects: Mutex<HashMap<String, (Instant, ObjectInfo)>>,
    /// CIDs the backend said it does not know, and when.
    pub(crate) unknown: Mutex<HashMap<String, Instant>>,
    pub(crate) peers: Mutex<Option<(Instant, Vec<Peer>)>>,
    pub(crate) rtts: Mutex<HashMap<Uuid, Duration>>,
    /// Wakes the queue when a job is added.
    pub queue_wake: Notify,
    /// Wakes the sync when the backend answers again after an outage.
    pub sync_wake: Notify,
    /// Wakes a sync that waits for a fill permit when one is given back.
    pub(crate) fill_wake: Notify,
    /// Wakes the importer when an upload is staged.
    pub import_wake: Notify,
    /// Wakes the IPFS host when an entry is indexed: its root is provided.
    pub provide_wake: Notify,
    /// The IPFS host's peer ID once it runs, for the heartbeat.
    pub ipfs_peer_id: std::sync::OnceLock<String>,
    /// The first wait before a failed import is tried again
    /// ([`upload::IMPORT_RETRY`]; tests shorten it).
    pub(crate) import_retry: Duration,
    /// The first wait before a failed index is tried again
    /// ([`ipfs::INDEX_RETRY`]; tests shorten it).
    pub(crate) index_retry: Duration,
    /// Imports to fail before they start, as a store error would (tests).
    #[cfg(test)]
    pub(crate) failing_imports: std::sync::atomic::AtomicUsize,
    /// Staging sees iroh-blobs encode collections under other roots
    /// (tests).
    #[cfg(test)]
    pub(crate) iroh_encoding_differs: std::sync::atomic::AtomicBool,
    /// Wants no source had lately, and when.
    pub(crate) sync_backoff: Mutex<HashMap<String, Instant>>,
    warned: Mutex<HashMap<&'static str, Instant>>,
}

/// What a node is made of, apart from its configuration.
pub struct Parts {
    pub node_id: Uuid,
    pub name: String,
    pub origin: String,
    pub local: Arc<Local>,
    pub backing: Option<Arc<Backing>>,
    pub backend: Arc<dyn Backend>,
    pub keys: GrantKeyCache,
    pub limits: config::Limits,
    pub endpoint: Option<iroh::Endpoint>,
    /// The iroh port and the address clients dial it at: given to
    /// [`start_iroh`] too.
    pub direct: DirectAddress,
    /// Where the backend's identity is kept on disk, if anywhere.
    pub identity_file: Option<PathBuf>,
    /// Set, or its sender dropped, when the node stops.
    pub stopped: watch::Receiver<bool>,
    /// The readers' permits, shared by HTTP and iroh-blobs: made with
    /// `limits.max_readers` and given to [`start_iroh`] too.
    pub readers: Arc<Semaphore>,
}

impl Node {
    pub fn new(parts: Parts) -> Self {
        let limits = parts.limits;
        let endpoint_key = parts
            .endpoint
            .as_ref()
            .map(|endpoint| ghostrack_artifact_wire::key_hex(endpoint.id().as_bytes()))
            .unwrap_or_default();
        Self {
            node_id: parts.node_id,
            name: parts.name,
            origin: parts.origin,
            local: parts.local,
            backing: parts.backing,
            backend: parts.backend,
            keys: parts.keys,
            limits,
            endpoint: parts.endpoint,
            endpoint_key,
            iroh_port: parts.direct.port(),
            direct: parts.direct,
            identity_file: parts.identity_file,
            tasks: Tasks::default(),
            stopped: parts.stopped,
            uploads: Arc::new(Semaphore::new(limits.max_uploads)),
            fills: Arc::new(Semaphore::new(limits.max_fills)),
            readers: parts.readers,
            flights: Mutex::default(),
            read_grace: fill::READ_GRACE,
            downloads: serve::Counters::default(),
            objects: Mutex::default(),
            unknown: Mutex::default(),
            peers: Mutex::default(),
            rtts: Mutex::default(),
            queue_wake: Notify::new(),
            sync_wake: Notify::new(),
            fill_wake: Notify::new(),
            import_wake: Notify::new(),
            provide_wake: Notify::new(),
            ipfs_peer_id: std::sync::OnceLock::new(),
            import_retry: upload::IMPORT_RETRY,
            index_retry: ipfs::INDEX_RETRY,
            #[cfg(test)]
            failing_imports: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            iroh_encoding_differs: std::sync::atomic::AtomicBool::new(false),
            sync_backoff: Mutex::default(),
            warned: Mutex::default(),
        }
    }

    pub fn api(&self) -> Api<'_> {
        Api(&*self.backend)
    }

    /// The node's `radiroh://` location.
    pub fn radiroh(&self) -> Option<String> {
        self.endpoint
            .as_ref()
            .map(|endpoint| ghostrack_artifact_wire::radiroh_url(endpoint.id().as_bytes()))
    }

    /// Log `message` at most once an hour per `what`.
    pub(crate) fn warn_hourly(&self, what: &'static str, message: &str) {
        let mut warned = self
            .warned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let now = Instant::now();
        if warned
            .get(what)
            .is_none_or(|last| now.duration_since(*last) >= WARN_EVERY)
        {
            warned.insert(what, now);
            tracing::warn!("{message}");
        }
    }

    /// Log `message` once per `what`.
    pub(crate) fn warn_once(&self, what: &'static str, message: &str) {
        let mut warned = self
            .warned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if warned.insert(what, Instant::now()).is_none() {
            tracing::warn!("{message}");
        }
    }

    /// Announce the address the backend has for the node now, and keep it
    /// for a start without the backend when it changed.
    ///
    /// # Errors
    /// The backend does not answer or refuses.
    pub async fn refresh_address(&self) -> Result<(), CallError> {
        let identity = self.api().identity().await?;
        if self
            .direct
            .update(identity.ipv4, self.endpoint.as_ref())
            .await
            && let Some(file) = &self.identity_file
        {
            keep_identity(file, &identity);
        }
        Ok(())
    }

    /// Refresh the grant keys from the backend.
    ///
    /// # Errors
    /// The backend does not answer or refuses.
    pub async fn refresh_keys(&self) -> Result<(), CallError> {
        let keys = self.api().grant_keys().await?;
        self.keys.update(&keys);
        Ok(())
    }

    /// One heartbeat: the endpoint key, the iroh port, both tiers' use and
    /// the IPFS host's peer ID.
    ///
    /// # Errors
    /// The backend does not answer or refuses.
    pub async fn heartbeat(&self) -> Result<(), CallError> {
        let used = self.local.used().unwrap_or_default();
        let backing = self.backing.as_ref().map(|backing| Usage {
            limit: backing.limit,
            used: self.local.catalog.backing_bytes().unwrap_or_default(),
        });
        let beat = Heartbeat {
            endpoint_key: self.endpoint_key.clone(),
            iroh_port: Some(self.iroh_port),
            local: Usage {
                limit: Some(self.local.limit()),
                used,
            },
            backing,
            ipfs_peer_id: self.ipfs_peer_id.get().cloned(),
        };
        match self.api().heartbeat(&beat).await {
            Err(CallError::Refused { code, .. })
                if code == ghostrack_artifact_wire::codes::ENDPOINT_KEY_CHANGED =>
            {
                self.warn_hourly(
                    "endpoint_key_changed",
                    "the backend holds another endpoint key for this node; the operator resets it",
                );
                Ok(())
            }
            other => other,
        }
    }
}

/// The node's own routes, behind its own proxy name: the monitor's `GET
/// /healthz`, `GET /v1/ping`, which builders time to pick the nearest node, and
/// the uploads. Anything else is the public listener's downloads, which a
/// redirect from another node's public listener lands on, never redirected
/// again.
pub fn router(node: Arc<Node>) -> axum::Router {
    axum::Router::new()
        .route("/healthz", axum::routing::get(|| async { "ok" }))
        .route(
            "/v1/ping",
            axum::routing::get(|| async { axum::http::StatusCode::NO_CONTENT }),
        )
        .route("/v1/uploads/{cid}", axum::routing::put(upload::upload))
        .fallback(serve::named)
        .with_state(node)
}

/// The public listener's routes ([`serve::public_router`]).
pub fn public_router(node: Arc<Node>) -> axum::Router {
    serve::public_router(node)
}

/// The iroh-blobs provider's events, bounding its readers: each request
/// holds one of `readers`' permits while it runs, shared with the HTTP
/// readers, and at most `max_connections` connections are open. Above
/// either, the request or connection is refused. Pushes are refused.
/// `throttle` delays each chunk group sent, for tests of slow peers.
fn provider_events(
    readers: Arc<Semaphore>,
    max_connections: usize,
    throttle: Option<Duration>,
) -> EventSender {
    let mask = EventMask {
        connected: ConnectMode::Intercept,
        get: RequestMode::Intercept,
        get_many: RequestMode::Intercept,
        push: RequestMode::Disabled,
        observe: ObserveMode::Intercept,
        throttle: if throttle.is_some() {
            ThrottleMode::Intercept
        } else {
            ThrottleMode::None
        },
    };
    let (events, mut messages) = EventSender::channel(64, mask);
    // A request is admitted with a permit, held until its updates end,
    // which is when the provider drops the request.
    macro_rules! admit {
        ($message:expr) => {{
            let message = $message;
            match Arc::clone(&readers).try_acquire_owned() {
                Ok(permit) => {
                    if message.tx.send(Ok(())).await.is_ok() {
                        let mut updates = message.rx;
                        tokio::spawn(async move {
                            while let Ok(Some(_)) = updates.recv().await {}
                            drop(permit);
                        });
                    }
                }
                Err(_) => {
                    message.tx.send(Err(AbortReason::RateLimited)).await.ok();
                }
            }
        }};
    }
    tokio::spawn(async move {
        let mut connections = HashSet::new();
        while let Some(message) = messages.recv().await {
            match message {
                ProviderMessage::ClientConnected(message) => {
                    let answer = if connections.len() < max_connections {
                        connections.insert(message.inner.connection_id);
                        Ok(())
                    } else {
                        Err(AbortReason::RateLimited)
                    };
                    message.tx.send(answer).await.ok();
                }
                ProviderMessage::ConnectionClosed(message) => {
                    connections.remove(&message.inner.connection_id);
                }
                ProviderMessage::GetRequestReceived(message) => admit!(message),
                ProviderMessage::GetManyRequestReceived(message) => admit!(message),
                ProviderMessage::ObserveRequestReceived(message) => admit!(message),
                ProviderMessage::PushRequestReceived(message) => {
                    message.tx.send(Err(AbortReason::Permission)).await.ok();
                }
                ProviderMessage::Throttle(message) => match throttle {
                    Some(delay) => {
                        tokio::spawn(async move {
                            tokio::time::sleep(delay).await;
                            message.tx.send(Ok(())).await.ok();
                        });
                    }
                    None => {
                        message.tx.send(Ok(())).await.ok();
                    }
                },
                _ => {}
            }
        }
    });
    events
}

/// The node's iroh endpoint and the iroh-blobs protocol serving its store
/// read only, its requests bounded by `readers` and its connections by
/// `max_connections` ([`provider_events`]); quiet ones are closed
/// ([`idle`]). It announces `direct` and publishes no other address of its
/// own.
///
/// # Errors
/// The endpoint does not bind, or a relay or pkarr URL does not parse.
#[allow(
    clippy::too_many_arguments,
    reason = "the endpoint's settings, each once"
)]
pub async fn start_iroh(
    secret: iroh::SecretKey,
    bind: SocketAddr,
    direct: &DirectAddress,
    relays: &[String],
    pkarr_urls: &[String],
    local: &Local,
    readers: Arc<Semaphore>,
    max_connections: usize,
) -> Result<IrohRouter> {
    start_iroh_throttled(
        secret,
        bind,
        direct,
        relays,
        pkarr_urls,
        local,
        readers,
        max_connections,
        None,
    )
    .await
}

/// [`start_iroh`], each chunk group sent after `throttle`: a slow peer.
///
/// # Errors
/// As [`start_iroh`].
#[allow(
    clippy::too_many_arguments,
    reason = "start_iroh's, and the delay of tests' slow peers"
)]
pub async fn start_iroh_throttled(
    secret: iroh::SecretKey,
    bind: SocketAddr,
    direct: &DirectAddress,
    relays: &[String],
    pkarr_urls: &[String],
    local: &Local,
    readers: Arc<Semaphore>,
    max_connections: usize,
    throttle: Option<Duration>,
) -> Result<IrohRouter> {
    let mut builder = iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
        .secret_key(secret)
        .bind_addr(bind)
        .map_err(|error| anyhow::anyhow!("iroh bind address: {error}"))?;
    if let Some(direct) = direct.get() {
        builder = builder.external_addr(direct);
    }
    for url in pkarr_urls {
        let url: url::Url = url.parse().with_context(|| format!("pkarr URL {url}"))?;
        builder = builder
            .address_lookup(PkarrPublisher::builder(url.clone()).addr_filter(direct.filter()))
            .address_lookup(PkarrResolver::builder(url));
    }
    let relays = relays
        .iter()
        .map(|host| {
            format!("https://{host}")
                .parse::<iroh::RelayUrl>()
                .with_context(|| format!("relay {host}"))
        })
        .collect::<Result<Vec<_>>>()?;
    builder = builder.relay_mode(if relays.is_empty() {
        iroh::RelayMode::Disabled
    } else {
        iroh::RelayMode::custom(relays)
    });
    let endpoint = builder
        .bind()
        .await
        .map_err(|error| anyhow::anyhow!("bind the iroh endpoint: {error}"))?;
    let blobs = iroh_blobs::BlobsProtocol::new(
        &local.store,
        Some(provider_events(readers, max_connections, throttle)),
    );
    Ok(IrohRouter::builder(endpoint)
        .accept(iroh_blobs::ALPN, idle::Quiet::new(blobs, idle::IDLE))
        .spawn())
}

/// The node's Ed25519 secret: read from `path` (64 hex digits, mode 0600),
/// or made there once.
///
/// # Errors
/// An exposed or invalid file, or one that cannot be written.
pub fn node_key(path: &Path) -> Result<iroh::SecretKey> {
    if path.exists() {
        let text = ghostrack_node_listener::read_secret(path)?;
        let mut bytes = Zeroizing::new([0_u8; 32]);
        ensure!(
            text.len() == 64,
            "{} must hold 64 hexadecimal digits",
            path.display()
        );
        for (index, byte) in bytes.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&text[index * 2..index * 2 + 2], 16)
                .with_context(|| format!("{} must hold 64 hexadecimal digits", path.display()))?;
        }
        return Ok(iroh::SecretKey::from_bytes(&bytes));
    }
    let mut bytes = Zeroizing::new([0_u8; 32]);
    rand_core::RngCore::fill_bytes(&mut rand_core::OsRng, &mut *bytes);
    let hex = Zeroizing::new(ghostrack_artifact_wire::key_hex(&*bytes));
    ghostrack_node_listener::write_secret(path, format!("{}\n", hex.as_str()).as_bytes())?;
    Ok(iroh::SecretKey::from_bytes(&bytes))
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Credentials {
    access_key: String,
    secret_key: String,
}

/// Keep the backend's identity for a start without it.
fn keep_identity(file: &Path, identity: &NodeIdentity) {
    if let Ok(bytes) = serde_json::to_vec(identity) {
        let partial = file.with_extension("partial");
        if std::fs::write(&partial, bytes).is_ok() {
            let _ = std::fs::rename(&partial, file);
        }
    }
}

/// The node's identity as the backend has its token: asked at the start,
/// or the one kept from the last start while the backend does not answer.
async fn identity(backend: &dyn Backend, kept: &Path) -> Result<NodeIdentity> {
    match Api(backend).identity().await {
        Ok(identity) => {
            keep_identity(kept, &identity);
            Ok(identity)
        }
        Err(CallError::Unavailable) => {
            let bytes = std::fs::read(kept)
                .context("the backend does not answer and this node never started before")?;
            tracing::warn!(
                "the backend does not answer; starting with the identity it gave before"
            );
            Ok(serde_json::from_slice(&bytes)?)
        }
        Err(error) => Err(error.into()),
    }
}

/// Whether the backend's identity for the token is the configuration's:
/// the node, its name, and its store with the store's kind. An identity
/// without a kind (kept from or given by an older backend) is checked by its
/// store alone.
///
/// # Errors
/// The first that differs.
fn check_identity(identity: &NodeIdentity, config: &Config) -> Result<()> {
    ensure!(
        identity.node_id == config.node_id && identity.name == config.name,
        "the backend has this token for node {} ({}), not {} ({})",
        identity.node_id,
        identity.name,
        config.node_id,
        config.name
    );
    let store_id = config.backing.as_ref().map(|backing| backing.store_id);
    ensure!(
        identity.store_id == store_id,
        "the backend names store {:?} for this node, the configuration {:?}",
        identity.store_id,
        store_id
    );
    let store_kind = config
        .backing
        .as_ref()
        .map(|backing| backing.kind().as_str());
    if let Some(kind) = identity.store_kind.as_deref() {
        ensure!(
            Some(kind) == store_kind,
            "the backend has store kind {kind:?} for this node, the configuration {store_kind:?}"
        );
    }
    Ok(())
}

/// Start the node and serve until SIGTERM, then stop it within [`STOP`].
///
/// # Errors
/// Invalid configuration or secrets, a token the backend holds for another
/// node or store, or storage or listeners that cannot be opened.
pub async fn run(config: Config) -> Result<()> {
    let token = config::secret(&config.token_file)?;
    let secret = node_key(&config.node_key_file)?;
    std::fs::create_dir_all(&config.root)?;
    let backend: Arc<dyn Backend> = Arc::new(Remote::new(&config.core_origin, token)?);
    let identity = identity(&*backend, &config.root.join(IDENTITY_FILE)).await?;
    check_identity(&identity, &config)?;
    let backing = match &config.backing {
        None => None,
        Some(settings) => {
            let store: Arc<dyn backing::ObjectStore> = match &settings.store {
                config::Store::S3 {
                    endpoint,
                    bucket,
                    region,
                    credentials_file,
                } => {
                    let credentials = config::secret(credentials_file)?;
                    let credentials: Credentials =
                        toml::from_str(&credentials).context("parse the S3 credentials file")?;
                    Arc::new(s3::S3::new(
                        endpoint,
                        bucket,
                        region,
                        Zeroizing::new(credentials.access_key),
                        Zeroizing::new(credentials.secret_key),
                    )?)
                }
                config::Store::Sftp(sftp) => Arc::new(sftp::Sftp::new(
                    sftp.target()?,
                    &sftp.directory,
                    config.node_id,
                )),
            };
            Some(Arc::new(Backing::new(
                settings.store_id,
                store,
                &settings.prefix,
                settings.limit_bytes,
            )))
        }
    };
    let (local, _) = Local::open(
        &config.root,
        config.local.limit_bytes,
        backing.is_some(),
        GC_INTERVAL,
    )
    .await?;
    let local = Arc::new(local);
    let serving = Box::pin(serve(
        &config,
        identity,
        secret,
        backend,
        backing,
        Arc::clone(&local),
        terminate(),
    ));
    closing(&local, serving).await
}

/// Close the stores once `serving` ends, with an error too, which is
/// returned after it.
async fn closing(local: &Local, serving: impl Future<Output = Result<()>>) -> Result<()> {
    let served = serving.await;
    if tokio::time::timeout(STOP.stores, local.shutdown())
        .await
        .is_err()
    {
        tracing::warn!("the artifact node's store did not close in time");
    }
    served
}

/// Serve over the open local tier until `ended`, then stop the node's
/// tasks and its iroh endpoint within [`STOP`].
async fn serve(
    config: &Config,
    identity: NodeIdentity,
    secret: iroh::SecretKey,
    backend: Arc<dyn Backend>,
    backing: Option<Arc<Backing>>,
    local: Arc<Local>,
    ended: impl Future<Output = Result<()>>,
) -> Result<()> {
    let readers = Arc::new(Semaphore::new(config.limits.max_readers));
    let direct = DirectAddress::new(identity.ipv4, config.iroh_port);
    let iroh = start_iroh(
        secret,
        SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, config.iroh_port)),
        &direct,
        &config.relays(),
        &config.pkarr_urls(),
        &local,
        Arc::clone(&readers),
        config.limits.max_readers,
    )
    .await?;
    let (stop, stopped) = watch::channel(false);
    let node = Arc::new(Node::new(Parts {
        node_id: identity.node_id,
        name: identity.name,
        origin: identity.origin,
        local,
        backing,
        backend,
        keys: GrantKeyCache::load(Some(config.root.join("grant-keys.json"))),
        limits: config.limits,
        endpoint: Some(iroh.endpoint().clone()),
        direct,
        identity_file: Some(config.root.join(IDENTITY_FILE)),
        stopped,
        readers,
    }));
    let served = match start(&node, config).await {
        Ok(()) => ended.await,
        Err(error) => Err(error),
    };
    tracing::info!("artifact node stopping");
    let _ = stop.send(true);
    let stopped = stop_node(&node, Some(iroh), STOP).await;
    served.and(stopped)
}

/// Start the node's tasks and its listeners.
///
/// # Errors
/// An invalid IPFS key or address, or a listener that does not bind.
async fn start(node: &Arc<Node>, config: &Config) -> Result<()> {
    if let Err(error) = node.refresh_keys().await {
        tracing::warn!(%error, "the grant keys could not be fetched; using the cached ones");
    }
    let ipfs = match &config.ipfs {
        Some(ipfs) => {
            let key_file = ipfs
                .key_file
                .clone()
                .unwrap_or_else(|| config.root.join("ipfs.key"));
            let secret = node_key(&key_file)?;
            Some(p2p::Settings {
                keypair: p2p::keypair(&secret)?,
                listen: p2p::wildcards(ipfs.port),
                announce: ipfs.announce()?,
                bootstrap: ipfs.bootstrap()?,
                max_connections: ipfs.max_connections,
                max_sends: ipfs.max_sends,
                max_unanswered: ipfs.max_unanswered,
                dht: p2p::DHT,
                idle: p2p::IDLE,
                public_only: true,
            })
        }
        None => None,
    };
    start_tasks(node, ipfs).await?;
    if let Some(ipfs) = &config.ipfs {
        tracing::info!(port = ipfs.port, "IPFS host serving");
    }
    // The shared download domain's listener needs no certificate of its
    // own: the platform's HTTP proxy holds it.
    if let Some(public) = &config.public {
        let listener = tokio::net::TcpListener::bind(public.listen)
            .await
            .with_context(|| format!("bind {}", public.listen))?;
        tracing::info!(listen = %public.listen, "artifact downloads serving");
        node.tasks.spawn_fallible(
            "artifact downloads",
            ghostrack_node_listener::serve_plain(
                "artifact downloads",
                listener,
                listener_limits(config.limits.max_readers),
                public_router(Arc::clone(node)),
                node.stopped.clone(),
            ),
        );
    }
    // The node's own listener, plain HTTP behind its own proxy route: the
    // proxy holds the certificate.
    let listener = tokio::net::TcpListener::bind(config.listen)
        .await
        .with_context(|| format!("bind {}", config.listen))?;
    tracing::info!(listen = %config.listen, node = %node.name, radiroh = ?node.radiroh(), "artifact node serving");
    node.tasks.spawn_fallible(
        "artifact node",
        ghostrack_node_listener::serve_plain(
            "artifact node",
            listener,
            listener_limits(config.limits.max_readers),
            router(Arc::clone(node)),
            node.stopped.clone(),
        ),
    );
    Ok(())
}

/// Wait for the node's tasks, which see its stop, then close its iroh
/// endpoint, each within `times`. Tasks that still run after the grace are
/// aborted: a restart recovers what they leave, as it does after a crash.
///
/// # Errors
/// The error a listener ended with.
async fn stop_node(node: &Node, iroh: Option<IrohRouter>, times: StopTimes) -> Result<()> {
    if tokio::time::timeout(times.grace, node.tasks.ended())
        .await
        .is_err()
    {
        tracing::warn!(running = ?node.tasks.running(), "artifact node stop timed out");
        node.tasks.abort();
        let _ = tokio::time::timeout(times.aborts, node.tasks.ended()).await;
    }
    if let Some(iroh) = iroh {
        let _ = tokio::time::timeout(times.iroh, iroh.shutdown()).await;
    }
    node.tasks.take_error().map_or(Ok(()), Err)
}

/// Start the node's work beside its listeners, as tasks of its own: with
/// `[ipfs]` its libp2p host first (a failure to bind stops the start), so the
/// first heartbeat carries the peer ID (one without it clears the node's
/// `ipfs://` locations until the next), then the timed calls with the
/// heartbeat, the queue, the sync and its hold checks, the importer of
/// staged uploads left by a stop, the IPFS indexer and the downloads' hourly
/// line.
///
/// # Errors
/// The IPFS host cannot start.
async fn start_tasks(node: &Arc<Node>, ipfs: Option<p2p::Settings>) -> Result<()> {
    let stopped = || node.stopped.clone();
    let tasks = &node.tasks;
    if let Some(settings) = ipfs {
        p2p::start(Arc::clone(node), settings, stopped()).await?;
        tasks.spawn("IPFS indexer", ipfs::indexer(Arc::clone(node), stopped()));
    }
    tasks.spawn("timed calls", queue::run_timed(Arc::clone(node), stopped()));
    tasks.spawn("queue", queue::run(Arc::clone(node), stopped()));
    tasks.spawn(
        "sync",
        sync::run(Arc::clone(node), stopped(), sync::SYNC_EVERY),
    );
    tasks.spawn(
        "hold checks",
        sync::check_holds(Arc::clone(node), stopped(), sync::HOLD_CHECK),
    );
    tasks.spawn("importer", upload::importer(Arc::clone(node), stopped()));
    tasks.spawn("downloads line", log_downloads(Arc::clone(node), stopped()));
    Ok(())
}

/// Log the downloads' counts every hour until the node stops.
async fn log_downloads(node: Arc<Node>, mut stopped: watch::Receiver<bool>) {
    let mut hours = tokio::time::interval(DOWNLOADS_LINE);
    hours.tick().await;
    loop {
        tokio::select! {
            _ = hours.tick() => node.downloads.log_hour(),
            () = queue::until(&mut stopped) => return,
        }
    }
}

async fn terminate() -> Result<()> {
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        _ = term.recv() => {}
        result = tokio::signal::ctrl_c() => result?,
    }
    Ok(())
}

/// The grant key list as the backend sends it, for tests.
pub fn grant_keys_of(keys: &[(Uuid, VerifyingKey)]) -> GrantKeys {
    GrantKeys {
        keys: keys
            .iter()
            .map(|(key_id, key)| ghostrack_artifact_wire::GrantKey {
                key_id: *key_id,
                public_key: URL_SAFE_NO_PAD.encode(key.as_bytes()),
            })
            .collect(),
    }
}

#[cfg(test)]
mod tests;
