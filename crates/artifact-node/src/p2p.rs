//! The node's libp2p host: with `[ipfs]`, one task serves the
//! indexed artifacts' blocks over Bitswap ([`super::bitswap`]) and provides
//! their roots on the Amino DHT.
//!
//! TCP with noise and yamux, QUIC v1, and DNS for the `/dnsaddr` bootstrap
//! peers; no relay, `AutoNAT`, hole punching, mDNS or WebSocket. The node is
//! a DHT client: it provides its roots and answers no lookups of others,
//! whose number grows with the network and not with what the node serves.
//! Its provider records carry its addresses, so it is found without being in
//! others' routing tables. The `announce` addresses are the swarm's only
//! external addresses. Identify hides the listen addresses, and the node's
//! own provider records carry the `announce` ones, so peers learn no other.
//! Connections are bounded in total, per peer and pending, and the host opens
//! a bounded number a second and has a bounded number unanswered
//! ([`super::dial`]); an idle one closes after a
//! minute. A peer that keeps opening streams, or one the
//! node's own lookups keep using, stays connected longer, so near the cap the
//! host closes the connections open for that long without a Bitswap answer,
//! oldest first.
//!
//! The roots are the catalog's (`entries.ipfs_cid` of the local entries):
//! each is provided at the start, when the indexer writes it, and every
//! 12 hours, at most [`PROVIDES_AT_ONCE`] queries at once, a root indexed
//! since the start before the rest of a round. kad's own republish is off:
//! its store keeps the node's records apart from others', which are
//! bounded and purged when they expire ([`Store`]). The host logs no peer
//! address or peer ID at INFO or above; one line an hour has its counts.
use std::borrow::Cow;
use std::collections::{HashMap, HashSet, VecDeque, hash_map};
use std::net::{Ipv4Addr, Ipv6Addr};
use std::num::{NonZeroU8, NonZeroU32};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context as _, Result, bail};
use libp2p::core::muxing::StreamMuxerBox;
use libp2p::core::transport::{Boxed, timeout::TransportTimeout};
use libp2p::core::upgrade::Version;
use libp2p::futures::StreamExt as _;
use libp2p::identity::Keypair;
use libp2p::kad::store::{MemoryStore, MemoryStoreConfig, RecordStore};
use libp2p::kad::{self, ProviderRecord, QueryId, QueryResult, Record, RecordKey};
use libp2p::multiaddr::{Multiaddr, Protocol};
use libp2p::swarm::{ConnectionId, DialError, ListenError, NetworkBehaviour, SwarmEvent};
use libp2p::{
    PeerId, StreamProtocol, Swarm, Transport as _, connection_limits, dns, identify, noise, ping,
    quic, tcp, yamux,
};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use zeroize::Zeroizing;

use super::Node;
use super::bitswap;
use super::dial::{DIAL_TIMEOUT, Pace, Paced, Plain};

/// The Amino DHT's protocol.
pub const KAD: StreamProtocol = StreamProtocol::new("/ipfs/kad/1.0.0");
/// Provide queries running at once.
///
/// A lookup waits for 20 peers at most: with the table's own refresh, that
/// is fewer dials than get a turn in time ([`super::dial`]).
pub const PROVIDES_AT_ONCE: usize = 2;
/// How often every root is provided again (kad's provider publication
/// interval; records live 48 hours).
const REPUBLISH: Duration = Duration::from_hours(12);
/// How often the DHT's table is refreshed, as Kubo does: each time is a
/// burst of dials.
const REFRESH: Duration = Duration::from_mins(10);
/// How long a failed provide waits before it is tried again.
const PROVIDE_RETRY: Duration = Duration::from_mins(10);
/// How long a connection without streams, or a quiet outbound Bitswap
/// stream, stays open; near the cap, how long a connection without Bitswap
/// answers is kept.
pub const IDLE: Duration = Duration::from_mins(1);
/// The node's side of the DHT: a client, which answers no lookups.
pub const DHT: kad::Mode = kad::Mode::Client;
const HOURLY: Duration = Duration::from_hours(1);
/// How often idle connections are looked for at most, near the cap.
const TRIM_EVERY: Duration = Duration::from_secs(1);
/// How long a peer's connection to the node may take to set up.
const ACCEPT_TIMEOUT: Duration = Duration::from_secs(10);
/// How long the listeners may take to bind.
const BIND_TIMEOUT: Duration = Duration::from_secs(10);
/// Addresses taken from a peer's identify, at most.
const PEER_ADDRESSES: usize = 8;

/// The host's settings, from `[ipfs]`.
pub struct Settings {
    pub keypair: Keypair,
    /// The listen addresses ([`wildcards`]).
    pub listen: Vec<Multiaddr>,
    /// The only addresses announced.
    pub announce: Vec<Multiaddr>,
    pub bootstrap: Vec<(PeerId, Multiaddr)>,
    pub max_connections: u32,
    pub max_sends: usize,
    /// Dials without an answer, at most ([`Pace`]).
    pub max_unanswered: u32,
    /// [`DHT`] (one test runs a server, whose peers hold their DHT streams
    /// open).
    pub dht: kad::Mode,
    /// [`IDLE`] (tests shorten it).
    pub idle: Duration,
    /// Whether peers' addresses must be public to enter the routing table
    /// (tests run on loopback).
    pub public_only: bool,
}

/// The libp2p keypair of the node's Ed25519 secret ([`super::node_key`]).
///
/// # Errors
/// Never for a 32-byte secret.
pub fn keypair(secret: &iroh::SecretKey) -> Result<Keypair> {
    let mut bytes = Zeroizing::new(secret.to_bytes());
    Keypair::ed25519_from_bytes(&mut *bytes).context("the IPFS key")
}

/// TCP and QUIC on every IPv4 and IPv6 address at `port`.
pub fn wildcards(port: u16) -> Vec<Multiaddr> {
    let v4 = Multiaddr::empty().with(Protocol::Ip4(Ipv4Addr::UNSPECIFIED));
    let v6 = Multiaddr::empty().with(Protocol::Ip6(Ipv6Addr::UNSPECIFIED));
    [v4, v6]
        .into_iter()
        .flat_map(|ip| {
            [
                ip.clone().with(Protocol::Tcp(port)),
                ip.with(Protocol::Udp(port)).with(Protocol::QuicV1),
            ]
        })
        .collect()
}

fn public_v4(ip: Ipv4Addr) -> bool {
    let [first, second, ..] = ip.octets();
    let shared = first == 100 && (second & 0xc0) == 64;
    let benchmarking = first == 198 && (second & 0xfe) == 18;
    !(ip.is_private()
        || ip.is_loopback()
        || ip.is_unspecified()
        || ip.is_link_local()
        || ip.is_broadcast()
        || ip.is_multicast()
        || first == 0
        || first >= 240
        || benchmarking
        || shared)
}

fn public_v6(ip: Ipv6Addr) -> bool {
    if let Some(v4) = ip.to_ipv4_mapped() {
        return public_v4(v4);
    }
    !(ip.is_loopback()
        || ip.is_unspecified()
        || ip.is_multicast()
        || ip.is_unique_local()
        || ip.is_unicast_link_local())
}

/// Whether `address` is `/ip4|ip6/<address>/tcp/<port>` or
/// `.../udp/<port>/quic-v1`, with a port, and with a public address when
/// `public_only`.
pub fn dialable(address: &Multiaddr, public_only: bool) -> bool {
    let mut parts = address.iter();
    let ip = match parts.next() {
        Some(Protocol::Ip4(ip)) => !ip.is_unspecified() && (!public_only || public_v4(ip)),
        Some(Protocol::Ip6(ip)) => !ip.is_unspecified() && (!public_only || public_v6(ip)),
        _ => false,
    };
    ip && supported(address)
}

/// Whether `address` is a host's TCP port or a UDP one with QUIC, the host's
/// transports, and nothing more.
pub fn supported(address: &Multiaddr) -> bool {
    let mut parts = address.iter().skip(1);
    match (parts.next(), parts.next(), parts.next()) {
        (Some(Protocol::Tcp(port)), None, None)
        | (Some(Protocol::Udp(port)), Some(Protocol::QuicV1), None) => port != 0,
        _ => false,
    }
}

/// Others' provider keys kept.
const OTHERS_KEYS: usize = 10_000;
/// Providers kept a key.
const OTHERS_PER_KEY: usize = 20;
/// Addresses kept of a provider record; the rest are dropped.
const OTHERS_ADDRESSES: usize = 8;
/// The memory others' provider records take, at most ([`record_cost`]).
const OTHERS_BYTES: usize = 32 << 20;

/// About the memory a provider record takes: the record, its key and its
/// addresses, each with its allocation.
fn record_cost(record: &ProviderRecord) -> usize {
    std::mem::size_of::<ProviderRecord>()
        + record.key.as_ref().len()
        + record
            .addresses
            .iter()
            .map(|address| address.as_ref().len() + std::mem::size_of::<Multiaddr>() + 32)
            .sum::<usize>()
}

/// kad's record store: others' records, which only a DHT server takes, in a
/// bounded [`MemoryStore`], the node's own provider records apart, so
/// others' never crowd them out, and others' provider records in a map
/// bounded by keys, providers a key, addresses a record and bytes
/// ([`Store::purge`] drops the expired ones: kad drops them only when they
/// are asked for). The node's own records carry the `announce` addresses:
/// kad fills in the listen addresses for one without any.
pub struct Store {
    local: PeerId,
    announce: Vec<Multiaddr>,
    own: HashMap<RecordKey, ProviderRecord>,
    others: MemoryStore,
    others_providers: HashMap<RecordKey, Vec<ProviderRecord>>,
    /// Their memory ([`record_cost`]).
    others_bytes: usize,
}

impl Store {
    pub fn new(local: PeerId, announce: Vec<Multiaddr>) -> Self {
        Self {
            local,
            announce,
            own: HashMap::new(),
            others: MemoryStore::with_config(
                local,
                MemoryStoreConfig {
                    max_records: 1024,
                    max_value_bytes: 65 * 1024,
                    ..MemoryStoreConfig::default()
                },
            ),
            others_providers: HashMap::new(),
            others_bytes: 0,
        }
    }

    /// Drop others' provider records expired by `now`.
    pub fn purge(&mut self, now: std::time::Instant) {
        let mut freed = 0;
        self.others_providers.retain(|_, records| {
            records.retain(|record| {
                let expired = record.is_expired(now);
                if expired {
                    freed += record_cost(record);
                }
                !expired
            });
            !records.is_empty()
        });
        self.others_bytes -= freed;
    }

    fn add_others(&mut self, mut record: ProviderRecord) -> kad::store::Result<()> {
        record.addresses.truncate(OTHERS_ADDRESSES);
        let cost = record_cost(&record);
        let keys = self.others_providers.len();
        let records = match self.others_providers.entry(record.key.clone()) {
            hash_map::Entry::Occupied(entry) => entry.into_mut(),
            hash_map::Entry::Vacant(entry) => {
                if keys >= OTHERS_KEYS || self.others_bytes + cost > OTHERS_BYTES {
                    return Err(kad::store::Error::MaxProvidedKeys);
                }
                entry.insert(Vec::new())
            }
        };
        if let Some(existing) = records
            .iter_mut()
            .find(|existing| existing.provider == record.provider)
        {
            let old = record_cost(existing);
            if self.others_bytes - old + cost > OTHERS_BYTES {
                return Err(kad::store::Error::MaxProvidedKeys);
            }
            self.others_bytes = self.others_bytes - old + cost;
            *existing = record;
            return Ok(());
        }
        // Like kad's own store: a full key keeps its providers.
        if records.len() >= OTHERS_PER_KEY {
            return Ok(());
        }
        if self.others_bytes + cost > OTHERS_BYTES {
            if records.is_empty() {
                self.others_providers.remove(&record.key);
            }
            return Err(kad::store::Error::MaxProvidedKeys);
        }
        self.others_bytes += cost;
        records.push(record);
        Ok(())
    }
}

type OwnIter<'a> = std::iter::Map<
    hash_map::Values<'a, RecordKey, ProviderRecord>,
    fn(&'a ProviderRecord) -> Cow<'a, ProviderRecord>,
>;

impl RecordStore for Store {
    type RecordsIter<'a>
        = <MemoryStore as RecordStore>::RecordsIter<'a>
    where
        Self: 'a;
    type ProvidedIter<'a>
        = OwnIter<'a>
    where
        Self: 'a;

    fn get(&self, key: &RecordKey) -> Option<Cow<'_, Record>> {
        self.others.get(key)
    }

    fn put(&mut self, record: Record) -> kad::store::Result<()> {
        self.others.put(record)
    }

    fn remove(&mut self, key: &RecordKey) {
        self.others.remove(key);
    }

    fn records(&self) -> Self::RecordsIter<'_> {
        self.others.records()
    }

    fn add_provider(&mut self, mut record: ProviderRecord) -> kad::store::Result<()> {
        if record.provider == self.local {
            record.addresses.clone_from(&self.announce);
            self.own.insert(record.key.clone(), record);
            return Ok(());
        }
        self.add_others(record)
    }

    fn providers(&self, key: &RecordKey) -> Vec<ProviderRecord> {
        let mut providers = self.others_providers.get(key).cloned().unwrap_or_default();
        providers.extend(self.own.get(key).cloned());
        providers
    }

    fn provided(&self) -> Self::ProvidedIter<'_> {
        self.own.values().map(Cow::Borrowed)
    }

    fn remove_provider(&mut self, key: &RecordKey, provider: &PeerId) {
        if *provider == self.local {
            self.own.remove(key);
            return;
        }
        let hash_map::Entry::Occupied(mut entry) = self.others_providers.entry(key.clone()) else {
            return;
        };
        let records = entry.get_mut();
        if let Some(index) = records
            .iter()
            .position(|record| record.provider == *provider)
        {
            self.others_bytes -= record_cost(&records.remove(index));
        }
        if records.is_empty() {
            entry.remove();
        }
    }
}

#[derive(NetworkBehaviour)]
pub struct Behaviour {
    limits: connection_limits::Behaviour,
    identify: identify::Behaviour,
    ping: ping::Behaviour,
    pub kad: kad::Behaviour<Store>,
    stream: libp2p_stream::Behaviour,
}

/// The DHT key of a root: its multihash (`12 20` and the digest), as the
/// DHT keys providers.
pub fn provider_key(root: &ghostrack_unixfs::Cid) -> RecordKey {
    RecordKey::from(root.to_bytes()[2..].to_vec())
}

/// A running host.
pub struct Host {
    pub peer_id: PeerId,
    /// The addresses it listens on, as bound.
    pub listening: Vec<Multiaddr>,
    task: JoinHandle<()>,
}

impl Host {
    /// Wait for the host to stop.
    pub async fn stopped(self) {
        let _ = self.task.await;
    }
}

/// The host's providing: which roots, and the queries running.
#[derive(Default)]
struct Providing {
    /// The roots provided, by key.
    roots: HashSet<RecordKey>,
    /// Roots indexed since the start, waiting for a query: they go first.
    fresh: VecDeque<RecordKey>,
    /// The rest of a round, retries too, waiting in order.
    pending: VecDeque<RecordKey>,
    /// The keys waiting in either: a key is started once, whichever queue
    /// it comes out of first.
    queued: HashSet<RecordKey>,
    running: HashMap<QueryId, RecordKey>,
    /// Failed ones, provided again after [`PROVIDE_RETRY`].
    failed: HashSet<RecordKey>,
    /// Whether the catalog was read once: roots found later are new.
    started: bool,
    /// Whether the DHT has peers to provide to.
    ready: bool,
    failures: u64,
}

impl Providing {
    /// Queue a key for a query, a fresh one before the round.
    fn queue(&mut self, key: RecordKey, fresh: bool) {
        let new = self.queued.insert(key.clone());
        if fresh {
            self.fresh.push_back(key);
        } else if new {
            self.pending.push_back(key);
        }
    }

    /// Match the roots to the catalog's: new ones are queued (after the
    /// first read, before the round), gone ones stopped.
    fn refresh(&mut self, kad: &mut kad::Behaviour<Store>, roots: &[Vec<u8>]) {
        let fresh = std::mem::replace(&mut self.started, true);
        let now: HashSet<RecordKey> = roots
            .iter()
            .filter_map(|bytes| ghostrack_unixfs::Cid::from_bytes(bytes))
            .map(|root| provider_key(&root))
            .collect();
        for gone in self.roots.difference(&now).cloned().collect::<Vec<_>>() {
            self.roots.remove(&gone);
            self.failed.remove(&gone);
            // Only the republish stops: records expire on their own.
            kad.stop_providing(&gone);
        }
        for key in now {
            if self.roots.insert(key.clone()) {
                self.queue(key, fresh);
            }
        }
    }

    /// Start queries up to [`PROVIDES_AT_ONCE`], fresh roots first; a root
    /// gone meanwhile is skipped.
    fn pump(&mut self, kad: &mut kad::Behaviour<Store>) {
        while self.ready && self.running.len() < PROVIDES_AT_ONCE {
            let Some(key) = self.fresh.pop_front().or_else(|| self.pending.pop_front()) else {
                return;
            };
            if !self.queued.remove(&key) || !self.roots.contains(&key) {
                continue;
            }
            match kad.start_providing(key.clone()) {
                Ok(query) => {
                    self.running.insert(query, key);
                }
                Err(error) => {
                    tracing::debug!(%error, "a root could not be provided");
                    self.failures += 1;
                    self.failed.insert(key);
                }
            }
        }
    }

    /// A provide query ended: reached peers count as done.
    fn ended(&mut self, query: QueryId, reached: bool) {
        if let Some(key) = self.running.remove(&query)
            && !reached
        {
            self.failures += 1;
            if self.roots.contains(&key) {
                self.failed.insert(key);
            }
        }
    }
}

/// TCP with noise and yamux, and QUIC, whose dials take turns; names are
/// resolved before, so each address behind one is a dial.
fn transport(
    keypair: &Keypair,
    pace: &Arc<Pace>,
    public_only: bool,
) -> Result<Boxed<(PeerId, StreamMuxerBox)>> {
    let tcp = tcp::tokio::Transport::new(tcp::Config::default().nodelay(true))
        .upgrade(Version::V1Lazy)
        .authenticate(noise::Config::new(keypair).context("the IPFS host's noise key")?)
        .multiplex(yamux::Config::default())
        .map(|(peer, connection), _| (peer, StreamMuxerBox::new(connection)));
    let quic = quic::tokio::Transport::new(quic::Config::new(keypair))
        .map(|(peer, connection), _| (peer, StreamMuxerBox::new(connection)));
    let both = tcp.or_transport(quic).map(|either, _| either.into_inner());
    let named =
        dns::tokio::Transport::system(Paced::new(both.boxed(), Arc::clone(pace), public_only))
            .context("the IPFS host's DNS resolver")?;
    Ok(TransportTimeout::with_ingoing_timeout(Plain(named), ACCEPT_TIMEOUT).boxed())
}

/// The swarm, not listening yet.
fn swarm(settings: &Settings, pace: &Arc<Pace>) -> Result<Swarm<Behaviour>> {
    let peer_id = settings.keypair.public().to_peer_id();
    let announce = settings.announce.clone();
    let transport = transport(&settings.keypair, pace, settings.public_only)?;
    let swarm = libp2p::SwarmBuilder::with_existing_identity(settings.keypair.clone())
        .with_tokio()
        .with_other_transport(|_| transport)
        .context("the IPFS host's transport")?
        .with_behaviour(|key| {
            let mut config = kad::Config::new(KAD);
            config.set_provider_publication_interval(None);
            config.set_periodic_bootstrap_interval(Some(REFRESH));
            let mut kad =
                kad::Behaviour::with_config(peer_id, Store::new(peer_id, announce.clone()), config);
            kad.set_mode(Some(settings.dht));
            Behaviour {
                limits: connection_limits::Behaviour::new(
                    connection_limits::ConnectionLimits::default()
                        .with_max_established(Some(settings.max_connections))
                        .with_max_established_per_peer(Some(2))
                        .with_max_pending_incoming(Some(64)),
                ),
                identify: identify::Behaviour::new(
                    identify::Config::new("ipfs/0.1.0".to_owned(), key.public())
                        .with_agent_version(format!(
                            "ghostrack-artifact-node/{}",
                            env!("CARGO_PKG_VERSION")
                        ))
                        .with_hide_listen_addrs(true),
                ),
                ping: ping::Behaviour::new(ping::Config::new()),
                kad,
                stream: libp2p_stream::Behaviour::new(),
            }
        })
        .context("the IPFS host's behaviour")?
        .with_swarm_config(|config| {
            config
                .with_idle_connection_timeout(settings.idle)
                // A peer's TCP and QUIC addresses are one machine's: the
                // second is dialed when the first fails.
                .with_dial_concurrency_factor(NonZeroU8::MIN)
        })
        .with_connection_timeout(DIAL_TIMEOUT)
        .build();
    Ok(swarm)
}

/// Start the host: bind its listeners (a TCP or QUIC IPv4 listener that
/// does not bind fails the start; an IPv6 one is a warning), dial the
/// bootstrap peers, serve Bitswap, and provide the roots until `stopped`.
/// The node's heartbeat carries the peer ID from here on.
///
/// # Errors
/// The swarm cannot be built, or an IPv4 listener does not bind.
pub async fn start(
    node: Arc<Node>,
    settings: Settings,
    mut stopped: watch::Receiver<bool>,
) -> Result<Host> {
    let pace = Arc::new(Pace::new(settings.max_unanswered));
    let mut swarm = swarm(&settings, &pace)?;
    let peer_id = *swarm.local_peer_id();
    for address in &settings.announce {
        swarm.add_external_address(address.clone());
    }
    let listening = listen(&mut swarm, &settings.listen).await?;
    let server = bitswap::Server::start(
        Arc::clone(&node),
        swarm.behaviour().stream.new_control(),
        settings.max_sends,
        settings.idle,
    )?;
    for (peer, address) in &settings.bootstrap {
        swarm.behaviour_mut().kad.add_address(peer, address.clone());
        if let Err(error) = swarm.dial(address.clone().with(Protocol::P2p(*peer))) {
            tracing::debug!(%error, "a bootstrap peer could not be dialed");
        }
    }
    let _ = node.ipfs_peer_id.set(peer_id.to_base58());
    let public_only = settings.public_only;
    let task = tokio::spawn(async move {
        let mut host = Running {
            node,
            swarm,
            server,
            providing: Providing::default(),
            bootstrapped: false,
            public_only,
            pace,
            connections: Connections {
                max: settings.max_connections as usize,
                idle: settings.idle,
                ..Connections::default()
            },
        };
        host.run(&mut stopped).await;
    });
    Ok(Host {
        peer_id,
        listening,
        task,
    })
}

/// Bind the listeners and wait for each to report an address.
async fn listen(swarm: &mut Swarm<Behaviour>, addresses: &[Multiaddr]) -> Result<Vec<Multiaddr>> {
    let ipv6 = |address: &Multiaddr| matches!(address.iter().next(), Some(Protocol::Ip6(_)));
    let mut waiting = HashMap::new();
    for address in addresses {
        match swarm.listen_on(address.clone()) {
            Ok(id) => {
                waiting.insert(id, address.clone());
            }
            Err(error) if ipv6(address) => {
                tracing::warn!(%address, %error, "the IPFS host does not listen on IPv6");
            }
            Err(error) => bail!("the IPFS host cannot listen on {address}: {error}"),
        }
    }
    let mut listening = Vec::new();
    let deadline = tokio::time::Instant::now() + BIND_TIMEOUT;
    while !waiting.is_empty() {
        let event = tokio::time::timeout_at(deadline, swarm.select_next_some())
            .await
            .context("the IPFS host's listeners did not start")?;
        match event {
            SwarmEvent::NewListenAddr {
                listener_id,
                address,
            } => {
                listening.push(address);
                waiting.remove(&listener_id);
            }
            SwarmEvent::ListenerClosed {
                listener_id,
                reason,
                ..
            } => {
                let Some(address) = waiting.remove(&listener_id) else {
                    continue;
                };
                let error = reason
                    .err()
                    .map_or_else(String::new, |error| error.to_string());
                if ipv6(&address) {
                    tracing::warn!(%address, %error, "the IPFS host does not listen on IPv6");
                } else {
                    bail!("the IPFS host cannot listen on {address}: {error}");
                }
            }
            _ => {}
        }
    }
    Ok(listening)
}

struct Running {
    node: Arc<Node>,
    swarm: Swarm<Behaviour>,
    server: bitswap::Server,
    providing: Providing,
    bootstrapped: bool,
    public_only: bool,
    pace: Arc<Pace>,
    connections: Connections,
}

/// The established connections, for closing idle ones near the cap.
#[derive(Default)]
struct Connections {
    /// Each one's peer and when it opened.
    open: HashMap<ConnectionId, (PeerId, tokio::time::Instant)>,
    /// Those being closed.
    closing: HashSet<ConnectionId>,
    max: usize,
    idle: Duration,
    /// When idle ones were last looked for.
    trimmed_at: Option<tokio::time::Instant>,
    /// Connections closed as idle, since the hourly line.
    trimmed: u64,
    /// Peers' connections refused at a cap, since the hourly line.
    refused: u64,
}

impl Connections {
    /// The idle connections to close: when the open ones (not being
    /// closed) reach seven eighths of the cap, those open for [`IDLE`]
    /// whose peer is not `busy`, oldest first, down to three quarters.
    fn idle(&mut self, busy: impl Fn(&PeerId) -> bool) -> Vec<ConnectionId> {
        let now = tokio::time::Instant::now();
        let open = self.open.len().saturating_sub(self.closing.len());
        if open < self.max * 7 / 8
            || self
                .trimmed_at
                .is_some_and(|at| now.duration_since(at) < TRIM_EVERY)
        {
            return Vec::new();
        }
        self.trimmed_at = Some(now);
        let mut idle: Vec<(tokio::time::Instant, ConnectionId)> = self
            .open
            .iter()
            .filter(|(id, (peer, opened))| {
                !self.closing.contains(id)
                    && now.duration_since(*opened) >= self.idle
                    && !busy(peer)
            })
            .map(|(id, (_, opened))| (*opened, *id))
            .collect();
        idle.sort_unstable();
        idle.into_iter()
            .take(open.saturating_sub(self.max * 3 / 4))
            .map(|(_, id)| id)
            .collect()
    }
}

impl Running {
    async fn run(&mut self, stopped: &mut watch::Receiver<bool>) {
        let mut republish = tokio::time::interval(REPUBLISH);
        let mut retry = tokio::time::interval(PROVIDE_RETRY);
        let mut hourly = tokio::time::interval(HOURLY);
        retry.tick().await;
        hourly.tick().await;
        republish.tick().await;
        self.refresh();
        loop {
            tokio::select! {
                event = self.swarm.select_next_some() => self.event(event),
                () = self.node.provide_wake.notified() => self.refresh(),
                _ = republish.tick() => {
                    // Every root again, the catalog read first.
                    self.refresh();
                    for key in self.providing.roots.clone() {
                        self.providing.queue(key, false);
                    }
                }
                _ = retry.tick() => {
                    for key in std::mem::take(&mut self.providing.failed) {
                        self.providing.queue(key, false);
                    }
                }
                _ = hourly.tick() => {
                    self.swarm
                        .behaviour_mut()
                        .kad
                        .store_mut()
                        .purge(std::time::Instant::now());
                    self.log_hour();
                }
                () = super::queue::until(stopped) => return,
            }
            self.providing.pump(&mut self.swarm.behaviour_mut().kad);
        }
    }

    /// Read the catalog's roots.
    fn refresh(&mut self) {
        match self.node.local.catalog.ipfs_roots() {
            Ok(roots) => self
                .providing
                .refresh(&mut self.swarm.behaviour_mut().kad, &roots),
            Err(error) => self.node.warn_hourly(
                "ipfs_roots",
                &format!("the IPFS roots could not be read: {error:#}"),
            ),
        }
    }

    fn log_hour(&mut self) {
        let (blocks, bytes, haves, dont_haves) = self.server.counters().take();
        let (dials, dials_late) = self.pace.take();
        tracing::info!(
            peers = self.swarm.connected_peers().count(),
            blocks,
            bytes,
            haves,
            dont_haves,
            roots = self.providing.roots.len(),
            provide_failures = self.providing.failures,
            idle_closed = std::mem::take(&mut self.connections.trimmed),
            refused = std::mem::take(&mut self.connections.refused),
            dials,
            dials_late,
            "IPFS host, the last hour"
        );
    }

    /// Near the cap, close the idle connections ([`Connections::idle`]).
    fn trim(&mut self) {
        let server = &self.server;
        for id in self.connections.idle(|peer| server.busy(peer)) {
            if self.swarm.close_connection(id) {
                self.connections.closing.insert(id);
                self.connections.trimmed += 1;
            }
        }
    }

    fn event(&mut self, event: SwarmEvent<BehaviourEvent>) {
        match event {
            SwarmEvent::ConnectionEstablished {
                peer_id,
                connection_id,
                num_established,
                ..
            } => {
                self.connections
                    .open
                    .insert(connection_id, (peer_id, tokio::time::Instant::now()));
                self.trim();
                if num_established == NonZeroU32::MIN {
                    self.server.connected(peer_id);
                }
                if !self.bootstrapped {
                    self.bootstrapped = true;
                    if self.swarm.behaviour_mut().kad.bootstrap().is_err() {
                        tracing::debug!("no DHT peer to bootstrap with yet");
                    }
                }
            }
            SwarmEvent::ConnectionClosed {
                peer_id,
                connection_id,
                num_established,
                ..
            } => {
                self.connections.open.remove(&connection_id);
                self.connections.closing.remove(&connection_id);
                if num_established == 0 {
                    self.server.gone(&peer_id);
                }
            }
            // At the cap: room is made for the next.
            SwarmEvent::IncomingConnectionError {
                error: ListenError::Denied { .. },
                ..
            } => {
                self.connections.refused += 1;
                self.trim();
            }
            SwarmEvent::OutgoingConnectionError {
                error: DialError::Denied { .. },
                ..
            } => self.trim(),
            SwarmEvent::Behaviour(BehaviourEvent::Identify(identify::Event::Received {
                peer_id,
                info,
                ..
            })) => {
                // Only DHT servers enter the routing table.
                if info.protocols.contains(&KAD) {
                    for address in info
                        .listen_addrs
                        .into_iter()
                        .filter(|address| dialable(address, self.public_only))
                        .take(PEER_ADDRESSES)
                    {
                        self.swarm
                            .behaviour_mut()
                            .kad
                            .add_address(&peer_id, address);
                    }
                }
            }
            SwarmEvent::Behaviour(BehaviourEvent::Kad(event)) => self.kad_event(event),
            _ => {}
        }
    }

    fn kad_event(&mut self, event: kad::Event) {
        match event {
            kad::Event::RoutingUpdated { .. } => {
                if !self.providing.ready {
                    self.providing.ready = true;
                    self.refresh();
                }
            }
            kad::Event::OutboundQueryProgressed {
                id, result, stats, ..
            } => match result {
                QueryResult::StartProviding(result) => {
                    self.providing
                        .ended(id, result.is_ok() && stats.num_successes() > 0);
                }
                QueryResult::Bootstrap(Ok(_)) => {
                    if !self.providing.ready {
                        self.providing.ready = true;
                        self.refresh();
                    }
                }
                QueryResult::Bootstrap(Err(error)) => {
                    tracing::debug!(%error, "a DHT bootstrap failed");
                }
                _ => {}
            },
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn root(seed: &[u8]) -> Vec<u8> {
        ghostrack_unixfs::leaf_cid(seed).to_bytes().to_vec()
    }

    fn key(root: &[u8]) -> RecordKey {
        provider_key(&ghostrack_unixfs::Cid::from_bytes(root).unwrap())
    }

    #[tokio::test]
    async fn a_root_indexed_since_the_start_goes_before_the_rest_of_a_round() {
        let local = PeerId::random();
        let mut kad = kad::Behaviour::with_config(
            local,
            Store::new(local, Vec::new()),
            kad::Config::new(KAD),
        );
        let mut providing = Providing::default();
        // The start: 20 roots, a round.
        let mut roots: Vec<Vec<u8>> = (0..20_u8).map(|n| root(&[n])).collect();
        providing.refresh(&mut kad, &roots);
        providing.ready = true;
        providing.pump(&mut kad);
        assert_eq!(providing.running.len(), PROVIDES_AT_ONCE);
        // A republish and a retry queue more of the round.
        providing.queue(key(&roots[0]), false);
        // A root indexed now: it goes next, before the 18 left and the
        // queued republish.
        let new = root(b"new");
        roots.push(new.clone());
        providing.refresh(&mut kad, &roots);
        let mut provided = HashSet::new();
        let mut end_one = |providing: &mut Providing, kad: &mut kad::Behaviour<Store>| {
            let done = *providing.running.keys().next().unwrap();
            provided.insert(providing.running[&done].clone());
            providing.ended(done, true);
            providing.pump(kad);
        };
        end_one(&mut providing, &mut kad);
        assert!(
            providing
                .running
                .values()
                .any(|running| *running == key(&new))
        );
        // The round goes on after it, every root provided.
        while !providing.running.is_empty() {
            end_one(&mut providing, &mut kad);
        }
        assert_eq!(provided.len(), 21);
        assert!(providing.fresh.is_empty() && providing.pending.is_empty());
        assert!(providing.queued.is_empty());
    }

    #[tokio::test]
    async fn dials_take_turns_and_a_peer_s_addresses_go_one_by_one() {
        let pace = Arc::new(Pace::new(1000));
        let settings = Settings {
            keypair: Keypair::generate_ed25519(),
            listen: Vec::new(),
            announce: Vec::new(),
            bootstrap: Vec::new(),
            max_connections: 64,
            max_sends: 1,
            max_unanswered: 1000,
            dht: DHT,
            idle: IDLE,
            public_only: false,
        };
        let mut swarm = swarm(&settings, &pace).unwrap();
        let mut listeners = Vec::new();
        let mut addresses: Vec<Multiaddr> = Vec::new();
        for _ in 0..6 {
            let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
                .await
                .unwrap();
            let port = listener.local_addr().unwrap().port();
            addresses.push(format!("/ip4/127.0.0.1/tcp/{port}").parse().unwrap());
            listeners.push(listener);
        }
        // Listeners that say nothing: the dials to the first five start
        // apart, and that to the last, a second address, does not start
        // while the fifth's is open.
        for (n, address) in addresses.iter().take(5).enumerate() {
            let mut one = vec![address.clone()];
            if n == 4 {
                one.push(addresses[5].clone());
            }
            let dial = libp2p::swarm::dial_opts::DialOpts::peer_id(PeerId::random())
                .addresses(one)
                .build();
            swarm.dial(dial).unwrap();
        }
        let begin = std::time::Instant::now();
        let accepted = async {
            let mut held = Vec::new();
            for listener in &listeners[..5] {
                held.push(listener.accept().await.unwrap());
            }
            let took = begin.elapsed();
            let second = tokio::time::timeout(Duration::from_secs(1), listeners[5].accept()).await;
            (took, second.is_err(), held.len())
        };
        let (took, alone, held) = tokio::select! {
            done = accepted => done,
            () = async { loop { swarm.select_next_some().await; } } => unreachable!(),
        };
        assert_eq!(held, 5);
        assert!(took >= Duration::from_millis(120), "{took:?}");
        assert!(alone);
        assert_eq!(pace.take(), (5, 0));
    }

    fn record(key: RecordKey, addresses: usize, expires: std::time::Instant) -> ProviderRecord {
        ProviderRecord {
            key,
            provider: PeerId::random(),
            expires: Some(expires),
            addresses: (0..addresses)
                .map(|n| {
                    format!("/ip4/203.0.113.{}/tcp/{}", n % 250, 4000 + n)
                        .parse()
                        .unwrap()
                })
                .collect(),
        }
    }

    #[test]
    fn others_provider_records_are_bounded_in_bytes_and_purged_once_expired() {
        let local = PeerId::random();
        let mut store = Store::new(local, Vec::new());
        let now = std::time::Instant::now();
        let later = now + Duration::from_hours(48);
        // A record with 100 addresses keeps 8.
        let first = RecordKey::new(&[1_u8; 34]);
        store
            .add_provider(record(first.clone(), 100, later))
            .unwrap();
        assert_eq!(store.providers(&first)[0].addresses.len(), OTHERS_ADDRESSES);
        // Records of long keys fill the bytes, and then new keys are
        // refused before 10,000 of them.
        let mut stored = 1;
        let refused = loop {
            let mut long = vec![0_u8; 15 << 10];
            long[..4].copy_from_slice(&u32::try_from(stored).unwrap().to_be_bytes());
            match store.add_provider(record(RecordKey::new(&long), 8, later)) {
                Ok(()) => stored += 1,
                Err(error) => break error,
            }
        };
        assert!(matches!(refused, kad::store::Error::MaxProvidedKeys));
        assert!(stored < OTHERS_KEYS, "{stored}");
        assert!(store.others_bytes <= OTHERS_BYTES);
        // Another provider of a full key is ignored, as kad's store does.
        for _ in 0..OTHERS_PER_KEY + 5 {
            let _ = store.add_provider(record(first.clone(), 1, later));
        }
        assert!(store.providers(&first).len() <= OTHERS_PER_KEY);
        // The node's own records are apart and never refused.
        let own = RecordKey::new(&[2_u8; 34]);
        store
            .add_provider(ProviderRecord {
                key: own.clone(),
                provider: local,
                expires: None,
                addresses: Vec::new(),
            })
            .unwrap();
        assert_eq!(store.provided().count(), 1);
        // Expired, others' records go, and their bytes with them.
        store.purge(later + Duration::from_secs(1));
        assert!(store.providers(&first).is_empty());
        assert_eq!(store.others_bytes, 0);
        assert!(store.others_providers.is_empty());
        assert_eq!(store.providers(&own).len(), 1);
        // A removed provider gives its bytes back.
        store.add_provider(record(first.clone(), 3, later)).unwrap();
        let provider = store.providers(&first)[0].provider;
        store.remove_provider(&first, &provider);
        assert_eq!(store.others_bytes, 0);
        assert!(store.others_providers.is_empty());
    }
}
