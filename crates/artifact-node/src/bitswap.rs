//! The node's Bitswap server: it answers wants for the blocks
//! of its indexed artifacts ([`super::ipfs`]) and never asks for any.
//!
//! The protocols are `/ipfs/bitswap/1.2.0` and `/ipfs/bitswap/1.1.0`, one
//! message (boxo `bitswap/message/pb/message.proto`), each framed by its
//! length as an unsigned varint and at most 4 MiB. A peer's inbound streams
//! are read to their end, message by message, as boxo's `handleNewStream`
//! does. Answers go on one outbound stream per peer that the server opens
//! and keeps while it works: boxo's server opens a stream per message
//! (`SendMessage`), and its readers read any stream to its end, so one
//! stream carries them as well.
//!
//! Per peer the server keeps the wantlist (at most [`MAX_WANTS`] entries),
//! answers the highest priority first, and one block a message. A want-have
//! of a block it has is answered `HAVE`, a want-block with the block, and
//! either with `DONT_HAVE` only when the peer asked for it. Peers take turns
//! for the `max_sends` reads at once (a fair semaphore). A block is read
//! under the entry's reader ([`super::local::Local::read`]), so it is not
//! evicted mid-read, and one of the readers' permits, and its sha2-256 is
//! checked against its CID before it is sent; the reader, the permit and
//! the send slot are given back before the block is written, so a peer that
//! reads slowly holds nothing of the others'. Presence answers queue up to
//! [`MAX_QUEUED`] bytes a peer; beyond, its inbound reads wait and the
//! presences of the message being read are dropped.
//!
//! Memory is bounded across peers: a message's length is taken from
//! [`READ_BUDGET`] before its body is read, and the body must arrive within
//! [`transfer_timeout`]; a write gets as long. Bitswap streams keep no
//! connection open on their own: an inbound one does not count for the
//! connection's keep-alive, and the outbound one closes once it has been
//! quiet for the idle time, so a connection without answers to send idles
//! out ([`super::p2p`]).
use std::borrow::Cow;
use std::collections::{HashMap, HashSet, VecDeque};
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use ghostrack_unixfs::Cid;
use iroh_blobs::Hash;
use libp2p::futures::{
    AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, StreamExt as _,
};
use libp2p::{PeerId, Stream, StreamProtocol};
use sha2::{Digest as _, Sha256};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::Node;

/// The protocols served, newest first.
pub const PROTOCOLS: [StreamProtocol; 2] = [
    StreamProtocol::new("/ipfs/bitswap/1.2.0"),
    StreamProtocol::new("/ipfs/bitswap/1.1.0"),
];
/// The largest message read or written (the spec's 4 MiB).
pub const MAX_MESSAGE: usize = 4 << 20;
/// Inbound message bytes held at once across all peers: each message's
/// length is taken from it before its body is read.
pub const READ_BUDGET: usize = 64 << 20;
/// A peer's wantlist entries; more are dropped.
pub const MAX_WANTS: usize = 1024;
/// Presence answers queued for a peer, in bytes of memory (each counts its
/// CID and [`PRESENCE_OVERHEAD`]); beyond, its reads wait and new ones are
/// dropped.
pub const MAX_QUEUED: usize = 2 << 20;
/// About the memory a queued presence takes besides its CID: its slot in
/// the queue, with the queue's spare room, and the CID's allocation.
const PRESENCE_OVERHEAD: usize = 2 * std::mem::size_of::<Answer>() + 16;
/// A peer's inbound streams read at once; more are closed.
const MAX_INBOUND: usize = 4;
/// The longest CID kept from an entry that does not parse, to answer
/// `DONT_HAVE` with: longer ones are ignored.
const MAX_CID_BYTES: usize = 128;
/// Presences in one message.
const PRESENCES_A_MESSAGE: usize = 1024;
/// How long closing a quiet outbound stream may take.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(5);

/// How long reading a message's body, or opening the outbound stream and
/// writing a message, may take: boxo's `sendTimeout`, 2 seconds and the
/// message at 100 kbit/s, at least 10 seconds and at most 2 minutes. A
/// 1 MiB leaf gets 86 seconds.
pub fn transfer_timeout(len: usize) -> Duration {
    const LATENCY: Duration = Duration::from_secs(2);
    const MIN_RATE: u64 = 100_000 / 8;
    let at_rate = Duration::from_millis(len as u64 * 1000 / MIN_RATE);
    (LATENCY + at_rate).clamp(Duration::from_secs(10), Duration::from_mins(2))
}

// The wire format.

/// A malformed message.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum ProtoError {
    #[error("a varint is malformed")]
    Varint,
    #[error("a field runs past its message")]
    Truncated,
    #[error("a field has wire type {0}, which cannot be skipped")]
    WireType(u64),
}

/// A wantlist entry as sent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry<'a> {
    /// The block's CID, binary.
    pub block: &'a [u8],
    pub priority: i32,
    pub cancel: bool,
    /// `wantType` Have (1); Block (0) otherwise.
    pub want_have: bool,
    pub send_dont_have: bool,
}

/// An answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Answer {
    Block { cid: Cid, data: Vec<u8> },
    Have(Vec<u8>),
    DontHave(Vec<u8>),
}

fn varint(bytes: &[u8], at: &mut usize) -> Result<u64, ProtoError> {
    let mut value = 0_u64;
    for shift in 0..10 {
        let byte = *bytes.get(*at).ok_or(ProtoError::Truncated)?;
        *at += 1;
        if shift == 9 && byte > 1 {
            return Err(ProtoError::Varint);
        }
        value |= u64::from(byte & 0x7f) << (shift * 7);
        if byte & 0x80 == 0 {
            return Ok(value);
        }
    }
    Err(ProtoError::Varint)
}

/// A field: its number, and its value (varint) or bytes (length-delimited).
enum Field<'a> {
    Varint(u64, u64),
    Bytes(u64, &'a [u8]),
    Other,
}

/// The fields of a message, each checked to lie inside it.
fn fields(bytes: &[u8]) -> impl Iterator<Item = Result<Field<'_>, ProtoError>> {
    let mut at = 0;
    let mut failed = false;
    std::iter::from_fn(move || {
        if failed || at >= bytes.len() {
            return None;
        }
        let field = (|| {
            let key = varint(bytes, &mut at)?;
            let number = key >> 3;
            Ok(match key & 7 {
                0 => Field::Varint(number, varint(bytes, &mut at)?),
                1 | 5 => {
                    let len = if key & 7 == 1 { 8 } else { 4 };
                    if bytes.len() - at < len {
                        return Err(ProtoError::Truncated);
                    }
                    at += len;
                    Field::Other
                }
                2 => {
                    let len = varint(bytes, &mut at)?;
                    let len = usize::try_from(len).map_err(|_| ProtoError::Truncated)?;
                    if bytes.len() - at < len {
                        return Err(ProtoError::Truncated);
                    }
                    let value = &bytes[at..at + len];
                    at += len;
                    Field::Bytes(number, value)
                }
                other => return Err(ProtoError::WireType(other)),
            })
        })();
        failed = field.is_err();
        Some(field)
    })
}

fn entry(bytes: &[u8]) -> Result<Entry<'_>, ProtoError> {
    let mut entry = Entry {
        block: &[],
        priority: 0,
        cancel: false,
        want_have: false,
        send_dont_have: false,
    };
    for field in fields(bytes) {
        match field? {
            Field::Bytes(1, block) => entry.block = block,
            // int32: a negative one is sent as ten bytes.
            #[allow(clippy::cast_possible_truncation)]
            Field::Varint(2, priority) => entry.priority = priority as i32,
            Field::Varint(3, cancel) => entry.cancel = cancel != 0,
            Field::Varint(4, kind) => entry.want_have = kind == 1,
            Field::Varint(5, send) => entry.send_dont_have = send != 0,
            _ => {}
        }
    }
    Ok(entry)
}

/// A checked message's wantlist.
pub struct Wantlist<'a> {
    message: &'a [u8],
    /// Whether it replaces the peer's wantlist.
    pub full: bool,
}

impl<'a> Wantlist<'a> {
    /// Its entries in order, read from the message as they are taken.
    pub fn entries(&self) -> impl Iterator<Item = Entry<'a>> + use<'a> {
        fields(self.message)
            .filter_map(|field| match field {
                Ok(Field::Bytes(1, list)) => Some(list),
                _ => None,
            })
            .flat_map(|list| {
                fields(list).filter_map(|field| match field {
                    Ok(Field::Bytes(1, bytes)) => entry(bytes).ok(),
                    _ => None,
                })
            })
    }
}

/// A message's wantlist, the whole message checked first, so a malformed
/// one changes nothing. Any other field is skipped.
///
/// # Errors
/// A malformed message.
pub fn decode(message: &[u8]) -> Result<Wantlist<'_>, ProtoError> {
    let mut full = false;
    for field in fields(message) {
        if let Field::Bytes(1, list) = field? {
            for field in fields(list) {
                match field? {
                    Field::Bytes(1, bytes) => {
                        entry(bytes)?;
                    }
                    Field::Varint(2, value) => full = value != 0,
                    _ => {}
                }
            }
        }
    }
    Ok(Wantlist { message, full })
}

fn put_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        #[allow(clippy::cast_possible_truncation)]
        out.push(value as u8 | 0x80);
        value >>= 7;
    }
    #[allow(clippy::cast_possible_truncation)]
    out.push(value as u8);
}

fn put_bytes(out: &mut Vec<u8>, key: u8, bytes: &[u8]) {
    out.push(key);
    put_varint(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
}

/// The message carrying `answers`, in parts: blocks in `payload` (field 3)
/// with their CID's prefix, presences in `blockPresences` (field 4). Each
/// block's data is a part of its own, borrowed, so a block is never copied.
fn message_parts(answers: &[Answer]) -> Vec<Cow<'_, [u8]>> {
    let mut parts = Vec::new();
    let mut head = Vec::new();
    for answer in answers {
        match answer {
            Answer::Block { cid, data } => {
                let mut inner = Vec::new();
                put_bytes(&mut inner, 0x0a, &cid.to_bytes()[..4]);
                inner.push(0x12);
                put_varint(&mut inner, data.len() as u64);
                head.push(0x1a);
                put_varint(&mut head, (inner.len() + data.len()) as u64);
                head.extend_from_slice(&inner);
                parts.push(Cow::Owned(std::mem::take(&mut head)));
                parts.push(Cow::Borrowed(data.as_slice()));
            }
            Answer::Have(block) | Answer::DontHave(block) => {
                let mut inner = Vec::new();
                put_bytes(&mut inner, 0x0a, block);
                inner.push(0x10);
                inner.push(u8::from(matches!(answer, Answer::DontHave(_))));
                put_bytes(&mut head, 0x22, &inner);
            }
        }
    }
    if !head.is_empty() {
        parts.push(Cow::Owned(head));
    }
    parts
}

/// The message carrying `answers` ([`message_parts`]), in one piece.
pub fn encode(answers: &[Answer]) -> Vec<u8> {
    message_parts(answers).concat()
}

/// The answers of a message as a client reads them: each block's CID made
/// from its prefix's codec and its bytes, so a block always matches the
/// CID it is returned under. A block of another prefix is skipped.
///
/// # Errors
/// A malformed message.
pub fn decode_answers(message: &[u8]) -> Result<Vec<Answer>, ProtoError> {
    let mut answers = Vec::new();
    for field in fields(message) {
        match field? {
            Field::Bytes(3, block) => {
                let (mut prefix, mut data): (&[u8], &[u8]) = (&[], &[]);
                for field in fields(block) {
                    match field? {
                        Field::Bytes(1, bytes) => prefix = bytes,
                        Field::Bytes(2, bytes) => data = bytes,
                        _ => {}
                    }
                }
                let cid = match prefix {
                    [0x01, 0x55, 0x12, 0x20] => Cid::raw(data),
                    [0x01, 0x70, 0x12, 0x20] => Cid::dag_pb(data),
                    _ => continue,
                };
                answers.push(Answer::Block {
                    cid,
                    data: data.to_vec(),
                });
            }
            Field::Bytes(4, presence) => {
                let (mut cid, mut dont_have): (&[u8], bool) = (&[], false);
                for field in fields(presence) {
                    match field? {
                        Field::Bytes(1, bytes) => cid = bytes,
                        Field::Varint(2, kind) => dont_have = kind == 1,
                        _ => {}
                    }
                }
                answers.push(if dont_have {
                    Answer::DontHave(cid.to_vec())
                } else {
                    Answer::Have(cid.to_vec())
                });
            }
            _ => {}
        }
    }
    Ok(answers)
}

/// The length of a stream's next message, or none at its end. It is
/// checked against [`MAX_MESSAGE`] byte by byte.
///
/// # Errors
/// A read failure, or a malformed or too large length.
async fn read_length(stream: &mut (impl AsyncRead + Unpin)) -> io::Result<Option<usize>> {
    let mut len = 0_u64;
    for index in 0..10 {
        let mut byte = [0_u8];
        if stream.read(&mut byte).await? == 0 {
            if index == 0 {
                return Ok(None);
            }
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        len |= u64::from(byte[0] & 0x7f) << (index * 7);
        if len > MAX_MESSAGE as u64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "a Bitswap message over 4 MiB",
            ));
        }
        if byte[0] & 0x80 == 0 {
            // At most MAX_MESSAGE.
            #[allow(clippy::cast_possible_truncation)]
            return Ok(Some(len as usize));
        }
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        "a malformed length",
    ))
}

async fn read_body(stream: &mut (impl AsyncRead + Unpin), len: usize) -> io::Result<Vec<u8>> {
    let mut message = vec![0; len];
    stream.read_exact(&mut message).await?;
    Ok(message)
}

/// The next message of a stream, or none at its end; its length is checked
/// before anything else is read. A client's read: the server reads under
/// its budget ([`read_budgeted`]).
///
/// # Errors
/// A read failure, a malformed or too large length, or a short message.
pub async fn read_message(stream: &mut (impl AsyncRead + Unpin)) -> io::Result<Option<Vec<u8>>> {
    match read_length(stream).await? {
        Some(len) => read_body(stream, len).await.map(Some),
        None => Ok(None),
    }
}

/// The next message of a peer's stream, or none at its end, and the part
/// of `budget` it holds: its length is taken from `budget` before its body
/// is read, and the body must arrive within [`transfer_timeout`]. A peer
/// between messages holds nothing.
///
/// # Errors
/// A read failure or timeout, a malformed or too large length, or a short
/// message.
pub async fn read_budgeted(
    stream: &mut (impl AsyncRead + Unpin),
    budget: &Arc<Semaphore>,
) -> io::Result<Option<(Vec<u8>, OwnedSemaphorePermit)>> {
    let Some(len) = read_length(stream).await? else {
        return Ok(None);
    };
    let held = Arc::clone(budget)
        .acquire_many_owned(u32::try_from(len).map_err(io::Error::other)?)
        .await
        .map_err(io::Error::other)?;
    let message = tokio::time::timeout(transfer_timeout(len), read_body(stream, len))
        .await
        .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))??;
    Ok(Some((message, held)))
}

/// Write one message, given in parts, with its length: the length first,
/// then each part as it lies.
async fn write_message(
    stream: &mut (impl AsyncWrite + Unpin),
    parts: &[Cow<'_, [u8]>],
) -> io::Result<()> {
    let mut length = Vec::with_capacity(10);
    put_varint(
        &mut length,
        parts.iter().map(|part| part.len() as u64).sum(),
    );
    stream.write_all(&length).await?;
    for part in parts {
        stream.write_all(part).await?;
    }
    stream.flush().await
}

// The server.

/// What the server answered, since the last [`Counters::take`].
#[derive(Default)]
pub struct Counters {
    pub blocks: AtomicU64,
    pub bytes: AtomicU64,
    pub haves: AtomicU64,
    pub dont_haves: AtomicU64,
}

impl Counters {
    /// Blocks, bytes, `HAVE` and `DONT_HAVE` answers, and zero again.
    pub fn take(&self) -> (u64, u64, u64, u64) {
        (
            self.blocks.swap(0, Ordering::Relaxed),
            self.bytes.swap(0, Ordering::Relaxed),
            self.haves.swap(0, Ordering::Relaxed),
            self.dont_haves.swap(0, Ordering::Relaxed),
        )
    }
}

#[derive(Clone, Copy, Debug)]
struct Want {
    priority: i32,
    have: bool,
    send_dont_have: bool,
    /// The order it came in: earlier first among equal priorities.
    order: u64,
}

#[derive(Default)]
struct PeerState {
    wants: HashMap<Vec<u8>, Want>,
    next_order: u64,
    /// Presence answers waiting, and their bytes ([`presence_cost`]).
    presences: VecDeque<Answer>,
    queued: usize,
    /// The protocol of the peer's latest inbound stream: answers use it.
    protocol: Option<StreamProtocol>,
    inbound: usize,
    /// Whether an answer to the peer is being made or written.
    working: bool,
    /// When the last message to the peer was written.
    sent: Option<Instant>,
}

/// The memory a queued presence of `block` counts.
fn presence_cost(block: &[u8]) -> usize {
    block.len() + PRESENCE_OVERHEAD
}

impl PeerState {
    /// Queue a presence answer, or drop it when the queue has no room for
    /// it: the peer asks again.
    fn queue(&mut self, block: &[u8], have: bool) {
        let cost = presence_cost(block);
        if self.queued + cost > MAX_QUEUED {
            return;
        }
        self.queued += cost;
        self.presences.push_back(if have {
            Answer::Have(block.to_vec())
        } else {
            Answer::DontHave(block.to_vec())
        });
    }

    /// Whether the presence queue has no room for one more of any CID: the
    /// peer's reads wait.
    fn full(&self) -> bool {
        self.queued + PRESENCE_OVERHEAD + MAX_CID_BYTES > MAX_QUEUED
    }

    /// Apply one entry.
    fn apply(&mut self, entry: &Entry<'_>) {
        if entry.cancel {
            self.wants.remove(entry.block);
            return;
        }
        if Cid::from_bytes(entry.block).is_none() {
            // Not a block this node can have.
            if entry.send_dont_have && entry.block.len() <= MAX_CID_BYTES {
                self.queue(entry.block, false);
            }
            return;
        }
        let want = Want {
            priority: entry.priority,
            have: entry.want_have,
            send_dont_have: entry.send_dont_have,
            order: self.next_order,
        };
        self.next_order += 1;
        if let Some(existing) = self.wants.get_mut(entry.block) {
            *existing = want;
        } else if self.wants.len() < MAX_WANTS {
            self.wants.insert(entry.block.to_vec(), want);
        } else if entry.send_dont_have {
            self.queue(entry.block, false);
        }
    }

    /// The next work: queued presences first, then the highest priority
    /// want.
    fn next(&mut self) -> Option<Work> {
        if !self.presences.is_empty() {
            let take = self.presences.len().min(PRESENCES_A_MESSAGE);
            let answers: Vec<Answer> = self.presences.drain(..take).collect();
            for answer in &answers {
                if let Answer::Have(block) | Answer::DontHave(block) = answer {
                    self.queued -= presence_cost(block);
                }
            }
            return Some(Work::Presences(answers));
        }
        let block = self
            .wants
            .iter()
            .max_by_key(|(_, want)| (want.priority, std::cmp::Reverse(want.order)))
            .map(|(block, _)| block.clone())?;
        let want = self.wants.remove(&block)?;
        Some(Work::Want(block, want))
    }

    fn clear(&mut self) {
        self.wants.clear();
        self.presences.clear();
        self.queued = 0;
    }

    /// Whether the peer has answers coming, or had one in the last `idle`.
    fn busy(&self, idle: Duration) -> bool {
        self.working
            || !self.wants.is_empty()
            || !self.presences.is_empty()
            || self.sent.is_some_and(|sent| sent.elapsed() < idle)
    }
}

enum Work {
    Presences(Vec<Answer>),
    Want(Vec<u8>, Want),
}

/// A peer's state and its sender's wake-ups.
#[derive(Default)]
struct PeerShared {
    state: Mutex<PeerState>,
    /// Work arrived.
    work: Notify,
    /// Presences were sent: a waiting reader goes on.
    room: Notify,
}

impl PeerShared {
    fn lock(&self) -> MutexGuard<'_, PeerState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

struct Peer {
    shared: Arc<PeerShared>,
    tasks: Vec<JoinHandle<()>>,
}

impl Drop for Peer {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

struct Inner {
    node: Arc<Node>,
    control: Mutex<libp2p_stream::Control>,
    sends: Arc<Semaphore>,
    /// Inbound message bytes, [`READ_BUDGET`] in all.
    reading: Arc<Semaphore>,
    /// How long the outbound stream stays open while quiet.
    idle: Duration,
    /// The connected peers: a stream of a peer that left is dropped.
    connected: Mutex<HashSet<PeerId>>,
    peers: Mutex<HashMap<PeerId, Peer>>,
    counters: Counters,
}

/// The Bitswap server; its accept loops end when it is dropped.
pub struct Server {
    inner: Arc<Inner>,
    accepting: Vec<JoinHandle<()>>,
}

impl Drop for Server {
    fn drop(&mut self) {
        for task in &self.accepting {
            task.abort();
        }
        lock(&self.inner.peers).clear();
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Why a block was not sent.
enum Unsent {
    /// The node does not have it (any more).
    Missing,
    /// Its bytes do not match its CID: the index has a bug.
    Corrupt { cid: String },
    /// A store or database failure.
    Failed(anyhow::Error),
}

impl Server {
    /// Serve the protocols on `control`, at most `max_sends` block reads
    /// at once; a peer's outbound stream closes once quiet for `idle`.
    ///
    /// # Errors
    /// A protocol is registered already.
    pub fn start(
        node: Arc<Node>,
        mut control: libp2p_stream::Control,
        max_sends: usize,
        idle: Duration,
    ) -> anyhow::Result<Self> {
        let mut incoming = Vec::new();
        for protocol in PROTOCOLS {
            incoming.push((
                protocol.clone(),
                control
                    .accept(protocol)
                    .map_err(|error| anyhow::anyhow!("serve Bitswap: {error}"))?,
            ));
        }
        let inner = Arc::new(Inner {
            node,
            control: Mutex::new(control),
            sends: Arc::new(Semaphore::new(max_sends)),
            reading: Arc::new(Semaphore::new(READ_BUDGET)),
            idle,
            connected: Mutex::default(),
            peers: Mutex::default(),
            counters: Counters::default(),
        });
        let accepting = incoming
            .into_iter()
            .map(|(protocol, mut streams)| {
                let inner = Arc::clone(&inner);
                tokio::spawn(async move {
                    while let Some((peer, stream)) = streams.next().await {
                        Inner::inbound(&inner, peer, stream, protocol.clone());
                    }
                })
            })
            .collect();
        Ok(Self { inner, accepting })
    }

    pub fn counters(&self) -> &Counters {
        &self.inner.counters
    }

    /// A peer's first connection is established.
    pub fn connected(&self, peer: PeerId) {
        lock(&self.inner.connected).insert(peer);
    }

    /// A peer's last connection closed: its state goes.
    pub fn gone(&self, peer: &PeerId) {
        lock(&self.inner.connected).remove(peer);
        lock(&self.inner.peers).remove(peer);
    }

    /// Whether a peer has answers coming, or had one in the last idle
    /// time: its connections are not idle.
    pub fn busy(&self, peer: &PeerId) -> bool {
        lock(&self.inner.peers)
            .get(peer)
            .is_some_and(|entry| entry.shared.lock().busy(self.inner.idle))
    }
}

impl Inner {
    /// A peer's state, made with its sender on its first stream.
    fn peer(self: &Arc<Self>, peer: PeerId) -> Option<Arc<PeerShared>> {
        if !lock(&self.connected).contains(&peer) {
            return None;
        }
        let mut peers = lock(&self.peers);
        let entry = peers.entry(peer).or_insert_with(|| {
            let shared = Arc::new(PeerShared::default());
            let sender = tokio::spawn(Arc::clone(self).send_loop(peer, Arc::clone(&shared)));
            Peer {
                shared,
                tasks: vec![sender],
            }
        });
        entry.tasks.retain(|task| !task.is_finished());
        Some(Arc::clone(&entry.shared))
    }

    fn inbound(self: &Arc<Self>, peer: PeerId, mut stream: Stream, protocol: StreamProtocol) {
        let Some(shared) = self.peer(peer) else {
            return;
        };
        {
            let mut state = shared.lock();
            if state.inbound >= MAX_INBOUND {
                tracing::debug!("a Bitswap peer opened too many streams; one is closed");
                return;
            }
            state.inbound += 1;
            state.protocol = Some(protocol);
        }
        // A peer's open stream alone keeps no connection: it idles out
        // unless answers are sent.
        stream.ignore_for_keep_alive();
        let reader = tokio::spawn(Self::read_loop(
            Arc::clone(&shared),
            stream,
            Arc::clone(&self.reading),
        ));
        if let Some(entry) = lock(&self.peers).get_mut(&peer) {
            entry.tasks.push(reader);
        } else {
            reader.abort();
        }
    }

    /// Read a peer's inbound stream to its end, message by message, each
    /// under the read budget and its timeout ([`read_budgeted`]).
    async fn read_loop(shared: Arc<PeerShared>, mut stream: Stream, budget: Arc<Semaphore>) {
        loop {
            // Wait while the peer's presence answers fill their queue.
            loop {
                let room = shared.room.notified();
                if !shared.lock().full() {
                    break;
                }
                room.await;
            }
            let (message, held) = match read_budgeted(&mut stream, &budget).await {
                Ok(Some(read)) => read,
                Ok(None) => break,
                Err(error) => {
                    tracing::debug!(%error, "a Bitswap stream failed");
                    break;
                }
            };
            match decode(&message) {
                Ok(wantlist) => {
                    let mut state = shared.lock();
                    if wantlist.full {
                        state.wants.clear();
                    }
                    for entry in wantlist.entries() {
                        state.apply(&entry);
                    }
                }
                Err(error) => {
                    tracing::debug!(%error, "a malformed Bitswap message");
                    break;
                }
            }
            drop(held);
            shared.work.notify_one();
        }
        shared.lock().inbound -= 1;
        let _ = stream.close().await;
    }

    /// The next work of a peer; while there is none, an open outbound
    /// stream that stays quiet for the idle time is closed, so the
    /// connection can idle out (the next answer opens another).
    async fn next_work(&self, shared: &PeerShared, outbound: &mut Option<Stream>) -> Work {
        loop {
            let notified = shared.work.notified();
            {
                let mut state = shared.lock();
                if let Some(work) = state.next() {
                    state.working = true;
                    return work;
                }
            }
            match outbound {
                Some(stream) => {
                    if tokio::time::timeout(self.idle, notified).await.is_err() {
                        let _ = tokio::time::timeout(CLOSE_TIMEOUT, stream.close()).await;
                        *outbound = None;
                    }
                }
                None => notified.await,
            }
        }
    }

    /// Answer a peer's wants, on one outbound stream while it works.
    async fn send_loop(self: Arc<Self>, peer: PeerId, shared: Arc<PeerShared>) {
        let mut control = lock(&self.control).clone();
        let mut outbound: Option<Stream> = None;
        loop {
            let answers = match self.next_work(&shared, &mut outbound).await {
                Work::Presences(answers) => {
                    shared.room.notify_waiters();
                    answers
                }
                Work::Want(block, want) => {
                    let Some(answer) = self.answer(&block, want).await else {
                        shared.lock().working = false;
                        continue;
                    };
                    vec![answer]
                }
            };
            let parts = message_parts(&answers);
            let len = parts.iter().map(|part| part.len()).sum();
            let protocol = shared.lock().protocol.clone();
            let Some(protocol) = protocol else {
                shared.lock().working = false;
                continue;
            };
            let sent = tokio::time::timeout(transfer_timeout(len), async {
                if outbound.is_none() {
                    outbound = Some(
                        control
                            .open_stream(peer, protocol)
                            .await
                            .map_err(io::Error::other)?,
                    );
                }
                match &mut outbound {
                    Some(stream) => write_message(stream, &parts).await,
                    None => Ok(()),
                }
            })
            .await
            .unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into()));
            drop(parts);
            let mut state = shared.lock();
            state.working = false;
            match sent {
                Ok(()) => {
                    state.sent = Some(Instant::now());
                    drop(state);
                    self.count(&answers);
                }
                Err(error) => {
                    // The pending answers go: the peer asks again.
                    tracing::debug!(%error, "a Bitswap answer could not be sent");
                    outbound = None;
                    state.clear();
                    drop(state);
                    shared.room.notify_waiters();
                }
            }
        }
    }

    fn count(&self, answers: &[Answer]) {
        let counters = &self.counters;
        for answer in answers {
            match answer {
                Answer::Block { data, .. } => {
                    counters.blocks.fetch_add(1, Ordering::Relaxed);
                    counters
                        .bytes
                        .fetch_add(data.len() as u64, Ordering::Relaxed);
                }
                Answer::Have(_) => {
                    counters.haves.fetch_add(1, Ordering::Relaxed);
                }
                Answer::DontHave(_) => {
                    counters.dont_haves.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }

    /// The answer to one want, if any.
    async fn answer(&self, block: &[u8], want: Want) -> Option<Answer> {
        let cid = Cid::from_bytes(block)?;
        let dont_have = want
            .send_dont_have
            .then(|| Answer::DontHave(block.to_vec()));
        let found = match self.node.local.catalog.ipfs_block(block) {
            Ok(found) => found,
            Err(error) => {
                self.node.warn_hourly(
                    "bitswap_lookup",
                    &format!("a Bitswap lookup failed: {error:#}"),
                );
                return None;
            }
        };
        let Some((entry, row)) = found else {
            return dont_have;
        };
        if want.have {
            return Some(Answer::Have(block.to_vec()));
        }
        match self.read_block(&cid, &entry, &row).await {
            Ok(data) => Some(Answer::Block { cid, data }),
            Err(Unsent::Missing) => dont_have,
            Err(Unsent::Corrupt { cid: entry }) => {
                tracing::error!(cid = %entry, block = %cid, "a block of an artifact's IPFS index does not match its CID; it is not served");
                dont_have
            }
            Err(Unsent::Failed(error)) => {
                self.node.warn_hourly(
                    "bitswap_read",
                    &format!("a Bitswap block could not be read: {error:#}"),
                );
                dont_have
            }
        }
    }

    /// A block's bytes, checked against its CID: a node's from the index,
    /// a raw leaf's from the entry's iroh blob under its reader, a readers'
    /// permit and a send slot, all given back here.
    async fn read_block(
        &self,
        cid: &Cid,
        entry: &str,
        row: &super::local::IndexRow,
    ) -> Result<Vec<u8>, Unsent> {
        let data = if let Some(node) = &row.node {
            node.clone()
        } else {
            let (Some(hash), Some(offset), Some(length)) = (&row.hash, row.offset, row.length)
            else {
                return Err(Unsent::Corrupt {
                    cid: entry.to_owned(),
                });
            };
            let hash: [u8; 32] = hash.as_slice().try_into().map_err(|_| Unsent::Corrupt {
                cid: entry.to_owned(),
            })?;
            if length > ghostrack_unixfs::CHUNK {
                return Err(Unsent::Corrupt {
                    cid: entry.to_owned(),
                });
            }
            let _send = Arc::clone(&self.sends)
                .acquire_owned()
                .await
                .map_err(|error| Unsent::Failed(error.into()))?;
            // The entry is not evicted or deleted while this reader lasts.
            let Some(_guard) = self.node.local.read(entry).await.map_err(Unsent::Failed)? else {
                return Err(Unsent::Missing);
            };
            let _permit = self
                .node
                .readers
                .acquire()
                .await
                .map_err(|error| Unsent::Failed(error.into()))?;
            super::ipfs::read_range(&self.node, Hash::from_bytes(hash), offset, length)
                .await
                .map_err(Unsent::Failed)?
        };
        if <[u8; 32]>::from(Sha256::digest(&data)) != cid.digest {
            return Err(Unsent::Corrupt {
                cid: entry.to_owned(),
            });
        }
        Ok(data)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bytes(key: u8, value: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        put_bytes(&mut out, key, value);
        out
    }

    fn number(key: u8, value: u64) -> Vec<u8> {
        let mut out = vec![key];
        put_varint(&mut out, value);
        out
    }

    /// An entry as boxo writes it: block, priority, cancel, wantType,
    /// sendDontHave, the zero values left out.
    fn boxo_entry(block: &[u8], priority: i64, cancel: bool, have: bool, dont: bool) -> Vec<u8> {
        let mut entry = bytes(0x0a, block);
        if priority != 0 {
            #[allow(clippy::cast_sign_loss)]
            entry.extend(number(0x10, priority as u64));
        }
        if cancel {
            entry.extend(number(0x18, 1));
        }
        if have {
            entry.extend(number(0x20, 1));
        }
        if dont {
            entry.extend(number(0x28, 1));
        }
        bytes(0x0a, &entry)
    }

    fn message(entries: &[Vec<u8>], full: bool) -> Vec<u8> {
        let mut list: Vec<u8> = entries.concat();
        if full {
            list.extend(number(0x10, 1));
        }
        bytes(0x0a, &list)
    }

    fn decoded(message: &[u8]) -> Result<(bool, Vec<Entry<'_>>), ProtoError> {
        let wantlist = decode(message)?;
        Ok((wantlist.full, wantlist.entries().collect()))
    }

    fn cid(seed: u8) -> Vec<u8> {
        ghostrack_unixfs::leaf_cid(&[seed]).to_bytes().to_vec()
    }

    #[test]
    fn a_boxo_wantlist_decodes() {
        let (a, b, c) = (cid(1), cid(2), cid(3));
        let sent = message(
            &[
                boxo_entry(&a, 10, false, true, false),
                boxo_entry(&b, -1, false, false, true),
                boxo_entry(&c, 0, true, false, false),
            ],
            true,
        );
        let (full, entries) = decoded(&sent).unwrap();
        assert!(full);
        assert_eq!(
            entries,
            vec![
                Entry {
                    block: &a,
                    priority: 10,
                    cancel: false,
                    want_have: true,
                    send_dont_have: false
                },
                Entry {
                    block: &b,
                    priority: -1,
                    cancel: false,
                    want_have: false,
                    send_dont_have: true
                },
                Entry {
                    block: &c,
                    priority: 0,
                    cancel: true,
                    want_have: false,
                    send_dont_have: false
                },
            ]
        );
        // Not full, and the other fields (blocks, payload, presences,
        // pendingBytes, an unknown one of each wire type) skipped.
        let mut other = message(&[boxo_entry(&a, 1, false, false, false)], false);
        other.extend(bytes(0x12, b"old block"));
        other.extend(bytes(0x1a, &bytes(0x0a, b"x")));
        other.extend(number(0x28, 7));
        other.extend([0x31, 1, 2, 3, 4, 5, 6, 7, 8]);
        other.extend([0x3d, 1, 2, 3, 4]);
        other.extend(bytes(0x42, b"future"));
        let (full, entries) = decoded(&other).unwrap();
        assert!(!full);
        assert_eq!(entries.len(), 1);
    }

    #[test]
    fn malformed_messages_are_refused_whole() {
        let a = cid(1);
        let good = message(&[boxo_entry(&a, 1, false, false, false)], false);
        // Truncated anywhere.
        for cut in 1..good.len() {
            assert!(decoded(&good[..cut]).is_err(), "{cut}");
        }
        // A varint of eleven bytes, or one past 64 bits.
        let mut long = vec![0x08];
        long.extend([0xff; 10]);
        long.push(0);
        assert_eq!(decoded(&long).unwrap_err(), ProtoError::Varint);
        let mut over = vec![0x08];
        over.extend([0xff; 9]);
        over.push(0x02);
        assert_eq!(decoded(&over).unwrap_err(), ProtoError::Varint);
        // A length past the message.
        assert_eq!(
            decoded(&[0x0a, 0x05, 1]).unwrap_err(),
            ProtoError::Truncated
        );
        // Groups cannot be skipped.
        assert_eq!(decoded(&[0x0b]).unwrap_err(), ProtoError::WireType(3));
        // A bad entry after a good one, or a bad field after the list:
        // nothing is passed on.
        let mut bad_list = boxo_entry(&a, 1, false, false, false);
        bad_list.extend([0x0a, 0x02, 0x0b, 0x00]);
        assert!(decode(&bytes(0x0a, &bad_list)).is_err());
        let mut bad_after = good.clone();
        bad_after.push(0x0b);
        assert!(decode(&bad_after).is_err());
    }

    #[test]
    fn answers_encode_as_boxo_reads_them() {
        let data = b"leaf".to_vec();
        let leaf = ghostrack_unixfs::leaf_cid(&data);
        let encoded = encode(&[
            Answer::Block {
                cid: leaf,
                data: data.clone(),
            },
            Answer::Have(cid(2)),
            Answer::DontHave(cid(3)),
        ]);
        let mut expected = bytes(
            0x1a,
            &[bytes(0x0a, &[0x01, 0x55, 0x12, 0x20]), bytes(0x12, &data)].concat(),
        );
        expected.extend(bytes(0x22, &[bytes(0x0a, &cid(2)), vec![0x10, 0]].concat()));
        expected.extend(bytes(0x22, &[bytes(0x0a, &cid(3)), vec![0x10, 1]].concat()));
        assert_eq!(encoded, expected);
        assert_eq!(
            decode_answers(&encoded).unwrap(),
            vec![
                Answer::Block { cid: leaf, data },
                Answer::Have(cid(2)),
                Answer::DontHave(cid(3)),
            ]
        );
        // The prefix of a dag-pb node.
        let node = encode(&[Answer::Block {
            cid: Cid::dag_pb(b"node"),
            data: b"node".to_vec(),
        }]);
        assert_eq!(&node[2..8], &[0x0a, 0x04, 0x01, 0x70, 0x12, 0x20]);
    }

    #[tokio::test]
    async fn messages_over_4_mib_and_short_ones_are_refused() {
        let frame = |len: u64, body: &[u8]| {
            let mut out = Vec::new();
            put_varint(&mut out, len);
            out.extend_from_slice(body);
            out
        };
        let mut two = frame(3, b"abc");
        two.extend(frame(0, b""));
        let mut reader = libp2p::futures::io::Cursor::new(two);
        assert_eq!(
            read_message(&mut reader).await.unwrap(),
            Some(b"abc".to_vec())
        );
        assert_eq!(read_message(&mut reader).await.unwrap(), Some(Vec::new()));
        assert_eq!(read_message(&mut reader).await.unwrap(), None);
        let mut over = libp2p::futures::io::Cursor::new(frame(MAX_MESSAGE as u64 + 1, b""));
        let error = read_message(&mut over).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        let mut at = libp2p::futures::io::Cursor::new(frame(MAX_MESSAGE as u64, b"short"));
        let error = read_message(&mut at).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
        let mut bad = libp2p::futures::io::Cursor::new(vec![0x80; 11]);
        assert!(read_message(&mut bad).await.is_err());
        // The server's read too, which gives its budget back.
        let budget = Arc::new(Semaphore::new(READ_BUDGET));
        let mut two = frame(3, b"abc");
        two.extend(frame(MAX_MESSAGE as u64 + 1, b""));
        let mut reader = libp2p::futures::io::Cursor::new(two);
        let (message, held) = read_budgeted(&mut reader, &budget).await.unwrap().unwrap();
        assert_eq!((message, held.num_permits()), (b"abc".to_vec(), 3));
        drop(held);
        let error = read_budgeted(&mut reader, &budget).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(budget.available_permits(), READ_BUDGET);
    }

    /// A stream that gives `data`, then nothing more and no end.
    struct Stalled(libp2p::futures::io::Cursor<Vec<u8>>);

    impl AsyncRead for Stalled {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &mut [u8],
        ) -> std::task::Poll<io::Result<usize>> {
            match std::pin::Pin::new(&mut self.0).poll_read(cx, buf) {
                std::task::Poll::Ready(Ok(0)) => std::task::Poll::Pending,
                other => other,
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_stalled_message_holds_its_bytes_of_the_budget_until_its_timeout() {
        let budget = Arc::new(Semaphore::new(READ_BUDGET));
        // Peers that send the length of 4 MiB and 1 KiB of it, then stall.
        let stalled = |budget: &Arc<Semaphore>| {
            let budget = Arc::clone(budget);
            tokio::spawn(async move {
                let mut framed = Vec::new();
                put_varint(&mut framed, MAX_MESSAGE as u64);
                framed.extend([7; 1024]);
                let mut stream = Stalled(libp2p::futures::io::Cursor::new(framed));
                read_budgeted(&mut stream, &budget).await.map(|_| ())
            })
        };
        let started = Instant::now();
        let peers: Vec<_> = (0..=READ_BUDGET / MAX_MESSAGE)
            .map(|_| stalled(&budget))
            .collect();
        tokio::time::sleep(Duration::from_secs(1)).await;
        // The budget is taken; the last one waits for its share, holding
        // nothing.
        assert_eq!(budget.available_permits(), 0);
        let mut ended = Vec::new();
        for peer in peers {
            ended.push(peer.await.unwrap().unwrap_err().kind());
        }
        assert!(ended.iter().all(|kind| *kind == io::ErrorKind::TimedOut));
        assert_eq!(budget.available_permits(), READ_BUDGET);
        // The first ones at their timeout, the last one a timeout after.
        let took = started.elapsed();
        let timeout = transfer_timeout(MAX_MESSAGE);
        assert!(
            took >= timeout * 2 && took < timeout * 2 + Duration::from_secs(5),
            "{took:?}"
        );
    }

    #[test]
    fn a_write_or_read_gets_time_by_its_size() {
        assert_eq!(transfer_timeout(100), Duration::from_secs(10));
        // A 1 MiB leaf on a link of 100 kbit/s.
        let leaf = transfer_timeout(1 << 20);
        assert!(leaf >= Duration::from_secs((1 << 20) / 12_500), "{leaf:?}");
        assert_eq!(transfer_timeout(MAX_MESSAGE), Duration::from_mins(2));
    }

    #[test]
    fn a_wantlist_holds_at_most_1024_entries() {
        let mut state = PeerState::default();
        let blocks: Vec<Vec<u8>> = (0..1030_u32)
            .map(|n| {
                ghostrack_unixfs::leaf_cid(&n.to_be_bytes())
                    .to_bytes()
                    .to_vec()
            })
            .collect();
        for (index, block) in blocks.iter().enumerate() {
            state.apply(&Entry {
                block,
                priority: 1,
                cancel: false,
                want_have: true,
                send_dont_have: index % 2 == 0,
            });
        }
        assert_eq!(state.wants.len(), MAX_WANTS);
        // The six beyond: the three that asked are answered DONT_HAVE.
        assert_eq!(
            state.presences,
            [1024, 1026, 1028]
                .map(|index: usize| Answer::DontHave(blocks[index].clone()))
                .to_vec()
        );
        assert_eq!(state.queued, 3 * presence_cost(&blocks[0]));
        // An entry already wanted is updated; a cancel removes one.
        state.apply(&Entry {
            block: &blocks[0],
            priority: 9,
            cancel: false,
            want_have: false,
            send_dont_have: false,
        });
        assert_eq!(state.wants.len(), MAX_WANTS);
        assert_eq!(state.wants[&blocks[0]].priority, 9);
        state.apply(&Entry {
            block: &blocks[1],
            priority: 0,
            cancel: true,
            want_have: false,
            send_dont_have: false,
        });
        assert_eq!(state.wants.len(), MAX_WANTS - 1);
        // A block that is no CID of this node's form: DONT_HAVE when asked,
        // never kept.
        state.apply(&Entry {
            block: b"\x01\x71\x12\x20",
            priority: 0,
            cancel: false,
            want_have: true,
            send_dont_have: true,
        });
        assert_eq!(state.wants.len(), MAX_WANTS - 1);
        // Presences go first, then the highest priority.
        let Some(Work::Presences(answers)) = state.next() else {
            panic!("presences first");
        };
        assert_eq!(answers.len(), 4);
        assert_eq!(state.queued, 0);
        let Some(Work::Want(block, want)) = state.next() else {
            panic!("a want");
        };
        assert_eq!((block, want.priority), (blocks[0].clone(), 9));
    }

    #[test]
    fn one_message_queues_no_more_presences_than_their_bound() {
        // A message of 4 MiB: wants beyond the wantlist and blocks that are
        // no CID, all with sendDontHave.
        let mut entries = Vec::new();
        let mut size = 0;
        let mut n = 0_u32;
        while size < MAX_MESSAGE - 64 {
            let entry = if n.is_multiple_of(2) {
                boxo_entry(
                    &ghostrack_unixfs::leaf_cid(&n.to_be_bytes()).to_bytes(),
                    0,
                    false,
                    true,
                    true,
                )
            } else {
                boxo_entry(&n.to_be_bytes(), 0, false, true, true)
            };
            size += entry.len();
            entries.push(entry);
            n += 1;
        }
        let sent = message(&entries, false);
        let wantlist = decode(&sent).unwrap();
        let mut state = PeerState::default();
        for entry in wantlist.entries() {
            state.apply(&entry);
        }
        assert_eq!(state.wants.len(), MAX_WANTS);
        // The presences' memory stays in its bound, not the message's.
        assert!(state.queued <= MAX_QUEUED);
        assert!(
            state.presences.len() * std::mem::size_of::<Answer>() <= MAX_QUEUED,
            "{}",
            state.presences.len()
        );
        assert!(state.full());
        // Sent, they make room again.
        while !state.presences.is_empty() {
            assert!(matches!(state.next(), Some(Work::Presences(_))));
        }
        assert_eq!(state.queued, 0);
        assert!(!state.full());
    }
}
