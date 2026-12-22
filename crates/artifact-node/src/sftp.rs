//! The SFTP backing store: the S3 layout as files below an SFTP
//! server's work directory, over the shared client the host agent's backup
//! store uses (`ghostrack-sftp`).
//!
//! Every path component is checked with LSTAT, so a symlink or a
//! non-directory anywhere fails the call and nothing follows a link.
//! Directories are made only below the work directory, mode 0700; files
//! are 0600. An object is staged as `.<name>.tmp-<node>-<uuid>` beside its
//! key and published under its name with a hard link or a rename, neither
//! of which replaces a file: keys name their content, so an existing key of
//! the same size is the same object, written by another node of the store
//! or by an earlier try.
//!
//! A collection's copy takes a call per member, so calls are cheap in round
//! trips: a channel a call leaves without error serves the next call, and a
//! path's components are checked with their LSTATs in flight together.
//!
//! A transfer holds its channel to its end: a write through its upload and its
//! `fsync` (seconds on a busy server), a read through its download, minutes
//! for a large member. So writes and the members no reader asked for
//! ([`Lane::Bulk`]) take at most [`BULK`] of the [`CHANNELS`] together, and a
//! reader's calls (`done`, the roots, its member or blob) are never all held
//! up by bulk transfers: one channel stays theirs. A freed channel goes to the
//! calls waiting for one, a reader's among them, before the next bulk transfer
//! queues for it.
//!
//! A server that refuses the login is not asked again by every call: some
//! block an address after a few, and the node may share its own. No call
//! dials it for [`REFUSED_FIRST`], then twice as long after each refusal in a
//! row, at most [`REFUSED_LONGEST`].
use std::{
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use bytes::Bytes;
use futures_util::future::{BoxFuture, join_all};
use ghostrack_sftp::russh_sftp::{
    extensions::Statvfs,
    protocol::{File, FileAttributes, FileType, OpenFlags, SftpHandle, StatusCode},
};
use ghostrack_sftp::{
    Connections, Create, FilesystemUsage, Options, Profile, Target, parent, permissions,
    regular_size,
};
use tokio::{
    sync::{Semaphore, SemaphorePermit},
    time::{Instant, timeout},
};
use uuid::Uuid;

use super::backing::{BackingError, Lane, MAX_MEMBERS, ObjectStore};
use super::s3::{Reader, Source};

/// The most SFTP channels open at once, in use or idle; further calls wait.
const CHANNELS: usize = 4;
/// The most bulk transfers at once, writes and [`Lane::Bulk`] reads
/// together: every channel but one, which a reader's calls keep.
const BULK: usize = CHANNELS - 1;
/// The most bytes of an object read into memory: `done` and a `hashseq`.
const MAX_SMALL: usize = 4 << 20;
/// The most entries a copy's directory and its `blobs` hold together: its
/// files plus room for staged files that crashed writers left behind.
const MAX_LISTED: usize = MAX_MEMBERS + 1024;
/// How long no call dials a server that refused the login, at first and at
/// most.
const REFUSED_FIRST: Duration = Duration::from_mins(1);
const REFUSED_LONGEST: Duration = Duration::from_mins(5);
/// The file type bits of a mode.
const TYPE_BITS: u32 = 0o170_000;

/// The node's use of the shared client: "artifact store" in messages, no
/// watchdog.
pub struct ArtifactStore;

impl Profile for ArtifactStore {
    const LABEL: &'static str = "artifact store";
}

type Connection = ghostrack_sftp::Connection<ArtifactStore>;
type Channel = ghostrack_sftp::Channel<ArtifactStore>;
type RequestFailure = ghostrack_sftp::RequestFailure<ArtifactStore>;

/// An SFTP server's work directory as a backing store.
pub struct Sftp {
    target: Target,
    /// The work directory as configured, for STATVFS.
    work: String,
    /// The prefix of every path: the work directory without its final `/`.
    root: String,
    node_id: Uuid,
    options: Options,
    connections: Connections<ArtifactStore>,
    /// The server's last refusal, until a login succeeds. Held while a call
    /// connects, so that those waiting for it do not dial after a refusal.
    refused: tokio::sync::Mutex<Option<Refused>>,
    channels: Semaphore,
    /// Taken by every put and every [`Lane::Bulk`] read before its channel
    /// slot, and given back after it ([`BULK`]).
    bulk: Semaphore,
    /// Channels the last calls left, the most recent last.
    idle: Mutex<Vec<Channel>>,
}

/// A login the server refused.
struct Refused {
    /// No call dials before this.
    until: Instant,
    /// How long that was from the refusal.
    wait: Duration,
}

/// Whether connecting failed because the server's host key is not the pinned
/// one, or because it refused the key or hung up on it, rather than because
/// it was not reached. The shared client says so in its message only.
fn is_refusal(error: &anyhow::Error) -> bool {
    let message = error.to_string();
    message.ends_with("SSH host key does not match")
        || message.ends_with("SSH server refused the configured private key")
}

/// A channel in use, holding one of the node's channel slots. Dropped, it
/// closes, and with it whatever a failed call left open on it;
/// [`Lease::done`] keeps it for the next call.
struct Lease<'a> {
    channel: Channel,
    idle: &'a Mutex<Vec<Channel>>,
    _slot: SemaphorePermit<'a>,
}

impl std::ops::Deref for Lease<'_> {
    type Target = Channel;

    fn deref(&self) -> &Channel {
        &self.channel
    }
}

impl Lease<'_> {
    /// Keep the channel after a call that succeeded, which leaves no handle
    /// open, while its connection works.
    fn done<T>(self, result: Result<T, BackingError>) -> Result<T, BackingError> {
        let Self {
            channel,
            idle,
            _slot,
        } = self;
        if result.is_ok() && channel.usable() {
            let mut idle = idle.lock().unwrap_or_else(PoisonError::into_inner);
            if idle.len() < CHANNELS {
                idle.push(channel);
            }
        }
        result
    }
}

/// Why a call failed: a missing file is `NotFound`, anything else
/// `Unavailable`. Only a free space check gives `Full`.
fn failure(error: &anyhow::Error) -> BackingError {
    if let Some(RequestFailure::Status(StatusCode::NoSuchFile)) = error.downcast_ref() {
        return BackingError::NotFound;
    }
    tracing::warn!("{error:#}");
    BackingError::Unavailable
}

fn request_failure(error: RequestFailure) -> BackingError {
    failure(&error.into())
}

fn unavailable(what: &str, path: &str) -> BackingError {
    tracing::warn!(path, "artifact store SFTP {what}");
    BackingError::Unavailable
}

/// Whether `stats` leave less room than `remaining` bytes.
///
/// # Errors
/// Figures that do not add up, which say nothing about the room.
pub fn short_of_room(stats: &Statvfs, remaining: u64) -> Result<bool, BackingError> {
    let usage =
        FilesystemUsage::checked::<ArtifactStore>(stats, u64::MAX).map_err(|e| failure(&e))?;
    Ok(usage.available < remaining)
}

/// A key's path segments are plain: letters, digits, `-`, `_` and `.`,
/// none of them `.` or `..`.
fn plain_key(key: &str) -> bool {
    !key.is_empty()
        && key.split('/').all(|part| {
            !part.is_empty()
                && part != "."
                && part != ".."
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        })
}

fn known_type(attrs: &FileAttributes) -> Option<FileType> {
    attrs
        .permissions
        .filter(|mode| mode & TYPE_BITS != 0)
        .map(FileType::from)
}

/// The path of each component of `directory`, from the top, as the shared
/// client's directory walk names them.
fn components(directory: &str) -> Vec<String> {
    let mut paths = Vec::new();
    let mut current = String::new();
    for component in directory
        .trim_start_matches('/')
        .split('/')
        .filter(|part| !part.is_empty())
    {
        if !current.is_empty() || directory.starts_with('/') {
            current.push('/');
        }
        current.push_str(component);
        paths.push(current.clone());
    }
    paths
}

/// LSTAT every component of `directory`, then `key`, with the requests in
/// flight together: one round trip where a walk takes one per component,
/// and the same checks. None when a component is missing; otherwise the
/// key's attributes, when it is there. Behind a component that fails, an
/// answer is never used.
///
/// # Errors
/// A component is not a directory, or a request fails.
async fn walk(
    channel: &Channel,
    directory: &str,
    key: Option<&str>,
) -> Result<Option<Option<FileAttributes>>, BackingError> {
    let mut paths = components(directory);
    let directories = paths.len();
    paths.extend(key.map(str::to_owned));
    let mut answers = join_all(paths.iter().map(|path| channel.attrs(path.as_str())))
        .await
        .into_iter();
    for (path, answer) in paths.iter().zip(answers.by_ref()).take(directories) {
        match answer.map_err(|e| failure(&e))? {
            None => return Ok(None),
            Some(attrs) if attrs.file_type() != FileType::Dir => {
                return Err(unavailable("path contains a non-directory", path));
            }
            Some(_) => {}
        }
    }
    let key = answers.next().transpose().map_err(|e| failure(&e))?;
    Ok(Some(key.flatten()))
}

/// A regular file's size, or none when it or a directory above it is
/// missing.
async fn stat(channel: &Channel, path: &str) -> Result<Option<u64>, BackingError> {
    let Some(Some(attrs)) = walk(channel, parent(path), Some(path)).await? else {
        return Ok(None);
    };
    regular_size::<ArtifactStore>(&attrs)
        .map(Some)
        .map_err(|e| failure(&e))
}

/// Read a regular file of at most `limit` bytes into `output`, or none when
/// it is missing. Its LSTAT before the OPEN, and its FSTAT and LSTAT after,
/// must give one size, as the shared client's `open_file` checks.
async fn read(
    channel: &Channel,
    path: &str,
    limit: u64,
    output: &mut (impl tokio::io::AsyncWrite + Unpin),
) -> Result<Option<u64>, BackingError> {
    let Some(size) = stat(channel, path).await? else {
        return Ok(None);
    };
    if size > limit {
        return Err(unavailable("object exceeds its size limit", path));
    }
    let handle = match channel
        .request(
            channel
                .raw
                .open(path, OpenFlags::READ, FileAttributes::default()),
        )
        .await
    {
        Ok(handle) => handle.handle,
        Err(RequestFailure::Status(StatusCode::NoSuchFile)) => return Ok(None),
        Err(error) => return Err(request_failure(error)),
    };
    let (opened, named) = tokio::join!(channel.open_file_size(&handle), channel.file_size(path));
    if opened.map_err(|e| failure(&e))? != size || named.map_err(|e| failure(&e))? != Some(size) {
        return Err(unavailable("file changed while opening", path));
    }
    let length = usize::try_from(size).map_err(|_| BackingError::Unavailable)?;
    channel
        .read_into(&handle, length, output)
        .await
        .map_err(|e| failure(&e))?;
    Ok(Some(size))
}

/// Remove a regular file; a missing one is removed already.
async fn delete_file(channel: &Channel, path: &str) -> Result<(), BackingError> {
    match walk(channel, parent(path), Some(path)).await? {
        None | Some(None) => Ok(()),
        Some(Some(attrs)) if attrs.file_type() == FileType::File => remove(channel, path).await,
        Some(Some(_)) => Err(unavailable("key is not a regular file", path)),
    }
}

/// Every regular file of a copy's `directory` and its `blobs`, as keys
/// below `prefix`.
async fn list_copy(
    channel: &Channel,
    directory: &str,
    prefix: &str,
) -> Result<Vec<String>, BackingError> {
    let mut keys = Vec::new();
    if walk(channel, directory, None).await?.is_none() {
        return Ok(keys);
    }
    let mut entries = 0;
    let mut blobs = false;
    for (name, kind) in entries_of(channel, directory, &mut entries).await? {
        match kind {
            FileType::File => keys.push(format!("{prefix}{name}")),
            FileType::Dir if name == "blobs" => blobs = true,
            _ => {}
        }
    }
    if blobs {
        let members = format!("{directory}/blobs");
        for (name, kind) in entries_of(channel, &members, &mut entries).await? {
            if kind == FileType::File {
                keys.push(format!("{prefix}blobs/{name}"));
            }
        }
    }
    Ok(keys)
}

/// Remove a copy's `blobs` and then the copy's `directory`, once empty. A
/// missing one is removed already.
async fn remove_copy_directories(channel: &Channel, directory: &str) -> Result<(), BackingError> {
    for path in [format!("{directory}/blobs"), directory.to_owned()] {
        if walk(channel, &path, None).await?.is_none() {
            continue;
        }
        match channel.request(channel.raw.rmdir(path.as_str())).await {
            Ok(_) | Err(RequestFailure::Status(StatusCode::NoSuchFile)) => {}
            Err(error) => return Err(request_failure(error)),
        }
    }
    Ok(())
}

impl Sftp {
    pub fn new(target: Target, directory: &str, node_id: Uuid) -> Self {
        Self {
            target,
            work: directory.to_owned(),
            root: directory.trim_end_matches('/').to_owned(),
            node_id,
            options: Options::default(),
            connections: Connections::default(),
            refused: tokio::sync::Mutex::default(),
            channels: Semaphore::new(CHANNELS),
            bulk: Semaphore::new(BULK),
            idle: Mutex::default(),
        }
    }

    /// The path of `key` below the work directory. Keys come from CIDs and
    /// member hashes the node checked; anything else is refused here too.
    fn path(&self, key: &str) -> Result<String, BackingError> {
        let key = key.trim_end_matches('/');
        if !plain_key(key) {
            return Err(unavailable("key is not plain path segments", key));
        }
        Ok(format!("{}/{key}", self.root))
    }

    /// A channel for one call, holding one of the node's channel slots: the
    /// most recent idle one whose connection works, or a new one.
    async fn channel(&self) -> Result<Lease<'_>, BackingError> {
        let slot = self
            .channels
            .acquire()
            .await
            .map_err(|_| BackingError::Unavailable)?;
        let channel = if let Some(channel) = self.idle_channel() {
            channel
        } else {
            let connection = Box::pin(self.connection()).await?;
            Box::pin(connection.channel(&self.options))
                .await
                .map_err(|e| failure(&e))?
        };
        Ok(Lease {
            channel,
            idle: &self.idle,
            _slot: slot,
        })
    }

    /// The connection, made anew when it no longer works, unless the server
    /// refused the login a short while ago.
    async fn connection(&self) -> Result<Arc<Connection>, BackingError> {
        // The bound covers the wait for another call's attempt too.
        let connected = timeout(self.options.connect_timeout, async {
            let mut refused = self.refused.lock().await;
            if refused
                .as_ref()
                .is_some_and(|refused| Instant::now() < refused.until)
            {
                return Err(BackingError::Unavailable);
            }
            match self.connections.get(&self.target, &self.options).await {
                Ok(connection) => {
                    *refused = None;
                    Ok(connection)
                }
                Err(error) if is_refusal(&error) => {
                    let wait = refused
                        .as_ref()
                        .map_or(REFUSED_FIRST, |last| (last.wait * 2).min(REFUSED_LONGEST));
                    *refused = Some(Refused {
                        until: Instant::now() + wait,
                        wait,
                    });
                    tracing::warn!(
                        next_login_seconds = wait.as_secs(),
                        "{error:#}; it is not asked again until then"
                    );
                    Err(BackingError::Unavailable)
                }
                Err(error) => Err(failure(&error)),
            }
        });
        connected
            .await
            .unwrap_or_else(|_| Err(unavailable("connection timed out", &self.work)))
    }

    /// The most recent idle channel whose connection works; the others
    /// close.
    fn idle_channel(&self) -> Option<Channel> {
        let mut idle = self.idle.lock().unwrap_or_else(PoisonError::into_inner);
        while let Some(channel) = idle.pop() {
            if channel.usable() {
                return Some(channel);
            }
        }
        None
    }

    /// Check every component of `directory`, making the missing ones below
    /// the work directory.
    async fn make_directory(&self, channel: &Channel, directory: &str) -> Result<(), BackingError> {
        let root = self.root.as_str();
        let allowed = |current: &str| {
            current
                .strip_prefix(root)
                .is_some_and(|rest| rest.len() > 1 && rest.starts_with('/'))
        };
        let before = || Ok(());
        let create = Create {
            allowed: &allowed,
            before: &before,
        };
        if channel
            .directory(directory, Some(&create))
            .await
            .map_err(|e| failure(&e))?
        {
            Ok(())
        } else {
            Err(unavailable("work directory does not exist", &self.work))
        }
    }

    /// Whether the store's free space is known to be less than
    /// `remaining` bytes.
    async fn full(&self, channel: &Channel, remaining: u64) -> Result<bool, BackingError> {
        if !channel.statvfs {
            return Ok(false);
        }
        match channel
            .request(channel.raw.statvfs(self.work.as_str()))
            .await
        {
            // Figures that do not add up are unknown room, as without
            // statvfs: `short_of_room` has logged them.
            Ok(stats) => Ok(short_of_room(&stats, remaining).unwrap_or(false)),
            Err(RequestFailure::Status(StatusCode::OpUnsupported)) => Ok(false),
            Err(error) => Err(request_failure(error)),
        }
    }

    /// One of the [`BULK`] slots. Held past the channel's lease, so a freed
    /// channel goes to the calls already waiting for one first.
    async fn bulk(&self) -> Result<SemaphorePermit<'_>, BackingError> {
        self.bulk
            .acquire()
            .await
            .map_err(|_| BackingError::Unavailable)
    }

    async fn put(&self, key: &str, length: u64, source: Source<'_>) -> Result<(), BackingError> {
        let path = self.path(key)?;
        let _bulk = self.bulk().await?;
        let channel = self.channel().await?;
        let put = self.put_on(&channel, &path, length, source).await;
        channel.done(put)
    }

    async fn put_on(
        &self,
        channel: &Channel,
        path: &str,
        length: u64,
        source: Source<'_>,
    ) -> Result<(), BackingError> {
        let directory = parent(path);
        let existing = if let Some(existing) = walk(channel, directory, Some(path)).await? {
            existing
        } else {
            self.make_directory(channel, directory).await?;
            channel.attrs(path).await.map_err(|e| failure(&e))?
        };
        match existing {
            Some(attrs) if attrs.file_type() == FileType::File => {
                if attrs.size == Some(length) {
                    return Ok(());
                }
                // Publication never shows a partial object, so this one
                // was changed outside the node: write it again.
                remove(channel, path).await?;
            }
            Some(_) => return Err(unavailable("key is not a regular file", path)),
            None => {}
        }
        if self.full(channel, length).await? {
            return Err(BackingError::Full);
        }
        let name = path.rsplit('/').next().unwrap_or_default();
        let staged = format!(
            "{directory}/.{name}.tmp-{}-{}",
            self.node_id,
            Uuid::now_v7()
        );
        let handle = channel
            .request(channel.raw.open(
                &staged,
                OpenFlags::WRITE | OpenFlags::CREATE | OpenFlags::EXCLUDE,
                permissions(0o600),
            ))
            .await
            .map_err(request_failure)?
            .handle;
        let published = self
            .publish(channel, &handle, &staged, path, length, source)
            .await;
        if channel.usable() {
            // A rename leaves nothing; a hard link leaves the staged name.
            let _ = channel.request(channel.raw.remove(&staged)).await;
        }
        published
    }

    async fn publish(
        &self,
        channel: &Channel,
        handle: &SftpHandle,
        staged: &str,
        path: &str,
        length: u64,
        source: Source<'_>,
    ) -> Result<(), BackingError> {
        let mut reader = source();
        let mut written = 0;
        if let Err(error) = channel
            .write_from(handle, &mut reader, length, &mut written)
            .await
        {
            // A refused write is a full store only when its free space
            // says so; anything else is the store failing.
            if matches!(
                error.downcast_ref(),
                Some(RequestFailure::Status(StatusCode::Failure))
            ) && channel.usable()
                && self
                    .full(channel, length.saturating_sub(written))
                    .await
                    .unwrap_or(false)
            {
                return Err(BackingError::Full);
            }
            return Err(failure(&error));
        }
        if channel.fsync {
            channel
                .request(channel.raw.fsync(handle))
                .await
                .map_err(request_failure)?;
        }
        channel.close(handle).await.map_err(|e| failure(&e))?;
        match channel.publish_new(staged, path).await {
            Ok(()) => Ok(()),
            // Both refuse an existing name: another node of the store
            // published the same object meanwhile.
            Err(RequestFailure::Status(_)) => {
                match channel.attrs(path).await.map_err(|e| failure(&e))? {
                    Some(attrs)
                        if attrs.file_type() == FileType::File && attrs.size == Some(length) =>
                    {
                        Ok(())
                    }
                    _ => Err(unavailable("key exists with other bytes", path)),
                }
            }
            Err(error) => Err(request_failure(error)),
        }
    }

    /// Read `key` into `output`, at most `limit` bytes.
    async fn get(
        &self,
        key: &str,
        limit: u64,
        lane: Lane,
        output: &mut (impl tokio::io::AsyncWrite + Unpin),
    ) -> Result<u64, BackingError> {
        let path = self.path(key)?;
        let _bulk = match lane {
            Lane::Bulk => Some(self.bulk().await?),
            Lane::Reader => None,
        };
        let channel = self.channel().await?;
        let read = read(&channel, &path, limit, output).await;
        channel.done(read)?.ok_or(BackingError::NotFound)
    }

    async fn get_bytes(&self, key: &str) -> Result<Vec<u8>, BackingError> {
        let mut bytes = Vec::new();
        self.get(key, MAX_SMALL as u64, Lane::Reader, &mut bytes)
            .await?;
        Ok(bytes)
    }

    async fn head(&self, key: &str) -> Result<Option<u64>, BackingError> {
        let path = self.path(key)?;
        let channel = self.channel().await?;
        let size = stat(&channel, &path).await;
        channel.done(size)
    }

    async fn delete(&self, key: &str) -> Result<(), BackingError> {
        let path = self.path(key)?;
        let channel = self.channel().await?;
        let deleted = delete_file(&channel, &path).await;
        channel.done(deleted)
    }

    /// Every regular file of a copy: its directory's and its `blobs`'.
    async fn list(&self, prefix: &str) -> Result<Vec<String>, BackingError> {
        let directory = self.path(prefix)?;
        let prefix = format!("{}/", prefix.trim_end_matches('/'));
        let channel = self.channel().await?;
        let keys = list_copy(&channel, &directory, &prefix).await;
        channel.done(keys)
    }

    /// Remove a copy's `blobs` and then its own directory, once empty. A
    /// missing one is removed already.
    async fn remove_directories(&self, prefix: &str) -> Result<(), BackingError> {
        let directory = self.path(prefix)?;
        let channel = self.channel().await?;
        let removed = remove_copy_directories(&channel, &directory).await;
        channel.done(removed)
    }

    /// Remove this node's own staged files from a copy's directories:
    /// what its interrupted writes left. Other nodes' stay.
    async fn remove_leftovers(&self, prefix: &str) -> Result<(), BackingError> {
        let directory = self.path(prefix)?;
        let channel = self.channel().await?;
        let removed = self.remove_own_staged(&channel, &directory).await;
        channel.done(removed)
    }

    async fn remove_own_staged(
        &self,
        channel: &Channel,
        directory: &str,
    ) -> Result<(), BackingError> {
        let own = format!(".tmp-{}-", self.node_id);
        let mut entries = 0;
        for path in [directory.to_owned(), format!("{directory}/blobs")] {
            if walk(channel, &path, None).await?.is_none() {
                continue;
            }
            for (name, kind) in entries_of(channel, &path, &mut entries).await? {
                let ours = name.starts_with('.')
                    && name.rsplit_once(&own).is_some_and(|(target, nonce)| {
                        target.len() > 1 && nonce.parse::<Uuid>().is_ok()
                    });
                if ours && kind == FileType::File {
                    remove(channel, &format!("{path}/{name}")).await?;
                }
            }
        }
        Ok(())
    }
}

/// Remove a file; a missing one is removed already.
async fn remove(channel: &Channel, path: &str) -> Result<(), BackingError> {
    match channel.request(channel.raw.remove(path)).await {
        Ok(_) | Err(RequestFailure::Status(StatusCode::NoSuchFile)) => Ok(()),
        Err(error) => Err(request_failure(error)),
    }
}

/// A directory's entries with plain names and their types (by LSTAT when
/// the listing leaves the type out), counted into `entries`.
async fn entries_of(
    channel: &Channel,
    directory: &str,
    entries: &mut usize,
) -> Result<Vec<(String, FileType)>, BackingError> {
    let handle = match channel.open_directory(directory).await {
        Ok(handle) => handle,
        Err(RequestFailure::Status(StatusCode::NoSuchFile)) => return Ok(Vec::new()),
        Err(error) => return Err(request_failure(error)),
    };
    let mut files: Vec<File> = Vec::new();
    while let Some(page) = channel
        .read_directory(&handle)
        .await
        .map_err(|e| failure(&e))?
    {
        for file in page {
            if matches!(file.filename.as_bytes(), b"." | b"..") {
                continue;
            }
            *entries += 1;
            if *entries > MAX_LISTED {
                return Err(unavailable("copy has too many entries", directory));
            }
            files.push(file);
        }
    }
    channel.close(&handle).await.map_err(|e| failure(&e))?;
    let mut found = Vec::new();
    for file in files {
        let Ok(name) = file.filename.to_str() else {
            continue;
        };
        if !plain_key(name) {
            tracing::warn!(
                directory,
                "artifact store SFTP entry with an unexpected name"
            );
            continue;
        }
        let kind = match known_type(&file.attrs) {
            Some(kind) => kind,
            None => match channel
                .attrs(format!("{directory}/{name}"))
                .await
                .map_err(|e| failure(&e))?
            {
                Some(attrs) => attrs.file_type(),
                None => continue,
            },
        };
        found.push((name.to_owned(), kind));
    }
    Ok(found)
}

impl ObjectStore for Sftp {
    fn put_reader<'a>(
        &'a self,
        key: &'a str,
        length: u64,
        source: Source<'a>,
    ) -> BoxFuture<'a, Result<(), BackingError>> {
        Box::pin(self.put(key, length, source))
    }

    fn put_bytes<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
    ) -> BoxFuture<'a, Result<(), BackingError>> {
        Box::pin(async move {
            let length = bytes.len() as u64;
            let source = move || -> Reader { Box::new(std::io::Cursor::new(bytes.clone())) };
            self.put(key, length, &source).await
        })
    }

    fn get_into<'a>(
        &'a self,
        key: &'a str,
        limit: u64,
        lane: Lane,
        mut output: &'a mut (dyn tokio::io::AsyncWrite + Send + Unpin),
    ) -> BoxFuture<'a, Result<u64, BackingError>> {
        Box::pin(async move { self.get(key, limit, lane, &mut output).await })
    }

    fn get_bytes<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Vec<u8>, BackingError>> {
        Box::pin(Sftp::get_bytes(self, key))
    }

    fn head<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<u64>, BackingError>> {
        Box::pin(Sftp::head(self, key))
    }

    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), BackingError>> {
        Box::pin(Sftp::delete(self, key))
    }

    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<String>, BackingError>> {
        Box::pin(Sftp::list(self, prefix))
    }

    fn remove_leftovers<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<(), BackingError>> {
        Box::pin(Sftp::remove_leftovers(self, prefix))
    }

    fn remove_directories<'a>(
        &'a self,
        prefix: &'a str,
    ) -> BoxFuture<'a, Result<(), BackingError>> {
        Box::pin(Sftp::remove_directories(self, prefix))
    }

    /// Statvfs gives the whole filesystem's free space, which other users
    /// of the server, such as host backups, take too.
    fn room_is_shared(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use ghostrack_sftp::russh::{
        self,
        keys::{
            HashAlg, PrivateKey,
            ssh_key::{Fingerprint, private::Ed25519Keypair},
        },
        server,
    };

    use super::*;

    fn stats(fragment: u64, blocks: u64, free: u64, available: u64) -> Statvfs {
        Statvfs {
            block_size: fragment,
            fragment_size: fragment,
            blocks,
            blocks_free: free,
            blocks_avail: available,
            inodes: 0,
            inodes_free: 0,
            inodes_avail: 0,
            fs_id: 0,
            flags: 0,
            name_max: 255,
        }
    }

    #[test]
    fn full_is_free_space_below_the_remaining_bytes() {
        let roomy = stats(4096, 1_000, 500, 400);
        assert_eq!(short_of_room(&roomy, 400 * 4096), Ok(false));
        assert_eq!(short_of_room(&roomy, 400 * 4096 + 1), Ok(true));
        assert_eq!(short_of_room(&stats(4096, 1_000, 0, 0), 1), Ok(true));
        assert_eq!(short_of_room(&stats(4096, 1_000, 0, 0), 0), Ok(false));
        // Figures that do not add up are no answer, never a full store.
        assert_eq!(
            short_of_room(&stats(4096, 1_000, 10, 20), 1 << 40),
            Err(BackingError::Unavailable)
        );
        assert_eq!(
            short_of_room(&stats(4096, 0, 0, 0), 1),
            Err(BackingError::Unavailable)
        );
    }

    #[test]
    fn keys_are_plain_segments_below_the_work_directory() {
        let sftp = |directory| {
            let key = PrivateKey::from(Ed25519Keypair::from_seed(&[1; 32]));
            Sftp::new(
                Target {
                    host: "127.0.0.1".to_owned(),
                    port: 22,
                    user: "artifacts".to_owned(),
                    private_key: Arc::new(key),
                    host_key: Fingerprint::Sha256([0; 32]),
                },
                directory,
                Uuid::nil(),
            )
        };
        let store = sftp("/srv/artifacts/");
        assert_eq!(
            store.path("p/v1/c/data").unwrap(),
            "/srv/artifacts/p/v1/c/data"
        );
        assert_eq!(store.path("p/v1/c/").unwrap(), "/srv/artifacts/p/v1/c");
        assert_eq!(sftp("/").path("v1/c/done").unwrap(), "/v1/c/done");
        assert_eq!(sftp("work").path("v1/c/done").unwrap(), "work/v1/c/done");
        for key in [
            "", "/v1/c", "v1/../c", "v1/./c", "v1//c", "v1/c d", "v1/c\n",
        ] {
            assert_eq!(store.path(key), Err(BackingError::Unavailable), "{key:?}");
        }
        // A full SFTP store waits: its filesystem is not the node's alone.
        assert!(ObjectStore::room_is_shared(&store));
    }

    #[test]
    fn a_walk_checks_every_component_from_the_top() {
        assert_eq!(
            components("/srv/artifacts/p/v1/c"),
            [
                "/srv",
                "/srv/artifacts",
                "/srv/artifacts/p",
                "/srv/artifacts/p/v1",
                "/srv/artifacts/p/v1/c"
            ]
        );
        assert_eq!(components("store/p/v1"), ["store", "store/p", "store/p/v1"]);
        assert_eq!(components("/v1"), ["/v1"]);
    }

    /// An SSH server that accepts no login: it refuses the key, or hangs up
    /// on it.
    #[derive(Clone, Copy)]
    struct Refuses {
        hangs_up: bool,
    }

    impl server::Handler for Refuses {
        type Error = russh::Error;

        async fn auth_publickey(
            &mut self,
            _: &str,
            _: &russh::keys::PublicKey,
        ) -> Result<server::Auth, Self::Error> {
            if self.hangs_up {
                return Err(russh::Error::Disconnect);
            }
            Ok(server::Auth::reject())
        }
    }

    /// Such a server on a loopback port, and the connections it took.
    async fn server(refuses: Refuses) -> (Target, Arc<AtomicUsize>) {
        let host_key = PrivateKey::from(Ed25519Keypair::from_seed(&[2; 32]));
        let fingerprint = host_key.public_key().fingerprint(HashAlg::Sha256);
        let config = Arc::new(server::Config {
            keys: vec![host_key],
            auth_rejection_time: Duration::ZERO,
            ..server::Config::default()
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let logins = Arc::new(AtomicUsize::new(0));
        let taken = Arc::clone(&logins);
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                taken.fetch_add(1, Ordering::Relaxed);
                let config = Arc::clone(&config);
                tokio::spawn(async move {
                    if let Ok(session) = server::run_stream(config, socket, refuses).await {
                        let _ = session.await;
                    }
                });
            }
        });
        let target = Target {
            host: "127.0.0.1".to_owned(),
            port,
            user: "artifacts".to_owned(),
            private_key: Arc::new(PrivateKey::from(Ed25519Keypair::from_seed(&[1; 32]))),
            host_key: fingerprint,
        };
        (target, logins)
    }

    /// Let `time` pass without waiting for it.
    async fn pass(time: Duration) {
        tokio::time::pause();
        tokio::time::advance(time).await;
        tokio::time::resume();
    }

    #[tokio::test]
    async fn a_refused_login_is_not_tried_again_by_every_call() {
        for (hangs_up, pinned) in [(false, true), (true, true), (false, false)] {
            let (mut target, logins) = server(Refuses { hangs_up }).await;
            if !pinned {
                target.host_key = Fingerprint::Sha256([0; 32]);
            }
            let store = Sftp::new(target, "store", Uuid::nil());
            // More calls than channels, at once and one after another.
            let calls = || async {
                let calls = (0..2 * CHANNELS).map(|_| store.head("v1/c/done"));
                for answer in join_all(calls).await {
                    assert_eq!(answer, Err(BackingError::Unavailable));
                }
                assert_eq!(
                    store.delete("v1/c/done").await,
                    Err(BackingError::Unavailable)
                );
                logins.load(Ordering::Relaxed)
            };
            assert_eq!(calls().await, 1);
            // Each refusal in a row doubles the wait, up to the longest.
            let mut tried = 1;
            for minutes in [1, 2, 4, 5, 5] {
                pass(Duration::from_secs(minutes * 60 - 5)).await;
                assert_eq!(calls().await, tried, "{minutes}");
                pass(Duration::from_secs(5)).await;
                tried += 1;
                assert_eq!(calls().await, tried, "{minutes}");
            }
        }
    }

    #[tokio::test]
    async fn a_store_that_is_not_reached_is_tried_by_the_next_call() {
        let (mut target, logins) = server(Refuses { hangs_up: false }).await;
        // Nothing listens on port 1.
        let port = std::mem::replace(&mut target.port, 1);
        let mut store = Sftp::new(target, "store", Uuid::nil());
        for _ in 0..2 {
            assert_eq!(
                store.head("v1/c/done").await,
                Err(BackingError::Unavailable)
            );
        }
        assert!(store.refused.lock().await.is_none());
        store.target.port = port;
        assert_eq!(
            store.head("v1/c/done").await,
            Err(BackingError::Unavailable)
        );
        assert_eq!(logins.load(Ordering::Relaxed), 1);
    }
}
