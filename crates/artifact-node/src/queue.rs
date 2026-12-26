//! The node's queue of backend steps and its loops.
//!
//! Jobs run in the order they were queued: an upload's completion before
//! its holding report and its retain. While the backend does not answer a
//! pass stops at that job, which stays due, and the whole queue backs off;
//! the data plane serves meanwhile. Once the backend answers, the oldest
//! job goes first, so no report overtakes the completion before it. Only
//! a job put off for its own reason (a full store, a refusal for now) lets
//! the ones after it pass; an IPFS index report still waits for its CID's
//! completion and holding report queued before it.
//!
//! A backing write is `retain`, the objects (unless a complete copy is
//! there), then `stored`. A release is `release`, then, when the node was
//! the last holder, the copy's delete (`done` first) and `deleted`. Over
//! `[backing] limit_bytes` the node releases its oldest backing entries
//! first; with no limit, a write the store refuses for lack of room
//! releases the oldest for the bytes needed and is tried once more. A store
//! whose room others share (SFTP) is never released into: its write waits.
//!
//! The store's orphaned copies are finished from the queue too, so their
//! store calls never run beside the node's own persist or release of the
//! same CID, and so are the deletes of what is released everywhere.
use std::sync::Arc;
use std::time::Duration;

use ghostrack_artifact_wire::{
    Added, Holdings, IpfsIndexed, IpfsReport, MAX_DELETIONS, MAX_HOLDINGS, MAX_IPFS_REPORT,
    MAX_SYNC_REPORT, SyncDone, UploadComplete, codes,
};
use tokio::sync::watch;

use super::Node;
use super::backing::{Backing, BackingError};
use super::client::{CallError, NO_ROUTE, backoff};
use super::local::{BackingState, Deletion, Job, Queued};

/// The queue's pause when nothing woke it.
const IDLE: Duration = Duration::from_secs(5);
/// A job refused for now (`deleting`, not yet known) waits this long.
const RETRY_LATER: Duration = Duration::from_mins(1);
/// A store that is full or over the node's limit waits this long.
const RETRY_FULL: Duration = Duration::from_mins(10);
/// A delete waits this long for an entry's readers to finish.
const READERS_WAIT: Duration = Duration::from_secs(30);

/// What became of a job.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Done,
    /// Try again after this long.
    Later(Duration),
    /// The backend does not answer: the pass stops.
    Down,
}

impl From<CallError> for Outcome {
    fn from(error: CallError) -> Self {
        match error {
            CallError::Unavailable => Self::Down,
            CallError::Refused { status, code } => {
                tracing::warn!(status, %code, "the backend refused an artifact node step");
                Self::Later(RETRY_LATER)
            }
        }
    }
}

/// One pass over the due jobs. Returns whether the backend answered.
///
/// # Errors
/// A catalog failure.
pub async fn drain(node: &Node) -> anyhow::Result<bool> {
    let due = node.local.catalog.due(MAX_HOLDINGS)?;
    let mut index = 0;
    while index < due.len() {
        let queued = &due[index];
        // Holding changes go together, up to the most one call takes.
        if matches!(queued.job, Job::Added { .. } | Job::Removed { .. }) {
            let batch: Vec<&Queued> = due[index..]
                .iter()
                .take_while(|queued| matches!(queued.job, Job::Added { .. } | Job::Removed { .. }))
                .collect();
            let mut report = Holdings::default();
            for queued in &batch {
                match &queued.job {
                    Job::Added { cid, stored_at } => report.added.push(Added {
                        cid: cid.clone(),
                        stored_at: *stored_at,
                    }),
                    Job::Removed { cid } => report.removed.push(cid.clone()),
                    _ => {}
                }
            }
            let ids: Vec<i64> = batch.iter().map(|queued| queued.id).collect();
            match node.api().holdings(&report).await {
                Ok(()) => node.local.catalog.done(&ids)?,
                Err(CallError::Unavailable) => {
                    return Ok(false);
                }
                Err(error) => {
                    tracing::warn!(%error, "the backend refused a holdings report; dropped");
                    node.local.catalog.done(&ids)?;
                }
            }
            index += batch.len();
            continue;
        }
        // Sync reports go together too.
        if matches!(queued.job, Job::Synced { .. } | Job::SyncSkipped { .. }) {
            let batch: Vec<&Queued> = due[index..]
                .iter()
                .take_while(|queued| {
                    matches!(queued.job, Job::Synced { .. } | Job::SyncSkipped { .. })
                })
                .take(MAX_SYNC_REPORT)
                .collect();
            let mut report = SyncDone::default();
            for queued in &batch {
                match &queued.job {
                    Job::Synced { cid } => report.done.push(cid.clone()),
                    Job::SyncSkipped { cid } => report.skipped.push(cid.clone()),
                    _ => {}
                }
            }
            let ids: Vec<i64> = batch.iter().map(|queued| queued.id).collect();
            match node.api().sync_done(&report).await {
                Ok(()) => node.local.catalog.done(&ids)?,
                Err(CallError::Unavailable) => {
                    return Ok(false);
                }
                Err(error) => {
                    tracing::warn!(%error, "the backend refused a sync report; dropped");
                    node.local.catalog.done(&ids)?;
                }
            }
            index += batch.len();
            continue;
        }
        // IPFS indexes go together too.
        if matches!(queued.job, Job::Indexed { .. }) {
            let taken: Vec<&Queued> = due[index..]
                .iter()
                .take_while(|queued| matches!(queued.job, Job::Indexed { .. }))
                .take(MAX_IPFS_REPORT)
                .collect();
            index += taken.len();
            // The backend records an index only beside a holding it has, so
            // a report waits for its CID's completion and holding queued
            // before it: after an outage those may be put off while the
            // report is due.
            let mut batch = Vec::with_capacity(taken.len());
            for queued in taken {
                if let Job::Indexed { cid, .. } = &queued.job
                    && node.local.catalog.holding_queued_before(cid, queued.id)?
                {
                    node.local.catalog.later(queued.id, RETRY_LATER)?;
                } else {
                    batch.push(queued);
                }
            }
            if batch.is_empty() {
                continue;
            }
            let mut report = IpfsReport::default();
            for queued in &batch {
                if let Job::Indexed { cid, ipfs_cid } = &queued.job {
                    report.indexed.push(IpfsIndexed {
                        cid: cid.clone(),
                        ipfs_cid: ipfs_cid.clone(),
                    });
                }
            }
            let ids: Vec<i64> = batch.iter().map(|queued| queued.id).collect();
            match node.api().ipfs(&report).await {
                Ok(()) => node.local.catalog.done(&ids)?,
                Err(CallError::Unavailable) => {
                    return Ok(false);
                }
                Err(CallError::Refused { code, .. }) if code == NO_ROUTE => {
                    // A backend without the route: kept for when it has it.
                    for id in &ids {
                        node.local.catalog.later(*id, RETRY_FULL)?;
                    }
                }
                Err(CallError::Refused { code, .. }) if code == codes::IPFS_CID_DIFFERS => {
                    // The backend took the others of the batch.
                    tracing::error!(
                        entries = report.indexed.len(),
                        first_cid = report.indexed.first().map(|entry| entry.cid.as_str()),
                        "the backend holds another UnixFS CID for an artifact this node indexed; dropped"
                    );
                    node.local.catalog.done(&ids)?;
                }
                Err(error) => {
                    tracing::warn!(%error, "the backend refused an IPFS index report; dropped");
                    node.local.catalog.done(&ids)?;
                }
            }
            continue;
        }
        let outcome = match &queued.job {
            Job::Complete { grant_id, cid } => complete(node, *grant_id, cid).await,
            Job::Persist { cid } => persist(node, cid).await?,
            Job::Release { cid } => release(node, cid).await?,
            Job::Orphan { cid, bytes } => orphan(node, cid, *bytes).await?,
            Job::Delete { cid } => delete(node, cid).await?,
            Job::Added { .. }
            | Job::Removed { .. }
            | Job::Synced { .. }
            | Job::SyncSkipped { .. }
            | Job::Indexed { .. } => Outcome::Done,
        };
        match outcome {
            Outcome::Done => node.local.catalog.done(&[queued.id])?,
            Outcome::Later(delay) => node.local.catalog.later(queued.id, delay)?,
            Outcome::Down => return Ok(false),
        }
        index += 1;
    }
    Ok(true)
}

async fn complete(node: &Node, grant_id: uuid::Uuid, cid: &str) -> Outcome {
    let complete = UploadComplete {
        grant_id,
        cid: cid.to_owned(),
    };
    match node.api().upload_complete(&complete).await {
        Ok(()) => Outcome::Done,
        Err(CallError::Unavailable) => Outcome::Down,
        Err(CallError::Refused { code, .. }) => {
            // A grant the backend does not have is not retried.
            tracing::warn!(%cid, %grant_id, %code, "the backend refused an upload's completion");
            Outcome::Done
        }
    }
}

/// Make room in the backing store for `bytes` under the node's limit,
/// releasing its oldest backing entries other than `except`.
async fn backing_room(
    node: &Node,
    backing: &Backing,
    bytes: u64,
    except: &str,
) -> anyhow::Result<Outcome> {
    let Some(limit) = backing.limit else {
        return Ok(Outcome::Done);
    };
    loop {
        let used = node.local.catalog.backing_bytes()?;
        if used.saturating_add(bytes) <= limit {
            return Ok(Outcome::Done);
        }
        let Some(victim) = node
            .local
            .catalog
            .oldest_backing(except)?
            .into_iter()
            .next()
        else {
            node.warn_hourly(
                "over_backing_limit",
                "the artifact node is over its backing limit and has nothing more to release",
            );
            return Ok(Outcome::Later(RETRY_FULL));
        };
        match release(node, &victim.cid).await? {
            Outcome::Done => {}
            other => return requeue(node, &victim.cid, other),
        }
    }
}

/// A release begun here and not finished goes on as a queued job, once:
/// a persist that is tried again while the backend is down picks the same
/// entry again.
fn requeue(node: &Node, cid: &str, outcome: Outcome) -> anyhow::Result<Outcome> {
    node.local.catalog.enqueue_once(&Job::Release {
        cid: cid.to_owned(),
    })?;
    Ok(match outcome {
        Outcome::Done => Outcome::Done,
        Outcome::Later(_) => Outcome::Later(RETRY_LATER),
        Outcome::Down => Outcome::Down,
    })
}

/// Release the oldest backing entries other than `except` until `bytes`
/// are freed. Returns whether any were.
async fn release_for(node: &Node, bytes: u64, except: &str) -> anyhow::Result<Outcome> {
    let mut freed = 0_u64;
    for victim in node.local.catalog.oldest_backing(except)? {
        if freed >= bytes {
            break;
        }
        match release(node, &victim.cid).await? {
            Outcome::Done => freed += victim.bytes,
            other => return requeue(node, &victim.cid, other),
        }
    }
    Ok(if freed > 0 {
        Outcome::Done
    } else {
        Outcome::Later(RETRY_FULL)
    })
}

/// Retain, write and store a CID's backing copy.
///
/// # Errors
/// A catalog failure.
pub async fn persist(node: &Node, cid: &str) -> anyhow::Result<Outcome> {
    let Some(backing) = node.backing.clone() else {
        return Ok(Outcome::Done);
    };
    let Some(entry) = node.local.catalog.entry(cid)? else {
        return Ok(Outcome::Done);
    };
    if entry.backing == Some(BackingState::Live) {
        node.local
            .catalog
            .set_backing(cid, Some(BackingState::Live))?;
        return Ok(Outcome::Done);
    }
    if !entry.local {
        // Evicted before it was persisted cannot happen; nothing to write.
        node.local.catalog.drop_pending(cid)?;
        return Ok(Outcome::Done);
    }
    match backing_room(node, &backing, entry.bytes, cid).await? {
        Outcome::Done => {}
        other => return Ok(other),
    }
    let mut retried_full = false;
    for _ in 0..4 {
        let retained = match node.api().retain(backing.store_id, cid, entry.bytes).await {
            Ok(retained) => retained,
            Err(CallError::Refused { code, .. }) if code == codes::DELETING => {
                return Ok(Outcome::Later(RETRY_LATER));
            }
            Err(CallError::Refused { code, .. }) if code == codes::FINISH_DELETE => {
                // The deleting node is gone: finish its delete, then retain.
                match backing.delete_copy(cid).await {
                    Ok(()) => {}
                    Err(_) => return Ok(Outcome::Later(RETRY_LATER)),
                }
                if let Err(error) = node.api().deleted(backing.store_id, cid).await {
                    return Ok(error.into());
                }
                continue;
            }
            Err(CallError::Refused { code, .. }) if code == codes::UNKNOWN_OBJECT => {
                // The completion has not reached the backend yet.
                if node.local.catalog.completion_queued(cid)? {
                    return Ok(Outcome::Later(RETRY_LATER));
                }
                // None is coming: the backend refused it or lost it. The
                // entry is kept as an ordinary cache entry, evictable.
                tracing::warn!(%cid, "the backend does not know an artifact the node keeps; it stays local only");
                node.local.catalog.drop_pending(cid)?;
                return Ok(Outcome::Done);
            }
            Err(CallError::Refused { status, code }) => {
                tracing::error!(%cid, status, %code, "the backend refused to retain an artifact; it stays local only");
                node.local.catalog.drop_pending(cid)?;
                return Ok(Outcome::Done);
            }
            Err(CallError::Unavailable) => return Ok(Outcome::Down),
        };
        if retained.state == "live" {
            node.local
                .catalog
                .set_backing(cid, Some(BackingState::Live))?;
            return Ok(Outcome::Done);
        }
        node.local
            .catalog
            .set_backing(cid, Some(BackingState::Writing))?;
        let Ok(present) = backing.has_copy(cid).await else {
            return Ok(Outcome::Later(RETRY_LATER));
        };
        if !present {
            match backing.write_copy(&node.local, cid).await {
                Ok(()) => {}
                Err(BackingError::Full) if !retried_full && !backing.store.room_is_shared() => {
                    retried_full = true;
                    match release_for(node, entry.bytes, cid).await? {
                        Outcome::Done => continue,
                        other => {
                            node.warn_hourly("store_full", "the artifact backing store is full");
                            return Ok(other);
                        }
                    }
                }
                Err(BackingError::Full) => {
                    node.warn_hourly("store_full", "the artifact backing store is full");
                    return Ok(Outcome::Later(RETRY_FULL));
                }
                Err(_) => return Ok(Outcome::Later(RETRY_LATER)),
            }
        }
        return Ok(match node.api().stored(backing.store_id, cid).await {
            Ok(()) => {
                node.local
                    .catalog
                    .set_backing(cid, Some(BackingState::Live))?;
                tracing::info!(%cid, "artifact persisted to the backing store");
                Outcome::Done
            }
            Err(error) => error.into(),
        });
    }
    Ok(Outcome::Later(RETRY_LATER))
}

/// Release a CID's backing copy, deleting it when this node was its last
/// holder in the store.
///
/// # Errors
/// A catalog failure.
pub async fn release(node: &Node, cid: &str) -> anyhow::Result<Outcome> {
    let Some(backing) = node.backing.clone() else {
        return Ok(Outcome::Done);
    };
    let released = match node.api().release(backing.store_id, cid).await {
        Ok(released) => released,
        Err(error) => return Ok(error.into()),
    };
    if released.delete {
        node.local
            .catalog
            .set_backing(cid, Some(BackingState::Deleting))?;
        // Unfinished, a release is tried again: it answers the same.
        if backing.delete_copy(cid).await.is_err() {
            return Ok(Outcome::Later(RETRY_LATER));
        }
        if let Err(error) = node.api().deleted(backing.store_id, cid).await {
            return Ok(error.into());
        }
    }
    node.local.catalog.set_backing(cid, None)?;
    tracing::info!(%cid, deleted = released.delete, "artifact released from the backing store");
    Ok(Outcome::Done)
}

/// Queue the deletes of the store's orphaned copies, each once. Returns
/// how many were queued.
///
/// # Errors
/// The backend does not answer, or a catalog failure.
pub async fn orphans(node: &Node) -> anyhow::Result<usize> {
    let Some(backing) = node.backing.clone() else {
        return Ok(0);
    };
    let found = node.api().orphans(backing.store_id).await?;
    let mut queued = 0;
    for orphan in found.orphans {
        let job = Job::Orphan {
            cid: orphan.cid,
            bytes: orphan.bytes,
        };
        if node.local.catalog.enqueue_once(&job)? {
            queued += 1;
        }
    }
    if queued > 0 {
        node.queue_wake.notify_one();
    }
    Ok(queued)
}

/// Finish the delete of a copy the store listed as orphaned. `retain`
/// answering `finish_delete` makes this node the deleting node, so a retry
/// after a failed delete claims it again until the copy is gone. When the
/// row changed since the listing, the retain took a backing holding: it is
/// kept when the node retains the CID itself, and released otherwise.
///
/// # Errors
/// A catalog failure.
pub async fn orphan(node: &Node, cid: &str, bytes: u64) -> anyhow::Result<Outcome> {
    let Some(backing) = node.backing.clone() else {
        return Ok(Outcome::Done);
    };
    match node.api().retain(backing.store_id, cid, bytes).await {
        Err(CallError::Refused { code, .. }) if code == codes::FINISH_DELETE => {}
        Ok(_) => {
            let own = node
                .local
                .catalog
                .entry(cid)?
                .is_some_and(|entry| entry.backing.is_some() || entry.persist_pending);
            if own {
                return Ok(Outcome::Done);
            }
            match node.api().release(backing.store_id, cid).await {
                Ok(released) if released.delete => {}
                Ok(_) => return Ok(Outcome::Done),
                Err(error) => return Ok(error.into()),
            }
        }
        Err(CallError::Unavailable) => return Ok(Outcome::Down),
        // Another live node deletes it, or the backend no longer has it.
        Err(CallError::Refused { .. }) => return Ok(Outcome::Done),
    }
    if backing.delete_copy(cid).await.is_err() {
        return Ok(Outcome::Later(RETRY_LATER));
    }
    Ok(match node.api().deleted(backing.store_id, cid).await {
        Ok(()) => {
            tracing::info!(%cid, "an orphaned artifact copy was deleted from the backing store");
            Outcome::Done
        }
        Err(error) => error.into(),
    })
}

/// Queue the deletes of the CIDs the backend lists as released
/// everywhere, each once. Returns how many were queued.
///
/// # Errors
/// The backend does not answer, or a catalog failure.
pub async fn deletions(node: &Node) -> anyhow::Result<usize> {
    let listed = node.api().deletions(MAX_DELETIONS).await?;
    let mut queued = 0;
    for cid in listed.cids {
        if node.local.catalog.enqueue_once(&Job::Delete { cid })? {
            queued += 1;
        }
    }
    if queued > 0 {
        node.queue_wake.notify_one();
    }
    Ok(queued)
}

/// Delete a CID released everywhere from both tiers: the local entry,
/// held or not, once no reader has it open, and the backing copy through
/// [`release`]. Both are reported as eviction and release report them. A
/// CID the backend serves again (published since it was listed), or whose
/// upload's completion is still queued here, is kept; a node that deleted
/// a CID published again fetches it through the sync.
///
/// The queue sends completions one job at a time, so an upload that
/// arrives while this job runs keeps its completion queued until it ends:
/// each step checks for one under the lock it needs.
///
/// # Errors
/// A catalog or store failure.
pub async fn delete(node: &Node, cid: &str) -> anyhow::Result<Outcome> {
    match node.api().object(cid).await {
        Ok(_) => return Ok(Outcome::Done),
        Err(CallError::Refused { code, .. }) if code == codes::UNKNOWN_OBJECT => {}
        Err(error) => return Ok(error.into()),
    }
    if node.local.catalog.completion_queued(cid)? {
        return Ok(Outcome::Done);
    }
    let Some(entry) = node.local.catalog.entry(cid)? else {
        return Ok(Outcome::Done);
    };
    if entry.local {
        match node.local.delete(cid).await? {
            Deletion::Deleted => {}
            Deletion::Read => return Ok(Outcome::Later(READERS_WAIT)),
            Deletion::Published => return Ok(Outcome::Done),
        }
    }
    if node.local.catalog.completion_queued(cid)? {
        return Ok(Outcome::Done);
    }
    if entry.persist_pending {
        node.local.catalog.drop_pending(cid)?;
    }
    if entry.backing.is_some() {
        let outcome = release(node, cid).await?;
        // An upload during the release found the copy still live and asked
        // for none: it is persisted again.
        if outcome == Outcome::Done && node.local.catalog.completion_queued(cid)? {
            node.local.catalog.persist_again(cid)?;
        }
        return Ok(outcome);
    }
    // A row left neither local nor backed goes.
    node.local.catalog.set_backing(cid, None)?;
    Ok(Outcome::Done)
}

/// Until the node stops.
pub async fn until(stopped: &mut watch::Receiver<bool>) {
    let _ = stopped.wait_for(|stop| *stop).await;
}

/// The queue until the node stops. A stop drops the job in progress, a
/// copy to the backing store too: a job is done only once its outcome is
/// known, so it stays queued for the next start.
pub async fn run(node: Arc<Node>, mut stopped: watch::Receiver<bool>) {
    tokio::select! {
        () = passes(&node) => {}
        () = until(&mut stopped) => {}
    }
}

/// The queue's passes, one after the other, without end.
async fn passes(node: &Node) {
    // Passes in a row the backend did not answer.
    let mut down = 0_u32;
    loop {
        match drain(node).await {
            Ok(true) => down = 0,
            Ok(false) => {
                // The queue waits as a whole, its first job still due; new
                // jobs do not wake it.
                tokio::time::sleep(backoff(down.min(6))).await;
                down = down.saturating_add(1);
                continue;
            }
            Err(error) => {
                tracing::warn!(error = %format!("{error:#}"), "the artifact node's queue failed");
            }
        }
        tokio::select! {
            () = node.queue_wake.notified() => {}
            () = tokio::time::sleep(IDLE) => {}
        }
    }
}

/// The node's timed calls until it stops: heartbeats, the grant keys and
/// the node's address, the store's orphans and the deletions. A heartbeat
/// that follows an outage wakes the sync ([`super::sync`]). A stop drops the
/// call in progress.
pub async fn run_timed(node: Arc<Node>, mut stopped: watch::Receiver<bool>) {
    tokio::select! {
        () = timed(&node) => {}
        () = until(&mut stopped) => {}
    }
}

/// The timed calls, without end.
async fn timed(node: &Node) {
    let mut backend_down = false;
    let mut heartbeat = tokio::time::interval(super::HEARTBEAT);
    let mut keys = tokio::time::interval(super::GRANT_KEYS);
    let mut orphan_sweep = tokio::time::interval(super::ORPHANS);
    let mut deletion_sweep = tokio::time::interval(super::DELETIONS);
    loop {
        tokio::select! {
            _ = heartbeat.tick() => {
                match node.heartbeat().await {
                    Ok(()) => {
                        if std::mem::take(&mut backend_down) {
                            node.sync_wake.notify_one();
                        }
                    }
                    Err(error) => {
                        backend_down |= error == CallError::Unavailable;
                        tracing::info!(%error, "artifact node heartbeat not sent");
                    }
                }
            }
            _ = keys.tick() => {
                if let Err(error) = node.refresh_keys().await {
                    tracing::info!(%error, "grant keys not refreshed");
                }
                if let Err(error) = node.refresh_address().await {
                    tracing::info!(%error, "the node's address was not refreshed");
                }
            }
            _ = orphan_sweep.tick() => {
                if let Err(error) = orphans(node).await {
                    tracing::info!(error = %format!("{error:#}"), "the store's orphaned copies were not listed");
                }
            }
            _ = deletion_sweep.tick() => {
                if let Err(error) = deletions(node).await {
                    tracing::info!(error = %format!("{error:#}"), "the released artifacts to delete were not listed");
                }
            }
        }
    }
}
