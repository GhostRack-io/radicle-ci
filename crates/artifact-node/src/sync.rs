//! Sync between nodes and the ingest hold.
//!
//! Every node fetches every published artifact from the others once, as
//! the backend's catalog lists them (`GET /sync/wants`, page by page to
//! the end): every minute, and at once after a heartbeat that follows a
//! backend outage. It works one CID at a time through the fill path
//! ([`fill::ensure_local`]), so the sources, the verification and the
//! persist are a fill's, and it never takes the last fill permit nor
//! evicts a held upload. What it synced or passed over is reported through
//! the queue (`POST /sync/done`), so the reports survive an outage. A CID
//! it evicts later is not synced again; a read fills it. A want no source
//! had is passed by for [`UNAVAILABLE_BACKOFF`], and the pass goes on.
//!
//! Sync takes at most half the local tier: any want whose disk is above
//! half the limit, or above `max_object_bytes`, is skipped. A node with a
//! backing store waits while its unpersisted bytes and the want exceed
//! half its limit. A node without one skips the rest of a pass once the
//! pass took half its limit.
//!
//! An upload is held until a second copy exists ([`super::local::HOLD`]):
//! every 10 minutes, apart from the sync, the node asks the backend about
//! at most 100 of its held entries and releases those live in a backing
//! store (its own included) or held locally by another node.
use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use ghostrack_artifact_wire::MAX_WANTS;
use tokio::sync::watch;
use tokio::time::MissedTickBehavior;

use super::Node;
use super::client::{CallError, NO_ROUTE};
use super::fill::{self, FillError, Purpose};
use super::local::Job;
use super::queue::until;

/// How often a sync pass runs.
pub const SYNC_EVERY: Duration = Duration::from_mins(1);
/// How often held entries are checked for a second copy.
pub const HOLD_CHECK: Duration = Duration::from_mins(10);
/// The most held entries one check asks about.
pub const MAX_HOLD_CHECKS: usize = 100;
/// A want no source had is tried again after this long.
pub const UNAVAILABLE_BACKOFF: Duration = Duration::from_mins(10);
/// The most wants remembered as unavailable.
const MAX_BACKED_OFF: usize = 10_000;
/// The fill permits a sync leaves to readers.
const FREE_PERMITS: usize = 2;

/// How a sync pass ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PassEnd {
    /// Nothing more to sync now.
    CaughtUp,
    /// The backend does not answer.
    Down,
    /// The backend has no sync calls.
    NoRoute,
    /// The local tier had no room.
    Full,
    /// A node with a backing store waits for its persists.
    Budget,
    /// The fills were busy.
    Busy,
    /// The node stops.
    Stopped,
}

/// What a sync pass did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Pass {
    pub end: PassEnd,
    pub done: usize,
    pub skipped: usize,
}

fn backed_off(node: &Node, cid: &str) -> bool {
    node.sync_backoff
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(cid)
        .is_some_and(|at| at.elapsed() < UNAVAILABLE_BACKOFF)
}

fn back_off(node: &Node, cid: &str) {
    let mut backed = node
        .sync_backoff
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if backed.len() >= MAX_BACKED_OFF {
        backed.retain(|_, at| at.elapsed() < UNAVAILABLE_BACKOFF);
    }
    if backed.len() < MAX_BACKED_OFF {
        backed.insert(cid.to_owned(), Instant::now());
    }
}

/// Queue a sync report.
fn report(node: &Node, job: &Job) -> anyhow::Result<()> {
    node.local.catalog.enqueue(job)?;
    node.queue_wake.notify_one();
    Ok(())
}

/// Skip a want: report it and count it.
fn skip(node: &Node, pass: &mut Pass, cid: &str) -> anyhow::Result<()> {
    report(
        node,
        &Job::SyncSkipped {
            cid: cid.to_owned(),
        },
    )?;
    pass.skipped += 1;
    Ok(())
}

/// One sync pass: the wants, page by page to the last.
///
/// # Errors
/// A catalog failure.
pub async fn pass(node: &Arc<Node>, stopped: &watch::Receiver<bool>) -> anyhow::Result<Pass> {
    let half = node.local.limit() / 2;
    let mut stopping = stopped.clone();
    let mut pass = Pass {
        end: PassEnd::CaughtUp,
        done: 0,
        skipped: 0,
    };
    let mut taken = 0_u64;
    let mut handled = HashSet::new();
    let mut after: Option<String> = None;
    loop {
        let page = match node.api().sync_wants(MAX_WANTS, after.as_deref()).await {
            Ok(page) => page,
            Err(CallError::Unavailable) => {
                pass.end = PassEnd::Down;
                return Ok(pass);
            }
            Err(CallError::Refused { status, code }) => {
                if status == 404 || code == NO_ROUTE {
                    node.warn_hourly(
                        "no_sync",
                        "the backend has no artifact sync calls; this node syncs nothing",
                    );
                    pass.end = PassEnd::NoRoute;
                } else {
                    tracing::info!(status, %code, "the backend refused the artifact sync wants");
                    pass.end = PassEnd::Down;
                }
                return Ok(pass);
            }
        };
        for want in page.wants {
            if handled.contains(&want.cid) || backed_off(node, &want.cid) {
                continue;
            }
            if *stopped.borrow() {
                pass.end = PassEnd::Stopped;
                return Ok(pass);
            }
            handled.insert(want.cid.clone());
            let need = fill::disk_bytes(want.kind, want.bytes);
            if want.bytes > node.limits.max_object_bytes || need > half {
                skip(node, &mut pass, &want.cid)?;
                continue;
            }
            if node.backing.is_none() {
                if taken.saturating_add(need) > half {
                    skip(node, &mut pass, &want.cid)?;
                    continue;
                }
            } else if node.local.catalog.unpersisted_bytes()?.saturating_add(need) > half {
                pass.end = PassEnd::Budget;
                return Ok(pass);
            }
            while node.fills.available_permits() < FREE_PERMITS {
                // Each permit given back wakes it ([`fill::Permit`]).
                tokio::select! {
                    () = node.fill_wake.notified() => {}
                    () = until(&mut stopping) => {
                        pass.end = PassEnd::Stopped;
                        return Ok(pass);
                    }
                }
            }
            let local = node.local.is_local(&want.cid)?;
            match fill::ensure_local(node, &want.cid, Purpose::Sync).await {
                Ok(()) => {
                    if !local {
                        taken = taken.saturating_add(need);
                    }
                    report(
                        node,
                        &Job::Synced {
                            cid: want.cid.clone(),
                        },
                    )?;
                    pass.done += 1;
                }
                Err(FillError::NotAdmitted) => skip(node, &mut pass, &want.cid)?,
                Err(FillError::Unavailable) => back_off(node, &want.cid),
                Err(FillError::Busy) => {
                    pass.end = PassEnd::Busy;
                    return Ok(pass);
                }
                Err(FillError::Full) => {
                    pass.end = PassEnd::Full;
                    return Ok(pass);
                }
            }
        }
        match page.next {
            Some(next) => after = Some(next),
            None => return Ok(pass),
        }
    }
}

/// Release the holds of entries that have a second copy now. Returns how
/// many were released.
///
/// # Errors
/// A catalog failure.
pub async fn release_holds(node: &Node) -> anyhow::Result<usize> {
    let mut released = 0;
    for cid in node.local.catalog.held(MAX_HOLD_CHECKS)? {
        let info = match node.api().object(&cid).await {
            Ok(info) => info,
            Err(CallError::Unavailable) => break,
            // Not known yet: its completion is still queued.
            Err(CallError::Refused { .. }) => continue,
        };
        let copied = info.holders.iter().any(|holder| {
            holder.tier == "backing" || (holder.tier == "local" && holder.node_id != node.node_id)
        });
        if copied {
            node.local.catalog.set_held_until(&cid, None)?;
            tracing::info!(%cid, "an upload has a second copy; its hold is released");
            released += 1;
        }
    }
    Ok(released)
}

/// The sync passes until the node stops, one every `every`. A stop drops
/// the pass in progress: its reports are queued as each CID ends, and the
/// next start's pass takes the rest.
pub async fn run(node: Arc<Node>, mut stopped: watch::Receiver<bool>, every: Duration) {
    // A long pass is followed by one more, not by the ticks it missed.
    let mut passes = tokio::time::interval(every);
    passes.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = passes.tick() => {}
            () = node.sync_wake.notified() => {}
            () = until(&mut stopped) => return,
        }
        let watched = stopped.clone();
        let ended = tokio::select! {
            ended = pass(&node, &watched) => ended,
            () = until(&mut stopped) => return,
        };
        match ended {
            Ok(pass) if pass.done + pass.skipped > 0 => {
                tracing::info!(done = pass.done, skipped = pass.skipped, end = ?pass.end, "artifact sync pass");
            }
            Ok(_) => {}
            Err(error) => {
                tracing::warn!(error = %format!("{error:#}"), "an artifact sync pass failed");
            }
        }
    }
}

/// The hold checks until the node stops, one every `every`: a task beside
/// the sync's, so a long pass does not hold them up.
pub async fn check_holds(node: Arc<Node>, mut stopped: watch::Receiver<bool>, every: Duration) {
    let mut checks = tokio::time::interval(every);
    checks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = checks.tick() => {}
            () = until(&mut stopped) => return,
        }
        let released = tokio::select! {
            released = release_holds(&node) => released,
            () = until(&mut stopped) => return,
        };
        if let Err(error) = released {
            tracing::warn!(error = %format!("{error:#}"), "the artifact holds were not checked");
        }
    }
}
