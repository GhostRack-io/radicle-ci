//! The node's tasks, held so that a stop can end them ([`Tasks`]): its
//! loops, its listeners and each fill, every one started here and none by
//! another task that could end before it.
use std::collections::HashMap;
use std::future::{Future, poll_fn};
use std::sync::{Mutex, MutexGuard};
use std::task::{Context, Poll, ready};

use anyhow::Result;
use tokio::task::{Id, JoinError, JoinSet};

#[derive(Default)]
struct Held {
    set: JoinSet<Result<()>>,
    names: HashMap<Id, &'static str>,
    /// The first error a task ended with.
    error: Option<anyhow::Error>,
}

impl Held {
    /// Let go of a task that ended.
    fn let_go(&mut self, ended: Result<(Id, Result<()>), JoinError>) {
        let id = match ended {
            Ok((id, result)) => {
                if let Err(error) = result {
                    self.error.get_or_insert(error);
                }
                id
            }
            // Aborted, or a panic, which its hook printed.
            Err(error) => error.id(),
        };
        self.names.remove(&id);
    }

    /// Ready once no task is left.
    fn poll_ended(&mut self, context: &mut Context<'_>) -> Poll<()> {
        while let Some(ended) = ready!(self.set.poll_join_next_with_id(context)) {
            self.let_go(ended);
        }
        Poll::Ready(())
    }
}

/// The node's running tasks, by what they are for.
#[derive(Default)]
pub struct Tasks(Mutex<Held>);

impl Tasks {
    fn held(&self) -> MutexGuard<'_, Held> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Start a task.
    pub fn spawn(&self, name: &'static str, task: impl Future<Output = ()> + Send + 'static) {
        self.spawn_fallible(name, async {
            task.await;
            Ok(())
        });
    }

    /// Start a task whose error the stop returns ([`Self::take_error`]).
    pub fn spawn_fallible(
        &self,
        name: &'static str,
        task: impl Future<Output = Result<()>> + Send + 'static,
    ) {
        let mut held = self.held();
        // Those that ended go first, so fills never pile up here.
        while let Some(ended) = held.set.try_join_next_with_id() {
            held.let_go(ended);
        }
        let id = held.set.spawn(task).id();
        held.names.insert(id, name);
    }

    /// Until no task is left.
    pub async fn ended(&self) {
        poll_fn(|context| self.held().poll_ended(context)).await;
    }

    /// What the tasks still running are for, each once.
    pub fn running(&self) -> Vec<&'static str> {
        let mut names: Vec<_> = self.held().names.values().copied().collect();
        names.sort_unstable();
        names.dedup();
        names
    }

    /// End every task at its next wait.
    pub fn abort(&self) {
        self.held().set.abort_all();
    }

    /// The first error a task ended with.
    pub fn take_error(&self) -> Option<anyhow::Error> {
        self.held().error.take()
    }
}

#[cfg(test)]
mod tests {
    use super::Tasks;
    use std::time::Duration;

    #[tokio::test]
    async fn ended_tasks_are_let_go_and_the_rest_are_named_and_aborted() {
        let tasks = Tasks::default();
        for _ in 0..50 {
            tasks.spawn("fill", async {});
            tokio::task::yield_now().await;
        }
        assert!(tasks.held().names.len() < 5);
        tasks.spawn_fallible("listener", async { anyhow::bail!("no listener") });
        tasks.spawn("queue", std::future::pending());
        tasks.spawn("queue", std::future::pending());
        let waited = tokio::time::timeout(Duration::from_millis(50), tasks.ended()).await;
        assert!(waited.is_err());
        assert_eq!(tasks.running(), ["queue"]);
        tasks.abort();
        tokio::time::timeout(Duration::from_secs(5), tasks.ended())
            .await
            .unwrap();
        assert!(tasks.running().is_empty());
        assert_eq!(tasks.take_error().unwrap().to_string(), "no listener");
    }
}
