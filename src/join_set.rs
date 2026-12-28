//! [`JoinSet`]: a group of spawned tasks, awaited in completion order.

use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::task::Poll;

use crate::task::{JoinError, JoinHandle};

/// Tasks spawned on the current core and collected as they finish.
///
/// Dropping the set aborts the tasks still running, so a group of helpers
/// never outlives its owner.
///
/// ```no_run
/// # kinetio::block_on(async {
/// let mut set = kinetio::JoinSet::new();
/// for i in 0..4 {
///     set.spawn(async move { i * 2 });
/// }
/// while let Some(r) = set.join_next().await {
///     let _doubled = r?;
/// }
/// # Ok::<(), kinetio::JoinError>(())
/// # });
/// ```
#[derive(Debug)]
pub struct JoinSet<T> {
    tasks: Vec<JoinHandle<T>>,
}

impl<T> Default for JoinSet<T> {
    fn default() -> Self {
        JoinSet { tasks: Vec::new() }
    }
}

impl<T: 'static> JoinSet<T> {
    /// An empty set.
    pub fn new() -> JoinSet<T> {
        JoinSet::default()
    }

    /// Spawn `future` on the current core and add it to the set.
    pub fn spawn<F>(&mut self, future: F)
    where
        F: Future<Output = T> + 'static,
    {
        self.tasks.push(crate::spawn(future));
    }

    /// Add a task spawned elsewhere.
    pub fn push(&mut self, handle: JoinHandle<T>) {
        self.tasks.push(handle);
    }

    /// Tasks not yet collected.
    pub fn len(&self) -> usize {
        self.tasks.len()
    }

    /// Whether every task was collected.
    pub fn is_empty(&self) -> bool {
        self.tasks.is_empty()
    }

    /// Wait for the next task to finish and return its output, or `None`
    /// when the set is empty. Tasks that had already finished when this is
    /// called come out in no particular order.
    pub async fn join_next(&mut self) -> Option<Result<T, JoinError>> {
        if self.tasks.is_empty() {
            return None;
        }
        poll_fn(|cx| {
            for i in 0..self.tasks.len() {
                let Some(h) = self.tasks.get_mut(i) else {
                    break;
                };
                if let Poll::Ready(r) = Pin::new(h).poll(cx) {
                    self.tasks.swap_remove(i);
                    return Poll::Ready(Some(r));
                }
            }
            Poll::Pending
        })
        .await
    }

    /// Wait for every task, discarding outputs.
    pub async fn join_all(&mut self) {
        while self.join_next().await.is_some() {}
    }

    /// Abort every task still running. They are still collected by
    /// [`join_next`](Self::join_next), as `JoinError::Cancelled`.
    pub fn abort_all(&self) {
        for h in &self.tasks {
            h.abort();
        }
    }
}

impl<T> Drop for JoinSet<T> {
    fn drop(&mut self) {
        for h in &self.tasks {
            h.abort();
        }
    }
}
