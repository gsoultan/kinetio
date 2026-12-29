//! [`JoinSet`]: a group of spawned tasks, awaited in completion order.

use std::fmt;
use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering::*};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Wake, Waker};

use crate::atomic_waker::AtomicWaker;
use crate::task::{JoinError, JoinHandle, LocalTasks};

/// Tasks spawned on the current core and collected as they finish.
///
/// Dropping the set aborts the tasks still running, so a group of helpers
/// never outlives its owner.
///
/// Waiting costs the same for a set of a hundred thousand tasks as for one
/// of two: a task that finishes tells the set which one it is.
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
pub struct JoinSet<T> {
    len: usize,
    /// Tasks that finish on this thread.
    here: LocalTasks<T>,
    /// The others. Few sets have any.
    elsewhere: Option<Box<Elsewhere<T>>>,
    /// Who goes first when tasks of both kinds have finished.
    elsewhere_first: bool,
}

impl<T> Default for JoinSet<T> {
    fn default() -> Self {
        JoinSet {
            len: 0,
            here: LocalTasks::new(),
            elsewhere: None,
            elsewhere_first: false,
        }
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
        self.push(crate::spawn(future));
    }

    /// Add a task spawned elsewhere. A handle that gave its output already,
    /// because it was awaited to the end, is not added.
    pub fn push(&mut self, handle: JoinHandle<T>) {
        if handle.is_taken() {
            return;
        }
        self.len += 1;
        if let Err(handle) = self.here.insert(handle) {
            self.elsewhere
                .get_or_insert_with(Default::default)
                .insert(handle);
        }
    }

    /// Tasks not yet collected.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether every task was collected.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Wait for the next task to finish and return its output, or `None`
    /// when the set is empty. Tasks that had already finished when this is
    /// called come out in the order in which they finished, except that
    /// tasks of this core and tasks of others take turns.
    pub async fn join_next(&mut self) -> Option<Result<T, JoinError>> {
        poll_fn(|cx| self.poll_join_next(cx)).await
    }

    fn poll_join_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<T, JoinError>>> {
        if self.len == 0 {
            return Poll::Ready(None);
        }
        let mut finished = self.pop_finished();
        if finished.is_none() {
            self.here.watch(cx.waker());
            if let Some(elsewhere) = &mut self.elsewhere {
                elsewhere.finished.waker.register(cx.waker());
                // One may have finished before there was a waker to wake.
                finished = elsewhere.pop_finished();
            }
        }
        let Some(mut handle) = finished else {
            return Poll::Pending;
        };
        self.len -= 1;
        Pin::new(&mut handle).poll(cx).map(Some)
    }

    fn pop_finished(&mut self) -> Option<JoinHandle<T>> {
        let Some(elsewhere) = &mut self.elsewhere else {
            return self.here.pop_finished();
        };
        self.elsewhere_first = !self.elsewhere_first;
        if self.elsewhere_first {
            return elsewhere
                .pop_finished()
                .or_else(|| self.here.pop_finished());
        }
        self.here
            .pop_finished()
            .or_else(|| elsewhere.pop_finished())
    }

    /// Wait for every task, discarding outputs.
    pub async fn join_all(&mut self) {
        while self.join_next().await.is_some() {}
    }

    /// Abort every task still running. They are still collected by
    /// [`join_next`](Self::join_next), as `JoinError::Cancelled`.
    pub fn abort_all(&self) {
        self.here.abort_all();
        if let Some(elsewhere) = &self.elsewhere {
            elsewhere.abort_all();
        }
    }
}

impl<T> fmt::Debug for JoinSet<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JoinSet").field("len", &self.len).finish()
    }
}

/// Tasks that finish on other cores, and those that never started.
///
/// Each has a place, and a waker that says which place it is. The places and
/// their wakers are used again and again, so a set that is in use for long
/// does not allocate for each task.
struct Elsewhere<T> {
    places: Vec<(Option<JoinHandle<T>>, Arc<Place>)>,
    free: Vec<usize>,
    finished: Arc<Finished>,
}

struct Place {
    index: usize,
    /// Whether the place is in [`Finished::places`].
    reported: AtomicBool,
    finished: Arc<Finished>,
}

struct Finished {
    /// Places whose task has probably finished: the one that was there
    /// before may have reported late. Has room for all, so a core that
    /// reports never allocates.
    places: Mutex<std::collections::VecDeque<usize>>,
    waker: AtomicWaker,
}

impl Finished {
    fn lock(&self) -> MutexGuard<'_, std::collections::VecDeque<usize>> {
        // Nothing panics with the lock held.
        self.places.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl Wake for Place {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if !self.reported.swap(true, AcqRel) {
            self.finished.lock().push_back(self.index);
            self.finished.waker.wake();
        }
    }
}

impl<T> Default for Elsewhere<T> {
    fn default() -> Self {
        Elsewhere {
            places: Vec::new(),
            free: Vec::new(),
            finished: Arc::new(Finished {
                places: Mutex::new(Default::default()),
                waker: AtomicWaker::new(),
            }),
        }
    }
}

impl<T> Elsewhere<T> {
    /// Places kept for later, however few tasks there are.
    const KEEP: usize = 64;

    fn insert(&mut self, handle: JoinHandle<T>) {
        let index = self.free.pop().unwrap_or_else(|| self.add_place());
        let Some((slot, place)) = self.places.get_mut(index) else {
            return;
        };
        if slot.insert(handle).watch(&Waker::from(place.clone())) {
            place.wake_by_ref();
        }
    }

    fn add_place(&mut self) -> usize {
        let index = self.places.len();
        self.places.push((
            None,
            Arc::new(Place {
                index,
                reported: AtomicBool::new(false),
                finished: self.finished.clone(),
            }),
        ));
        let mut reported = self.finished.lock();
        let more = self.places.len() - reported.len();
        reported.reserve(more);
        index
    }

    fn pop_finished(&mut self) -> Option<JoinHandle<T>> {
        loop {
            let index = self.finished.lock().pop_front()?;
            let Some((slot, place)) = self.places.get_mut(index) else {
                continue;
            };
            // From here on the task reports again. This reads what it wrote
            // when it reported, so what it did before is visible.
            place.reported.swap(false, AcqRel);
            if let Some(handle) = slot.take_if(|h| h.is_finished()) {
                self.free.push(index);
                if self.free.len() == self.places.len() && self.places.len() > Self::KEEP {
                    *self = Elsewhere::default();
                }
                return Some(handle);
            }
        }
    }

    fn abort_all(&self) {
        for (slot, _) in &self.places {
            if let Some(handle) = slot {
                handle.abort();
            }
        }
    }
}

impl<T> Drop for Elsewhere<T> {
    fn drop(&mut self) {
        self.abort_all();
    }
}
