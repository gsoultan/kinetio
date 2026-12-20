//! Running futures together on one task: [`join`], [`select`], and the
//! [`join!`](crate::join) and [`select!`](crate::select) macros built on them.
//!
//! None of these spawn or allocate: the futures are polled in place, inside
//! the task that awaits them.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

/// One of two values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Either<A, B> {
    /// The first.
    Left(A),
    /// The second.
    Right(B),
}

/// A future that is either still running or done with its output.
enum MaybeDone<F: Future> {
    Running(F),
    Done(F::Output),
    Taken,
}

impl<F: Future> MaybeDone<F> {
    /// Poll if still running. Returns whether it has an output.
    fn poll_once(self: Pin<&mut Self>, cx: &mut Context<'_>) -> bool {
        // SAFETY: the future inside `Running` is never moved out while
        // pinned: it is only replaced (dropped in place) by `Done`.
        let this = unsafe { self.get_unchecked_mut() };
        match this {
            MaybeDone::Running(f) => {
                // SAFETY: `f` lives inside a pinned `MaybeDone` and is not
                // moved until it is dropped in place below.
                let f = unsafe { Pin::new_unchecked(f) };
                match f.poll(cx) {
                    Poll::Ready(v) => {
                        *this = MaybeDone::Done(v);
                        true
                    }
                    Poll::Pending => false,
                }
            }
            MaybeDone::Done(_) => true,
            MaybeDone::Taken => true,
        }
    }

    fn take(self: Pin<&mut Self>) -> Option<F::Output> {
        // SAFETY: only `Done` (which holds no pinned future) is moved out.
        let this = unsafe { self.get_unchecked_mut() };
        match std::mem::replace(this, MaybeDone::Taken) {
            MaybeDone::Done(v) => Some(v),
            other => {
                *this = other;
                None
            }
        }
    }
}

/// Wait for both futures, polling them concurrently on this task.
pub fn join<A: Future, B: Future>(a: A, b: B) -> Join<A, B> {
    Join {
        a: MaybeDone::Running(a),
        b: MaybeDone::Running(b),
    }
}

/// Future of [`join`].
#[must_use = "futures do nothing unless awaited"]
pub struct Join<A: Future, B: Future> {
    a: MaybeDone<A>,
    b: MaybeDone<B>,
}

impl<A: Future, B: Future> std::fmt::Debug for Join<A, B> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Join").finish_non_exhaustive()
    }
}

impl<A: Future, B: Future> Future for Join<A, B> {
    type Output = (A::Output, B::Output);

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: structural pinning; neither field is moved out of `self`.
        let this = unsafe { self.get_unchecked_mut() };
        // SAFETY: as above, the fields stay where they are.
        let (mut a, mut b) = unsafe {
            (
                Pin::new_unchecked(&mut this.a),
                Pin::new_unchecked(&mut this.b),
            )
        };
        let da = a.as_mut().poll_once(cx);
        let db = b.as_mut().poll_once(cx);
        if da && db {
            if let (Some(x), Some(y)) = (a.take(), b.take()) {
                return Poll::Ready((x, y));
            }
        }
        Poll::Pending
    }
}

/// Wait for whichever future finishes first; the other is dropped. When
/// both are ready in the same poll, `a` wins: the order is biased, so put
/// the future that must not starve (a shutdown signal, say) first.
pub fn select<A: Future, B: Future>(a: A, b: B) -> Select<A, B> {
    Select { a, b }
}

/// Future of [`select`].
#[derive(Debug)]
#[must_use = "futures do nothing unless awaited"]
pub struct Select<A, B> {
    a: A,
    b: B,
}

impl<A: Future, B: Future> Future for Select<A, B> {
    type Output = Either<A::Output, B::Output>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: structural pinning; neither field is moved out of `self`.
        let this = unsafe { self.get_unchecked_mut() };
        // SAFETY: as above.
        if let Poll::Ready(v) = unsafe { Pin::new_unchecked(&mut this.a) }.poll(cx) {
            return Poll::Ready(Either::Left(v));
        }
        // SAFETY: as above.
        if let Poll::Ready(v) = unsafe { Pin::new_unchecked(&mut this.b) }.poll(cx) {
            return Poll::Ready(Either::Right(v));
        }
        Poll::Pending
    }
}

/// Wait for several futures at once and return all their outputs as a
/// tuple, in order. The futures run concurrently on the current task.
///
/// ```no_run
/// # kinetio::block_on(async {
/// let (a, b, c) = kinetio::join!(async { 1 }, async { "two" }, async { 3.0 });
/// # });
/// ```
#[macro_export]
macro_rules! join {
    ($a:expr $(,)?) => {
        ($a.await,)
    };
    ($a:expr, $b:expr $(,)?) => {
        $crate::future::join($a, $b).await
    };
    ($a:expr, $b:expr, $c:expr $(,)?) => {{
        let (a, (b, c)) = $crate::future::join($a, $crate::future::join($b, $c)).await;
        (a, b, c)
    }};
    ($a:expr, $b:expr, $c:expr, $d:expr $(,)?) => {{
        let (a, (b, (c, d))) =
            $crate::future::join($a, $crate::future::join($b, $crate::future::join($c, $d))).await;
        (a, b, c, d)
    }};
    ($a:expr, $b:expr, $c:expr, $d:expr, $e:expr $(,)?) => {{
        let (a, (b, (c, (d, e)))) = $crate::future::join(
            $a,
            $crate::future::join($b, $crate::future::join($c, $crate::future::join($d, $e))),
        )
        .await;
        (a, b, c, d, e)
    }};
}

/// Wait for the first of several futures and run its branch; the others are
/// dropped. Branches are polled in the order written, so the first ready
/// one wins (biased).
///
/// Each branch is `name = future => expression`, where `name` is bound to
/// that future's output inside its expression.
///
/// ```no_run
/// use std::time::Duration;
/// # kinetio::block_on(async {
/// let token = kinetio::sync::CancellationToken::new();
/// let r = kinetio::select! {
///     _c = token.cancelled() => None,
///     v = async { 42 } => Some(v),
///     _t = kinetio::time::sleep(Duration::from_secs(1)) => None,
/// };
/// # });
/// ```
#[macro_export]
macro_rules! select {
    (@futs $f:expr) => { $crate::future::select($f, ::core::future::pending::<::core::convert::Infallible>()) };
    (@futs $f:expr, $($rest:expr),+) => { $crate::future::select($f, $crate::select!(@futs $($rest),+)) };
    (@arms $o:expr; $v:pat = $f:expr => $b:expr) => {
        match $o {
            $crate::future::Either::Left($v) => $b,
            $crate::future::Either::Right(never) => match never {},
        }
    };
    (@arms $o:expr; $v:pat = $f:expr => $b:expr, $($rest:tt)+) => {
        match $o {
            $crate::future::Either::Left($v) => $b,
            $crate::future::Either::Right(rest) => $crate::select!(@arms rest; $($rest)+),
        }
    };
    ($($v:pat = $f:expr => $b:expr),+ $(,)?) => {{
        let __out = $crate::select!(@futs $($f),+).await;
        $crate::select!(@arms __out; $($v = $f => $b),+)
    }};
}
