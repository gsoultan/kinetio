//! Glue for the wider async ecosystem, behind optional features. Without
//! them kinetio has no dependencies at all.
//!
//! * `tokio-io`: [`PollStream`] implements `tokio::io::AsyncRead` and
//!   `AsyncWrite`, so codecs and libraries written against Tokio's I/O
//!   traits work on kinetio sockets. Only the traits are used, not Tokio's
//!   runtime.
//! * `hyper`: [`PollStream`] implements `hyper::rt::Read` and `Write`, and
//!   [`HyperExecutor`] lets hyper spawn its background tasks on the current
//!   core, so hyper (and axum, through `hyper-util`) can serve on kinetio.

#[cfg(any(feature = "tokio-io", feature = "hyper"))]
use crate::sys::AsRawSource;
#[cfg(any(feature = "tokio-io", feature = "hyper"))]
use std::io;
#[cfg(any(feature = "tokio-io", feature = "hyper"))]
use std::pin::Pin;
#[cfg(any(feature = "tokio-io", feature = "hyper"))]
use std::task::{Context, Poll};

#[cfg(any(feature = "tokio-io", feature = "hyper"))]
use crate::io::{PollStream, RingStream};

#[cfg(feature = "tokio-io")]
impl<S: AsRawSource> tokio::io::AsyncRead for PollStream<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        // SAFETY: `poll_read_uninit` only writes initialised bytes into the slice, never
        // de-initialises it.
        let n = std::task::ready!(this.poll_read_uninit(cx, unsafe { buf.unfilled_mut() }))?;
        // SAFETY: `poll_read_uninit` returned `Ok(n)`, so it initialised the first `n` unfilled
        // bytes.
        unsafe { buf.assume_init(n) };
        buf.advance(n);
        Poll::Ready(Ok(()))
    }
}

#[cfg(feature = "tokio-io")]
impl<S: AsRawSource> tokio::io::AsyncWrite for PollStream<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.get_mut().poll_write(cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.get_mut().poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.get_mut().poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.get_mut().poll_shutdown(cx)
    }
}

#[cfg(feature = "hyper")]
impl<S: AsRawSource> hyper::rt::Read for PollStream<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        mut buf: hyper::rt::ReadBufCursor<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        // SAFETY: as for `tokio::io::AsyncRead` above: `poll_read_uninit` only writes into the
        // slice.
        let n = std::task::ready!(this.poll_read_uninit(cx, unsafe { buf.as_mut() }))?;
        // SAFETY: the first `n` bytes of the cursor were just filled.
        unsafe { buf.advance(n) };
        Poll::Ready(Ok(()))
    }
}

#[cfg(feature = "hyper")]
impl<S: AsRawSource> hyper::rt::Write for PollStream<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.get_mut().poll_write(cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.get_mut().poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.get_mut().poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.get_mut().poll_shutdown(cx)
    }
}

#[cfg(feature = "tokio-io")]
impl<S: AsRawSource> tokio::io::AsyncRead for RingStream<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        // SAFETY: `poll_read_uninit` only writes initialised bytes into the slice, never
        // de-initialises it.
        let n = std::task::ready!(this.poll_read_uninit(cx, unsafe { buf.unfilled_mut() }))?;
        // SAFETY: `poll_read_uninit` returned `Ok(n)`, so it initialised the first `n` unfilled
        // bytes.
        unsafe { buf.assume_init(n) };
        buf.advance(n);
        Poll::Ready(Ok(()))
    }
}

#[cfg(feature = "tokio-io")]
impl<S: AsRawSource> tokio::io::AsyncWrite for RingStream<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.get_mut().poll_write(cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.get_mut().poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.get_mut().poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.get_mut().poll_shutdown(cx)
    }
}

#[cfg(feature = "hyper")]
impl<S: AsRawSource> hyper::rt::Read for RingStream<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        mut buf: hyper::rt::ReadBufCursor<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        // SAFETY: as for `tokio::io::AsyncRead` above: `poll_read_uninit` only writes into the
        // slice.
        let n = std::task::ready!(this.poll_read_uninit(cx, unsafe { buf.as_mut() }))?;
        // SAFETY: the first `n` bytes of the cursor were just filled.
        unsafe { buf.advance(n) };
        Poll::Ready(Ok(()))
    }
}

#[cfg(feature = "hyper")]
impl<S: AsRawSource> hyper::rt::Write for RingStream<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.get_mut().poll_write(cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.get_mut().poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.get_mut().poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.get_mut().poll_shutdown(cx)
    }
}

/// A hyper executor that spawns on the current kinetio core. The futures
/// need not be `Send`.
#[cfg(feature = "hyper")]
#[derive(Clone, Copy, Debug, Default)]
pub struct HyperExecutor;

#[cfg(feature = "hyper")]
impl<F> hyper::rt::Executor<F> for HyperExecutor
where
    F: std::future::Future + 'static,
{
    fn execute(&self, fut: F) {
        // Detached: the task runs to completion on its own.
        drop(crate::spawn(fut));
    }
}
