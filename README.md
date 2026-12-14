# kinetio

A thread-per-core async runtime for Linux, built on io_uring and written from
scratch: no dependencies, not even `libc`.

* **Thread-per-core, shared-nothing.** Each core is one pinned thread with its
  own run queue, io_uring ring, timers and task memory. Tasks need not be
  `Send`.
* **io_uring native.** One `io_uring_enter` per scheduler tick flushes every
  submission; registered buffers (`FixedBuf`) skip per-operation page pinning.
* **Zero allocation on hot paths.** Spawning, waking, timers and socket I/O
  allocate nothing after warmup (`tests/zero_alloc.rs` proves it).
* **Low CPU.** No busy polling: an idle core sleeps in the kernel until I/O, a
  timer, or a cross-thread wake.
* **CPU-bound work handled.** `spawn_blocking` keeps heavy or blocking work
  off the cores.

## Example

```rust
use kinetio::net::TcpListener;

fn main() {
    // One runtime per core; every core owns a listener on the same port.
    kinetio::Builder::new()
        .run(|_core| async {
            let listener = TcpListener::bind_reuseport("0.0.0.0:8080").unwrap();
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                kinetio::spawn(async move {
                    let mut buf = Vec::with_capacity(4096);
                    loop {
                        buf.clear();
                        let (res, b) = stream.read(buf).await;
                        if !matches!(res, Ok(n) if n > 0) { break; }
                        let (res, b) = stream.write_all(b).await;
                        if res.is_err() { break; }
                        buf = b;
                    }
                });
            }
        })
        .unwrap();
}
```

## Performance

Single core each, same machine (4 vCPU VM), from [docs/BENCHMARKS.md](docs/BENCHMARKS.md):

| | kinetio | Tokio (current_thread) | Monoio |
|---|---:|---:|---:|
| spawn + join, CPU per task | **41.5 ns**, 0 allocs | 182.1 ns, 1 alloc | 50.1 ns, 1 alloc |
| yield, CPU per yield | **24.4 ns** | 106.9 ns | 62.7 ns |
| 10k concurrent sleeps, CPU per sleep | **196 ns**, 0 allocs | 404 ns, 1 alloc | 344 ns, 1 alloc |
| TCP echo, 1 conn, requests/s | **31.7k** | 26.7k | 23.6k |
| TCP echo, 32 conns, server CPU per request | **13.1 µs** | 14.0 µs | 17.5 µs |

The TCP load generator shares the same 4 vCPUs, so those rows are bounded by
the clients and loopback TCP; see the notes in the benchmark file. That file
also has the epoll backend's numbers and a multi-core echo comparison
(kinetio one core per worker vs Tokio multi-thread vs Monoio per core).

## Multi-core

`Builder::run` starts one pinned thread per CPU, each with its own executor,
its own io_uring (or epoll) instance and, typically, its own `SO_REUSEPORT`
listener. Tasks never migrate on their own; `spawn_on(core, || fut)` moves
work to a chosen core.

```rust
kinetio::Builder::new().run(|core| async move {
    let listener = kinetio::net::TcpListener::bind_reuseport("0.0.0.0:8080").unwrap();
    loop {
        let (stream, _) = listener.accept().await.unwrap();
        kinetio::spawn(async move { /* handle stream on this core */ });
    }
})?;
```

## Status

Phase 1 of the [design](docs/DESIGN.md): executor, io_uring driver, timers,
TCP, registered buffers, blocking pool and multi-core launcher. Phase 2 so
far adds an epoll backend, multishot accept (`TcpListener::incoming`) and
receives into a shared per-core buffer pool (`TcpStream::recv_stream` with
`Builder::buffer_ring`), so idle connections hold no read buffer and
small messages share one buffer. With 10,000 idle connections a kinetio
server uses 0.6–0.7 KiB per connection, against 4.5–4.8 KiB for Tokio and
Monoio ([benchmarks](docs/BENCHMARKS.md)). `spawn_balanced` spreads uneven
load: unstarted tasks go to whichever core is free first, which matches
Tokio's work stealing on a skewed load and runs about 3.8x faster than
keeping the work on one core. `sync::mpsc` and `sync::oneshot` pass values
between tasks and cores without allocating, 2.3–4.3x faster than Tokio's.
Timers run on a hierarchical timing wheel (about 4.4x less CPU per sleep
than Tokio), and UDP, Unix sockets and files (`kinetio::fs`) are in.
Tokio-compatible I/O traits are next.

Requires Linux 5.11+ for io_uring (x86_64 or aarch64). Where io_uring is
missing or blocked (older kernels, Docker's default seccomp profile) the
runtime falls back to epoll automatically. Pick one explicitly with
`Builder::driver(DriverKind::Epoll)` or `KINETIO_DRIVER=epoll`.

## License

MIT OR Apache-2.0
