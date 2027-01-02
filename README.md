# kinetio

A thread-per-core async runtime for Linux, macOS, FreeBSD and Windows, built
on io_uring (with epoll, kqueue and IOCP backends) and written from scratch: no
dependencies, not even `libc` or `windows-sys`.

* **Thread-per-core, shared-nothing.** Each core is one pinned thread with its
  own run queue, io_uring ring, timers and task memory. Tasks need not be
  `Send`.
* **io_uring native.** One `io_uring_enter` per scheduler tick flushes every
  submission; registered buffers (`FixedBuf`) skip per-operation page pinning.
* **Zero allocation on hot paths.** Spawning, waking, timers and socket I/O
  allocate nothing after warmup (`tests/zero_alloc.rs` proves it).
* **No panics.** Failures are errors, never panics: a kernel that refuses
  I/O is retried with backoff and reported (`Stats::io_errors`,
  `Builder::on_io_error`), and misuse returns an error (see
  [Errors, not panics](docs/DESIGN.md#errors-not-panics)).
* **Low CPU.** An idle core sleeps in the kernel until I/O, a timer, or a
  cross-thread wake. Before that it polls for some microseconds, but only
  where it finds out that this gets enough more done (`Builder::spin`).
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

With the default `macros` feature:

```rust
#[kinetio::main]
async fn main() {
    kinetio::time::sleep(std::time::Duration::from_millis(5)).await;
}

#[kinetio::test]
async fn it_works() {
    assert_eq!(kinetio::spawn(async { 2 }).await.unwrap(), 2);
}
```

### hyper and axum

With the `hyper` feature, wrap a socket in `io::PollStream` and hand it to
hyper; `compat::HyperExecutor` spawns hyper's background tasks. See
`examples/hyper_hello.rs` and `examples/axum_hello.rs`
(`cargo run --release --features hyper --example axum_hello`). The
`tokio-io` feature adds `tokio::io::AsyncRead`/`AsyncWrite` for other
Tokio-based libraries.

For servers with many connections, `io::RingStream` implements the same
traits but sends all of a loop turn's reads and writes to the kernel in one
`io_uring_enter` (build the runtime with `Builder::buffer_ring`). With hyper
it serves 1.2–2.6x Tokio's requests and 1.04–1.37x Monoio's on 1 to 7 cores; see
[docs/BENCHMARKS.md](docs/BENCHMARKS.md#hyper-through-the-io_uring-queue-ringstream).

### gRPC with tonic

tonic's generated services are tower services, so hyper's HTTP/2
connection serves them on kinetio directly; `examples/grpc_hello.rs`
shows how (`cargo run --release --features hyper --example grpc_hello`).
It uses 19% less server CPU per call than `tonic::transport::Server` on
Tokio, with half the allocations.

## Performance

Single core each, same machine (4 vCPU VM), from [docs/BENCHMARKS.md](docs/BENCHMARKS.md):

| | kinetio | Tokio (current_thread) | Monoio |
|---|---:|---:|---:|
| spawn + join, CPU per task | **35.9 ns**, 0 allocs | 182.2 ns, 1 alloc | 51.5 ns, 1 alloc |
| yield, CPU per yield | **16.3 ns** | 114.9 ns | 61.8 ns |
| timeout armed and cancelled | **54–60 ns** | 399–436 ns | 58–60 ns |
| mpsc send + receive, same core | **15.6–17.6 ns** | 68.9–69.9 ns | – |
| 10k concurrent sleeps, CPU per sleep | **196 ns**, 0 allocs | 404 ns, 1 alloc | 344 ns, 1 alloc |
| TCP echo, 1 conn, requests/s | **31.7k** | 26.7k | 23.6k |
| TCP echo, 32 conns, server CPU per request | **13.1 µs** | 14.0 µs | 17.5 µs |
| `fs::metadata`, time per call | **0.29–0.32 µs**, 0 allocs | 3.8 µs, 2 allocs | 1.8 µs, 2 allocs |
| Unix datagram round trip | **1.51 µs**, 0 allocs | 2.57 µs | 1.97 µs, 4 allocs |
| bulk send, CPU per GiB (`write_all_zc`) | **280 ms** | 369 ms | 420 ms |
| gRPC (tonic), server CPU per call | **6.3 µs** | 7.8 µs | – |

HTTP/1.1 keep-alive with hyper, 64 connections, server on 1 core, 0 errors:
kinetio serves 149k to 163k requests/s with 5.9 to 6.6 µs of CPU per
request. Tokio serves 91k to 122k with 8.1 to 11.4 µs. About 80% of the
server's CPU in both is the kernel's TCP code; see
[docs/BENCHMARKS.md](docs/BENCHMARKS.md#http-with-hyper).

On 2 of the 4 cores, hyper on kinetio's `RingStream` serves 494k requests/s at
64 connections and 423k at 1000, against Tokio's 291k and 267k, with 36–39%
less CPU per request
([multi-core numbers](docs/BENCHMARKS.md#http-with-hyper-on-several-cores)).

In a plain TCP echo with clients that never sleep, kinetio answers 4 to 8% more
requests than Tokio with 8 and 100 connections on one core, 8 to 17% more on two,
and 2.4 times as many with a single connection. Tokio answers more on one core
with more connections than it can serve (4% with 1,000), but lets some of them
wait long for it. At low rates it needs 5 to 10% less CPU per request
([all numbers](docs/BENCHMARKS.md#servers-that-get-load-in-turn), also against
Monoio, compio, glommio and smol).

The TCP load generator shares the same 4 vCPUs, so those rows are bounded by
the clients and loopback TCP; see the notes in the benchmark file. That file
also has the epoll backend's numbers and a multi-core echo comparison
(kinetio one core per worker vs Tokio multi-thread vs Monoio per core).

## Signals

`kinetio::signal` delivers `SIGINT`, `SIGTERM` and friends as an async
stream, through the core's own driver (a `signalfd` on Linux, kqueue's
`EVFILT_SIGNAL` on macOS and FreeBSD), with no handler and no extra thread:

```rust
use kinetio::signal::{self, Signal, Signals};

// On the main thread, before any other thread starts.
signal::block(&[Signal::Interrupt, Signal::Terminate])?;
kinetio::try_block_on(async {
    let mut signals = Signals::new(&[Signal::Interrupt, Signal::Terminate])?;
    let sig = signals.recv().await?;
    println!("stopping on {sig:?}");
    Ok::<_, std::io::Error>(())
})??;
```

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

macOS shares the port but would give every connection to one listener, so
there kinetio hands them out itself, evenly over the listeners of the process.

On Linux, `net::TcpGroup` can instead hand each connection to the core
running on the CPU that received it, so it stays on one CPU:

```rust
let builder = kinetio::Builder::new();
let group = kinetio::net::TcpGroup::bind("0.0.0.0:8080", &builder.core_cpus())?;
builder.run(|core| {
    let listener = group.take(core).unwrap();
    async move { /* accept on this core's listener */ }
})?;
```

With clients on the server's CPUs, the best case, a 4-core echo serves 769k
requests/s this way against 261k with the kernel's hash
([numbers](docs/BENCHMARKS.md#steering-tcp-connections-by-cpu)). It helps only
when the network card spreads its queues over the same CPUs as the cores; if
packets arrive on one CPU, one core gets every connection. Measure with your
own traffic first.

### UDP on several cores

`UdpSocket::bind_reuseport` gives every core its own socket on one port,
like `TcpListener::bind_reuseport`; the kernel then picks a socket by
hashing the sender. (Not on macOS and FreeBSD, where one socket receives
everything: use one there.) On Linux, `net::UdpGroup` goes further: it binds one socket per
core and attaches a small BPF program that hands each datagram to the
socket of the core running on the CPU that received it, so a datagram
stays on one CPU from the NIC's interrupt to the reply.

```rust
let builder = kinetio::Builder::new();
let group = kinetio::net::UdpGroup::bind("0.0.0.0:9000", &builder.core_cpus())?;
builder.run(|core| {
    let socket = group.take(core).unwrap();
    async move { /* recv_from / send_to on this core's socket */ }
})?;
```

With clients on the server's CPUs (as with a NIC that spreads its queues
over them), a 4-core UDP echo serves about 1.0–1.1M requests/s with a
`UdpGroup` against 0.23–0.27M with hashed `SO_REUSEPORT` sockets, and
0.24–0.25M for Tokio
([numbers](docs/BENCHMARKS.md#udp-on-one-port-shared-by-several-cores)).

### Many datagrams per call

On Linux, `UdpSocket::send_segments` hands the kernel up to 64 datagrams at
once (`UDP_SEGMENT`), and after `set_gro(true)` `recv_segments` receives
datagrams that arrived together in one call (`UDP_GRO`). Sending 1200-byte
datagrams 16 at a time takes about 8 times less CPU per datagram over loopback
([numbers](docs/BENCHMARKS.md#many-udp-datagrams-per-call)). Elsewhere the same
calls work one datagram at a time.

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

The I/O set also has zero-copy send (`TcpStream::write_zc` and
`write_all_zc`, through `IORING_OP_SEND_ZC`), Unix datagram sockets
(`net::UnixDatagram`) and file metadata (`fs::metadata`,
`fs::symlink_metadata`, `File::metadata`, through `statx`). `fs::rename`,
`remove_file`, `remove_dir`, `create_dir`, `sync_dir` and `File::allocate` go
through the ring too, so a file can be replaced safely (written aside,
flushed, renamed) without blocking the core or allocating, and `fs::read_dir`
lists a directory of any size through one buffer. `TcpStream::send_file`
sends part of a file without copying it through the process (`sendfile`).
`fs::Watcher` waits for files and directories to change (inotify, on Linux),
so a program that follows a file sleeps until there is something to read.

Phase 3 adds the ecosystem: hyper and axum run on kinetio through
`io::PollStream` (features `hyper` and `tokio-io`), `#[kinetio::main]` and
`#[kinetio::test]` come from a dependency-free macro crate, and
`kinetio::stats()`, thread and park hooks, and `kinetio::topology` (NUMA
nodes, `Builder::cpus`) help with monitoring and placement.

For protocol clients (SMTP, IMAP and the like) kinetio now covers what
they used to take from Tokio: an asynchronous DNS resolver
(`net::lookup_host`, `net::lookup_mx`, `net::lookup_txt`,
`TcpStream::connect_host`) that reads
`/etc/resolv.conf` and `/etc/hosts` and never blocks a core; core-local
`sync::Semaphore`, `sync::Notify` and `sync::CancellationToken`;
`join!`, `select!` and `JoinSet`; and `io::BufStream` with `read_line`
over the `io::AsyncRead`/`io::AsyncWrite` traits, which `PollStream` and
`RingStream` implement.

Every change is tested on Linux x86_64 and aarch64 on both drivers, on
riscv64 under emulation, on macOS, FreeBSD and Windows, with randomised
cross-thread stress tests, under AddressSanitizer and ThreadSanitizer, with
the oldest supported Rust (1.80), and against the published API with
`cargo semver-checks` (see [docs/DESIGN.md](docs/DESIGN.md#testing-and-correctness)).

Requires Linux 5.11+ for io_uring, on x86_64, aarch64, riscv64 or
loongarch64. Where io_uring is
missing or blocked (older kernels, Docker's default seccomp profile) the
runtime falls back to epoll automatically. Pick one explicitly with
`Builder::driver(DriverKind::Epoll)` or `KINETIO_DRIVER=epoll`.

macOS and FreeBSD (12 or later) run on kqueue and Windows on I/O completion ports, behind the same
API. Unix sockets are Unix-only, and `bind_reuseport` is not available on
Windows; see [Known limits](docs/DESIGN.md#known-limits).

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in kinetio by you, as defined in the Apache-2.0 license, shall be
dual licensed as above, without any additional terms or conditions.
