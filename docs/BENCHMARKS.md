# Benchmarks

Run on 2026-12-14 in a 4-vCPU Linux 6.18.44-fc-v1607 cloud VM, Rust 1.97.0, release build with fat LTO. Compared against tokio 1.54.2 and monoio 0.2.4. One run each; treat differences under about 10% as noise.

Reproduce with `cd bench && cargo run --release`.

**How to read the TCP rows.** The load generator is a fixed set of blocking client threads, identical for every runtime, on the same 4 vCPUs as the server, so requests/s is capped by the clients and by loopback TCP rather than by the runtime. "Server CPU/request" is the server thread's user + system time divided by the requests it served, and includes the kernel's TCP work for that thread. It is the most runtime-sensitive TCP number here.

## spawn + join (2000000 tasks, batches of 1000)

| runtime | time/task | CPU/task | allocs/task |
|---|---:|---:|---:|
| kinetio | 43.5 ns | 41.5 ns | 0.00 |
| tokio (current_thread) | 185.4 ns | 182.1 ns | 1.00 |
| monoio (io_uring) | 52.1 ns | 50.1 ns | 1.00 |

## yield_now (2000000 yields)

| runtime | time/yield | CPU/yield | allocs/yield |
|---|---:|---:|---:|
| kinetio | 24.5 ns | 24.4 ns | 0.00 |
| tokio (current_thread) | 108.8 ns | 106.9 ns | 0.00 |
| monoio (io_uring) | 63.6 ns | 62.7 ns | 0.00 |

## timers (10000 concurrent 1 ms sleeps, 10 rounds)

| runtime | time/sleep | CPU/sleep | allocs/sleep |
|---|---:|---:|---:|
| kinetio | 250.7 ns | 196.0 ns | 0.00 |
| tokio (current_thread) | 529.4 ns | 403.8 ns | 1.00 |
| monoio (io_uring) | 455.4 ns | 344.4 ns | 1.00 |

## TCP echo, 64-byte messages, 1 connection(s), server on 1 pinned core

| runtime | requests/s | p50 | p99 | server CPU/request | server allocs/request |
|---|---:|---:|---:|---:|---:|
| kinetio | 31735 | 29.9 µs | 62.0 µs | 16.27 µs | 0.0001 |
| tokio (current_thread) | 26689 | 31.6 µs | 80.9 µs | 18.46 µs | 0.0001 |
| monoio (io_uring) | 23614 | 40.7 µs | 81.1 µs | 22.58 µs | 0.0001 |

## TCP echo, 64-byte messages, 32 connection(s), server on 1 pinned core

| runtime | requests/s | p50 | p99 | server CPU/request | server allocs/request |
|---|---:|---:|---:|---:|---:|
| kinetio | 76503 | 395.9 µs | 645.0 µs | 13.12 µs | 0.0002 |
| tokio (current_thread) | 71338 | 412.2 µs | 851.4 µs | 13.96 µs | 0.0003 |
| monoio (io_uring) | 56565 | 566.6 µs | 646.6 µs | 17.51 µs | 0.0006 |

## Phase 2: epoll backend and multi-core

A later run on the same VM, with the `kinetio (epoll)` rows added. The VM
was noisier than in the run above (compare the Tokio and Monoio rows across
the two), so compare rows within one table, not across tables.

### TCP echo, 64-byte messages, 1 connection, server on 1 pinned core

| runtime | requests/s | p50 | p99 | server CPU/request |
|---|---:|---:|---:|---:|
| kinetio (io_uring) | 22131 | 43.3 µs | 104.5 µs | 23.30 µs |
| kinetio (epoll) | 24448 | 38.5 µs | 90.8 µs | 21.31 µs |
| tokio (current_thread) | 21411 | 44.7 µs | 103.8 µs | 22.04 µs |
| monoio (io_uring) | 22145 | 43.2 µs | 94.9 µs | 22.82 µs |

### TCP echo, 64-byte messages, 32 connections, server on 1 pinned core

| runtime | requests/s | p50 | p99 | server CPU/request |
|---|---:|---:|---:|---:|
| kinetio (io_uring) | 61963 | 541.7 µs | 660.6 µs | 15.84 µs |
| kinetio (epoll) | 55820 | 569.1 µs | 682.3 µs | 17.89 µs |
| tokio (current_thread) | 74618 | 380.3 µs | 1042.8 µs | 13.21 µs |
| monoio (io_uring) | 60380 | 476.3 µs | 1131.2 µs | 16.68 µs |

### 10k concurrent sleeps (quick run)

| runtime | CPU/sleep | allocs/sleep |
|---|---:|---:|
| kinetio (io_uring) | 336.9 ns | 0 |
| kinetio (epoll) | 286.1 ns | 0 |
| tokio (current_thread) | 617.4 ns | 1 |
| monoio (io_uring) | 629.9 ns | 1 |

### TCP echo across cores: 64 connections, server on 2 pinned cores, clients on the other 2

`cargo run --release -- multi`. kinetio runs one pinned core per worker
through `Builder::run` with an `SO_REUSEPORT` listener per core; Tokio runs
its work-stealing multi-thread runtime with 2 pinned workers and one shared
listener; Monoio runs one runtime per pinned thread with an `SO_REUSEPORT`
listener each. Three 5-second runs; the median run per runtime is shown.

| runtime | requests/s | p50 | p99 | server CPU/request |
|---|---:|---:|---:|---:|
| kinetio (io_uring, per core) | 258854 | 226.1 µs | 663.6 µs | 7.33 µs |
| kinetio (epoll, per core) | 238819 | 231.9 µs | 850.8 µs | 7.21 µs |
| tokio (multi_thread) | 269570 | 225.5 µs | 554.5 µs | 7.00 µs |
| monoio (io_uring, per core) | 231635 | 259.5 µs | 691.7 µs | 8.39 µs |

On this 4-vCPU machine the multi-core test is bound by the two client
cores: 64 blocking client threads saturate them, and every runtime peaks
at about 260–275k requests/s. Individual runs varied by up to 2x (Tokio
ranged from 109k to 274k), so these rows show that all four scale to
2 cores, not which one scales best. Separating them needs a machine with
more cores, or the load generator on a second machine.

## Load: 100 to 5000 connections, server in its own process

`cargo run --release -- load` (`CONNS=100,1000,5000`, `WORKERS=1`). The
server runs as a separate process (`kinetio-bench serve <runtime>`) so its
CPU and memory come from `/proc/<pid>` alone. The load generator is
runtime-neutral: plain non-blocking sockets on raw epoll, one thread on
each of the 3 other CPUs, closed loop per connection (send 64 bytes, wait
for the echo, verify it, repeat). Every connect failure, reset, EOF and
corrupted echo counts as an error. Tokio runs its multi-thread runtime
with one worker. Two 3-second runs; the second is shown.

| connections | runtime | requests/s | p50 | p99 | server CPU/request | server RSS/connection | errors |
|---:|---|---:|---:|---:|---:|---:|---:|
| 100 | kinetio (io_uring) | 126039 | 716 µs | 2125 µs | 7.64 µs | 5.2 KiB | 0 |
| 100 | kinetio (epoll) | 122785 | 805 µs | 1380 µs | 8.06 µs | 4.6 KiB | 0 |
| 100 | tokio (multi_thread) | 109245 | 791 µs | 2184 µs | 9.03 µs | 4.8 KiB | 0 |
| 100 | monoio (io_uring) | 120456 | 791 µs | 2030 µs | 8.22 µs | 4.8 KiB | 0 |
| 1000 | kinetio (io_uring) | 71748 | 12449 µs | 17280 µs | 13.75 µs | 3.0 KiB | 0 |
| 1000 | kinetio (epoll) | 100042 | 9980 µs | 14429 µs | 9.89 µs | 4.6 KiB | 0 |
| 1000 | tokio (multi_thread) | 91673 | 2202 µs | 162131 µs | 10.69 µs | 4.8 KiB | 0 |
| 1000 | monoio (io_uring) | 119639 | 7237 µs | 11951 µs | 7.58 µs | 2.5 KiB | 0 |
| 5000 | kinetio (io_uring) | 61363 | 80200 µs | 99837 µs | 15.21 µs | 4.7 KiB | 0 |
| 5000 | kinetio (epoll) | 59677 | 86820 µs | 115299 µs | 16.48 µs | 4.8 KiB | 0 |
| 5000 | tokio (multi_thread) | 78596 | 2677 µs | 939037 µs | 12.55 µs | 4.8 KiB | 0 |
| 5000 | monoio (io_uring) | 51416 | 100182 µs | 110086 µs | 16.98 µs | 4.3 KiB | 0 |

What this shows, and what it does not:

* No runtime produced an error at any load.
* At 100 connections kinetio leads on throughput and CPU per request.
* At 1000 and 5000 connections Tokio's total throughput is higher, but it
  gets there by starving connections: its p99 is 13 to 350 times its p50
  (939 ms at 5000 connections). kinetio and Monoio serve every connection
  in turn, so p50 and p99 stay close, which is what Little's law predicts
  for a fair server (5000 connections / 61k requests/s ≈ 82 ms).
  (kinetio no longer goes strictly in turn, see "The order of tasks".)
* Server CPU per request is noisy between runs (Monoio at 1000 connections
  moved from 13.0 µs to 7.6 µs between the two runs). Profiling shows over
  90% of the server's CPU in the kernel TCP stack for every runtime, and
  the largest single item (25–40%) is the loopback send waking a sleeping
  client thread, which is charged to the server. How often that happens
  depends on how a runtime orders its responses, not on how much work the
  runtime itself does, so these rows cannot rank the runtimes on CPU.
  Measuring that properly needs the load generator on another machine.
* Memory per connection is about 4.5–5 KiB for every runtime because
  every server here keeps a 4 KiB read buffer per connection.

### Shared receive buffers

The same load test with two more kinetio servers that receive through
`TcpStream::recv_stream` into a per-core pool of 1024 × 4 KiB buffers
(`Builder::buffer_ring`) and accept through `TcpListener::incoming`. On
io_uring the pool is a registered buffer ring with multishot receive and
multishot accept; on epoll the driver picks a pool buffer only for the
moment of the `recv`. Received buffers are echoed back without a copy.
One 3-second run:

| connections | runtime | requests/s | p50 | p99 | server CPU/request | server RSS/connection | server peak RSS | errors |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 1000 | kinetio (io_uring, 4 KiB per connection) | 87359 | 9.2 ms | 18.2 ms | 11.03 µs | 3.0 KiB | 8.1 MiB | 0 |
| 1000 | kinetio (io_uring, buffer ring) | 80025 | 7.7 ms | 49.3 ms | 12.00 µs | 4.8 KiB | 8.3 MiB | 0 |
| 1000 | kinetio (epoll, shared buffers) | 92659 | 10.8 ms | 16.2 ms | 10.68 µs | 4.7 KiB | 8.1 MiB | 0 |
| 1000 | tokio (multi_thread) | 66104 | 3.2 ms | 165.5 ms | 15.08 µs | 4.8 KiB | 7.9 MiB | 0 |
| 1000 | monoio (io_uring) | 74689 | 10.5 ms | 14.4 ms | 11.96 µs | 1.8 KiB | 7.8 MiB | 0 |
| 5000 | kinetio (io_uring, 4 KiB per connection) | 48637 | 102.0 ms | 107.7 ms | 19.46 µs | 4.7 KiB | 26.7 MiB | 0 |
| 5000 | kinetio (io_uring, buffer ring) | 65284 | 69.0 ms | 205.8 ms | 14.81 µs | **1.7 KiB** | **12.1 MiB** | 0 |
| 5000 | kinetio (epoll, shared buffers) | 63752 | 45.8 ms | 350.5 ms | 15.42 µs | **1.7 KiB** | **11.9 MiB** | 0 |
| 5000 | tokio (multi_thread) | 112100 | 1.8 ms | 906.1 ms | 8.89 µs | 4.8 KiB | 26.6 MiB | 0 |
| 5000 | monoio (io_uring) | 43006 | 109.7 ms | 117.2 ms | 20.77 µs | 4.2 KiB | 24.3 MiB | 0 |

At 5000 connections the shared pool cuts the server's peak memory from
about 26.7 MiB (every other server here) to 12 MiB, and raises kinetio's
throughput by about a third over its own per-connection-buffer server.
The 1000-connection rows show no memory difference because 1000 × 4 KiB
is about the pool's size. When every pool buffer is in use, receives wait
for one to come back instead of failing (the data waits in the socket),
which is where the higher p99 of the pooled servers comes from; a pool
with more, smaller buffers would shorten that wait for small messages.

#### Pool shape

The pool's total size matters less than its buffer count: with small
messages each receive takes a whole buffer, so more, smaller buffers keep
receivers from waiting. 5000 connections, kinetio on io_uring with the
buffer ring, same 4 MiB pool cut four ways (`POOL=count:size`):

| pool | requests/s | p50 | p99 | peak RSS | errors |
|---|---:|---:|---:|---:|---:|
| 1024 × 4 KiB | 77539 | 61.3 ms | 180.3 ms | 11.7 MiB | 0 |
| 4096 × 1 KiB | 65431 | 38.5 ms | 278.2 ms | 12.7 MiB | 0 |
| 8192 × 512 B | 79525 | 61.8 ms | 97.5 ms | 13.3 MiB | 0 |
| 16384 × 256 B | 79534 | 62.8 ms | 95.0 ms | 13.5 MiB | 0 |

#### Packing small messages into one buffer

> **Update:** io_uring no longer registers the ring with
> `IOU_PBUF_RING_INC`. The kernel does not say where in a shared buffer a
> receive landed, and inferring it from completion order corrupted data
> when many connections received at once
> (`tests/recv_integrity.rs`). On io_uring each receive now takes a whole
> buffer; epoll still packs. The io_uring row below predates the change.

A whole buffer per receive wastes most of it on small messages. The pool
now packs receives: on io_uring 6.12+ the buffer ring is registered with
`IOU_PBUF_RING_INC`, so the kernel keeps writing into the same buffer
until it is full, and the epoll driver does the same in user space. A
buffer goes back to the pool once every message in it has been dropped.
With packing, fewer and larger buffers work best, and the benchmark's
default is now 256 × 16 KiB (the same 4 MiB). One run, 5000 connections,
server on 1 core:

| 5000 connections | requests/s | p50 | p99 | server CPU/request | server RSS/connection | peak RSS | errors |
|---|---:|---:|---:|---:|---:|---:|---:|
| kinetio (io_uring, buffer ring) | 73746 | 66.6 ms | 96.6 ms | 12.93 µs | 1.2 KiB | 11.2 MiB | 0 |
| kinetio (epoll, shared buffers) | 61143 | 82.5 ms | 94.4 ms | 16.19 µs | **0.7 KiB** | **7.0 MiB** | 0 |
| tokio (multi_thread) | 99780 | 2.1 ms | 924.8 ms | 9.99 µs | 3.8 KiB | 26.7 MiB | 0 |
| monoio (io_uring) | 62592 | 34.0 ms | 42.5 ms | 13.79 µs | 1.9 KiB | 13.3 MiB | 0 |

Tokio keeps the highest request rate on this loopback test, at about 10x
kinetio's p99 and 2.4–3.8x its memory. As noted above, the CPU column here
is mostly the kernel's and does not rank the runtimes.

### Idle connections

`kinetio-bench idle` opens 10,000 connections, sends one 64-byte echo on
each, then measures the server's resident memory while they sit idle.
This is the cost of holding connections open (websockets, keep-alive,
long polling), and it is where the runtime, not the kernel, decides the
result:

| runtime | server RSS/connection | server RSS total | errors |
|---|---:|---:|---:|
| kinetio (io_uring, 4 KiB per connection) | 4.55 KiB | 47.9 MiB | 0 |
| kinetio (io_uring, buffer ring) | **0.74 KiB** | **10.6 MiB** | 0 |
| kinetio (epoll, shared buffers) | **0.64 KiB** | **9.6 MiB** | 0 |
| tokio (multi_thread) | 4.75 KiB | 49.6 MiB | 0 |
| monoio (io_uring) | 4.51 KiB | 47.4 MiB | 0 |

With the shared pool an idle kinetio connection costs 6.4–7.4x less memory
than one on Tokio or Monoio, because it holds no read buffer at all: the
remainder is the task, its socket state and the kernel's own socket.

## Uneven load across cores

`kinetio-bench uneven`: 20,000 CPU-bound jobs (about 10 µs of work, a
yield, then another 10 µs) all spawned from one core of a 4-core runtime.
Thread-per-core runtimes keep each task where it was spawned, so the other
three cores sit idle; `spawn_balanced` lets idle cores take unstarted
tasks instead. Monoio has no equivalent and runs on one core here.

| runtime | wall time | jobs/s | speed-up over one core | total CPU |
|---|---:|---:|---:|---:|
| kinetio, spawn (stays on core 0) | 260.9 ms | 76663 | 1.00x | 266.0 ms |
| kinetio, spawn_balanced | 68.5 ms | 291838 | **3.81x** | 263.6 ms |
| tokio multi_thread, spawn (work stealing) | 73.4 ms | 272623 | 3.56x | 277.3 ms |
| monoio, spawn (stays on core 0) | 272.9 ms | 73299 | 0.96x | 272.8 ms |

With tiny jobs (`ROUNDS=50`, well under a microsecond each) moving work
costs more than doing it, for kinetio and Tokio alike:

| runtime | wall time | jobs/s | total CPU |
|---|---:|---:|---:|
| kinetio, spawn (stays on core 0) | 7.8 ms | 2555751 | 10.8 ms |
| kinetio, spawn_balanced | 16.7 ms | 1195014 | 44.5 ms |
| tokio multi_thread, spawn (work stealing) | 16.4 ms | 1217752 | 45.3 ms |
| monoio, spawn (stays on core 0) | 21.5 ms | 932327 | 21.5 ms |

So plain `spawn` stays the default, and `spawn_balanced` is for work that
is large or unevenly spread.

## Channels

`kinetio-bench chan`: `kinetio::sync::mpsc` and `kinetio::sync::oneshot`
against Tokio's. kinetio's mpsc is a fixed ring of slots: a send is one
compare-and-swap and one swap, a receive needs no compare-and-swap, and
the receiver is woken only when it is waiting. A oneshot channel is one
block from the task-memory recycler. Neither allocates per message. Third
of three runs (cross-core rows varied by about 1.5x between runs; the
others by under 10%):

| test | runtime | time/message | CPU/message | messages/s | allocs/message |
|---|---|---:|---:|---:|---:|
| mpsc, same core, capacity 1024 | kinetio | 21.2 ns | 21.0 ns | 47.2 M/s | 0.00 |
| mpsc, same core, capacity 1024 | tokio (current_thread) | 66.9 ns | 65.6 ns | 14.9 M/s | 0.01 |
| mpsc, producer and consumer on 2 cores | kinetio | 43.0 ns | 76.8 ns | 23.2 M/s | – |
| mpsc, producer and consumer on 2 cores | tokio (multi_thread, 2 workers) | 184.6 ns | 252.8 ns | 5.4 M/s | – |
| oneshot: create, send from a new task, await | kinetio | 98.5 ns | 96.1 ns | 10.1 M/s | 0.00 |
| oneshot: create, send from a new task, await | tokio (current_thread) | 241.8 ns | 235.4 ns | 4.1 M/s | 2.00 |

Across the three runs kinetio was 3.2–3.4x faster on one core, 3.8–4.3x
across cores, and 2.3–2.7x on oneshot (which includes spawning a task).
Monoio has no channels of its own, so it is not in this table.

## Timing wheel

`kinetio-bench timer` after replacing the timer heap with a hierarchical
timing wheel. The first table is the same test as at the top of this file;
the second arms a 30-second `timeout` around work that finishes first and
cancels it, two million times, with 10,000 long sleeps armed throughout,
which is what a server does on every request.

| 10,000 concurrent 1 ms sleeps, 10 rounds | time/sleep | CPU/sleep | allocs/sleep |
|---|---:|---:|---:|
| kinetio (io_uring) | 253.1 ns | 121.3 ns | 0.00 |
| kinetio (epoll) | 270.7 ns | 128.8 ns | 0.00 |
| tokio (current_thread) | 621.5 ns | 533.0 ns | 1.00 |
| monoio (io_uring) | 594.4 ns | 508.4 ns | 1.00 |

| 2,000,000 timeouts armed and cancelled | time/timeout | CPU/timeout | allocs/timeout |
|---|---:|---:|---:|
| kinetio (io_uring) | 110.5 ns | 110.0 ns | 0.00 |
| kinetio (epoll) | 122.0 ns | 122.0 ns | 0.00 |
| tokio (current_thread) | 510.0 ns | 509.9 ns | 0.00 |
| monoio (io_uring) | 87.6 ns | 88.0 ns | 0.00 |

kinetio uses 4.2–4.4x less CPU per sleep than Tokio and Monoio, and arms
and cancels a timeout 4.6x faster than Tokio. Monoio is about 1.3x faster
than kinetio on the timeout test; closing that gap is open work.

## UDP

`kinetio-bench udp`: 64-byte datagrams echoed between two sockets on the
loopback, both in one runtime on one core. Median of five runs:

| runtime | time/round trip | allocs/round trip |
|---|---:|---:|
| kinetio (io_uring) | 2.50 µs | 0.00 |
| kinetio (epoll) | 3.28 µs | 0.00 |
| tokio (current_thread) | 3.46 µs | 0.00 |
| monoio (io_uring) | 2.81 µs | 8.00 |

Each round trip is four syscall-level operations through the kernel's UDP
stack, which takes most of the time. kinetio on io_uring is 1.4x faster
than Tokio and 1.1x faster than Monoio, and allocates nothing.

After 0.3.6 a send does without the ring if it can (docs/DESIGN.md), and the
epoll driver uses `sendto` and `recvfrom`. Medians of 9 runs in turn with the
version before, on 2027-01-01 on a 4-vCPU x86-64 VM that was slower than the one
above:

| runtime | before | after |
|---|---:|---:|
| kinetio (io_uring) | 4.32 µs | **3.81 µs** |
| kinetio (epoll) | 5.29 µs | 4.80 µs |
| tokio (current_thread) | | 5.02 µs |
| monoio (io_uring) | | 4.53 µs |

### Many UDP datagrams per call

`kinetio-bench udpseg --quick`, run on 2026-12-25 on a 4-vCPU x86-64 VM (Linux
6.18.44). One core sends 200,000 datagrams of 1200 bytes over loopback as fast
as it can and another receives them. Medians of 5 runs, each column on its own:

| driver | datagrams per send | receive | sender CPU/datagram | receiver CPU/datagram | received |
|---|---:|---|---:|---:|---:|
| io_uring | 1 | one by one | 2577 ns | 2517 ns | 100% |
| io_uring | 16 | one by one | 510 ns | 1097 ns | 46% |
| io_uring | 16 | merged | **294 ns** | **296 ns** | 100% |
| io_uring | 54 | merged | **169 ns** | **170 ns** | 98% |
| epoll | 1 | one by one | 2207 ns | 2154 ns | 100% |
| epoll | 16 | one by one | 629 ns | 812 ns | 79% |
| epoll | 16 | merged | **267 ns** | **268 ns** | 100% |
| epoll | 54 | merged | **155 ns** | **155 ns** | 100% |

"Merged" is `set_gro(true)`. A receiver that takes datagrams one by one cannot
keep up with a batching sender, and the socket drops the rest. The receiver's
CPU includes polling while it waits, so where it keeps up it equals the
sender's. Loopback never cuts a merged batch apart; over a network card without
segmentation offload the kernel does that in software, and the gain is smaller.

### UDP on one port shared by several cores

`kinetio-bench udpmulti`, run on 2026-12-15 on the same kind of 4-vCPU VM
(Linux 6.18.44). Every server core owns a socket on the same port, except
"one shared socket", the usual Tokio setup, where every worker receives
from one socket. "SO_REUSEPORT per core" lets the kernel hash each sender
to a socket (`UdpSocket::bind_reuseport`); "UdpGroup" steers each datagram
to the socket of the CPU that received it (`net::UdpGroup`). Monoio runs on
both kinds of socket, so the steering and the runtime can be told apart.
64 blocking client threads each send a 64-byte datagram and wait for the
echo. One receive loop per socket; two 5-second runs each, both shown.

On loopback a datagram is received on the CPU that sent it, so the layout
decides what steering can do:

**Shared CPUs**: server on all 4 CPUs, clients spread over the same 4. This
is the shape of a server whose NIC has one receive queue per CPU (RSS).

| server | requests/s | p50 | p99 | server CPU/request |
|---|---:|---:|---:|---:|
| kinetio epoll (UdpGroup) | **1,055k / 1,111k** | 54 µs | 134–143 µs | **1.81–1.95 µs** |
| kinetio io_uring (UdpGroup) | 980k / 1,009k | 60 µs | 133–147 µs | 2.22–2.32 µs |
| monoio (UdpGroup) | 908k / 965k | 63–64 µs | 122–148 µs | 2.33–2.47 µs |
| kinetio io_uring (SO_REUSEPORT per core) | 236k / 252k | 228–238 µs | 794–852 µs | 7.75–8.28 µs |
| kinetio epoll (SO_REUSEPORT per core) | 226k / 268k | 189–214 µs | 903–1342 µs | 6.96–8.18 µs |
| monoio (SO_REUSEPORT per core) | 226k / 232k | 247–248 µs | 831–1072 µs | 8.44–8.59 µs |
| tokio multi_thread (SO_REUSEPORT per core) | 238k / 247k | 219–230 µs | 965–1048 µs | 7.62–7.72 µs |
| tokio multi_thread (one shared socket) | 239k / 248k | 241–250 µs | 567–602 µs | 8.28–8.58 µs |

Steering by CPU serves 4.0–4.5x the requests of the hash at a quarter of
the latency and 3.5–4x less server CPU per request: with the hash, three
datagrams in four land on another core's socket, so each one costs a
cross-CPU wakeup and the reply runs on cold caches. kinetio with a
`UdpGroup` serves about 4.2–4.5x what Tokio serves, either way Tokio is
set up.

**Split CPUs**: server on CPUs 0–1, clients on 2–3. No datagram is
received on a server CPU, so `UdpGroup` falls back to the hash and every
row measures the runtime alone. The two client CPUs are the bottleneck
here.

| server | requests/s | p50 | p99 | server CPU/request |
|---|---:|---:|---:|---:|
| kinetio epoll (UdpGroup, hash fallback) | 295k / 336k | 182–202 µs | 377–479 µs | 5.93–6.63 µs |
| kinetio epoll (SO_REUSEPORT per core) | 286k / 292k | 212–218 µs | 407–454 µs | 6.76–6.93 µs |
| kinetio io_uring (UdpGroup, hash fallback) | 243k / 249k | 239–256 µs | 481–493 µs | 7.90–8.15 µs |
| kinetio io_uring (SO_REUSEPORT per core) | 266k / 291k | 212–229 µs | 404–483 µs | 6.84–7.44 µs |
| monoio (UdpGroup, hash fallback) | 232k / 247k | 251–269 µs | 500–510 µs | 8.05–8.42 µs |
| monoio (SO_REUSEPORT per core) | 256k / 257k | 228–238 µs | 477–525 µs | 7.73–7.80 µs |
| tokio multi_thread (SO_REUSEPORT per core) | 273k / 314k | 189–216 µs | 476–566 µs | 6.23–7.21 µs |
| tokio multi_thread (one shared socket) | 190k / 243k | 258–331 µs | 466–558 µs | 8.11–10.33 µs |

Without steering the runtimes are within the noise of each other, and the
one shared socket is the slowest setup.

`TASKS=4` (four receive loops per socket) moves the steered rows to
0.93–1.01M requests/s, within the noise of one loop.

#### With system calls where nothing has to wait

Measured again in many short runs in turn, Tokio was ahead in the split layout.
Over half of the server's CPU time there goes into waking the client threads,
with every runtime. Of the rest, kinetio's own code took up to three times as
much as Tokio's. A third of that was for reading the clock, up to six times per
request. io_uring came on top, with a request and a completion for each datagram
where a system call would have done.

After 0.3.6 a core that is not really idle does without the clock, and datagrams
without the ring where nothing has to wait (docs/DESIGN.md). Medians in turn
with the version before, on 2027-01-01 on a 4-vCPU x86-64 VM. Requests per
second, and server CPU time per request:

| server | split, before | split, after | shared, before | shared, after |
|---|---:|---:|---:|---:|
| kinetio io_uring (UdpGroup) | 269,028 (7.4 µs) | **416,108** (4.8 µs) | 671,756 (3.1 µs) | **777,425** (2.3 µs) |
| kinetio epoll (UdpGroup) | 355,618 (5.6 µs) | 376,223 (5.3 µs) | 691,558 (2.7 µs) | 774,102 (2.4 µs) |
| kinetio io_uring (SO_REUSEPORT per core) | 290,340 (6.9 µs) | 391,235 (5.0 µs) | 220,081 (9.1 µs) | 262,126 (7.2 µs) |
| kinetio epoll (SO_REUSEPORT per core) | 350,932 (5.7 µs) | 382,000 (5.2 µs) | 256,388 (7.6 µs) | 255,284 (7.5 µs) |
| tokio (SO_REUSEPORT per core) | 351,831 (5.6 µs) | 346,863 (5.7 µs) | 250,723 (7.5 µs) | 258,473 (7.3 µs) |
| tokio (one shared socket) | 329,227 (5.9 µs) | 356,518 (5.5 µs) | 253,131 (8.1 µs) | 258,631 (7.8 µs) |
| monoio (UdpGroup) | 267,809 (7.5 µs) | 266,813 (7.5 µs) | 626,715 (3.3 µs) | 610,358 (3.4 µs) |

(7 rounds split, 5 shared. Tokio and Monoio are the same in both columns, so
their two numbers show how far runs of one program differ.) The same program
with `udpseg`, one datagram per call: 2618 → 2101 ns of CPU time to send one on
io_uring, and 2369 → 1646 ns to receive one.

Datagrams that come at their own pace, 16 bytes at random times to one core, and
how busy it was:

| datagrams/s | io_uring, before | io_uring, after | epoll, before | epoll, after |
|---:|---:|---:|---:|---:|
| 10,000 | 6% | 6% | 6% | 6% |
| 40,000 | 14% | 14% | 59% | **15%** |
| 100,000 | 25% | 25% | 96% | **26%** |
| 200,000 | 45% | **37%** | 98% | **40%** |

On epoll the core had polled for them in vain: each datagram counted as a wake-up
and not as a message, and while a core polls, it finds fewer of them at a time
([Less idle polling](#less-idle-polling)).

## HTTP with hyper

`kinetio-bench http --quick`: hyper 1.x HTTP/1.1 server answering
`GET /` with `Hello, World!`, in its own process on 1 pinned core. The load
generator runs keep-alive connections from the other 3 vCPUs, one request
in flight per connection. kinetio uses `io::PollStream`; Tokio uses
`current_thread` with `hyper_util::rt::TokioIo`. Two runs each, 3 s per
row, all with 0 errors. "in kernel" is the share of the server's CPU
spent in system time.

| connections | server | requests/s | p50 | p99 | CPU/request | in kernel | RSS/connection |
|---:|---|---:|---:|---:|---:|---:|---:|
| 64 | hyper on kinetio | 149,031 / 151,567 | 374–390 µs | 1.0 ms | 6.46–6.64 µs | 81–83% | 10.9–11.8 KiB |
| 64 | hyper on tokio | 106,414 / 90,513 | 560–699 µs | 1.1–1.5 ms | 9.21–11.05 µs | 82–85% | 10.4–11.2 KiB |
| 1000 | hyper on kinetio | 75,540 / 61,410 | 12.9–15.8 ms | 21–27 ms | 13.1–16.0 µs | 78–79% | 7.5–8.5 KiB |
| 1000 | hyper on tokio | 56,875 / 63,836 | 15.2–17.9 ms | 22–24 ms | 15.7–17.4 µs | 77–79% | 10.1 KiB |

At 64 connections kinetio serves 1.4–1.7x the requests of Tokio with
28–42% less CPU per request. At 1000 connections the two are within the
run-to-run noise of this shared VM on throughput, and kinetio holds
15–25% less memory per connection.

Why not 10x: about 80% of the server's CPU, for both runtimes, is the
kernel's TCP stack (on loopback the server's `send` also runs the client
side's receive processing). The part a runtime controls is the remaining
~20%, about 1.2 µs per request on kinetio, which includes hyper's own
parsing. One syscall costs about 76 ns on this VM, so removing one per
request would save about 1%. Large further gains on network I/O need a
kernel-bypass network stack, not a faster runtime.

## Fewer atomic operations and clock reads

Changes after Phase 3, measured with `kinetio-bench spawn`, `yield`,
`timer` and `chan` on the same 4 vCPU VM. This VM is noisy, so ranges are
across runs.

| benchmark | kinetio before | kinetio now | Tokio | Monoio |
|---|---:|---:|---:|---:|
| spawn + join, CPU per task | 41.5–46.6 ns | 35.9 ns | 182.2 ns | 51.5 ns |
| yield, CPU per yield | 24.4–32.7 ns | 16.3 ns | 114.9 ns | 61.8 ns |
| timeout armed and cancelled, CPU | 110 ns | 54–60 ns | 399–436 ns | 58–60 ns |
| mpsc same core, CPU per message | 25.5 ns | 15.6–17.6 ns | 68.9–69.9 ns | – |
| mpsc across cores, CPU per message | 46.8 ns | 46.2–48.9 ns | 246–355 ns | – |

What changed:

* **The clock.** Reading `Instant::now()` costs about 25 ns on this VM,
  as much as running a task. A busy core used to read it on every
  scheduler pass to fire timers; it now does so every 16 passes (Tokio
  checks every 61 polls), and an idle core still checks on every wake-up.
  This halved the timeout cost and took the yield loop of a `block_on`
  future from 45 ns to 8 ns.
* **One atomic per poll.** A task already on its core's task list is kept
  alive by that list, so the run queue's reference is dropped in the same
  atomic step that clears `NOTIFIED`. Before, these were two steps.
* **One atomic per completion.** When a local `JoinHandle` still holds
  the task, setting `COMPLETE` and dropping the task list's reference are
  a single atomic add.
* **Wake by value** hands the waker's reference to the run queue instead
  of taking a new one and dropping the old.
* **mpsc.** The receiver's "waiting" flag now lives in the low bit of the
  tail counter, so the compare-and-swap that claims a slot also tells the
  sender whether to wake the receiver. A send is one atomic
  read-modify-write, and the slot is published with a plain release
  store. The minimum ring size is now 2: with one slot, "written" and
  "free again" looked the same and the channel could lose values.

At these costs, most of what is left per operation is one or two locked
instructions (about 6 ns each here) and, for timers, the clock read in
`sleep`.

## Zero-copy send, Unix datagrams, file metadata and gRPC

Run on 2026-12-15, same VM and toolchain; tonic 0.14, hyper 1.

Reproduce with `cd bench && cargo run --release -- iofeat`, `-- bulk` and
`-- grpc`.

### fs::metadata (300000 calls, one at a time)

| runtime | time/call | CPU/call | allocs/call |
|---|---:|---:|---:|
| kinetio (io_uring) | 323.6 ns | 310.9 ns | 0.00 |
| kinetio (epoll) | 285.3 ns | 277.6 ns | 0.00 |
| tokio (current_thread) | 3807.4 ns | 1569.3 ns | 2.00 |
| monoio (io_uring) | 1828.3 ns | 919.4 ns | 2.00 |

CPU is the runtime thread only. Tokio runs each call on its blocking pool,
whose threads are not counted. kinetio is 12x faster than Tokio and 5.7x
faster than Monoio because it runs `statx` inline: io_uring cannot run
`statx` without blocking, so it always passes it to a kernel worker thread,
and that hand-off costs about five times the call itself when the inode is
cached (kinetio measured 1.7 µs through io_uring against 0.3 µs inline).
The cost is that a lookup that misses the cache blocks the core; use
`spawn_blocking` for paths on slow or network filesystems. Paths shorter
than 512 bytes are NUL-terminated on the stack, so the call does not
allocate.

### Unix datagram ping-pong (500000 round trips, 64 bytes, socketpair)

| runtime | time/round trip | CPU/round trip | allocs/round trip |
|---|---:|---:|---:|
| kinetio (io_uring) | 1506.1 ns | 1493.4 ns | 0.00 |
| kinetio (epoll) | 2163.7 ns | 2151.7 ns | 0.00 |
| tokio (current_thread) | 2572.4 ns | 2556.0 ns | 0.00 |
| monoio (io_uring) | 1971.2 ns | 1952.4 ns | 4.00 |

`UnixDatagram::recv_from` returns the sender as a `UnixAddr` stored inline,
so it does not allocate either.

After 0.3.6, with system calls where nothing has to wait (docs/DESIGN.md), a
round trip takes 2025 ns on io_uring and 3056 ns on epoll. The version before
took 2380 and 3246 ns in the same runs, and Tokio about 3600 ns (medians of 9 on
2027-01-01, on a slower VM than the one above).

### Bulk TCP send, 8 GiB in 256 KiB writes, sender on 1 pinned core

| runtime | throughput | sender CPU/GiB |
|---|---:|---:|
| kinetio (io_uring, send) | 2.39 GiB/s | 405.1 ms |
| kinetio (io_uring, send_zc) | 2.66 GiB/s | 280.0 ms |
| kinetio (epoll, send) | 2.60 GiB/s | 379.6 ms |
| tokio (current_thread) | 2.65 GiB/s | 368.8 ms |
| monoio (io_uring) | 2.36 GiB/s | 419.5 ms |

Throughput is set by the blocking reader thread copying out of the socket,
so every runtime lands within noise of the others (runs vary by about 15%
on this VM). The sender's CPU is what zero-copy changes: `write_all_zc`
skips the copy into the kernel and uses 24–31% less CPU than any copying
send. Over loopback the kernel still copies once on the receiving side; on
a real NIC that copy goes away too. Zero-copy only pays off for large
writes (tens of KiB and up).

### gRPC unary SayHello (tonic, HTTP/2): 4 connections x 16 in flight, server on 1 pinned core

| server | requests/s | p50 | p99 | server CPU/request | server allocs/request | errors |
|---|---:|---:|---:|---:|---:|---:|
| kinetio (io_uring) + hyper h2 | 98452 | 616 µs | 1392 µs | 6.32 µs | 16.8 | 0 |
| kinetio (epoll) + hyper h2 | 92943 | 648 µs | 1516 µs | 6.26 µs | 17.1 | 0 |
| tokio + tonic transport::Server | 85378 | 709 µs | 1604 µs | 7.80 µs | 34.1 | 0 |
| tokio + hyper h2 | 91326 | 659 µs | 1507 µs | 7.35 µs | 18.0 | 0 |

The same tonic service and codec in every row. The load is tonic clients
on a Tokio runtime on the other 3 CPUs, and they are the bottleneck:
requests/s moves by ±15% between runs for every server. Server CPU per
request is the stable number: kinetio needs 19% less than tonic's own
server and 14% less than hyper's HTTP/2 on Tokio, with half the
allocations of `tonic::transport::Server`. The allocations left are
hyper's, h2's and prost's, not the runtime's. Monoio has no HTTP/2 server
integration to compare with.

## HTTP with hyper on several cores

`WORKERS=n CONNS=64,1000 kinetio-bench http --quick`, on 2027-01-01, a 4-vCPU
x86-64 VM. The server process gets `n` cores and the load generator
the other `4 − n`. kinetio runs one pinned core per worker
(`Builder::run`) with a `SO_REUSEPORT` listener each. Tokio runs its
multi-thread runtime with its workers pinned to the same `n` CPUs. Monoio
runs one pinned runtime per core, serving hyper through its `poll-io`
layer (`monoio-compat`). Medians of 7 runs of 3 s each in random order; every
run had 0 errors. Runs on this VM vary by up to ±25%, so compare within a row
group.

"Clients busy" is the share of their cores' time that the clients used. At
100% they are the limit, and the row says how fast the load generator is, not
the server.

| server cores | connections | server | requests/s | p99 | CPU/request | clients busy |
|---:|---:|---|---:|---:|---:|---:|
| 1 | 64 | kinetio RingStream | 191,199 | 0.5 ms | 5.22 µs | 24% |
| 1 | 64 | kinetio PollStream | **195,849** | 0.6 ms | **5.11 µs** | 24% |
| 1 | 64 | tokio | 136,881 | 0.6 ms | 7.31 µs | 22% |
| 1 | 64 | monoio | 134,465 | 0.6 ms | 7.44 µs | 22% |
| 1 | 1000 | kinetio RingStream | **204,532** | 6.2 ms | **4.89 µs** | 25% |
| 1 | 1000 | kinetio PollStream | 114,705 | 24.6 ms | 8.72 µs | 20% |
| 1 | 1000 | tokio | 142,716 | 9.9 ms | 6.98 µs | 22% |
| 1 | 1000 | monoio | 130,961 | 11.5 ms | 7.64 µs | 21% |
| 2 | 64 | kinetio RingStream | **493,796** | 0.2 ms | **4.04 µs** | 82% |
| 2 | 64 | kinetio PollStream | 402,779 | 0.3 ms | 4.96 µs | 69% |
| 2 | 64 | tokio | 290,795 | 0.4 ms | 6.66 µs | 57% |
| 2 | 64 | monoio | 377,069 | 0.3 ms | 5.29 µs | 71% |
| 2 | 1000 | kinetio RingStream | **422,515** | 3.8 ms | **4.71 µs** | 77% |
| 2 | 1000 | kinetio PollStream | 351,803 | 8.7 ms | 5.68 µs | 66% |
| 2 | 1000 | tokio | 266,830 | 23.9 ms | 7.38 µs | 59% |
| 2 | 1000 | monoio | 318,624 | 4.6 ms | 6.28 µs | 67% |
| 3 | 64 | kinetio RingStream | 328,895 | 0.4 ms | 8.72 µs | 100% |
| 3 | 64 | kinetio PollStream | 309,119 | 0.4 ms | 8.80 µs | 100% |
| 3 | 64 | tokio | 331,852 | 0.4 ms | 6.86 µs | 100% |
| 3 | 64 | monoio | 197,170 | 0.6 ms | 5.79 µs | 100% |
| 3 | 1000 | kinetio RingStream | 272,314 | 5.2 ms | 6.75 µs | 100% |
| 3 | 1000 | kinetio PollStream | 263,555 | 6.0 ms | 6.78 µs | 100% |
| 3 | 1000 | tokio | 291,021 | 4.7 ms | 7.28 µs | 100% |
| 3 | 1000 | monoio | 99,518 | 12.1 ms | 9.06 µs | 100% |

With 2 server cores and 2 client cores, the most balanced split on this
machine, hyper on kinetio's `RingStream` serves 1.6–1.7x Tokio's requests with
36–39% less CPU per request, and `PollStream` 1.3–1.4x.

With 3 server cores the single client core is the bottleneck. What counts there
is how much each request costs *the client*, and no server can show more than
that core can take. The differences between kinetio and Tokio are then smaller
than those between two runs of the same server. Profiles of the client's core
show the same system calls, the same packets and the same size of batches with
either. kinetio's CPU per request includes the polling of cores that have
nothing else to do.

What a thread-per-core server must not do there is sleep between requests: each
request then has to wake a core, and on a VM that costs the waker several
microseconds. That is what Monoio's rows show. kinetio's cores poll for a short
time before they sleep, where that gets more done (`Builder::spin`, see
docs/DESIGN.md). An idle core still sleeps at once.

On loopback about 80% of the server's CPU is the kernel's TCP stack, and a good
part of that is the server's `send` waking the client thread. This is also why
`PollStream` is behind with 1 core and 1000 connections: half of its replies
there wake a client thread that had just gone to sleep, with Tokio a quarter,
and with `RingStream`, which hands the kernel many replies at once, an eighth.
It depends on how the threads on this machine happen to take turns, and with
clients that do not sleep (`AWAKE=1`) `PollStream` served 231k requests/s and
Tokio 220k. Remote clients cost the server nothing of the kind.

## hyper through the io_uring queue (RingStream)

"kinetio RingStream" in the table above serves hyper through
`io::RingStream` with `Builder::buffer_ring(1024, 4096)`, "kinetio PollStream"
through `io::PollStream`. `ONLY=kinetio-raw` runs kinetio's own API
(`recv_stream` and `write_all`) answering with a fixed response without hyper,
as a ceiling for what an adapter can reach.

`PollStream` calls `recv` and `send` for each request. `RingStream` receives
through a multishot request and queues its replies on the ring, so one system
call hands over the replies of all connections that were ready. That is worth
most with many connections per core, and it takes more memory per connection.

Telling the last few percent apart needs a machine with more cores, a real
network card and the load generator on a second machine.

### On a 15-core machine

The same benchmark on an Apple M5 Pro (5 performance and 10 efficiency
cores), in a Linux 6.18 VM that sees 15 CPUs, on 2026-12-15 at commit
263e241. The server gets `n` cores and the load generator the other
`15 − n`. Medians of 5 runs; every run had 0 errors, and runs differed by a
few percent.

| server cores | connections | kinetio RingStream | kinetio PollStream | tokio | monoio |
|---:|---:|---:|---:|---:|---:|
| 1 | 64 | **453,763** | 372,220 | 376,056 | 350,271 |
| 1 | 1000 | **428,065** | 238,045 | 343,211 | 331,295 |
| 2 | 64 | **397,357** | 373,071 | 308,028 | 343,671 |
| 2 | 1000 | **500,159** | 302,893 | 330,277 | 439,850 |
| 4 | 64 | **428,165** | 399,888 | 357,923 | 413,128 |
| 4 | 1000 | **660,754** | 435,845 | 425,203 | 562,444 |
| 7 | 64 | **1,084,326** | 1,031,028 | 475,330 | 793,624 |
| 7 | 1000 | **1,954,386** | 1,853,762 | 756,900 | 1,748,415 |

`RingStream` leads in every row: 1.2–2.6x Tokio's requests and 1.04–1.37x
Monoio's. At 1000 connections on 2 cores its p99 is 2.4 ms against Tokio's
18.5 ms. Before `flush` stopped waiting for the send's completion (which
woke each task a second time per response), Monoio led by 9–15% at 1000
connections on 2 and 4 cores; that change alone gave `RingStream` 27–43%
there.

Compare within a core count only. The VM does not say which of its CPUs are
performance cores and which are efficiency cores, and throughput is flat
from 1 to 4 server cores and then jumps at 7, which is the placement of
threads on the two kinds of core and not the runtimes. kinetio's own API
without hyper reaches 1.50 million requests/s at 64 connections on 7 cores
against 1.08 million through hyper, so on many cores with few connections
hyper is now the larger cost.

### Running it on real hardware

On the server, with the load generator on a second machine on the same
network (so the client's cores and the loopback wake-ups are out of the
picture):

```sh
cd bench && cargo build --release
# One of: hyper-kinetio-ring, hyper-kinetio, hyper-tokio, hyper-monoio.
# The last argument is the number of server cores. Stops when stdin closes.
sleep infinity | BIND=0.0.0.0:8080 ./target/release/kinetio-bench serve hyper-kinetio-ring "$(nproc)"
```

On the client, any HTTP/1.1 keep-alive load generator, for example
`wrk -t16 -c1000 -d30s http://SERVER:8080/`. Run each server at least five
times, alternating between them, and compare medians.

## macOS and Windows

The `portable` benchmark binary compares kinetio and Tokio on any
platform; the macOS and Windows CI jobs run it on every push. Run it with
`cargo run --release --manifest-path bench/Cargo.toml --no-default-features --bin portable`.

These numbers are from GitHub-hosted runners (shared VMs: a 3-CPU Apple
silicon macOS runner and a 4-CPU Windows Server x86_64 runner), on
2026-12-15, one run each. Each runtime runs on one thread; macOS does not
let a thread be pinned. The echo clients are 16 blocking threads on the
same machine, so requests/s is bounded by them and by loopback TCP. Server
CPU per request is an estimate: the server thread's CPU time over the
whole run, divided by the requests measured scaled to the run's length.

| | macOS kinetio (kqueue) | macOS Tokio | Windows kinetio (IOCP) | Windows Tokio |
|---|---:|---:|---:|---:|
| spawn, ns per task | 85 | 523 | 39 | 369 |
| yield, ns per yield | 1485 | 34724 | 58 | 1867 |
| 500k 1 ms sleeps (10k tasks x 50), wall ms | 107 | 389 | 107 | 450 |
| same, CPU ns per sleep | 95 | 248 | 31 | 156 |
| echo, requests/s | 67,877 | 54,500 | 35,729 | 34,848 |
| echo, p50 / p99 µs | 212 / 681 | 252 / 1497 | 451 / 640 | 450 / 663 |
| echo, server CPU ns per request | 7,367 | 10,152 | 27,640 | 27,746 |

* **yield** on macOS is dominated by `kevent`, which costs about 30 µs on
  this VM: Tokio polls for I/O on every yield, kinetio every 16 ticks.
  On Windows the same check (`GetQueuedCompletionStatusEx`) is cheap.
* **Timers on Windows.** A parked core waits on a high-resolution
  waitable timer, so 1 ms sleeps take about 1 ms (50 rounds in 107 ms).
  Tokio's park timeout follows the 15.6 ms system tick, so its sleeps
  overshoot.
* **Echo on Windows** is even: one round trip costs about 27 µs of server
  CPU on both, almost all of it in the kernel's loopback TCP path.

## tachyon on kinetio

[tachyon](https://github.com/gsoultan/tachyon) is an HTTP/1.1, HTTP/2,
HTTP/3 and gRPC framework written on kinetio without hyper, tonic or
prost. The bench runs it from git, patched onto this checkout of kinetio,
through `tachyon::serve_on` on the same per-core listeners as the other
rows (`ONLY=tachyon` runs its row alone). Its handler goes through
tachyon's router, so it does more per request than `kinetio without
hyper`, which only counts request bytes.

One run on a 4 vCPU cloud VM (Linux 6.18), load generator on the cores
the server does not use, 10 seconds per row. This machine moves by about
10% from run to run.

### HTTP/1.1 keep-alive, `WORKERS=1 CONNS=64,512`

| server | 64 conns req/s | CPU/request | 512 conns req/s | CPU/request |
|---|---:|---:|---:|---:|
| kinetio without hyper | 153,895 | 6.46 µs | 107,637 | 9.18 µs |
| tachyon on kinetio | 147,968 | 6.69 µs | 85,272 | 11.62 µs |
| hyper on kinetio | 115,997 | 8.61 µs | 93,467 | 10.67 µs |
| hyper on kinetio (RingStream) | 109,877 | 9.05 µs | 129,740 | 7.61 µs |
| hyper on tokio | 108,891 | 9.14 µs | 107,895 | 9.22 µs |
| hyper on monoio | 110,529 | 9.01 µs | 106,245 | 9.38 µs |

### HTTP/1.1 keep-alive, `WORKERS=2 CONNS=64,512`

| server | 64 conns req/s | CPU/request | 512 conns req/s | CPU/request |
|---|---:|---:|---:|---:|
| kinetio without hyper | 328,275 | 6.04 µs | 349,574 | 5.67 µs |
| tachyon on kinetio | 262,056 | 7.59 µs | 265,542 | 7.49 µs |
| hyper on kinetio | 275,363 | 7.21 µs | 278,421 | 7.15 µs |
| hyper on kinetio (RingStream) | 304,361 | 6.52 µs | 301,489 | 6.57 µs |
| hyper on tokio | 176,027 | 10.91 µs | 195,247 | 10.06 µs |
| hyper on monoio | 262,977 | 7.41 µs | 218,610 | 9.08 µs |

### gRPC unary, `SPIN_US=0 grpc`

`SPIN_US=0` stops idle kinetio cores from polling before they sleep. The
tonic clients cannot load one server core fully here, so with polling on
the kinetio rows count their polling as CPU per request.

| server | requests/s | server CPU/request | server allocs/request |
|---|---:|---:|---:|
| tachyon on kinetio (io_uring) | 75,002 | 6.88 µs | 11.0 |
| kinetio (io_uring) + hyper h2 | 72,980 | 8.28 µs | 17.0 |
| kinetio (epoll) + hyper h2 | 68,941 | 8.78 µs | 17.0 |
| tokio + tonic transport::Server | 72,013 | 10.35 µs | 34.0 |
| tokio + hyper h2 | 74,187 | 8.82 µs | 18.0 |

### What the numbers say

* On one core with 64 connections tachyon comes within 5% of kinetio with
  no HTTP layer at all, and serves about 30% more than hyper on any of
  the three runtimes.
* For gRPC tachyon uses a third less CPU per call than tonic on Tokio and
  a third of its allocations. Throughput is set by the tonic clients, so
  all rows serve about the same rate.
* With many connections, or on two cores, hyper over `RingStream` is
  ahead of tachyon. RingStream does not wait for one send to finish before
  it takes the next request; tachyon does. Receiving through the shared
  buffer ring (multishot) was tried in tachyon's HTTP/1.1 read path and
  made no measurable difference, so the gap is most likely on the send
  side. On two cores tachyon and hyper on kinetio are within this
  machine's run-to-run noise.

## Steering TCP connections by CPU

`cd bench && cargo run --release -- tcpmulti --quick` (`bench/src/tcpmulti.rs`)
on a 4-vCPU VM, io_uring. 64 blocking clients, pinned over the server's CPUs,
send 64 bytes and wait for the echo. Medians of 5 runs taken in turn, lowest
and highest in brackets.

| server cores | listeners | requests/s | p50 | server CPU/request |
|---:|---|---:|---:|---:|
| 4 | `bind_reuseport` (hash) | 261k (231k to 271k) | 221 µs | 6.98 µs |
| 4 | `TcpGroup` | **769k** (625k to 846k) | **83 µs** | **2.43 µs** |
| 3 | `bind_reuseport` (hash) | 209k (193k to 233k) | 284 µs | 6.45 µs |
| 3 | `TcpGroup` | **608k** (547k to 670k) | **104 µs** | **2.28 µs** |

This is the best case. On loopback a packet is received on the CPU that sent
it, so every connection arrives on a CPU that runs a core, in equal shares,
and the wake-ups between CPUs disappear. Over a real network the gain depends
on how the card spreads its queues, and it can be zero or negative.

## Less idle polling

Up to 0.3.1 a core polled while its idle gaps averaged under 50 µs, counting
only the part of a gap it slept through, which kept lightly loaded cores
polling. 0.3.2 counted the whole gap, always polled under 25 µs, and between 25
and 75 µs only if short trials showed that polling gets more work done. That
took a core at 10,000 messages/s from about 50 to about 18 µs of CPU time per
message.

After 0.3.5 the trials also decide about gaps under 25 µs, and weigh the
additional work against the additional CPU time (docs/DESIGN.md). Short gaps
alone had been a poor reason to poll: with requests that arrive at their own
pace, most of the CPU time went into it and nothing came back.

`RATE=n kinetio-bench load --quick` sends n requests per second in all, at
random times, and counts the latency from the time each one was due. 200
connections, 64-byte echo, 2 server cores and 2 for the load generator, on
2027-01-01 on a 4-vCPU x86-64 VM. Medians of 7 rounds of 3 s, every runtime
once per round in random order, 0 errors. Server CPU time per request:

| requests/s | io_uring before | io_uring | epoll before | epoll | tokio | monoio |
|---:|---:|---:|---:|---:|---:|---:|
| 10,000 | 10.4 µs | 9.3 µs | 9.4 µs | 9.0 µs | 9.0 µs | 9.0 µs |
| 30,000 | 18.5 µs | 7.6 µs | 7.8 µs | **7.1 µs** | 8.5 µs | 8.1 µs |
| 60,000 | 18.5 µs | 6.3 µs | 10.7 µs | **5.9 µs** | 7.8 µs | 8.3 µs |
| 120,000 | 12.2 µs | 5.2 µs | 10.6 µs | **5.0 µs** | 6.9 µs | 8.1 µs |
| 250,000 | 7.8 µs | 4.4 µs | 7.7 µs | **4.2 µs** | 5.3 µs | 6.9 µs |

The price is that a core which sleeps has to be woken. Median and 99th
percentile of the latency, in µs:

| requests/s | io_uring before | io_uring | epoll before | epoll | tokio | monoio |
|---:|---:|---:|---:|---:|---:|---:|
| 10,000 | 26 / 92 | 26 / 91 | 26 / 91 | 26 / 92 | **23 / 63** | 27 / 95 |
| 30,000 | **17 / 50** | 18 / 51 | 18 / 53 | 18 / 51 | 19 / 52 | 20 / 58 |
| 60,000 | **8 / 42** | 17 / 46 | 17 / 45 | 18 / 46 | 20 / 50 | 24 / 65 |
| 120,000 | **7 / 40** | 17 / 52 | 8 / 43 | 18 / 56 | 22 / 56 | 33 / 110 |
| 250,000 | **8 / 39** | 21 / 97 | 8 / 65 | 21 / 112 | 27 / 66 | 56 / 234 |

A program that prefers the lower latency asks for it with `Builder::spin`. Gaps
under half of its limit are then always polled, as before.

Where the other side waits for each reply, polling does get more done, and the
trials find that out. Requests per second on io_uring, with the old rule
measured twice to show how far two runs of the same program differ:

| | before | before, again | now | tokio |
|---|---:|---:|---:|---:|
| echo, 1 connection | 56,145 | 56,916 | 55,415 | 34,794 |
| echo, 4 connections | 204,814 | 217,641 | 215,157 | 107,262 |
| echo, 16 connections | 572,243 | 577,577 | 626,943 | 281,908 |
| echo, 64 connections | 639,562 | 651,676 | 644,962 | 482,130 |
| hyper, 3 cores, 64 connections | 313,460 | 313,688 | 304,224 | **378,124** |
| hyper, 3 cores, 1,000 connections | 327,653 | 321,540 | 333,326 | **348,011** |

(Medians of 9 rounds for echo, of 10 and 5 for hyper, whose runs ranged from
275,000 to 325,000 with 64 connections.) gRPC on one core stays as fast for
less CPU time: 6.8 → 4.7 µs per call with tachyon, 7.3 → 6.5 µs with hyper's
HTTP/2 on io_uring.

Where that is worth it, a core now polls for up to 200 µs instead of 50. It
helps where several cores wait for few clients: each one's gaps are sometimes
longer than 50 µs, and then the client has to wake it. hyper on 3 server cores,
with one core for the load generator, which is what limits all of these. Medians
of 7 runs of 3 s in random order, 0 errors. Requests per second, and server CPU
time per request:

| connections | server | up to 50 µs | up to 200 µs |
|---:|---|---:|---:|
| 64 | kinetio PollStream | 296,085 (7.8 µs) | 334,139 (8.8 µs) |
| 64 | kinetio RingStream | 301,784 (7.4 µs) | 335,377 (8.4 µs) |
| 64 | tokio | | **352,767** (6.6 µs) |
| 1,000 | kinetio PollStream | 283,703 (8.5 µs) | 283,829 (6.3 µs) |
| 1,000 | kinetio RingStream | 288,197 (6.5 µs) | 275,613 (6.9 µs) |
| 1,000 | tokio | | **315,513** (6.8 µs) |

The differences with 1,000 connections are smaller than those between runs of
the same program. Nor does anything change with the echo test above, or with
requests that arrive at their own pace: 10.2 µs per request at 10,000
requests/s, with 9.9 and 10.1 for two sets of runs of the old program, and 7.3
at 30,000, with 7.7 and 7.5 (medians of 6 runs of 10 s).

### Work that comes at its own pace, in other shapes

After 0.3.6 a trial counts what comes from outside, messages and bytes included,
because more runs of a task need not be more work (docs/DESIGN.md), and it
changes the order of its turns.
One core of each runtime receives messages that another thread sends at random
times: through a channel to one task (`mpsc`), or 16 bytes at a time over one
TCP connection. In the last three rows they come at 20,000/s in bursts. CPU use
of the receiving core, and the mean time from sending a message to taking it,
over 10 s, on 2027-01-01 on a 4-vCPU x86-64 VM:

| load | kinetio before | kinetio | tokio |
|---|---:|---:|---:|
| mpsc, 40,000/s | 11% (10 µs) | 11% (10 µs) | 12% (11 µs) |
| mpsc, 100,000/s | 99% (1 µs) | **18%** (8 µs) | 18% (9 µs) |
| mpsc, 300,000/s | 99% (1 µs) | **24%** (6 µs) | 27% (7 µs) |
| tcp, 40,000/s | 20% (12 µs) | **16%** (12 µs) | 16% (13 µs) |
| tcp, 100,000/s | 98% (5 µs) | **28%** (11 µs) | 28% (11 µs) |
| tcp, 8 ms of every 24 | 12% (13 µs) | **4%** (15 µs) | 3% (16 µs) |
| tcp, 12 ms of every 24 | 13% (13 µs) | **5%** (16 µs) | 5% (16 µs) |
| tcp, 10 ms of every 50 | 3% (16 µs) | 4% (16 µs) | 2% (16 µs) |

The polling did take up each message sooner. A program that wants that, and has
the CPU time to spare, asks for it with `Builder::spin`.

The same with a task that takes all that is there before it waits again, and
with one that watches a directory for changes (8 s each):

| load | kinetio before | kinetio |
|---|---:|---:|
| mpsc, `recv` and then `try_recv`, 100,000/s | 94% | **16%** |
| tcp, 1 byte each, 100,000/s | 95% | **26%** |
| `fs::Watcher`, 100,000 changes/s | 97% | **20%** |

Where an answer is waited for, polling has to go on, also if a little else comes
at its own pace. One core asks another one for something and waits for it
(`spawn_on`), while another thread sends the first core 500 messages/s for
something else: 1.34 million round trips/s before and after (medians of 8 runs
of 5 s in turn), with both cores busy.

## Clients that never sleep

On one machine, the server's `send` has to wake the client thread if that has
nothing else to do, and the server's CPU pays for it: about half of its time in
the test with hyper below. Clients on another machine cost it nothing of the
kind. With `AWAKE=1` the load generator's threads never sleep, which is closer
to that. 64-byte echo on a 4-vCPU x86-64 VM on 2027-01-01, 2 server cores and 2
for the load generator, medians of 6 rounds in random order, 0 errors. Requests
per second, and the median and 99th percentile of the latency:

| connections | io_uring | epoll | tokio | monoio |
|---:|---:|---:|---:|---:|
| 1 | 167,504 (6 / 17 µs) | **175,640** (5 / 16 µs) | 59,538 (16 / 34 µs) | 58,580 (16 / 35 µs) |
| 100 | **696,184** (142 / 202 µs) | 669,064 (149 / 210 µs) | 617,512 (156 / 260 µs) | 687,436 (140 / 257 µs) |
| 1,000 | 655,614 (1.8 / 2.4 ms) | 609,702 (1.5 / 3.4 ms) | 590,128 (0.9 / 13.9 ms) | **704,586** (1.4 / 2.5 ms) |
| 5,000 | **516,034** (11.8 / 14.6 ms) | 503,630 (1.4 / 29.9 ms) | 474,606 (9.9 / 41.3 ms) | 496,354 (9.9 / 12.0 ms) |

With one server core and 3 for the load generator, so that the server is sure
to be what limits the result (`WORKERS=1`, 7 rounds, 9 with 64 connections):

| connections | io_uring | epoll | tokio | monoio |
|---:|---:|---:|---:|---:|
| 64 | 390,430 (160 / 203 µs) | 347,850 (180 / 232 µs) | 353,269 (179 / 227 µs) | **400,563** (156 / 202 µs) |
| 300 | 345,288 (1.1 / 1.2 ms) | 302,745 (0.9 / 1.3 ms) | 339,709 (0.6 / 16.4 ms) | **349,185** (0.8 / 1.0 ms) |
| 1,000 | 335,357 (3.8 / 4.5 ms) | 299,671 (1.1 / 8.1 ms) | **344,532** (0.6 / 135 ms) | 323,448 (3.1 / 3.5 ms) |
| 5,000 | 264,359 (23.7 / 29.8 ms) | 256,238 (1.3 / 53.9 ms) | **343,150** (0.6 / 812 ms) | 276,396 (9.4 / 11.6 ms) |

The column "slowest tenth" of the load test, added after 0.3.6, tells how many
requests the tenth of the connections with the fewest got answered, as a share of
what an equal split would give them. One server core, medians of 7 rounds on a
slower VM:

| connections | | io_uring | epoll | tokio | monoio |
|---:|---|---:|---:|---:|---:|
| 1,000 | requests/s | 252,830 | 231,468 | 261,761 | 246,891 |
| 1,000 | slowest tenth | **100%** | 95% | 69% | 94% |
| 1,000 | p99 | 6.4 ms | 10.8 ms | 145 ms | 4.8 ms |
| 5,000 | requests/s | 194,866 | 195,796 | **263,130** | 220,673 |
| 5,000 | slowest tenth | **98%** | 61% | 29% | 0% |
| 5,000 | p99 | 43 ms | 69 ms | 853 ms | 17.6 ms |

* With one connection kinetio answers 2.8 times as many requests as Tokio,
  because its core is awake when the next one comes.
* Overloaded, Tokio on one core answers the most requests because it keeps
  serving the same few connections: with 5,000 of them one reply in a hundred
  takes more than 0.8 s, and the slowest tenth gets less than a third of its
  share. That is faster, as few connections fit into the CPU's cache. kinetio
  does not copy it. The same happens less with two cores.
* Monoio's 0% are connections without a single reply. Most likely it had not
  accepted them yet: it seems to take one each time it has been round all others.
* The epoll column is from before reads were left to their tasks
  (docs/DESIGN.md). In turn with a build from before, that gains 7% with 100
  connections (246,000 to 259,000 requests/s, 16 rounds; Tokio 267,000) and with
  1,000 (225,000 to 241,000, 9 rounds; Tokio 254,000). With 5,000, and with two
  server cores, no difference was left to measure.
* On io_uring the order of tasks (next section) has a price that clients which
  sleep hide. Against a build with the old order, in turn with this one, it
  costs 7 to 10% of the requests with 1,000 connections on 2 cores (9 and 7
  rounds), and doubles the 99th percentile with 5,000 on one core. With hyper and
  `PollStream`, whose reads happen in the task, it gains 12%.

hyper on one server core, 3 for the load generator, medians of 7 runs:

| connections | kinetio PollStream | kinetio RingStream | tokio |
|---:|---:|---:|---:|
| 64 | 295,808 (211 / 261 µs) | **315,865** (210 / 256 µs) | 287,790 (212 / 289 µs) |
| 1,000 | **270,629** (0.3 / 9.7 ms) | 261,244 (3.8 / 4.2 ms) | 245,070 (4.1 / 4.4 ms) |

With clients that sleep, the same test gives 105,000 to 112,000 requests/s with
1,000 connections and `PollStream`, and 126,000 on Tokio. So that difference is
in the cost of waking clients, not in the server.

## Servers that get load in turn

On a shared machine the speed changes by more than most changes to a runtime
gain. So `turns` starts all servers at once, on the same cores, and gives them
load in turn, for 50 to 300 ms each, 83 to 200 times. Only the ratios within a
round count. Two processes of the same build differ by up to 2%. The clients
never sleep, as above.

    cd bench && CONNS=100 cargo run --release -- turns kinetio kinetio-epoll tokio

64-byte echo on a 4-vCPU x86-64 VM on 2027-01-01, all cores that do not serve
used by the clients. Requests per second, and for the others how many they
answer compared with kinetio on io_uring (medians over all rounds):

| server cores | connections | io_uring | epoll | tokio | monoio | compio | glommio | smol |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1 | **137,625** | 98% | 41% | 40% | | | |
| 1 | 8 | **289,827** | 93% | 93% | 95% | | | |
| 1 | 100 | **295,422** | 95% | 96% | 94% | 89% | 89% | 67% |
| 1 | 1,000 | 242,254 | 96% | **104%** | 91% | 81% | 84% | 65% |
| 1 | 4,500 | 178,369 | 107% | **131%** | | | | |
| 2 | 100 | **488,334** | 95% | 85% | 93% | 89% | 66% | 67% |
| 2 | 1,000 | 475,577 | 94% | 93% | **104%** (99 to 105) | 89% | 75% | 65% |

With 200 connections that send a fixed number of requests per second all
together, at random times, all answer all of them. Then the CPU time of the
server per request is what differs:

| requests/s | io_uring | epoll | tokio | monoio |
|---:|---:|---:|---:|---:|
| 5,000 | 15.30 µs | 14.66 µs | **14.00 µs** | 16.55 µs |
| 20,000 | 8.51 µs | 8.18 µs | **7.93 µs** | 11.21 µs |
| 100,000 | 5.36 µs | **5.11 µs** | **5.11 µs** | 8.29 µs |

* Tokio is ahead where one core has more to do than it can: see the previous
  section for what the other connections pay for that.
* At low rates nearly every request finds the core asleep, and the kernel takes
  85% of the time. An io_uring request then shares its system calls with no
  other one, and the way through the ring costs 0.3 to 0.6 µs more than `recv`
  and `send` with epoll. So `DriverKind::Epoll` is the better choice for a
  program that is never busy.
* Two changes came from this comparison (docs/DESIGN.md, "I/O driver"). A read
  that is likely to find data no longer waits for it first. Against a build from
  before, that gains 3% with 8 connections, 4% with 100, 2% with 1,000 (on one
  core and on two) and 9% with 4,500. And a core with nothing else to do sends
  its answer with a system call. In three series that saved 1 to 8% of the CPU
  time at 5,000 requests per second, 2 to 7% at 20,000, and 1 to 3% at 100,000.

## The order of tasks

After 0.3.5, tasks that I/O just woke run first, and 24 of the 64 places in
every pass go to those that wait longest (docs/DESIGN.md). Before, all ran
strictly in turn. `load`, 2 server cores and 2 cores for the load generator,
64-byte echo, on 2026-12-29 on a 4-vCPU x86-64 VM. The speed of this machine
changes by a factor of two within minutes. So every runtime ran for 0.7 s in
each round, in a new random order every time. Medians of all rounds (20 with
5,000 connections, 16 with 1,000 and 100, 12 with one), 0 errors:

| connections | server | requests/s | p50 | p99 | server CPU/request |
|---:|---|---:|---:|---:|---:|
| 5,000 | io_uring, strictly in turn | 206,643 | 21.5 ms | 28.8 ms | 9.64 µs |
| 5,000 | io_uring | 248,868 | 25.4 ms | 32.8 ms | 8.01 µs |
| 5,000 | epoll, strictly in turn | 189,814 | 26.2 ms | 34.0 ms | 10.50 µs |
| 5,000 | epoll | 283,348 | 3.3 ms | 49.0 ms | 6.94 µs |
| 5,000 | tokio | **302,436** | 13.7 ms | 38.2 ms | **6.03 µs** |
| 5,000 | monoio | 233,416 | 19.3 ms | 30.6 ms | 8.38 µs |
| 1,000 | io_uring, strictly in turn | 396,512 | 2.5 ms | 3.6 ms | 5.04 µs |
| 1,000 | io_uring | 422,764 | 2.4 ms | 3.9 ms | 4.69 µs |
| 1,000 | epoll, strictly in turn | 435,492 | 2.2 ms | 3.6 ms | 4.50 µs |
| 1,000 | epoll | **450,055** | 1.9 ms | 4.5 ms | **4.35 µs** |
| 1,000 | tokio | 432,173 | 1.7 ms | 14.4 ms | 4.37 µs |
| 1,000 | monoio | 412,731 | 2.3 ms | 3.9 ms | 4.81 µs |
| 100 | io_uring | 515,225 | 192 µs | 323 µs | 3.87 µs |
| 100 | epoll | **547,590** | 174 µs | 340 µs | **3.66 µs** |
| 100 | tokio | 475,186 | 208 µs | 432 µs | 4.04 µs |
| 100 | monoio | 484,186 | 196 µs | 377 µs | 4.11 µs |
| 1 | io_uring | 42,555 | 18 µs | 46 µs | 22.99 µs |
| 1 | epoll | **44,746** | 17 µs | 46 µs | 22.02 µs |
| 1 | tokio | 31,056 | 29 µs | 59 µs | **16.05 µs** |
| 1 | monoio | 30,670 | 29 µs | 60 µs | 16.74 µs |

* Compared within each round, the new order gives 16% more requests on
  io_uring and 46% more on epoll with 5,000 connections, for 14% and 32% less
  CPU time each. The p99 goes up by a fifth on io_uring and by more than half
  on epoll. With 1,000 connections the requests change by less than the noise,
  and the p99 on epoll goes up by almost half. With 100 or fewer nothing
  changes, because all tasks that can run do so in every pass.
* The longest wait of all with 5,000 connections was 1.2 s on io_uring before,
  and is 59 ms now. New connections were accepted one per trip around all the
  others. Monoio shows the same 1.2 s. Tokio's longest wait was 449 ms.
* With 5,000 connections Tokio still answers the most requests here. Part of
  that comes from the load generator on the same machine: whenever a client
  thread has nothing left to do it falls asleep, and waking it costs the
  server's `send` several microseconds. With clients that never sleep it is the
  other way round on two server cores (see above).
* With one connection kinetio is faster mainly because an idle core polled for
  up to 50 µs before it slept, which also cost the additional CPU time.
