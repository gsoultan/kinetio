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
