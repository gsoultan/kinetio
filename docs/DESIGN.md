# kinetio design

kinetio aims to combine the low latency of thread-per-core io_uring runtimes
(Monoio, Glommio, Compio) with the robustness people rely on in Tokio, while
staying dependency-free, allocation-free on hot paths, and idle-quiet.

## Goals

| Goal | How |
|---|---|
| Lowest latency | Thread-per-core, shared-nothing. A task never leaves its core, so the hot path takes no locks and touches only core-local cache lines. |
| Native io_uring | Every socket operation is an SQE. A core flushes all pending SQEs in one `io_uring_enter` per scheduler tick. |
| Zero allocation | Task memory, I/O op slots, timer entries and wakers are recycled after warmup. Verified by `tests/zero_alloc.rs`. |
| Lowest CPU | An idle core polls for some microseconds at most, and only where that gets enough more done. Then it sleeps inside a single `io_uring_enter` with the next timer deadline as its timeout. Rings use `SINGLE_ISSUER` + `DEFER_TASKRUN` so completion work runs on the owning core without inter-processor interrupts. The ring fd is registered so `io_uring_enter` skips the fd lookup. |
| Handles CPU-bound work | `spawn_blocking` moves blocking or heavy work to a separate pool, which is the weak spot of pure thread-per-core runtimes. |
| No dependencies | Syscalls are issued with inline assembly; io_uring structures are declared by hand. Only `std` is used. |

## Architecture

```
            ┌───────────── core 0 (pinned thread) ─────────────┐
 spawn ───► │ local run queue, and one for what I/O just woke  │
            │ remote queue (lock-free MPSC) ◄──── other cores, │
            │                                     blocking pool│
            │ task list (intrusive, for shutdown)              │
            │ timing wheel + entry slab                        │
            │ io_uring ring ── op slab (chunked, stable slots) │
            │ eventfd (armed read on the ring, for wakeups)    │
            └──────────────────────────────────────────────────┘
            core 1 … core N: the same, nothing shared but the remote queues
```

### Tasks (`src/task.rs`, `src/pool.rs`)

One block per task: a header followed by the future, later replaced by its
output. The block comes from a per-thread, size-class free list
(64 B to 8 KiB, cache-line aligned), so spawning after warmup never calls the
allocator. The header carries flags and a reference count, intrusive links for
the queues and the core's task list, and the join waker. All that scheduling a
task needs is on its first cache line.

* A task's core spawns, wakes, polls and joins it without a single atomic
  read-modify-write, which would cost more than all the rest. For that, the
  flags and the reference count come in two halves: a plain one for the thread
  of the task's core, and an atomic one for all other threads. A waker may be
  made on one side and dropped on the other, so only the sum of the two counts
  says how many references there are.
* The sum matters when the task finishes, because before that the core's task
  list has a reference. The core then adds up both halves. If nobody but a
  `JoinHandle` on the same thread is left, no other thread can ever reach the
  task again, and freeing it takes no atomics either. That conclusion is safe
  although other threads change their half meanwhile: a waker can only be made
  from another one that still exists, so if the core missed that a waker was
  made, it also counts one more that it thinks still exists. If somebody else
  is left, the core moves its half into the atomic one, and whoever drops the
  last reference frees the task.
* A task woken on its own core and from elsewhere at once is in both run
  queues. So it has a link for each. It is polled once or twice, both of which
  are fine.
* `JoinHandle` is `!Send`. For local tasks the join waker is used without
  atomics, so awaiting a local task does no atomic waker exchange.
* A wake-up from another thread always ends in a write to the atomic half, also
  when the task is queued already. If it only read the flag, the CPU could do
  that before the waker's earlier writes reach other CPUs. The core could then
  poll without seeing them, and nobody would wake the task again.
* Tasks point at their core by raw pointer. Instead of a refcount per task,
  each core counts the tasks it took and those it saw freed. If any outlive
  the runtime (a waker kept on another thread, for example), the count of the
  missing ones moves into the core's shared state, and the last of them frees
  it.
* Panics are caught per task and surfaced as `JoinError::Panic`. That includes
  the destructors of its future and output. A waker made by the application
  may panic too: that ends where it was called, because the caller has others
  to wake and may be in the middle of its bookkeeping. If a panic left the
  completion loop half way, the ring would hand out the same completions again.
* A `JoinSet` links its local tasks into one of two lists, running and
  finished, through their headers. A task that finishes moves itself from one
  to the other, so collecting costs the same however many tasks there are, and
  allocates nothing. Tasks of other cores have a numbered place in the set and
  report that number.

### Scheduling (`src/runtime.rs`)

A tick runs up to 64 tasks, moves cross-thread wakeups from the remote queue
to the local queue, then either flushes and reaps the ring without blocking
(more work queued) or parks: it says that it is asleep, checks once more for
other kinds of work (Dekker-style, SeqCst on both sides), and calls
`io_uring_enter(GETEVENTS, min_complete=1, timeout=next timer)`.

Tasks do not simply run in the order in which they were woken. A core keeps
those that the driver woke when it last had news in a queue of their own, and
runs them first. Whatever is left of them at the next news goes to the end of
the other queue. There are two reasons:

* With thousands of busy connections, going round all of them in turn is the
  worst order for the CPU's cache: when a connection's turn comes, its socket,
  its task and its buffer have just been pushed out by all the others.
* A reader next to 20,000 tasks that compute and yield waited until all of
  them had run, once for every message. With io_uring a listener did so for
  every single connection, because each accept is a request of its own.

The first 24 tasks of every pass are always those that wait longest, in their
order. So where strict order would make a task wait for `n` others, it waits
for at most `2.7n`, however much new I/O there is. In a test without a share,
some of 5,000 connections were not answered for a whole second. The number is a
compromise: with 16, those 5,000 connections get about 7 % more requests per
second, but the 99th percentile on epoll is twice that of strict order instead
of one and a half times. As long as no more than 64 tasks can run at a time,
all of them run in every pass, and this changes nothing.

"Asleep" is a value of the remote queue's head, which only an empty queue can
have. So a thread that pushes a task learns in the same atomic step whether it
must write the eventfd, and does not touch the core again otherwise. That
matters because the task it pushed may have been all that kept the core alive:
the core may run it and end at once. When the eventfd must be written, the
pushing thread holds a reference to the task until it is.

The `block_on` future is woken through a flag of its own: a plain one from its
own thread, an atomic one from others. The core takes the atomic one with a
swap. A load followed by a store could wipe out a wake-up that came in between
while the poll after it still missed what the wake-up was for, and the program
would hang.

A task has 128 operations per poll (its turn): reads, writes, accepts and
channel messages that finish. After that they stay pending and wake the task,
so it goes to the back of the queue and continues once the others have run.
Without this, a task whose socket or channel always has more for it never
returns to the scheduler: a connection flooded while it was read 16 bytes at a
time held up every timer and connection on its core for as long as the flood
lasted. It matters where an operation can finish at once: `PollStream`,
channels fed by another core, datagrams, and everything on epoll and kqueue.
With io_uring, a plain read always goes through the scheduler. Operations that
have to wait do not count, so one task can wait for any number of things. After
a pass in which a turn ran out, the core checks I/O and timers at once instead
of after up to 16 passes. Tokio does the same, with the same number.

Before it says that it is asleep, a core may poll for new work for up to 50 µs,
and for up to 200 µs once that has proved to be worth it. Nobody has to write
its eventfd then. Waking a sleeping thread costs whoever wakes it several
microseconds (an inter-processor interrupt, plus a VM exit on virtual
machines), which under a steady stream of small requests can be more than the
request itself. And the next work is taken up sooner.

What that is worth depends on the other side. A client that waits for each
reply sends its next request sooner if the reply comes sooner, so polling gets
more work done. Requests that arrive at their own pace gain nothing, and the
polling costs the whole length of every gap in CPU time: a core that is busy
for a third of the time then looks fully busy. The length of the gaps does not
tell the two apart. So the core tries it out (`src/trial.rs`): for 96 ms it
takes turns of 4 ms without polling, with up to 50 µs of it, and with up to
200, and compares how much came from outside and how much CPU time its thread
used. It polls for longer only if that brings more by more than a fifth of the
additional CPU time, each taken as a share of the mean of both ways: that is
about 10% more for half as much CPU time again, and about 25% more for three
times as much. This holds for 50 µs against none as well as for 200 against 50.
As 200 µs cost the most, a core does not poll in their turns until 50 have
proved to be worth it.

What comes from outside makes tasks run: I/O, a timer or another thread wakes
them. But the number of wake-ups alone does not tell. A task that takes
everything there is at once, such as one that reads many requests from one
connection, is woken more often while the core polls, and finds less each time.
That made polling look worthwhile, and 100,000 messages/s for one task kept a
core fully busy that now is for about a quarter of the time. So a run in which a
task takes messages from a channel or a datagram socket, or reads or writes a
stream, counts for how much it moved, in units of what such a run moves on
average. At most 16 KiB count in one run, because a few large replies would
otherwise hide how many small ones there were.

What is not counted stands for one unit per wake-up. Two things can therefore
mislead a core:

- A task that empties a channel of another crate at once looks like more work
  when it does so in smaller pieces. The core may then poll in vain.
- A steady stream that brings far more bytes than the requests of clients that
  wait for their replies hides what those gain, and the core does not poll.
  With 64 KiB every ms beside one such client with 200-byte requests, a
  simulation gives 22% fewer requests than with polling.

The order of the turns changes every 24 ms as if by chance. With a fixed one,
work that came every 24 ms fell into the turns of the same way each time, and
that way won or lost for no reason. A turn that the core did not finish, because
it had nothing more to do or a long task took the time, ends where the core last
ran out of work, and does not count if that was within its first ms. A core that
has nothing to do at the start of the 96 ms joins later in them. If too few
turns are left, or the gain may be chance, the trial goes on in later windows.

After an answer the core waits for at most 0.5 s before it tries again, and for
twice as long each time the answer stays the same: up to 4 s while it polls, and
up to 15 s while it does not, because with little to do a trial takes more CPU
time than the work. The price is that a core which has slept for long can take
that long to notice that it would now get more done by polling. All cores take
their turns and trials from one clock. Cores that share clients lose little if
one of them stops polling, and much if all do, so each has to see what all of
them together get done in each way.

The core keeps a running estimate of its idle gaps, each measured from running
out of work to the next work (polling and sleeping together). Gaps that average
more than 75 µs are not polled (150 µs once polling has proved itself, so that
a long gap or two does not stop it). So an idle or lightly loaded core sleeps at
once and burns no CPU. Until the first trial, only gaps under 25 µs are polled.
A core that is busy anyway saves nothing if it stops. So unless it got clearly
less done by polling it goes on, and polls at once when the load changes to one
that waits for its replies.

`Builder::spin` sets one limit in place of these two, and says that the program
wants the lower latency: gaps under half of the limit are then polled without
asking for the price.

Timers do not wait for the polling: a core that polls until one is due fires it,
and one that stops before sleeps only for the rest of the time.

All of this needs the time, and to read the clock takes about as long as to run
a small task. A core often runs out of work for no longer than it takes to ask
the kernel, for instance because its only task has just queued a send. So a core
that polled when it last had nothing to do asks the kernel first, and reads the
clock only if there is nothing. In a trial it does not, because each turn has to
know when it is over.

Polling is cheap with io_uring: it reads the ring's counters and its
task-work flag, and enters the kernel only when there is something to
collect.

`spawn_on(core, || future)` sends a `Send` closure to another core, which
builds the (possibly `!Send`) future there.

### I/O driver (`src/driver/`)

`ring.rs` sets up the ring by hand (`io_uring_setup`, three `mmap`s), tries
`SINGLE_ISSUER | DEFER_TASKRUN | TASKRUN_FLAG`, then `COOP_TASKRUN`, then
plain, and registers the ring fd. `mod.rs` keeps a chunked slab of op slots;
slots never move, so a slot can hold kernel-visible scratch data (socket
addresses for accept/connect) without allocating.

Ownership-based I/O: an `Op<T>` owns the buffers the kernel uses. If the
future is dropped early, `T` moves into the slot and an `ASYNC_CANCEL` is
submitted; the slot (and buffers) are released only when the kernel posts the
completion. An accept that completes after being cancelled has its new fd
closed. Cancels are submitted immediately rather than batched: on Linux 6.x a
cancel sharing a batch with a new accept on the same listener can leave the
new accept stuck (`src/driver/ring.rs` has a regression test).

Datagrams do not always go through the ring. A send on a UDP or Unix datagram
socket hardly ever has to wait, and on a busy socket the next datagram is often
there already. Then `sendto` and `recvfrom` take less time than a request and its
completion, and the task goes on without a pass of the scheduler. So a send is
tried with a system call first, unless requests are queued that take one anyway.
A receive is tried if the last tries on that socket were worth it: after each in
a row that found nothing, twice as many receives go straight to the ring, up to
63. What has to wait then waits in the ring.

Writes to a stream are different. On a busy core they share the call into the
kernel with other requests, and more requests have come in when it returns. Sent
one by one they were no faster, and slower with 8 or 64 connections. But a core
that has just one request to answer makes that call for the answer alone, runs
the task, and makes another one to wait. So there the answer is sent with a
system call, and one call into the ring is left. A core counts as such if no
other task is ready and its idle gaps are longer than 1.5 µs on average, which
is more than the first look into the ring takes. With 8 connections that all
wait for their replies they are not, and at 100,000 requests per second they are
8 µs and more.

A read from a stream that the last one has emptied can be told to wait for data
before it tries (`IORING_RECVSEND_POLL_FIRST`), which saves an attempt in vain.
But if there is data again by then, it costs the kernel a poll and a round
through its task work for nothing. On a busy core there nearly always is. So
each connection goes by what its last reads found, by the same rule as the
receives above. Whether a read had to wait shows in when it finishes: one that
found data does so in the call that submitted it.

A send on a Unix datagram socket must not wait in the ring. Linux lets only some
datagrams wait for a receiver (`net.unix.max_dgram_qlen`: 10, or 512 with
systemd), and looks for room only after it has copied the data. An io_uring request that found none goes on from
there when there is some, and sends an empty datagram (seen on Linux 6.18). So
these requests carry `MSG_DONTWAIT`, which makes them fail instead, and kinetio
waits with a `POLL_ADD` before it tries again. For a socket without a peer
that is not enough, because it is writable whether the receiver of the next
datagram has room or not. So kinetio connects another socket to the same address,
and waits until that one is writable. The epoll driver had sent again and again
there, as every attempt that fails gives an edge. UDP sends look for room before
they copy anything, and can wait in the ring.

`epoll.rs` is the fallback backend. Operations are still built as SQEs, so
nothing above the driver changes. Each SQE runs immediately as a
non-blocking syscall (`recv`/`send` with `MSG_DONTWAIT`, `recvfrom`/`sendto`
for a message with one buffer and no control data, `accept4` with
`SOCK_NONBLOCK`, non-blocking `connect`). If it would block, its slot is
linked onto the fd's read or write waiter list. Each fd is added to the
epoll set once, edge-triggered for both directions, so steady-state I/O
makes no `epoll_ctl` calls. When epoll reports an fd ready, its waiters
retry in order until one would block again. Cancellation unlinks the slot
and completes it with `ECANCELED`.

A read that waits alone on its fd is left to its task: the event only wakes the
task, and the read is tried when that polls it. Before, the driver did the reads
of all fds that were ready, and then the tasks ran and answered. With 100
connections on a busy core the kernel then had so much memory to give back at
once that it interrupted the cores it came from (`skb_attempt_defer_free`),
which took 5% of the server's time. Besides, a read that is dropped before its
task gets there has taken nothing, so a `timeout` or `select!` around it loses
no data here. (An io_uring request may have finished by then.) The slot keeps
its place in the list, so closing the fd or cancelling the read still finds it.
Where several wait for data of one fd, the driver does the reads, because the
next in line must not depend on when the task of the first one runs.

An edge comes only once, so what the driver believes about an fd has to be
true. For each direction it is one of three things. *Blocked*: an attempt has
just failed, and an edge will follow; operations wait for it without a system
call. *News*: there was an edge; operations are tried, and a `POLL_ADD`
completes at once. *Unknown*: anything else, such as after a `POLL_ADD`, since
the driver does not see what its caller does next; operations are tried, and
a `POLL_ADD` registers the fd again, which makes epoll look at it and report
it if it is ready. So a poll reports how things are, as io_uring's does, and
no caller has to tell the driver what it did with the fd. `PollStream` does
tell it about an `EAGAIN` and about short reads, which saves asking.

A read that gets less than there was room for has emptied a TCP socket, so
the fd is *Blocked* after that without another attempt: a request costs one
`recv`, not a second one that fails. That is only true of data. The end of
the stream, an error, or a byte marked as urgent (where reads stop) may have
come along, and the edge for them is used up. So the driver keeps what the
last edge said, and goes on reading after `EPOLLRDHUP`, `EPOLLHUP`,
`EPOLLERR` or `EPOLLPRI`; kqueue says how many bytes there are, and whether
the stream has ended. Other sockets are always read until one attempt fails,
because a short read there is the end of a message, or data that came with a
file descriptor. An `EAGAIN` is not always true either: if a signal arrives
while Linux reads from the place of urgent data, it says so whatever is
behind that. After an edge with `EPOLLPRI` the driver asks epoll once more
before it believes one.

A core registers an fd once and remembers that, and the system gives the
number of a closed one to the next. So there is a count for every number of
how often it was closed or handed out by kinetio, on any core. An entry with
another count is not used.

The wakeup eventfd sits in the epoll set level-triggered, and parking is a
single `epoll_pwait2` (falling back to `epoll_pwait`) with the next timer
deadline. A busy core checks for readiness every 4 ticks while there is news,
and every 16 otherwise, because here that is a system call of its own. The
backend allocates nothing per operation: the waiter lists run through the
existing slot slab, and the fd table grows only when a higher fd number
appears.

On macOS and FreeBSD the same backend runs on kqueue (`EV_CLEAR` read and
write filters, registered once per fd), with an `EVFILT_USER` event on the
core's kqueue as the wakeup. Neither system promises a stable system call
interface, so `src/sys/bsd.rs` declares the few C library functions it needs
with `extern "C"`, with per-system constants and `struct kevent` layouts
where the two differ; Linux keeps its raw system calls (x86_64, aarch64,
riscv64 and loongarch64).

`iocp.rs` is the Windows backend, built on I/O completion ports, which like
io_uring report finished operations rather than readiness. Each SQE becomes
an overlapped call whose `OVERLAPPED` lives in the operation's slot:
`WSARecv`/`WSASend`, `WSARecvFrom`/`WSASendTo`, `AcceptEx`, `ConnectEx`, and
`ReadFile`/`WriteFile` at an offset. Handles are tied to the port with
`FILE_SKIP_COMPLETION_PORT_ON_SUCCESS`, so an operation that can finish at
once completes inline, with no packet. A dropped operation is cancelled with
`CancelIoEx`, and its slot and buffer are released only when the cancelled
packet arrives, as on io_uring. `POLL_ADD` (used by `io::PollStream`) and
the wait before a receive into the buffer pool are AFD polls, the request
Winsock's own `select` makes, completed through the same port. A handle can
be tied to only one port, so packets for an operation another core started
on it are posted on to that core's port. A core parks in
`GetQueuedCompletionStatusEx` (up to 256 completions per call) and is woken
with `PostQueuedCompletionStatus`; a short park timeout is a
high-resolution waitable timer tied to the port with
`NtAssociateWaitCompletionPacket`, as Go's runtime does. Everything is declared by hand in
`src/sys/windows.rs` with `raw-dylib` linking, so there are no dependencies
and no import libraries.

Windows 11 also has IoRing, an io_uring-like submission queue. It covers
only file reads and writes (no sockets), so it would not help a network
runtime; it may be worth adding later for `kinetio::fs`.

### Buffers (`src/buf.rs`)

`IoBuf`/`IoBufMut` describe memory with a stable address (`Vec<u8>`,
`Box<[u8]>`, `&'static [u8]`, `String`). `FixedBuf` is a per-core pool
registered with `IORING_REGISTER_BUFFERS` and used with `READ_FIXED` /
`WRITE_FIXED`, so the kernel skips page pinning per operation.

### Timers (`src/time.rs`)

A per-core hierarchical timing wheel: 6 levels of 64 slots, 1 ms per slot
at the bottom and 64 times coarser per level, about 2 years in all.
Entries sit in a recycled slab and link into their slot's list by index;
each level has a 64-bit mask of occupied slots, so arming, cancelling and
finding the next deadline are O(1). A cancelled timer (a `timeout` whose
work finished first) is unlinked at once, so nothing piles up. Deadlines
round up to the next millisecond, as in Tokio. A sleep compares its
deadline with the time of the core's last timer pass instead of reading
the clock again. No kernel timer is armed per sleep; only the next
deadline is passed to the park call.

### Blocking pool (`src/blocking.rs`)

Grows on demand to 512 threads, idle threads exit after 10 s. One
recycled block per call holds the closure, result and waker; an atomic state
word decides which side, the pool thread or the handle, drops the result and
frees the block. Starting a pool thread still allocates.

## Phased plan

1. **Phase 1 (this PR): core runtime.** Tasks, executor, io_uring driver,
   timers, TCP, registered buffers, blocking pool, multi-core launcher with
   `spawn_on`, zero-allocation tests, benchmarks against Tokio and Monoio.
2. **Phase 2: throughput and portability.**
   * Opt-in spreading of uneven load across cores. Done: `spawn_balanced`
     puts an unstarted task on a runtime-wide intrusive queue; a core takes
     a fair share (at most 32, in one lock) whenever its own queue runs
     dry, and every 32 scheduler passes while busy. Pushing wakes one
     sleeping core. A task becomes the taking core's own on first poll and
     never moves again, so its future may hold `!Send` state and nothing
     on the hot path pays for cross-core synchronisation. The last core to
     shut down cancels whatever was never taken.
   * epoll fallback driver for kernels or sandboxes without io_uring
     (Docker's default seccomp profile blocks it). Done.
   * Multi-core echo benchmark against Tokio multi-thread and Monoio
     per core. Done.
   * Multishot accept and multishot receive with provided buffer rings.
     Done: `TcpListener::incoming`, `TcpStream::recv_stream` and
     `Builder::buffer_ring` (`src/buf_ring.rs`). A multishot request keeps
     its CQEs in its slot until the owner reads them; dropping it cancels
     the request and releases any fds or buffers that arrive afterwards.
     On io_uring each receive takes a whole buffer. Registering the ring
     with `IOU_PBUF_RING_INC` (6.12+) would pack small receives into one
     buffer, but the kernel does not report where in the buffer a receive
     landed, and working it out from completion order mixed up the bytes
     of different sockets under load, so kinetio does not use it. On epoll
     the driver emulates buffer selection and packs small receives into
     the current pool buffer, which it can do exactly because it makes the
     `recv` call itself. `RecvStream::pause` stops receiving without
     losing data the kernel already took; dropping the stream discards it. A buffer returns to the pool when every
     message in it has been dropped. An empty pool is backpressure:
     receivers wait for a buffer instead of failing.
   * Hierarchical timing wheel for very large timer counts. Done (see
     Timers above).
   * UDP, Unix sockets and files. Done: `net::UdpSocket` (`send_to` and
     `recv_from` with a message header, plus connected `send` and
     `recv`), `net::UnixListener` and `net::UnixStream`, and `fs::File`
     with positioned `read_at`/`write_at`, `sync_all` and `sync_data`. The
     message header lives in the op slot's scratch memory, so it stays put
     while the kernel uses it. On epoll, regular files are always ready, so
     file operations run directly on the core.
   * One UDP port on every core. Done: `UdpSocket::bind_reuseport`
     mirrors the TCP listener, and `net::UdpGroup` binds one
     `SO_REUSEPORT` socket per core and attaches a classic BPF program
     (`SO_ATTACH_REUSEPORT_CBPF`) that loads the receiving CPU and returns
     the index of that CPU's socket: `ret A` (after one subtraction) when
     the cores sit on consecutive CPUs, otherwise a chain of
     compare-and-return pairs. An index past the end makes the kernel fall
     back to its hash. The kernel numbers a group's sockets in bind order,
     so the group binds them all on one thread before the cores start and
     each core then takes its own; that is why it is a separate type
     rather than a per-core `bind`. cBPF needs no privileges, unlike an
     eBPF `SK_REUSEPORT` program. `net::TcpGroup` does the same for TCP
     listeners, where the choice is made once per connection, when it
     opens. It is optional because it only helps when the CPUs that
     receive connections are the ones the cores run on, and evenly loaded.
   * Many UDP datagrams per call. Done: `UdpSocket::send_segments` attaches
     a `UDP_SEGMENT` control message to its `sendmsg`, so the kernel cuts one
     buffer into up to 64 datagrams, and `recv_segments` reads the `UDP_GRO`
     control message that tells the size of merged ones. The control message
     lives in the op slot's scratch memory like the header. The first
     segmented send asks the kernel once per socket whether it knows the
     option, because an old one would ignore it and send one large datagram.
     A device that cannot do it (`EIO`) turns it off for the socket; a size
     it refuses falls back to single sends for that batch. Merging is opt-in
     per socket (`set_gro`), since `recv_from` cannot report it.
   * Zero-copy send, Unix datagrams and metadata. Done:
     `TcpStream::write_zc` submits `IORING_OP_SEND_ZC`, which posts two
     completions: the result (flagged `F_MORE`), then a notification once
     the kernel stops reading the buffer. The slot waits in a `ZcWait`
     state between the two, so the future, and the buffer it returns,
     resolve only after the notification; a dropped send stays an orphan
     until then. `net::UnixDatagram` receives with the UDP message machinery
     and returns the sender as an inline `UnixAddr`. `fs::metadata` calls
     `statx` inline (see Known limits for why).
   * Paths and directories. Done: `fs::rename`, `remove_file`,
     `remove_dir`, `create_dir`, `File::allocate` and `File::start_sync`
     submit `IORING_OP_RENAMEAT`, `UNLINKAT`, `MKDIRAT`, `FALLOCATE` and
     `SYNC_FILE_RANGE`; on epoll
     they are direct system calls and on other systems they run on the
     blocking pool. `MKDIRAT` came with Linux 5.15, so `create_dir` falls
     back to the pool on older kernels. Paths are copied into a recycled
     block with a NUL at the end, so none of these allocate after warmup.
     io_uring cannot list directories: `fs::read_dir` calls `getdents64`
     on the blocking pool, with a 64 KiB buffer that moves there and back,
     and lends each entry's name out of it. A listing whose read was
     dropped fails from then on instead of looking complete.
   * File changes. Done on Linux: `fs::Watcher` waits on an `inotify`
     descriptor with `IORING_OP_POLL_ADD` (or epoll), as `signal::Signals`
     does on its `signalfd`, then reads up to 4 KiB of changes into a buffer
     it keeps and lends the names out of it. It lets other tasks run after
     each batch, so files that never stop changing cannot keep the core.
     A dropped wait stays with the watcher, so no change is lost. macOS and
     the BSDs only report changes to files that are held open (kqueue's
     `EVFILT_VNODE`) and do not name what changed in a directory, and Windows
     has another model again, so there `Watcher::new` is `Unsupported` and
     callers look at files from time to time.
   * Files on sockets. Done: `TcpStream::send_file` runs `sendfile` on the
     blocking pool, because it may wait for the disk (io_uring's `splice`
     needs a pipe per connection and always takes a kernel worker too). The
     core first waits for room in the socket through the ring, and
     `SO_SNDTIMEO` makes the pool thread give up after a clock tick without
     any, so slow receivers cannot take up the pool. The thread works on a
     descriptor of its own (`dup`), so a dropped future cannot make it write
     to a descriptor that has been closed and reused.
   * Channels. Done: `sync::oneshot` (one recycled block, no allocation
     after warmup) and `sync::mpsc`, a bounded ring of sequence-numbered
     slots. Senders claim a slot with one compare-and-swap; the single
     receiver needs none. A send wakes the receiver only when it is
     waiting, and senders wait for room in a queue touched only when the
     ring is full. Both work across cores.
3. **Phase 3: ecosystem.**
   * Batched ecosystem I/O. Done: `io::RingStream` has `PollStream`'s
     interface but goes through the io_uring queue. Reads come from the
     core's buffer ring through one multishot receive per connection, and
     are copied into the caller's slice. Writes are copied into one of two
     per-connection buffers that swap roles, and go out as one send
     request with `MSG_WAITALL`, which the kernel finishes by itself, so
     `flush` does not wait for it and a response costs its task no second
     wake-up (an error surfaces on the next write). Every connection that became ready in a
     loop turn is served by the same `io_uring_enter`, where `PollStream`
     makes a `recv` and a `send` call per request. The price is the two
     write buffers per connection and one copy each way. Where a receive's
     data starts in a shared buffer (epoll) is worked out when the
     completion is reaped, because tasks run in any order.
   * Ecosystem I/O. Done: `io::PollStream` gives any kinetio stream socket
     `poll_read`/`poll_write` on borrowed slices. It calls `recv`/`send`
     directly and, only when the socket is not ready, waits on an io_uring
     poll request (or the epoll driver's equivalent). It keeps no buffers,
     so a connection costs only what the library above it holds. After a
     short read it waits for readiness instead of making a `recv` that
     would fail; on epoll and kqueue only if the driver is sure that the
     socket is empty. The `tokio-io` feature implements
     `tokio::io::AsyncRead`/`AsyncWrite` and the `hyper` feature
     `hyper::rt::Read`/`Write` plus `compat::HyperExecutor`, so hyper and
     axum run unchanged (`examples/hyper_hello.rs`, `examples/axum_hello.rs`).
     Both features are off by default.
   * Done: `#[kinetio::main]` and `#[kinetio::test]`, with an optional
     `workers = N`. The `kinetio-macros` crate rewrites the token stream
     with `proc_macro` alone, without `syn` or `quote`. It is on by default
     through the `macros` feature.
   * Done: observability. `kinetio::stats()` reads the current core's
     counters (tasks, spawns, armed timers, I/O in flight, completions,
     parks). `Builder::on_thread_start`/`on_thread_stop` and
     `on_park`/`on_unpark` hook into each core's life for logging, tracing
     spans or metrics export. A core without hooks pays one branch.
   * Done: topology. `topology::numa_nodes()`, `node_of_cpu`, `current_cpu`
     and `current_node` read `/sys` and `getcpu`, and `Builder::cpus(list)`
     places cores on chosen CPUs, for example one runtime per NUMA node.
   * gRPC. Done: `examples/grpc_hello.rs` serves a tonic service through
     hyper's HTTP/2 connection on kinetio, and `bench -- grpc` compares it
     with `tonic::transport::Server` on Tokio.

## Testing and correctness

* `tests/stress.rs` runs randomised cross-thread races: wakes by value, by
  reference and through clones from other cores; aborts and dropped or
  awaited `JoinHandle`s; balanced spawns; oneshots and mpsc channels whose
  ends are sent, dropped or awaited on different cores; timers that must
  never fire early; and a panic on one core. Every future counts its
  drops, so a leak or a double drop fails the test, and a watchdog turns a
  hang into a failure. `STRESS_ROUNDS=N` runs longer.
* `tests/task_refs.rs` makes, uses and drops handles and wakers everywhere they
  can be: on the task's core, on other threads, outside the runtime, inside
  another one, and after the runtime has ended.
* CI runs the tests on x86_64 and aarch64, on both drivers, and runs them
  again under AddressSanitizer and ThreadSanitizer (nightly).
* Bugs these found and fixed: an mpsc channel of capacity 1 could lose
  values (the ring now has at least 2 slots); a oneshot sender woke the
  receiver after the receiver could already free the channel, a
  use-after-free (the sender now marks itself gone only after the wake);
  and in `Builder::run` a core whose own future had finished shut down and
  cancelled work other cores sent it (cores now stay up until every
  core's future is done).
* Nothing leaks. A runtime dropped while one of its tasks is still
  referenced (a `JoinHandle` or waker kept elsewhere) keeps its small
  shared state alive, because tasks point at it without a reference
  count; the last of those tasks to go frees it.
* `ci/miri.sh` runs the unit tests and the tests of tasks, join sets,
  channels, timers, panics and TCP under Miri, which finds undefined
  behaviour and data races, and lets loads return every old value that the
  memory model allows. Miri cannot run inline assembly. So there the few
  system calls that a core with the epoll driver needs go to the C library
  functions that Miri knows. io_uring, files and UDP are not covered.

## Errors, not panics

kinetio never panics. Clippy denies `unwrap`, `expect`, `panic!`,
`unreachable!`, `todo!` and `unimplemented!` in the library, so this is
checked on every build, and `tests/no_panic.rs` exercises the paths that
used to panic.

* **The kernel refuses I/O.** `io_uring_enter` and `epoll_wait` already
  treat "interrupted", "try again" and "busy" as success. Any other failure
  is counted (`Stats::io_errors`, `Stats::last_io_error`), passed to the
  `Builder::on_io_error` hook, and the core pauses briefly before trying
  again: 200 µs, doubling up to 10 ms while failures continue, back to
  nothing on the first success. A core never stops.
* **The submission queue is full and the kernel won't take it.** After a few
  attempts with a short pause, the operation that did not fit is completed
  with the kernel's error, exactly as if the kernel had failed it, so its
  task sees an `Err` and everything else keeps running. A close that cannot
  be queued is done directly; a cancellation needs nothing.
* **Used outside a runtime.** `spawn`, `spawn_on` and `spawn_balanced` return
  a handle that yields `JoinError::Rejected`; so does `spawn_on` with a core
  index that does not exist. I/O returns an error ("not inside a kinetio
  runtime") and hands the buffer back. `stats()` reports zeros,
  `current_core()` and `num_cores()` return 0, and a sleep never ends.
* **Nested runtimes.** `try_block_on` (free function and `Runtime` method)
  returns an error instead of deadlocking. `block_on` is the one-line
  convenience that panics in that case, and says so; servers use
  `try_block_on`. `#[kinetio::main]` prints the error and exits with
  status 1 instead of panicking.
* **Polled after completion.** `JoinHandle`, `spawn_blocking`'s handle, I/O
  futures and channel sends stay pending instead of panicking.
* **Starting cores.** If `Builder::run` cannot start a core's thread, the
  other cores run as normal, work sent to the missing core is cancelled
  (its handles yield `JoinError::Cancelled`), and `run` returns the error
  when they finish. If the blocking pool cannot start any thread, the job
  runs on the caller instead of waiting forever. A poisoned lock is used as
  is: every update under it is a single step.
* **Internal invariants** (a free list whose head is in use, a slot in an
  unexpected state) are checked and handled: a fresh slot is used instead,
  or the operation reports `ECANCELED`, rather than stopping the core.

Panics that come from the application are not kinetio's: a task's panic is
caught and returned as `JoinError::Panic`; a `spawn_blocking` closure's panic
is resumed in the task that awaits it, as `std::thread::JoinHandle::join`
would report it. Out-of-memory aborts as everywhere in Rust.

## Known limits

* Linux (x86_64, aarch64, riscv64 or loongarch64), macOS, FreeBSD 12+ and
  Windows. io_uring needs Linux 5.11+ (`IORING_FEAT_EXT_ARG`); otherwise the
  epoll backend is used. macOS and FreeBSD use kqueue and Windows uses I/O
  completion ports, with no other choice.
* Unix sockets (`UnixStream`, `UnixListener`, `UnixDatagram`) and the
  Unix-only metadata fields (`mode`, `uid`, `ino`, ...) do not exist on
  Windows. `TcpListener::bind_reuseport` returns `Unsupported` on Windows,
  which cannot spread one port's connections over several sockets: accept
  on one core and hand connections to others with `spawn_on`.
* macOS shares a port between `SO_REUSEPORT` sockets but gives everything to
  the one bound last. For TCP kinetio spreads connections itself: the
  listeners a process makes for one address with `bind_reuseport` are
  duplicates of one socket, and the one that accepts a connection passes it
  to a listener picked evenly from all (`net::share`). It is not spread
  between processes. Each new connection wakes every waiting listener, so
  opening one costs more with more cores; requests on it do not. FreeBSD
  spreads connections in the kernel with `SO_REUSEPORT_LB`, which
  `bind_reuseport` uses there. UDP datagrams are not spread on either.
* macOS does not let a program pin a thread to a CPU, so `Builder::pin_cores`
  has no effect there and `topology` reports no current CPU. FreeBSD pins
  with `cpuset_setaffinity` but does not report the current CPU either.
* On Windows a parked core waits up to 100 ms on a high-resolution
  waitable timer (Windows 10 1803 and later), whose expiry is posted to the
  completion port, so short timers fire on time instead of on the next
  15.6 ms system tick. Longer waits, and older Windows, use the port's own
  timeout and are rounded up to that tick.
* Registered buffers (`FixedBuf`), multishot accept and receive, and
  zero-copy send are io_uring features; elsewhere they fall back to the
  plain operations with the same results.
* A multishot receive on io_uring (`io::RingStream`, `TcpStream::recv_stream`)
  can miss data behind a byte marked as urgent until more arrives, if a
  signal comes at the moment Linux reads that far. The kernel ends that
  attempt with `EAGAIN` and does not look again.
* A task blocked in synchronous code, or in a loop that awaits nothing but
  operations that never wait (`fs::metadata`, core-local `sync` types, timers
  already due), still stalls its core; use `spawn_blocking`, or `yield_now`
  now and then.
* `fs::metadata` runs `statx` inline on the calling core, because io_uring
  always hands `statx` to a worker thread at five times the cost of a
  cached lookup. A lookup that misses the cache (a cold disk, NFS) blocks
  the core until it returns; use `spawn_blocking` for such paths.
* A zero-copy send (`write_zc`) completes only after the kernel's
  notification that it no longer reads the buffer, so the buffer is safe to
  reuse when it comes back. Kernels without `IORING_OP_SEND_ZC` (before
  6.0) and the epoll backend fall back to a copying send.
* Cross-core `spawn_on` is not allocation-free (one allocation per call).
* `io::RingStream` frees its write buffers when a connection goes idle only
  if they grew past 64 KiB, and only once a read finds nothing to read. A
  connection that never reads keeps them until it is dropped.
