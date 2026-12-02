# Architecture

Layering per spec §3 (R-020..R-022):

```
L4  Python user code / ASGI app
L3  python/cadeloop: Loop facade, EventLoopPolicy, Config, CLI     [Python]
L2  crates/pyshim: CoreLoop/Handle bindings, HTTP+ASGI engine (M2) [Rust/PyO3]
L1  crates/core::reactor: completion dispatch, timer heap, queues  [Rust]
L0  crates/core::backend: IOCP | RIO | epoll (Linux) | portable   [Rust]
```

## Crate split

`cadeloop-core` has **no Python dependency**. Everything is generic over an
opaque callback token `T`; the pyshim instantiates `T = Py<PyAny>`. This
keeps L0/L1 state machines unit-testable on any host and concentrates every
GIL assumption in one pyshim module (`gil_boundary`, R-010).

## Threading & GIL model (R-021)

One reactor thread per loop == the thread that called `run_forever`. Each
tick:

1. **GIL held**: drain cross-thread queue, absorb timer cancellations,
   collect expired timers, compute poll timeout
   (0 if ready work exists; else min(next deadline, 100ms) — R-030).
2. **GIL released** (the only release point): backend poll —
   spin-then-park (R-060), then `GetQueuedCompletionStatusEx` batch 256.
   A park that ends at a timer's deadline also arms a high-resolution
   waitable timer whose expiry reaches the port as a wait completion
   packet, so it ends on time instead of on the next 15.6 ms clock
   interrupt (`precise_parks` in `loop.stats()`).
3. **GIL re-acquired once per batch** (not per event): translate
   completions -- readiness watches the poll reported join this tick's
   batch -- then dispatch every callback that was ready when the tick
   began (R-054; asyncio's `_run_once` snapshot, so `stop()` takes effect
   after the whole iteration), then the transport events' protocol
   callbacks, then the timers that came due: asyncio's order, previous
   callbacks, I/O, timers (ADR-32). Callbacks run via a direct vectorcall
   inside `PyContext_Enter`/`Exit`; a transport event is routed when it is
   dispatched, so it sees what the iteration's earlier callbacks did to
   its transport.

The loop clock is `CLOCK_MONOTONIC` -- `time.monotonic()`'s clock -- on
Linux, and aligned to it at loop creation elsewhere (R-061). The reactor
keeps one reading per tick for timer expiry and poll timeouts;
`loop.time()` and every `call_later` deadline read it fresh, as asyncio
does.

### The state-cell protocol (why no lock)

Loop state lives in an `UnsafeCell` guarded by thread-affinity + the GIL
rather than a mutex (see `gil_boundary.rs`). Holding a lock across the
GIL-released poll would deadlock with any GIL-holding thread blocking on
that lock (poll thread needs the GIL back; GIL holder waits on the lock).
The protocol raises asyncio's standard "non-thread-safe operation" error
instead of blocking, making the deadlock structurally impossible. Only one
state is unreachable from another thread: the loop parked in its poll, which
holds its borrow across the GIL release. At any other moment the GIL
serializes access, so other threads may call into the loop as asyncio
allows (outside debug mode); `call_soon`, `call_soon_threadsafe`,
`call_later` and `call_at` reach even a parked loop by handing the callback
or timer over the lock-free MPSC queue and waking it (R-022). `stop`, `time`
and `is_running` touch only atomics.

Commands on what the loop owns take the same queue whenever they are made
off the loop's thread while it runs: a transport's `close`, `abort`,
`write`, `write_eof`, `pause_reading` and `resume_reading`, and a server's
`close`, are carried out on the loop's thread in the order they were made
(ADR-36). Finalizers make such calls from wherever the garbage collector
happens to run -- asyncio's `StreamWriter.__del__` closes its transport --
so refusing them left connections open.

A command handed over has not happened yet when the call returns.
`is_closing()` already answers for a handed-over `close()` or `abort()`;
everything else follows once the loop's thread has carried the command out:
`get_write_buffer_size()` does not count bytes still on their way, so a
thread producing output cannot throttle itself on it alone (the same as
`call_soon_threadsafe(transport.write, data)` on any loop), and a `write()`
handed over behind a `write_eof()` is refused when its turn comes, which
the loop's exception handler hears about rather than the caller.

### Python-reference hygiene

No Python reference is ever dropped inside the state critical section: a
decref can run `__del__`/GC, which may re-enter the loop and alias the
`&mut` state. Discarded tokens (cancelled timers, close-time drains) are
routed to a *graveyard* vector and dropped after the critical section ends.

## Memory (R-070..R-075)

* mimalloc v2 is the extension's global allocator (Python's allocator
  untouched; v3 crashed new threads once the importing thread exited,
  ADR-53).
* Buffer slabs: 2 MiB regions (VirtualAlloc, large pages attempted,
  silent fallback), size classes {4K, 16K, 64K}, per-class freelists,
  thread-affine (no locks), refcounted slots (kernel op + each exported
  memoryview hold refs), debug poisoning `0xDD`. RIO registers each region
  exactly once (cookie stored per region).

## Op lifecycle (R-037)

Every kernel op owns a pinned slab slot (`OVERLAPPED` first field,
container-of recovery, generation-checked). State machine
`Free -> Posted -> {Completed | Cancelled -> Completed} -> Free`; a slot
recycles only after its completion is reaped, `CancelIoEx` tolerates
`ERROR_NOT_FOUND`, and stale completions are debug-fatal / release-ignored.

## Linux, and the portable backend

On Linux every `backend` value resolves to the epoll backend
(`crates/core/src/backend/epoll.rs`). It emulates the IOCP operation
surface over readiness: `post_*` makes the syscall at once (an inline
completion, as with `FILE_SKIP_COMPLETION_PORT_ON_SUCCESS`), and on
`EWOULDBLOCK` parks the op until epoll reports the descriptor ready, then
finishes it and emits the same `Completion` events IOCP would. L1 to L3
therefore run the same code on both platforms, sockets included, and Linux
wheels (manylinux2014) are published.

Because epoll's receives only read inside a poll, a plain protocol's large
reads (32 KiB and up) are turned into `bytes` at dispatch, one at a time,
with the next receive posted after the delivery; and a write flushed as it
is made has its send settled before `write()` returns (ADR-34). The
completion backends keep the path described above.

Other hosts (macOS, the BSDs) get the portable backend: a condvar-based
completion queue that handles timers, `call_soon` and
`call_soon_threadsafe`, enough to develop and test loop semantics anywhere.
It has no socket operations and is not published.

## Facade fast paths (R-050)

`Loop.__init__` binds the native methods (`call_soon`, `call_later`,
`call_at`, `time`, `stop`, ...) directly onto the instance, so hot calls hit
the PyO3 method with no Python wrapper frame. The facade supplies the
long-tail surface: futures/tasks, executors, DNS (IP literals resolved
without a lookup, the rest on the default executor, plus an opt-in TTL
cache; R-055),
exception-handler machinery, asyncgen shutdown, and milestone-gated
`NotImplementedError`s for I/O that hasn't landed.

## The M2 native HTTP/ASGI engine (R-080..R-086)

One connection = one `HttpConn` living INSIDE the transport entry
(`ProtoKind::Http` — the same L2 state machine that runs Python
protocols, with no `Transport` pyobj and no protocol callbacks). Data
path per recv completion:

```text
in-cell (phase 1/translate):  llhttp feed over the recv slot
                              -> completed Requests queue on the conn
                              -> slot re-posted immediately
                              -> parse error? serialize 4xx + close, done
phase 2 (GIL, out-of-cell):   HttpPump event -> scope dict (interned keys,
                              lifespan-state copy) -> app(scope, recv, send)
                              stepped eagerly via PyIter_Send (R-056)
send() (app -> wire):         validate + serialize head/body in Rust ->
                              corked write queue (same R-035 machinery as
                              transport writes; flushed same tick)
```

A body of 16 KiB or more is not serialized at all: the queue holds the
application's `bytes` object behind the head and the kernel reads from it
(ADR-33); large `websocket.send` payloads go the same way.

Framing is decided at the FIRST `http.response.body`: complete responses
get `content-length`, streams get chunked (HTTP/1.1) or close-delimited
(HTTP/1.0), caller-supplied `content-length` streams raw, HEAD suppresses
body bytes. `date:` comes from a per-second cache; `server: cadeloop` is
fixed (R-084).

The request cycle ends when the app coroutine RETURNS (ADR-18). A request
that never suspends allocates no Task and no Future; a suspending one
gets an `AppTask` driver that registers itself as
`asyncio.current_task()` while stepping (ADR-19) — this is what keeps
Starlette/anyio task groups working on the eager path. `receive()` after
the body has been delivered parks on a real future resolved with
`http.disconnect` at EOF/teardown/request-end, so disconnect listeners
never poll.
