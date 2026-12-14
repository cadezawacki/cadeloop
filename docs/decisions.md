# Design decisions (ADR log)

## ADR-1: Project name `cadeloop`
Owner renamed the spec's `iceloop` to `cadeloop` (matches the repository).
All R-004 API mechanics unchanged: `cadeloop.EventLoopPolicy()`,
`cadeloop.new_event_loop()`, `cadeloop.serve(...)`, `python -m cadeloop`,
env prefix `CADELOOP_`.

## ADR-2: Python-free core crate
`cadeloop-core` is generic over the callback token; all PyO3 code lives in
`cadeloop-pyshim`. Consequences: L0/L1 state machines proptest on any host;
R-010's `gil_boundary` isolation is structural, not a convention.

## ADR-3: Portable dev backend
The spec targets Windows-only production backends, but development and this
repo's own CI need runnable loop semantics everywhere. A condvar-based
completion queue implements poll/wakeup only (no sockets). It is explicitly
not a supported production target and is unreachable from shipped wheels.

## ADR-4: Thread-affinity state cell instead of a lock (pyshim)
A mutex held across the GIL-released poll deadlocks with GIL-holding
threads that touch the loop. Instead: `UnsafeCell` + owner-thread protocol
that *raises* asyncio's "non-thread-safe operation" error from foreign
threads while running. Cross-thread APIs are atomics + lock-free queue
only. See `gil_boundary.rs` for the soundness argument and the nogil
migration note.

## ADR-5: Graveyard protocol for Python refs
Nothing inside the state critical section may drop a `Py<T>` (decref can
run `__del__`/GC → re-entrancy → aliasing the `&mut` state). Heap/reactor
APIs therefore never drop tokens; they hand them back (`take_graveyard`,
`clear_pending`) for disposal outside the critical section.

## ADR-6: PyO3 pinned to 0.24
Spec floor is 0.21; 0.24 is the newest line vetted for this codebase's
patterns (frozen classes, `as_super`, vectorcall ffi). Upgrades are
deliberate bumps with CI proof, not floating.

## ADR-7: M0 facade completes the loop surface in Python
Hot paths (call_soon/timers/time/run) are native and bound directly onto
instances; the long tail (executors, exception handlers, asyncgens) is
Python for correctness-first iteration speed. Native migration happens
per-path when profiles justify it (R-050 lists the required fast paths —
all scheduling ones are already native).

## ADR-8: `panic = "abort"` in release (R-111)
Mandated by spec; in a Python extension this means any release-mode Rust
panic kills the process. Policy: no panics on user-reachable paths
(`debug_assert` + release-tolerant fallbacks, e.g. stale-completion drops);
CI runs the test suite in both profiles.

## ADR-9: Windows verification from a Linux dev box
This tree was authored on Linux: Windows code paths are gated behind
`cfg(windows)` and verified with `cargo check/clippy --target
x86_64-pc-windows-msvc` (zero warnings) plus PYO3_CROSS checks for the
extension. Functional Windows verification happens in the GitHub Actions
matrix (build, tests, conformance on windows-2022/2025). Until those
runners execute the IOCP paths, treat them as compile-verified, not
behavior-verified.

## ADR-10: Benchmark honesty
Only the L1 scheduling layer is benchmarkable off-Windows. The README's
Linux report is labeled as such: it compares scheduling primitives against
stdlib/uvloop/rloop on the portable backend and makes no claim about the
R-003 acceptance targets, which are Windows two-machine runs (R-131).

## ADR-11: Linux is a first-class dev/test target (epoll backend)
Owner directives — drop-in coverage of the full asyncio surface, Linux
benchmarking — override the spec's "no Linux support" non-goal (§15). The
epoll backend emulates the IOCP completion-style op API (proactor-over-
epoll), so ONE Rust transport layer serves both platforms and every
transport test runs in this repo's Linux CI. Production wheels remain
cp311-win_amd64; Linux perf headroom (EPOLLET, io_uring) is documented,
not chased.

## ADR-12: Transports live in Rust
A Python transport layer over sock_* futures would concede uvloop's whole
advantage. Transports are Rust state driven during completion translation;
protocol callbacks are cached bound methods; events cross the state-cell
boundary as pre-built payloads (see ADR-5's graveyard rule, now extended
to buffers).

## ADR-13: pause_reading never cancels the in-flight recv
Cancelling creates completion/slot-reuse races (a cancelled op's completion
may already be queued carrying data) and costs syscalls. Pausing merely
stops re-posting; the in-flight result is delivered (asyncio's pause is
advisory) and reading resumes for free. Belt-and-braces: kernel ops hold a
buffer-slot refcount released only when their completion is reaped, so no
teardown ordering can recycle a slot the kernel may still write (R-073).

## ADR-14: The GIL is released only for polls that can block
R-021 mandates GIL-released polling; a zero-timeout reap cannot block, and
the save/restore costs ~100ns/tick. Ticks with pending ready work poll
non-blocking WITH the GIL held. This plus the epoll no-op-poll fast path
and single-clock-read rule keeps the M1 tick at M0's scheduling cost
(verified: call_soon_chain 3.26M ops/s before/after).

## ADR-15: TLS ships now via stdlib sslproto
R-059 explicitly allows "a compatibility path built on ssl.MemoryBIO in
Python (correctness first)" — that is asyncio.sslproto.SSLProtocol over
our transports, exactly uvloop's approach. HTTPS works today; the native
OpenSSL-BIO engine remains the M4 performance item.

## ADR-16: pyo3 freelist rejected after measurement
rsloop uses `#[pyclass(freelist=1024)]` on its handle types. Measured
here, pyo3's freelist LOCKS (a `parking_lot`-style mutex on every
alloc/dealloc): call_soon went 343ns → 781ns. Reverted; plain mimalloc
allocation wins. Lesson recorded because the flag looks like a free win.

## ADR-17: HTTP parsing is llhttp-in-cell; ASGI dispatch is phase 2
The M2 engine parses inside the state cell (vendored llhttp 9.2.1,
strict mode, C + Rust accumulators — no Python execution, satisfying the
gil_boundary contract) and queues completed requests. Python runs only in
phase 2: scope dict, app coroutine, send/receive. Response bytes are
serialized in Rust and enter the same corked write queue as transport
writes (R-035/R-084), so the wire path materializes zero Python objects.
Malformed input never reaches Python at all (R-086: 400/413/414/431
answered in-cell).

## ADR-18: A request finishes when its app coroutine returns
Not when the response completes. Consequences: (a) post-response code —
Starlette BackgroundTask — runs before the next pipelined request, same
serialization uvicorn provides; (b) the pipelined pump stays iterative
(step never re-enters the pump, so a burst of N sync requests costs no
recursion); (c) response-completion bookkeeping needs no per-request
sequence numbers. The cost — a slow background task delays the next
request on THAT connection — matches uvicorn's observable behavior.

**Addendum (later review pass): reversed.** The parity claim was wrong.
uvicorn (h11 and httptools alike) starts the next request on a connection,
and closes a close-delimited response, at `on_response_complete`, while the
previous request's task carries on with its background work. Measured
against uvicorn 0.54: behind a 1.5 s BackgroundTask the next keep-alive
request took 1.5 s here and 0.0 s there, and an HTTP/1.0 streaming response
reached EOF after 1.52 s against 0.02 s. The dead-peer sweep (H4) also
cancelled background work once its client had read the response and gone.
A request's turn on its connection now ends when its response completes.
An eager driver that suspends after that point, or a non-eager Task whose
final `send()` has gone out, becomes a *detached* request (`net::Detached`,
keyed by object). The connection is released through `finish_request`, so
the keep-alive or close decision and the pipeline pump run at once. A
detached request's completion is told apart from its connection's later
requests by the request epoch that `AppTask` and `HttpTaskDone` now carry.
A graceful drain waits for detached requests, `_cancel_requests` and
`close()` cancel them, and the sweep never reclaims one whose response was
complete. The same mechanism now keeps a request whose connection was torn
down under it (RST, EPIPE). Before, its eager driver was dropped with the
entry, so it could never be cancelled or finalized. Such a request is
reclaimed after the dead-peer deadline, like a parked request whose client
has gone. Consequence (b) still holds: the pump never recurses.

## ADR-19: Eager AppTask registers as asyncio.current_task()
The R-056 eager path steps app coroutines without allocating asyncio
Tasks. anyio (Starlette's task groups, StreamingResponse) weakrefs and
interrogates `current_task()` — with None it crashes. AppTask therefore
calls `_asyncio._enter_task`/`_leave_task` around every step and exposes
the Task surface anyio touches (weakref slot, cancel→awaited-future
forwarding, done/get_loop/get_name/uncancel/cancelling). Verified against
Starlette streaming + background tasks. `eager_tasks=False` remains the
full-fidelity escape hatch (§16).

**Addendum (drop-in-completeness audit, post-M5):** the verification
above was accurate but incomplete — it never exercised anyio's
thread-offload path or contextvars isolation, and both were broken.
anyio's `WorkerThread` (the target of `anyio.to_thread.run_sync`, which
Starlette's `run_in_threadpool` and every FastAPI plain `def` route or
sync `Depends()` go through) resolves the "root task" to
`current_task()` and then reads `root_task._loop` and calls
`root_task.add_done_callback(...)` — AppTask had neither, so every sync
route crashed with AttributeError. Separately, `step_inner` drove
coroutines with no `PyContext_Enter`/`Exit` boundary at all (unlike
`handles.rs::run_handle`'s existing discipline for plain callbacks), so
a contextvar set during one request stayed visible to a later or
concurrently-interleaved request on the same worker — silent state
corruption for Sentry/OpenTelemetry/structlog/correlation-ID patterns.
Both fixed: AppTask now has a real `_loop` getter and Future-style
`add_done_callback`/`remove_done_callback`, and captures+enters a
`contextvars.Context.copy()` per step, mirroring `run_handle` exactly.
See `test_fastapi_sync_route` and `test_contextvar_isolation_*` in
tests/unit/test_http_engine.py.

## ADR-20: aiofastnet findings — stacked transports beat proactor emulation
aiofastnet (Cython transports patched onto any base loop via add_reader)
was benched standalone AND stacked on cadeloop. On echo-rtt the stack
"aiofastnet-cadeloop" beat cadeloop's own native transports by ~12%
(42.8K vs 38.3K msg/s): on the epoll dev backend, a reader-callback
transport recv()s inline in the poll tick, while our proactor emulation
pays a completion-slot repost hop. Two conclusions recorded: (1) the M2
native HTTP engine bypasses that hop entirely (parse happens on the recv
completion in-cell); (2) an inline-recv-on-readable fast path for the
epoll backend is queued as M2.5 — it does not affect Windows/IOCP, where
completions are the native kernel interface, and it validates that
cadeloop's scheduler core composes: aiofastnet-on-cadeloop was the
fastest non-native stack measured.

## ADR-21: The aiofastnet mirror — lazy epoll interest + drained-recv
ADR-20 identified the gap; this closes it. Per ping-pong message the old
proactor emulation paid recv(success) + epoll_ctl(DEL) + recv(EAGAIN) +
epoll_ctl(ADD). Now: op completions leave the kernel mask armed (the
same-tick re-post finds desired == kernel and issues nothing), and a
short read marks the fd drained so the next post parks without the
speculative recv. An event with no consumer is the single disarm point,
so LT epoll cannot storm. Two hazards this created and their fixes, both
regression-tested: (1) fd-number reuse after close and (2) same-socket
re-register (connect → attach) could leave a stale mask that either
silently skips a needed epoll_ctl (hang) or EEXISTs — register_socket
now resets entry AND kernel registration, and watches sync eagerly
(their removal path is the one that races user-space close). Result:
one recv syscall per message; echo-rtt +28% (35.1K → 45.0K msg/s),
matching the aiofastnet-stacked configuration that exposed the gap.

## ADR-22: The rloop mirror — one state-cell entry per tick
rloop's call_soon_chain lead was tick anatomy, not call_soon itself
(their schedule path is nearly identical, context copy included). Our
tick entered the state cell three times (poll phase, translate phase,
batch take); a queue-depth-1 chain pays full tick overhead per callback.
Pure-scheduling ticks now do flush + prepare + poll + translate + batch
take under ONE claim. Interrupt safety: reactor.unpop_ready returns an
undispatched batch tail to the queue front, so KeyboardInterrupt (from
the throttled signal check or a callback) loses nothing and preserves
FIFO. call_soon_chain 3.15 → 3.64 M ops/s; threadsafe 2.58 → 3.55.
rloop's remaining threadsafe edge comes from reusing a loop-init context
snapshot instead of copying the caller's context per call — declined:
call_soon_threadsafe capturing the calling thread's context is
observable drop-in behavior (R-013).

## ADR-23: RIO is a hybrid over IOCP, implemented ahead of its hardware
Owner-directed: implement RIO (R-040..R-044) even though this
environment cannot execute it. Shape: RIO has no accept/connect/cancel
and no readiness story, so the backend wraps the IOCP backend — AcceptEx
(accept sockets now created WSA_FLAG_REGISTERED_IO), ConnectEx, readiness
watches (probes then, AFD polls since ADR-30) and the PQCS wakeup stay IOCP; recv/send flow through per-socket request
queues into ONE completion queue whose notification posts to the same
IOCP port (KEY_RIO), so the loop keeps a single park point and the spin
phase drains RIODequeueCompletion syscall-free (R-041/R-060). Sockets
that cannot take an RQ (foreign fds) silently keep IOCP ops — mixed mode
is by design. Recv buffers resolve ptr → (RIO_BUFFERID, offset) against
slab regions registered once via the R-043 hook; sends copy into
registered 64 KiB staging slots (RIO takes one registered buffer per
request; oversize payloads ride the existing partial-send resumption).
CQ capacity is reserved at RQ creation and grown by doubling — overflow
is a visible creation-time refusal, never silent loss (§16). cancel()
marks the op and lets closesocket flush the completion, translated to
WSA_OPERATION_ABORTED for R-037 parity. RIO op ids carry a namespace bit
so the two slabs share net.ops safely. Discipline for untestable code:
everything that can be wrong in pure logic (region map, staging ledger,
CQ ledger) lives in platform-free rio_util with Linux-run unit tests;
the FFI file is thin, msvc-cross-checked at zero warnings, and
`backend="auto"` keeps resolving to IOCP until Windows-hardware
validation flips it (the recorded M3 gate). One side effect: the local
msvc cross-check had silently broken when M2 vendored llhttp (no MSVC C
compiler on Linux); build.rs now skips the C build for cross-CHECKS
(which never link) and real Windows builds compile it natively.

## ADR-24: first real Windows CI results — open investigation, worker crash
CI's `.github/workflows/ci.yml` had a YAML syntax error (an unquoted
`name:` containing `: `) that silently produced zero jobs on every run
since before this repo's CI history begins — every prior "tests pass"
claim was validated only by local runs, never by GitHub Actions. Fixing
it (and a follow-on `cargo fmt` drift + a `not_unsafe_ptr_arg_deref`
clippy finding on the new pipe ops) let real Windows jobs execute for
the first time. Two more real, CI-only findings surfaced and were fixed
straightforwardly: `build-windows` never copied the built extension
into the source tree (unlike `test-linux`), breaking subprocess-spawning
tests that point PYTHONPATH at the repo; and the lint job's Windows
clippy cross-check needs `llvm-dlltool` (via `python3-dll-a`, a
`pyo3-ffi` build dependency for `PYO3_CROSS`) which isn't on
`ubuntu-latest` by default — confirmed by inspecting the actual
installed file list that rustup's `llvm-tools`/`llvm-tools-preview`
component does NOT ship it (only `llvm-ar`/`nm`/`objcopy`/etc); it comes
from the OS's own `llvm` package.

Still open: `test_spawn_worker_pool_serves_and_stops` (the WSADuplicate-
SocketW fork-free spawn model, R-090) crashes a freshly spawned worker
with `STATUS_ACCESS_VIOLATION` (0xC0000005) — seen on windows-2025 alone
in one run, then on BOTH windows-2022 and windows-2025 in the next,
which rules out a single-runner fluke. No stack trace or crash dump is
obtainable from a remote CI log, so static auditing (pipe-read framing
via `BufferedReader.read()` — confirmed correct by direct simulation off
this repo; `_pin_to_cpu`'s `SetProcessAffinityMask` ctypes call — missing
`restype`, hardened, did not stop the recurrence; `SetConsoleCtrlHandler`'s
callback-trampoline lifetime in loop.py — looks correctly kept alive via
a persistent `self` attribute) has not found a conclusive root cause.
`_winworker.py` now has `_trace()` stderr markers (flushed after every
statement in `main()`) as a temporary bisection aid — pytest inherits
and captures the spawned worker's stderr, so the next CI run's failure
log should show the last stage reached before the crash. Remove the
markers once the crash site is identified and fixed.

A second Windows-only bug was found blocking the same investigation:
`test_starlette_routes_and_streaming`'s `/bg` sub-test (a Starlette
`BackgroundTask` response) hung past pytest-timeout's 120s ceiling on
`build-windows`, main thread stuck inside `run_forever()` — no
completion ever woke the reactor. It had been showing up almost as
often as the worker crash and, on at least one run, prevented the
suite from ever reaching the worker-crash test at all. Confirmed
locally (after finding and deleting a stale pre-session
`_core.cpython-311-x86_64-linux-gnu.so` that Python's import machinery
was preferring over every fresh rebuild — the reason earlier local
verification of this same session's Rust-level tracing attempts had
been silently testing nothing) that the equivalent request completes
in ONE synchronous step on Linux for a body this small — no
suspend/resume needed at all. Added flushed `eprintln!` markers in
`http.rs` at the request-driving choke points (initial step, every
resume, coroutine-finished, request-finish start/end).

With both sets of markers in place, the run immediately after landed
the first-ever fully green `build-windows` on BOTH runners — every
step, including the CPython conformance suite — and reached `stress`
(passed) and `benchmark-regression` (new failure) for the first time,
since both are gated on `needs: build-windows`. Neither the crash nor
the hang reproduced — but neither is confirmed fixed, since both are
intermittent (the crash has since recurred on one runner while the
other stayed green, and has hit worker 0 and worker 1 on different
runs), so treat them as "not reproduced in this run", never "fixed".

`benchmark-regression`'s failure was FIRST attributed here to the
tracing markers' own overhead. That attribution was wrong, and the
correction matters because it points at a broken gate rather than a
real regression:

* Every regressed entry is a *scheduling* microbenchmark
  (`call_soon_chain`, `timer_fire`, `task_spawn`, `future_chain`,
  `gather_fanin`, `queue_pingpong`, ...). None of them issue an HTTP
  request or spawn a worker, so they never execute a single line of
  the instrumented paths — the markers cannot be the cause.
* The gate runs `--suite sched --loops cadeloop` on a shared
  GitHub-hosted runner and compares against `bench/baselines/
  windows-sched.json`, which was recorded on the owner's own Windows
  machine (it still carries `asyncio`/`winloop`/`rsloop` contenders,
  hence the run's "missing from current run" lines for all three).
  Dedicated local hardware vs. a shared virtualized runner differs by
  far more than the 5% threshold permanently, so the gate as
  configured can never pass in CI regardless of code quality.

The fix is to record a CI-hardware baseline (or scope the gate to
nightly on a consistent runner), NOT to chase a phantom regression.
A pyo3 0.24 -> 0.29 cost cannot be ruled out from this data alone, but
the hardware mismatch already explains the full magnitude.

Separately, the `http.rs` markers were a real defect while they
existed: unlike the `coreloop.rs` tick tracing (env-gated behind
`CADELOOP_TRACE_TICK`) and the Python-side markers (scoped to worker
processes), they were UNCONDITIONAL on the request hot path — four
flushed stderr lines per request. Measured locally at 2000 requests:
41.8k req/s with them vs 70.7k without when stderr is captured the way
pytest/CI captures it. They have been removed; the /bg hang had not
recurred in the runs after they landed, so they were costing ~40% of
request throughput while yielding no new signal. If that hang returns,
re-add them env-gated like the tick tracing rather than unconditional.

## ADR-25: R-090's shared-listener worker model is unsound on Windows
The spawn-worker `STATUS_ACCESS_VIOLATION` (ADR-24) is not a stray bug —
it is the shared-listener design meeting a Windows invariant. Traced to
ground with `CADELOOP_TRACE_TICK` markers in `CoreLoop::tick`: the last
line before every crash is `about to poll` with no matching `poll
returned`, so the fault is inside `reactor.poll()`; and every tick up to
that point reports `drained 0 completions`, so the crashing worker never
reaped a single completion of its own.

Mechanism. `_serve_multi_spawn` binds ONE listener and hands it to N
workers via `WSADuplicateSocketW`. Every duplicate names the same
underlying file object, and on Windows a file object binds to exactly
one completion port for life. So worker A's `CreateIoCompletionPort`
succeeds and worker B's fails with `ERROR_INVALID_PARAMETER` (87) —
where `iocp.rs::register_socket` swallows it as "already associated,
treat as success". That heuristic was written for the legitimate
same-process R-033 socket-recycling case and cannot distinguish
"already associated with MY port" from "already associated with ANOTHER
PROCESS's port". B is waved through, posts `AcceptEx`, and its
completions are delivered to A's port carrying an `lpOverlapped` valid
only in B's address space. A's `translate_entry` casts it to `*IocpOp`
and reads `(*op_ptr).id` — the access violation. Every observed symptom
follows: the crash sits inside `poll` (which calls `translate_entry`);
the non-owning worker drains nothing forever; which worker dies flips
run to run with the association race; only the spawn model is affected,
because it is the only place a socket crosses a process boundary; and
runs go green whenever no connection lands before the test's timeout,
so no foreign completion is ever dequeued.

`CADELOOP_TRACE_ASSOC` now reports the 87-swallow when it happens, to
confirm this end-to-end on CI hardware rather than by inference alone.

Consequences, once confirmed:

* `register_socket` must stop treating 87 as success for a socket it did
  not itself associate. Swallowing it converts an unfixable
  misconfiguration into a memory-safety violation; failing loudly at
  listener setup turns the same condition into an actionable Python
  exception.
* `translate_entry` should not blindly trust `lpOverlapped`. The slab's
  generation check already rejects stale ids, but only AFTER the
  dereference that faults. Validating the pointer against the slab's own
  allocation range before casting makes a foreign completion survivable.
* R-090 itself needs a different Windows design. Duplicating a listener
  into N IOCP-owning processes cannot work. The workable shape is the
  supervisor owning the accept loop and handing each ACCEPTED socket to
  a worker (`WSADuplicateSocketW` per connection, before that socket is
  associated anywhere), which costs a handoff per connection but obeys
  the one-object-one-port rule. Until then, `workers > 1` on Windows is
  not safe to advertise.

## ADR-26: R-090 becomes supervisor-accept + per-connection handoff
ADR-25's fix. The shared-listener model is removed, not patched: no
listener crosses a process boundary any more. The supervisor binds,
listens, and runs the accept loop itself, then hands each ACCEPTED
connection to a worker round-robin; the worker adopts it into its own
completion port via the new `CoreLoop.http_adopt`.

The listener is deliberately never registered with a completion port —
the supervisor accepts with a plain blocking `accept()` on a dedicated
thread. That is load-bearing, not incidental: it is what keeps the
sockets it yields unassociated, and therefore legal for the receiving
worker to associate. Registering the supervisor's listener with an IOCP
to accept "more efficiently" would reintroduce the exact bug, one level
down, on every connection.

Transport of the connection is the one platform split, behind a single
frame format (4-byte length + `CMD [body]`):

* Windows — the child's stdin pipe; the body carries `socket.share()`
  (WSADuplicateSocketW) bytes.
* POSIX — an AF_UNIX **SOCK_SEQPACKET** pair dup'd onto the child's
  stdin; the descriptor rides SCM_RIGHTS attached to the frame. Seqpacket
  rather than stream because ancillary data needs a message boundary to
  hang on, and a buffered reader would otherwise consume the bytes an fd
  was attached to.

Using the same model on POSIX rather than keeping the old shared-listener
path there is the point: Windows is the only platform where this bug
bites and the slowest place to test, so the handoff path now runs in
Linux CI on every commit. `test_spawn_worker_pool_serves_and_stops` also
asserts distribution properly now — round-robin is ours, so 8 connections
across 2 workers MUST reach both, where the kernel-scheduled model could
only assert ">= 1". The fork model (`_serve_multi`, SO_REUSEPORT) is
untouched and remains the POSIX default, so the hot Linux path pays
nothing for this.

Cost: one handoff per connection on the fork-free path. That buys
correctness on Windows, where the alternative does not work at all.

Confirmed on Windows CI: `test_spawn_worker_pool_serves_and_stops`
exercises the whole supervisor/worker/control-pipe path (8 connections
distributed across 2 workers, then supervisor death cascading to both)
and has passed on windows-2022 and windows-2025 across every run since.
Together with the /bg hang not reproducing, that met the bar the markers
were waiting on, and they have been removed.

Removed, not vindicated: the mechanism behind the /bg hang was never
captured from a trace. `5d96fcb` fixes a real bug matching its signature
and the hang stopped, which is empirical settlement rather than proof.
The one piece kept is the op-target breakdown, now permanent as
`stats()["ops_by_target"]` — it is what distinguishes "a connect
completion was never delivered" from "a recv was orphaned", and a loop
stuck either way looks healthy on every other counter.

## ADR-27: Handles release their references instead of being GC-tracked
A handle that is part of a reference cycle -- `self._t =
loop.call_later(t, self._tick)`, the shape of every protocol that keeps its
own timer -- was uncollectable: handles were opaque to the collector, so
every object that armed a timer on itself leaked for the life of the
process, fired or cancelled. asyncio and uvloop GC-track their handles;
doing the same here measured ~35% slower on loops with many callbacks or
timers in flight, because every collection traverses every pending handle.

Instead a handle drops its callback, arguments and context the moment the
loop gives it up: after a one-shot dispatch, on `cancel()` (what asyncio's
`Handle.cancel()` does anyway), when a watch is removed or displaced, and
at close. A handle that still references anything is therefore reachable
through its loop, which reports exactly those pending handles from its own
`tp_traverse` (only while its state is quiescent: under-reporting is safe,
inconsistent reporting within one pass is not) and releases them from
`tp_clear`, so even an abandoned, unclosed loop whose timers point back at
it is collected. The handle types stay out of the GC: 56 and 72 bytes, the
pymalloc classes they always occupied.

## ADR-28: The loop clock is time.monotonic()'s, read fresh where users see it
R-061 asked for a clock cached per tick. In practice that broke asyncio's
contract twice: `loop.time()` started at 0 per loop, so deadlines computed
from `time.monotonic()` (`call_at`, `asyncio.timeout_at`) were meaningless;
and the value was frozen for the whole tick, so a `call_later` made after a
callback had blocked for 200ms counted those 200ms against its delay, and
`loop.time()` deltas taken inside a callback were 0.

Ticks are now `CLOCK_MONOTONIC` on Linux (the clock behind
`time.monotonic()`, a vDSO read) and QPC aligned to `time.monotonic()` at
loop creation on Windows. `loop.time()` and every `call_later` read it
fresh, as asyncio does; the reactor keeps one reading per tick for timer
expiry and poll timeouts, taken lazily on the tick's first use, so a
pure-scheduling tick reads no clock at all. Cost: ~23ns per `call_later`
(what asyncio and uvloop pay); the lazy tick reading paid it back on the
callback paths (+4%).

## ADR-29: Other threads may call into a loop that is not parked
asyncio's loops accept `call_soon`, `call_later`, `create_task` and
`Future.set_result` from other threads outside debug mode; uvloop does too.
The state cell refused every call from a thread other than the running
loop's -- and `set_result` raised only AFTER marking the future done, so
its callbacks were lost and the awaiting task never woke.

The cell now admits any GIL holder unless a borrow is live. The only borrow
that spans a GIL release is the loop's own poll, so a foreign thread is
refused exactly while the loop is parked; the scheduling calls then hand
their callback or timer over the lock-free queue (R-022) and wake the loop,
and anything else raises asyncio's non-thread-safe error. Debug mode keeps
asyncio's `_check_thread` refusal. The same rule gave `call_soon_threadsafe`
and `call_soon` one FIFO: whenever the state is reachable both push onto the
ready queue directly (asyncio's single `_ready` deque); the cross-thread
queue, drained a tick later, had run `call_soon_threadsafe(a);
call_soon(b)` as b, a, and paid an eventfd write even on the loop's thread.
A re-entered borrow is refused too, which turns a would-be aliased `&mut`
into a RuntimeError.

## ADR-30: IOCP readiness is IOCTL_AFD_POLL, not zero-byte probes
`add_reader`/`add_writer` on IOCP were emulated with zero-byte overlapped
reads and writes on the watched socket. On UDP a zero-byte read CONSUMED
the datagram it was meant to detect and a zero-byte write sent an empty
datagram; on a listener or a connecting socket the probe failed at once and
was re-posted in a busy loop; and the probe tied the socket to the loop's
completion port for good.

Watches are now `IOCTL_AFD_POLL` requests issued through a helper socket
the backend owns -- the undocumented-but-stable mechanism libuv, mio and
wepoll are built on -- so the watched socket is never associated with the
port, read or written, and readiness has `select()` semantics: a listener
is readable when a connection is waiting, a connecting socket writable once
the connect resolves. Removing a watch cancels and reaps its request; the
backend's `Drop` reaps whatever is still in flight before freeing the slab
the kernel writes into. Compile-verified on Linux; the Windows tests
(`test_windows_audit.py`, the `#[cfg(windows)]` Rust tests) run in Windows
CI.

## ADR-31: Callbacks share one context snapshot instead of a copy apiece
asyncio's `Handle` copies the current `contextvars.Context` when it is
created, and cadeloop did the same: every pending callback held a
GC-tracked context. A 200k-callback burst kept 200k of them alive, and the
young collections they set off -- and the full collections their promotion
fed -- were most of what the burst cost. rsloop skips the copy only when
the context is empty, which helps benchmarks and not applications:
anything that calls `decimal.getcontext()`, as most web stacks end up
doing, leaves a variable in it.

A context is only a holder for its variables, an immutable map (CPython's
HAMT) that a copy shares with its source. A callback scheduled without an
explicit context now keeps a *snapshot*: a context nothing ever enters,
shared by every callback scheduled while the current context's map is that
same object. At dispatch the callback runs in a scratch context holding the
snapshot's variables, which is reused for the next callback only while
that is unobservable (nothing else holds it, and the callback set nothing
in it), so each callback still runs in a context of its own. Explicit
contexts, readiness watches (asyncio runs every call of one watch in the
same context) and signal handlers keep asyncio's semantics exactly; the
parity suite runs the context tests against both loops.

Comparing maps by identity reads `PyContext.ctx_vars`, and finding the
current map without copying the context first reads
`PyThreadState.context` -- private fields of structs CPython 3.11 ships in
its headers. Both layouts are verified through public APIs at import
(entering and exiting a probe context, setting a probe variable, matching
`interp`, `dict` and `id` against their accessors); a mismatch falls back
to sharing empty contexts only (found with `len()`) and to copying first.
Against the previous release: call_soon_burst 3.2x, timer_schedule_cancel
1.95x, timer_fire 1.6x, threadsafe_throughput 1.4x, call_soon_chain +5%.

## ADR-32: I/O before due timers; transport events routed at dispatch
The reactor moved expired timers into the ready batch before polling, so an
iteration ran its due timers ahead of the I/O its poll reported. asyncio's
`_run_once` runs the previous iteration's callbacks, then the I/O
callbacks, then the timers due, and current libuv (so uvloop) also polls
before it runs timers. The order decides races: uvicorn's keep-alive
timeout, due in the iteration in which the connection's next request
arrived, closed the connection and lost the request every time, where
asyncio and uvloop deliver the request and its `data_received` cancels the
timer. Expired timers now wait in a queue of their own and run at the
iteration's tail, after the transport events.

Transport events were also bound when their completions were translated,
before any of the iteration's callbacks had run: each carried the protocol
method it would call. A callback that closed, aborted or paused the
transport earlier in the same iteration, or swapped its protocol with
`set_protocol()` (as `start_tls` does), did not stop it: data and EOF
reached protocols after `close()`/`abort()` and while paused, datagrams
after a datagram transport's close, `resume_writing` after `abort()`, and
the old protocol got bytes meant for the new one -- a TLS ClientHello
handed to the plaintext protocol stalled `start_tls` until its timeout.
Inbound events now name their transport, and dispatch decides: dropped once
it is closing or gone, held while reading is paused (EOF too, delivered
after the held bytes by `resume_reading`), otherwise delivered to the
current protocol; `resume_writing` goes only to the protocol that was
paused.

## ADR-33: Large outbound payloads are sent from the application's bytes object
The HTTP engine copied every response body behind its head into one
buffer: one allocation and one memcpy per body message. For a small body
that is the right shape -- one queue entry, one iovec, and consecutive
responses coalesce. For a large one the copy was the cost: on 64 KiB
responses the memcpy and the buffer it filled were a tenth of the
server's CPU, to move bytes that were already sitting still in an
immutable object the application had just handed over.

A body of 16 KiB or more in a `bytes` object is now queued by reference:
the head (and any chunk-size line) as an owned buffer, the body as a
`WriteBuf::Bytes` holding the object, then the chunk's CRLF or the
terminating chunk -- all three under one flush decision, so a response
still leaves in one send. That is the retention `Transport.write()` has
always used for large writes (R-074), so partial sends, cancellation and
teardown already handle it; the reference is released through the
graveyard, never in the cell. Every framing comes out byte for byte as
before (content-length, caller-declared length, chunked, chunked with
trailers, HTTP/1.0 close-delimited, HEAD). TLS connections keep the
copy: their output is encrypted out of a staging buffer. Other buffer
types (`bytearray`, `memoryview`) are copied, as they must be.

`websocket.send` had the same shape twice over: the message was extracted
into a `String` or `Vec`, then copied again into its frame. The frame is
now built from the message's own storage, and a `bytes` payload of 16 KiB
or more is sent by reference behind a header-only buffer.

Inbound, WebSocket unmasking ran a byte at a time (`byte ^= mask[i & 3]`,
which the compiler leaves scalar) and was a third of the server's CPU on
64 KiB frames; it now XORs eight bytes at a time, which vectorizes.

Linux, loopback, one session, interleaved runs against the previous build
(medians): 64 KiB responses 32.1 K -> 48.9 K req/s; 1 MiB streamed in
16 KiB chunks 2.2 K -> 2.8 K req/s (between +8% and +29% over three
runs); WebSocket echo 14.0 K -> 21.5 K msg/s at 64 KiB and 51.4 K ->
66.8 K at 16 KiB. Small requests and messages are unchanged within noise.

## ADR-34: On epoll, a plain protocol's large reads become bytes at dispatch
A read was turned into a `bytes` object as its completion was translated,
in the cell, and its receive re-posted into the same slot. With several
large reads in one tick that allocated all of their objects back to back
before the first was delivered, and -- for a protocol that writes them
straight back -- freed them together a tick later, when the sends'
completions were reaped. The allocator never saw one of those blocks come
back before it was asked for the next, so each tick took fresh memory:
past glibc's trim threshold the heap was handed back to the kernel and
faulted in again, and every copy landed cache-cold. On an echo of 64 KiB
messages that was most of the distance to uvloop, which reads, delivers,
writes and frees one message before it touches the next.

On the readiness backend a read of 32 KiB or more now travels as a
BufferedProtocol's does: the event takes the slot, and the bytes object
is made when the event is dispatched, in the cell entry that routes it,
which gives the slot back in the same breath. Two things make that pay:

* The next receive is posted by the dispatch, after the delivery. The
  slot is back in the pool by then and is the one that receive is given,
  so a connection keeps reading into one warm buffer. Posted at translate
  instead, every connection alternated between two, and a tick with more
  large reads than the pool keeps resident (256) paged slots out and
  faulted them back in: measured at 512 connections, 16% *slower* than
  before the change. Nothing is lost by waiting -- this backend reads
  only inside a poll, and the next poll comes after the dispatch either
  way -- and `post_recv` declines by itself whatever the delivery did in
  between (paused, closed, raised, or had the receive posted already by a
  `resume_reading()` from another callback).
* A write large enough to be flushed as it is made (R-035) has its send
  settled at once when the backend finished it inside the post
  (`IoBackend::take_staged_op`), so the buffers it was sent from are
  released before `write()` returns instead of a tick later. Only that
  one completion is applied: applying everything staged from inside a
  write would let one callback read ahead on every other connection.

Each message is then allocated, filled, delivered, sent and freed before
the next, which reuses the same block. The completion backends keep their
path (`IoBackend::completes_inline` is false there): on IOCP the kernel
fills a posted buffer on its own, a receive posted early does overlap
with the callbacks, and none of this has been measured on Windows.

Echo of 64 KiB messages, measured as above: 38.2 K -> 43.6 K msg/s at 8
connections, 22.3 K -> 32.0 K at 512 (in the same runs, uvloop: 44.9 K
and 38.9 K; rloop: 52.4 K at 8). What remains is the copy out of the slot, and at high
connection counts the slots themselves, one per connection where uvloop
reads everything through a single buffer: rloop receives straight into
the bytes object it delivers. Doing the same here means reading at
dispatch rather than in the poll -- the readiness-native read path ADR-20
sketched, which would also free an idle connection's posted buffer -- and
is left for a change of its own.

## ADR-35: The probe after a full read is adaptive (epoll)
A read that fills its buffer is followed by an inline `recv` at the next
post, on the reasoning that a full buffer means more is waiting
(ADR-21). It also means a peer sending messages of exactly the buffer's
size, one at a time -- and there every probe came back EAGAIN: a wasted
syscall per message, for good. After two such misses in a row the probe is
skipped and the receive parks; level-triggered epoll reports the socket at
the next poll if data was there after all, so nothing can be lost, only
found one poll later. One full read in sixteen is still probed, and a hit
puts the socket back to probing every time, so a stream is recognized
within sixteen reads. Worth about 1% on the 64 KiB echo -- a syscall, no
more -- and nothing measurable elsewhere.

A send of a single buffer -- most of them -- goes through `send()` rather
than `sendmsg()`: the same call without the msghdr and iovec the kernel
copies in and validates first.

## ADR-36: Commands on what the loop owns are handed to its thread
ADR-29 let other threads into the loop whenever it was not parked, sent the
scheduling calls through the cross-thread queue when it was, and had
"anything else" raise asyncio's non-thread-safe error. Anything else
included every transport method, on the reasoning that calling one from
another thread is the application's mistake to be told about.

It is not always the application's call. The garbage collector runs
finalizers on whichever thread it is collecting on, and asyncio's
`StreamWriter.__del__` closes the transport it held: a writer collected by
a worker thread, with the loop waiting for I/O, printed "Exception ignored
in StreamWriter.__del__ ... RuntimeError: Non-thread-safe operation (the
loop is waiting for I/O...)" -- and the connection was never closed, since
the object that was closing it had just gone. Over TLS the same finalizer
runs sslproto's shutdown, which writes the close_notify to the transport
under it and pauses or resumes its reading on the way. And the calls an
application does make itself were refused or not according to whether the
loop happened to be parked at that instant: `transport.close()` from a main
thread shutting down a loop on another raised some of the time, and
`Server.close()` wrapped its native close in `except RuntimeError: pass`
("loop already closed"), so the server reported itself closed and its port
went on accepting. asyncio takes all of these.

A command on something the loop owns -- a stream transport's `close`,
`abort`, `_force_close`, `write`, `writelines`, `write_eof`,
`pause_reading` and `resume_reading`, a datagram transport's `close` and
`abort`, a server's `close` -- made from another thread while the loop is
running, or inside a live borrow of its state, is now handed to the loop's
thread (`net::HandedOver`): queued the way `call_soon_threadsafe` queues,
waking the loop if it is parked, and carried out in the order made. The
test is the caller's thread, not whether the state happens to be
reachable. Reachable, a write used to run on the calling thread, which put
it ahead of an earlier one still waiting in the queue, and called
`pause_writing()` or `connection_lost()` on a thread protocols never
expect to be called on; with one thread carrying every command out, order
holds and protocol callbacks stay where they belong. On the loop's own
thread the check is two loads and a compare, and nothing else changes.

What a call can tell from its arguments is still told to the caller: a
`write()` of the wrong type raises there, as does one after
`write_eof()`. A mutable buffer is copied when the call is made.
`is_closing()` is true from the moment a handed-over `close()` returns.
Configuration and queries that need the state -- `set_protocol`,
`set_write_buffer_limits`, `get_protocol`, `is_reading` -- still raise
from another thread while the loop is parked; those are not calls a
finalizer makes, and the error's advice (`call_soon_threadsafe`) is right
for them.

## ADR-37: The access log is written without the interpreter
R-140's access log calls a Python sink once per finished request; the sink
appends to a deque and a daemon thread turns each record into a
`logger.info()`. That keeps a blocking handler off the loop thread, but not
off the GIL: the writer needs it for every `LogRecord`, every format and
every handler call, and takes it from the loop to get it. Measured on the
plain-text benchmark (one worker, 64 connections, loopback): 136k
requests/s without the log, 26k with it logging to a file -- 37 us of
logging for a request that costs 7.

The log can be written with no Python at all, because everything in a
record is already native: the method is a static string, the target the
parser's own bytes, the status and the duration numbers. `accesslog`
(`cadeloop_core`, so it is tested without an interpreter) formats a
finished request straight into a byte buffer inside the state cell -- text,
or one JSON object per line -- and the tick's first phase hands the buffer
to a writer thread that owns the file and never takes the GIL. 128k
requests/s with it on: half a microsecond a request.

The decisions inside that:

- **A thread, not an inline write.** A regular file takes a write into the
  page cache in microseconds, but standard output may be a pipe to
  something slow, and a disk can stall. The loop never waits on either.
- **Bounded, and honest about it.** What the writer has not written is
  capped at 8 MiB; past that, records are dropped and counted and the count
  is written into the log when the writer catches up (and reported by
  `stats()`), as the logging path does.
- **Whole lines per write, appended.** Several workers share a file without
  a lock, and a rotator's rename is noticed by comparing the path's file
  with the open one once a second.
- **Escaped.** A target is the client's bytes: anything outside printable
  ASCII, and the quote and backslash, are written as escapes, so a request
  cannot forge a second line or a status.
- **Opt-in beside the logging path, not instead of it.** `access_log=True`
  keeps its meaning and its handlers; `access_log_file` is the new setting.

Python still gets the records, through the *tap*: a callable given the
finished requests as a list of tuples -- the logging sink's five values --
once per tick rather than once per request. The first request to finish in
a tick schedules the delivery as an ordinary loop callback, so it runs
after everything else that tick finishes, and a tap that raises is reported
like any callback. Measured with a tap that counts: 140k requests/s, inside
the noise of no logging. The tap's callable is stored next to the loop's
own bound method, which is a reference cycle through the loop, so
`__traverse__` reports both and `__clear__` lets the log go.

## ADR-38: TLS on the loop's own transports is a port of sslproto, not a new design
R-059 left client-side `ssl=`, `start_tls` and `create_server(ssl=)` on
`asyncio.sslproto`, as uvloop's first versions did. Measured on a TLS echo
(one worker, 64 connections, loopback) that path was slower than uvloop's:
76k messages/s against 83k at 1 KiB, 30k against 46k at 16 KiB, and 256 KiB
of memory for every connection, because sslproto allocates and zero-fills a
receive buffer of that size in its constructor. Profiled, the interpreter
was 37% of the server's CPU (15% under uvloop, whose sslproto is compiled):
a dozen Python frames around four C calls per message.

There were two ways to remove it. One was to extend the HTTP engine's TLS
(ADR-11's phase-2 `tls_ingest`/`tls_flush_conn`) into the transport itself.
That code is small because the engine's needs are small: it serves, it
never connects; a failed handshake is dropped without telling anyone; there
is no handshake or shutdown timeout, no flow control toward an application
protocol, no `start_tls`, no buffered protocols. Everything it lacks is
exactly what makes a general TLS transport hard, and what libraries depend
on down to the exception type.

The other was to port sslproto as it is: the same two objects (a protocol
for the transport underneath, a transport for the application), the same
five states, one function per method under the same name, driving the same
`SSLObject` over the same pair of `MemoryBIO`s made by the caller's own
`SSLContext`. That is what `crates/pyshim/src/tls.rs` is. TLS itself stays
entirely OpenSSL's through Python's `ssl` module -- verification, protocol
and cipher policy, SNI, sessions -- so nothing security-relevant is
reimplemented; what moves to Rust is the bookkeeping between the calls.
Being a protocol and a transport in the public sense, it sits on any
transport and touches none of the native transport's internals: the plain
TCP path is unchanged, and TLS inside TLS (an HTTPS proxy) works because
the port's transport is itself something `start_tls` accepts.

A port can be held to its original, and this one is, three ways: the
generated scenarios of test_differential.py run with the port on cadeloop's
side and sslproto on asyncio's (600 seeds: equal traces); the parity suite
runs every test in a third column on a `native_tls` loop; and CPython's own
test_sslproto, test_ssl, test_events and test_streams pass against it (two
skips, both `isinstance(transport, asyncio.Transport)`, which no native
transport satisfies).

Where it differs from sslproto, on purpose:

- It is a plain `data_received` protocol, not a buffered one: ciphertext
  goes from the transport's bytes into the incoming BIO, so there is no
  buffer to own. 2,000 connections: 83 MiB instead of 540.
- `SSLObject.read()` is asked for 16 KiB, one record's worth, not 256 KiB;
  `_ssl` allocates what it is asked for on every call.
- After a read that returned data it does not call again just to be told
  there is nothing (`SSLWantReadError`) when the incoming BIO is empty and
  the SSL object holds no decrypted bytes. That exception was 1.4 us of a
  4 us message (119k messages/s against 100k without the check).
- `close()` and `abort()` from another thread are handed to the loop's
  (ADR-36) instead of running the shutdown on the collector's thread.
- It does not have sslproto's buffered-protocol bug. `_do_read__buffered`
  fills the application's buffer through `buf[offset:]`; for a bytearray
  that is a copy, so every record after the first of a read is lost and
  the application is told stale bytes are its data (CPython 3.11-3.13,
  found by the generated scenarios). The port slices a memoryview.
- It does not have sslproto's two faults around an EOF that arrives while
  the application has reading paused: a `close()` that is never acted
  on, and a RuntimeError after an `abort()`. Neither does sslproto as
  this loop runs it (ADR-49).

Result: 111k messages/s at 1 KiB (+47%, and 35% ahead of uvloop), 37k at
16 KiB (+22%; uvloop is still ahead there, where what is left is the
MemoryBIO's own copying and the allocator, see the profile in the commit).

It shipped off by default at first: sslproto has years of production
behind it and this had none. **It is now the default**
(`Loop(native_tls=False)`, `Config(native_tls=False)` or
`CADELOOP_NATIVE_TLS=0` select sslproto). It passes everything sslproto
passes here, on every supported interpreter, and the ways it differs are
the fixes above. CI runs the whole suite and CPython's TLS suites on both
paths, so the fallback is held to the same tests as the default.

## ADR-39: Request headers: fewer allocations in the parser, and no object cache
A request with a browser's header set costs twice what a bare one does:
3.0 us of server CPU for `GET /` with a Host header alone, 5.8 us with
eighteen more (pipelined, so the kernel is out of the picture). Counted in
instructions, each header is about 1,100 in the engine -- llhttp's
byte-at-a-time state machine, two `Vec`s grown from nothing for the name
and the value, a list of them that is reallocated and moved three or four
times on its way to nineteen entries -- and about 500 in the interpreter
for the two `bytes` and the tuple the scope gets.

The plan was to cache those three objects: a fixed-size table of recently
seen `(name, value)` tuples, handed out again instead of rebuilt, with
values kept only for a list of header names that carry no credentials. It
was built and measured, and it made things slower: 2% fewer instructions,
because the allocator calls it saved are real, and 3-7% more CPU per
request, because what it saved was nearly free. A small `bytes` or a
two-tuple comes off pymalloc's free list and goes back to it; the block a
request frees is the block the next one gets, still in the first-level
cache. A table of older objects is a set of cache lines that are not. An
object cache has to beat an allocator that is already a perfect cache for
this pattern, and it cannot. It is not in the tree.

What is: the parser sizes its header list from the connection's previous
request (a client repeats its header set; eight for the first request, at
most 64 reserved), and gives each name and value one allocation of exactly
its length instead of the generic growth path. Same data structures, same
objects in the scope, nothing kept between requests. Nineteen headers:
53.3k instructions a request from 56.6k, 5.37 us from 5.80 (-7.5%), and
10% more requests a second on the pipelined benchmark; eight headers, -6%;
one header, no change.

What is left is llhttp itself, about 9 instructions per byte of request
head. A vectorised header scanner would cut most of that, and would also
replace the one strict, widely reviewed component that decides where a
request ends. Not a trade to make for the difference.

## ADR-40: Receiving straight into the bytes object: measured, not built
A stream transport receives into a pooled buffer and copies what arrived
into the `bytes` it hands the protocol (ADR-34 made that copy happen at
dispatch, into a warm block). On a 64 KiB echo that memmove is 12% of the
server's CPU, 9% at 16 KiB, which is where the plan came from: allocate
the object first, receive into it, and skip the copy.

The share of a profile is not the saving. Two things replace the copy.
The kernel's own copy, which used to land in a buffer that is always in
cache, lands in a newly allocated object that is not; and a read is as
long as the peer's segments happened to make it, so the object is usually
too big and has to be shrunk. `bench/micro/recv_modes.py` isolates the
trade with nothing of cadeloop in it -- `sock.recv(65536)` against
`sock.recv_into(warm)` plus `bytes(view[:n])`:

| sender's chunks | protocol keeps | time per 64 KiB received, direct vs warm buffer + copy |
|---|---|---|
| 64 KiB | nothing | 30.1 us vs 32.1 us (-6.0%) |
| 64 KiB | the last 64 chunks | 31.2 us vs 31.8 us (-1.9%) |
| 16 KiB | nothing | 33.4 us vs 33.1 us (+1.0%) |
| 16 KiB | the last 64 chunks | 30.8 us vs 28.8 us (+7.1%) |

Six percent of the receive side at best, when reads fill the buffer and
the protocol drops them at once; a loss when they do not. Against that:
the receive completion path is the most load-bearing function in the
transport (pause and hold, lingering closes, the op's own reference to its
buffer, three protocol kinds), the change would add a second kind of
buffer to all of it, and it could only be done for the readiness backend
-- on IOCP a posted receive pins its buffer until data arrives, so every
idle connection would hold an object, which is the per-connection memory
ADR-22 removed. Not built. A `BufferedProtocol` already receives with one
copy, into its own buffer, for a protocol that wants that.

## ADR-41: Path Send: the file goes through the body path, read by the server
Starlette's `FileResponse` (so FastAPI's, and `StaticFiles`) reads the
file it is sending 64 KiB at a time with `anyio.open_file`, which is a hop
to a worker thread and back for the open, for every read and for the
close -- about 0.1 ms each, on a loop that can serve a request in a
hundredth of that. A 1 MiB file was 285 requests/s on one worker.

The ASGI *Path Send* extension exists for this: a server that lists
`http.response.pathsend` in `scope["extensions"]` is sent the file's path
instead of its contents, and `FileResponse` uses it whenever it is listed.
The engine now lists it. What it does with the message is deliberately
plain: `HttpSend` returns an awaitable (`server._send_file`) that reads
the file and passes the contents to the same `send` as ordinary
`http.response.body` messages.

- **Why not `sendfile(2)` / `TransmitFile`.** Zero-copy would take the
  file out of the write queue's model: a third kind of queued item whose
  sending is the backend's (an overlapped TransmitFile on IOCP, a
  readiness-driven sendfile on epoll), with its own partial-progress,
  cancellation and TLS-fallback paths, in the part of the engine where a
  mistake truncates responses. Going through the body path instead means
  framing, the declared content-length check, HEAD suppression, write
  backpressure and TLS are the code every response already uses, a piece
  of 16 KiB or more is queued by reference rather than copied (ADR-33),
  and the same code runs on Linux and Windows. What it costs is the copy
  out of the page cache, which is small against what was removed.
- **Where the read runs.** A file up to 256 KiB is read whole on the loop
  thread: one read of something almost certainly cached, cheaper than the
  hand-off that would avoid it. Larger files are read 1 MiB at a time on a
  thread pool of their own (not the loop's default executor, which an
  application may have filled with blocking work), so a cold or slow disk
  cannot stall other requests; at 1 MiB a piece the hand-off is noise.
- **The descriptor outlives a read in flight.** If the request is
  cancelled, or the client leaves, while a thread is in `read()`, the file
  is closed by that read's completion, not under it -- a descriptor closed
  under a read can be handed to another file before the read returns.

Measured with Starlette's `FileResponse`, one worker, loopback: 16 KiB
1,243 -> 4,536 requests/s, 64 KiB 1,038 -> 3,949, 1 MiB 285 -> 1,181,
10 MiB 37 -> 183. Range requests do not use the extension (the framework
answers them itself), and zero-copy remains possible later for plaintext
connections if file serving ever dominates a workload.

## ADR-42: permessage-deflate: opt-in, and without context takeover
The engine declined every WebSocket extension (legal: the client carries
on uncompressed) and `WsRx` failed any frame with a reserved bit. Browsers
and most client libraries offer `permessage-deflate` on every connection,
so a deployment that wanted compression had no way to have it.

It is now available behind `ws_compression`, off by default, in one
configuration:

- **No context takeover, either way.** The response to an accepted offer
  always carries `server_no_context_takeover; client_no_context_takeover`
  (a server may ask for the second even when the client did not offer it;
  RFC 7692 7.1.1.2). With takeover each side keeps its compressor's window
  between messages -- better ratios on small, similar messages -- and the
  server keeps a compressor and a decompressor per connection, about a
  quarter of a megabyte, idle or not. Without it every message stands
  alone: one `Deflater` and one `Inflater` serve every connection of a
  loop, reset before each message, and an idle WebSocket costs exactly
  what it cost before. On JSON of a kilobyte and up the ratio is still
  five- to nine-fold.
- **Each message decides.** Outbound messages under 1 KiB are not
  compressed (little to save), nor ones over 1 MiB (compression runs on
  the loop's thread, and a megabyte is already milliseconds of it; the GIL
  is released from 32 KiB), nor ones that do not come out smaller. The
  extension lets a sender leave RSV1 off any message, so all three are
  simply sent as they are.
- **What comes out is what is bounded.** An inbound message is inflated in
  steps, and fails with 1009 the moment it passes the message limit:
  64 MiB of zeros arrives as a few tens of kilobytes, and never becomes
  more than the limit plus a byte in memory. Invalid DEFLATE, or text
  that is not UTF-8 once inflated, is 1007, and nothing behind a failed
  message is delivered.
- **Offers it takes.** `permessage-deflate` with any of
  `client_max_window_bits`, the two takeover parameters, and
  `server_max_window_bits=15`. One that asks the server for a smaller
  window is passed over for the next offer (the compressor has one window
  size), as is anything unknown or malformed.

The codec (`miniz_oxide`, pure Rust; MIT/Zlib/Apache-2.0) and the
negotiation are in `cadeloop_core::ws`, tested there against the RFC's own
examples; the engine is tested with hand-built frames and with the
`websockets` library, which compresses everything it sends.

Cost, JSON text echoed (inflate on the way in, deflate on the way out):
2.5 us of server CPU at 1 KiB, 30 us at 8 KiB, 265 us at 64 KiB, for
892 bytes on the wire instead of 7,742 and 7,114 instead of 64,280. Off by
default because that CPU is the loop's: it is worth spending only where
bandwidth is what is scarce.

## ADR-43: The garbage collector: measured first, then `gc_mode="refreeze"`
The plan was to move collections to moments when the loop is idle. The
measurements came first, and they changed the plan. FastAPI on one worker,
20 seconds at a fixed rate, every collection timed through `gc.callbacks`:

| workload | `gc_mode` | median | p99 | in the collector | full collections |
|---|---|---:|---:|---:|---|
| pydantic JSON response, 5,000 requests/s | any | 0.7 ms | 2.3-2.7 ms | 0.0% | none; two young ones per 100,000 requests |
| handler building 5,000 records, 100 requests/s | `default` | 11.0 ms | 38.8 ms | 26.5% | 233 x 17 ms |
| | `freeze` | 6.8 ms | 11.0 ms | 5.3% | 233 x 0.3 ms |
| | `disable` | 6.4 ms | 9.7 ms | 0% | -- |
| + 400,000 objects built at import | `default` | 537 ms | 2,449 ms | 56% | 107 x 93 ms |
| | `freeze` | 6.7 ms | 9.8 ms | 5.2% | 232 x 0.3 ms |
| + 400,000 objects built after startup | `freeze` | 115 ms | 331 ms | 49% | 130 x 68 ms |
| | `refreeze` | 7.1 ms | 26.5 ms | 5.9% | 233 x 0.4 ms, longest 11 ms |
| | `disable` | 6.0 ms | 9.6 ms | 0% | -- |
| the same, 200 of them replaced per request | `freeze` | 1,611 ms | 4,698 ms | 57% | 121 x 82 ms |
| | `refreeze` | 7.4 ms | 21.2 ms | 13.9% | 234 x 5 ms |

(Where the collector took half the time the server fell behind the rate,
so those latencies are queueing and differ between runs -- 64 to 335 ms
median for the seventh row across four runs. The share of time and the
length of a collection do not.)

What they say:

- **An ordinary handler never reaches the collector.** Reference counting
  frees what a request made; the allocation counter that triggers a young
  collection (700 more container objects alive than at the last one) does
  not climb. There is nothing here to schedule, in any mode.
- **A handler that builds thousands of objects triggers full collections
  by itself**, about twelve a second at 100 requests/s: its records
  survive the young collections that run while it is still building them,
  are promoted, and count toward the next full one. What a full collection
  costs is what it has to walk.
- **Moving collections to idle moments would not have helped.** The cost
  is the length of the walk, not its timing: at 49% of the worker's time
  there is no idle moment to move it to, and a 68 ms walk run "between
  requests" is still 68 ms in which no request is answered. A prototype
  that collected generation 0 from a 2 ms timer left both the number and
  the length of the collections where they were (row seven: 130 full
  collections of 64 ms, against 130 of 68 ms).
- **Raising the thresholds** (`gc.set_threshold(50000, 20, 10)`) made the
  collector vanish from this workload, and is not offered: it only
  postpones the same walk, and holds cyclic garbage for that long.

So the mechanism the default already uses is extended instead. `freeze`
moves everything alive at startup (and again after `warmup` requests) to
the permanent generation, which no collection walks: rows two and five.
State built later is outside it: row seven. `gc_mode="refreeze"` freezes
again after any full collection that took 10 ms or more -- what survived a
full collection is live, and the next one walks only what was made since.
The freeze runs as a loop callback, not inside the collection that
prompted it (`gc.freeze()` moves the generations' lists, which the
collector is in the middle of using).

It is a choice and not the default because of what freezing gives up: a
frozen object that later becomes unreachable *in a reference cycle* is
never reclaimed. Reference counting still frees everything else, frozen or
not -- in the last row 430,000 frozen cache entries were replaced and
freed, and the object count ended where it began -- but an application
that keeps building long-lived cyclic structures and discarding them would
grow under `refreeze` where it would not under `freeze`. The startup
freeze has the same property and has been the default since R-075; the
difference is how much, and how often.

In every mode the server now keeps the collector's timings (count, total
and longest pause per generation, refreezes, frozen objects: the stats
endpoint's `gc`), and logs a full collection of 50 ms or more, at most
once a minute, naming the setting. A stall of that length was otherwise
invisible: nothing in the access log or the loop's counters says the
process stopped.

## ADR-44: Name lookups: threads of their own, one lookup per name; the OS resolver stays
`loop.getaddrinfo()` is `socket.getaddrinfo()` on a thread. Until now the
thread was one of the default executor's, as in asyncio -- an earlier
review asked for exactly that, so that `set_default_executor()` governs
lookups too. The cost of that arrangement is that lookups share a queue
with whatever the application runs there: `asyncio.to_thread()`,
`run_in_executor(None, ...)`, and the libraries built on them. With 64
blocking calls of 200 ms queued on an 8-thread executor, one lookup --
and the outgoing connection waiting for it -- took 1,591 ms. The lookup
itself took a fraction of a millisecond.

`resolver_threads=N` (16 in `serve()`, 0 in a `Loop()` built directly,
the same split as `dns_cache`) gives lookups their own
`ThreadPoolExecutor`. Threads start as concurrent lookups need them, so an
application that resolves one upstream has one. On top of it, calls for
the same `(host, port, family, type, proto, flags)` while a lookup is in
flight share that lookup:

- each caller awaits the shared future through `asyncio.shield()`, so one
  caller's cancellation is its own -- the lookup goes on for the others,
  and still fills the cache if all of them left;
- each gets its own list (the entries are tuples; nothing can be changed
  under another caller);
- a failure is raised to every waiter and not cached. If nobody is left
  to raise it to, it is dropped quietly -- it is not an unhandled
  exception;
- `close()` drops lookups that are still queued and does not wait for the
  one a thread is in the middle of.

| | default executor | resolver threads |
|---|---:|---:|
| one lookup behind 64 queued blocking calls of 200 ms | 1,591 ms | 0.5 ms |
| 200 concurrent lookups of one name, resolver answering in 20 ms | 512 ms, 200 lookups | 22 ms, 1 lookup |

What was not built, and why:

- **A resolver of our own** (a DNS client in Rust). The time in a lookup
  is the round trip to the DNS server; ours would not be shorter. And it
  would stop being the machine's resolver: no hosts file, no search
  domains, no NSS modules or systemd-resolved on Linux, no NRPT rules,
  DNS suffixes or VPN split DNS on Windows, each of which someone's
  deployment depends on.
- **Windows' asynchronous `GetAddrInfoExW`.** It would free the thread a
  lookup occupies while it waits. With threads that do nothing else, what
  that buys is the case of more than `resolver_threads` *different* names
  being resolved at the same moment, which raising the setting also
  handles. Against it: `socket.getaddrinfo()` does more than call the
  system -- IDNA encoding of the name, numeric and service-name ports,
  flag and family translation, the exact shape of each sockaddr tuple
  (scope ids included), and the mapping of failures to `socket.gaierror`
  codes that libraries match on. A second implementation of all that, in
  unsafe code, for one platform, is a compatibility risk with nothing
  measurable on the other side. If a Windows deployment shows lookups
  queueing with `resolver_threads` raised (`dns_lookups` against wall
  time says so), this is the next step.

The default executor remains the right place for lookups in a program
that wants them governed by its own executor; that is `resolver_threads=0`
and it is what `Loop()` does.

## ADR-45: Python 3.12 and 3.13: follow the interpreter's own asyncio, decided at build time
cadeloop was written against 3.11, and its promise is asyncio's behavior:
the parity tests and the differential suite hold it to the stdlib loop
callback by callback. Supporting 3.12 and 3.13 raises the question the
promise did not have to answer before: *which* asyncio. They differ --
reading the three source trees side by side turns up some twenty changes
a program can observe, from what `Server.wait_closed()` waits for to
whether an empty datagram is sent.

**cadeloop behaves as the asyncio of the interpreter it is running on.**
The alternative, one behavior everywhere (3.11's, or the newest), would
make cadeloop a drop-in for asyncio on one version and a source of
surprises on the other two, in exactly the cases a porting guide warns
about. The cost is that every difference is a branch:

- **In Rust they are compile-time.** A wheel is built per interpreter
  version (not abi3), and `crates/pyshim/build.rs` passes PyO3's version
  cfgs through, so `#[cfg(Py_3_12)]` and `#[cfg(Py_3_13)]` select the
  code: the wording of write errors and bind failures, `writelines()` as
  its own method, `Handle.get_context()`, how a handle prints its
  arguments, `SSLTransport.is_closing()`. The 3.11 extension contains
  none of the newer code and checks no version while it runs.
- **In the Python layer they are two module constants** (`_PY312`,
  `_PY313`), consulted where the versions part: `wait_closed()`, the
  context an exception handler runs in, when a child's exit reaches its
  transport, `serve_forever()` closing clients, `cleanup_socket`'s
  default, empty datagrams, `start_tls()` with buffered stream data.
- **Arguments and methods a newer asyncio added are taken on every
  version** -- `shutdown_default_executor(timeout)`,
  `create_connection(all_errors=)`, `create_server(keep_alive=)`,
  `create_unix_server(cleanup_socket=)`, `Server.close_clients()` /
  `abort_clients()`. Accepting them changes nothing for a program that
  does not pass them, and a second signature per version would be more
  machinery than the difference deserves. Only a *default* that changed
  (`cleanup_socket`) follows the version.

The reference within a minor version is its latest patch release. A
build cannot know the patch level it will run on, and behavior converges
on the latest as installations update; 3.12.3 (Ubuntu 24.04's) differs
from 3.12.13 in the wording of a bind failure, and cadeloop on any 3.12
uses the later wording.

What decides whether cadeloop got a version right is that version's own
tests: CPython's `test_asyncio` suites for 3.12 and 3.13 run against
cadeloop as 3.11's do (all twelve pass on each; three tests of stdlib
internals and one of datagram flow control are skipped, with reasons, in
`tests/conformance/skiplist.txt`), the parity tests state each
version's expectation and are run against that version's asyncio as well
as cadeloop, and the differential suite generates its scenarios against
whichever asyncio is installed.

Two stdlib accidents are not reproduced, and are listed in
`docs/compatibility.md`: 3.12's `writelines()` on a lost connection
raising `TypeError: 'NoneType' object is not callable`, which the
differential suite found within its first hundred seeds, and 3.13 naming
a task `"None"` when a task factory is given no name.

Found on the way, and fixed for every version:

- **`gc_mode="freeze"` did nothing on 3.12.** Its collector moves immortal
  objects (375 constant tuples of the interpreter's frozen modules) into
  the permanent generation on every full collection, so
  `gc.get_freeze_count()` is never zero there, and the server took that
  for a freeze the caller owned and left the heap unfrozen. It now asks
  whether the count exceeds what the interpreter keeps there by itself.
- **A datagram send that failed while its endpoint was closing never
  reached `error_received`**: the failure was queued, the endpoint was
  torn down as the last send finished, and the queued report found no
  endpoint to deliver to. The report now carries the callback.
- **A failed `create_connection()` left its error in a reference cycle**
  through lists kept in frames the error's own traceback keeps alive.

3.14 is not attempted: it removes the child watchers the POSIX subprocess
support is built on, and deprecates the policy system.

## ADR-46: RIO: work stopped; `auto` is IOCP for good
The Registered I/O backend (ADR-23's hybrid: accepts, connects and watches
on IOCP, receives and sends through per-socket request queues) is
implemented, unit-tested where it is pure bookkeeping, and
compile-checked for Windows. What it never got is a Windows machine it
works on. On one (Windows 11 Insider 26200.9168) the OS's RIO subsystem
does not initialize: every kernel-touching entry point returns WSAEFAULT
for calls that pass no pointer, from a verified, unhooked `mswsock.dll`
(`crates/core/examples/rio_probe.rs`). On the others it initializes and
the data path stalls, with the backend's countermeasures in place. The
plan had been to validate it on hardware and then let `backend="auto"`
probe RIO first.

That plan is withdrawn. The failures are inside Windows, where nothing in
this project can reach them, and a backend that cannot be run cannot be
validated, benchmarked or maintained honestly. So:

- `auto` selects IOCP on Windows and will not select or probe RIO.
- `backend="rio"` remains, explicit and experimental: `Loop(backend="rio")`
  warns, and `Config`/`serve()` also require
  `CADELOOP_ALLOW_EXPERIMENTAL_RIO=1`. Anyone with hardware it works on
  can still try it; the probe and bisect tools stay.
- No further work is planned on it, and nothing else is designed around
  it. IOCP is the Windows backend, and what every Windows number in this
  repository measures.

If a Windows release fixes RIO, the gate is what it always was: the full
test sweep and the benchmarks on real hardware, before `auto` changes.


## ADR-47: A resume owed to a protocol is state, not just an event
asyncio's selector transport calls `resume_writing` from the very send
that drained its buffer, so nothing can come between the buffer emptying
and the protocol hearing of it. cadeloop translates completions inside
its state cell and calls into Python afterwards, so `resume_writing` is a
queued event, delivered a moment later, and other code runs in that
moment: callbacks scheduled earlier, and the events queued ahead of it in
the same iteration. Two bugs came from treating the transport as settled
during it:

- A `close()` found the queue empty, took the transport for idle and tore
  it down. The protocol was never resumed, and what it writes on resume
  was never sent. sslproto writes its `close_notify` exactly there, so a
  TLS connection closed after a large write to a fast reader ended with a
  bare FIN.
- A write that filled the queue again found the transport marked
  unpaused, called `pause_writing` a second time, and then the queued
  `resume_writing` went through: the protocol carried on with megabytes
  queued and was not paused again until the queue had emptied. A producer
  that only awaits `drain()` had no backpressure.

The transport now records that a resume is owed (`resume_pending`), from
the moment the event is queued until it is delivered. While it is owed:

- the transport is not idle: a close or half-close that the drain would
  complete waits for the delivery, and what the protocol writes then goes
  out ahead of it, as in asyncio;
- a write that crosses the high-water mark again withdraws the resume
  instead of pausing twice. The protocol never heard it, so it is still
  paused, which is the state asyncio ends in too (its sequence is pause,
  resume, pause; ours is pause);
- `set_protocol()` drops it, since it was owed to the protocol being
  replaced, and the event of a replaced protocol cannot use up the resume
  its successor is waiting for.

Rejected: calling `resume_writing` synchronously from the completion
path. It would run protocol code inside the state cell, which every
re-entrant transport call would then have to be handed around (ADR-36);
the deferral is what keeps the cell simple, and the flag is what it
costs.

Both bugs were invisible to the differential scenarios, which let the
loop settle between steps. `tests/stress/contract_stress.py` exists for
what happens inside one iteration: it holds the loop to the contract
(pairs, order, nothing after close) under random traffic, with no second
loop to compare with.

## ADR-48: WebSocket frames are admitted to the inbox, not poured into it
The inbox of a WebSocket connection is bounded (4 MiB of undelivered
messages, each at most 1 MiB), and reading stops while it is over
budget. The budget was checked once per read, after everything in the
read had become messages. That was sound while a message was no larger
than the bytes it arrived in. permessage-deflate breaks the assumption by
three orders of magnitude: a megabyte of one byte value is a kilobyte on
the wire, so one 48 KiB read held 48 messages of 1 MiB, all inflated on
the loop's thread before anything was held back.

The parser's output now passes through an admission step
(`ws_admit`): events enter the inbox in order while it is under budget,
and what is left of a read waits in `held` as it arrived, compressed
messages still compressed, until `receive()` has taken enough out. At
most the budget plus the message that crossed it is ever inflated and
waiting; what one read can leave in `held` is bounded by the size of the
read; reading stays paused while anything is held.

Control frames wait in order with the data around them. A ping behind a
megabyte the application has not taken is answered when that megabyte
has been taken, which is also when it would have been read off the
socket had the read been smaller.

Rejected: inflating on delivery (keeping compressed messages in the
inbox and inflating in `receive()`). It bounds memory the same way but
moves every failure (bad DEFLATE, too large once inflated, not UTF-8)
out of the one place that fails a connection and into both paths that
hand a message to the application.

## ADR-49: An EOF into a paused read: sslproto's two faults are fixed on both TLS paths
When the peer's EOF arrives while the application has reading paused,
sslproto moves to FLUSHING, returns True from `eof_received` so the
transport underneath stays open, and waits for `resume_reading()` to hand
over what the incoming BIO still holds and finish the shutdown. CPython
3.11, 3.12 and 3.13 get two things wrong from there:

- `close()` is not acted on. `_start_shutdown` returns at once in
  FLUSHING, as it does for a shutdown already under way; no timer was
  armed, and nothing is expected from a peer that has already left.
  `connection_lost` is never called, `StreamWriter.wait_closed()` never
  returns, and the socket stays open.
- `abort()` from the `data_received` which the resumed flush delivers
  leaves `_do_flush` asking for SHUTDOWN from the UNWRAPPED the abort
  left: "cannot switch state from SSLProtocolState.UNWRAPPED to
  SSLProtocolState.SHUTDOWN", a RuntimeError in the loop's exception
  handler for a connection that was closed as asked.

On asyncio the first has a floor under it: once the application lets go,
nothing refers to the selector transport, the collector finds the cycle
and `__del__` closes the socket with a ResourceWarning. Here the loop
owns the transport, which is therefore never garbage, and the descriptor
was gone for the life of the loop. Thirty connections closed this way:
asyncio held 38 descriptors and 8 after a collection; cadeloop 40 and
40, on sslproto and on the port alike, which had copied the fault along
with everything else. It does not take an unusual program. aiohttp over
HTTPS pauses its transport with 512 KiB of a response unread; if the
server then finishes and closes its side without a close_notify, and
the caller leaves the response unread, releasing it is that `close()`:
twenty requests, twenty descriptors.

The second was what gave both away: two of the nine 60-second runs of
`tests/stress/contract_stress.py` in the last verification before a
release reported it, on sslproto and on the port. Stock asyncio reports
the same under the same traffic.

Both are fixed, on both paths, the same way:

- where `eof_received` parks the flush it says so (`flush_parked`), and
  `resume_reading()` takes that back, the flush being the queued
  resume's from then on;
- `_start_shutdown` on a parked flush carries it out. Reading is paused,
  so nothing more is read or delivered: the application closed, and
  "no more data will be received" is what `close()` promises. The rest
  is sslproto's own flush after an EOF: `eof_received` to the
  application, no close_notify (it sends none once the peer's EOF is
  in), the transport underneath closed once its writes are out;
- `_do_flush` stops after its read if the session is no longer FLUSHING.

In the port that is a flag and two conditions (`crates/pyshim/src/
tls.rs`). On the default path it is `tcp._SSLProtocol`, a subclass of
`sslproto.SSLProtocol` with four short overrides. That leans on six
private names of sslproto's. The functions involved are the same source
in 3.11, 3.12 and 3.13; an asyncio without those names gets sslproto's
own class, untouched; and three tests in `test_tls_transport.py` run on
every supported interpreter over both paths, each failing on what was
there before.

Rejected:

- Leaving sslproto alone because it is what asyncio does. What asyncio
  does includes getting the socket back. Matching its callbacks while
  keeping the descriptor is worse than either behavior.
- Reclaiming transports nothing refers to, as the collector does for
  asyncio. The transport table would have to hold protocols weakly, or
  the extension take part in collection: a change to who owns every
  transport, for one caller, and `connection_lost` would still never
  come.
- A timer on the parked state. An application may keep reading paused
  for as long as it likes; that is what pausing is for.

The stress script now closes without resuming, too, so the count of
connections never told their client had gone covers this.

## ADR-50: Reads reach a protocol in the order they left the socket, whatever pauses in between
A stream transport's inbound bytes were kept in two places. A read the
loop had taken off the socket was an event, queued for the protocol and
routed when dispatched (ADR-32): delivered, or -- if reading had been
paused meanwhile -- added to the transport's held bytes. A read that
completed while the transport was already paused never became an event;
it was added to the held bytes at once. And `resume_reading()` turned the
held bytes into an event at the back of the queue.

Three places, then, where order was whatever the loop's phases made it:

- A read queued before the pause, and a later read completing during it:
  the later one was held first, the queued one joined it when dispatched
  -- behind it.
- `resume_reading()` with reads still queued: those were delivered, and
  the held bytes -- earlier in the stream -- after them.
- `resume_reading()` and `pause_reading()` again before the flush was
  dispatched: the next read was held ahead of the flush it followed.

Each needs a read applied between another read's translation and its
dispatch. A tick translates before it dispatches, so on its own that does
not happen; but a write that leaves its transport over the high-water
mark, and a `close()` with output still corked, apply whatever I/O the
backend has finished in user space (`settle_inline`), in the
middle of a callback, and a receive re-posted with data already waiting
is such I/O. On Linux only reads under 32 KiB are re-posted at
translation, and a full read after them; on Windows every read is, and
every write over the mark settles (IOCP has no `take_staged_op`; since
1.1.9 it has `take_staged_send_to`, for datagram sends only, ADR-54).

- Linux: a protocol that pauses and resumes from more than one kind of
  callback while other transports close with output pending was handed
  16 of 30 1.5 MB streams with every byte present and out of order. The
  smallest case is one pause between a 4 KiB read being taken and its
  delivery.
- Windows: the first time this branch ran there, every 5 MiB TLS echo
  ended in `DECRYPTION_FAILED_OR_BAD_RECORD_MAC`, at the same byte in
  every job. TLS is what notices; a plain protocol is handed the stream
  out of order and nothing says so.

Both pieces are in 1.1.4.

**Decision.** One order: the event queue's. A read that completes while
its transport is paused is queued like any other (`HeldData`) and joins
the held bytes when its turn comes -- or is delivered, if reading has
resumed by then. `resume_reading()` leaves the held bytes where they are
and queues a marker (`Resumed`). Whichever event of that transport is
dispatched next, once reading is on, delivers the held bytes first, with
its own bytes behind them in the same call; if that is the marker, it
delivers them alone. At every moment, what has been delivered, then the
held bytes, then the queued events in order, is the stream.

**Rejected.**
- Keeping receives out of `settle_inline`. It removes the trigger, not
  the two-places design: the resume-then-pause case needs no settle, and
  the next thing to translate early would bring it all back. On Windows
  it also puts back the pause and resume around every large write that
  the kernel took whole, which the settle is there to prevent.
- A count of queued reads per transport, holding directly only at zero.
  It keeps the fast path and needs the count to be right on every path
  that drops an event; a paused read costs one event either way.
- Delivering the held bytes and the event's own as two calls. A
  KeyboardInterrupt in the first would lose the second's bytes for a loop
  that is run again; one call has no such moment.

Two tests hold it for all three loops and both TLS modes: the smallest
case, and eight seeded streams read through pauses made at every point
of an iteration. Run with every read re-posted at translation on Linux
(a temporary switch, not in the tree), 60 of 60 streams arrived intact
and the transport, TLS, parity, generated-scenario and stress suites
passed.

## ADR-51: rustls terminates HTTPS when cadeloop loads the certificate

`serve()` accepted TLS only as an `ssl.SSLContext`, so HTTPS was always
OpenSSL through Python's `ssl` module: an `SSLObject` over two
`MemoryBIO`s, each record a round trip through the interpreter outside
the state cell. Profiled on handshake-heavy load, two thirds of the
server's CPU was inside OpenSSL; granian, on rustls, served 1.6× the
requests.

rustls cannot stand behind an `SSLContext`: a context's certificate and
key cannot be read back out of it, and asyncio's `ssl=` contract hands
applications OpenSSL objects and exceptions. So the split is by who loads
the certificate:

- `serve(ssl_certfile=..., ssl_keyfile=...)` (uvicorn's names, also
  `ssl_ca_certs` and `ssl_cert_reqs` for client certificates): cadeloop
  builds a rustls `ServerConfig` (ring provider, TLS 1.2/1.3, ALPN
  `http/1.1` only, stateless TLS 1.3 tickets). Each connection is a
  `rustls::ServerConnection` driven from Rust inside the state cell:
  ciphertext in, plaintext out, responses encrypted where they are
  queued. No Python call per record.
- `tls_backend="openssl"` builds an `SSLContext` from the same files
  instead (needed for an encrypted key: rustls does not decrypt keys).
- `serve(ssl=SSLContext)`, and every TLS connection the loop makes or
  accepts for application code, stay OpenSSL's.

Cert files also cross a spawn boundary where a context cannot, so HTTPS
now works with `workers > 1` on Windows: each worker loads the files.

A client's `close_notify` is handled as a plaintext EOF is, by both TLS
paths: after the plaintext that preceded it is delivered, an idle
connection closes (answering with our own alert), and one with a request
in flight writes its response first. Both used to close at once, so a
client that half-closed its session after a request got only the alert.

rustls is a default cargo feature of the extension. `--no-default-features`
drops it (ring compiles C, which a cross-check host may lack), and
`_core.HAS_RUSTLS` tells the server to fall back to OpenSSL.

Measured on the Linux VM, one server process, a 13-byte response, the Go
load generator over TLS 1.3:

| | OpenSSL | rustls |
|---|---:|---:|
| ECDSA P-256, 64 keep-alive connections | 76.3 K req/s | 116.5 K req/s |
| ECDSA P-256, new connection per request | 2.83 K req/s | 4.28 K req/s |
| RSA 2048, 64 keep-alive connections | 83.3 K req/s | 109.0 K req/s |
| RSA 2048, new connection per request | 1.37 K req/s | 1.30 K req/s |

With RSA the handshake is the private-key operation, about equal in both
libraries; everywhere else the gain is what used to be spent in the
interpreter around each record.

## ADR-52: Pipes on Windows are waited on with zero-byte reads

`add_reader()` on Windows took sockets only: the watches are
`IOCTL_AFD_POLL` requests (ADR-30), and AFD is the Winsock driver. That
was never IOCP's limit; Windows has no readiness API for pipes at all
(`select`, `WSAPoll` and AFD all stop at sockets), which is why asyncio's
Proactor loop has no `add_reader` and its Selector loop, like libuv's
`uv_poll`, takes sockets only. `connect_read_pipe()` and
`connect_write_pipe()` worked only for overlapped pipes: a handle opened
without FILE_FLAG_OVERLAPPED (`os.pipe()`, `subprocess` pipes, a
redirected stdin) cannot be bound to a completion port, and the call
failed with ERROR_INVALID_PARAMETER. A file object's `fileno()`, a C
runtime descriptor, was also taken for a HANDLE.

What a pipe offers is the zero-byte read: it waits until the pipe has data
or its writer is gone, and consumes nothing (libuv reads pipes this way).
A pipe watch keeps one outstanding:

- An overlapped handle: an overlapped zero-byte `ReadFile` whose event a
  wait completion packet ties to the loop's port (the mechanism the
  high-resolution park timer uses). Its completion is an ordinary
  dequeue; no thread.
- A synchronous handle: the read blocks whatever it is given, so a worker
  thread per watch makes it and posts a packet when it returns. Removing
  the watch interrupts it with `CancelSynchronousIo`.
- A PIPE_NOWAIT pipe (`os.set_blocking(fd, False)`) cannot wait at all:
  its worker polls, 1 ms after an empty poll, doubling to 16 ms.

The watched handle is never bound to the port, for ADR-30's reason, and
every read carries an event with its low bit set, which keeps it off any
port the handle already belongs to. Each watch reads through a duplicate
of the handle: closing the last handle to a synchronous file object waits
for any read in progress on it, and the worker's read lasts until data
arrives, so without the duplicate `os.close()` on a watched pipe hung.

Watches are level-triggered like the socket ones: re-armed after the
iteration that reported them. `add_writer()` on a pipe raises
NotImplementedError: Windows has no signal for a pipe with room to write
(the quota `NtQueryInformationFile` reports is known to miscount, which
is what made Cygwin's `select()` on pipes unreliable), and polling it
would be a guess.

A number is resolved socket first (`SIO_BASE_HANDLE`), then as a C
runtime descriptor (`msvcrt.get_osfhandle`), then as a raw HANDLE;
`multiprocessing` and `asyncio.windows_utils` pipe objects, whose
`fileno()` is the HANDLE, skip the descriptor step. `GetFileType` calls
sockets pipes, so the pipe path checks for a socket itself: a zero-byte
read of a datagram socket would consume a datagram.

`connect_read_pipe()` on a synchronous pipe is driven by a pipe watch:
when it fires, `PeekNamedPipe` says how much is there and the read asks
for no more, so it returns at once. `connect_write_pipe()` on one hands
its buffer to a writer thread, since a write blocks until the reader has
made room; `abort()` cancels a write nobody is reading. Overlapped pipes
keep the completion-port transports.

Where a watch meets a closed or unreadable pipe it behaves as epoll would:

- The caller closing what it watches ends the watch, unreported. The
  duplicate would otherwise keep the pipe open (its writer never seeing a
  broken pipe) and an end of file readable for ever. Checked before each
  report and re-arm with `CompareObjectHandles`, which reads the handle
  table only (Windows 10 1607+; resolved at run time).
- A read that can never succeed -- a pipe's write end -- is reported once,
  so the callback's own read raises, and never waited on again. A worker
  that stops for any reason but removal says so the same way.

A synchronous pipe's file object serializes every call on it, so while a
watch's read is pending, a query of the handle -- `GetFileType`, the mode
check, a second watch's probes, `os.fstat()` -- waits for data. A second
watch on a synchronous pipe already watched (`connect_read_pipe(stdin)`,
then `add_reader(0)`) is refused with RuntimeError, found through
`CompareObjectHandles` before anything asks the handle; `connect_*_pipe`
takes such a pipe's mode from its watch. What cannot be helped: adding a
watch on a pipe another thread is blocked reading waits for that read,
and so does `os.fstat()` of a watched synchronous pipe.

The fallback to pipes is opt-in: `add_reader`/`add_writer` and the pipe
transports pass a handle; `sock_*` and the private watch methods pass
none, so a closed socket's number reissued to a pipe still fails as a
socket. Transport watches are keyed with a bit no descriptor or HANDLE
has. The synchronous write transport's thread holds only a weak reference
to it, so one dropped unclosed is collected and its pipe closed.

Tested on Windows CPython 3.12 under Wine 10, which has no wait completion
packets: there the overlapped path falls back to the worker thread, as it
would on any system without them. `CADELOOP_PIPE_WATCH_THREADS=1` forces
that fallback, so the tests run both paths where packets exist.

## ADR-53: mimalloc v2, not v3

The `mimalloc` crate builds mimalloc v3 unless told otherwise, and every
1.1.x release shipped it. v3 ties process-wide state to the thread that
first allocates through it -- in an extension module, the thread that
imports cadeloop. Once that thread has exited, the next new thread to
allocate crashed with SIGSEGV in `mi_thread_init`
(`mi_heap_main` -> `_mi_subproc`, reading through a stale thread-local
heap pointer). From Python that is: cadeloop imported on a worker thread
that ends, then a loop created on another worker thread, or
`call_soon_threadsafe` called from a fresh thread. A library that imports
cadeloop lazily on a writer thread crashed as soon as a second thread used
it. Reported with a gdb trace; reproduced 5/5 on 3.11, 3.12 and 3.13.

| build (Linux, 3.12) | crashes |
|---|---|
| mimalloc v3 (shipped) | 5/5 |
| v3 with `local_dynamic_tls` | 5/5 |
| v2 | 0/5 |
| v2 with `local_dynamic_tls` | 0/5 |

The TLS model is not the cause, so the fix is the version:
`features = ["v2"]` on the dependency. The v3 bundled by the newest crate
(mimalloc 3.3.2) still does it, so there was nothing newer to move to.
Under Wine the v3 build did not crash on Windows, but every platform ships
v2 now.

What v2 costs, measured on the Linux VM through the bench suite's server
(64 connections, 5 s, three alternating runs each, medians):

| | v3 | v2 |
|---|---:|---:|
| plaintext | 149.4 K req/s | 153.5 K req/s |
| 16 KiB upload | 72.9 K req/s | 75.0 K req/s |
| 64 KiB response | 48.7 K req/s | 46.4 K req/s |

Plaintext and uploads are within the runs' spread; the 64 KiB response is
about 5% slower, every v2 run below every v3 run. `test_import_thread.py`
runs each case in a fresh interpreter, since which thread imports first is
decided once per process.

## ADR-54: The 1.1.9 audit: what changed in earlier decisions
An audit of 1.1.8 found 23 defects; each fix has a regression test in
`tests/unit/test_v119_*.py`. Four of them amend decisions above.

* **ADR-34 and ADR-50, datagram sends.** A `sendto()` that the backend finished
  inside the post was still counted as in flight until the next poll, so
  every later datagram of that callback was queued and the queue drained
  one per loop iteration: 20,000 small datagrams sent from one callback
  lost 14,538 to `ENOBUFS`, where asyncio loses none. The transport now
  takes the finished send back at once. epoll answers through
  `take_staged_op`. IOCP, which still has no `take_staged_op` for stream
  sends, answers `take_staged_send_to`: a `WSASendTo` on a socket in
  skip-completion mode finishes inside the post just as epoll's does. A
  socket behind a layered provider is not in that mode and keeps the old
  path.
* **ADR-31, the shared context snapshot.** The fast path read
  `PyContext` fields at offsets checked only for 3.11. It is now checked
  per version (3.11, 3.12, 3.13) at import, and `_core._CTXSNAP_PATHS`
  says which path each kind of callback takes; a layout that does not
  match falls back to `Context.run`.
* **ADR-35, the adaptive probe.** It now covers `recvfrom` too: a
  datagram socket read to empty is not probed again until the kernel
  reports it readable (8,002 `recvfrom` calls for 4,000 datagrams became
  4,254).
* **ADR-36, commands handed to the loop's thread.** Datagram
  `pause_reading()` / `resume_reading()` are such commands now; they
  were missing from the transport altogether.
* **ADR-43, the collector.** The measurements there argued against
  tuning thresholds because the young collections were not the cost. On
  one of its own workloads they are: with 400,000 objects built after
  startup and 5,000 built per request, `gc_mode="freeze"` spent 50% of
  its time in the collector, and `gc_threshold=10000` took that to 0%
  (p99 33 ms to 1.1 ms). `gc_threshold` is therefore an option, off by
  default, and independent of `gc_mode`.

Two limits were measured and left:

* A timer heap that shrinks after a burst returns its memory to
  mimalloc, which hands it back to the OS only when it next purges; RSS
  follows later (at once with `MIMALLOC_PURGE_DELAY=0`).
* `gc_mode="refreeze"` still strands a cycle that forms among objects
  already frozen. A repeat of the audit's case strands 9 where it
  stranded 80; the remainder is what freezing means.
