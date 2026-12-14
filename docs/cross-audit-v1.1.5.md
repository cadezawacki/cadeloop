# Cross-audit of v1.1.5: evaluation of the 52 findings

An external reliability, performance and memory audit of v1.1.5
(`cb77a93`) raised 52 numbered findings (A01–A52) and supplied a
candidate patch for A01–A13. This record covers what became of each
finding on the `cross-audit-improvements` branch.

**How each finding was evaluated.** The candidate patch was reviewed hunk
by hunk against the source. Every A14–A52 finding was split into its
concrete claims, and each claim was checked against the code and against
the decisions and known limitations already recorded in this repository
(`decisions.md`, `risks.md`, `compatibility.md`, and the git history). Where
a claim could be run, it was reproduced against the unmodified v1.1.5
build. Each claim got one of four verdicts:

- **defect**: a specific, demonstrable failure;
- **not a defect**: already handled, documented and deliberate, or a
  misreading;
- **design opinion**: a redesign with no specific failure behind it;
- **Windows-runtime-only**: correct by reading, but it cannot be shown
  without a Windows machine.

**What a fix had to come with.** Every defect that was fixed has a
regression test. For the Python and Linux paths, that test fails on
v1.1.5 and passes here. Windows-only code was checked with clippy for
`x86_64-pc-windows-msvc`; its tests (Rust and pytest) run in the Windows
CI jobs.

Status key: **Fixed**, **Fixed (partly)** (the defects in the finding are
fixed; the rest is a design opinion or not a defect), **Not a defect**,
**Deferred** (real, but needs a Windows runtime or a design of its own),
**Declined** (a design opinion; nothing to fix).

## Part I — the candidate patch (A01–A13)

All 13 were taken. Ten of the patch's eleven tests fail on v1.1.5. The
eleventh, A10, passes there too: the collector runs finalizers before
`tp_clear`, so the hazard it guards is hard to reach. The change is still
the discipline the rest of the extension follows.

| ID | Finding | Status | Notes | Commit |
|---|---|---|---|---|
| A01 | Close reaps only guards; an idle stream's receive kept its slot | Fixed | Reproduced (1 recv op and 1 slot left after close) | `c480458` |
| A02 | DNS cache shared lists, flushed at 1,024 entries, survived close | Fixed | LRU, private copies, no store at TTL ≤ 0, cleared at close | `0f3c03e` |
| A03 | Cancelled `Server.wait_closed()` waiters accumulated | Fixed | | `0f3c03e` |
| A04 | Both timeout windows off disabled all HTTP housekeeping | Fixed | A one-second sweep still runs | `0f3c03e` |
| A05 | Epoll descriptor ownership; a failed park left a stale slot | Fixed | The stale slot also blocked the next post on that side, after the caller had freed the buffer | `2a0f96a` |
| A06 | A retired sendto kept its copied datagram on a free slot | Fixed | | `2a0f96a` |
| A07 | Access-log write failures and lost hand-offs uncounted | Fixed | Commit message corrected: the stuck-charge case needs an exited writer | `8ea6a6c` |
| A08 | `close()` kept the native log and sink; sink not traversed | Fixed | The sink and loop cycle was uncollectable (reproduced) | `8ea6a6c` |
| A09 | Listener TLS context released inside the state cell | Fixed | | `c480458` |
| A10 | `FastQueue.__clear__` decref'd under live borrows | Fixed | Hygiene; see above | `c480458` |
| A11 | `AppTask.cancelled()` always false; 3.13 `uncancel` semantics | Fixed | `uncancel()` now changes nothing when no cancellation is counted, as CPython's does | `c480458` |
| A12 | Free-threaded builds not refused | Fixed | PyO3 0.29 already refuses 3.13t. The guard was verified to stop a 3.14t build, and a CI step now checks it | `2a0f96a`, `d70e699` |
| A13 | `page_out` on 16/64 KiB-page Linux | Fixed | Worse than reported: `madvise` rounds a 4 KiB length up to the page and zeroes live neighbor slots | `2a0f96a` |

The audit reported an 8–13% `call_soon_chain` slowdown for the patched
build. A local A/B (same compiler, alternating, pinned CPU) showed no
difference beyond this VM's noise: median 5.98 vs 5.93 M ops/s.

## Part II — further findings (A14–A47)

| ID | Finding | Status | What was found / done | Commit |
|---|---|---|---|---|
| A14 | Windows shutdown ownership | Fixed (partly) | Defect: if IOCP could not reap within its 1 s budget, it kept its op slab. The receive pool, write queues, reap guards and pipe buffers those ops point into were freed right after it. `IoBackend::quiesce` now runs before the loop's state drops, and on a timeout keeps those too. Close is already idempotent and refuses new work (not a defect). The "ownership bundle / reaper" is a design opinion | `7604969` |
| A15 | Close drain status and budget | Not a defect | Close-time failures already show in `stats()`: `ops_by_target` and `buffers_in_use` are readable after close. The 5 ms reap is documented as best-effort. A "drained" flag is a convenience | — |
| A16 | Raw socket ownership on failure paths | Fixed | Three leaks, each reproduced by a test that fails on v1.1.5:<br>• `wire_stream`'s window between registration and insert. A `Server._attach` that raised left the socket open past `loop.close()`.<br>• `tcp_connect` called from another thread while the loop runs.<br>• A connect whose coroutine was closed rather than cancelled.<br>`listen_socket` had the same early return as `tcp_connect` and is fixed alongside. | `6f412ea`, `d70e699` |
| A17 | Windows post, context and readiness failures | Fixed (partly) | A failed `SO_UPDATE_CONNECT_CONTEXT` now fails the connect, as libuv does. **Deferred:** an AFD poll failing on a transient resource status leaves the watch dead; retry with backoff needs Windows runtime validation. The accept context, cancel statuses and RIO fallback checked out (not defects) | `7604969` |
| A18 | Allocation-failure paths | Fixed (partly) | A NULL `bytes` in the stream and datagram receive paths panicked inside the state cell (PyO3's `from_owned_ptr` panics on NULL), which aborts the process under `panic = "abort"`. Confirmed by reading the source; a `_testcapi.set_nomemory` sweep did not reach that allocation in either build. Now: a deferred delivery for a stream, ENOBUFS for a datagram. Making region allocation fallible is a redesign (deferred) | `6f412ea` |
| A19 | GC ownership graph | Fixed | Reproduced against asyncio: an unclosed loop holding any connection, server or datagram endpoint was never collected, its descriptors stayed open, and its `__del__` never ran. The loop's traversal now reports what its network state owns, and `Transport` reports its loop. Only plainly owned references are reported, each once. AppTask traversal: plausible, unverified, deferred | `6f412ea` |
| A20 | Context scratch, private layout, borrow marker | Fixed (partly) | Reproduced: the scratch context kept its variables' values while the loop ran only explicit-context callbacks. It is now trimmed once a tick when it holds any. The private layout is already validated with a fallback (ADR-31). The borrow marker poisons rather than unwinds under `panic=abort`, which is the safer behavior; kept | `6f412ea` |
| A21 | Idle buffer, slab and fd-table retention | Declined | Documented bounds: `RESIDENT_FREE_SLOTS`, the slab pinning contract (R-037), the dense fd table | — |
| A22 | Cross-thread timer cancellation accounting | Fixed | Proven with a Rust test. Cancellations were absorbed before the cross-thread drain, so a cancelled entry could go uncounted | `6f412ea` |
| A23 | DNS backlog and expiry | Not a defect | The executor queue is the stdlib's. Shielded shared lookups are ADR-44. Expiry is covered by A02 | — |
| A24 | Scheduling latency tuning | Declined | `MAX_PARK` is R-030. One doc fix: `wait_millis` truncates and only rounds up below 1 ms | `d70e699` |
| A25 | Scratch vectors and stats cost | Declined | `stats()` is not on any request or tick path | — |
| A26 | UDP error budget and protocol swap | Fixed (partly) | `set_protocol` published the new protocol before the native swap; now swapped first. Per-drop events, the write-buffer header charge and synchronous `sendto` resolution match asyncio, which is no better (not defects) | `1497a55` |
| A27 | Server wrappers and protocol replacement | Fixed (partly) | Native: `set_protocol` on a gone connection dropped cached methods inside the state cell (reproduced). Python: a retained `Server` after `loop.close()` behaves exactly as asyncio's does (not a defect) | `6f412ea` |
| A28 | Transactional loop entry and socket setup | Fixed | `run_forever` left the thread's running loop set if setup failed. `sock_connect` spun the exception handler, and never finished, when reading `SO_ERROR` raised. A Unix listener that failed after `bind` kept its socket and file | `1497a55` |
| A29 | Sendfile ownership and polling | Fixed (partly) | The 1 ms drain polling (1,000 wakeups/s per slow transfer) now backs off to 20 ms. Exclusivity and byte accounting match asyncio (not defects). A native drain waiter is a redesign | `1497a55` |
| A30 | Blocking file I/O on the loop | Declined | Inline small files are ADR-41, measured. Large files already go off-thread | — |
| A31 | HTTP memory and deadlines across phases | Fixed (partly) | Staged TLS plaintext now counts as busy for the sweeps. Incremental body delivery and a timer wheel are redesigns (declined here) | `d70e699` |
| A32 | Detached driver lifetime | Fixed (partly) | With `eager_tasks=False`, an abandoned request's Task was never reclaimed, contradicting ADR-18 (reproduced). The eager path's "early removal" re-registers itself (not a defect) | `081a67d` |
| A33 | AppTask conformance and failure isolation | Fixed | Found beyond the audit: an app awaiting a future-like object without `add_done_callback` stopped the whole worker's loop in eager mode. Such errors are now thrown into the coroutine (500). `yield fut` is refused as `Task` refuses it | `081a67d` |
| A34 | Request-path copies | Fixed (partly) | Unescaped paths are borrowed. The header arena is a redesign | `081a67d` |
| A35 | TLS work per pass and copies | Fixed (partly) | `SSLObject.write` now takes 256 KiB at a time; the whole body at once held it 4–5×. The double copy in the decrypt loop is gone. `connection_lost` reset: not a defect | `081a67d` |
| A36 | WebSocket storage and compression | Fixed (partly) | The partial-frame buffer kept a large message's capacity for the connection's life. Partial-deflate and fragment buffers: not defects (unreachable, already released) | `081a67d` |
| A37 | WebSocket close status vs request | Fixed | Worse than reported: after 64 unrelated closes, a late `receive()` got `http.disconnect` (Starlette raises), and messages sent before the close were lost. Both reproduced | `081a67d` |
| A38 | Access-log staging and tap bytes | Fixed (partly) | A tick that staged more than 8 MiB lost **all** its records. The bound is now applied per record, and staging no longer keeps peak capacity. A tap byte cap is a design opinion | `f1ddcc0` |
| A39 | Final log outcome and rotation errors | Fixed | Fixes:<br>• `finish()`'s result and final drop count were discarded.<br>• Failed reopens were silent.<br>• Windows rotation (rename, then create) was never detected; it now uses file identity.<br>• The Python `_AccessLog.close` could hang shutdown on a stuck handler (reproduced). | `f1ddcc0` |
| A40 | One graceful-shutdown deadline | Fixed | Reproduced:<br>• 3.11's executor join ignored the wait's timeout.<br>• Async generators had no bound. Together: 3 s against a 0.3 s budget.<br>• The drain's stray poll stopped later stages.<br>Not a defect: `_do_shutdown` dereferences the executor exactly as stdlib does. | `1497a55` |
| A41 | Startup deadline and GC freezing | Declined | uvicorn has no startup timeout. Freezing is ADR-43 policy with `gc_mode` options | — |
| A42 | Spawn multi-worker bind parity and channel ownership | Fixed (partly) | The spawn supervisor bound only the first address; on Windows with `localhost`, IPv4 was refused under `workers > 1`. Also fixed: a connection offered as its writer retired was stranded, and killed children were not reaped. **Deferred:** parent death during a spawn worker's startup (a Job object on Windows). Readiness by uptime is a documented stand-in | `1497a55` |
| A43 | Quota-aware worker sizing | Fixed | `workers=0` is now capped by a cgroup CPU quota (v2 `cpu.max`, v1 CFS) | `1497a55` |
| A44 | Windows pipes, channel and subprocess | Not a defect | Byte concatenation, frame settling, the close race and zero-byte writes were all checked. One watcher thread per subprocess is documented and deliberate | — |
| A45 | Validated settings and checked capacities | Fixed | `Loop`/`CoreLoop` accepted inverted watermarks, which make `resume_writing` fire above the high mark, and a NaN or infinite DNS TTL. The RIO `rq_recv + rq_send` sum was unchecked: it wraps in release, or exceeds the CQ cap. `Config` now refuses it too | `1497a55`, `7604969` |
| A46 | RIO completion budget and ledger | Fixed (partly) | The ledger now records a resize at once; it drifted when a request queue was refused. A drain per poll is bounded by in-flight count, and RIO is frozen (not a defect) | `7604969` |
| A47 | Write-path setup | Declined | Performance only; needs a benchmark campaign. `writelines` semantics are preserved | — |

## Part III — measurement and tests (A48–A52)

| ID | Finding | Status | What was found / done | Commit |
|---|---|---|---|---|
| A48 | Regression gate does not gate | Fixed | With no CI baseline, the gate passed before looking at results: a run whose benchmarks all crashed was green. It now validates every cell first. NaN, zero baselines and "nothing compared" fail it. `--require-baseline` is added for later. `risks.md` claimed a CI guard that does not exist yet; corrected | `d1247c2` |
| A49 | Survivor bias and harness waits | Fixed | Failed runs are now counted per cell, and such cells are not ranked. An all-zero cell crashed the report. The idle suite's load generator is killed on failure. Harness readline: not a defect (deadline-joined thread) | `d1247c2` |
| A50 | Client overhead vs server capacity | Fixed (partly) | Loadgen flags are validated: `-d 0` printed an empty RESULT with exit 0. Go unit tests added. Client CPU is already tracked, and limited cells are marked (not a defect) | `d1247c2` |
| A51 | Lifecycle assertions beyond RSS | Fixed (partly) | The feature soak now asserts op and buffer accounting at rest, which A01's leftover would have failed. Multi-OS and allocator runs are a design opinion | `d1247c2` |
| A52 | Runtime matrix | Fixed (partly) | A CI check that a free-threaded build is refused was added. Windows, native TLS and per-version runs are already in CI. The 3.13.5 failures follow the documented latest-patch policy (not a defect) | `d70e699` |

## Deferred, with reasons

- **A17, AFD readiness retry.** A transient resource failure leaves a dead
  watch. Retrying with backoff touches the IOCP poll loop and needs a
  Windows runtime to show it neither spins nor double-reports.
- **A18, fallible region allocation.** This needs a fallible `acquire`
  across every buffer user. It is a design change, mostly for Windows
  commit failure.
- **A19, AppTask traversal.** Resolved in 1.1.9: the cycle through an
  abandoned eager coroutine was reproduced, and the task is now traversed
  and cleared by the collector.
- **A42, spawn worker orphaned by supervisor death during startup.** The
  robust fix is a kill-on-close Job object on Windows.
- **A14 remainder.** The leak-on-timeout path added here keeps memory
  safe, but it cannot be exercised without a test hook. It needs a
  Windows soak before release.

## Verification

Run on Linux x86_64 with regular-GIL CPython 3.11.18, 3.12.3 and
3.13.18, each with an extension built for it.

**Passed:**

- `pytest tests/unit tests/conformance` on each version, with default
  TLS and with `CADELOOP_NATIVE_TLS=1`: six runs, all green.
- `cargo test --workspace`: 163 core tests, plus the residency tests.
- `cargo fmt --check`.
- `cargo clippy -D warnings`: core with all targets, and pyshim.
- Clippy for `x86_64-pc-windows-msvc`: core, and pyshim for 3.11, 3.12
  and 3.13.
- Ruff, as CI runs it.
- `go test` and `go vet` for the load generator.
- A 3.14t source build stops with the refusal message (the new CI step).
- The timer soak (40 s).
- The feature soak with its new at-rest checks: 30 s on 3.13, 20 s on
  3.11.

**Performance:** scheduler A/B against v1.1.5, seven alternating pairs
pinned to one CPU. Paired medians were within ±5% in both directions,
except `sleep0_chain` at +19%. Pair-to-pair spread on this VM was ±20–80%,
so none of this is a signal.

**Not run here:**

- CPython's own asyncio test suite: these interpreters ship no `test`
  package. CI runs it.
- Windows runtime, RIO hardware, and 16/64 KiB-page Linux. The Windows
  parts rely on the Windows CI jobs.
- The Go tests: CI has no Go toolchain.
