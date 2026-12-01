# Roadmap (spec §14 milestones)

Gates per milestone: conformance skip-list shrinks monotonically, no
benchmark regression >5%, soak clean (R-113, §14 exit criteria).

## M0 — Skeleton ✅ (this tree)

- [x] Repo layout (R-114), MIT licensing (R-014), maturin packaging (R-110)
- [x] L1 reactor: timer heap (R-053), ready/MPSC queues (R-022/R-054),
      cached clock (R-061), poll-timeout policy (R-030), spin-then-park
      (R-060)
- [x] PyO3 loop passing the call_soon/timer conformance subset; CI wired
      (Windows build/test/conformance + Linux dev-backend jobs)
- [x] Facade: policy/install/run (R-100), Config (R-102), serve()/CLI
      signatures (R-101), stats() (R-103)

## M1 — TCP transports (Linux-verified; Windows echo gate pending)

- [x] L0 IOCP backend primitives (R-030..R-038) — cross-checked
- [x] L0 epoll dev backend (same completion API; Linux drop-in, ADR-11)
- [x] TCP transports in Rust: cached protocol callbacks (R-054), pipelined
      recv, corked gather writes (R-035), water-mark backpressure,
      BufferedProtocol, write-retention rule for bytes (R-074),
      per-op buffer refcounts (R-073)
- [x] add_reader/add_writer + sock_* + POSIX signals (R-057 emulation on
      IOCP is compile-verified; Windows CI exercises it)
- [x] TLS via stdlib sslproto MemoryBIO path (R-059 fallback; native M4)
- [x] Drop-in proof: uvicorn (HTTP/1.1) + aiohttp run unmodified
- [x] bench/echo + bench/http suites (loopback; R-130 methodology)
- [x] Windows behavioral verification on hardware: full unit +
      conformance sweep green on IOCP (117 tests), backend smoke
      battery, 2-minute soak, wheel install+serve (validation run 5,
      Win11 26200 / Core Ultra 7 265K)
- [x] `loop.sendfile` (R-036): native zero-copy path — drain the
      transport's corked writes, then os.sendfile on the borrowed fd
      (Transport.fileno()); chunked transport-write fallback for SSL
      transports and Windows. TransmitFile as the Windows native path
      remains the M1-Windows refinement
- [x] Edge-case matrix (R-122): RST-during-write surfaces
      connection_lost (SO_LINGER-0 peer), drip-fed request heads parse
      across recv boundaries, slowloris anchoring (M2 tests), abrupt
      close storms (backend smoke); the same tests run on Windows CI
- [ ] Echo ≥1.15x winloop on two-machine Windows hardware (the M1 gate,
      R-131) — loopback preview: 1.31x single-stream, 1.21x at 64 conns

## M2 — HTTP/ASGI engine (Linux-verified; ≥2.0x gate beaten at 5x)

- [x] Vendored llhttp 9.2.1 in strict mode (R-080), limits enforced
      in-callback (414/431/413), malformed answered fully in-cell (R-086)
- [x] ASGI 3.0 scope (R-081) built natively: interned methods/keys
      (R-082), percent-decoded path w/ latin-1 fallback, lifespan state
      shallow-copied per scope; lifespan protocol in the facade
      (uvicorn-style `auto`)
- [x] Native response assembly (R-084): head buffered until the first
      body chunk decides content-length vs chunked framing; per-second
      Date cache; `server: cadeloop`; HEAD body suppression; HTTP/1.0
      close-delimited streaming
- [x] Keep-alive + strict pipelined ordering, iterative pump (R-085)
- [x] Eager task fast path (R-056): `PyIter_Send` stepping, zero
      Tasks/Futures for non-suspending requests, singleton completed
      awaitable; suspensions get an `AppTask` registered via
      `_enter_task` so `asyncio.current_task()`/anyio task groups work
      (Starlette StreamingResponse + BackgroundTask verified); AppTask
      also has a real `_loop` getter and Future-style
      add_done_callback/remove_done_callback (anyio's WorkerThread
      needs both to offload FastAPI's plain `def` routes/sync
      Depends() — missing until the drop-in-completeness audit caught
      it, see ADR-19's addendum) and enters a captured contextvars
      Context per step (cross-request contextvar isolation, same
      audit); `cfg.eager_tasks=False` stdlib-Task escape hatch (§16)
- [x] receive() disconnect futures (no busy-wait disconnect listeners)
- [x] gc.freeze at post-startup (R-075; per-request warmup counter TBD)
- [x] Starlette/FastAPI real-socket suites green (R-123): routes,
      streaming, background tasks, sync routes/dependencies (anyio
      to_thread), contextvar isolation (sequential + concurrent),
      BaseHTTPMiddleware/CORSMiddleware/GZipMiddleware, FileResponse,
      mid-stream client disconnect (no spurious error log)
- [x] Loopback plaintext: 35.1K req/s vs uvicorn+uvloop 6.7K (~5x) on
      Linux; 34.7K vs uvicorn+winloop 7.85K (4.4x) on Windows hardware —
      the ≥2.0x gate cleared on both; the authoritative number remains a
      two-machine run (R-131)
- [x] Request-line/keep-alive idle timeouts (R-080): coarse-sweep design
      (no per-request timer churn), head window anchored at head start
      (slowloris-proof, tested with a drip client), 408 on head expiry,
      clean close on idle expiry; per-listener config
- [x] Access log (R-140) on the native engine: per-request sink
      (peer, method, target, status, duration) installed by serve()
      behind `cadeloop.access`; zero-cost when disabled (one branch)

## M2.5 — transport-layer follow-ups (from competitive analysis) ✅

- [x] epoll lazy interest disarm: op completions keep the kernel mask
      armed (the same-tick re-post then needs no epoll_ctl); unconsumed
      events disarm — the steady-state DEL/ADD pair per message is gone
- [x] Drained-socket heuristic: a short recv parks the next post directly
      (no speculative recv that would EAGAIN); a full-buffer read keeps
      the inline attempt for streaming
- [x] Result: one recv syscall per echo message; echo-rtt 35.1K → 45.0K
      msg/s (+28%), p99 67 → 50µs — native transports now match the
      aiofastnet-on-cadeloop stack that exposed the gap (ADR-20/21)
- [x] Single-cell tick (rloop tick-anatomy): pure-scheduling ticks enter
      the state cell once; call_soon_chain 3.15 → 3.64 M ops/s,
      threadsafe 2.58 → 3.55; lossless batch unwind on interrupts

## M3 — RIO backend; latency targets; multi-worker

- [x] Worker model, Linux flavor (§8): SO_REUSEPORT pool (kernel accept
      balancing), supervisor restart with fast-crash cutoff, SIGTERM
      forward + grace drain, round-robin CPU pinning (R-090..R-093);
      end-to-end tested via the CLI (balancing, SIGKILL restart, drain)
- [x] RIO CQ/RQ machinery implemented (R-040..R-044): hybrid over IOCP
      (AcceptEx/ConnectEx/watches stay IOCP; recv/send go through
      per-socket RQs into one CQ with IOCP-notification), slab regions
      registered once via the R-043 hook, sends staged into registered
      64 KiB slots, CQ growth by doubling (overflow = creation-time
      refusal, §16), cancel-via-close translated to OPERATION_ABORTED
      (R-037 parity). Pure-Rust bookkeeping (region map, staging ledger,
      CQ ledger) unit-tested on Linux; FFI glue compile-verified via the
      msvc cross-check. `backend="rio"` selects it; `auto` is IOCP and
      stays IOCP (next item)
- [x] RIO: **stopped -- blocked by the operating system.** Validating it
      on Windows hardware was the gate for letting `auto` try RIO first.
      It has not worked on any Windows machine it was run on: on one
      (Win11 Insider 26200.9168) the OS RIO subsystem fails to initialize
      at all (every kernel-touching entry point returns WSAEFAULT;
      rio_probe.rs has the full diagnosis), on the others it constructs
      and then stalls in the data path, with the backend's own
      countermeasures in place (50ms watchdog park cap while ops are in
      flight, RIONotify-failure downgrade to `rio-polling`). The fault is
      below anything this project can change, so:
      `auto` will not select or probe RIO; `backend="rio"` stays as an
      explicit, experimental choice (it warns, and `serve()` also wants
      `CADELOOP_ALLOW_EXPERIMENTAL_RIO=1`) for anyone who wants to try it
      on their own machines; no further work is planned on it. The
      diagnosis tools stay (crates/core/examples/rio_probe.rs,
      tools/windows/rio_smoke.py, rio_bisect.py). IOCP is the Windows
      backend, and what every Windows benchmark here measures
- [x] Fork-free worker model (Windows flavor, §8): supervisor binds one
      listener and hands it to spawned workers — WSADuplicateSocketW
      (socket.share over stdin) on win32, fd inheritance on POSIX so the
      identical supervisor/worker/control-pipe path is end-to-end tested
      on Linux AND in Windows CI (test_multiworker.py's spawn-model test
      was previously module-skipped on Windows entirely — a
      drop-in-completeness audit finding, since it needs no fork and
      always ran fine on POSIX); graceful drain via control pipe (EOF =
      dead supervisor cascades to worker shutdown), same crash-streak
      cutoff as the fork model, SetProcessAffinityMask pinning; engine
      adopt path (`http_listen_fd`) tested everywhere. Windows-hardware
      run additionally covers it via validate.ps1 step 18 (spec app,
      workers=2, PID-stamped responses)
- [ ] p99 ≤ 0.6x uvicorn+winloop at 80% saturation (R-003 — Windows
      two-machine measurement)

## M4 — TLS, WebSockets, UDP, readiness hardening

- [x] Native TLS termination (R-059): the engine drives OpenSSL through
      the interpreter's own `SSLContext.wrap_bio` MemoryBIO pair FROM
      RUST in phase 2 — full SSLContext fidelity, zero new dependencies,
      none of asyncio.sslproto's Python-side machinery on the server
      path. Outbound plaintext stages per-connection and encrypts once
      at the wire boundary (TlsFlush); inbound records decrypt straight
      into the native HTTP/WS engine (https/wss schemes).
      `cadeloop.serve(ssl=ctx)` works (fork workers inherit the ctx;
      spawn model rejects it explicitly). Tested against the stdlib
      client: HTTPS keep-alive, WSS, plaintext-to-TLS-port drop, trustme
      certs
- [x] Native TLS for the loop's own transports (R-059, ADR-38):
      `create_connection(ssl=)`, `create_server(ssl=)` and `start_tls`
      through a Rust port of asyncio.sslproto (`Loop(native_tls=True)`,
      `CADELOOP_NATIVE_TLS=1`) -- same SSLObject/MemoryBIO, same state
      machine, none of its Python frames and no 256 KiB buffer per
      connection. Passes CPython's test_sslproto and test_ssl and the
      generated TLS scenarios against asyncio. The default after 1.1.5;
      the stdlib sslproto path is the fallback
- [x] `native_tls` on by default (after 1.1.5); `native_tls=False` /
      `CADELOOP_NATIVE_TLS=0` keep the stdlib sslproto path, which CI
      still runs every suite against
- [x] Pipes on Windows (ADR-52): `add_reader` on overlapped, plain and
      PIPE_NOWAIT pipes (zero-byte reads: a wait completion packet, or a
      worker thread); `connect_read_pipe` / `connect_write_pipe` on plain
      pipes (readiness, and a writer thread); C runtime descriptors
      resolved to their HANDLEs
- [x] RFC 6455 WebSockets (R-087): upgrade via llhttp pause semantics,
      handshake validation + accept-key (inline SHA-1/base64, zero new
      deps), Rust frame codec (masking, fragmentation, control frames,
      1002/1007/1009 protocol failures) unit-tested against RFC vectors,
      full ASGI websocket scope/accept/receive/send/close/disconnect on
      the native engine (same eager stepping as HTTP), 403 reject path,
      auto-pong, close handshake; Starlette WebSocketRoute green.
      permessage-deflate is opt-in (`ws_compression`, ADR-42): no
      context takeover, so no memory per connection; declined otherwise
      (protocol-legal; clients fall back to uncompressed)
- [x] UDP endpoints (R-058): create_datagram_endpoint over native
      recv_from/send_to ops on both backends (WSARecvFrom/WSASendTo on
      IOCP — readiness probes would truncate datagrams there; recvfrom/
      sendto completion emulation on epoll); one outstanding recv +
      serialized sends per endpoint, per-packet error_received,
      close-flushes/abort-drops semantics. RIO datagram RQs remain a
      possible later refinement; asyncpg via R-057 readiness unaffected
- [x] SIGINT/SIGBREAK handlers (R-052): run_forever wakeup fd makes
      signals interrupt idle parks immediately (proactor CTRL+C fix;
      also closes the POSIX check-then-park race); add_signal_handler
      works on Windows for SIGINT/SIGBREAK (+SIGTERM artificial)

## M5 — 1.0

- [x] Subprocess + pipes, POSIX (R-051): connect_read_pipe /
      connect_write_pipe + the stdlib 3.11 subprocess machinery running
      on cadeloop (readiness aliases; ThreadedChildWatcher reaping) —
      asyncio.create_subprocess_exec/shell work unmodified.
- [x] Subprocess + pipes, Windows (R-051): overlapped ReadFile/WriteFile
      on named-pipe HANDLEs, riding the same IOCP port as socket ops
      (`IoBackend::register_pipe/post_pipe_read/post_pipe_write`,
      backend/iocp.rs — `GetOverlappedResult`, not the socket-only
      `WSAGetOverlappedResult`, for the result fetch). Python side
      (`cadeloop/_winpipes.py`) ports stdlib's `_Proactor*PipeTransport`
      / `_WindowsSubprocessTransport` structure onto these primitives —
      `base_subprocess.BaseSubprocessTransport` and `windows_utils.Popen`
      /`pipe()` are reused unmodified (pure Python, loop-agnostic), so
      `asyncio.create_subprocess_exec/shell` work the same way on both
      platforms. Process-exit reaping uses a dedicated
      `WaitForSingleObject` thread (mirrors the POSIX
      ThreadedChildWatcher precedent) rather than adding a second
      wait-for-handle mechanism to the backend. Compile+link verified via
      the mingw Windows cross-build; behavioral validation is
      tests/unit/test_subprocess_windows.py, pending a Windows run
- [x] PGO wheel pipeline (R-111) + -v3 variant (R-110): release.yml
      builds instrumented, runs the repo's scheduling + native-HTTP
      workload, merges via llvm-profdata, rebuilds with profile-use;
      the x86-64-v3 build ships as a direct-URL release artifact
      (docs/ops.md). Runs on tag push — first publish validates it
- [x] Conformance skip-list at its floor: every M0 feature-area skip
      removed (all those features now exist and are covered by in-repo
      suites); Windows CI's suite-shipping interpreter adjudicates the
      CPython tests, re-adding any failure with a fresh justification.
      Docs current through M4 + the Windows validation campaign
- [ ] M5-Windows remainder: TransmitFile sendfile refinement (the
      chunked fallback already works; native zero-copy is a perf-only
      gap, item #16 of the drop-in-completeness audit)

## Explicit non-goals (v1, §15)

HTTP/2, HTTP/3/msquic, Linux/macOS *production* support (the portable
backend is dev/test-only), PyPy, Python != 3.11, kernel drivers/DPDK,
reverse-proxy features, Windows 7/8, ARM64 (M6 candidate).
