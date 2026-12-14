# Compatibility

What of the `asyncio` surface is implemented and tested. Install and
usage documentation is in the [README](../README.md).

| surface | state |
|---|---|
| Scheduling: `call_soon`, `call_later`, `call_at`, timers, threadsafe, tasks | ✅ tested |
| TCP transports, `create_server` / `create_connection`, streams | ✅ tested |
| TLS: native termination (`serve(ssl=...)`, https/wss), client `ssl=` / `start_tls` | ✅ tested |
| `sock_*`, `add_reader` / `add_writer`, signals | ✅ tested; on Windows `add_reader` also takes pipes, `add_writer` sockets only (ADR-52) |
| `connect_read_pipe` / `connect_write_pipe` | ✅ tested; on Windows overlapped and plain (`os.pipe()`, `subprocess`) pipes |
| UDP (`create_datagram_endpoint`) | ✅ tested; `pause_reading()` / `resume_reading()` work as on a stream transport (asyncio's datagram transports have neither); `AF_UNIX` datagrams up to 256 KiB; a closed port is reported to a connected endpoint as `ConnectionRefusedError` on Windows as on Linux (an unconnected endpoint on Windows gets `ConnectionResetError`, as with asyncio's proactor loop) |
| WebSockets (RFC 6455, native engine; `permessage-deflate` with `ws_compression`) | ✅ tested |
| Native HTTP/1.1 + ASGI engine, lifespan, CLI | ✅ tested (Starlette, FastAPI) |
| Multi-worker (`workers > 1`) | ✅ tested (fork + `SO_REUSEPORT`; spawned workers, each with a duplicate of the supervisor's listener, on Windows) |
| Subprocess (`create_subprocess_exec` / `shell`) | ✅ tested, POSIX and Windows |
| Drop-in with uvicorn, aiohttp | ✅ interop-tested |
| CPython asyncio conformance suite | ✅ runs against the stdlib's own tests |
| RIO backend (`backend="rio"`) | 🔶 experimental, and stopped: it has not worked on any Windows machine tested, for reasons inside Windows. `auto` never selects it; IOCP is the Windows backend |
| `loop.sendfile` | ✅ Linux: `os.sendfile` on the transport's socket, woken by writability. 🔶 Windows: the read-and-write fallback (no `TransmitFile`) |
| ASGI extensions | ✅ `http.response.trailers`, `http.response.pathsend` (Starlette/FastAPI `FileResponse` uses it) |

## Python versions

CPython 3.11, 3.12 and 3.13, with a wheel for each. 3.11 is the primary
target: it is what cadeloop is developed and benchmarked on. Every test
suite -- unit, asyncio parity, the generated differential scenarios, and
that version's own CPython asyncio tests -- runs on all three.

asyncio itself is not the same on the three, and **cadeloop follows the
asyncio of the interpreter it runs on.** Code that moves from 3.11 to 3.13
sees the same changes on cadeloop that it would see on asyncio:

| behavior | 3.11 | 3.12 | 3.13 |
|---|---|---|---|
| `Server.wait_closed()` called after `close()` | returns at once | waits for the server's connections | same as 3.12 |
| `transport.writelines()` | `write(b"".join(...))`: its errors say `write()` | its own method: errors say `writelines()`; takes anything `memoryview()` takes | same as 3.12 |
| `transport.write()` with the wrong type | "must be a bytes-like object" | same as 3.11 | "must be a bytes, bytearray, or memoryview object" |
| a bind failure's message | `...: address already in use` | `...: [errno 98] address already in use` | same as 3.12 |
| a custom exception handler runs in | the context current where the failure was reported | the context of the task or callback that failed | same as 3.12 |
| `Handle.get_context()` | — | ✅ | ✅ |
| a subprocess's exit reaches its transport | one loop iteration later | at once | at once |
| `create_datagram_endpoint(reuse_port=True)` | set for any family | for IPv4 and IPv6 only (Linux 6.12.9 refuses it elsewhere) | same as 3.12 |
| a `Handle`'s repr and "Exception in callback ..." | show the arguments | same as 3.11 | show them in debug mode only |
| `sendto(b"")` on a datagram transport | sends nothing | sends nothing | sends an empty datagram |
| `Server.serve_forever()` cancelled | closes the server | closes the server | closes the server and its connections |
| `create_unix_server()` closes | the socket file stays | the socket file stays | the file is removed (`cleanup_socket=True`) |
| `start_tls()` server-side with bytes already in a `StreamReader` | bytes are lost to the handshake | same as 3.11 | handed to the TLS layer |

What newer versions added as an **argument or a method** works on every
version, since taking it changes nothing for code that does not use it:
`shutdown_default_executor(timeout)`, `create_connection(all_errors=True)`,
`create_server(keep_alive=True)`, `create_unix_server(cleanup_socket=...)`,
`Server.close_clients()` and `Server.abort_clients()`.
`asyncio.run(main(), loop_factory=cadeloop.new_event_loop)` and
`asyncio.eager_task_factory` (both 3.12) work as with any loop.

Three things are deliberately not copied:

- On 3.12, asyncio's `writelines()` on a connection that is already lost
  raises `TypeError: 'NoneType' object is not callable` (and leaves the
  data in a buffer that is never sent). 3.11 and 3.13 drop the data
  silently; cadeloop does that on all three.
- On 3.13, a task made through a task factory without a `name` is named
  `"None"` by asyncio. cadeloop leaves the factory's name alone.
- Within a version cadeloop follows its latest patch release. 3.12.3, the
  Python that Ubuntu 24.04 ships, still words bind failures the 3.11 way;
  cadeloop on any 3.12 words them the newer way.

3.14 is not supported yet: it removes the child watchers that subprocess
support is built on. Free-threaded builds (3.13t) are not supported.

The same cadeloop revision on the three interpreters (Linux loopback, one
worker, 64 connections; requests or messages per second):

| workload | 3.11 | 3.12 | 3.13 |
|---|---:|---:|---:|
| Echo, 1 KiB, `asyncio.Protocol` | 208 K | 217 K | 206 K |
| Echo, 1 KiB, asyncio streams | 139 K | 142 K | 133 K |
| `cadeloop.serve()`, plain-text response | 158 K | 153 K | 149 K |
| `cadeloop.serve()`, FastAPI JSON through a pydantic model | 15.3 K | 18.2 K | 16.2 K |

Where the loop and the server do the work, the interpreter makes little
difference (within 6%); where application code does, a newer interpreter
helps. Treat the columns as indicative: the three interpreters on the
test machine were not built the same way (3.12 was a python-build-standalone
build, the other two the distribution's).

## Known gaps

- **Datagram transports have no write flow control**
  (`set_write_buffer_limits()`, `pause_writing()`), on any version. Output
  is bounded instead: past 1 MiB queued behind the socket, a datagram is
  dropped and `error_received(ENOBUFS)` is called.
- **`cadeloop.Queue` has no `shutdown()`** (`asyncio.Queue.shutdown()`,
  3.13). `asyncio.Queue` works on a cadeloop loop as on any other.
- A cadeloop transport is not an instance of `asyncio.Transport` (a native
  type cannot inherit from it), as with uvloop.
- **A protocol installed with `set_protocol()` starts unpaused.** asyncio
  keeps the paused flag on the transport, so a protocol swapped in while
  the old one was paused is later sent a `resume_writing()` it never had a
  `pause_writing()` for, and gets no `pause_writing()` when its own write
  finds the buffer still over the mark. cadeloop keeps the two calls in
  pairs per protocol, which is also what `start_tls()` on a busy transport
  needs (sslproto's `resume_writing()` asserts that it was paused).
- **A transport that is forgotten without being closed stays open.**
  asyncio's selector loop stops referring to a transport once it has
  stopped watching its socket -- reading paused, or the peer's EOF answered
  with `eof_received()` returning true -- so one the application drops in
  that state is closed when the collector finds it, with a
  `ResourceWarning`. The loop here owns every transport until it is
  closed: 20 connections left that way were 20 descriptors held until
  `loop.close()`. (A transport still reading is kept by both loops.)

- **On Windows, `add_writer()` takes sockets only, a console handle
  cannot be given to `add_reader()`, and there are no `AF_UNIX`
  endpoints** (`create_unix_server()` / `create_unix_connection()` raise
  `NotImplementedError`, as on asyncio's Windows loops).

## The HTTP server

What `cadeloop.serve()` does where servers differ:

- **A slow upload** is cut off with `408` only when its body arrives at
  under 1 KiB/s averaged over `request_line_timeout`; an upload making
  progress is never timed out, and `keepalive_idle` does not apply to it.
- **A client that half-closes** (sends its requests, then FIN) is still
  answered: every request it pipelined before the FIN is served. A
  request behind a response that said `Connection: close` is not.
- **A request whose client went away** before the response started is
  written to the access log with status `0`.
- **WebSocket keepalive**: a Ping after `ws_ping_interval` seconds
  without a frame from the peer, and the connection failed with close
  code 1011 if nothing arrives within `ws_ping_timeout` after it
  (uvicorn's names and defaults, 20 s each). Pings are held while the
  application is not reading (backpressure).
- **Stopping on Windows**: Ctrl+C, Ctrl+Break, closing the console
  window, logoff and system shutdown all start the same graceful stop as
  SIGTERM on Linux, for one worker and for the spawn supervisor. Windows
  ends a process about 5 s after its console is closed whatever it is
  doing, so the stop is held for at most 4.5 s there: keep `grace` under
  4 s if the console may be closed. A second Ctrl+C stops waiting for
  the drain.

Full requirement-by-requirement map:
[requirements-traceability.md](requirements-traceability.md).
