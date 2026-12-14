# cadeloop

**A fast asyncio event loop and ASGI web server for CPython 3.11–3.13, written in Rust.**
Windows and Linux.

[![Python 3.11 | 3.12 | 3.13](https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13-5a9996?style=flat-square&labelColor=0B0D11)](https://pypi.org/project/cadeloop/)
[![CI](https://img.shields.io/github/actions/workflow/status/cadezawacki/cadeloop/ci.yml?branch=main&style=flat-square&label=ci&labelColor=0B0D11&color=5a9996)](https://github.com/cadezawacki/cadeloop/actions/workflows/ci.yml)
[![MIT](https://img.shields.io/badge/license-MIT-5a9996?style=flat-square&labelColor=0B0D11)](LICENSE)
[![PyPI](https://img.shields.io/pypi/v/cadeloop?style=flat-square&label=pypi&labelColor=0B0D11&color=5a9996)](https://pypi.org/project/cadeloop/)
[![Platforms](https://img.shields.io/badge/platform-windows%20x64%20%7C%20linux%20x64-5a9996?style=flat-square&labelColor=0B0D11)](#install)

Use either half on its own:

- **An asyncio event loop.** Existing asyncio code, aiohttp, websockets or
  uvicorn run on it unchanged.

  ```python
  cadeloop.install()   # from here on, asyncio runs on cadeloop
  asyncio.run(main())
  ```

- **An ASGI server.** HTTP parsing, the `scope` and response encoding are
  Rust; only your app runs in Python.

  ```bash
  cadeloop main:app --host 0.0.0.0 --port 8000
  ```

Plaintext HTTP: 4.3× uvicorn on winloop (Windows 11), 4.5× `uvicorn[standard]`
and 2.9× granian (Linux); 1.5–1.6× with a FastAPI route and a pydantic model
in every request. See [benchmarks](#benchmarks).
New to event loops? [How cadeloop works](docs/learn/README.md).

## Contents

[Install](#install) · [Quick start](#quick-start) · [FastAPI](#using-cadeloop-with-fastapi) ·
[Benchmarks](#benchmarks) · [Event loop reference](#event-loop-mode-reference) ·
[Server reference](#server-mode-reference) · [Recipes](#recipes) ·
[How it works](#how-it-works) · [Development](#development)

## Install

```bash
pip install cadeloop
```

| | |
|---|---|
| Python | CPython 3.11, 3.12, 3.13 ([version notes](docs/compatibility.md#python-versions)) |
| OS | Windows 10/11, or Linux (glibc 2.17+) |
| CPU | x86-64 (wheels); a source distribution for everything else |

```bash
python -c "import cadeloop; l = cadeloop.new_event_loop(); print(cadeloop.__version__, l.stats()['backend']); l.close()"
```

prints the version and `iocp` (Windows) or `epoll-dev` (Linux).

## Quick start

### Make existing asyncio code faster

```python
import asyncio
import cadeloop

cadeloop.install()   # once, before anything creates a loop
asyncio.run(main())
```

The whole asyncio API works as before (servers, clients, subprocesses,
signals, executors, `add_reader`), and so do libraries built on it.

### Serve a FastAPI app

```bash
pip install cadeloop fastapi
cadeloop main:app --port 8000
```

### Keep uvicorn, swap only the loop

```python
import cadeloop
import uvicorn

server = uvicorn.Server(uvicorn.Config("main:app", host="0.0.0.0", port=8000, loop="none"))
try:
    cadeloop.run(server.serve())
except KeyboardInterrupt:
    pass
```

`loop="none"` is required: otherwise uvicorn builds asyncio's or uvloop's loop
itself, whatever is installed.

## Which part should I use?

| you have | use | change |
|---|---|---|
| asyncio code that isn't a web server | the event loop | `cadeloop.install()` |
| an ASGI app on uvicorn, lowest risk | the loop under uvicorn | [above](#keep-uvicorn-swap-only-the-loop) |
| an ASGI app, most requests per CPU | the server | `cadeloop main:app` |

The server speaks HTTP/1.1 and WebSockets; put nginx or Caddy in front for
HTTP/2 or HTTP/3. [How cadeloop compares](docs/learn/5-how-it-compares.md).

## Using cadeloop with FastAPI

```python
# main.py
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect


@asynccontextmanager
async def lifespan(app: FastAPI):
    client = httpx.AsyncClient(timeout=5.0)   # once per worker, before it accepts
    yield {"http": client}                    # each request sees request.state.http
    await client.aclose()                     # once per worker, after the last request


app = FastAPI(lifespan=lifespan)


@app.get("/status")
async def upstream_status(request: Request):
    response = await request.state.http.get("https://example.org")
    return {"upstream": response.status_code}


@app.websocket("/ws")
async def shout(websocket: WebSocket):
    await websocket.accept()
    try:
        while True:
            await websocket.send_text((await websocket.receive_text()).upper())
    except WebSocketDisconnect:
        pass


if __name__ == "__main__":
    import cadeloop

    cadeloop.serve(app, "0.0.0.0", 8000)
```

```bash
cadeloop main:app --host 0.0.0.0 --port 8000             # or: python main.py
cadeloop main:app --workers 4                            # 0 = one per available CPU
cadeloop main:app --workers 0 --max-body 10485760 --keepalive-idle 30 --grace 20 --access-log-file access.log
```

- Each worker is one process on one core and runs the lifespan itself; keep
  shared state (sessions, rate limits) in Redis or a database.
- Pass the app as `"main:app"` with more than one worker (required on
  Windows, where workers import it themselves).
- `X-Forwarded-For` is not read by the server; wrap the app in uvicorn's
  `ProxyHeadersMiddleware(app, trusted_hosts=[...])`, which is plain ASGI.
- There is no auto-reload: develop with `uvicorn --reload`, deploy on cadeloop.

## Benchmarks

Loopback runs: the server and the [Go load generator](bench/loadgen/) on one
machine, every server running [the same app](bench/suite/app.py) in one
worker. They compare servers under identical conditions; they are not
capacity numbers. Badges 1–3 mark the best three per row or column; ties
share a place. Linux numbers are medians of nine runs, ranked only when 96%
confidence intervals separate (whiskers on the bars; `≥` marks a result the
load generator capped). Windows numbers are medians of three. Full data and
method: [Linux](docs/benchmarks-linux.md) · [Windows](docs/benchmarks-windows.md) ·
[method](docs/benchmarks.md).

### Windows 11 (IOCP)

October 2026, Windows 11 Home 10.0.26200, Core Ultra 7 265K (20 cores), CPython
3.11.9. Raw data: [`bench/baselines/windows-2026-10`](bench/baselines/windows-2026-10/).

#### HTTP

uvicorn ran h11 and wsproto (no httptools on this machine). `1 ms await`: the handler sleeps 1 ms; `conn per request`: a new connection per request; `pipelined ×16`: 16 requests per round trip.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-win-http-dark.svg">
  <img alt="Windows HTTP requests per second by workload: cadeloop serve() leads every workload, 2.6 to 4.8 times uvicorn on winloop" src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-win-http.svg">
</picture>

<!-- table:bench-win-table-http -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-win-table-http-dark.svg">
  <img alt="HTTP requests per second · Windows 11. plaintext: cadeloop serve() 78.0 K, 1st; uvicorn + cadeloop 18.4 K, 2nd; uvicorn + winloop 18.0 K, 3rd; uvicorn + asyncio 10.8 K; hypercorn 7.6 K. plaintext, 1 connection: cadeloop serve() 47.2 K, 1st; uvicorn + cadeloop 13.1 K, 2nd; uvicorn + winloop 10.9 K, 3rd; uvicorn + asyncio 7.7 K; hypercorn 5.8 K. JSON: cadeloop serve() 57.8 K, 1st; uvicorn + cadeloop 16.0 K, 2nd; uvicorn + winloop 15.9 K, 3rd; uvicorn + asyncio 10.0 K; hypercorn 7.0 K. 64 KiB body: cadeloop serve() 41.2 K, 1st; uvicorn + cadeloop 14.5 K, 3rd; uvicorn + winloop 14.9 K, 2nd; uvicorn + asyncio 8.9 K; hypercorn 6.4 K. 1 MiB stream (16 conns): cadeloop serve() 3.3 K, 1st; uvicorn + cadeloop 2.0 K, 2nd; uvicorn + winloop 2.0 K, 2nd; uvicorn + asyncio 1.1 K; hypercorn 858. 16 KiB upload: cadeloop serve() 61.1 K, 1st; uvicorn + cadeloop 13.0 K, 2nd; uvicorn + winloop 12.8 K, 3rd; uvicorn + asyncio 9.1 K; hypercorn 6.2 K. 1 ms await: cadeloop serve() 31.6 K, 1st; uvicorn + cadeloop 17.4 K, 2nd; uvicorn + winloop 10.9 K, 3rd; uvicorn + asyncio 10.1 K; hypercorn 7.0 K. conn per request (16): cadeloop serve() 24.1 K, 1st; uvicorn + cadeloop 8.6 K, 3rd; uvicorn + winloop 9.2 K, 2nd; uvicorn + asyncio 4.7 K; hypercorn 2.9 K. pipelined ×16: cadeloop serve() 553 K, 1st; uvicorn + cadeloop 17.5 K, 3rd; uvicorn + winloop 17.6 K, 2nd; uvicorn + asyncio 13.2 K; hypercorn 7.7 K." src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-win-table-http.svg">
</picture>
<!-- /table -->

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-win-http-cpu-dark.svg">
  <img alt="Server CPU per request on Windows: cadeloop 12.8 µs on plaintext against 55 µs for uvicorn on winloop and 92 µs on asyncio" src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-win-http-cpu.svg">
</picture>

<!-- table:bench-win-table-plaintext -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-win-table-plaintext-dark.svg">
  <img alt="Plaintext HTTP in detail · Windows 11. cadeloop serve(): req/s 78.0 K, 1st; p50 819 µs, 1st; p99 991 µs, 1st; p99.9 1.75 ms, 1st; CPU / request 12.8 µs, 1st; peak memory 33 MiB, 3rd; threads 5. uvicorn + cadeloop: req/s 18.4 K, 2nd; p50 3.38 ms, 2nd; p99 5.05 ms, 2nd; p99.9 5.77 ms, 2nd; CPU / request 54.1 µs, 2nd; peak memory 37 MiB; threads 5. uvicorn + winloop: req/s 18.0 K, 3rd; p50 3.44 ms, 3rd; p99 6.95 ms, 3rd; p99.9 7.73 ms, 3rd; CPU / request 55.3 µs, 3rd; peak memory 61 MiB; threads 12. uvicorn + asyncio: req/s 10.8 K; p50 5.83 ms; p99 7.01 ms; p99.9 10.09 ms; CPU / request 92.2 µs; peak memory 29 MiB, 2nd; threads 5. hypercorn: req/s 7.6 K; p50 8.39 ms; p99 9.96 ms; p99.9 13.11 ms; CPU / request 131.5 µs; peak memory 28 MiB, 1st; threads 5." src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-win-table-plaintext.svg">
</picture>
<!-- /table -->


#### Memory

Each connection made one request and was then held open.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-win-idle-mem-dark.svg">
  <img alt="Private memory per idle keep-alive connection on Windows at 1,000 and 5,000 connections" src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-win-idle-mem.svg">
</picture>

<!-- table:bench-win-table-idle -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-win-table-idle-dark.svg">
  <img alt="Idle keep-alive connections · Windows 11. cadeloop serve(): at rest 30 MiB, 3rd; holding 5,000 68 MiB, 1st; per connection 6.6 KiB, 2nd; after they close 42 MiB, 1st; handles / conn 1. uvicorn + cadeloop: at rest 36 MiB; holding 5,000 106 MiB, 3rd; per connection 11.2 KiB, 3rd; after they close 67 MiB, 2nd; handles / conn 1. uvicorn + winloop: at rest 61 MiB; holding 5,000 98 MiB, 2nd; per connection 6.4 KiB, 1st; after they close 79 MiB, 3rd; handles / conn 1. uvicorn + asyncio: at rest 25 MiB, 2nd; holding 5,000 376 MiB; per connection 57.9 KiB; after they close 376 MiB; handles / conn 1. hypercorn: at rest 23 MiB, 1st; holding 5,000 408 MiB; per connection 63.0 KiB; after they close 408 MiB; handles / conn 1." src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-win-table-idle.svg">
</picture>
<!-- /table -->


#### WebSocket



<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-win-ws-dark.svg">
  <img alt="WebSocket echo messages per second on Windows" src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-win-ws.svg">
</picture>

<!-- table:bench-win-table-ws -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-win-table-ws-dark.svg">
  <img alt="WebSocket echo · Windows 11. 64 B, 1 connection: cadeloop 48.3 K (45 µs), 1st; uvicorn + winloop 22.8 K (133 µs), 2nd; uvicorn + asyncio 17.7 K (137 µs), 3rd; hypercorn 15.5 K (160 µs). 64 B, 64 connections: cadeloop 77.8 K (999 µs), 1st; uvicorn + winloop 43.3 K (3.93 ms), 2nd; uvicorn + asyncio 31.3 K (4.52 ms), 3rd; hypercorn 26.3 K (3.18 ms). 16 KiB, 16 connections: cadeloop 47.6 K (463 µs), 1st; uvicorn + winloop 21.0 K (2.52 ms), 2nd; uvicorn + asyncio 18.5 K (3.24 ms), 3rd; hypercorn 15.4 K (1.46 ms). 1 KiB stream, 32 in flight ×16: cadeloop 407 K (1.67 ms), 1st; uvicorn + winloop 92.1 K (17.56 ms), 2nd; uvicorn + asyncio 66.4 K (19.14 ms), 3rd; hypercorn 56.7 K (12.06 ms)." src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-win-table-ws.svg">
</picture>
<!-- /table -->


#### TLS

Every server used Python's `ssl` module; `new connection per request` includes a full TLS 1.3 handshake. Measured before [rustls](#https).

<!-- table:bench-win-table-tls -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-win-table-tls-dark.svg">
  <img alt="TLS 1.3 · Windows 11. plaintext, 64 keep-alive conns: cadeloop 62.6 K (1.39 ms), 1st; uvicorn + winloop 15.7 K (7.93 ms), 2nd; uvicorn + asyncio 9.2 K (8.32 ms). new connection per request (16): cadeloop 3.6 K (2.85 ms), 1st; uvicorn + winloop 2.3 K (4.59 ms), 2nd; uvicorn + asyncio 1.5 K (3.05 ms)." src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-win-table-tls.svg">
</picture>
<!-- /table -->


#### Timers and wake-ups

Windows ends millisecond waits on the 15.6 ms clock tick; cadeloop waits on a [high-resolution timer](docs/learn/3-inside-cadeloop.md#timers-on-windows).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-win-timers-dark.svg">
  <img alt="How late asyncio.sleep returns on Windows: cadeloop 0.55 ms past a 1 ms deadline, asyncio and winloop about 14.4 ms" src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-win-timers.svg">
</picture>

<!-- table:bench-win-table-timers -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-win-table-timers-dark.svg">
  <img alt="Timers and wake-ups · Windows 11. cadeloop: sleep(1 ms) +0.55 / 0.88 ms, 1st; sleep(5 ms) +0.40 / 0.63 ms, 1st; sleep(10 ms) +0.31 / 0.82 ms, 1st; cross-thread wakeup 16 / 117 µs, 1st. winloop: sleep(1 ms) +14.49 / 15.41 ms; sleep(5 ms) +10.73 / 15.17 ms, 2nd; sleep(10 ms) +6.00 / 12.47 ms; cross-thread wakeup 19 / 66 µs, 2nd. asyncio: sleep(1 ms) +14.33 / 15.51 ms, 2nd; sleep(5 ms) +10.82 / 15.22 ms; sleep(10 ms) +5.88 / 11.31 ms, 2nd; cross-thread wakeup 68 / 162 µs." src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-win-table-timers.svg">
</picture>
<!-- /table -->


#### TCP echo: the loop alone

The same `asyncio.Protocol` echo server on every loop.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-win-echo-dark.svg">
  <img alt="TCP echo messages per second on Windows on cadeloop, winloop, rsloop and asyncio" src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-win-echo.svg">
</picture>

<!-- table:bench-win-table-echo -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-win-table-echo-dark.svg">
  <img alt="TCP echo, the loop alone · Windows 11. 1 KiB, 1 connection: cadeloop 51.8 K (41 µs), 1st; winloop 40.4 K (54 µs), 2nd; rsloop 40.4 K (48 µs), 2nd; asyncio 31.5 K (79 µs). 1 KiB, 64 connections: cadeloop 84.4 K (909 µs), 2nd; winloop 80.1 K (1.56 ms), 3rd; rsloop 87.7 K (958 µs), 1st; asyncio 53.6 K (1.54 ms). 1 KiB, 16 in flight ×64: cadeloop 346 K (3.44 ms), 3rd; winloop 375 K (5.18 ms), 2nd; rsloop 457 K (2.49 ms), 1st; asyncio 287 K (4.46 ms). 64 KiB, 8 connections: cadeloop 29.8 K (614 µs), 3rd; winloop 26.8 K (745 µs); rsloop 43.7 K (324 µs), 1st; asyncio 31.4 K (459 µs), 2nd." src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-win-table-echo.svg">
</picture>
<!-- /table -->


#### Overload and recovery

50% of each server's own capacity, then 150% for 10 s, then 50%, from 256 connections at a fixed rate.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-win-overload-dark.svg">
  <img alt="p99 latency per second through 10 seconds at 150 percent of each server's capacity on Windows: every server keeps serving and is back to normal 12 to 14 seconds after the overload ends" src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-win-overload.svg">
</picture>


#### Scheduling microbenchmarks

rsloop 0.1.30 did not finish `call_soon_burst`, `timer_schedule_cancel` or `timer_fire`.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-win-sched-dark.svg">
  <img alt="Windows scheduling microbenchmarks as a share of the fastest loop per benchmark" src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-win-sched.svg">
</picture>

<!-- table:bench-win-table-sched -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-win-table-sched-dark.svg">
  <img alt="Scheduling microbenchmarks · Windows 11. task_fib: cadeloop 0.194, 2nd; winloop 0.186, 3rd; rsloop 0.196, 1st; asyncio 0.125. call_soon_chain: cadeloop 11.027, 1st; winloop 2.347, 3rd; rsloop 9.785, 2nd; asyncio 0.906. call_soon_burst: cadeloop 12.652, 1st; winloop 1.596, 2nd; rsloop hung; asyncio 1.170. timer_schedule_cancel: cadeloop 6.732, 1st; winloop 0.744; rsloop hung; asyncio 0.910, 2nd. timer_fire: cadeloop 4.619, 1st; winloop 2.016, 2nd; rsloop hung; asyncio 0.530. sleep0_chain: cadeloop 3.635, 1st; winloop 1.555, 3rd; rsloop 3.265, 2nd; asyncio 0.758. task_spawn: cadeloop 0.565, 2nd; winloop 0.497, 3rd; rsloop 0.567, 1st; asyncio 0.381. threadsafe_throughput: cadeloop 8.066, 1st; winloop 2.570, 3rd; rsloop 4.581, 2nd; asyncio 0.069. future_chain: cadeloop 2.725, 2nd; winloop 0.945, 3rd; rsloop 2.820, 1st; asyncio 0.405. gather_fanin: cadeloop 0.613, 1st; winloop 0.519, 3rd; rsloop 0.572, 2nd; asyncio 0.334. queue_pingpong: cadeloop 1.871, 1st; winloop 1.765, 3rd; rsloop 1.853, 2nd; asyncio 1.759. queue_pingpong_native: cadeloop 6.055, 1st; winloop 5.369, 3rd; rsloop 5.927, 2nd; asyncio 4.977." src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-win-table-sched.svg">
</picture>
<!-- /table -->


### Linux (epoll)

November 2026, 4-vCPU cloud VM (Xeon @ 2.10 GHz), Linux 6.18, CPython 3.11.18;
the load generator limited to two threads. Raw data:
[`bench/baselines/linux-2026-11`](bench/baselines/linux-2026-11/). A control
copy of cadeloop run under a second name differed by 1.4% typically, 5.5% at
worst: smaller differences are noise.

#### HTTP

`uvicorn[standard]` is httptools and websockets on uvloop; "uvicorn + uvloop" keeps h11, as on Windows.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-http-dark.svg">
  <img alt="Linux HTTP requests per second by workload, each bar with the confidence interval of its median: cadeloop serve() leads every workload; granian comes closest with a 1 ms await in the handler" src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-http.svg">
</picture>

<!-- table:bench-linux-table-http -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-table-http-dark.svg">
  <img alt="HTTP requests per second · Linux. plaintext: cadeloop serve() 142 K, 1st; uvicorn[standard] 31.4 K, 3rd; uvicorn + uvloop 7.92 K; uvicorn + asyncio 7.63 K; uvicorn + cadeloop 11.8 K; granian 48.8 K, 2nd; hypercorn 4.70 K. plaintext, 1 connection: cadeloop serve() 27.8 K, 1st; uvicorn[standard] 15.0 K, 2nd; uvicorn + uvloop 7.88 K, 3rd; uvicorn + asyncio 7.22 K, 3rd; uvicorn + cadeloop 6.86 K; granian 7.99 K, 3rd; hypercorn 4.11 K. JSON: cadeloop serve() 62.6 K, 1st; uvicorn[standard] 18.0 K, 3rd; uvicorn + uvloop 7.11 K; uvicorn + asyncio 6.73 K; uvicorn + cadeloop 9.98 K; granian 30.6 K, 2nd; hypercorn 4.21 K. 64 KiB body: cadeloop serve() 46.8 K, 1st; uvicorn[standard] 21.6 K, 3rd; uvicorn + uvloop 7.18 K; uvicorn + asyncio 6.77 K; uvicorn + cadeloop 8.32 K; granian 32.4 K, 2nd; hypercorn 4.27 K. 1 MiB stream (16 conns): cadeloop serve() 2.76 K, 1st; uvicorn[standard] 1.35 K, 3rd; uvicorn + uvloop 677; uvicorn + asyncio 666; uvicorn + cadeloop 1.20 K; granian 1.91 K, 2nd; hypercorn 471. 16 KiB upload: cadeloop serve() 69.5 K, 1st; uvicorn[standard] 22.1 K, 2nd; uvicorn + uvloop 6.78 K; uvicorn + asyncio 6.17 K; uvicorn + cadeloop 8.68 K; granian 18.1 K, 3rd; hypercorn 3.97 K. 1 ms await: cadeloop serve() 31.3 K, 1st; uvicorn[standard] 19.2 K, 3rd; uvicorn + uvloop 7.70 K; uvicorn + asyncio 6.96 K; uvicorn + cadeloop 11.1 K; granian 29.8 K, 2nd; hypercorn 4.50 K. conn per request (16): cadeloop serve() 20.2 K ≥, 1st; uvicorn[standard] 13.8 K, 2nd; uvicorn + uvloop 4.99 K; uvicorn + asyncio 5.14 K; uvicorn + cadeloop 6.50 K; granian 14.9 K, 2nd; hypercorn 2.78 K. pipelined ×16: cadeloop serve() 402 K, 1st; uvicorn[standard] 24.8 K, 3rd; uvicorn + uvloop 8.21 K; uvicorn + asyncio 7.25 K; uvicorn + cadeloop 11.8 K; granian 53.0 K, 2nd; hypercorn 5.31 K." src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-table-http.svg">
</picture>
<!-- /table -->

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-http-cpu-dark.svg">
  <img alt="Server CPU per request on Linux: cadeloop 6.9 µs on plaintext against 31.3 µs for granian and 31.5 µs for uvicorn[standard]" src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-http-cpu.svg">
</picture>

<!-- table:bench-linux-table-plaintext -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-table-plaintext-dark.svg">
  <img alt="Plaintext HTTP in detail · Linux. cadeloop serve(): req/s 142 K, 1st; p50 430 µs, 1st; p99 999 µs, 1st; p99.9 1.97 ms, 1st; CPU / request 6.9 µs, 1st; peak memory 25 MiB; threads 1. uvicorn[standard]: req/s 31.4 K, 3rd; p50 1.95 ms, 3rd; p99 4.13 ms, 3rd; p99.9 7.47 ms, 2nd; CPU / request 31.5 µs, 2nd; peak memory 25 MiB; threads 5. uvicorn + uvloop: req/s 7.92 K; p50 7.80 ms; p99 14.29 ms; p99.9 22.02 ms; CPU / request 124.9 µs; peak memory 23 MiB; threads 5. uvicorn + asyncio: req/s 7.63 K; p50 8.13 ms; p99 12.06 ms; p99.9 19.92 ms; CPU / request 129.9 µs; peak memory 21 MiB, 1st; threads 1. uvicorn + cadeloop: req/s 11.8 K; p50 5.24 ms; p99 8.26 ms; p99.9 11.40 ms; CPU / request 84.5 µs; peak memory 31 MiB; threads 1. granian: req/s 48.8 K, 2nd; p50 1.29 ms, 2nd; p99 2.82 ms, 2nd; p99.9 4.98 ms, 2nd; CPU / request 31.3 µs, 2nd; peak memory 21 MiB, 1st; threads 6. hypercorn: req/s 4.70 K; p50 13.24 ms; p99 22.02 ms; p99.9 31.72 ms; CPU / request 211.4 µs; peak memory 21 MiB, 1st; threads 1." src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-table-plaintext.svg">
</picture>
<!-- /table -->


#### A FastAPI app

[`bench/suite/fapp.py`](bench/suite/fapp.py): a JSON route through a pydantic model, the same route as a plain `def`, and `FileResponse` at 64 KiB and 1 MiB.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-app-dark.svg">
  <img alt="A FastAPI app on Linux, requests per second by route: cadeloop serve() leads the JSON route at 12.9 K against 8.3 K for granian and 8.0 K for uvicorn[standard]; cadeloop and granian tie on the worker-thread route; granian leads FileResponse at 64 KiB and 1 MiB" src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-app.svg">
</picture>

<!-- table:bench-linux-table-app -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-table-app-dark.svg">
  <img alt="A FastAPI app · Linux. JSON, async def: cadeloop serve() 12.9 K (8.06 ms), 1st; uvicorn[standard] 8.02 K (12.45 ms), 2nd; uvicorn + uvloop 4.92 K (20.71 ms); uvicorn + asyncio 4.67 K (21.50 ms); uvicorn + cadeloop 5.71 K (17.30 ms); granian 8.34 K (13.37 ms), 2nd; hypercorn 3.21 K (38.80 ms). JSON, def (worker thread): cadeloop serve() 2.26 K (48.76 ms), 1st; uvicorn[standard] 1.89 K (66.58 ms), 3rd; uvicorn + uvloop 1.61 K (73.40 ms); uvicorn + asyncio 1.41 K (78.64 ms); uvicorn + cadeloop 1.64 K (77.59 ms); granian 2.16 K (64.49 ms), 1st; hypercorn 1.29 K (89.13 ms). FileResponse, 64 KiB: cadeloop serve() 2.94 K (33.55 ms), 2nd; uvicorn[standard] 756 (118.49 ms), 3rd; uvicorn + uvloop 656 (134.22 ms); uvicorn + asyncio 564 (155.19 ms); uvicorn + cadeloop 697 (138.41 ms), 3rd; granian 3.50 K (46.14 ms), 1st; hypercorn 521 (178.26 ms). FileResponse, 1 MiB (16 conns): cadeloop serve() 1.17 K (23.59 ms), 2nd; uvicorn[standard] 258 (81.79 ms), 3rd; uvicorn + uvloop 229 (91.23 ms), 3rd; uvicorn + asyncio 196 (103.81 ms); uvicorn + cadeloop 242 (92.27 ms), 3rd; granian 1.51 K (20.45 ms), 1st; hypercorn 176 (116.39 ms)." src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-table-app.svg">
</picture>
<!-- /table -->


#### With the access log on

cadeloop with its [native log](#the-native-access-log); every other server with its own default access log.

<!-- table:bench-linux-table-log -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-table-log-dark.svg">
  <img alt="With the access log on · Linux. cadeloop serve(), native log: log off 142 K; log on 128 K (1.08 ms), 1st; kept 90%, 1st; CPU / request, log on 8.1 µs, 1st. cadeloop serve(), logging module: log off 142 K; log on 25.9 K (11.80 ms), 2nd; kept 18%; CPU / request, log on 42.1 µs, 2nd. uvicorn[standard]: log off 31.4 K; log on 13.3 K (7.14 ms); kept 42%; CPU / request, log on 75.2 µs, 3rd. uvicorn + uvloop: log off 7.92 K; log on 6.54 K (14.16 ms); kept 83%, 2nd; CPU / request, log on 152.4 µs. uvicorn + asyncio: log off 7.63 K; log on 6.25 K (15.20 ms); kept 82%, 3rd; CPU / request, log on 158.7 µs. uvicorn + cadeloop: log off 11.8 K; log on 8.19 K (11.67 ms); kept 69%; CPU / request, log on 121.7 µs. granian: log off 48.8 K; log on 14.3 K (7.47 ms), 3rd; kept 29%; CPU / request, log on 103.7 µs. hypercorn: log off 4.70 K; log on 2.84 K (37.22 ms); kept 60%; CPU / request, log on 350.9 µs." src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-table-log.svg">
</picture>
<!-- /table -->


#### Memory

Unique memory (USS). granian accepted only 648 of 5,000 connections with its defaults, so it has no figure at 5,000. Single runs.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-idle-mem-dark.svg">
  <img alt="Unique memory per idle keep-alive connection on Linux at 1,000 and 5,000 connections" src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-idle-mem.svg">
</picture>

<!-- table:bench-linux-table-idle -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-table-idle-dark.svg">
  <img alt="Idle keep-alive connections · Linux. cadeloop serve(): at rest 23 MiB, 3rd; holding 5,000 62 MiB, 3rd; per connection 6.5 KiB; after they close 34 MiB, 1st; fds / conn 1. uvicorn[standard]: at rest 24 MiB; holding 5,000 62 MiB, 3rd; per connection 6.2 KiB, 3rd; after they close 48 MiB, 2nd; fds / conn 1. uvicorn + uvloop: at rest 23 MiB, 3rd; holding 5,000 57 MiB, 2nd; per connection 5.6 KiB, 2nd; after they close 48 MiB, 2nd; fds / conn 1. uvicorn + asyncio: at rest 20 MiB, 1st; holding 5,000 54 MiB, 1st; per connection 5.5 KiB, 1st; after they close 54 MiB; fds / conn 1. uvicorn + cadeloop: at rest 28 MiB; holding 5,000 102 MiB; per connection 12.4 KiB; after they close 72 MiB; fds / conn 1. granian: at rest –; holding 5,000 –; per connection –; after they close –; fds / conn –. hypercorn: at rest 20 MiB, 1st; holding 5,000 89 MiB; per connection 11.2 KiB; after they close 89 MiB; fds / conn 1." src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-table-idle.svg">
</picture>
<!-- /table -->


#### WebSocket



<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-ws-dark.svg">
  <img alt="WebSocket echo messages per second on Linux, each bar with the confidence interval of its median: cadeloop leads four of the five workloads and is level with granian on 256 KiB messages" src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-ws.svg">
</picture>

<!-- table:bench-linux-table-ws -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-table-ws-dark.svg">
  <img alt="WebSocket echo · Linux. 64 B, 1 connection: cadeloop 29.2 K (75 µs), 1st; uvicorn[standard] 14.2 K (145 µs), 2nd; uvicorn + uvloop 12.0 K (150 µs), 3rd; uvicorn + asyncio 9.86 K (197 µs); granian 7.19 K (262 µs); hypercorn 9.06 K (199 µs). 64 B, 64 connections: cadeloop 146 K (942 µs), 1st; uvicorn[standard] 22.8 K (4.26 ms); uvicorn + uvloop 29.2 K (3.74 ms), 3rd; uvicorn + asyncio 18.2 K (5.51 ms); granian 55.6 K (2.49 ms), 2nd; hypercorn 18.1 K (5.70 ms). 16 KiB, 16 connections: cadeloop 71.6 K (500 µs), 1st; uvicorn[standard] 19.0 K (1.38 ms), 3rd; uvicorn + uvloop 16.8 K (2.13 ms); uvicorn + asyncio 12.3 K (2.46 ms); granian 32.4 K (1.16 ms), 2nd; hypercorn 11.2 K (2.62 ms). 256 KiB, 8 connections: cadeloop 5.26 K (2.52 ms), 1st; uvicorn[standard] 4.04 K (2.98 ms), 3rd; uvicorn + uvloop 1.75 K (10.09 ms); uvicorn + asyncio 1.62 K (7.73 ms); granian 5.87 K (2.82 ms), 1st; hypercorn 1.35 K (8.91 ms). 1 KiB stream, 32 in flight ×16: cadeloop 456 K (3.18 ms), 1st; uvicorn[standard] 51.5 K (16.52 ms), 2nd; uvicorn + uvloop 38.8 K (28.31 ms), 3rd; uvicorn + asyncio 37.4 K (28.05 ms), 3rd; granian 41.1 K (19.14 ms), 3rd; hypercorn 28.3 K (30.15 ms)." src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-table-ws.svg">
</picture>
<!-- /table -->


#### TLS

cadeloop here is OpenSSL through Python's `ssl` module, measured before [rustls](#https) (now used for certificate files: +51% on ECDSA handshakes, +53% on keep-alive in [ADR-51](docs/decisions.md)); granian is rustls.

<!-- table:bench-linux-table-tls -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-table-tls-dark.svg">
  <img alt="TLS · Linux. plaintext, 64 keep-alive conns: cadeloop 78.9 K (1.65 ms), 1st; uvicorn[standard] 20.8 K (5.44 ms), 3rd; uvicorn + uvloop 7.17 K (13.37 ms); uvicorn + asyncio 6.31 K (14.42 ms); granian 51.2 K (2.69 ms), 2nd. new connection per request, ECDSA key: cadeloop 2.58 K (4.33 ms), 2nd; uvicorn[standard] 1.50 K (4.39 ms), 3rd; uvicorn + uvloop 1.24 K (4.39 ms); uvicorn + asyncio 1.31 K (8.52 ms); granian 4.26 K (4.39 ms), 1st. new connection per request, RSA key: cadeloop 1.33 K (7.08 ms), 1st; uvicorn[standard] 973 (5.05 ms), 3rd; uvicorn + uvloop 836 (4.78 ms); uvicorn + asyncio 841 (11.53 ms); granian 1.20 K (15.99 ms), 2nd." src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-table-tls.svg">
</picture>
<!-- /table -->


#### TLS on the loop's own connections

TLS echo over `create_server(ssl=...)`. "native" is the Rust port of sslproto, [now the default](#native-tls-for-your-own-connections).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-tlsecho-dark.svg">
  <img alt="TLS echo messages per second on Linux, each bar with the confidence interval of its median: cadeloop with native TLS leads at 1 KiB with 109 K and shares the lead with uvloop at 16 KiB; cadeloop's default TLS is level with uvloop and rsloop at 1 KiB and behind them at 16 KiB; asyncio is last" src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-tlsecho.svg">
</picture>

<!-- table:bench-linux-table-tlsecho -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-table-tlsecho-dark.svg">
  <img alt="TLS echo, the loop alone · Linux. 1 KiB, 64 connections: cadeloop, stdlib TLS 67.6 K (1.88 ms), 2nd; cadeloop, native TLS 109 K (1.31 ms), 1st; uvloop 80.9 K (1.98 ms), 2nd; rsloop 69.8 K (3.54 ms), 2nd; asyncio 31.9 K (3.38 ms). 16 KiB, 16 connections: cadeloop, stdlib TLS 36.8 K (778 µs); cadeloop, native TLS 49.0 K (696 µs), 1st; uvloop 48.3 K (950 µs), 1st; rsloop 40.6 K (1.62 ms), 2nd; asyncio 29.4 K (1.41 ms)." src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-table-tlsecho.svg">
</picture>
<!-- /table -->


#### Timers and wake-ups



<!-- table:bench-linux-table-timers -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-table-timers-dark.svg">
  <img alt="Timers and wake-ups · Linux. cadeloop: sleep(1 ms) +0.16 / 0.28 ms, 2nd; sleep(5 ms) +0.33 / 0.52 ms; sleep(10 ms) +0.33 / 0.51 ms; cross-thread wake-up 105 / 232 µs. uvloop: sleep(1 ms) +0.16 / 0.33 ms, 2nd; sleep(5 ms) +0.21 / 0.40 ms, 2nd; sleep(10 ms) +0.24 / 0.41 ms, 3rd; cross-thread wake-up 119 / 240 µs. rloop: sleep(1 ms) +0.15 / 0.32 ms, 1st; sleep(5 ms) +0.20 / 0.33 ms, 2nd; sleep(10 ms) +0.21 / 0.37 ms, 2nd; cross-thread wake-up 100 / 226 µs. rsloop: sleep(1 ms) +0.11 / 0.27 ms, 1st; sleep(5 ms) +0.15 / 0.28 ms, 1st; sleep(10 ms) +0.19 / 0.28 ms, 1st; cross-thread wake-up 108 / 239 µs. asyncio: sleep(1 ms) +0.18 / 0.37 ms; sleep(5 ms) +0.23 / 0.39 ms; sleep(10 ms) +0.26 / 0.39 ms, 3rd; cross-thread wake-up 144 / 281 µs." src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-table-timers.svg">
</picture>
<!-- /table -->


#### TCP echo: the loop alone

Large (64 KiB) messages are the Linux backend's weakest spot.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-echo-dark.svg">
  <img alt="TCP echo messages per second on Linux on cadeloop, uvloop, rloop, rsloop and asyncio" src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-echo.svg">
</picture>

<!-- table:bench-linux-table-echo -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-table-echo-dark.svg">
  <img alt="TCP echo, the loop alone · Linux. 1 KiB, 1 connection: cadeloop 34.9 K (63 µs), 1st; uvloop 23.9 K (82 µs), 2nd; rloop 24.1 K (81 µs), 2nd; rsloop 24.1 K (81 µs), 2nd; asyncio 21.3 K (90 µs). 1 KiB, 64 connections: cadeloop 197 K (762 µs); uvloop 193 K (786 µs); rloop 197 K (721 µs); rsloop 191 K (705 µs); asyncio 154 K (958 µs). 1 KiB, 16 in flight ×64: cadeloop 493 K ≥ (9.04 ms); uvloop 503 K ≥ (10.49 ms); rloop 507 K ≥ (11.01 ms); rsloop 529 K ≥ (8.91 ms); asyncio 566 K ≥ (7.80 ms). 64 KiB, 8 connections: cadeloop 40.3 K (401 µs); uvloop 44.6 K (377 µs), 2nd; rloop 47.5 K (324 µs), 1st; rsloop 39.3 K (373 µs); asyncio 43.8 K (406 µs), 2nd." src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-table-echo.svg">
</picture>
<!-- /table -->


#### Overload and recovery

The same test as on Windows, one run per server.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-overload-dark.svg">
  <img alt="p99 latency per second on Linux through 10 seconds at 150 percent of each server's capacity: no server fails a request; uvicorn on asyncio, granian, uvicorn on uvloop and uvicorn on cadeloop are back to normal 8, 10, 11 and 13 seconds after the overload; cadeloop serve() and uvicorn[standard] are still working off their backlog when the test ends" src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-overload.svg">
</picture>


#### Scheduling microbenchmarks



<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-sched-dark.svg">
  <img alt="Linux scheduling microbenchmarks as a share of the fastest loop per benchmark" src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-sched.svg">
</picture>

<!-- table:bench-linux-table-sched -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-table-sched-dark.svg">
  <img alt="Scheduling microbenchmarks · Linux. task_fib: cadeloop 0.093; uvloop 0.079; rloop 0.085; rsloop 0.090; asyncio 0.063. call_soon_chain: cadeloop 6.999, 1st; uvloop 1.986; rloop 4.620, 1st; rsloop 2.874, 3rd; asyncio 0.593. call_soon_burst: cadeloop 5.957, 1st; uvloop 1.116, 3rd; rloop 3.009, 2nd; rsloop 1.120, 3rd; asyncio 0.802. timer_schedule_cancel: cadeloop 4.221, 1st; uvloop 0.500; rloop 2.138, 2nd; rsloop 1.098, 3rd; asyncio 0.547. timer_fire: cadeloop 2.591, 1st; uvloop 1.282, 2nd; rloop 1.646, 2nd; rsloop 1.370, 2nd; asyncio 0.338. sleep0_chain: cadeloop 2.043, 1st; uvloop 1.102, 3rd; rloop 1.990, 1st; rsloop 1.431, 2nd; asyncio 0.432. task_spawn: cadeloop 0.310; uvloop 0.311; rloop 0.285; rsloop 0.305; asyncio 0.225. threadsafe_throughput: cadeloop 4.014, 1st; uvloop 2.034; rloop 4.743, 1st; rsloop 3.589, 2nd; asyncio 0.076. future_chain: cadeloop 1.602, 1st; uvloop 0.703, 3rd; rloop 1.250, 2nd; rsloop 0.888, 3rd; asyncio 0.242. gather_fanin: cadeloop 0.336; uvloop 0.312; rloop 0.296; rsloop 0.287; asyncio 0.195. queue_pingpong: cadeloop 1.412; uvloop 1.355; rloop 1.374; rsloop 1.306; asyncio 1.270. queue_pingpong_native: cadeloop 3.452; uvloop 3.245; rloop 3.375; rsloop 3.100; asyncio 2.681." src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/assets/bench-linux-table-sched.svg">
</picture>
<!-- /table -->


## Event loop mode: reference

### Turning it on

```python
cadeloop.install()                       # every later asyncio.run()/new_event_loop() in the process
cadeloop.run(main())                     # one coroutine on a fresh loop; changes nothing else
asyncio.Runner(loop_factory=lambda: cadeloop.Loop(spin_us=200))   # a tuned loop, standard runner
loop = cadeloop.new_event_loop()         # a loop you manage
asyncio.set_event_loop_policy(cadeloop.EventLoopPolicy())         # for frameworks that take a policy
```

### `Loop()` arguments

All keyword-only. The server has its own names for some of these
([both modes](#settings-in-both-modes)).

| argument | default | meaning |
|---|---|---|
| `backend` | `None` | `"auto"`, `"iocp"`, `"rio"` or `"epoll"`. `None` reads `CADELOOP_BACKEND`, else `"auto"` (IOCP on Windows, epoll on Linux). `"rio"` is experimental and never auto-selected. |
| `spin_us` | `20` | Microseconds to keep checking for work before sleeping. `0`: never. |
| `adaptive_spin` | `True` | Spin only while spins catch work ([how](docs/learn/3-inside-cadeloop.md#spin-then-park)). |
| `high_water`, `low_water` | `65536`, `16384` | Transport write queue bytes at which `pause_writing()`/`resume_writing()` fire. |
| `accept_pool` | `64` | Accepts kept ready per listener; raise it if `stats()["accept_starved"]` climbs. |
| `dns_cache`, `dns_cache_ttl` | `False`, `5.0` | Cache `getaddrinfo()` answers for this many seconds (record TTLs ignored). |
| `resolver_threads` | `0` | `N` > 0: lookups on their own threads, identical ones shared ([name lookups](#name-lookups)). |
| `native_tls` | `None` | Rust TLS state machine for the loop's own TLS ([below](#native-tls-for-your-own-connections)). `None`: on unless `CADELOOP_NATIVE_TLS=0`. |
| `tfo` | `False` | TCP Fast Open on listeners. |
| `loopback_fast_path` | `True` | Windows `SIO_LOOPBACK_FAST_PATH`. |
| `rio_cq_size`, `rio_rq_recv`, `rio_rq_send` | `65536`, `32`, `32` | Experimental RIO queue sizes (Windows). |

### Native TLS for your own connections

TLS on connections your code opens or accepts (`create_connection(ssl=...)`,
`create_server(ssl=...)`, `start_tls()`, so aiohttp, `wss://` clients and
database drivers) runs through a Rust port of asyncio's `sslproto`. OpenSSL
still does the cryptography, through your `ssl.SSLContext`.

| one worker, 64 connections, Linux | asyncio's `sslproto` | native (default) | uvloop |
|---|---:|---:|---:|
| TLS echo, 1 KiB | 76 K msg/s | 111 K msg/s | 83 K msg/s |
| TLS echo, 16 KiB | 30 K msg/s | 37 K msg/s | 46 K msg/s |
| memory, 2,000 TLS connections | 540 MiB | 83 MiB | 57 MiB |

`native_tls=False` (or `CADELOOP_NATIVE_TLS=0`) selects `sslproto`; CI runs
every test on both. Two deliberate differences from CPython 3.11–3.13: a
`BufferedProtocol` with a `bytearray` buffer gets correct data, and `close()`
works when the peer closed while reading was paused (both paths).

### Pipes on Windows

Windows has no readiness signal for pipes. cadeloop waits on one with a
zero-byte read instead (ADR-52), so pipes work where asyncio's Windows
loops take sockets only.

| | pipes |
|---|---|
| `add_reader` | overlapped, plain (`os.pipe()`, `subprocess`) and non-blocking pipes, as C runtime descriptors or HANDLEs |
| `add_writer` | `NotImplementedError`: nothing signals that a pipe has room. Use `connect_write_pipe()` |
| `connect_read_pipe` / `connect_write_pipe` | overlapped pipes through the completion port; plain pipes by readiness (read) and a writer thread (write) |

A non-blocking pipe (`os.set_blocking(fd, False)`) cannot wait, so its
watch polls it, at most 16 ms apart.

### `loop.stats()`

A dict of counters, cheap to read; `--stats-endpoint` serves it as JSON.

| key | meaning |
|---|---|
| `backend` | `"iocp"`, `"rio"` or `"epoll-dev"` |
| `ticks`, `polls`, `polls_elided` | loop iterations; I/O polls; polls skipped with no I/O in flight |
| `completions`, `callbacks_dispatched`, `timers_fired` | totals |
| `xthread_items` | callbacks/timers handed over by other threads |
| `spins`, `spin_hits` | waits that began with a spin; spins that caught work |
| `precise_parks` | waits ended by a high-resolution timer (Windows) |
| `ready_len`, `timers_len` | queued now |
| `connections`, `listeners`, `connections_accepted` | |
| `bytes_received`, `bytes_sent`, `sends_posted` | `bytes_sent / sends_posted` shows write batching |
| `buffers_in_use`, `buffer_bytes_in_use`, `buffer_bytes_held` | receive buffers; memory held by the pool |
| `accept_starved`, `accept_ops` | listener ran out of ready accepts; accepts waiting in the kernel |
| `pipeline_pauses` | reads paused for too many pipelined requests |
| `ops_by_target` | kernel operations in flight by kind; a stuck server shows here first |
| `foreign_completions` | Windows: completions for other processes' I/O on shared handles, dropped |
| `dns_lookups`, `dns_coalesced`, `dns_cache_hits` | |
| `access_log_*` | [native access log](#the-native-access-log) counters, while it is open |
| `stale_buffer_ids`, `unreaped_ops` | leak checks; always 0 |

## Server mode: reference

### Starting it

```bash
cadeloop main:app --port 8000 --workers 4
```

```python
cadeloop.serve("main:app", "0.0.0.0", 8000, workers=4)
cadeloop.serve("main:app", "0.0.0.0", 8000, **vars(cadeloop.Config.from_env()))
```

`serve(app, host="127.0.0.1", port=8000, *, workers=1, backend="auto", ssl=None,
latency_mode="balanced", access_log=False, access_log_tap=None, **settings)`
blocks until `SIGINT`/`SIGTERM` or `loop.stop()`. `app` is an ASGI 3 app or a
`"module:attribute"` string; `ssl` is an `ssl.SSLContext` of your own (for
certificate files, use [`ssl_certfile`](#https)). Any [setting](#settings) can
be passed by name.

### Settings

Each is a `serve()`/`Config()` keyword, a CLI flag (`max_body` →
`--max-body`) and an environment variable for `Config.from_env()`
(`CADELOOP_MAX_BODY`). Checked at startup, before anything binds.

**Performance**

| setting | default | meaning |
|---|---|---|
| `latency_mode` | `"balanced"` | Preset for the next three: `throughput`, `balanced`, `spin` ([choosing](#choosing-a-latency-mode)). |
| `spin_us` | preset | Spin window, µs. |
| `adaptive_spin` | preset | Spin only while it pays. |
| `immediate_flush` | preset | Send each response at once instead of batching per tick. |
| `backend` | `"auto"` | As in loop mode; `"rio"` also needs `CADELOOP_ALLOW_EXPERIMENTAL_RIO=1`. |
| `eager_tasks` | `True` | Start each handler inside the tick that parsed its request. |
| `gc_mode`, `warmup` | `"freeze"`, `1000` | [Garbage collection](#garbage-collection). |
| `gc_threshold` | `None` | Young-generation threshold for `gc.set_threshold()`; `None` leaves Python's (700 on 3.11, 2000 on 3.13) alone. |

**Requests and connections**

| setting | default | meaning |
|---|---|---|
| `max_body` | `16777216` | Largest body (bodies are buffered whole); `413` past it. `None`: unlimited. |
| `max_header_bytes`, `max_headers`, `max_url` | `65536`, `100`, `8192` | Request head limits (`431`). |
| `request_line_timeout` | `5.0` | Seconds to send a complete head; `0` disables. |
| `keepalive_idle` | `75.0` | Idle keep-alive seconds; `0` keeps connections until the client closes. |
| `write_high_water`, `write_low_water` | `65536`, `16384` | `send()` waits above the high mark until below the low. |
| `accept_pool`, `tfo` | `64`, `False` | As in loop mode. |
| `ws_compression` | `False` | [permessage-deflate](#websockets). |
| `ws_ping_interval`, `ws_ping_timeout` | `20.0`, `20.0` | Ping a WebSocket peer silent for this long; fail the connection (1011) if nothing arrives within the timeout. `None` or `0` disables either. |

**TLS**

| setting | default | meaning |
|---|---|---|
| `ssl_certfile`, `ssl_keyfile` | `None` | PEM certificate chain and key: serve HTTPS ([HTTPS](#https)). The key may be in the certificate file. |
| `ssl_ca_certs`, `ssl_cert_reqs` | `None`, `0` | Verify client certificates against these CAs: `1` optional, `2` required. |
| `ssl_keyfile_password` | `None` | Encrypted key (OpenSSL backend only). |
| `tls_backend` | `"rustls"` | `"openssl"`: build an `SSLContext` from the same files instead. |
| `native_tls` | `True` | [Native TLS](#native-tls-for-your-own-connections) for connections your app opens. |

**Workers, shutdown, logging, DNS**

| setting | default | meaning |
|---|---|---|
| `workers` | `1` (`0` in `Config`) | Processes; `0`: one per CPU allowed by affinity and cgroup quota. |
| `grace` | `10.0` | Shutdown budget for requests in flight, lifespan shutdown and cleanup. |
| `pin` | `False` | Pin each worker's loop thread to a CPU (no gain measured on loopback). |
| `access_log` | `False` | One line per request to the `cadeloop.access` logger (configure logging at INFO). Slow: see below. |
| `access_log_file`, `access_log_format`, `access_log_tap` | `None`, `"text"`, `None` | [The native access log](#the-native-access-log). |
| `stats_endpoint` | `None` | Port on `127.0.0.1` serving `loop.stats()` as JSON. |
| `dns_cache`, `dns_cache_ttl`, `resolver_threads` | `True`, `5.0`, `16` | [Name lookups](#name-lookups). |
| `loopback_fast_path`, `rio_*` | | Windows only, as in loop mode. |

### HTTPS

```bash
cadeloop main:app --port 8443 --ssl-certfile cert.pem --ssl-keyfile key.pem
```

```python
cadeloop.serve("main:app", "0.0.0.0", 8443, ssl_certfile="cert.pem", ssl_keyfile="key.pem")
```

With certificate files, cadeloop terminates TLS with **rustls** (TLS 1.2 and
1.3, ALPN `http/1.1`), entirely in Rust; this works with any worker count on
both platforms. Compared with OpenSSL through Python's `ssl` module, on one
Linux worker: +53% requests/s on keep-alive and +51% with a full ECDSA
handshake per request ([ADR-51](docs/decisions.md)).
`tls_backend="openssl"` uses OpenSSL with the same files (needed for an
encrypted key). An `ssl.SSLContext` of your own still works, always on OpenSSL,
with `workers > 1` only where workers fork (Linux):

```python
ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
ctx.load_cert_chain("cert.pem", "key.pem")
cadeloop.serve("main:app", "0.0.0.0", 8443, ssl=ctx)   # its ALPN is set to http/1.1
```

### The native access log

`access_log=True` costs a Python logging call per request: 136 K → 26 K
requests/s on plaintext. `access_log_file` formats and writes the log in Rust
on its own thread instead (128 K requests/s):

```python
cadeloop.serve(app, access_log_file="access.log")                    # text
cadeloop.serve(app, access_log_file="-", access_log_format="json")   # stdout
```

```text
2026-11-27T15:38:01.123Z 127.0.0.1:41692 "GET /items?page=2" 200 0.42ms
{"ts":"2026-11-27T15:38:01.123Z","client":"127.0.0.1:41692","method":"GET","target":"/items?page=2","status":200,"duration_ms":0.42}
```

- UTC times; non-printable target bytes are escaped, so a request cannot
  forge a line. Workers can share one file.
- Rotation (rename, delete, or rename-and-recreate) is followed within a
  second.
- If the writer falls 8 MiB behind, records are dropped, counted
  (`access_log_dropped` in `stats()`), and the count is written into the log.
  Shutdown flushes within 2 s and warns if anything was lost.
- `access_log_tap=callable` receives each tick's finished requests as a list
  of `(client, method, target, status, duration_ms)`, on the loop thread.
  Keep it short. With `workers > 1` on Windows, pass it as `"module:callable"`.

### The `cadeloop` command

```bash
cadeloop APP [--app-dir DIR] [--host H] [--port|-p P] [--workers|-w N] [--SETTING VALUE ...]
```

Every [setting](#settings) is a flag (`--max-body 1048576`, `--keepalive-idle 30`);
on/off settings take `--SETTING`/`--no-SETTING`; `--spin-us`, `--max-body` and
`--stats-endpoint` accept `none`.

```bash
cadeloop main:app --latency-mode spin --max-body none --stats-endpoint 9001
cadeloop main:app -w 0 --latency-mode throughput --keepalive-idle 15
```

| environment variable | effect |
|---|---|
| `CADELOOP_<SETTING>` | Read by `Config.from_env()`: `CADELOOP_WORKERS=8`, `CADELOOP_MAX_BODY=none`. |
| `CADELOOP_BACKEND` | Default backend for `Loop()`. |
| `CADELOOP_NATIVE_TLS=0` | asyncio's `sslproto` instead of native TLS, for every loop. |
| `CADELOOP_ALLOW_EXPERIMENTAL_RIO=1` | Lets the server use `backend="rio"`. |
| `PYTHONASYNCIODEBUG` | asyncio debug mode. |

### Sending files

Starlette's and FastAPI's `FileResponse`/`StaticFiles` hand the server a path
(the ASGI *path send* extension) and cadeloop sends the file; no app change.

| `FileResponse`, one worker, Linux | read by the framework | sent by cadeloop |
|---|---:|---:|
| 16 KiB | 1,240 req/s | 4,540 req/s |
| 64 KiB | 1,040 req/s | 3,950 req/s |
| 1 MiB | 285 req/s | 1,180 req/s |
| 10 MiB | 37 req/s | 183 req/s |

Files over 256 KiB are read on a small thread pool, so a slow disk stalls no
one else. Range requests are left to the framework. Without a framework:
`await send({"type": "http.response.pathsend", "path": path})` after the
response start.

### WebSockets

`websocket` scopes work as in any ASGI server. `ws_compression=True` accepts
`permessage-deflate` (no context takeover, so no per-connection memory) and
compresses 1 KiB–1 MiB messages when that makes them smaller:

| JSON, echoed | extra server CPU per message | bytes each way |
|---|---:|---:|
| 1 KiB | 2.5 µs | 175 instead of 937 |
| 8 KiB | 30 µs | 892 instead of 7,742 |
| 64 KiB | 265 µs | 7,114 instead of 64,280 |

The CPU is spent on the loop thread: worth it on slow or metered networks,
not on fast ones, and never for already-compressed payloads.

### Lifespan, workers and shutdown

- **Lifespan** is detected and run once per worker: startup before it
  accepts, shutdown after its last request.
- **Workers on Linux** are forked from a supervisor that imported the app
  once, and share the port with `SO_REUSEPORT`. `sysctl
  net.ipv4.tcp_migrate_req=1` keeps a dying worker's queued connections
  from being reset.
- **Workers on Windows** are spawned; the supervisor accepts and hands each
  connection to a worker. Crashing workers are restarted (five quick
  failures in a row stop the pool), and workers exit if the supervisor dies.
- **Shutdown** (`SIGTERM`, Ctrl-C) stops accepting, lets requests finish for
  up to `grace` seconds, then runs lifespan shutdown. A second Ctrl-C forces
  it; a second `SIGTERM` does not.

## Settings in both modes

| controls | `Loop(...)` | server setting | flag |
|---|---|---|---|
| I/O backend | `backend` | `backend` | `--backend` |
| spin window | `spin_us` (20) | `spin_us` / `latency_mode` | `--spin-us`, `--latency-mode` |
| adaptive spinning | `adaptive_spin` | `adaptive_spin` / `latency_mode` | `--adaptive-spin` |
| write backpressure | `high_water`, `low_water` | `write_high_water`, `write_low_water` | `--write-high-water`, `--write-low-water` |
| ready accepts | `accept_pool` | `accept_pool` | `--accept-pool` |
| DNS cache | `dns_cache` (off) | `dns_cache` (on) | `--dns-cache` |
| resolver threads | `resolver_threads` (0) | `resolver_threads` (16) | `--resolver-threads` |
| TCP Fast Open | `tfo` | `tfo` | `--tfo` |
| native TLS for the app's connections | `native_tls` (on) | `native_tls` (on) | `--native-tls` |

## Recipes

### Choosing a latency mode

| mode | spin | adaptive | responses | for |
|---|---:|---|---|---|
| `throughput` | 0 | — | batched per tick | most requests per CPU, near-zero idle CPU |
| `balanced` (default) | ≤ 20 µs | yes | batched per tick | most services |
| `spin` | 200 µs | no | sent at once | latency-critical services on dedicated cores |

Adaptive spinning cut CPU per message 19–38% at 50 µs–5 ms gaps without
losing latency on back-to-back traffic ([measurements](docs/ops.md#latency-modes-r-060)).
`spin_hits` / `spins` in `stats()` shows whether spinning pays on your traffic.
Parts can be mixed: `--spin-us 200 --no-adaptive-spin --no-immediate-flush`.

### Garbage collection

| `gc_mode` | does | choose when |
|---|---|---|
| `"freeze"` (default) | `gc.freeze()` after startup and after `warmup` requests | almost always |
| `"refreeze"` | also after any full collection over 10 ms | the app builds large long-lived state after startup |
| `"default"` | leaves the collector alone | you manage it yourself |
| `"disable"` | collector off | short-lived workers, or no reference cycles |

FastAPI, one worker, Linux, fixed request rate:

| workload | `gc_mode` | median | p99 | time in GC |
|---|---|---:|---:|---:|
| pydantic JSON response, 5,000 req/s | any | 0.7 ms | 2.3–2.7 ms | 0.0% |
| handler builds 5,000 records, 100 req/s | `default` | 11.0 ms | 38.8 ms | 26.5% |
| | `freeze` | 6.8 ms | 11.0 ms | 5.3% |
| same, 400 K objects built at import | `default` | 537 ms | 2,449 ms | 56% |
| | `freeze` | 6.7 ms | 9.8 ms | 5.2% |
| same, 400 K objects built after startup | `freeze` | 115 ms | 331 ms | 49% |
| | `refreeze` | 7.1 ms | 26.5 ms | 5.9% |
| same, plus 200 objects replaced per request | `freeze` | 1,611 ms | 4,698 ms | 57% |
| | `refreeze` | 7.4 ms | 21.2 ms | 13.9% |

`gc_threshold` raises the number of allocations between young collections.
Where a handler builds thousands of objects per request and the process
also holds a large heap built after startup, `gc_threshold=10000` with
`freeze` took the time in the collector from 50% to 0% and the p99 from
33 ms to 1.1 ms; the price is that cyclic garbage waits longer to be
collected. The thresholds in force are under `gc.thresholds` in the stats
endpoint.

`refreeze` is not the default because a frozen object that later becomes
cyclic garbage is never freed. Collector timings are under `gc` in the stats
endpoint; full collections over 50 ms are logged.

### Name lookups

A server gives `getaddrinfo()` its own threads (`resolver_threads`, up to 16)
and shares concurrent lookups of the same name, so lookups never queue behind
your blocking calls in the default executor. Answers are still the OS
resolver's.

| situation | default executor | resolver threads |
|---|---:|---:|
| one lookup behind 64 queued 200 ms blocking calls | 1,591 ms | 0.5 ms |
| 200 requests, same name, 20 ms resolver | 512 ms, 200 lookups | 22 ms, 1 lookup |

`resolver_threads=0` returns lookups to the default executor (and to your own,
if you set one).

### Large uploads

Bodies are buffered whole, so `max_body` × concurrent uploads is the memory to
plan for:

```python
cadeloop.serve("main:app", "0.0.0.0", 8000,
               max_body=200 * 1024 * 1024, request_line_timeout=60.0, keepalive_idle=120.0)
```

### A public listener

```python
cadeloop.serve("main:app", "0.0.0.0", 8000,
               max_body=2 * 1024 * 1024, max_header_bytes=16 * 1024, max_headers=50,
               max_url=2048, request_line_timeout=3.0, keepalive_idle=15.0,
               access_log_file="access.log")
```

Behind an orchestrator, give its stop timeout (`terminationGracePeriodSeconds`,
`TimeoutStopSec`) a few seconds more than `--grace`. To watch a live server:
`--stats-endpoint 9001`, then `curl -s localhost:9001`
([which counters matter](docs/learn/6-measuring.md#reading-loopstats)). In a
library or test, `cadeloop.run(coro)` changes nothing else in the process.

## How it works

Everything below your code is Rust, except a thin Python layer providing the
asyncio API. [The illustrated tour](docs/learn/README.md) explains it from the
basics; [architecture](docs/architecture.md) and [decisions](docs/decisions.md)
have the details.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/learn/img/layers-dark.svg">
  <img alt="cadeloop's layers from top to bottom: your code; cadeloop's Python layer; the Rust bindings and HTTP engine; the Rust reactor; the Rust backends (IOCP, epoll, RIO); the operating system. The GIL is held everywhere except while the backend waits for I/O." src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/learn/img/layers.svg">
</picture>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/learn/img/request-path-dark.svg">
  <img alt="Six steps per request. uvicorn: read bytes, parse HTTP, build scope, your app, encode reply, write, with four of the six in Python. cadeloop serve(): only your app runs in Python; receiving, parsing, building the scope, encoding and writing are Rust." src="https://raw.githubusercontent.com/cadezawacki/cadeloop/main/docs/learn/img/request-path.svg">
</picture>

## Development

```bash
cargo test --workspace
cargo build -p cadeloop-pyshim --release
cp target/release/lib_core.so python/cadeloop/_core.so        # Linux, in place
pip install pytest pytest-timeout uvicorn aiohttp trustme starlette fastapi
PYTHONPATH=python pytest tests/unit tests/conformance
python tests/conformance/run_cpython_suite.py                 # CPython's asyncio tests
pip install maturin && maturin build --release                # a wheel
```

`crates/core` reactor and backends · `crates/pyshim` bindings and HTTP engine ·
`python/cadeloop` · `tests/` · `bench/` · `docs/`. Releases: [docs/ops.md](docs/ops.md).

## License

MIT ([LICENSE](LICENSE)). No GPL dependencies (`cargo deny`).
