"""Regressions for the v1.1.9 HTTP/WebSocket audit (H1-H8).

Each test failed on the engine before its fix. The server runs on its own
loop thread (``EngineServer``); clients are blocking sockets on the test
thread.
"""

import asyncio
import contextvars
import gc
import socket
import sys
import time
import weakref

import cadeloop
import pytest
from cadeloop import __main__ as cli
from cadeloop.config import Config

sys.path.insert(0, __import__("os").path.dirname(__file__))
from test_http_audit import (  # noqa: E402
    EngineServer,
    Reader,
    connect,
    read_until_close,
    ws_client_frame,
    ws_handshake,
)


def wait_for(cond, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if cond():
            return True
        time.sleep(0.02)
    return cond()


async def ok_app(scope, receive, send):
    if scope["type"] != "http":
        return
    msg = await receive()
    body = msg.get("body", b"")
    await send({"type": "http.response.start", "status": 200,
                "headers": [(b"content-length", str(len(body)).encode())]})
    await send({"type": "http.response.body", "body": body})


# --------------------------------------------------------------------- #
# H1: the eager AppTask is visible to the cycle collector                 #
# --------------------------------------------------------------------- #

def test_h1_eager_task_in_a_context_cycle_is_collected():
    """task -> its context -> a contextvar value -> the task: asyncio.Task
    reports all of it to the collector. AppTask reported nothing, so every
    request that kept its task in request state leaked task, coroutine and
    context for good."""
    cv = contextvars.ContextVar("request_state")
    refs = []
    tracked = []

    class State:
        def __init__(self, task):
            self.task = task

    async def app(scope, receive, send):
        task = asyncio.current_task()
        refs.append(weakref.ref(task))
        tracked.append(gc.is_tracked(task))
        cv.set(State(task))
        if scope["path"] == "/suspend":
            await asyncio.sleep(0)
        await receive()
        await send({"type": "http.response.start", "status": 200, "headers": [(b"content-length", b"2")]})
        await send({"type": "http.response.body", "body": b"ok"})

    loop = cadeloop.new_event_loop()
    try:
        lid, bound, _ = loop._core.http_listen("127.0.0.1", 0, app, loop, eager=True)

        async def client(path, n):
            r, w = await asyncio.open_connection("127.0.0.1", bound[1])
            for _ in range(n):
                w.write(f"GET {path} HTTP/1.1\r\nHost: h\r\n\r\n".encode())
                await r.readuntil(b"\r\n\r\n")
                await r.readexactly(2)
            w.close()

        for path in ("/plain", "/suspend"):
            refs.clear()
            loop.run_until_complete(client(path, 200))
            loop.run_until_complete(asyncio.sleep(0.1))
            assert refs and all(tracked), "the task must be tracked by the collector"
            gc.collect()
            alive = sum(1 for r in refs if r() is not None)
            assert alive == 0, f"{path}: {alive} of {len(refs)} tasks survived gc.collect()"
        loop._core.listener_close(lid)
    finally:
        loop.close()


# --------------------------------------------------------------------- #
# H2: a request body has a phase of its own                               #
# --------------------------------------------------------------------- #

def _upload(port, total, chunk, interval):
    s = connect(port)
    s.sendall(b"POST /up HTTP/1.1\r\nHost: h\r\nContent-Length: %d\r\n\r\n" % total)
    sent = 0
    try:
        while sent < total:
            n = min(chunk, total - sent)
            s.sendall(b"a" * n)
            sent += n
            time.sleep(interval)
    except OSError:
        pass
    out, how = read_until_close(s, 3.0)
    s.close()
    return sent, out, how


def test_h2_steady_upload_outlasting_keepalive_idle_is_served():
    """10 KiB/s for 2.5 s against keepalive_idle=1: the idle sweep reset
    it mid-body, silently."""
    with EngineServer(ok_app, sweep_interval=0.1, request_line_timeout=1.0, keepalive_idle=1.0) as srv:
        sent, out, _ = _upload(srv.port, 25 * 1024, 1024, 0.1)
    assert sent == 25 * 1024
    assert out.startswith(b"HTTP/1.1 200 "), out[:80]
    assert out.endswith(b"a" * 64)


def test_h2_body_drip_is_answered_408():
    """A drip far under the rate floor still times out -- with a 408, as a
    head that times out does, not a silent close."""
    with EngineServer(ok_app, sweep_interval=0.1, request_line_timeout=1.0, keepalive_idle=1.0) as srv:
        t0 = time.monotonic()
        sent, out, _ = _upload(srv.port, 40, 1, 0.1)
        assert out.startswith(b"HTTP/1.1 408 "), out[:80]
        assert time.monotonic() - t0 < 6.0


def test_h2_stalled_body_behind_a_running_request_is_not_timed_out():
    """The body of a pipelined request does not move while the request
    ahead of it runs: that is the application's time, not the client's."""

    async def app(scope, receive, send):
        if scope["type"] != "http":
            return
        msg = await receive()
        if scope["path"] == "/slow":
            await asyncio.sleep(2.0)
        body = msg.get("body", b"")
        await send({"type": "http.response.start", "status": 200,
                    "headers": [(b"content-length", str(len(body)).encode())]})
        await send({"type": "http.response.body", "body": body})

    with EngineServer(app, sweep_interval=0.1, request_line_timeout=1.0, keepalive_idle=1.0) as srv:
        s = connect(srv.port)
        s.sendall(b"GET /slow HTTP/1.1\r\nHost: h\r\n\r\n"
                  b"POST /up HTTP/1.1\r\nHost: h\r\nContent-Length: 8\r\n\r\nabcd")
        r = Reader(s)
        head, _, _ = r.response(timeout=4.0)
        assert head.startswith(b"HTTP/1.1 200"), head
        s.sendall(b"efgh")
        head, _, body = r.response(timeout=3.0)
        assert head.startswith(b"HTTP/1.1 200") and body == b"abcdefgh", (head, body)
        s.close()


# --------------------------------------------------------------------- #
# H3: a request aborted mid-response still gets its access record        #
# --------------------------------------------------------------------- #

class AccessSink:
    def __init__(self):
        self.records = []

    def __call__(self, peer, method, target, status, dur_ms):
        self.records.append((method, bytes(target), status))


def _with_sink(srv):
    sink = AccessSink()
    srv.run_on_loop(lambda lp: lp._core.set_access_log(sink))
    return sink


def test_h3_client_gone_mid_stream_is_logged_once(tmp_path):
    async def app(scope, receive, send):
        if scope["type"] != "http":
            return
        await receive()
        await send({"type": "http.response.start", "status": 200, "headers": []})
        while True:
            await send({"type": "http.response.body", "body": b"y" * 65536, "more_body": True})

    path = tmp_path / "access.log"
    with EngineServer(app, sweep_interval=0.1) as srv:
        sink = _with_sink(srv)
        srv.run_on_loop(lambda lp: lp._core.open_access_log(str(path), "text", None))
        s = connect(srv.port)
        s.sendall(b"GET /aborted HTTP/1.1\r\nHost: h\r\n\r\n")
        s.recv(100000)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, b"\x01\x00\x00\x00\x00\x00\x00\x00")
        s.close()
        assert wait_for(lambda: sink.records), "no access record for the aborted request"
        time.sleep(0.3)
        assert sink.records == [("GET", b"/aborted", 200)]
        srv.run_on_loop(lambda lp: lp._core.close_access_log())
    lines = path.read_text().splitlines()
    assert len(lines) == 1 and '"GET /aborted" 200' in lines[0] and " - " not in lines[0], lines


def test_h3_app_raising_after_start_is_logged_once():
    async def app(scope, receive, send):
        if scope["type"] != "http":
            return
        await receive()
        await send({"type": "http.response.start", "status": 201, "headers": []})
        await send({"type": "http.response.body", "body": b"part", "more_body": True})
        raise RuntimeError("boom")

    with EngineServer(app, sweep_interval=0.1) as srv:
        sink = _with_sink(srv)
        s = connect(srv.port)
        s.sendall(b"GET /raises HTTP/1.1\r\nHost: h\r\n\r\n")
        read_until_close(s, 2.0)
        s.close()
        assert wait_for(lambda: sink.records)
        time.sleep(0.3)
        assert sink.records == [("GET", b"/raises", 201)]


def test_h3_bad_upgrade_is_logged():
    with EngineServer(ok_app, sweep_interval=0.1) as srv:
        sink = _with_sink(srv)
        s = connect(srv.port)
        s.sendall(b"GET /ws HTTP/1.1\r\nHost: h\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                  b"Sec-WebSocket-Version: 13\r\n\r\n")  # no key
        out, _ = read_until_close(s, 2.0)
        s.close()
        assert out.startswith(b"HTTP/1.1 400"), out[:60]
        assert wait_for(lambda: sink.records)
        assert sink.records == [("GET", b"/ws", 400)]


def test_h3_normal_request_still_logged_once():
    with EngineServer(ok_app, sweep_interval=0.1) as srv:
        sink = _with_sink(srv)
        s = connect(srv.port)
        s.sendall(b"GET /ok HTTP/1.1\r\nHost: h\r\nConnection: close\r\n\r\n")
        read_until_close(s, 2.0)
        s.close()
        assert wait_for(lambda: sink.records)
        time.sleep(0.3)
        assert sink.records == [("GET", b"/ok", 200)]


# --------------------------------------------------------------------- #
# H4: WebSocket keepalive                                                 #
# --------------------------------------------------------------------- #

def _ws_app(events, accept_delay=0.0):
    async def app(scope, receive, send):
        if scope["type"] != "websocket":
            return
        await receive()
        if accept_delay:
            await asyncio.sleep(accept_delay)
        await send({"type": "websocket.accept"})
        while True:
            msg = await receive()
            events.append(msg)
            if msg["type"] == "websocket.disconnect":
                return
    return app


def test_h4_silent_peer_is_pinged_then_failed_with_1011():
    events = []
    with EngineServer(_ws_app(events), sweep_interval=0.05,
                      ws_ping_interval=0.3, ws_ping_timeout=0.3) as srv:
        s = connect(srv.port)
        s.sendall(ws_handshake())
        r = Reader(s)
        head, _, _ = r.response()
        assert head.startswith(b"HTTP/1.1 101")
        op, payload = r.ws_frame(timeout=2.0)
        assert op == 0x9, op  # Ping
        # A Pong keeps it open: the next thing is another Ping.
        s.sendall(ws_client_frame(0xA, payload))
        op, _ = r.ws_frame(timeout=2.0)
        assert op == 0x9, op
        # Silence: the connection is failed and closed.
        _, how = read_until_close(s, 3.0)
        assert how in ("eof", "reset"), how
        assert wait_for(lambda: events)
        time.sleep(0.3)
        assert [e for e in events if e["type"] == "websocket.disconnect"] == [
            {"type": "websocket.disconnect", "code": 1011}
        ] or [e.get("code") for e in events] == [1011], events
        assert wait_for(lambda: srv.conn_count() == 0)
        s.close()


def test_h4_no_ping_during_the_opening_handshake_or_when_disabled():
    events = []
    with EngineServer(_ws_app(events, accept_delay=0.8), sweep_interval=0.05,
                      ws_ping_interval=0.2, ws_ping_timeout=0.2) as srv:
        s = connect(srv.port)
        s.sendall(ws_handshake())
        r = Reader(s)
        t0 = time.monotonic()
        head, _, _ = r.response(timeout=3.0)
        assert head.startswith(b"HTTP/1.1 101") and time.monotonic() - t0 >= 0.7
        assert r.buf == b"", r.buf  # nothing ahead of, or with, the 101
        s.close()
    with EngineServer(_ws_app(events), sweep_interval=0.05, ws_ping_interval=None) as srv:
        s = connect(srv.port)
        s.sendall(ws_handshake())
        r = Reader(s)
        r.response()
        with pytest.raises(socket.timeout):
            r.ws_frame(timeout=1.0)
        s.close()


def test_h4_options_are_validated_and_reach_the_cli(monkeypatch):
    c = Config()
    assert (c.ws_ping_interval, c.ws_ping_timeout) == (20.0, 20.0)
    assert Config(ws_ping_interval=None, ws_ping_timeout=0).ws_ping_interval is None
    with pytest.raises(ValueError):
        Config(ws_ping_interval=-1)
    with pytest.raises(ValueError):
        Config(ws_ping_timeout=float("nan"))
    with pytest.raises(TypeError):
        Config(ws_ping_interval="5")

    seen = {}
    monkeypatch.setattr(cli, "serve", lambda app, host, port, **kw: seen.update(kw))
    monkeypatch.setattr(cli, "load_app", lambda spec: ok_app)
    cli.main(["mod:app", "--ws-ping-interval", "none", "--ws-ping-timeout", "2.5"])
    assert seen["ws_ping_interval"] is None and seen["ws_ping_timeout"] == 2.5
    seen.clear()
    cli.main(["mod:app"])
    assert "ws_ping_interval" not in seen


# --------------------------------------------------------------------- #
# H5: pipelined requests ahead of a half-close are all answered           #
# --------------------------------------------------------------------- #

def test_h5_every_request_before_a_half_close_is_answered():
    with EngineServer(ok_app, sweep_interval=0.1) as srv:
        s = connect(srv.port)
        s.sendall(b"".join(b"GET /%d HTTP/1.1\r\nHost: h\r\n\r\n" % i for i in range(40)))
        s.shutdown(socket.SHUT_WR)
        out, how = read_until_close(s, 3.0)
        s.close()
    assert out.count(b"HTTP/1.1 200") == 40, out.count(b"HTTP/1.1 200")
    assert how == "eof"


# --------------------------------------------------------------------- #
# H6: a peer that leaves while reading is paused is noticed               #
# --------------------------------------------------------------------- #

def test_h6_disconnect_seen_while_the_pipeline_budget_pauses_reading():
    log = []

    async def app(scope, receive, send):
        if scope["type"] != "http":
            return
        while True:
            msg = await receive()
            log.append((scope["path"], msg["type"]))
            if msg["type"] == "http.disconnect":
                return

    with EngineServer(app, sweep_interval=0.1, request_line_timeout=30.0, keepalive_idle=30.0) as srv:
        s = connect(srv.port)
        s.sendall(b"POST /poll HTTP/1.1\r\nHost: h\r\nContent-Length: 3\r\n\r\nabc"
                  + b"GET /p HTTP/1.1\r\nHost: h\r\n\r\n" * 70)
        assert wait_for(lambda: ("/poll", "http.request") in log)
        time.sleep(0.3)
        s.close()
        assert wait_for(lambda: ("/poll", "http.disconnect") in log, 3.0), log
        assert wait_for(lambda: srv.conn_count() == 0, 3.0)


# --------------------------------------------------------------------- #
# H8                                                                      #
# --------------------------------------------------------------------- #

def test_h8_unsupported_websocket_version_is_426_with_the_supported_one():
    with EngineServer(ok_app) as srv:
        s = connect(srv.port)
        s.sendall(ws_handshake().replace(b"Sec-WebSocket-Version: 13", b"Sec-WebSocket-Version: 8"))
        out, _ = read_until_close(s, 2.0)
        s.close()
    assert out.startswith(b"HTTP/1.1 426 Upgrade Required\r\n"), out[:60]
    assert b"\r\nsec-websocket-version: 13\r\n" in out.split(b"\r\n\r\n")[0] + b"\r\n"


def test_h8_identical_duplicate_content_length_is_written_once():
    async def app(scope, receive, send):
        if scope["type"] != "http":
            return
        await receive()
        await send({"type": "http.response.start", "status": 200,
                    "headers": [(b"content-length", b"2"), (b"Content-Length", b"2")]})
        await send({"type": "http.response.body", "body": b"ok"})

    with EngineServer(app) as srv:
        s = connect(srv.port)
        s.sendall(b"GET / HTTP/1.1\r\nHost: h\r\n\r\n")
        head, _, body = Reader(s).response()
        s.close()
    assert head.lower().count(b"content-length") == 1, head
    assert body == b"ok"


def test_h8_fragment_is_not_part_of_path_or_query():
    seen = []

    async def app(scope, receive, send):
        if scope["type"] != "http":
            return
        seen.append((scope["path"], scope["raw_path"], scope["query_string"]))
        await ok_app(scope, receive, send)

    with EngineServer(app) as srv:
        for target in (b"/a#frag", b"/a?q=1#frag"):
            s = connect(srv.port)
            s.sendall(b"GET " + target + b" HTTP/1.1\r\nHost: h\r\n\r\n")
            Reader(s).response()
            s.close()
    assert seen == [("/a", b"/a", b""), ("/a", b"/a", b"q=1")], seen


@pytest.mark.parametrize("version", [b"HTTP/2.0", b"HTTP/0.9"])
def test_h8_non_http1_request_line_is_505(version):
    with EngineServer(ok_app) as srv:
        s = connect(srv.port)
        s.sendall(b"GET / " + version + b"\r\nHost: h\r\n\r\n")
        out, _ = read_until_close(s, 2.0)
        s.close()
    assert b" 505 HTTP Version Not Supported\r\n" in out.split(b"\r\n")[0] + b"\r\n", out[:60]
