"""HTTP and WebSocket regressions on the native engine."""

import asyncio
import contextvars
import gc
import threading
import weakref

import pytest
from test_http_audit import EngineServer, Reader, connect, read_until_close, ws_handshake


@pytest.mark.parametrize("value, responses", [(b"x-close-id, keep-alive", 2), (b"foo, \tClOsE ", 1)])
def test_response_close_is_a_connection_token(value, responses):
    async def app(scope, receive, send):
        await receive()
        await send({"type": "http.response.start", "status": 200, "headers": [(b"connection", value)]})
        await send({"type": "http.response.body", "body": b"ok"})

    with EngineServer(app) as server, connect(server.port) as sock:
        sock.sendall(b"GET / HTTP/1.1\r\nHost: h\r\n\r\n"
                     b"GET / HTTP/1.1\r\nHost: h\r\nConnection: close\r\n\r\n")
        wire, _ = read_until_close(sock)
    assert wire.count(b"HTTP/1.1 200 ") == responses, wire


@pytest.mark.parametrize("variant, status", [
    ("duplicate-key", 400),
    ("duplicate-version", 400),
    ("http-1.0", 400),
    ("whitespace", 101),
])
def test_websocket_handshake_fields(variant, status):
    async def app(scope, receive, send):
        await receive()
        await send({"type": "websocket.accept"})
        await send({"type": "websocket.close"})

    request = ws_handshake()
    if variant == "duplicate-key":
        request = request.replace(b"Sec-WebSocket-Key:", b"Sec-WebSocket-Key: bad\r\nSec-WebSocket-Key:")
    elif variant == "duplicate-version":
        request = request.replace(b"Sec-WebSocket-Version:", b"Sec-WebSocket-Version: 8\r\n"
                                  b"Sec-WebSocket-Version:")
    elif variant == "http-1.0":
        request = request.replace(b"HTTP/1.1", b"HTTP/1.0")
    else:
        request = request.replace(b"==\r\n", b"== \t\r\n").replace(b": 13\r\n", b": 13 \t\r\n")
    with EngineServer(app) as server, connect(server.port) as sock:
        sock.sendall(request)
        head, _, _ = Reader(sock).response()
    assert head.split()[1] == str(status).encode(), head


def test_completed_eager_request_releases_its_context_without_gc():
    """A task reachable from request state must not need a cyclic collection."""
    state = contextvars.ContextVar("state")
    refs = []
    callbacks = []
    called = threading.Event()

    def on_done(done):
        callbacks.append(state.get() is done)
        called.set()

    async def app(scope, receive, send):
        task = asyncio.current_task()
        refs.append(weakref.ref(task))
        state.set(task)
        task.add_done_callback(on_done)
        await asyncio.sleep(0)
        await receive()
        await send({"type": "http.response.start", "status": 204})
        await send({"type": "http.response.body"})

    enabled = gc.isenabled()
    gc.disable()
    try:
        with EngineServer(app, eager=True) as server, connect(server.port) as sock:
            sock.sendall(b"GET / HTTP/1.1\r\nHost: h\r\n\r\n")
            head, _, _ = Reader(sock).response()
            assert b" 204 " in head
            assert called.wait(5)
            # Let the callback itself and its copy of the context go.
            server.run_on_loop(lambda lp: None)
            assert callbacks == [True]
            assert refs[0]() is None
    finally:
        if enabled:
            gc.enable()
