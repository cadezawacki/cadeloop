"""Regression, edge-case, and memory-leak tests for the performance audit."""

from __future__ import annotations

import asyncio
import contextvars
import gc
import os
import ssl
import sys
import weakref

import cadeloop
import pytest
from cadeloop import Queue, _core


def _open_fd_count() -> int | None:
    if sys.platform.startswith("linux") and os.path.isdir("/proc/self/fd"):
        return len(os.listdir("/proc/self/fd"))
    return None


def _make_ssl_contexts(tmp_path):
    """Build a self-signed (server_ctx, client_ctx) pair using cryptography or trustme/openssl."""
    import subprocess

    cert = tmp_path / "cert.pem"
    key = tmp_path / "key.pem"
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-keyout",
            str(key),
            "-out",
            str(cert),
            "-days",
            "1",
            "-nodes",
            "-subj",
            "/CN=127.0.0.1",
        ],
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    server_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_ctx.load_cert_chain(str(cert), str(key))
    client_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    client_ctx.check_hostname = False
    client_ctx.verify_mode = ssl.CERT_NONE
    return server_ctx, client_ctx, str(cert), str(key)


# ---------------------------------------------------------------------------
# 1. CoreLoop.__clear__ GC cycle & socket FD leak fix
# ---------------------------------------------------------------------------


def test_unclosed_loop_with_tcp_udp_http_breaks_cycles_and_closes_fds():
    """Unclosed Loop with live TCP, UDP, and HTTP resources must be collected
    by GC without leaking Python objects or OS file descriptors."""
    gc.collect()
    fds_before = _open_fd_count()

    refs: list[weakref.ref] = []

    def build_leaking_cycles():
        loop = cadeloop.Loop()
        refs.append(weakref.ref(loop))

        class CyclicProto(asyncio.Protocol):
            def __init__(self):
                self.loop = loop
                self.tr = None

            def connection_made(self, tr):
                self.tr = tr

        class CyclicDgram(asyncio.DatagramProtocol):
            def __init__(self):
                self.loop = loop
                self.tr = None

            def connection_made(self, tr):
                self.tr = tr
                refs.append(weakref.ref(tr))

        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"ok"})

        async def setup():
            srv = await loop.create_server(CyclicProto, "127.0.0.1", 0)
            refs.append(weakref.ref(srv))
            port = srv.sockets[0].getsockname()[1]
            c_tr, c_proto = await loop.create_connection(CyclicProto, "127.0.0.1", port)
            refs.append(weakref.ref(c_proto))
            d_tr, d_proto = await loop.create_datagram_endpoint(
                CyclicDgram, local_addr=("127.0.0.1", 0)
            )
            refs.append(weakref.ref(d_proto))
            lid, addr, _fd = loop._core.http_listen(
                "127.0.0.1", 0, app, loop, {}
            )
            # Keep an open keep-alive HTTP client connected while dropping loop.
            reader, writer = await asyncio.open_connection(addr[0], addr[1])
            writer.write(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
            await writer.drain()
            head = await reader.readuntil(b"\r\n\r\n")
            assert b"200 OK" in head
            assert await reader.readexactly(2) == b"ok"
            # Intentionally do NOT close srv, c_tr, d_tr, lid, reader/writer, or loop!
            return (srv, c_tr, d_tr, lid, reader, writer)

        loop.run_until_complete(setup())
        # Leave loop unclosed and drop all local references on return.

    build_leaking_cycles()
    for _ in range(4):
        gc.collect()

    alive = [r() for r in refs if r() is not None]
    assert alive == [], f"GC cycle leaked objects: {alive!r}"

    if fds_before is not None:
        fds_after = _open_fd_count()
        assert fds_after is not None
        assert fds_after <= fds_before + 2, (
            f"socket FD leak detected: before={fds_before}, after={fds_after}"
        )


def test_unclosed_loop_with_suspended_http_and_ws_breaks_cycles():
    """Suspended HTTP and WebSocket tasks (holding HttpReceive, HttpSend,
    WsRecv, ValueAwaitable, and AppTask) on an unclosed loop must collect
    cleanly without leaking CoreLoop or socket FDs."""
    gc.collect()
    fds_before = _open_fd_count()
    refs: list[weakref.ref] = []

    def build_suspended():
        loop = cadeloop.Loop()
        refs.append(weakref.ref(loop))
        entered = loop.create_future()

        async def app(scope, receive, send):
            if scope["type"] == "http":
                # Keep an unawaited ValueAwaitable AND suspend on receive().
                first = receive()
                if not entered.done():
                    entered.set_result(True)
                await asyncio.Future(loop=loop)
                return first
            return None

        async def setup():
            _lid, addr, _fd = loop._core.http_listen("127.0.0.1", 0, app, loop, {})
            reader, writer = await asyncio.open_connection(addr[0], addr[1])
            writer.write(b"POST /hang HTTP/1.1\r\nHost: localhost\r\nContent-Length: 4\r\n\r\nbody")
            await writer.drain()
            await asyncio.wait_for(entered, timeout=5.0)
            # Drop everything while the HTTP AppTask is mid-request & suspended.
            return (reader, writer)

        loop.run_until_complete(setup())

    build_suspended()
    for _ in range(4):
        gc.collect()

    alive = [r() for r in refs if r() is not None]
    assert alive == [], f"Suspended HTTP cycle leaked: {alive!r}"

    if fds_before is not None:
        fds_after = _open_fd_count()
        assert fds_after is not None
        assert fds_after <= fds_before + 2, (
            f"socket FD leak detected: before={fds_before}, after={fds_after}"
        )


# ---------------------------------------------------------------------------
# 2. SslProtocol write_buffer_size reset, direct write, fallback, and GC
# ---------------------------------------------------------------------------


def test_ssl_protocol_resets_write_buffer_size_on_connection_lost(tmp_path):
    """connection_lost clearing backlog must reset write_buffer_size to 0."""
    loop = cadeloop.Loop()
    try:
        server_ctx, _client_ctx, _, _ = _make_ssl_contexts(tmp_path)

        class DummyApp(asyncio.Protocol):
            def connection_lost(self, exc):
                pass

        class MockTransport:
            def __init__(self):
                self.written = []
                self.closed = False

            def write(self, data):
                self.written.append(bytes(data))

            def close(self):
                self.closed = True

            def _force_close(self, exc):
                self.closed = True

            def is_closing(self):
                return self.closed

            def pause_reading(self):
                pass

            def resume_reading(self):
                pass

        waiter = loop.create_future()
        proto = _core.SSLProtocol(loop, DummyApp(), server_ctx, waiter, server_side=True)
        app_tr = proto._app_transport
        mock_tr = MockTransport()
        proto.connection_made(mock_tr)
        # Queue backlog bytes before handshake completes.
        app_tr._test__append_write_backlog(b"queued-before-lost")
        assert app_tr.get_write_buffer_size() >= len(b"queued-before-lost")
        proto.connection_lost(ConnectionResetError("boom"))
        assert app_tr.get_write_buffer_size() == 0
    finally:
        loop.close()


def test_ssl_protocol_gc_breaks_cycles_through_extra_and_backlog(tmp_path):
    """SSLProtocol.__traverse__ must report _extra and backlog so cycles
    through them are collected cleanly."""
    loop = cadeloop.Loop()
    try:
        server_ctx, _client_ctx, _, _ = _make_ssl_contexts(tmp_path)
        gc.collect()
        refs = []

        def make_cycle():
            class DummyApp(asyncio.Protocol):
                pass

            proto = _core.SSLProtocol(loop, DummyApp(), server_ctx, None, server_side=True)
            app_tr = proto._app_transport
            holder = {"proto": proto}
            # Cycle via _extra
            proto._extra["cycle"] = holder
            # Cycle via backlog (custom bytes-like / object referencing proto)
            class CyclicChunk:
                def __init__(self, p):
                    self.p = p

                def __len__(self):
                    return 4

            app_tr._test__append_write_backlog(CyclicChunk(proto))
            refs.append(weakref.ref(proto))
            refs.append(weakref.ref(app_tr))
            # Close app_tr so Drop doesn't emit ResourceWarning during GC.
            app_tr._force_close(None)

        make_cycle()
        for _ in range(4):
            gc.collect()
        assert [r() for r in refs if r() is not None] == []
    finally:
        loop.close()


def test_ssl_transport_direct_write_and_mock_transport_fallback(tmp_path):
    """Test native SslTransport direct write (bytes/bytearray/memoryview),
    writelines, backlog path, and custom non-native transport fallback."""
    loop = cadeloop.Loop()
    try:
        server_ctx, client_ctx, _, _ = _make_ssl_contexts(tmp_path)

        # 2a: Full TLS roundtrip over native cadeloop.Transport exercising
        # direct write_bound and direct ssl_write fast paths.
        async def native_roundtrip():
            received = bytearray()
            done = loop.create_future()

            class EchoServer(asyncio.Protocol):
                def connection_made(self, tr):
                    self.tr = tr

                def data_received(self, data):
                    self.tr.write(data)

            class Client(asyncio.Protocol):
                def connection_made(self, tr):
                    self.tr = tr
                    # bytes, bytearray, memoryview, empty, and writelines
                    tr.write(b"")
                    tr.write(b"alpha-")
                    ba = bytearray(b"beta-")
                    tr.write(ba)
                    ba[:] = b"XXXX-"  # mutate after write
                    tr.write(memoryview(b"gamma-"))
                    tr.writelines([b"delta-", bytearray(b"eps")])

                def data_received(self, data):
                    received.extend(data)
                    if len(received) >= len(b"alpha-beta-gamma-delta-eps"):
                        if not done.done():
                            done.set_result(bytes(received))

            srv = await loop.create_server(EchoServer, "127.0.0.1", 0, ssl=server_ctx)
            port = srv.sockets[0].getsockname()[1]
            tr, _ = await loop.create_connection(Client, "127.0.0.1", port, ssl=client_ctx)
            got = await asyncio.wait_for(done, timeout=5.0)
            assert got == b"alpha-beta-gamma-delta-eps"
            tr.close()
            srv.close()
            await srv.wait_closed()

        loop.run_until_complete(native_roundtrip())

        # 2b: Custom Python transport pair (non-native -> fallback path in
        # process_outgoing) completes handshake and data exchange cleanly.
        async def custom_transport_roundtrip():
            class PipeTransport:
                def __init__(self, peer_ref):
                    self.peer_ref = peer_ref
                    self.closed = False

                def write(self, data):
                    peer = self.peer_ref[0]
                    if peer is not None and not self.closed:
                        loop.call_soon(peer.data_received, bytes(data))

                def close(self):
                    self.closed = True

                def _force_close(self, exc):
                    self.closed = True

                def is_closing(self):
                    return self.closed

                def pause_reading(self):
                    pass

                def resume_reading(self):
                    pass

            got = loop.create_future()

            class SApp(asyncio.Protocol):
                def connection_made(self, tr):
                    self.tr = tr

                def data_received(self, data):
                    self.tr.write(b"ok:" + data)

            class CApp(asyncio.Protocol):
                def connection_made(self, tr):
                    self.tr = tr

                def data_received(self, data):
                    if not got.done():
                        got.set_result(data)

            s_ref = [None]
            c_ref = [None]
            s_wait = loop.create_future()
            c_wait = loop.create_future()
            s_ssl = _core.SSLProtocol(loop, SApp(), server_ctx, s_wait, server_side=True)
            c_ssl = _core.SSLProtocol(loop, CApp(), client_ctx, c_wait, server_side=False)
            s_ref[0] = s_ssl
            c_ref[0] = c_ssl
            s_ssl.connection_made(PipeTransport(c_ref))
            c_ssl.connection_made(PipeTransport(s_ref))
            await asyncio.wait_for(asyncio.gather(s_wait, c_wait), timeout=5.0)
            c_ssl._app_transport.write(b"hello-mock")
            assert await asyncio.wait_for(got, timeout=5.0) == b"ok:hello-mock"
            c_ssl._app_transport.abort()
            s_ssl._app_transport.abort()

        loop.run_until_complete(custom_transport_roundtrip())
    finally:
        loop.close()


# ---------------------------------------------------------------------------
# 3. HTTP / ASGI fused send, HeadBuf spill, ContextVar isolation, HTTPS rustls
# ---------------------------------------------------------------------------


def test_http_send_edge_cases_and_contextvar_isolation():
    """Verify:
    - stale-epoch malformed send still raises ConnectionResetError
    - response headers with list/tuple/generator/bytearray and >512B spill
    - Scratch PyContext isolates per-request ContextVar writes & inherits outer vars
    """
    var = contextvars.ContextVar("req_var", default="default")
    outer_var = contextvars.ContextVar("outer_var", default="unset")
    saved_sends = []
    seen_vars = []

    async def app(scope, receive, send):
        path = scope["path"]
        seen_vars.append((path, var.get(), outer_var.get()))
        if path == "/mutate-sync":
            var.set("leaked-sync")
            saved_sends.append(send)
            await send({
                "type": "http.response.start",
                "status": 200,
                "headers": [(b"x-a", b"1")],
            })
            await send({"type": "http.response.body", "body": b"sync"})
        elif path == "/mutate-async":
            var.set("leaked-async")
            await asyncio.sleep(0)
            await send({
                "type": "http.response.start",
                "status": 200,
                "headers": [(b"x-b", b"2")],
            })
            await send({"type": "http.response.body", "body": b"async"})
        elif path == "/big-headers":
            # Generator + bytearray + >512 B header block (spills HeadBuf::Inline -> Heap)
            def gen_headers():
                yield (bytearray(b"x-bytearray"), bytearray(b"ok"))
                for i in range(25):
                    yield (f"x-hdr-{i}".encode(), b"v" * 30)

            await send({
                "type": "http.response.start",
                "status": 201,
                "headers": gen_headers(),
            })
            await send({"type": "http.response.body", "body": b"big"})
        else:
            await send({
                "type": "http.response.start",
                "status": 200,
                "headers": ((b"x-tuple", b"yes"),),
            })
            await send({"type": "http.response.body", "body": b"clean"})

    loop = cadeloop.Loop()
    tok = outer_var.set("loop-outer")
    try:
        async def run():
            lid, addr, _fd = loop._core.http_listen("127.0.0.1", 0, app, loop, {})
            try:
                reader, writer = await asyncio.open_connection(addr[0], addr[1])
                for p in ("/mutate-sync", "/check1", "/mutate-async", "/check2", "/big-headers"):
                    writer.write(f"GET {p} HTTP/1.1\r\nHost: localhost\r\n\r\n".encode())
                    await writer.drain()
                    head = await reader.readuntil(b"\r\n\r\n")
                    if p == "/big-headers":
                        assert b"201 Created" in head
                        assert b"x-bytearray: ok" in head
                        assert b"x-hdr-24: " in head
                    else:
                        assert b"200 OK" in head
                    cl = 0
                    for line in head.split(b"\r\n")[1:]:
                        if line.lower().startswith(b"content-length:"):
                            cl = int(line.split(b":", 1)[1].strip())
                    body = await reader.readexactly(cl)
                    assert len(body) == cl

                # Stale-epoch send with malformed type must raise ConnectionResetError,
                # NOT ValueError!
                assert len(saved_sends) == 1
                with pytest.raises(ConnectionResetError):
                    await saved_sends[0]({"type": "completely.bogus.type"})

                writer.close()
                await writer.wait_closed()
            finally:
                loop._core.listener_close(lid)

        loop.run_until_complete(run())
    finally:
        outer_var.reset(tok)
        loop.close()

    assert seen_vars == [
        ("/mutate-sync", "default", "loop-outer"),
        ("/check1", "default", "loop-outer"),
        ("/mutate-async", "default", "loop-outer"),
        ("/check2", "default", "loop-outer"),
        ("/big-headers", "default", "loop-outer"),
    ]


def test_https_rustls_pipelining_large_body_and_close_notify(tmp_path):
    """Exercise in-cell rustls decrypt, pipelined requests, large response (>64 KiB),
    and in-cell close_notify on Connection: close."""
    server_ctx, client_ctx, cert, key = _make_ssl_contexts(tmp_path)
    del server_ctx  # rustls uses PEM paths via HttpTlsConfig or ssl.SSLContext
    big_payload = b"Z" * (128 * 1024)

    async def app(scope, receive, send):
        assert scope["scheme"] == "https"
        if scope["path"] == "/big":
            await send({
                "type": "http.response.start",
                "status": 200,
                "headers": [(b"content-length", str(len(big_payload)).encode())],
            })
            await send({"type": "http.response.body", "body": big_payload})
        else:
            await send({
                "type": "http.response.start",
                "status": 200,
                "headers": [(b"content-length", b"2")],
            })
            await send({"type": "http.response.body", "body": b"ok"})

    tls_cfg = _core.rustls_server_config(cert, key)
    loop = cadeloop.Loop()
    try:
        async def run():
            lid, addr, _fd = loop._core.http_listen(
                "127.0.0.1", 0, app, loop, {}, tls=tls_cfg
            )
            try:
                reader, writer = await asyncio.open_connection(
                    addr[0], addr[1], ssl=client_ctx
                )
                # Send 2 pipelined requests + 1 large request + Connection: close.
                writer.write(
                    b"GET /1 HTTP/1.1\r\nHost: localhost\r\n\r\n"
                    b"GET /big HTTP/1.1\r\nHost: localhost\r\n\r\n"
                    b"GET /last HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
                )
                await writer.drain()

                h1 = await reader.readuntil(b"\r\n\r\n")
                assert b"200 OK" in h1
                assert await reader.readexactly(2) == b"ok"

                h2 = await reader.readuntil(b"\r\n\r\n")
                assert b"200 OK" in h2
                assert await reader.readexactly(len(big_payload)) == big_payload

                h3 = await reader.readuntil(b"\r\n\r\n")
                assert b"200 OK" in h3
                assert await reader.readexactly(2) == b"ok"
                # Server sent close_notify -> clean EOF.
                assert await reader.read() == b""
                writer.close()
            finally:
                loop._core.listener_close(lid)

        loop.run_until_complete(run())
    finally:
        loop.close()


# ---------------------------------------------------------------------------
# 4. FASTCALL create_future / create_task edge cases
# ---------------------------------------------------------------------------


def test_fast_create_future_and_create_task_edge_cases():
    # Subclass override must NOT be shadowed by fast method binding.
    class SubLoop(cadeloop.Loop):
        def __init__(self):
            self.fut_calls = 0
            self.task_calls = 0
            super().__init__()

        def create_future(self):
            self.fut_calls += 1
            return super().create_future()

        def create_task(self, coro, *, name=None, context=None, **kwargs):
            self.task_calls += 1
            return super().create_task(coro, name=name, context=context, **kwargs)

    sub = SubLoop()
    try:
        async def noop():
            return 7

        f = sub.create_future()
        t = sub.create_task(noop())
        assert sub.run_until_complete(t) == 7
        assert isinstance(f, asyncio.Future)
        assert sub.fut_calls == 1
        assert sub.task_calls == 1
    finally:
        sub.close()

    # Standard Loop: kwargs, name, context, factory, debug, errors, closed.
    loop = cadeloop.Loop()
    try:
        with pytest.raises(TypeError):
            loop.create_future(123)

        var = contextvars.ContextVar("task_ctx", default="none")
        ctx = contextvars.Context()
        ctx.run(var.set, "custom")

        async def read_var():
            return var.get()

        async def run():
            t1 = loop.create_task(read_var(), name="my-task", context=ctx)
            assert t1.get_name() == "my-task"
            assert await t1 == "custom"

            # Keyword coro= argument falls back to facade cleanly.
            t2 = loop.create_task(coro=read_var(), name=None, context=None)
            assert await t2 == "none"

            # Unknown kwarg raises TypeError (and closes unawaited coro cleanly).
            c_bad = read_var()
            try:
                with pytest.raises(TypeError):
                    loop.create_task(c_bad, bogus_kwarg=1)
            finally:
                c_bad.close()

            # set_task_factory disables native fast path, None restores it.
            factory_seen = []

            def factory(lp, coro, **kw):
                factory_seen.append(kw)
                return asyncio.Task(coro, loop=lp, **kw)

            loop.set_task_factory(factory)
            t3 = loop.create_task(read_var(), name="via-factory")
            assert t3.get_name() == "via-factory"
            assert await t3 == "none"
            assert len(factory_seen) == 1

            loop.set_task_factory(None)
            t4 = loop.create_task(read_var(), name="restored-fast")
            assert t4.get_name() == "restored-fast"
            assert await t4 == "none"
            assert len(factory_seen) == 1

            # Debug mode falls back to facade and records _source_traceback.
            loop.set_debug(True)
            t5 = loop.create_task(read_var())
            assert getattr(t5, "_source_traceback", None) is not None
            assert await t5 == "none"
            loop.set_debug(False)

        loop.run_until_complete(run())
    finally:
        loop.close()

    # Closed loop raises RuntimeError on create_task.
    c_closed = asyncio.sleep(0)
    try:
        with pytest.raises(RuntimeError):
            loop.create_task(c_closed)
    finally:
        c_closed.close()


# ---------------------------------------------------------------------------
# 5. Handle unique-ref move-out vs retained-ref & exception reporting
# ---------------------------------------------------------------------------


def test_handle_move_out_and_error_restoration():
    """Unretained (Py_REFCNT==1) handles that succeed OR raise must report
    full callback repr and context (on 3.12+) to the exception handler."""
    loop = cadeloop.Loop()
    try:
        results = []
        errors = []
        var = contextvars.ContextVar("h_var", default="init")

        def exc_handler(_lp, context):
            h = context.get("handle")
            errors.append((
                repr(h),
                type(context.get("exception")),
                var.get(),
            ))

        loop.set_exception_handler(exc_handler)

        def ok0():
            results.append(0)

        def ok1(a):
            results.append(a)

        def ok2(a, b):
            results.append((a, b))

        def ok3(a, b, c):
            results.append((a, b, c))

        def boom(tag):
            var.set(f"set-in-{tag}")
            raise ValueError(tag)

        # Unretained handles (move-out path: Py_REFCNT == 1)
        loop.call_soon(ok0)
        loop.call_soon(ok1, 1)
        loop.call_soon(ok2, 2, 3)
        loop.call_soon(ok3, 4, 5, 6)
        loop.call_soon(boom, "unretained")

        # Retained handle (Py_REFCNT > 1)
        retained = loop.call_soon(boom, "retained")
        # Explicit context handle (unretained)
        explicit_ctx = contextvars.Context()
        explicit_ctx.run(var.set, "explicit")
        loop.call_soon(lambda: results.append(var.get()), context=explicit_ctx)

        loop.run_until_complete(asyncio.sleep(0))
        del retained

        assert results == [0, 1, (2, 3), (4, 5, 6), "explicit"]
        assert len(errors) == 2
        assert "boom" in errors[0][0] and errors[0][1] is ValueError
        assert "boom" in errors[1][0] and errors[1][1] is ValueError
        if sys.version_info >= (3, 12):
            assert errors[0][2] == "set-in-unretained"
            assert errors[1][2] == "set-in-retained"
    finally:
        loop.close()


# ---------------------------------------------------------------------------
# 6. FastQueue burst shrink
# ---------------------------------------------------------------------------


def test_fastqueue_burst_and_shrink_preserves_order():
    loop = cadeloop.Loop()
    try:
        async def run():
            q = Queue()
            for i in range(2000):
                q.put_nowait(i)
            got = [q.get_nowait() for _ in range(2000)]
            assert got == list(range(2000))
            assert q.empty()
            # Burst of parked getters + wake + cancel recovery.
            waiters = [loop.create_task(q.get()) for _ in range(200)]
            await asyncio.sleep(0)
            for t in waiters[:50]:
                t.cancel()
            for i in range(150):
                q.put_nowait(i)
            out = await asyncio.gather(*waiters[50:])
            assert out == list(range(150))

        loop.run_until_complete(run())
    finally:
        loop.close()


# ---------------------------------------------------------------------------
# 7. Transport.writelines batching & bytearray / memoryview fast paths
# ---------------------------------------------------------------------------


def test_transport_write_bytearray_memoryview_and_writelines_batch():
    loop = cadeloop.Loop()
    try:
        async def run():
            got = bytearray()
            done = loop.create_future()
            expected = b"first-ace-second-third-fourth"

            class RecvProto(asyncio.Protocol):
                def data_received(self, data):
                    got.extend(data)
                    if len(got) >= len(expected) and not done.done():
                        done.set_result(bytes(got))

            srv = await loop.create_server(RecvProto, "127.0.0.1", 0)
            port = srv.sockets[0].getsockname()[1]
            tr, _ = await loop.create_connection(asyncio.Protocol, "127.0.0.1", port)
            try:
                ba = bytearray(b"first-")
                tr.write(ba)
                ba[:] = b"XXXXXX"  # must not corrupt queued bytes
                # Contiguous memoryview slice
                mv = memoryview(b"xxacexx")[2:5]  # b"ace"
                tr.write(mv)
                tr.writelines([b"-second-", bytearray(b"third-"), memoryview(b"fourth")])
                assert await asyncio.wait_for(done, timeout=5.0) == expected

                # writelines with invalid item raises TypeError cleanly.
                with pytest.raises(TypeError):
                    tr.writelines([b"ok", "not-bytes"])
            finally:
                tr.close()
                srv.close()
                await srv.wait_closed()

        loop.run_until_complete(run())
    finally:
        loop.close()


# ---------------------------------------------------------------------------
# 8. _DatagramTransport.sendto fast paths & hostname / family-mismatch fallbacks
# ---------------------------------------------------------------------------


def test_udp_sendto_buffer_types_hostname_and_family_mismatch():
    loop = cadeloop.Loop()
    try:
        async def run():
            received = []
            got_all = loop.create_future()

            class Echo(asyncio.DatagramProtocol):
                def connection_made(self, tr):
                    self.tr = tr

                def datagram_received(self, data, addr):
                    self.tr.sendto(data, addr)

            class Client(asyncio.DatagramProtocol):
                def __init__(self):
                    self.errors = []

                def datagram_received(self, data, addr):
                    received.append(data)
                    if len(received) == 4 and not got_all.done():
                        got_all.set_result(list(received))

                def error_received(self, exc):
                    self.errors.append(exc)

            s_tr, _ = await loop.create_datagram_endpoint(Echo, local_addr=("127.0.0.1", 0))
            port = s_tr.get_extra_info("sockname")[1]
            c_tr, c_proto = await loop.create_datagram_endpoint(
                Client, local_addr=("127.0.0.1", 0)
            )
            try:
                # 1) bytes literal IP
                c_tr.sendto(b"b1", ("127.0.0.1", port))
                # 2) bytearray mutated immediately after sendto
                ba = bytearray(b"ba2")
                c_tr.sendto(ba, ("127.0.0.1", port))
                ba[:] = b"XXX"
                # 3) non-contiguous memoryview
                c_tr.sendto(memoryview(b"m_3_")[::2], ("127.0.0.1", port))
                # 4) hostname fallback ("localhost")
                c_tr.sendto(b"host4", ("localhost", port))

                got = await asyncio.wait_for(got_all, timeout=5.0)
                assert sorted(got) == sorted([b"b1", b"ba2", b"m3", b"host4"])

                # Family mismatch (IPv6 addr on IPv4 socket) -> error_received(OSError)
                c_tr.sendto(b"v6-on-v4", ("::1", port))
                assert len(c_proto.errors) == 1
                assert isinstance(c_proto.errors[0], OSError)

                # Invalid types / shapes still raise immediately.
                with pytest.raises(TypeError):
                    c_tr.sendto("bad", ("127.0.0.1", port))
                with pytest.raises(ValueError):
                    c_tr.sendto(b"x", ("127.0.0.1",))
            finally:
                c_tr.close()
                s_tr.close()

        loop.run_until_complete(run())
    finally:
        loop.close()
