"""R-059 native TLS termination (M4): the engine drives OpenSSL via the
interpreter's own SSLContext.wrap_bio memory-BIO pair from Rust — no
asyncio.sslproto on the server side — or, given certificate files, rustls
(ADR-51). Every test that takes `certs` runs against both. The client side
of each test uses the stdlib ssl path, so the server is validated against
an independent implementation."""

import asyncio
import ssl

import pytest

trustme = pytest.importorskip("trustme")

import cadeloop  # noqa: E402
from test_websocket import client_frame, read_server_frame  # noqa: E402


def write_cert_files(cert, directory):
    """A trustme leaf certificate as the PEM files ssl_certfile/ssl_keyfile
    take: the chain, leaf first, and the private key."""
    certfile, keyfile = directory / "cert.pem", directory / "key.pem"
    certfile.write_bytes(b"".join(pem.bytes() for pem in cert.cert_chain_pems))
    cert.private_key_pem.write_to_path(str(keyfile))
    return str(certfile), str(keyfile)


@pytest.fixture(scope="module", params=["openssl", "rustls"])
def certs(request, tmp_path_factory):
    ca = trustme.CA()
    server_cert = ca.issue_cert("localhost", "127.0.0.1")
    if request.param == "openssl":
        server_tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        server_cert.configure_cert(server_tls)
    else:
        if not cadeloop._core.HAS_RUSTLS:
            pytest.skip("built without rustls")
        certfile, keyfile = write_cert_files(server_cert, tmp_path_factory.mktemp("tls"))
        server_tls = cadeloop._core.rustls_server_config(certfile, keyfile)
    client_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ca.configure_trust(client_ctx)
    return server_tls, client_ctx


@pytest.fixture()
def loop():
    lp = cadeloop.new_event_loop()
    asyncio.set_event_loop(lp)
    yield lp
    asyncio.set_event_loop(None)
    if not lp.is_closed():
        lp.close()


async def scope_echo_app(scope, receive, send):
    if scope["type"] != "http":
        return
    await receive()
    body = f"scheme={scope['scheme']} path={scope['path']}".encode()
    await send(
        {
            "type": "http.response.start",
            "status": 200,
            "headers": [(b"content-type", b"text/plain")],
        }
    )
    await send({"type": "http.response.body", "body": body})


def listen_tls(loop, app, server_ctx, **kw):
    lid, bound, _fd = loop._core.http_listen(
        "127.0.0.1", 0, app, loop, tls=server_ctx, **kw
    )
    return lid, bound[1]


def test_https_request_and_keepalive(loop, certs):
    server_ctx, client_ctx = certs
    lid, port = listen_tls(loop, scope_echo_app, server_ctx)

    async def main():
        reader, writer = await asyncio.open_connection(
            "127.0.0.1", port, ssl=client_ctx, server_hostname="localhost"
        )
        for i in range(2):  # keep-alive: two requests, one TLS session
            writer.write(f"GET /r{i} HTTP/1.1\r\nhost: localhost\r\n\r\n".encode())
            await writer.drain()
            head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 5)
            assert b"200" in head.split(b"\r\n", 1)[0]
            clen = int(
                [l for l in head.split(b"\r\n") if l.lower().startswith(b"content-length")][0]
                .split(b":")[1]
            )
            body = await asyncio.wait_for(reader.readexactly(clen), 5)
            assert body == f"scheme=https path=/r{i}".encode()
        writer.close()

    loop.run_until_complete(main())
    loop._core.listener_close(lid)


def test_wss_over_native_tls(loop, certs):
    server_ctx, client_ctx = certs

    async def ws_app(scope, receive, send):
        assert scope["type"] == "websocket"
        assert scope["scheme"] == "wss"
        await receive()
        await send({"type": "websocket.accept"})
        msg = await receive()
        await send({"type": "websocket.send", "text": "tls:" + msg["text"]})
        await send({"type": "websocket.close"})

    lid, port = listen_tls(loop, ws_app, server_ctx)

    async def main():
        import base64
        import os

        reader, writer = await asyncio.open_connection(
            "127.0.0.1", port, ssl=client_ctx, server_hostname="localhost"
        )
        key = base64.b64encode(os.urandom(16)).decode()
        writer.write(
            f"GET /ws HTTP/1.1\r\nhost: localhost\r\nupgrade: websocket\r\n"
            f"connection: Upgrade\r\nsec-websocket-version: 13\r\n"
            f"sec-websocket-key: {key}\r\n\r\n".encode()
        )
        await writer.drain()
        head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 5)
        assert b"101" in head.split(b"\r\n", 1)[0]
        writer.write(client_frame(0x1, b"hello"))
        await writer.drain()
        _fin, op, payload = await asyncio.wait_for(read_server_frame(reader), 5)
        assert (op, payload) == (0x1, b"tls:hello")
        _fin, op, _payload = await asyncio.wait_for(read_server_frame(reader), 5)
        assert op == 0x8
        writer.close()

    loop.run_until_complete(main())
    loop._core.listener_close(lid)


def test_large_wss_frames_arrive_whole(loop, certs):
    """Large outbound payloads -- response bodies and WebSocket frames --
    are sent from the application's bytes object on a plaintext
    connection. Under TLS they are encrypted from a staging buffer
    instead, and must still arrive whole and in order."""
    server_ctx, client_ctx = certs
    sizes = (16384, 70_000, 5, 300_000)
    payloads = [bytes((i * 31 + j) % 251 for j in range(n)) for i, n in enumerate(sizes)]

    async def app(scope, receive, send):
        await receive()
        await send({"type": "websocket.accept"})
        for p in payloads:
            await send({"type": "websocket.send", "bytes": p})
        await send({"type": "websocket.close", "code": 1000})

    lid, port = listen_tls(loop, app, server_ctx)

    async def main():
        import base64
        import os

        reader, writer = await asyncio.open_connection(
            "127.0.0.1", port, ssl=client_ctx, server_hostname="localhost"
        )
        key = base64.b64encode(os.urandom(16)).decode()
        writer.write(
            f"GET /ws HTTP/1.1\r\nhost: localhost\r\nupgrade: websocket\r\n"
            f"connection: Upgrade\r\nsec-websocket-version: 13\r\n"
            f"sec-websocket-key: {key}\r\n\r\n".encode()
        )
        await writer.drain()
        head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 5)
        assert b"101" in head.split(b"\r\n", 1)[0]
        got = []
        while True:
            _fin, op, payload = await asyncio.wait_for(read_server_frame(reader), 10)
            if op == 0x8:
                break
            got.append(payload)
        writer.close()
        return got

    assert loop.run_until_complete(main()) == payloads
    loop._core.listener_close(lid)


def test_plaintext_to_tls_port_is_dropped(loop, certs):
    server_ctx, _client_ctx = certs
    lid, port = listen_tls(loop, scope_echo_app, server_ctx)

    async def main():
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(b"GET / HTTP/1.1\r\nhost: x\r\n\r\n")  # not a ClientHello
        await writer.drain()
        data = await asyncio.wait_for(reader.read(), 5)
        # Handshake failure: server may emit a TLS alert, never HTTP.
        assert b"HTTP/1.1" not in data
        writer.close()

    loop.run_until_complete(main())
    loop._core.listener_close(lid)


def test_tls_parse_error_answered_in_pipeline_order(loop, certs):
    """Parity with the plaintext path: a request that completed ahead of
    malformed bytes in the same TLS record is answered before the 400,
    not dropped in its favor. Reported on PR #1."""
    server_ctx, client_ctx = certs
    lid, port = listen_tls(loop, scope_echo_app, server_ctx)

    async def main():
        reader, writer = await asyncio.open_connection(
            "127.0.0.1", port, ssl=client_ctx, server_hostname="localhost"
        )
        writer.write(b"GET /ok HTTP/1.1\r\nhost: localhost\r\n\r\nGARBAGE\r\n\r\n")
        await writer.drain()
        data = await asyncio.wait_for(reader.read(), 5)
        writer.close()
        return data

    data = loop.run_until_complete(main())
    assert data.startswith(b"HTTP/1.1 200 OK\r\n"), data[:64]
    at = data.find(b"HTTP/1.1 400 ")
    assert at > 0, data
    assert b"path=/ok" in data[:at]
    loop._core.listener_close(lid)


def test_serve_rejects_non_context():
    with pytest.raises(TypeError, match="SSLContext"):
        cadeloop.serve(scope_echo_app, ssl="not-a-context")


def test_large_https_response_is_not_truncated(loop, certs):
    """R-059: the staged plaintext is handed to SSLObject.write, whose
    return value says how much it actually consumed. Discarding that count
    (and treating a retryable SSLWantRead/WriteError as fatal) truncated or
    dropped responses with no error raised anywhere. Reported in the
    consolidated review on PR #1.

    A multi-megabyte body with a deliberately slow reader is the shape that
    puts back-pressure on the BIO."""
    server_ctx, client_ctx = certs
    payload = bytes((i * 7 + 11) % 251 for i in range(4096)) * 512  # 2 MiB, checkable

    async def big_app(scope, receive, send):
        if scope["type"] != "http":
            return
        await receive()
        await send({"type": "http.response.start", "status": 200, "headers": []})
        # Stream it in chunks so several SSL_write calls are involved.
        for off in range(0, len(payload), 64 * 1024):
            await send({
                "type": "http.response.body",
                "body": payload[off:off + 64 * 1024],
                "more_body": off + 64 * 1024 < len(payload),
            })

    lid, port = listen_tls(loop, big_app, server_ctx)

    async def main():
        reader, writer = await asyncio.open_connection(
            "127.0.0.1", port, ssl=client_ctx, server_hostname="localhost"
        )
        writer.write(b"GET /big HTTP/1.1\r\nhost: localhost\r\n\r\n")
        await writer.drain()
        head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 15)
        assert b"200" in head.split(b"\r\n", 1)[0]
        assert b"transfer-encoding: chunked" in head.lower()
        body = b""
        while True:
            line = await asyncio.wait_for(reader.readuntil(b"\r\n"), 15)
            size = int(line.strip(), 16)
            chunk = await asyncio.wait_for(reader.readexactly(size + 2), 15)
            if size == 0:
                break
            body += chunk[:size]
            await asyncio.sleep(0)  # slow reader
        writer.close()
        return body

    body = loop.run_until_complete(main())
    assert len(body) == len(payload), f"truncated: {len(body)} of {len(payload)}"
    assert body == payload, "corrupted"
    loop._core.listener_close(lid)


def test_h2_alpn_selection_is_refused(loop, certs):
    """A context that advertises h2 can negotiate it with a client that
    prefers it -- and the decrypted bytes are then HTTP/2 frames handed to
    an HTTP/1 parser, so every request on a perfectly good TLS connection
    comes back malformed. The handshake must be refused instead."""
    import trustme as _trustme

    ca = _trustme.CA()
    cert = ca.issue_cert("localhost", "127.0.0.1")
    server_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    cert.configure_cert(server_ctx)
    server_ctx.set_alpn_protocols(["h2", "http/1.1"])
    client_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ca.configure_trust(client_ctx)
    client_ctx.set_alpn_protocols(["h2"])

    reported = []
    loop.set_exception_handler(lambda lp, ctx: reported.append(ctx.get("message", "")))
    lid, port = listen_tls(loop, scope_echo_app, server_ctx)

    async def client():
        r, w = await asyncio.open_connection(
            "127.0.0.1", port, ssl=client_ctx, server_hostname="localhost"
        )
        w.write(b"GET / HTTP/1.1\r\nHost: h\r\n\r\n")
        try:
            await w.drain()
        except (ConnectionResetError, BrokenPipeError, ssl.SSLError):
            return b""
        try:
            return await r.read()
        except (ConnectionResetError, ssl.SSLError):
            return b""

    got = loop.run_until_complete(client())
    assert got == b"", f"h2 connection was served anyway: {got[:60]!r}"
    assert any("ALPN" in m for m in reported), reported
    loop._core.listener_close(lid)


def test_serve_pins_alpn_to_http11():
    """serve() pins the caller's context to http/1.1 so the negotiation
    never selects something the engine cannot read. SSLContext exposes no
    way to read the list back, so a recording subclass is the only way to
    observe it."""
    recorded = []

    class _Recording(ssl.SSLContext):
        def set_alpn_protocols(self, protocols):
            recorded.append(list(protocols))
            return super().set_alpn_protocols(protocols)

    ctx = _Recording(ssl.PROTOCOL_TLS_SERVER)
    ctx.set_alpn_protocols(["h2", "http/1.1"])
    recorded.clear()

    # serve() pins the context during validation, then rejects the app --
    # which is far enough to observe the pin without binding a port.
    with pytest.raises(TypeError, match="callable"):
        cadeloop.serve(object(), ssl=ctx)
    assert recorded == [["http/1.1"]], recorded


def test_close_sends_a_tls_close_notify(loop, certs):
    """Closing the socket without unwrapping the session leaves the peer
    with a ragged EOF: a strict TLS client reports SSLEOFError even
    though the response that preceded it was complete and correct.

    `suppress_ragged_eofs=False` is what makes this observable -- with the
    default the stdlib hides exactly the bug under test, turning a missing
    close_notify into an ordinary b"" and the test into a tautology."""
    import socket as _socket
    import threading

    server_ctx, _client_ctx = certs

    async def once_app(scope, receive, send):
        await receive()
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [(b"content-length", b"2"), (b"connection", b"close")],
            }
        )
        await send({"type": "http.response.body", "body": b"ok"})

    lid, port = listen_tls(loop, once_app, server_ctx)
    result = {}

    def blocking_client():
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        try:
            raw = _socket.create_connection(("127.0.0.1", port), timeout=10)
            sock = ctx.wrap_socket(
                raw, server_hostname="localhost", suppress_ragged_eofs=False
            )
        except Exception as exc:  # pragma: no cover - setup failure
            result["error"] = exc
            return
        try:
            sock.sendall(b"GET / HTTP/1.1\r\nHost: h\r\nConnection: close\r\n\r\n")
            body = b""
            while True:
                # Returns b"" only on an orderly shutdown; a ragged EOF
                # raises SSLEOFError because ragged EOFs are unsuppressed.
                chunk = sock.recv(4096)
                if not chunk:
                    break
                body += chunk
            result["body"] = body
            # Independent probe: unwrap() completes the TLS shutdown
            # handshake, which needs the peer's close_notify. It fails
            # with SHUTDOWN_WHILE_IN_INIT if none ever arrived.
            sock.settimeout(5.0)
            sock.unwrap()
            result["unwrapped"] = True
        except Exception as exc:
            result["error"] = exc
        finally:
            try:
                sock.close()
            except Exception:
                pass

    t = threading.Thread(target=blocking_client, daemon=True)
    t.start()

    async def tick_until_done():
        for _ in range(500):
            if not t.is_alive():
                return
            await asyncio.sleep(0.02)

    loop.run_until_complete(tick_until_done())
    t.join(timeout=5)
    loop._core.listener_close(lid)
    assert "error" not in result, f"client saw a ragged close: {result['error']!r}"
    assert result.get("body", b"").endswith(b"ok"), result.get("body")
    assert result.get("unwrapped"), "TLS shutdown handshake never completed"


def test_a_client_close_notify_does_not_cost_it_the_response(loop, certs):
    """A client that half-closes its TLS session right after the request
    (close_notify, as SSLObject.unwrap() sends it) is owed the response, as
    a plaintext client that shuts down its write side is. The close_notify
    used to close the connection at once: the response, still being
    produced, was discarded and the client got only the server's alert."""
    import socket as _socket
    import threading

    server_ctx, client_ctx = certs

    async def slow_app(scope, receive, send):
        await receive()
        await asyncio.sleep(0.2)
        await send({"type": "http.response.start", "status": 200, "headers": [(b"content-length", b"4")]})
        await send({"type": "http.response.body", "body": b"late"})

    lid, port = listen_tls(loop, slow_app, server_ctx)
    result = {}

    def client():
        raw = _socket.create_connection(("127.0.0.1", port), timeout=10)
        incoming, outgoing = ssl.MemoryBIO(), ssl.MemoryBIO()
        obj = client_ctx.wrap_bio(incoming, outgoing, server_hostname="localhost")

        def send_out():
            data = outgoing.read()
            if data:
                raw.sendall(data)

        def take_in():
            data = raw.recv(65536)
            if data:
                incoming.write(data)
            return bool(data)

        try:
            while True:
                try:
                    obj.do_handshake()
                    break
                except ssl.SSLWantReadError:
                    send_out()
                    if not take_in():
                        raise ConnectionError("EOF in handshake") from None
            obj.write(b"GET /slow HTTP/1.1\r\nhost: localhost\r\n\r\n")
            try:
                obj.unwrap()  # our close_notify, right behind the request
            except ssl.SSLWantReadError:
                pass
            send_out()
            body = b""
            while True:
                try:
                    body += obj.read(65536)
                except ssl.SSLWantReadError:
                    if not take_in():
                        break
                except ssl.SSLZeroReturnError:
                    break  # the server's close_notify
            result["body"] = body
        except Exception as exc:
            result["error"] = exc
        finally:
            raw.close()

    t = threading.Thread(target=client, daemon=True)
    t.start()

    async def tick_until_done():
        for _ in range(500):
            if not t.is_alive():
                return
            await asyncio.sleep(0.02)

    loop.run_until_complete(tick_until_done())
    t.join(timeout=5)
    loop._core.listener_close(lid)
    assert "error" not in result, repr(result.get("error"))
    assert result.get("body", b"").endswith(b"late"), result.get("body")


def test_silent_tls_connection_is_torn_down_at_head_timeout(loop, certs):
    """A peer that connects to a TLS listener and never sends a
    ClientHello must be torn down at the head deadline. Staging a
    plaintext 408 that no cipher state can ever encrypt kept the socket
    and its receive slot alive forever -- one more staged 408 per sweep,
    free amplification for a silent client. Reported by Codex on PR #4."""
    server_ctx, _client_ctx = certs
    lid, port = listen_tls(loop, scope_echo_app, server_ctx, request_line_timeout=0.3)

    def sweep():
        if loop.is_closed():
            return
        loop._core.http_sweep()
        loop.call_later(0.05, sweep)

    loop.call_later(0.05, sweep)

    async def main():
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        try:
            data = await asyncio.wait_for(reader.read(), 5)
            assert data == b"", "plaintext bytes leaked into a TLS stream"
        except ConnectionResetError:
            pass  # an abortive close ends the connection just as well
        writer.close()

    loop.run_until_complete(main())
    loop._core.listener_close(lid)


def test_pathsend_over_tls(loop, certs, tmp_path):
    """ASGI Path Send on an HTTPS listener: the file goes through the
    engine's TLS like any body, large enough here to be read in chunks."""
    import os

    server_ctx, client_ctx = certs
    payload = os.urandom(2 * 1024 * 1024 + 5)
    path = tmp_path / "blob.bin"
    path.write_bytes(payload)

    async def app(scope, receive, send):
        assert scope["scheme"] == "https" and "http.response.pathsend" in scope["extensions"]
        headers = [(b"content-length", str(len(payload)).encode())]
        await send({"type": "http.response.start", "status": 200, "headers": headers})
        await send({"type": "http.response.pathsend", "path": str(path)})

    lid, port = listen_tls(loop, app, server_ctx)

    async def main():
        reader, writer = await asyncio.open_connection(
            "127.0.0.1", port, ssl=client_ctx, server_hostname="localhost"
        )
        for _ in range(2):  # and the connection is still good afterwards
            writer.write(b"GET / HTTP/1.1\r\nhost: localhost\r\n\r\n")
            await writer.drain()
            head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 10)
            assert head.startswith(b"HTTP/1.1 200")
            assert await asyncio.wait_for(reader.readexactly(len(payload)), 20) == payload
        writer.close()

    loop.run_until_complete(main())
    loop._core.listener_close(lid)



@pytest.mark.parametrize("size", [(256 << 10) - 1, 256 << 10, (256 << 10) + 1, 4 << 20])
def test_one_large_body_message_is_encrypted_whole_in_chunks(loop, certs, size):
    """A35: the staged plaintext of a response went to SSLObject.write in
    one call -- the body held four or five times over at once. It goes in
    256 KiB pieces now; each byte must still arrive once, in order."""
    server_ctx, client_ctx = certs
    payload = bytes((i * 31 + 7) % 251 for i in range(size))

    async def app(scope, receive, send):
        if scope["type"] != "http":
            return
        await receive()
        await send({
            "type": "http.response.start",
            "status": 200,
            "headers": [(b"content-length", str(size).encode())],
        })
        await send({"type": "http.response.body", "body": payload})

    lid, port = listen_tls(loop, app, server_ctx)

    async def main():
        reader, writer = await asyncio.open_connection(
            "127.0.0.1", port, ssl=client_ctx, server_hostname="localhost"
        )
        writer.write(b"GET / HTTP/1.1\r\nhost: localhost\r\n\r\n")
        await writer.drain()
        head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 15)
        assert b"200" in head.split(b"\r\n", 1)[0]
        body = await asyncio.wait_for(reader.readexactly(size), 30)
        writer.close()
        return body

    try:
        assert loop.run_until_complete(main()) == payload
    finally:
        loop._core.listener_close(lid)
