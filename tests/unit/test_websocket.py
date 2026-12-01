"""R-087 WebSockets (M4): RFC 6455 handshake + frames on the native
engine. The client side is hand-rolled here (masked frames, independent
accept-key check via hashlib), so the server implementation is tested
against the RFC, not against itself."""

import asyncio
import base64
import gc
import hashlib
import json
import os
import struct
import threading

import cadeloop
import pytest


@pytest.fixture()
def loop():
    lp = cadeloop.new_event_loop()
    asyncio.set_event_loop(lp)
    yield lp
    asyncio.set_event_loop(None)
    if not lp.is_closed():
        lp.close()


def listen(loop, app, **kw):
    lid, bound, _fd = loop._core.http_listen("127.0.0.1", 0, app, loop, **kw)
    return lid, bound[1]


# ---- client-side wire helpers ----------------------------------------- #

WS_GUID = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


def expect_accept(key: bytes) -> str:
    return base64.b64encode(hashlib.sha1(key + WS_GUID).digest()).decode()


def client_frame(opcode: int, payload: bytes, fin: bool = True) -> bytes:
    mask = os.urandom(4)
    head = bytes([(0x80 if fin else 0) | opcode])
    n = len(payload)
    if n < 126:
        head += bytes([0x80 | n])
    elif n <= 0xFFFF:
        head += bytes([0x80 | 126]) + struct.pack(">H", n)
    else:
        head += bytes([0x80 | 127]) + struct.pack(">Q", n)
    masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
    return head + mask + masked


async def read_server_frame(reader):
    """Server frames are unmasked."""
    h = await reader.readexactly(2)
    fin = bool(h[0] & 0x80)
    opcode = h[0] & 0x0F
    assert not h[1] & 0x80, "server frames must not be masked"
    n = h[1] & 0x7F
    if n == 126:
        n = struct.unpack(">H", await reader.readexactly(2))[0]
    elif n == 127:
        n = struct.unpack(">Q", await reader.readexactly(8))[0]
    payload = await reader.readexactly(n) if n else b""
    return fin, opcode, payload


async def handshake(port, path="/ws", extra=""):
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    key = base64.b64encode(os.urandom(16))
    writer.write(
        f"GET {path} HTTP/1.1\r\nhost: x\r\nupgrade: websocket\r\n"
        f"connection: Upgrade\r\nsec-websocket-version: 13\r\n"
        f"sec-websocket-key: {key.decode()}\r\n{extra}\r\n".encode()
    )
    await writer.drain()
    head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 5)
    return reader, writer, key, head


# ---- apps -------------------------------------------------------------- #


async def ws_echo_app(scope, receive, send):
    assert scope["type"] == "websocket"
    msg = await receive()
    assert msg["type"] == "websocket.connect"
    await send({"type": "websocket.accept"})
    while True:
        msg = await receive()
        if msg["type"] == "websocket.disconnect":
            return
        if msg.get("text") is not None:
            await send({"type": "websocket.send", "text": "echo:" + msg["text"]})
        else:
            await send({"type": "websocket.send", "bytes": b"echo:" + msg["bytes"]})


# ---- tests ------------------------------------------------------------- #


def test_handshake_echo_and_close(loop):
    lid, port = listen(loop, ws_echo_app)

    async def main():
        reader, writer, key, head = await handshake(port)
        status = head.split(b"\r\n", 1)[0]
        assert b"101" in status
        assert expect_accept(key).encode() in head  # independent SHA-1 check
        # text echo
        writer.write(client_frame(0x1, "héllo".encode()))
        await writer.drain()
        fin, op, payload = await asyncio.wait_for(read_server_frame(reader), 5)
        assert (fin, op) == (True, 0x1)
        assert payload.decode() == "echo:héllo"
        # binary echo
        writer.write(client_frame(0x2, b"\x00\x01\x02"))
        await writer.drain()
        _fin, op, payload = await asyncio.wait_for(read_server_frame(reader), 5)
        assert op == 0x2 and payload == b"echo:\x00\x01\x02"
        # close handshake: client close -> server echoes close, then EOF
        writer.write(client_frame(0x8, struct.pack(">H", 1000) + b"done"))
        await writer.drain()
        _fin, op, payload = await asyncio.wait_for(read_server_frame(reader), 5)
        assert op == 0x8 and struct.unpack(">H", payload[:2])[0] == 1000
        rest = await asyncio.wait_for(reader.read(), 5)
        assert rest == b""
        writer.close()

    loop.run_until_complete(main())
    loop._core.listener_close(lid)


def test_concurrent_ws_receives_each_get_a_message(loop):
    """Two receive() calls awaiting concurrently must each resolve with
    a distinct inbound message. Parking the second waiter used to
    displace the first future, whose awaiter then stayed pending
    forever. Reported on PR #1."""
    results = {}
    done = asyncio.Event()

    async def app(scope, receive, send):
        await receive()  # websocket.connect
        await send({"type": "websocket.accept"})
        r1, r2 = await asyncio.gather(receive(), receive())
        results["texts"] = sorted([r1["text"], r2["text"]])
        done.set()
        await send({"type": "websocket.close"})

    lid, port = listen(loop, app)

    async def main():
        reader, writer, _key, head = await handshake(port)
        assert b"101" in head.split(b"\r\n", 1)[0]
        writer.write(client_frame(0x1, b"a"))
        writer.write(client_frame(0x1, b"b"))
        await writer.drain()
        await asyncio.wait_for(done.wait(), 5)
        writer.close()

    loop.run_until_complete(main())
    assert results["texts"] == ["a", "b"]
    loop._core.listener_close(lid)


def test_ping_gets_pong_and_fragmentation(loop):
    lid, port = listen(loop, ws_echo_app)

    async def main():
        reader, writer, _key, _head = await handshake(port)
        writer.write(client_frame(0x9, b"beat"))  # ping
        await writer.drain()
        _fin, op, payload = await asyncio.wait_for(read_server_frame(reader), 5)
        assert (op, payload) == (0xA, b"beat")
        # fragmented text: "frag" + "mented"
        writer.write(client_frame(0x1, b"frag", fin=False))
        writer.write(client_frame(0x0, b"mented"))
        await writer.drain()
        _fin, op, payload = await asyncio.wait_for(read_server_frame(reader), 5)
        assert (op, payload) == (0x1, b"echo:fragmented")
        writer.close()

    loop.run_until_complete(main())
    loop._core.listener_close(lid)


def test_app_reject_before_accept_is_403(loop):
    async def reject_app(scope, receive, send):
        msg = await receive()
        assert msg["type"] == "websocket.connect"
        await send({"type": "websocket.close", "code": 1008})

    lid, port = listen(loop, reject_app)

    async def main():
        reader, writer, _key, head = await handshake(port)
        assert b"403" in head.split(b"\r\n", 1)[0]
        writer.close()

    loop.run_until_complete(main())
    loop._core.listener_close(lid)


def test_ws_scope_contents_and_subprotocol(loop):
    seen = {}

    async def scope_app(scope, receive, send):
        seen.update(scope)
        await receive()
        await send({"type": "websocket.accept", "subprotocol": "chat"})
        await send({"type": "websocket.close"})

    lid, port = listen(loop, scope_app)

    async def main():
        reader, writer, _key, head = await handshake(
            port, path="/room?x=1", extra="sec-websocket-protocol: chat, superchat\r\n"
        )
        assert b"101" in head.split(b"\r\n", 1)[0]
        assert b"sec-websocket-protocol: chat" in head
        writer.close()

    loop.run_until_complete(main())
    assert seen["type"] == "websocket"
    assert seen["scheme"] == "ws"
    assert seen["path"] == "/room"
    assert seen["query_string"] == b"x=1"
    assert seen["subprotocols"] == ["chat", "superchat"]
    assert "method" not in seen
    loop._core.listener_close(lid)


def test_starlette_websocket_route(loop):
    pytest.importorskip("starlette")
    from starlette.applications import Starlette
    from starlette.routing import WebSocketRoute

    async def ws(websocket):
        await websocket.accept()
        text = await websocket.receive_text()
        await websocket.send_text(f"st:{text}")
        await websocket.close(code=1000)

    app = Starlette(routes=[WebSocketRoute("/ws", ws)])
    lid, port = listen(loop, app)

    async def main():
        reader, writer, _key, head = await handshake(port)
        assert b"101" in head.split(b"\r\n", 1)[0]
        writer.write(client_frame(0x1, b"ping"))
        await writer.drain()
        _fin, op, payload = await asyncio.wait_for(read_server_frame(reader), 5)
        assert (op, payload) == (0x1, b"st:ping")
        _fin, op, payload = await asyncio.wait_for(read_server_frame(reader), 5)
        assert op == 0x8  # server-initiated close
        writer.close()

    loop.run_until_complete(main())
    loop._core.listener_close(lid)


def test_upgrade_headers_reject_crlf_injection(loop):
    """The 101 head is a real HTTP response: a CRLF smuggled through
    websocket.accept's `headers` or `subprotocol` must not forge frames.
    Reported by Codex review on PR #1 (the http.response.start guard did
    not cover this second serialization path)."""

    async def app(scope, receive, send):
        assert (await receive())["type"] == "websocket.connect"
        await send({
            "type": "websocket.accept",
            "headers": [(b"x-echo", b"a\r\nx-injected: yes")],
        })

    lid, port = listen(loop, app)

    async def main():
        _reader, writer, _key, head = await handshake(port)
        writer.close()
        return head

    head = loop.run_until_complete(main())
    assert b"x-injected" not in head.lower(), "header injection reached the wire"
    assert b"101" not in head.split(b"\r\n", 1)[0]
    loop._core.listener_close(lid)


def test_upgrade_subprotocol_rejects_crlf_injection(loop):
    async def app(scope, receive, send):
        assert (await receive())["type"] == "websocket.connect"
        await send({"type": "websocket.accept", "subprotocol": "chat\r\nx-injected: yes"})

    lid, port = listen(loop, app)

    async def main():
        _reader, writer, _key, head = await handshake(port)
        writer.close()
        return head

    head = loop.run_until_complete(main())
    assert b"x-injected" not in head.lower()
    assert b"101" not in head.split(b"\r\n", 1)[0]
    loop._core.listener_close(lid)


def test_valid_upgrade_headers_still_pass(loop):
    """The guard must not reject a legitimate accept with extras."""

    async def app(scope, receive, send):
        assert (await receive())["type"] == "websocket.connect"
        await send({
            "type": "websocket.accept",
            "subprotocol": "chat",
            "headers": [(b"x-app", b"cadeloop")],
        })

    lid, port = listen(loop, app)

    async def main():
        _reader, writer, _key, head = await handshake(port, extra="sec-websocket-protocol: chat\r\n")
        writer.close()
        return head

    head = loop.run_until_complete(main())
    assert b"101" in head.split(b"\r\n", 1)[0]
    assert b"sec-websocket-protocol: chat" in head.lower()
    assert b"x-app: cadeloop" in head.lower()
    loop._core.listener_close(lid)


@pytest.mark.parametrize(
    "key",
    [
        "",                          # empty
        "short",                     # not 24 chars
        "AAAAAAAAAAAAAAAAAAAAAAAA",  # 24 chars but no "==" terminator
        "not-base64-at-all!!!!!==",  # 24 chars, illegal alphabet
        base64.b64encode(os.urandom(8)).decode(),  # 8-byte nonce, not 16
    ],
)
def test_invalid_sec_websocket_key_is_rejected(loop, key):
    """RFC 6455 §4.1: the key is a base64-encoded 16-byte nonce. Accepting
    anything else hands out a 101 to a non-WebSocket client. Reported by
    Codex review on PR #1."""
    lid, port = listen(loop, ws_echo_app)

    async def main():
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(
            f"GET /ws HTTP/1.1\r\nhost: x\r\nupgrade: websocket\r\n"
            f"connection: Upgrade\r\nsec-websocket-version: 13\r\n"
            f"sec-websocket-key: {key}\r\n\r\n".encode()
        )
        await writer.drain()
        head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 5)
        writer.close()
        return head

    head = loop.run_until_complete(main())
    assert b"101" not in head.split(b"\r\n", 1)[0], f"bad key {key!r} was upgraded"
    loop._core.listener_close(lid)


@pytest.mark.parametrize("code", [1004, 1005, 1006, 1015, 999, 5000, 0])
def test_reserved_close_codes_are_rejected(loop, code):
    """RFC 6455 §7.4: 1005/1006/1015 never appear on the wire and 1004 is
    reserved, so a peer must treat a close frame carrying one as a
    protocol error rather than the shutdown the app asked for. Reported by
    Codex review on PR #1."""

    async def app(scope, receive, send):
        assert (await receive())["type"] == "websocket.connect"
        await send({"type": "websocket.accept"})
        await send({"type": "websocket.close", "code": code})

    lid, port = listen(loop, app)

    async def main():
        reader, writer, _key, head = await handshake(port)
        assert b"101" in head.split(b"\r\n", 1)[0]
        frames = []
        try:
            while True:
                frames.append(await asyncio.wait_for(read_server_frame(reader), 5))
        except (asyncio.IncompleteReadError, asyncio.TimeoutError, OSError):
            pass
        writer.close()
        return frames

    frames = loop.run_until_complete(main())
    for _fin, op, payload in frames:
        if op == 0x8 and len(payload) >= 2:
            got = struct.unpack(">H", payload[:2])[0]
            assert got != code, f"reserved code {code} reached the wire"
    loop._core.listener_close(lid)


def test_valid_close_code_still_passes(loop):
    async def app(scope, receive, send):
        assert (await receive())["type"] == "websocket.connect"
        await send({"type": "websocket.accept"})
        await send({"type": "websocket.close", "code": 1001, "reason": "going away"})

    lid, port = listen(loop, app)

    async def main():
        reader, writer, _key, head = await handshake(port)
        _fin, op, payload = await asyncio.wait_for(read_server_frame(reader), 5)
        writer.close()
        return op, payload

    op, payload = loop.run_until_complete(main())
    assert op == 0x8
    assert struct.unpack(">H", payload[:2])[0] == 1001
    assert payload[2:] == b"going away"
    loop._core.listener_close(lid)


def test_pre_accept_flood_is_bounded(loop):
    """An app may do arbitrary work before websocket.accept (auth, a
    database round-trip) and a client is free to stream during that
    window. Buffering it without a cap lets one connection grow
    ws_trailing until the worker dies. Reported by Codex review on PR #1.

    Note the client cannot use handshake() here: the 101 is not sent until
    the app accepts, which is exactly the window under test."""
    release = asyncio.Event()

    async def app(scope, receive, send):
        assert (await receive())["type"] == "websocket.connect"
        await release.wait()  # never accepts while the client floods
        await send({"type": "websocket.accept"})

    lid, port = listen(loop, app)

    async def main():
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        key = base64.b64encode(os.urandom(16))
        writer.write(
            f"GET /ws HTTP/1.1\r\nhost: x\r\nupgrade: websocket\r\n"
            f"connection: Upgrade\r\nsec-websocket-version: 13\r\n"
            f"sec-websocket-key: {key.decode()}\r\n\r\n".encode()
        )
        await writer.drain()
        blob = client_frame(0x2, b"z" * 60000)
        try:
            for _ in range(40):  # ~2.4 MiB, well past the 1 MiB cap
                writer.write(blob)
                await writer.drain()
                await asyncio.sleep(0)
        except OSError:
            pass  # the server dropping us mid-flood IS the cap working
            # (Windows reports it as ConnectionAbortedError, POSIX as
            # ConnectionResetError/BrokenPipeError)
        # The cap must have closed the connection rather than buffering on.
        try:
            rest = await asyncio.wait_for(reader.read(), 5)
        except (OSError, asyncio.IncompleteReadError):
            rest = b""  # server dropped us, which is the point
        release.set()
        await asyncio.sleep(0.05)
        writer.close()
        return rest

    rest = loop.run_until_complete(main())
    assert b"101 Switching Protocols" not in rest, "flood was accepted, not capped"
    loop._core.listener_close(lid)


@pytest.mark.parametrize(
    "header",
    [
        b"sec-websocket-accept",
        b"sec-websocket-protocol",
        b"upgrade",
        b"connection",
        # Extensions are negotiated, not declared, and this engine
        # negotiates none: WsRx fails any frame with an RSV bit set. An
        # app advertising permessage-deflate therefore told the client to
        # compress and then killed the connection with 1002 on its first
        # data frame, which reads as a client bug. Reported by Codex.
        b"sec-websocket-extensions",
    ],
)
def test_reserved_upgrade_headers_are_rejected(loop, header):
    """The server generates the handshake fields itself; an app adding its
    own produces a 101 with conflicting duplicates that a compliant client
    may reject. Reported by Codex review on PR #1."""

    async def app(scope, receive, send):
        assert (await receive())["type"] == "websocket.connect"
        value = b"permessage-deflate" if header == b"sec-websocket-extensions" else b"x"
        await send({"type": "websocket.accept", "headers": [(header, value)]})

    lid, port = listen(loop, app)

    async def main():
        _reader, writer, _key, head = await handshake(port)
        writer.close()
        return head

    head = loop.run_until_complete(main())
    assert b"101" not in head.split(b"\r\n", 1)[0], head[:60]
    loop._core.listener_close(lid)


def test_sustained_traffic_does_not_stall_the_connection(loop):
    """The inbox budget must be decremented on BOTH delivery paths. An app
    already parked in receive() is woken through WsWake, not through
    HttpReceive.__call__, and that path did not subtract the message it
    delivered — so inbox_bytes only ever grew and reads paused for good
    after ~4 MiB, on a connection whose app had consumed everything.
    Reported by Codex review on PR #1; regression from my own inbox cap.

    The client waits for each echo before sending the next message. That
    is what forces the WsWake path: a flooding client keeps the inbox
    non-empty, so receive() takes the immediate path instead and the bug
    stays hidden."""

    async def app(scope, receive, send):
        assert (await receive())["type"] == "websocket.connect"
        await send({"type": "websocket.accept"})
        while True:
            msg = await receive()
            if msg["type"] == "websocket.disconnect":
                return
            await send({"type": "websocket.send", "bytes": b"ack"})

    lid, port = listen(loop, app)
    payload = b"m" * 60000
    n = 100  # 6 MiB total, well past the 4 MiB inbox budget

    async def main():
        reader, writer, _key, head = await handshake(port)
        assert b"101" in head.split(b"\r\n", 1)[0]
        acked = 0
        for _ in range(n):
            writer.write(client_frame(0x2, payload))
            await writer.drain()
            # Waiting for the ack guarantees the app is parked in
            # receive() with an empty inbox when the next message lands.
            _fin, op, _payload = await asyncio.wait_for(read_server_frame(reader), 5)
            assert op == 0x2
            acked += 1
        writer.close()
        return acked

    acked = loop.run_until_complete(main())
    assert acked == n, f"stalled after {acked} of {n} messages"
    loop._core.listener_close(lid)


def test_accept_rejects_a_subprotocol_the_client_did_not_offer(loop):
    """RFC 6455 4.1: the server may select one of the client's offers or
    none. Sending an unoffered one produced a handshake that looked clean
    on this side and made browsers fail the connection immediately -- a
    disconnect with nothing here to explain it."""

    async def app(scope, receive, send):
        assert (await receive())["type"] == "websocket.connect"
        await send({"type": "websocket.accept", "subprotocol": "superchat"})

    lid, port = listen(loop, app)

    async def main():
        _reader, writer, _key, head = await handshake(
            port, extra="sec-websocket-protocol: chat\r\n"
        )
        writer.close()
        return head

    head = loop.run_until_complete(main())
    assert b"101" not in head.split(b"\r\n", 1)[0], head[:80]
    assert b"superchat" not in head.lower(), head
    loop._core.listener_close(lid)


def test_accept_allows_selecting_none_of_the_offers(loop):
    """Declining every offer is explicitly permitted, and must not be
    confused with selecting an unoffered one."""

    async def app(scope, receive, send):
        assert (await receive())["type"] == "websocket.connect"
        await send({"type": "websocket.accept"})

    lid, port = listen(loop, app)

    async def main():
        _reader, writer, key, head = await handshake(
            port, extra="sec-websocket-protocol: chat, superchat\r\n"
        )
        writer.close()
        return key, head

    key, head = loop.run_until_complete(main())
    assert head.split(b"\r\n", 1)[0].endswith(b"101 Switching Protocols"), head[:80]
    assert expect_accept(key).encode() in head
    assert b"sec-websocket-protocol" not in head.lower(), head
    loop._core.listener_close(lid)


def test_accept_matches_an_offer_from_a_multi_value_header(loop):
    """The offer list the check reads must be the same one the app sees
    in its scope -- otherwise an app selecting straight out of its own
    scope gets rejected."""
    scopes = []

    async def app(scope, receive, send):
        scopes.append(scope["subprotocols"])
        assert (await receive())["type"] == "websocket.connect"
        await send({"type": "websocket.accept", "subprotocol": scope["subprotocols"][1]})

    lid, port = listen(loop, app)

    async def main():
        _reader, writer, _key, head = await handshake(
            port, extra="sec-websocket-protocol: chat,  superchat\r\n"
        )
        writer.close()
        return head

    head = loop.run_until_complete(main())
    assert scopes == [["chat", "superchat"]], scopes
    assert head.split(b"\r\n", 1)[0].endswith(b"101 Switching Protocols"), head[:80]
    assert b"sec-websocket-protocol: superchat" in head.lower(), head
    loop._core.listener_close(lid)


def test_a_late_receive_still_reports_a_websocket_disconnect(loop):
    """When the peer closes while the app is busy on unrelated work rather
    than parked in receive(), the close is answered and the connection
    torn down before the app calls receive() again. That missing-entry
    branch returned `http.disconnect` -- the wrong event type for a
    WebSocket scope, which a validating app rejects -- and lost the close
    code the peer had sent. Reported by Codex on PR #1."""
    seen = []
    done = threading.Event()

    async def app(scope, receive, send):
        assert scope["type"] == "websocket"
        assert (await receive())["type"] == "websocket.connect"
        await send({"type": "websocket.accept"})
        # Busy elsewhere while the close frame arrives and is answered:
        # by the time we ask, the connection is gone.
        await asyncio.sleep(0.4)
        seen.append(await receive())
        done.set()

    lid, port = listen(loop, app)

    async def main():
        reader, writer, _key, head = await handshake(port)
        assert b"101" in head.split(b"\r\n", 1)[0]
        writer.write(client_frame(0x8, (4321).to_bytes(2, "big")))
        await writer.drain()
        for _ in range(60):
            await asyncio.sleep(0.05)
            if done.is_set():
                break
        writer.close()

    loop.run_until_complete(main())
    loop._core.listener_close(lid)

    assert seen, "the app never got its late receive"
    assert seen[0]["type"] == "websocket.disconnect", seen[0]
    assert seen[0]["code"] == 4321, seen[0]


def test_empty_frames_still_count_against_the_inbox_budget(loop):
    """WS_MAX_INBOX charged payload bytes only. Zero-length text and
    binary frames are perfectly valid and cost nothing under a byte-only
    budget, so an endpoint whose app is slow to call receive() could be
    fed an unlimited stream of them -- the read pause never engaged and
    the queue grew until the worker died. Each message now carries a fixed
    charge, bounding the queue by depth as well as bytes. Reported by
    Codex on PR #1."""
    accepted = threading.Event()

    async def app(scope, receive, send):
        assert (await receive())["type"] == "websocket.connect"
        await send({"type": "websocket.accept"})
        accepted.set()
        # Never drains the inbox: this is the slow-app case.
        await asyncio.sleep(30)

    lid, port = listen(loop, app)
    paused = []

    async def main():
        _reader, writer, _key, head = await handshake(port)
        assert b"101" in head.split(b"\r\n", 1)[0]
        # Both ends of this connection live in THIS loop, so a recv op is
        # outstanding for each; the server's going away is the signal, not
        # the count reaching zero.
        baseline = loop.stats()["ops_by_target"]["recv"]
        assert baseline >= 2, baseline
        empty = client_frame(0x1, b"")
        # 4 MiB budget / 256-byte charge = 16384 messages; send well past
        # it in batches, checking whether the engine stopped reading.
        for _ in range(80):
            writer.write(empty * 500)
            await writer.drain()
            await asyncio.sleep(0.01)
            if loop.stats()["ops_by_target"]["recv"] < baseline:
                paused.append(True)
                break
        writer.close()

    loop.run_until_complete(main())
    loop._core.listener_close(lid)
    assert accepted.is_set()
    assert paused, (
        "40000 empty frames did not engage the inbox read pause; the queue is "
        "bounded by payload bytes alone"
    )


@pytest.mark.parametrize(
    "extra, expect_101",
    [
        # RFC 7230 6.7: Upgrade is a comma-separated token list, and may
        # arrive split across repeated fields. Comparing the whole value
        # for equality rejected both shapes, so any client or intermediary
        # offering a second upgrade option got a 400. Reported by Codex.
        (b"upgrade: websocket\r\n", True),
        (b"upgrade: h2c, websocket\r\n", True),
        (b"upgrade: websocket, h2c\r\n", True),
        # This order is the one that caught the overwrite: the later
        # field used to replace an earlier matching one outright.
        (b"upgrade: websocket\r\nupgrade: h2c\r\n", True),
        # No websocket among the offers: not an upgrade this server makes,
        # so the request is the plain HTTP request it also is.
        (b"upgrade: h2c\r\n", False),
    ],
)
def test_upgrade_is_parsed_as_a_token_list(loop, extra, expect_101):
    async def app(scope, receive, send):
        if scope["type"] == "http":
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"plain"})
            return
        assert (await receive())["type"] == "websocket.connect"
        await send({"type": "websocket.accept"})

    lid, port = listen(loop, app)

    async def main():
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        key = base64.b64encode(os.urandom(16))
        writer.write(
            b"GET /ws HTTP/1.1\r\nhost: x\r\nconnection: Upgrade\r\n"
            b"sec-websocket-version: 13\r\nsec-websocket-key: " + key + b"\r\n"
            + extra + b"\r\n"
        )
        await writer.drain()
        head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 5)
        writer.close()
        return head

    head = loop.run_until_complete(main())
    loop._core.listener_close(lid)
    status = head.split(b"\r\n", 1)[0]
    assert status == (b"HTTP/1.1 101 Switching Protocols" if expect_101 else b"HTTP/1.1 200 OK"), head[:80]


# ---- concurrent sends under write backpressure ------------------------- #

FILL = "f" * 65536  # one frame of the default high-water mark


def _parked_senders_app(n, outcome, parked, done, keep_refs=True, collect=False):
    """An app that drives one connection over its high-water mark, then
    has `n` more sends in flight on it at once.

    A filler task streams frames at a client that has stopped reading
    until its send() parks (no progress for 0.3s); `n` sender tasks then
    each send one small frame, which parks too since the queue is still
    over the mark. Every task that gets back from `await send(...)` is
    recorded in `outcome`; `done` is set when all n + 1 have."""

    async def app(scope, receive, send):
        assert (await receive())["type"] == "websocket.connect"
        await send({"type": "websocket.accept"})
        state = {"stop": False, "filled": 0}

        def returned(who):
            outcome.append(who)
            if len(outcome) == n + 1:
                done.set()

        async def filler():
            while not state["stop"]:
                await send({"type": "websocket.send", "text": FILL})
                state["filled"] += 1
            returned("filler")

        async def sender(i):
            await send({"type": "websocket.send", "text": f"m{i}"})
            returned(i)

        tasks = [asyncio.ensure_future(filler())]
        seen = -1
        while state["filled"] != seen:
            seen = state["filled"]
            await asyncio.sleep(0.3)
        state["stop"] = True
        tasks += [asyncio.ensure_future(sender(i)) for i in range(n)]
        if not keep_refs:
            # Fire-and-forget: the loop holds no strong reference to a
            # task, so only the connection keeps a parked sender alive.
            del tasks
        await asyncio.sleep(0.05)  # let every sender reach its await
        if collect:
            gc.collect()
            gc.collect()
        parked.set()
        try:
            await asyncio.wait_for(done.wait(), 5)
        except asyncio.TimeoutError:
            pass
        try:
            await send({"type": "websocket.close"})
        except (OSError, RuntimeError):
            pass  # the teardown test has already dropped the connection

    return app


async def _read_until_close(reader):
    while True:
        _fin, op, payload = await asyncio.wait_for(read_server_frame(reader), 10)
        if op == 0x8:
            return


def test_concurrent_ws_sends_all_resume_after_backpressure(loop):
    """Several websocket.send calls in flight on one socket past its
    high-water mark must each get back from their await once the queue
    drains. The drain waiter was a single slot: each parked send
    displaced the previous one's future and dropped it unresolved, so
    every frame was written but only the last sender resumed -- the rest
    hung until the app's own timeout."""
    n = 4
    outcome = []
    parked, done = asyncio.Event(), asyncio.Event()
    lid, port = listen(loop, _parked_senders_app(n, outcome, parked, done))

    async def main():
        reader, writer, _key, head = await handshake(port)
        assert b"101" in head.split(b"\r\n", 1)[0]
        await asyncio.wait_for(parked.wait(), 30)  # the client reads nothing until here
        await _read_until_close(reader)
        writer.close()

    loop.run_until_complete(main())
    loop._core.listener_close(lid)
    assert sorted(outcome, key=str) == sorted(["filler", *range(n)], key=str), outcome


def test_parked_ws_senders_survive_garbage_collection(loop):
    """A sender parked on backpressure is reachable only through the
    connection holding its drain future: asyncio keeps no strong reference
    to a task. A displaced, dropped future left the task and its future in
    a cycle of their own, and the collector destroyed the still-pending
    task ("Task was destroyed but it is pending!")."""
    n = 4
    outcome, reports = [], []
    parked, done = asyncio.Event(), asyncio.Event()
    loop.set_exception_handler(lambda _loop, ctx: reports.append(ctx.get("message")))
    app = _parked_senders_app(n, outcome, parked, done, keep_refs=False, collect=True)
    lid, port = listen(loop, app)

    async def main():
        reader, writer, _key, head = await handshake(port)
        assert b"101" in head.split(b"\r\n", 1)[0]
        await asyncio.wait_for(parked.wait(), 30)
        await _read_until_close(reader)
        writer.close()

    loop.run_until_complete(main())
    loop._core.listener_close(lid)
    assert not [r for r in reports if "destroyed but it is pending" in str(r)], reports
    assert sorted(outcome, key=str) == sorted(["filler", *range(n)], key=str), outcome


def test_parked_ws_senders_are_all_released_when_the_connection_dies(loop):
    """A connection torn down with several sends parked on it will never
    drain: every one of them must be released, not just the last."""
    n = 4
    outcome = []
    parked, done = asyncio.Event(), asyncio.Event()
    lid, port = listen(loop, _parked_senders_app(n, outcome, parked, done))

    async def main():
        _reader, writer, _key, head = await handshake(port)
        assert b"101" in head.split(b"\r\n", 1)[0]
        await asyncio.wait_for(parked.wait(), 30)
        writer.transport.abort()
        await asyncio.wait_for(done.wait(), 5)

    try:
        loop.run_until_complete(main())
    except asyncio.TimeoutError:
        pass
    loop._core.listener_close(lid)
    assert sorted(outcome, key=str) == sorted(["filler", *range(n)], key=str), outcome


# ---- receivers and senders while the socket goes away ------------------ #


def test_a_receiver_whose_wake_outlives_its_connection_is_released(loop):
    """A receive() handed a wake must be answered even when its connection
    is torn down before the wake is dispatched. Graceful shutdown queues
    the wake outside a tick; a callback already queued -- here the handler
    waking to publish, refused because the socket is closing -- can tear
    the connection down first. The wake's re-park then found no connection
    and dropped the future: receive() pending for good, and its task
    destroyed by the collector while pending."""
    from cadeloop.server import _drain_connections

    got, reports = [], []
    loop.set_exception_handler(lambda _loop, ctx: reports.append(ctx.get("message")))
    parked, publish = asyncio.Event(), asyncio.Event()
    readers = []

    async def app(scope, receive, send):
        assert (await receive())["type"] == "websocket.connect"
        await send({"type": "websocket.accept"})

        async def reader():
            waiter = receive()  # parks: nothing has arrived
            parked.set()
            got.append(await waiter)

        readers.append(asyncio.ensure_future(reader()))
        await publish.wait()
        await send({"type": "websocket.send", "text": "news"})

    lid, port = listen(loop, app)

    async def connect():
        _reader, writer, _key, head = await handshake(port)
        assert b"101" in head.split(b"\r\n", 1)[0]
        await asyncio.wait_for(parked.wait(), 5)
        return writer

    writer = loop.run_until_complete(connect())
    loop._core.listener_close(lid)
    publish.set()  # a wakeup already queued when the stop arrives
    _drain_connections(loop, 1.0)
    loop.run_until_complete(asyncio.wait(readers, timeout=2))
    writer.close()
    assert got == [{"type": "websocket.disconnect", "code": 1012}], got
    assert not [r for r in reports if "destroyed but it is pending" in str(r)], reports


def test_receivers_left_when_the_handler_returns_get_websocket_disconnect(loop):
    """A receive() still parked in a background task when the handler
    returns (or raises) was answered {"type": "http.disconnect"} -- an
    HTTP event, without a close code, on a websocket scope (Starlette's
    WebSocket.receive rejects it)."""
    got, readers = [], []

    async def app(scope, receive, send):
        assert (await receive())["type"] == "websocket.connect"
        await send({"type": "websocket.accept"})

        async def reader():
            got.append(await receive())

        readers.append(asyncio.ensure_future(reader()))
        await asyncio.sleep(0)  # the reader parks
        if scope["path"] == "/raises":
            raise ValueError("handler failed")

    loop.set_exception_handler(lambda _loop, _ctx: None)
    lid, port = listen(loop, app)

    async def main(path):
        reader, writer, _key, head = await handshake(port, path)
        assert b"101" in head.split(b"\r\n", 1)[0]
        while (await asyncio.wait_for(read_server_frame(reader), 5))[1] != 0x8:
            pass
        writer.close()
        await asyncio.wait(readers[-1:], timeout=5)

    for path in ("/returns", "/raises"):
        loop.run_until_complete(main(path))
    loop._core.listener_close(lid)
    assert [m["type"] for m in got] == ["websocket.disconnect"] * 2, got
    assert all(isinstance(m.get("code"), int) for m in got), got


def test_a_send_on_a_socket_closing_under_the_app_raises_oserror(loop):
    """ASGI asks a send() on a closed connection to raise an OSError
    subclass, as it does once the connection is torn down. In between --
    the peer's close frame read, or a graceful shutdown's 1012 sent -- the
    socket is `closing` while the handler can still send, and that send
    raised RuntimeError, the error for the application's own protocol
    violations (Starlette maps only OSError to WebSocketDisconnect). A
    send after the application's own close is still that violation."""
    from cadeloop.server import _drain_connections

    errors = {}

    async def app(scope, receive, send):
        assert (await receive())["type"] == "websocket.connect"
        await send({"type": "websocket.accept"})
        if scope["path"] == "/own-close":
            await send({"type": "websocket.close"})
        else:
            msg = await receive()  # the shutdown's websocket.disconnect
            assert msg == {"type": "websocket.disconnect", "code": 1012}, msg
        try:
            await send({"type": "websocket.send", "text": "late"})
        except Exception as exc:  # noqa: BLE001
            errors[scope["path"]] = exc

    lid, port = listen(loop, app)

    async def own_close():
        reader, writer, _key, _head = await handshake(port, "/own-close")
        await asyncio.wait_for(reader.read(), 5)
        writer.close()

    loop.run_until_complete(own_close())

    async def connect():
        _reader, writer, _key, head = await handshake(port, "/shutdown")
        assert b"101" in head.split(b"\r\n", 1)[0]
        return writer

    writer = loop.run_until_complete(connect())
    loop._core.listener_close(lid)
    _drain_connections(loop, 1.0)
    writer.close()
    assert isinstance(errors.get("/shutdown"), OSError), errors
    assert isinstance(errors.get("/own-close"), RuntimeError), errors


def test_a_receive_cancelled_before_it_runs_loses_no_message(loop):
    """receive() takes its message when called, not when awaited. A task
    wrapping it that was cancelled before its first step (an aborted task
    group; wait_for(receive(), 0) on 3.11) dropped the awaitable, and the
    message with it: the next receive() never saw it."""
    got = []
    queued = asyncio.Event()

    async def app(scope, receive, send):
        assert (await receive())["type"] == "websocket.connect"
        await send({"type": "websocket.accept"})
        await queued.wait()  # "hello" is waiting in the inbox now
        t = asyncio.ensure_future(receive())
        t.cancel()  # before it ever ran
        try:
            await t
        except asyncio.CancelledError:
            pass
        got.append(await asyncio.wait_for(receive(), 2))
        await send({"type": "websocket.close"})

    lid, port = listen(loop, app)

    async def main():
        reader, writer, _key, head = await handshake(port)
        assert b"101" in head.split(b"\r\n", 1)[0]
        writer.write(client_frame(0x1, b"hello") + client_frame(0x9, b"ping"))
        await writer.drain()
        # The pong is answered after "hello" was read: it is queued.
        _fin, op, _payload = await asyncio.wait_for(read_server_frame(reader), 5)
        assert op == 0xA, op
        queued.set()
        await asyncio.wait_for(reader.read(), 5)
        writer.close()

    loop.run_until_complete(main())
    loop._core.listener_close(lid)
    assert got == [{"type": "websocket.receive", "text": "hello"}], got


def _cancelled_after_wake_app(got, cancel_self):
    """An app whose receive() is woken for "m1" and cancelled before its task
    resumes -- what asyncio.timeout firing in the frame's own tick does.
    ``cancel_self``: the cancelled receive() is the handler's own (the eager
    driver, with eager tasks on); otherwise a Task the handler runs it in."""

    async def app(scope, receive, send):
        assert (await receive())["type"] == "websocket.connect"
        await send({"type": "websocket.accept"})
        if cancel_self:
            me = asyncio.current_task()

            async def canceller():
                while True:
                    w = getattr(me, "_fut_waiter", None)
                    if w is not None and w.done():
                        me.cancel()
                        return
                    await asyncio.sleep(0)

            asyncio.ensure_future(canceller())
            await send({"type": "websocket.send", "text": "ready"})
            try:
                got.append(("got", (await receive()).get("text")))
            except asyncio.CancelledError:
                got.append(("cancelled",))
        else:

            async def recv():
                return await receive()

            t = asyncio.ensure_future(recv())
            await asyncio.sleep(0)  # t parks on its waiter
            await send({"type": "websocket.send", "text": "ready"})
            while not t.done():
                w = getattr(t, "_fut_waiter", None)
                if w is not None and w.done():
                    break
                await asyncio.sleep(0)
            t.cancel()
            try:
                got.append(("got", (await t).get("text")))
            except asyncio.CancelledError:
                got.append(("cancelled",))
        got.append((await asyncio.wait_for(receive(), 2)).get("text"))
        await send({"type": "websocket.close"})

    return app


@pytest.mark.parametrize("cancel_self", [True, False], ids=["driver", "task"])
@pytest.mark.parametrize("eager", [True, False])
def test_a_receive_cancelled_after_its_wake_loses_no_message(loop, eager, cancel_self):
    """A receive() parked for a message was resolved WITH the message when
    the frame arrived. Cancelled after that but before its task resumed --
    asyncio.timeout or an anyio deadline expiring in the frame's own tick --
    it dropped the message along with the future, and the next receive()
    got the one after it: a receive loop under a 10 ms timeout lost ~2% of
    a 1500-message stream. A wake now only wakes, and receive() takes the
    message once it resumes (asyncio.Queue.get's discipline)."""
    got = []
    lid, port = listen(loop, _cancelled_after_wake_app(got, cancel_self), eager=eager)

    async def main():
        reader, writer, _key, head = await handshake(port)
        assert b"101" in head.split(b"\r\n", 1)[0]
        _fin, op, payload = await asyncio.wait_for(read_server_frame(reader), 5)
        assert (op, payload) == (0x1, b"ready")
        writer.write(client_frame(0x1, b"m1"))
        await writer.drain()
        await asyncio.sleep(0.3)
        writer.write(client_frame(0x1, b"m2"))
        await writer.drain()
        await asyncio.wait_for(reader.read(), 5)
        writer.close()

    loop.run_until_complete(main())
    loop._core.listener_close(lid)
    assert got == [("cancelled",), "m1"], got


# ---- outbound payloads: borrowed, and large ones sent by reference ----- #


def _patterned(n, seed=0):
    block = bytes((seed + i * 7 + (i >> 8) * 13) % 251 for i in range(4099))
    return (block * (n // len(block) + 1))[:n]


def test_outbound_messages_of_every_size_arrive_as_sent(loop):
    """websocket.send builds its frame from the message's own storage, and
    a bytes payload of 16 KiB or more goes out from the bytes object
    itself behind a header-only buffer. Sizes on both sides of that
    threshold and of each frame-length encoding, interleaved with text,
    in one stream: any byte out of place shows."""
    sizes = [0, 1, 125, 126, 16383, 16384, 65535, 65536, 70_001, 300_000]
    texts = ["", "plain ascii", "naïve — ☃ \U0001f600", "x" * 20_000, "é" * 40_000]

    async def app(scope, receive, send):
        await receive()
        await send({"type": "websocket.accept"})
        for i, n in enumerate(sizes):
            await send({"type": "websocket.send", "bytes": _patterned(n, i)})
            await send({"type": "websocket.send", "text": texts[i % len(texts)]})
        await send({"type": "websocket.send", "bytes": bytearray(_patterned(70_000, 99))})
        await send({"type": "websocket.send", "bytes": memoryview(_patterned(70_000, 98))})
        await send({"type": "websocket.close", "code": 1000})

    lid, port = listen(loop, app)

    async def main():
        reader, writer, _key, head = await handshake(port)
        assert head.startswith(b"HTTP/1.1 101")
        got = []
        while True:
            fin, opcode, payload = await asyncio.wait_for(read_server_frame(reader), 10)
            assert fin
            if opcode == 0x8:
                break
            got.append((opcode, payload))
        writer.close()
        return got

    got = loop.run_until_complete(main())
    want = []
    for i, n in enumerate(sizes):
        want.append((0x2, _patterned(n, i)))
        want.append((0x1, texts[i % len(texts)].encode()))
    want.append((0x2, _patterned(70_000, 99)))
    want.append((0x2, _patterned(70_000, 98)))
    assert len(got) == len(want)
    for i, (g, w) in enumerate(zip(got, want, strict=True)):
        assert g[0] == w[0], f"message {i}: opcode {g[0]}"
        assert g[1] == w[1], f"message {i}: {len(g[1])} bytes, expected {len(w[1])}"
    loop._core.listener_close(lid)


def test_large_outbound_messages_survive_a_slow_reader(loop):
    """Large frames queue behind a client that reads slowly, each sent a
    piece at a time from a bytes object the app no longer holds."""
    count, size = 24, 200_000
    digests = [hashlib.sha256(_patterned(size, i)).hexdigest() for i in range(count)]

    async def app(scope, receive, send):
        await receive()
        await send({"type": "websocket.accept"})
        for i in range(count):
            await send({"type": "websocket.send", "bytes": _patterned(size, i)})
            gc.collect()
        await send({"type": "websocket.close", "code": 1000})

    lid, port = listen(loop, app)

    async def main():
        reader, writer, _key, _head = await handshake(port)
        seen = []
        while True:
            fin, opcode, payload = await asyncio.wait_for(read_server_frame(reader), 10)
            if opcode == 0x8:
                break
            seen.append(hashlib.sha256(payload).hexdigest())
            await asyncio.sleep(0.002)  # let the server's queue back up
        writer.close()
        return seen

    assert loop.run_until_complete(main()) == digests
    loop._core.listener_close(lid)


def test_send_rejects_a_text_that_is_not_a_str(loop):
    errors = []

    async def app(scope, receive, send):
        await receive()
        await send({"type": "websocket.accept"})
        try:
            await send({"type": "websocket.send", "text": b"bytes, not str"})
        except TypeError as e:
            errors.append(e)
        await send({"type": "websocket.send", "text": "still usable"})
        await send({"type": "websocket.close", "code": 1000})

    lid, port = listen(loop, app)

    async def main():
        reader, writer, _key, _head = await handshake(port)
        _fin, opcode, payload = await asyncio.wait_for(read_server_frame(reader), 5)
        writer.close()
        return opcode, payload

    assert loop.run_until_complete(main()) == (0x1, b"still usable")
    assert errors, "a non-str text was accepted"
    loop._core.listener_close(lid)


# --------------------------------------------------------------------- #
# permessage-deflate (RFC 7692), opt-in: Config.ws_compression           #
# --------------------------------------------------------------------- #

OFFER = "sec-websocket-extensions: permessage-deflate; client_max_window_bits\r\n"
ACCEPTED = (
    b"sec-websocket-extensions: permessage-deflate; server_no_context_takeover; client_no_context_takeover"
)


def _deflate(payload: bytes) -> bytes:
    """A message payload the way a permessage-deflate sender makes it."""
    import zlib

    z = zlib.compressobj(wbits=-15)
    out = z.compress(payload) + z.flush(zlib.Z_SYNC_FLUSH)
    assert out.endswith(b"\x00\x00\xff\xff")
    return out[:-4]


def _inflate(payload: bytes) -> bytes:
    import zlib

    return zlib.decompressobj(wbits=-15).decompress(payload + b"\x00\x00\xff\xff")


def _rsv1(frame: bytes) -> bytes:
    return bytes([frame[0] | 0x40]) + frame[1:]


async def _read_raw_frame(reader):
    """(first byte, payload) of one server frame, reserved bits and all."""
    h = await reader.readexactly(2)
    n = h[1] & 0x7F
    if n == 126:
        n = struct.unpack(">H", await reader.readexactly(2))[0]
    elif n == 127:
        n = struct.unpack(">Q", await reader.readexactly(8))[0]
    return h[0], (await reader.readexactly(n) if n else b"")


def test_compression_is_not_negotiated_unless_enabled(loop):
    lid, port = listen(loop, ws_echo_app)

    async def main():
        reader, writer, _key, head = await handshake(port, extra=OFFER)
        assert b" 101 " in head.split(b"\r\n", 1)[0] and b"sec-websocket-extensions" not in head.lower()
        # ...and so a compressed frame is a protocol error, as before.
        writer.write(_rsv1(client_frame(0x1, _deflate(b"hello"))))
        first, payload = await asyncio.wait_for(_read_raw_frame(reader), 5)
        assert first & 0x0F == 0x8 and struct.unpack(">H", payload[:2])[0] == 1002
        writer.close()

    loop.run_until_complete(main())
    loop._core.listener_close(lid)


def test_compression_is_offered_back_and_used_in_both_directions(loop):
    loop._core.set_ws_compression(True)
    lid, port = listen(loop, ws_echo_app)
    text = json.dumps([{"id": i, "name": f"item-{i}", "ok": i % 2 == 0} for i in range(200)])
    noise = os.urandom(5000)

    async def main():
        reader, writer, _key, head = await handshake(port, extra=OFFER)
        assert ACCEPTED in head.lower(), head
        # A compressed text message in, the echo out: compressed too,
        # since it is long enough and shrinks.
        writer.write(_rsv1(client_frame(0x1, _deflate(text.encode()))))
        first, payload = await asyncio.wait_for(_read_raw_frame(reader), 5)
        assert first == 0x80 | 0x40 | 0x1, hex(first)
        assert len(payload) < len(text) // 3
        assert _inflate(payload).decode() == "echo:" + text
        # Short messages are sent as they are, and may be received so.
        writer.write(client_frame(0x1, b"hi"))
        assert await asyncio.wait_for(_read_raw_frame(reader), 5) == (0x80 | 0x1, b"echo:hi")
        writer.write(_rsv1(client_frame(0x1, _deflate(b"hi"))))
        assert await asyncio.wait_for(_read_raw_frame(reader), 5) == (0x80 | 0x1, b"echo:hi")
        # Data that does not compress is not sent compressed.
        writer.write(client_frame(0x2, noise))
        assert await asyncio.wait_for(_read_raw_frame(reader), 5) == (0x80 | 0x2, b"echo:" + noise)
        # A compressed message may be fragmented; RSV1 is on the first
        # frame only.
        z = _deflate(text.encode())
        writer.write(_rsv1(client_frame(0x1, z[:100], fin=False)) + client_frame(0x0, z[100:]))
        first, payload = await asyncio.wait_for(_read_raw_frame(reader), 5)
        assert first & 0x40 and _inflate(payload).decode() == "echo:" + text
        writer.close()

    loop.run_until_complete(main())
    loop._core.listener_close(lid)


def test_a_message_too_large_to_be_worth_compressing_is_sent_as_it_is(loop):
    loop._core.set_ws_compression(True)
    big = "x" * (1024 * 1024 + 1)  # compresses to nothing, and is over the size compressed on the loop

    async def app(scope, receive, send):
        await receive()
        await send({"type": "websocket.accept"})
        await send({"type": "websocket.send", "text": big})
        await send({"type": "websocket.send", "text": big[: 1024 * 1024]})
        await receive()

    lid, port = listen(loop, app)

    async def main():
        reader, writer, _key, _head = await handshake(port, extra=OFFER)
        first, payload = await asyncio.wait_for(_read_raw_frame(reader), 10)
        assert first == 0x80 | 0x1 and payload == big.encode()
        first, payload = await asyncio.wait_for(_read_raw_frame(reader), 10)
        assert first == 0x80 | 0x40 | 0x1 and len(payload) < 20_000
        assert _inflate(payload) == big[: 1024 * 1024].encode()
        writer.close()

    loop.run_until_complete(main())
    loop._core.listener_close(lid)


def _deflate_many(payload: bytes, pieces: int) -> bytes:
    """`payload` repeated `pieces` times, compressed without ever holding
    the whole of it."""
    import zlib

    z = zlib.compressobj(wbits=-15)
    out = b"".join(z.compress(payload) for _ in range(pieces)) + z.flush(zlib.Z_SYNC_FLUSH)
    return out[:-4]


@pytest.mark.parametrize(
    ("make", "code"),
    [
        # 64 MiB of zeros in a few tens of kilobytes: the limit is on what
        # a message inflates to, enforced while it inflates.
        (lambda: _deflate_many(bytes(1 << 20), 64), 1009),
        (lambda: b"\x07\x00\x00\x00", 1007),  # not DEFLATE (a reserved block type)
        (lambda: _deflate(b"\xff\xfe not utf-8"), 1007),  # inflates, but is not text
    ],
    ids=["bomb", "garbage", "bad-utf8"],
)
def test_a_bad_compressed_message_fails_the_connection(loop, make, code):
    loop._core.set_ws_compression(True)
    got = []

    async def app(scope, receive, send):
        await receive()
        await send({"type": "websocket.accept"})
        while True:
            msg = await receive()
            got.append(msg)
            if msg["type"] == "websocket.disconnect":
                return

    lid, port = listen(loop, app)

    async def main():
        reader, writer, _key, _head = await handshake(port, extra=OFFER)
        payload = make()
        assert len(payload) < 200_000
        # A good message behind the bad one, in the same write: it must
        # not be delivered.
        writer.write(_rsv1(client_frame(0x1, payload)) + client_frame(0x1, b"after"))
        first, close = await asyncio.wait_for(_read_raw_frame(reader), 10)
        assert first & 0x0F == 0x8 and struct.unpack(">H", close[:2])[0] == code
        await asyncio.sleep(0.05)
        writer.close()

    loop.run_until_complete(main())
    assert got == [{"type": "websocket.disconnect", "code": code}]
    loop._core.listener_close(lid)


def _rss_bytes():
    """Resident memory of this process, where /proc says (Linux)."""
    try:
        with open("/proc/self/statm") as f:
            return int(f.read().split()[1]) * os.sysconf("SC_PAGE_SIZE")
    except (OSError, ValueError, IndexError):
        return None


def test_compressed_messages_are_inflated_only_as_fast_as_the_app_takes_them(loop):
    """A megabyte of one byte value deflates to about a kilobyte, so a
    single read from the network can hold dozens of messages that each
    inflate to the 1 MiB limit. The inbox budget (4 MiB of undelivered
    messages) used to be looked at once per read, after every message in
    it had been inflated: 48 KiB from the client became 48 MiB in the
    server before anything was held back, with the loop's thread busy
    inflating all the while -- per connection, and again for every read
    the client could get in. Messages are now inflated only while the
    inbox has room; the rest of a read waits, still compressed, and is
    admitted as the application takes what is ahead of it. Nothing is
    lost or reordered by the wait."""
    loop._core.set_ws_compression(True)
    count, size = 48, 1 << 20
    go = asyncio.Event()
    took = []

    async def app(scope, receive, send):
        assert (await receive())["type"] == "websocket.connect"
        await send({"type": "websocket.accept"})
        await go.wait()  # a slow application: nothing is taken while the client sends
        while True:
            message = await receive()
            if message["type"] != "websocket.receive":
                break
            data = message["bytes"]
            took.append((len(data), data[0], data[-1]))

    lid, port = listen(loop, app)
    grown = []

    async def main():
        reader, writer, _key, head = await handshake(port, extra=OFFER)
        assert ACCEPTED in head.lower(), head
        frames = [_rsv1(client_frame(0x2, _deflate(bytes([i]) * size))) for i in range(count)]
        assert max(map(len, frames)) < 1400, "a megabyte of one value is about a kilobyte on the wire"
        await asyncio.sleep(0.05)
        before = _rss_bytes()
        writer.write(b"".join(frames))
        await writer.drain()
        await asyncio.sleep(0.5)  # the server has read all of it, or all it is going to
        if before is not None:
            grown.append(_rss_bytes() - before)
        go.set()
        for _ in range(500):
            if len(took) == count:
                break
            await asyncio.sleep(0.01)
        writer.write(client_frame(0x8, struct.pack(">H", 1000)))
        await asyncio.wait_for(_read_until_close(reader), 5)
        writer.close()

    loop.run_until_complete(main())
    loop._core.listener_close(lid)
    assert took == [(size, i, i) for i in range(count)]
    # 4 MiB of budget and the message that crossed it, not all 48.
    assert not grown or grown[0] < 12 * size, f"{grown[0] / size:.0f} MiB held for {count} KiB received"


def test_the_websockets_library_negotiates_and_exchanges_compressed_messages(loop):
    """A real client, which offers permessage-deflate by default and
    compresses everything it sends."""
    websockets = pytest.importorskip("websockets")
    loop._core.set_ws_compression(True)
    lid, port = listen(loop, ws_echo_app)
    messages = ["hi", "x" * 5000, json.dumps(list(range(20000))), os.urandom(100_000), b"\x00" * 300_000]

    async def main():
        async with websockets.connect(f"ws://127.0.0.1:{port}/ws", max_size=None) as ws:
            extensions = [type(e).__name__ for e in ws.protocol.extensions]
            assert extensions == ["PerMessageDeflate"], extensions
            for message in messages:
                await ws.send(message)
                echoed = await asyncio.wait_for(ws.recv(), 10)
                prefix = "echo:" if isinstance(message, str) else b"echo:"
                assert echoed == prefix + message

    loop.run_until_complete(main())
    loop._core.listener_close(lid)


def test_the_websockets_library_still_works_without_compression(loop):
    websockets = pytest.importorskip("websockets")
    lid, port = listen(loop, ws_echo_app)

    async def main():
        async with websockets.connect(f"ws://127.0.0.1:{port}/ws") as ws:
            assert ws.protocol.extensions == []
            await ws.send("x" * 5000)
            assert await asyncio.wait_for(ws.recv(), 10) == "echo:" + "x" * 5000

    loop.run_until_complete(main())
    loop._core.listener_close(lid)



@pytest.mark.parametrize("eager", [True, False])
def test_a_late_receive_gets_the_messages_and_the_close_it_missed(loop, eager):
    """A37: what a WebSocket torn down under a busy application had left --
    its close code -- was kept in a 64-entry list of recent closes. Once
    64 other connections had closed, a late receive() got `http.disconnect`,
    not a WebSocket event at all (Starlette raises on it). And messages the
    peer sent before its close frame were dropped with the connection."""
    import struct

    gate = asyncio.Event()
    got = {}

    async def app(scope, receive, send):
        assert (await receive())["type"] == "websocket.connect"
        await send({"type": "websocket.accept"})
        if scope["path"] == "/slow":
            await gate.wait()  # busy elsewhere while the peer closes
            msgs = []
            for _ in range(3):
                msgs.append(await receive())
                if msgs[-1]["type"] != "websocket.receive":
                    break
            got["slow"] = msgs
            return
        while (await receive())["type"] != "websocket.disconnect":
            pass

    lid, port = listen(loop, app, eager=eager)

    async def main():
        reader, writer, *_ = await handshake(port, "/slow")
        writer.write(client_frame(0x1, b"hi"))
        writer.write(client_frame(0x8, struct.pack(">H", 1000)))
        await writer.drain()
        await asyncio.wait_for(reader.read(), 5)  # the server answers the close and hangs up
        writer.close()
        for _ in range(70):
            r2, w2, *_ = await handshake(port, "/other")
            w2.write(client_frame(0x8, struct.pack(">H", 1001)))
            await w2.drain()
            await asyncio.wait_for(r2.read(), 5)
            w2.close()
        gate.set()
        for _ in range(100):
            if "slow" in got:
                break
            await asyncio.sleep(0.01)

    loop.run_until_complete(main())
    loop._core.listener_close(lid)
    assert got["slow"] == [
        {"type": "websocket.receive", "text": "hi"},
        {"type": "websocket.disconnect", "code": 1000},
    ]
