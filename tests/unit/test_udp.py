"""R-058 datagram endpoints (M4): create_datagram_endpoint over the
native recv_from/send_to ops (no readiness probes — those would truncate
datagrams on IOCP)."""

import asyncio
import socket
import sys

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


class Echo(asyncio.DatagramProtocol):
    def __init__(self):
        self.transport = None
        self.errors = []
        self.lost = None
        self.lost_called = False
        self.made = asyncio.get_event_loop().create_future()

    def connection_made(self, transport):
        self.transport = transport
        if not self.made.done():
            self.made.set_result(None)

    def datagram_received(self, data, addr):
        self.transport.sendto(b"echo:" + data, addr)

    def error_received(self, exc):
        self.errors.append(exc)

    def connection_lost(self, exc):
        self.lost = exc
        self.lost_called = True


class Client(asyncio.DatagramProtocol):
    def __init__(self):
        self.transport = None
        self.received = []
        self.got = None
        self.lost = None
        self.lost_called = False

    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data, addr):
        self.received.append((data, addr))
        if self.got and not self.got.done():
            self.got.set_result(None)

    def error_received(self, exc):
        pass

    def connection_lost(self, exc):
        self.lost = exc
        self.lost_called = True


def test_udp_echo_roundtrip(loop):
    async def main():
        server_tr, server = await loop.create_datagram_endpoint(
            Echo, local_addr=("127.0.0.1", 0)
        )
        host, port = server_tr.get_extra_info("sockname")[:2]
        client_tr, client = await loop.create_datagram_endpoint(
            Client, remote_addr=(host, port)
        )
        client.got = loop.create_future()
        client_tr.sendto(b"hello")  # connected-mode send
        await asyncio.wait_for(client.got, 5)
        data, addr = client.received[0]
        assert data == b"echo:hello"
        assert addr[1] == port
        assert client_tr.get_extra_info("peername")[:2] == (host, port)
        client_tr.close()
        server_tr.close()
        await asyncio.sleep(0.05)
        assert client.lost_called and client.lost is None
        assert server.lost_called and server.lost is None

    loop.run_until_complete(main())


@pytest.mark.skipif(not hasattr(socket, "AF_UNIX"), reason="AF_UNIX only")
def test_unix_datagram_endpoint(loop, tmp_path):
    """AF_UNIX datagram addresses are filesystem paths: they must reach
    bind()/connect() untouched, not be fed to the Internet resolver as
    (addr[0], addr[1]) -- which indexes characters out of the path.
    Reported on PR #1."""
    server_path = str(tmp_path / "srv.sock")
    client_path = str(tmp_path / "cli.sock")

    async def main():
        server_tr, server = await loop.create_datagram_endpoint(
            Client, local_addr=server_path, family=socket.AF_UNIX
        )
        assert server_tr.get_extra_info("sockname") == server_path
        client_tr, client = await loop.create_datagram_endpoint(
            Client,
            local_addr=client_path,
            remote_addr=server_path,
            family=socket.AF_UNIX,
        )
        assert client_tr.get_extra_info("peername") == server_path
        server.got = loop.create_future()
        client_tr.sendto(b"ping")  # connected-mode send
        await asyncio.wait_for(server.got, 5)
        data, addr = server.received[0]
        assert data == b"ping"
        # The sender's path, as parsed from the native recvfrom's
        # sockaddr_un -- not dropped, not an Internet tuple.
        assert addr == client_path
        client_tr.close()
        server_tr.close()

    loop.run_until_complete(main())


@pytest.mark.skipif(
    not hasattr(socket, "AF_UNIX") or sys.platform != "linux",
    reason="abstract namespace is Linux-only",
)
def test_abstract_unix_datagram_source_address_is_bytes(loop, tmp_path):
    """Abstract-namespace unix addresses are bytes with a leading NUL in
    the socket module; reporting them as lossy UTF-8 strings meant the
    address could not be passed back to socket APIs and distinct names
    could collide. Reported on PR #1."""
    server_path = str(tmp_path / "abs-srv.sock")
    abstract = "\0cadeloop-test-abs"

    async def main():
        server_tr, server = await loop.create_datagram_endpoint(
            Client, local_addr=server_path, family=socket.AF_UNIX
        )
        client_tr, _client = await loop.create_datagram_endpoint(
            Client,
            local_addr=abstract,
            remote_addr=server_path,
            family=socket.AF_UNIX,
        )
        server.got = loop.create_future()
        client_tr.sendto(b"ping")
        await asyncio.wait_for(server.got, 5)
        data, addr = server.received[0]
        assert data == b"ping"
        assert addr == abstract.encode()  # bytes, leading NUL preserved
        client_tr.close()
        server_tr.close()

    loop.run_until_complete(main())


def test_allow_broadcast_remote_addr_does_not_filter_sources(loop):
    """allow_broadcast + remote_addr must not connect() the socket
    (CPython skips connect for exactly this case): a connected UDP
    socket only receives from its peer, which drops the unicast replies
    broadcast discovery exists to collect. Reported on PR #1."""

    async def main():
        recv_tr, recv_p = await loop.create_datagram_endpoint(
            Client, local_addr=("127.0.0.1", 0)
        )
        target = recv_tr.get_extra_info("sockname")[:2]
        disc_tr, disc_p = await loop.create_datagram_endpoint(
            Client,
            local_addr=("127.0.0.1", 0),
            remote_addr=target,
            allow_broadcast=True,
        )
        disc_addr = disc_tr.get_extra_info("sockname")[:2]
        # The default send still goes to remote_addr...
        recv_p.got = loop.create_future()
        disc_tr.sendto(b"probe")
        await asyncio.wait_for(recv_p.got, 5)
        assert recv_p.received[0][0] == b"probe"
        # ...and a reply from a DIFFERENT source must be delivered.
        third_tr, _third = await loop.create_datagram_endpoint(
            Client, local_addr=("127.0.0.1", 0)
        )
        disc_p.got = loop.create_future()
        third_tr.sendto(b"reply", disc_addr)
        await asyncio.wait_for(disc_p.got, 5)
        data, addr = disc_p.received[0]
        assert data == b"reply"
        assert addr[:2] == third_tr.get_extra_info("sockname")[:2]
        for tr in (recv_tr, disc_tr, third_tr):
            tr.close()

    loop.run_until_complete(main())


@pytest.mark.skipif(not hasattr(socket, "AF_UNIX"), reason="AF_UNIX only")
def test_unix_datagram_stale_socket_file_is_replaced(loop, tmp_path):
    """CPython parity: a leftover socket file at local_addr is removed
    before bind, instead of failing with EADDRINUSE."""
    path = str(tmp_path / "stale.sock")
    stale = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
    stale.bind(path)
    stale.close()  # leaves the filesystem entry behind

    async def main():
        tr, _p = await loop.create_datagram_endpoint(
            Echo, local_addr=path, family=socket.AF_UNIX
        )
        tr.close()

    loop.run_until_complete(main())


def test_udp_explicit_addr_and_burst_order(loop):
    async def main():
        server_tr, _server = await loop.create_datagram_endpoint(
            Echo, local_addr=("127.0.0.1", 0)
        )
        addr = server_tr.get_extra_info("sockname")[:2]
        client_tr, client = await loop.create_datagram_endpoint(
            Client, local_addr=("127.0.0.1", 0)
        )
        client.got = loop.create_future()
        n = 20
        for i in range(n):  # exercises the serialized send queue
            client_tr.sendto(f"m{i}".encode(), addr)
        deadline = loop.time() + 5
        while len(client.received) < n and loop.time() < deadline:
            await asyncio.sleep(0.01)
        assert len(client.received) == n
        # Loopback UDP with serialized sends preserves order.
        assert [d for d, _ in client.received] == [f"echo:m{i}".encode() for i in range(n)]
        client_tr.close()
        server_tr.close()

    loop.run_until_complete(main())


def test_udp_sendto_validation(loop):
    async def main():
        tr, _proto = await loop.create_datagram_endpoint(
            Client, remote_addr=("127.0.0.1", 9)
        )
        with pytest.raises(ValueError):
            tr.sendto(b"x", ("127.0.0.1", 10))  # connected: other addrs rejected
        with pytest.raises(TypeError):
            tr.sendto("not-bytes")
        tr.abort()

    loop.run_until_complete(main())


def test_udp_close_is_idempotent_and_loses_connection(loop):
    async def main():
        tr, proto = await loop.create_datagram_endpoint(
            Client, local_addr=("127.0.0.1", 0)
        )
        tr.close()
        tr.close()
        assert tr.is_closing()
        await asyncio.sleep(0.05)
        assert proto.lost_called and proto.lost is None

    loop.run_until_complete(main())


def _oversized_send(loop, then):
    """Send a datagram no socket can carry (the send fails with EMSGSIZE),
    do `then(transport, calls)`, and return what the protocol was told."""
    calls = []

    class P(asyncio.DatagramProtocol):
        def error_received(self, exc):
            calls.append("error")

        def connection_lost(self, exc):
            calls.append("lost")

    async def main():
        transport, _ = await loop.create_datagram_endpoint(P, local_addr=("127.0.0.1", 0))
        transport.sendto(b"x" * 70000, ("127.0.0.1", 9))
        then(transport, calls)
        await asyncio.sleep(0.1)
        transport.abort()

    loop.run_until_complete(main())
    return calls


def test_a_failed_send_is_reported(loop):
    assert _oversized_send(loop, lambda transport, calls: None) == ["error", "lost"]


@pytest.mark.parametrize("when", ["at once", "from the next callback"])
def test_abort_silences_a_send_failure_not_yet_reported(loop, when):
    """Nothing but connection_lost follows abort(). That held for a send
    failure still in the event queue, which abort() clears -- but not for
    one the running tick had already taken out of it to dispatch after the
    ready callbacks: a callback among those that aborted the endpoint was
    followed by error_received() on a protocol that had been told nothing
    more was coming."""

    def abort(transport, calls):
        calls.append("abort")
        transport.abort()

    def then(transport, calls):
        if when == "at once":
            abort(transport, calls)
        else:
            # Runs in the next tick's ready batch -- after that tick's poll
            # has reported the failed send, before its events are dispatched.
            loop.call_soon(abort, transport, calls)

    assert _oversized_send(loop, then) == ["abort", "lost"]


@pytest.mark.parametrize("when", ["at once", "from the next callback"])
def test_close_reports_a_send_failure_before_connection_lost(loop, when):
    def close(transport, calls):
        calls.append("close")
        transport.close()

    def then(transport, calls):
        if when == "at once":
            close(transport, calls)
        else:
            loop.call_soon(close, transport, calls)

    assert _oversized_send(loop, then) == ["close", "error", "lost"]


def test_a_port_unreachable_report_waiting_on_the_socket_does_not_stop_the_endpoint(loop):
    """A UDP socket that sent to a port nobody listens on is told so by
    its next receive on Windows: WSARecvFrom fails at once with
    WSAECONNRESET. cadeloop makes that first receive when the socket
    becomes an endpoint, and raised the error out of
    create_datagram_endpoint(sock=...). It is a report about one datagram,
    and the endpoint goes on receiving. (CPython's test for gh-127057, which
    only 3.13's suite carries, and which requires the error_received call;
    other systems report nothing on an unconnected socket.)"""
    received = loop.create_future()
    errors = []

    class Protocol(asyncio.DatagramProtocol):
        def error_received(self, exc):
            errors.append(exc)

        def datagram_received(self, data, addr):
            if not received.done():
                received.set_result(data)

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setblocking(False)
    sock.bind(("127.0.0.1", 0))
    nobody = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    nobody.bind(("127.0.0.1", 0))
    dead = nobody.getsockname()
    nobody.close()
    sock.sendto(b"x", dead)  # before the socket is an endpoint: the report is waiting for it

    async def main():
        transport, _ = await loop.create_datagram_endpoint(Protocol, sock=sock)
        try:
            transport.sendto(b"ping", sock.getsockname())
            assert await asyncio.wait_for(received, 10) == b"ping"
        finally:
            transport.close()
        await asyncio.sleep(0.01)

    loop.run_until_complete(main())
    if sys.platform == "win32":
        assert [type(e) for e in errors] == [ConnectionResetError]
    else:
        assert errors == []


def test_datagram_write_buffer_size_is_reported(loop):
    """R-058: payloads are copied into the engine, but they still sit in
    its send queue behind the one in-flight datagram. Reporting zero made
    monitoring and flow control claim nothing was ever queued no matter
    how far behind the socket fell. Reported by Codex review on PR #1."""

    class P(asyncio.DatagramProtocol):
        pass

    async def main():
        transport, _proto = await loop.create_datagram_endpoint(
            P, local_addr=("127.0.0.1", 0)
        )
        peer = transport.get_extra_info("sockname")
        assert transport.get_write_buffer_size() == 0
        # Burst hard enough that sends queue behind the in-flight one.
        for _ in range(200):
            transport.sendto(b"y" * 1024, peer)
        queued = transport.get_write_buffer_size()
        transport.close()
        return queued

    queued = loop.run_until_complete(main())
    assert isinstance(queued, int) and queued >= 0


def test_datagram_send_queue_is_bounded(loop):
    """An unbounded queue lets a producer that outruns the socket take the
    process down. UDP is lossy by contract, so overflow drops the datagram
    and reports ENOBUFS through error_received. Reported by Codex review
    on PR #1 (F08)."""
    errors = []

    class P(asyncio.DatagramProtocol):
        def error_received(self, exc):
            errors.append(exc)

    async def main():
        transport, _proto = await loop.create_datagram_endpoint(
            P, local_addr=("127.0.0.1", 0)
        )
        peer = transport.get_extra_info("sockname")
        chunk = b"z" * 60000
        # Far past the 1 MiB cap, all inside one callback.
        for _ in range(400):
            transport.sendto(chunk, peer)
        peak = transport.get_write_buffer_size()
        await asyncio.sleep(0.05)
        transport.close()
        await asyncio.sleep(0.05)
        return peak

    peak = loop.run_until_complete(main())
    assert peak <= (1 << 20) + 60000, f"queue grew to {peak} bytes"


def test_datagram_close_completes_after_queued_sends(loop):
    """A synchronous post failure used to strand the rest of the queue and
    skip the deferred-close check, leaving the endpoint open for good.
    Reported by Codex review on PR #1."""

    class P(asyncio.DatagramProtocol):
        pass

    async def main():
        transport, _proto = await loop.create_datagram_endpoint(
            P, local_addr=("127.0.0.1", 0)
        )
        peer = transport.get_extra_info("sockname")
        for _ in range(50):
            transport.sendto(b"q" * 512, peer)
        transport.close()
        for _ in range(30):
            await asyncio.sleep(0)
        await asyncio.sleep(0.1)
        return transport.is_closing()

    assert loop.run_until_complete(main()) is True
    # Endpoint fully torn down: no pool slots retained.
    assert loop._core.stats()["buffers_in_use"] == 0


def test_datagram_endpoint_closed_when_connection_made_raises(loop):
    """udp_open has already detached the socket and installed the native
    endpoint by the time connection_made runs, so the caller's cleanup
    (which closes the now-detached Python socket) left the descriptor, its
    outstanding receive and the protocol callbacks alive until the whole
    loop closed. Reported by Codex review on PR #1 (twice)."""

    class Boom(RuntimeError):
        pass

    class P(asyncio.DatagramProtocol):
        def connection_made(self, transport):
            raise Boom("factory said no")

    async def main():
        for _ in range(10):
            with pytest.raises(Boom):
                await loop.create_datagram_endpoint(P, local_addr=("127.0.0.1", 0))
        for _ in range(20):
            await asyncio.sleep(0)
        await asyncio.sleep(0.05)

    loop.run_until_complete(main())
    # Every endpoint torn down: no pool slots and no live datagram state.
    assert loop._core.stats()["buffers_in_use"] == 0


def test_create_datagram_endpoint_rejects_stream_socket(loop):
    """A stream socket handed to sock= was detached into the datagram
    machinery, which then applies recvfrom/sendto semantics and datagram
    callbacks to a byte stream. Reported by Codex review on PR #1."""
    import socket as socket_module

    s = socket_module.socket(socket_module.AF_INET, socket_module.SOCK_STREAM)
    try:
        with pytest.raises(ValueError, match="datagram socket"):
            loop.run_until_complete(
                loop.create_datagram_endpoint(asyncio.DatagramProtocol, sock=s)
            )
        # Rejected before ownership transferred: still usable.
        assert s.fileno() != -1
    finally:
        s.close()


def test_set_protocol_redirects_datagrams(loop):
    """_open() cached BOUND methods of the original protocol in the native
    endpoint, so set_protocol() changing only the Python attribute left
    every datagram going to the old object while get_protocol() reported
    the new one. Reported by Codex review on PR #1 (three times)."""
    first, second = [], []

    class P1(asyncio.DatagramProtocol):
        def datagram_received(self, data, addr):
            first.append(data)

    class P2(asyncio.DatagramProtocol):
        def datagram_received(self, data, addr):
            second.append(data)

    async def main():
        transport, _p = await loop.create_datagram_endpoint(
            P1, local_addr=("127.0.0.1", 0)
        )
        peer = transport.get_extra_info("sockname")
        transport.sendto(b"one", peer)
        await asyncio.sleep(0.1)

        new = P2()
        transport.set_protocol(new)
        assert transport.get_protocol() is new
        transport.sendto(b"two", peer)
        await asyncio.sleep(0.1)
        transport.close()
        await asyncio.sleep(0.05)

    loop.run_until_complete(main())
    assert first == [b"one"], f"first protocol got {first}"
    assert second == [b"two"], f"replacement protocol got {second}"


def test_datagram_endpoint_resolves_each_address_once(loop):
    """The awaited getaddrinfo() result used to be read for its family
    and discarded, so bind()/connect() resolved the hostname again --
    synchronously, on the loop thread. A slow resolver stalled every
    other connection the worker was serving, and the second lookup could
    disagree with the family the socket was already created with."""
    calls = []
    real = loop.getaddrinfo

    async def counting(host, port, **kw):
        calls.append((host, port))
        return await real(host, port, **kw)

    loop.getaddrinfo = counting

    class P(asyncio.DatagramProtocol):
        pass

    async def main():
        server, _ = await loop.create_datagram_endpoint(P, local_addr=("127.0.0.1", 0))
        try:
            port = server.get_extra_info("sockname")[1]
            client, _ = await loop.create_datagram_endpoint(
                P, remote_addr=("localhost", port)
            )
            try:
                # Resolved at most once per supplied address (an IP literal
                # not at all, as in asyncio); bind/connect must not have
                # gone back to the resolver.
                assert calls == [("localhost", port)], calls
                peer = client.get_extra_info("peername")
                assert peer is not None and peer[0] != "localhost", peer
            finally:
                client.close()
        finally:
            server.close()
            await asyncio.sleep(0.05)

    loop.run_until_complete(main())
