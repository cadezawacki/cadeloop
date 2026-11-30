"""M1 transport surface: streams, protocols, backpressure, readiness,
sock_*, signals, TLS (sslproto path)."""

import asyncio
import errno
import os
import signal
import socket
import sys
import threading
import time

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


async def _echo_server(loop):
    async def handler(reader, writer):
        while True:
            data = await reader.read(65536)
            if not data:
                break
            writer.write(data)
            await writer.drain()
        writer.close()

    server = await asyncio.start_server(handler, "127.0.0.1", 0)
    return server, server.sockets[0].getsockname()


# --------------------------------------------------------------------- #
# streams                                                               #
# --------------------------------------------------------------------- #


def test_streams_echo_roundtrip(loop):
    async def main():
        server, addr = await _echo_server(loop)
        reader, writer = await asyncio.open_connection(*addr)
        for size in (1, 100, 4096, 70000):
            payload = os.urandom(size)
            writer.write(payload)
            await writer.drain()
            got = await reader.readexactly(size)
            assert got == payload
        writer.close()
        await writer.wait_closed()
        server.close()
        await server.wait_closed()

    loop.run_until_complete(main())


def test_large_transfer_10mb(loop):
    """Exercises partial writes, gather flush, and backpressure."""

    async def main():
        server, addr = await _echo_server(loop)
        reader, writer = await asyncio.open_connection(*addr)
        chunk = os.urandom(256 * 1024)
        total = 40  # 10 MiB
        received = bytearray()

        async def drain_reader():
            while len(received) < total * len(chunk):
                received.extend(await reader.read(1 << 20))

        consumer = loop.create_task(drain_reader())
        for _ in range(total):
            writer.write(chunk)
            await writer.drain()
        await consumer
        assert len(received) == total * len(chunk)
        assert bytes(received) == chunk * total
        writer.close()
        server.close()
        await server.wait_closed()

    loop.run_until_complete(main())


def test_small_writes_leave_in_one_send_and_in_order(loop):
    """R-035: small writes are copied onto the last queued buffer. One
    buffer per write capped a send at 16 of them and the next send waited
    a tick, so 256 small writes from one callback took 16 sends and 17
    ticks. Copying must never touch a buffer a parked send still points at,
    so this also runs the queue against a peer that stops reading -- sends
    park on a full socket buffer while every kind and size of write keeps
    arriving -- and checks every byte arrives, in order."""

    class Writer(asyncio.Protocol):
        def connection_made(self, transport):
            self.t = transport

        def data_received(self, data):
            if data == b"burst":
                for i in range(256):
                    self.t.write(bytes([i]) * 64)
                return
            # data == b"flood": every write shape, far past the socket
            # buffers, interleaved across callbacks.
            for round_ in range(40):
                loop.call_soon(self.flood, round_)

        def flood(self, round_):
            for i in range(200):
                n = (round_ * 200 + i) % 251
                size = (1, 63, 700, 4096, 4097, 9000)[i % 6]
                payload = bytes([n]) * size
                wrap = (bytes, bytearray, memoryview)[i % 3]
                self.t.write(wrap(payload))

    def expected_flood():
        out = bytearray()
        for round_ in range(40):
            for i in range(200):
                n = (round_ * 200 + i) % 251
                out += bytes([n]) * (1, 63, 700, 4096, 4097, 9000)[i % 6]
        return bytes(out)

    async def main():
        server = await loop.create_server(Writer, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        reader, writer = await asyncio.open_connection("127.0.0.1", port)

        sends = loop.stats()["sends_posted"]
        writer.write(b"burst")
        got = await reader.readexactly(256 * 64)
        assert got == b"".join(bytes([i]) * 64 for i in range(256))
        # Both ends share this loop; the burst itself is one send (the
        # request write and any coalesced echo of it are the rest).
        assert loop.stats()["sends_posted"] - sends <= 3

        want = expected_flood()
        writer.write(b"flood")
        await writer.drain()
        await asyncio.sleep(0.2)  # let the server's sends park on a full buffer
        got = await reader.readexactly(len(want))
        assert got == want
        writer.close()
        server.close()
        await server.wait_closed()

    loop.run_until_complete(main())


def test_many_concurrent_connections(loop):
    async def main():
        server, addr = await _echo_server(loop)

        async def one(i):
            reader, writer = await asyncio.open_connection(*addr)
            msg = f"conn-{i}".encode() * 50
            writer.write(msg)
            await writer.drain()
            assert await reader.readexactly(len(msg)) == msg
            writer.close()
            await writer.wait_closed()

        await asyncio.gather(*[one(i) for i in range(50)])
        assert loop.stats()["connections_accepted"] == 50
        server.close()
        await server.wait_closed()

    loop.run_until_complete(main())


# --------------------------------------------------------------------- #
# protocol-level semantics                                              #
# --------------------------------------------------------------------- #


class Recorder(asyncio.Protocol):
    def __init__(self, done):
        self.events = []
        self.transport = None
        self.done = done

    def connection_made(self, transport):
        self.transport = transport
        self.events.append("made")

    def data_received(self, data):
        self.events.append(("data", data))

    def eof_received(self):
        self.events.append("eof")
        return False  # let transport close

    def connection_lost(self, exc):
        self.events.append(("lost", exc))
        if not self.done.done():
            self.done.set_result(None)


def test_protocol_event_ordering_and_half_close(loop):
    async def main():
        done = loop.create_future()
        server_protos = []

        def server_factory():
            p = Recorder(done)
            server_protos.append(p)
            return p

        server = await loop.create_server(server_factory, "127.0.0.1", 0)
        addr = server.sockets[0].getsockname()

        reader, writer = await asyncio.open_connection(*addr)
        writer.write(b"payload")
        writer.write_eof()  # half-close: server sees data then EOF
        await writer.drain()
        await done
        p = server_protos[0]
        assert p.events[0] == "made"
        payload = b"".join(e[1] for e in p.events if isinstance(e, tuple) and e[0] == "data")
        assert payload == b"payload"
        assert "eof" in p.events
        assert p.events[-1][0] == "lost" and p.events[-1][1] is None
        writer.close()
        server.close()
        await server.wait_closed()

    loop.run_until_complete(main())


class BufferedRecorder(asyncio.BufferedProtocol):
    def __init__(self, done):
        self.buf = bytearray(1 << 16)
        self.received = bytearray()
        self.done = done
        self.transport = None

    def connection_made(self, transport):
        self.transport = transport

    def get_buffer(self, sizehint):
        return memoryview(self.buf)

    def buffer_updated(self, nbytes):
        self.received.extend(self.buf[:nbytes])

    def eof_received(self):
        return False

    def connection_lost(self, exc):
        if not self.done.done():
            self.done.set_result(bytes(self.received))


def test_buffered_protocol_receive_path(loop):
    async def main():
        done = loop.create_future()
        server = await loop.create_server(lambda: BufferedRecorder(done), "127.0.0.1", 0)
        addr = server.sockets[0].getsockname()
        payload = os.urandom(200_000)
        reader, writer = await asyncio.open_connection(*addr)
        writer.write(payload)
        await writer.drain()
        writer.close()
        await writer.wait_closed()
        received = await done
        assert received == payload
        server.close()
        await server.wait_closed()

    loop.run_until_complete(main())


def test_write_backpressure_pause_resume(loop):
    class SlowConsumer(asyncio.Protocol):
        def connection_made(self, transport):
            transport.pause_reading()  # do not consume; fill peer's buffers
            self.transport = transport

    class Producer(asyncio.Protocol):
        def __init__(self):
            self.paused = False
            self.pause_count = 0
            self.resume_count = 0

        def connection_made(self, transport):
            self.transport = transport

        def pause_writing(self):
            self.paused = True
            self.pause_count += 1

        def resume_writing(self):
            self.paused = False
            self.resume_count += 1

        def connection_lost(self, exc):
            pass

    async def main():
        consumers = []

        def consumer_factory():
            p = SlowConsumer()
            consumers.append(p)
            return p

        server = await loop.create_server(consumer_factory, "127.0.0.1", 0)
        addr = server.sockets[0].getsockname()
        transport, producer = await loop.create_connection(Producer, *addr)
        transport.set_write_buffer_limits(high=32 * 1024, low=8 * 1024)

        chunk = b"x" * 8192
        while not producer.paused:
            transport.write(chunk)
        assert producer.pause_count == 1
        assert transport.get_write_buffer_size() > 32 * 1024

        # Let the consumer drain: resume must follow.
        consumers[0].transport.resume_reading()
        for _ in range(400):
            if producer.resume_count:
                break
            await asyncio.sleep(0.01)
        assert producer.resume_count == 1
        transport.close()
        server.close()
        await server.wait_closed()

    loop.run_until_complete(main())


@pytest.mark.skipif(
    sys.platform == "win32", reason="IOCP completes a send whole; partial progress is the epoll backend's"
)
def test_write_then_drain_both_ways_does_not_deadlock(loop):
    """Both ends write, wait out their own pause, and only then read --
    the shape of drain()-before-read code on each side of a connection.
    asyncio counts as buffered only what the kernel refused, so with a
    write just past what the socket buffers take neither side pauses.
    The epoll backend kept a partly written gather parked until every
    byte was out and counted all of it as buffered meanwhile: both sides
    paused, each waiting for the other to read."""

    class Side(asyncio.Protocol):
        def __init__(self, want):
            self.want = want
            self.got = 0
            self.writable = loop.create_future()
            self.writable.set_result(None)
            self.done = loop.create_future()

        def connection_made(self, transport):
            transport.pause_reading()  # read only once our write is through

        def pause_writing(self):
            self.writable = loop.create_future()

        def resume_writing(self):
            if not self.writable.done():
                self.writable.set_result(None)

        def data_received(self, data):
            self.got += len(data)
            if self.got >= self.want and not self.done.done():
                self.done.set_result(None)

    def kernel_takes():
        # What the kernel accepts of one large send on such a pair.
        probe, peer = socket.socketpair()
        probe.setblocking(False)
        try:
            return probe.send(b"x" * (8 << 20))
        finally:
            probe.close()
            peer.close()

    async def run(transport, side, size):
        transport.write(b"y" * size)
        assert transport.get_write_buffer_size() < size, "bytes the kernel took still count as buffered"
        await side.writable  # drain()
        transport.resume_reading()
        await side.done

    async def main():
        size = kernel_takes() + 32 * 1024  # 32 KiB left over: under the 64 KiB high-water mark
        a, b = socket.socketpair()
        ta, pa = await loop.create_connection(lambda: Side(size), sock=a)
        tb, pb = await loop.create_connection(lambda: Side(size), sock=b)
        try:
            await asyncio.wait_for(asyncio.gather(run(ta, pa, size), run(tb, pb, size)), 5)
        finally:
            ta.abort()
            tb.abort()

    loop.run_until_complete(main())


def test_write_buffer_limits_read_from_another_thread(loop):
    """While the loop is parked in its poll its state is out of reach of
    other threads. get_write_buffer_limits() raised RuntimeError then,
    though the transport keeps the same kind of mirror
    get_write_buffer_size() answers from. And a set_write_buffer_limits()
    refused at that moment had already changed the mirror: the limits
    reported once the connection was gone had never been in force."""

    async def main():
        a, peer = socket.socketpair()
        t, _ = await loop.create_connection(asyncio.Protocol, sock=a)
        t.set_write_buffer_limits(high=8000, low=2000)
        seen = []

        def probe():
            time.sleep(0.2)  # the loop is parked by now, for a while yet
            try:
                seen.append(t.get_write_buffer_limits())
            except Exception as exc:
                seen.append(repr(exc))
            try:
                t.set_write_buffer_limits(high=100, low=10)
                seen.append("set")
            except RuntimeError:
                seen.append("refused")

        th = threading.Thread(target=probe)
        th.start()
        await asyncio.sleep(0.8)
        th.join()
        try:
            assert seen == [(2000, 8000), "refused"]
            assert t.get_write_buffer_limits() == (2000, 8000)
            t.abort()
            await asyncio.sleep(0.05)
            # Gone: the mirror answers, with the limits that were in force.
            assert t.get_write_buffer_limits() == (2000, 8000)
        finally:
            t.abort()
            peer.close()

    loop.run_until_complete(main())


def test_abort_delivers_connection_lost(loop):
    async def main():
        done = loop.create_future()
        server = await loop.create_server(lambda: Recorder(done), "127.0.0.1", 0)
        addr = server.sockets[0].getsockname()
        transport, _proto = await loop.create_connection(
            lambda: Recorder(loop.create_future()), *addr
        )
        assert not transport.is_closing()
        transport.abort()
        assert transport.is_closing()
        await done  # server side saw the close
        server.close()
        await server.wait_closed()

    loop.run_until_complete(main())


def test_transport_state_reads_from_another_thread(loop):
    """is_closing() and get_write_buffer_size() from a thread other than
    the loop's -- the usual guard before call_soon_threadsafe(t.write, ..)
    -- raised RuntimeError whenever the loop was parked in its poll: both
    entered the loop state, which refuses other threads then. asyncio
    answers both with an attribute read from any thread."""

    async def main():
        a, peer = socket.socketpair()
        t, _ = await loop.create_connection(asyncio.Protocol, sock=a)
        # The peer never reads, so once the OS stops taking data the rest
        # stays queued -- but how much it takes first is the OS's call:
        # Linux holds back part of 8 MiB, Windows loopback took all of it.
        chunk = b"x" * (8 << 20)
        for _ in range(8):
            t.write(chunk)
            await asyncio.sleep(0.05)
            assert not t.is_closing(), "the transport closed while writing"
            queued = t.get_write_buffer_size()
            await asyncio.sleep(0.05)
            if queued and t.get_write_buffer_size() == queued:
                break  # stalled: nothing more leaves the queue
        else:
            raise AssertionError(f"the OS took all {8 * len(chunk)} bytes written")
        seen = []

        def probe():
            for _ in range(10):
                try:
                    seen.append((t.is_closing(), t.get_write_buffer_size()))
                except Exception as exc:
                    seen.append(exc)
                time.sleep(0.002)

        async def from_another_thread():
            seen.clear()
            th = threading.Thread(target=probe)
            th.start()
            while th.is_alive():
                await asyncio.sleep(0.01)  # parked while the thread asks
            th.join()
            return set(seen)

        try:
            assert await from_another_thread() == {(False, queued)}
            t.close()  # draining: closing, the queue still there
            assert await from_another_thread() == {(True, queued)}
            t.abort()
            assert await from_another_thread() == {(True, 0)}
        finally:
            t.abort()
            peer.close()

    loop.run_until_complete(main())


def test_get_extra_info(loop):
    async def main():
        server, addr = await _echo_server(loop)
        transport, _ = await loop.create_connection(
            lambda: Recorder(loop.create_future()), *addr
        )
        peer = transport.get_extra_info("peername")
        name = transport.get_extra_info("sockname")
        assert peer == tuple(addr)
        assert name[0] == "127.0.0.1" and name[1] > 0
        assert transport.get_extra_info("nope", "dflt") == "dflt"
        transport.close()
        server.close()
        await server.wait_closed()

    loop.run_until_complete(main())


def test_connection_refused(loop):
    async def main():
        # Grab a port that is certainly closed.
        probe = socket.socket()
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
        probe.close()
        with pytest.raises(ConnectionRefusedError):
            await loop.create_connection(asyncio.Protocol, "127.0.0.1", port)

    loop.run_until_complete(main())


def test_create_connection_validates_ssl_shutdown_timeout(loop):
    """ssl_shutdown_timeout without ssl= was previously accepted
    silently, unlike the already-present ssl_handshake_timeout check
    right next to it."""

    async def main():
        with pytest.raises(ValueError, match="ssl_shutdown_timeout"):
            await loop.create_connection(
                asyncio.Protocol, "127.0.0.1", 1, ssl_shutdown_timeout=5.0
            )

    loop.run_until_complete(main())


def test_create_connection_rejects_ssl_socket(loop):
    """An already-wrapped ssl.SSLSocket passed via sock= previously
    reached _wrap_outgoing unchecked."""
    ssl_mod = pytest.importorskip("ssl")

    async def main():
        raw = socket.socket()
        raw.setblocking(False)
        ctx = ssl_mod.SSLContext(ssl_mod.PROTOCOL_TLS_CLIENT)
        ctx.check_hostname = False
        ctx.verify_mode = ssl_mod.CERT_NONE
        wrapped = ctx.wrap_socket(raw, server_hostname=None, do_handshake_on_connect=False)
        try:
            with pytest.raises(TypeError, match="SSLSocket"):
                await loop.create_connection(asyncio.Protocol, sock=wrapped)
        finally:
            wrapped.close()

    loop.run_until_complete(main())


def test_create_server_skips_unavailable_address_families(loop):
    """Dual-family resolution must not fail outright because one family
    cannot be served on this host: CPython skips address families whose
    socket cannot be created and binds the rest. Simulated with a core
    proxy so the behavior is testable on dual-stack CI hosts too.
    Reported on PR #1."""
    real_core = loop._core

    class CoreProxy:
        def __getattr__(self, name):
            return getattr(real_core, name)

        def tcp_listen(self, ip, port, *args):
            if ":" in ip:  # simulate a host without IPv6
                raise OSError(errno.EAFNOSUPPORT, "address family not supported")
            return real_core.tcp_listen(ip, port, *args)

    async def fake_gai(host, port, *, family=0, type=0, proto=0, flags=0):
        return [
            (socket.AF_INET6, socket.SOCK_STREAM, 6, "", ("::1", port, 0, 0)),
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", port)),
        ]

    loop.getaddrinfo = fake_gai
    loop._core = CoreProxy()
    try:

        async def main():
            server = await loop.create_server(asyncio.Protocol, "localhost", 0)
            socks = server.sockets
            assert len(socks) == 1
            assert socks[0].getsockname()[0] == "127.0.0.1"
            server.close()
            await server.wait_closed()

        loop.run_until_complete(main())
    finally:
        loop._core = real_core


def test_create_server_raises_when_no_family_is_available(loop):
    """If EVERY resolved family is unavailable the error must surface,
    not yield a server bound to nothing."""
    real_core = loop._core

    class CoreProxy:
        def __getattr__(self, name):
            return getattr(real_core, name)

        def tcp_listen(self, *args):
            raise OSError(errno.EAFNOSUPPORT, "address family not supported")

    async def fake_gai(host, port, *, family=0, type=0, proto=0, flags=0):
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", port))]

    loop.getaddrinfo = fake_gai
    loop._core = CoreProxy()
    try:
        with pytest.raises(OSError):
            loop.run_until_complete(
                loop.create_server(asyncio.Protocol, "localhost", 0)
            )
    finally:
        loop._core = real_core


def test_sendfile_aborts_when_the_transport_closes(loop, tmp_path):
    """The native sendfile path held a raw descriptor across awaits: a
    transport closed mid-transfer freed the fd for reuse, and the next
    os.sendfile could write file bytes into an unrelated connection --
    or park on writability of a closed fd forever. The transport is
    revalidated after every suspension. Reported by Codex on PR #4."""
    big = tmp_path / "big.bin"
    big.write_bytes(b"x" * (8 << 20))

    accepted = []

    class Paused(asyncio.Protocol):
        def connection_made(self, transport):
            transport.pause_reading()  # never drain: the sender stalls
            accepted.append(transport)

    async def main():
        server = await loop.create_server(Paused, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        tr, _pr = await loop.create_connection(asyncio.Protocol, "127.0.0.1", port)
        with open(big, "rb") as f:
            task = asyncio.ensure_future(loop.sendfile(tr, f))
            await asyncio.sleep(0.3)  # kernel buffers full: parked on writability
            assert not task.done(), "transfer finished without stalling"
            tr.abort()
            await asyncio.sleep(0)  # abort closes the fd in-cell
            # Grab the freed descriptor number: on the unfixed code the
            # parked sendfile resumes against this unrelated socket.
            a, b = socket.socketpair()
            # ConnectionError specifically: the unfixed code HANGS here
            # (the writability watcher died with the closed fd), and
            # wait_for's TimeoutError is an OSError subclass that a
            # broader raises() would silently accept.
            with pytest.raises(ConnectionError):
                await asyncio.wait_for(task, 5)
            b.setblocking(False)
            leaked = b""
            try:
                leaked = b.recv(65536)
            except (BlockingIOError, OSError):
                pass
            a.close()
            b.close()
            assert leaked == b"", "file bytes written into an unrelated socket"
        for transport in accepted:
            transport.abort()  # paused, so it never sees the peer go
        server.close()
        await server.wait_closed()

    loop.run_until_complete(main())


def test_undispatched_events_survive_a_fatal_callback(loop):
    """A KeyboardInterrupt from one protocol callback unwinds the tick,
    but the rest of that dispatch batch must be reclaimed, not dropped:
    the tail carries other connections' data and lifecycle events.
    Both parked sends below arrive in one batch; each delivery raises,
    and both must have been delivered once the loop is resumed twice.
    Reported on PR #1."""
    protos = []
    seen = []

    class P(asyncio.Protocol):
        def connection_made(self, transport):
            self.transport = transport
            protos.append(self)

        def data_received(self, data):
            seen.append(data)
            raise KeyboardInterrupt

    async def setup():
        server = await loop.create_server(P, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        c1 = socket.create_connection(("127.0.0.1", port))
        c2 = socket.create_connection(("127.0.0.1", port))
        for _ in range(200):
            if len(protos) == 2:
                break
            await asyncio.sleep(0.01)
        assert len(protos) == 2
        return server, c1, c2

    server, c1, c2 = loop.run_until_complete(setup())
    # The loop is parked: both sends queue in the kernel, so the two
    # receive completions are reaped into a single dispatch batch.
    c1.sendall(b"a")
    c2.sendall(b"b")
    for _ in range(2):
        # run_forever, not run_until_complete(sleep): the reclaimed
        # event's KeyboardInterrupt can win the tick before a fresh
        # sleep task's first step, leaving its coroutine collected
        # un-awaited (a RuntimeWarning in CI). The timer bounds a
        # broken run that raises nothing.
        loop.call_later(2, loop.stop)
        with pytest.raises(KeyboardInterrupt):
            loop.run_forever()
    assert sorted(seen) == [b"a", b"b"]
    c1.close()
    c2.close()
    server.close()


def test_create_server_validates_reuse_port_and_ssl_shutdown(loop):
    async def main():
        with pytest.raises(ValueError, match="ssl_shutdown_timeout"):
            await loop.create_server(
                asyncio.Protocol, "127.0.0.1", 0, ssl_shutdown_timeout=5.0
            )

    loop.run_until_complete(main())

    if not hasattr(socket, "SO_REUSEPORT"):
        # Can only exercise the "not supported" branch when it's true —
        # a platform where SO_REUSEPORT is missing entirely.
        async def main_unsupported():
            with pytest.raises(ValueError, match="reuse_port"):
                await loop.create_server(
                    asyncio.Protocol, "127.0.0.1", 0, reuse_port=True
                )

        loop.run_until_complete(main_unsupported())


def test_create_connection_resolves_local_addr_by_family(loop):
    """local_addr was previously used as-is without going through
    getaddrinfo, unlike the remote address right next to it — a
    hostname (rather than a literal IP) as local_addr, or a family
    mismatch against the chosen remote candidate, behaved differently
    than stdlib. This exercises the resolved, family-matched path."""

    async def main():
        server, addr = await _echo_server(loop)
        transport, _proto = await loop.create_connection(
            asyncio.Protocol, addr[0], addr[1], local_addr=("127.0.0.1", 0)
        )
        assert transport.get_extra_info("sockname")[0] == "127.0.0.1"
        transport.close()
        server.close()
        await server.wait_closed()

    loop.run_until_complete(main())


def test_happy_eyeballs_delay_invokes_staggered_race(loop, monkeypatch):
    """happy_eyeballs_delay/interleave were previously accepted but
    silently ignored -- connection attempts stayed strictly sequential
    even with an explicit delay. Proves the staggered-race path is
    genuinely wired up (not a silent no-op) by intercepting
    asyncio.staggered.staggered_race itself, then confirms the
    connection still succeeds through it."""
    from cadeloop import tcp as cadeloop_tcp

    calls = []
    real_staggered_race = cadeloop_tcp.staggered.staggered_race

    async def spy(coro_fns, delay, *, loop=None):
        calls.append(delay)
        return await real_staggered_race(coro_fns, delay, loop=loop)

    monkeypatch.setattr(cadeloop_tcp.staggered, "staggered_race", spy)

    async def main():
        server, addr = await _echo_server(loop)
        transport, _proto = await loop.create_connection(
            asyncio.Protocol, addr[0], addr[1], happy_eyeballs_delay=0.1
        )
        transport.close()
        server.close()
        await server.wait_closed()

    loop.run_until_complete(main())
    assert calls == [0.1], f"staggered_race not invoked with happy_eyeballs_delay: {calls}"


def test_happy_eyeballs_falls_through_bad_address(loop):
    """A broken first candidate must not prevent a working second one
    from connecting under happy_eyeballs_delay (same contract as the
    pre-existing sequential-fallback path, now exercised through
    staggered_race instead of a plain for-loop)."""

    async def main():
        server, addr = await _echo_server(loop)
        probe = socket.socket()
        probe.bind(("127.0.0.1", 0))
        closed_port = probe.getsockname()[1]
        probe.close()

        async def fake_getaddrinfo(host, port, **kw):
            return [
                (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", closed_port)),
                (socket.AF_INET, socket.SOCK_STREAM, 6, "", addr),
            ]

        loop.getaddrinfo = fake_getaddrinfo
        transport, _proto = await loop.create_connection(
            asyncio.Protocol, "ignored", 0, happy_eyeballs_delay=0.05
        )
        assert transport.get_extra_info("peername")[1] == addr[1]
        transport.close()
        server.close()
        await server.wait_closed()

    loop.run_until_complete(main())


def _unclosed_peers(lsock):
    """Accept every connection queued on `lsock` and count those whose
    client end is still open: no EOF within a short bound."""
    lsock.settimeout(0.2)
    still_open = 0
    while True:
        try:
            conn, _ = lsock.accept()
        except (socket.timeout, BlockingIOError):
            return still_open
        with conn:
            conn.settimeout(1.0)
            try:
                if conn.recv(1) != b"":
                    still_open += 1
            except socket.timeout:
                still_open += 1
            except ConnectionResetError:
                pass


def test_cancelled_connect_closes_a_socket_that_already_connected(loop):
    """A create_connection() cancelled after its connect had completed --
    the future already holding the connected descriptor, the task not yet
    resumed, which is what a timeout firing in the iteration the connect
    finishes does -- leaked the descriptor: the cancellation path only
    cancelled the (finished) native op. The connection stayed open for
    good, and the peer never saw it close."""
    lsock = socket.socket()
    lsock.bind(("127.0.0.1", 0))
    lsock.listen(16)
    port = lsock.getsockname()[1]

    async def one():
        task = loop.create_task(loop.create_connection(asyncio.Protocol, "127.0.0.1", port))
        cancelled = []

        def poll():
            # Every iteration, ahead of the task's own wakeup: cancel the
            # moment the future it awaits is done but before it resumes.
            waiter = task._fut_waiter
            if task.done():
                return
            if waiter is not None and waiter.done():
                cancelled.append(task.cancel())
                return
            loop.call_soon(poll)

        loop.call_soon(poll)
        with pytest.raises(asyncio.CancelledError):
            await task
        assert cancelled == [True]

    async def main():
        for _ in range(5):
            await one()

    try:
        loop.run_until_complete(main())
        assert _unclosed_peers(lsock) == 0
    finally:
        lsock.close()


def test_a_connect_completing_after_its_cancel_leaves_the_next_op_alone(loop):
    """A native op's completion racing its Python-side cancellation, in
    the order that leaves the most stale state about: the task awaiting
    create_connection() is cancelled -- its future cancelled, its wakeup
    queued but not yet run -- and in the next poll the connect completes
    anyway. The completion finds the future cancelled and closes the
    connection it made; a new connect is posted (into the slot just
    freed, the freelist being LIFO); and only then does the task resume
    and cancel the op it started, which no longer exists. That cancel
    must not land on the new op, and the abandoned connection must not
    stay open."""
    lsock = socket.socket()
    lsock.bind(("127.0.0.1", 0))
    lsock.listen(16)
    addr = lsock.getsockname()
    seen = {}

    async def main():
        first = loop.create_task(loop.create_connection(asyncio.Protocol, *addr))
        for _ in range(200):
            if loop.stats()["ops_by_target"]["connect"]:
                break
            await asyncio.sleep(0)
        second = loop.create_future()

        def connect_again():
            # After the first connect's completion was dispatched, before
            # the cancelled task's wakeup.
            seen["in_flight"] = loop.stats()["ops_by_target"]["connect"]
            loop._core.tcp_connect(addr, second, None)

        time.sleep(0.05)  # noqa: ASYNC251 -- the connect completes in the kernel meanwhile
        loop.call_soon(connect_again)
        first.cancel()  # its wakeup is queued behind connect_again
        with pytest.raises(asyncio.CancelledError):
            await first
        return await asyncio.wait_for(second, 5)

    try:
        fd = loop.run_until_complete(main())
        loop._core.discard_socket(fd)
        assert seen == {"in_flight": 0}, "the first connect's completion came after the task resumed"
        assert _unclosed_peers(lsock) == 0
    finally:
        lsock.close()


def test_a_late_cancel_of_a_completed_connect_misses_the_op_reusing_its_slot(loop):
    """The core-level half of the test above, with the op ids in view: the
    connect that completed after its future was cancelled frees its slot,
    the next connect takes that very slot (a new generation), and the late
    cancel_connect() carrying the old id is a no-op rather than a cancel of
    the op now in the slot."""
    lsock = socket.socket()
    lsock.bind(("127.0.0.1", 0))
    lsock.listen(16)
    addr = lsock.getsockname()

    async def main():
        fut1 = loop.create_future()
        op1 = loop._core.tcp_connect(addr, fut1, None)
        time.sleep(0.05)  # noqa: ASYNC251 -- it completes in the kernel meanwhile
        fut1.cancel()
        await asyncio.sleep(0)  # the completion is reaped and dispatched
        await asyncio.sleep(0)
        fut2 = loop.create_future()
        op2 = loop._core.tcp_connect(addr, fut2, None)
        loop._core.cancel_connect(op1)  # late, stale
        return op1, op2, await asyncio.wait_for(fut2, 5)

    try:
        op1, op2, fd = loop.run_until_complete(main())
        loop._core.discard_socket(fd)
        assert op2[0] == op1[0] and op2[1] != op1[1], (op1, op2)
        assert _unclosed_peers(lsock) == 0
    finally:
        lsock.close()


def test_cancelled_happy_eyeballs_connect_closes_what_it_connected(loop):
    """Happy Eyeballs runs each attempt in a task of its own and returns
    the winner's descriptor only once every attempt has finished. A
    cancellation of the whole call in between dropped the winner the race
    had already picked (and a losing attempt cancelled after it connected
    dropped its own): the connection stayed open for good. Whatever the
    call does not hand back must be closed, wherever the cancellation
    lands -- swept here across the iterations that follow the connect."""
    lsock = socket.socket()
    lsock.bind(("127.0.0.1", 0))
    lsock.listen(64)
    addr = lsock.getsockname()

    async def fake_getaddrinfo(host, port, **kw):
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", addr)]

    async def one(cancel_after):
        task = loop.create_task(
            loop.create_connection(asyncio.Protocol, "he.test", addr[1], happy_eyeballs_delay=0)
        )
        # Once the connect is in flight, stall the loop so that it has
        # completed by the next poll, then cancel `cancel_after`
        # iterations later.
        for _ in range(200):
            if task.done() or loop.stats()["ops_by_target"]["connect"]:
                break
            await asyncio.sleep(0)
        time.sleep(0.05)  # noqa: ASYNC251 -- blocking the loop is the point
        for _ in range(cancel_after):
            await asyncio.sleep(0)
        task.cancel()
        try:
            transport, _ = await task
        except asyncio.CancelledError:
            return False
        transport.close()
        return True

    async def main():
        loop.getaddrinfo = fake_getaddrinfo
        return [await one(k) for k in range(10)]

    try:
        outcomes = loop.run_until_complete(main())
        # The sweep must reach both sides of the race's end.
        assert False in outcomes and True in outcomes, outcomes
        assert _unclosed_peers(lsock) == 0
    finally:
        lsock.close()


@pytest.mark.skipif(not hasattr(socket, "AF_UNIX"), reason="AF_UNIX not available")
def test_unix_socket_echo_roundtrip(loop, tmp_path):
    """create_unix_connection/create_unix_server previously fell through
    to AbstractEventLoop's abstract NotImplementedError. Delegates to
    create_connection/create_server's sock= path, driven end to end here
    via the real asyncio.open_unix_connection stream helpers."""
    sock_path = str(tmp_path / "echo.sock")

    async def main():
        async def handler(reader, writer):
            while True:
                data = await reader.read(65536)
                if not data:
                    break
                writer.write(data)
                await writer.drain()
            writer.close()

        # start_unix_server (not loop.create_unix_server directly): it
        # wraps the reader/writer callback into a real asyncio.Protocol,
        # which is what create_unix_server's protocol_factory contract
        # expects — exercises the same code path as _echo_server's
        # asyncio.start_server does for the TCP case above.
        server = await asyncio.start_unix_server(handler, sock_path)
        reader, writer = await asyncio.open_unix_connection(sock_path)
        for size in (1, 100, 4096):
            payload = os.urandom(size)
            writer.write(payload)
            await writer.drain()
            assert await reader.readexactly(size) == payload
        writer.close()
        server.close()
        await server.wait_closed()

    loop.run_until_complete(main())


@pytest.mark.skipif(not hasattr(socket, "AF_UNIX"), reason="AF_UNIX not available")
def test_create_unix_server_rebinds_stale_socket(loop, tmp_path):
    """A stale socket file left by a crashed prior instance previously
    would have made a second create_unix_server(path=...) fail with
    'address already in use' — must be transparently cleared, matching
    stdlib's own create_unix_server."""
    sock_path = str(tmp_path / "stale.sock")

    async def main():
        async def handler(reader, writer):
            writer.close()

        # cleanup_socket=False: from 3.13 the server removes its own file
        # on close; a crashed instance removes nothing on any version.
        server1 = await loop.create_unix_server(asyncio.Protocol, sock_path, cleanup_socket=False)
        server1.close()
        await server1.wait_closed()
        assert os.path.exists(sock_path)  # the file itself outlives close()

        server2 = await asyncio.start_unix_server(handler, sock_path)
        server2.close()
        await server2.wait_closed()

    loop.run_until_complete(main())


@pytest.mark.skipif(not hasattr(socket, "AF_UNIX"), reason="AF_UNIX not available")
def test_create_unix_connection_path_and_sock_mutually_exclusive(loop):
    async def main():
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            with pytest.raises(ValueError, match="path and sock"):
                await loop.create_unix_connection(asyncio.Protocol, "/tmp/x", sock=sock)
        finally:
            sock.close()

    loop.run_until_complete(main())


def test_server_start_serving_deferred(loop):
    async def main():
        connected = []

        server = await loop.create_server(
            lambda: Recorder(loop.create_future()), "127.0.0.1", 0, start_serving=False
        )
        addr = server.sockets[0].getsockname()
        assert not server.is_serving()

        # Port is bound but not accepting into protocols yet; a connect
        # completes at TCP level (backlog) without a protocol being made.
        s = socket.create_connection(addr, timeout=2)
        await asyncio.sleep(0.05)
        assert not connected
        await server.start_serving()
        assert server.is_serving()
        s.sendall(b"x")
        await asyncio.sleep(0.1)
        s.close()
        server.close()
        await server.wait_closed()

    loop.run_until_complete(main())


# --------------------------------------------------------------------- #
# readiness + sock_* + signals                                          #
# --------------------------------------------------------------------- #


def test_add_reader_writer_socketpair(loop):
    a, b = socket.socketpair()
    a.setblocking(False)
    b.setblocking(False)
    got = []

    def on_readable():
        try:
            got.append(a.recv(100))
        except BlockingIOError:
            return
        loop.remove_reader(a.fileno())
        loop.stop()

    loop.add_reader(a.fileno(), on_readable)
    loop.call_later(0.02, b.send, b"ping")
    loop.call_later(2, loop.stop)  # safety
    loop.run_forever()
    assert got == [b"ping"]

    writable = []
    loop.add_writer(a.fileno(), lambda: (writable.append(True), loop.stop()))
    loop.call_later(2, loop.stop)
    loop.run_forever()
    assert writable
    assert loop.remove_writer(a.fileno()) is True
    assert loop.remove_writer(a.fileno()) is False
    a.close()
    b.close()


def test_sock_functions(loop):
    async def main():
        listener = socket.socket()
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(("127.0.0.1", 0))
        listener.listen(8)
        listener.setblocking(False)
        addr = listener.getsockname()

        client = socket.socket()
        client.setblocking(False)
        await loop.sock_connect(client, addr)
        server_side, _peer = await loop.sock_accept(listener)

        await loop.sock_sendall(client, b"abcdef" * 1000)
        received = bytearray()
        while len(received) < 6000:
            received.extend(await loop.sock_recv(server_side, 65536))
        assert bytes(received) == b"abcdef" * 1000

        buf = bytearray(16)
        await loop.sock_sendall(server_side, b"into-buffer!")
        n = await loop.sock_recv_into(client, buf)
        assert buf[:n] == b"into-buffer!"

        for s in (client, server_side, listener):
            s.close()

    loop.run_until_complete(main())


def _sock_sendfile_pair(loop):
    """listener/client/server_side triple bound + connected on 127.0.0.1."""
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    listener.setblocking(False)
    return listener


async def _sock_sendfile_connect(loop, listener):
    addr = listener.getsockname()
    client = socket.socket()
    client.setblocking(False)
    await loop.sock_connect(client, addr)
    server_side, _ = await loop.sock_accept(listener)
    return client, server_side


def test_sock_sendfile_native(loop, tmp_path):
    """A real on-disk file has .fileno(), so this exercises the native
    os.sendfile path added alongside the chunked fallback (previously
    sock_sendfile always took the chunked path regardless)."""

    async def main():
        payload = os.urandom(150_000)
        f = tmp_path / "blob.bin"
        f.write_bytes(payload)

        listener = _sock_sendfile_pair(loop)
        client, server_side = await _sock_sendfile_connect(loop, listener)

        with open(f, "rb") as fh:
            sent = await loop.sock_sendfile(client, fh)
        assert sent == len(payload)
        received = bytearray()
        while len(received) < len(payload):
            received.extend(await loop.sock_recv(server_side, 65536))
        assert bytes(received) == payload
        for s in (client, server_side, listener):
            s.close()

    loop.run_until_complete(main())


def test_sock_sendfile_fallback_no_fileno(loop):
    """A file-like object without .fileno() (BytesIO) can't use native
    os.sendfile — must still work via the chunked fallback."""
    import io

    async def main():
        payload = os.urandom(50_000)
        listener = _sock_sendfile_pair(loop)
        client, server_side = await _sock_sendfile_connect(loop, listener)

        sent = await loop.sock_sendfile(client, io.BytesIO(payload))
        assert sent == len(payload)
        received = bytearray()
        while len(received) < len(payload):
            received.extend(await loop.sock_recv(server_side, 65536))
        assert bytes(received) == payload
        for s in (client, server_side, listener):
            s.close()

    loop.run_until_complete(main())


def test_sock_sendfile_fallback_false_raises_without_native(loop):
    """fallback=False must raise SendfileNotAvailableError rather than
    silently falling back when native sendfile isn't usable — previously
    fallback= was accepted but never actually inspected."""
    import io

    async def main():
        listener = _sock_sendfile_pair(loop)
        client, server_side = await _sock_sendfile_connect(loop, listener)
        with pytest.raises(asyncio.SendfileNotAvailableError):
            await loop.sock_sendfile(client, io.BytesIO(b"x"), fallback=False)
        for s in (client, server_side, listener):
            s.close()

    loop.run_until_complete(main())


def test_sock_sendfile_validates_params(loop, tmp_path):
    """Params previously reached os.sendfile/file.read unchecked; now
    matches base_events._check_sendfile_params exactly."""
    f = tmp_path / "blob.bin"
    f.write_bytes(b"x" * 100)

    async def main():
        listener = _sock_sendfile_pair(loop)
        client, server_side = await _sock_sendfile_connect(loop, listener)
        try:
            with open(f, "rb") as fh:
                with pytest.raises(TypeError, match="count must be"):
                    await loop.sock_sendfile(client, fh, count="not-an-int")
                with pytest.raises(ValueError, match="count must be"):
                    await loop.sock_sendfile(client, fh, count=0)
                with pytest.raises(TypeError, match="offset must be"):
                    await loop.sock_sendfile(client, fh, offset="not-an-int")
                with pytest.raises(ValueError, match="offset must be"):
                    await loop.sock_sendfile(client, fh, offset=-1)
            with open(f, "r") as text_fh:  # not binary mode
                with pytest.raises(ValueError, match="binary mode"):
                    await loop.sock_sendfile(client, text_fh)
            dgram = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            try:
                with pytest.raises(ValueError, match="SOCK_STREAM"):
                    with open(f, "rb") as fh:
                        await loop.sock_sendfile(dgram, fh)
            finally:
                dgram.close()
        finally:
            for s in (client, server_side, listener):
                s.close()

    loop.run_until_complete(main())


def test_sock_recvfrom_and_sendto(loop):
    """sock_recvfrom/sock_recvfrom_into/sock_sendto were previously
    unimplemented (fell through to AbstractEventLoop's abstract
    NotImplementedError)."""

    async def main():
        a = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        b = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        a.bind(("127.0.0.1", 0))
        b.bind(("127.0.0.1", 0))
        a.setblocking(False)
        b.setblocking(False)
        try:
            await loop.sock_sendto(a, b"hello", b.getsockname())
            data, addr = await loop.sock_recvfrom(b, 1024)
            assert data == b"hello"
            assert addr == a.getsockname()

            await loop.sock_sendto(a, b"into-buf", b.getsockname())
            buf = bytearray(64)
            n, addr2 = await loop.sock_recvfrom_into(b, buf)
            assert bytes(buf[:n]) == b"into-buf"
            assert addr2 == a.getsockname()
        finally:
            a.close()
            b.close()

    loop.run_until_complete(main())


def test_connect_accepted_socket(loop):
    """connect_accepted_socket previously fell through to
    AbstractEventLoop's abstract NotImplementedError — the generic
    counterpart to this project's own multi-worker socket handoff."""

    async def main():
        listener = socket.socket()
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        listener.setblocking(False)
        addr = listener.getsockname()

        client_raw = socket.socket()
        client_raw.setblocking(False)
        await loop.sock_connect(client_raw, addr)
        server_raw, _peer = await loop.sock_accept(listener)

        server_done = loop.create_future()

        class Echo(asyncio.Protocol):
            def connection_made(self, transport):
                self.transport = transport

            def data_received(self, data):
                self.transport.write(data)

            def connection_lost(self, exc):
                if not server_done.done():
                    server_done.set_result(None)

        transport, _proto = await loop.connect_accepted_socket(Echo, server_raw)
        assert transport is not None

        client_reader, client_writer = await asyncio.open_connection(sock=client_raw)
        client_writer.write(b"ping")
        got = await asyncio.wait_for(client_reader.readexactly(4), 5)
        assert got == b"ping"
        client_writer.close()
        transport.close()
        listener.close()

    loop.run_until_complete(main())


def test_connect_accepted_socket_rejects_dgram(loop):
    async def main():
        dgram = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            with pytest.raises(ValueError, match="Stream Socket"):
                await loop.connect_accepted_socket(asyncio.Protocol, dgram)
        finally:
            dgram.close()

    loop.run_until_complete(main())


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX signal path")
def test_signal_handler(loop):
    hits = []

    def on_signal():
        hits.append(1)
        loop.stop()

    loop.add_signal_handler(signal.SIGUSR1, on_signal)
    loop.call_later(0.05, os.kill, os.getpid(), signal.SIGUSR1)
    loop.call_later(5, loop.stop)  # safety
    loop.run_forever()
    assert hits == [1]
    assert loop.remove_signal_handler(signal.SIGUSR1) is True
    assert loop.remove_signal_handler(signal.SIGUSR1) is False


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX signal.valid_signals()")
def test_signal_handler_rejects_invalid_signal(loop):
    """add_signal_handler previously skipped unix_events._check_signal's
    isinstance(sig, int)/valid_signals() checks, so an invalid signal
    number surfaced whatever error signal.signal() itself happened to
    raise instead of a clear, documented ValueError/TypeError."""
    with pytest.raises(TypeError, match="must be an int"):
        loop.add_signal_handler("not-a-signal", lambda: None)
    with pytest.raises(ValueError, match="invalid signal number"):
        loop.add_signal_handler(99999, lambda: None)


# --------------------------------------------------------------------- #
# TLS via sslproto (R-059 compatibility path)                           #
# --------------------------------------------------------------------- #


def test_tls_echo(loop):
    trustme = pytest.importorskip("trustme")
    import ssl

    ca = trustme.CA()
    server_cert = ca.issue_cert("localhost", "127.0.0.1")

    server_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_cert.configure_cert(server_ctx)
    client_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ca.configure_trust(client_ctx)

    async def main():
        async def handler(reader, writer):
            data = await reader.readexactly(11)
            writer.write(data[::-1])
            await writer.drain()
            writer.close()

        server = await asyncio.start_server(handler, "127.0.0.1", 0, ssl=server_ctx)
        addr = server.sockets[0].getsockname()
        reader, writer = await asyncio.open_connection(
            addr[0], addr[1], ssl=client_ctx, server_hostname="localhost"
        )
        assert writer.get_extra_info("sslcontext") is client_ctx
        writer.write(b"hello world")
        await writer.drain()
        assert await reader.readexactly(11) == b"dlrow olleh"
        writer.close()
        await writer.wait_closed()
        server.close()
        await server.wait_closed()

    loop.run_until_complete(main())


def test_loop_close_with_live_connections():
    """R-122: close() with pending ops cancels and drains cleanly."""
    loop = cadeloop.new_event_loop()

    async def main():
        server, addr = await _echo_server(loop)
        reader, writer = await asyncio.open_connection(*addr)
        writer.write(b"in flight")
        return server, writer

    server, writer = loop.run_until_complete(main())
    assert loop.stats()["connections"] > 0
    loop.close()  # must not hang or leak
    assert loop.is_closed()


# --------------------------------------------------------------------- #
# loop.sendfile (R-036) + R-122 edge-case matrix                        #
# --------------------------------------------------------------------- #


def test_loop_sendfile_native(loop, tmp_path):
    import hashlib

    payload = os.urandom(2 * 1024 * 1024)
    f = tmp_path / "blob.bin"
    f.write_bytes(payload)

    async def main():
        received = bytearray()
        done = loop.create_future()

        class Sink(asyncio.Protocol):
            def data_received(self, data):
                received.extend(data)

            def connection_lost(self, exc):
                if not done.done():
                    done.set_result(None)

        server = await loop.create_server(Sink, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        transport, _proto = await loop.create_connection(
            asyncio.Protocol, "127.0.0.1", port
        )
        transport.write(b"HEAD:")  # pre-queued bytes must not interleave
        with open(f, "rb") as fh:
            sent = await asyncio.wait_for(loop.sendfile(transport, fh), 20)
            assert sent == len(payload)
            assert fh.tell() == len(payload)
        transport.close()
        await asyncio.wait_for(done, 10)
        server.close()
        assert bytes(received[:5]) == b"HEAD:"
        assert hashlib.sha256(received[5:]).hexdigest() == hashlib.sha256(payload).hexdigest()

    loop.run_until_complete(main())


def test_loop_sendfile_offset_count(loop, tmp_path):
    f = tmp_path / "oc.bin"
    f.write_bytes(bytes(range(256)) * 16)

    async def main():
        received = bytearray()
        done = loop.create_future()

        class Sink(asyncio.Protocol):
            def data_received(self, data):
                received.extend(data)

            def connection_lost(self, exc):
                if not done.done():
                    done.set_result(None)

        server = await loop.create_server(Sink, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        transport, _p = await loop.create_connection(asyncio.Protocol, "127.0.0.1", port)
        with open(f, "rb") as fh:
            sent = await loop.sendfile(transport, fh, offset=100, count=1000)
        assert sent == 1000
        transport.close()
        await asyncio.wait_for(done, 10)
        server.close()
        assert bytes(received) == (bytes(range(256)) * 16)[100:1100]

    loop.run_until_complete(main())


def _drain_into(sock, out):
    """Reader-thread body: append everything `sock` receives, until EOF."""
    sock.setblocking(True)
    while True:
        data = sock.recv(1 << 20)
        if not data:
            return
        out += data


@pytest.mark.skipif(not hasattr(os, "sendfile"), reason="native sendfile path (os.sendfile)")
def test_overlapping_sendfile_is_refused(loop, tmp_path):
    """A second loop.sendfile() on a transport whose first was still
    running was accepted. Both transfers parked on the descriptor's one
    writer watch, the second displacing the first -- which then waited
    forever -- and whichever finished first re-enabled write() under the
    other. asyncio refuses the overlap, and so does cadeloop now."""
    first_file = tmp_path / "a.bin"
    first_file.write_bytes(b"A" * (4 << 20))
    second_file = tmp_path / "b.bin"
    second_file.write_bytes(b"B" * 1024)

    async def main():
        a, peer = socket.socketpair()
        t, _ = await loop.create_connection(asyncio.Protocol, sock=a)
        got = bytearray()
        reader = threading.Thread(target=_drain_into, args=(peer, got))
        with open(first_file, "rb") as fa, open(second_file, "rb") as fb:
            first = asyncio.ensure_future(loop.sendfile(t, fa))
            await asyncio.sleep(0.05)  # peer not reading yet: the transfer stalls
            assert not first.done()
            with pytest.raises(RuntimeError, match="already in progress"):
                await asyncio.wait_for(loop.sendfile(t, fb), 2)
            # The refused call left the running transfer's claim alone.
            with pytest.raises(RuntimeError, match="sendfile is in progress"):
                t.write(b"x")
            reader.start()
            try:
                assert await asyncio.wait_for(first, 10) == 4 << 20
            finally:
                t.close()
                reader.join(5)
                peer.close()
        assert bytes(got) == b"A" * (4 << 20)

    loop.run_until_complete(main())


@pytest.mark.skipif(not hasattr(os, "sendfile"), reason="native sendfile path (os.sendfile)")
def test_sendfile_survives_its_writer_watch_being_replaced(loop, tmp_path):
    """A native transfer that finds the socket full waits on a writer watch
    of the transport's descriptor. Another add_writer() on that descriptor
    replaces -- and so cancels -- the watch, after which nothing resolved
    the wait: the transfer re-checked it forever and never sent another
    byte. It now notices the cancelled watch and retries the send."""
    payload = tmp_path / "big.bin"
    payload.write_bytes(b"x" * (4 << 20))

    async def main():
        a, peer = socket.socketpair()
        t, _ = await loop.create_connection(asyncio.Protocol, sock=a)
        fd = t.fileno()
        got = bytearray()
        reader = threading.Thread(target=_drain_into, args=(peer, got))
        with open(payload, "rb") as f:
            task = asyncio.ensure_future(loop.sendfile(t, f))
            # The peer is not reading, so the transfer parks on its watch;
            # take the watch away as a competing add_writer() does.
            for _ in range(500):
                if loop._core.remove_writer(fd):
                    break
                await asyncio.sleep(0.001)
            else:
                pytest.fail("the transfer never parked on a writer watch")
            reader.start()
            try:
                assert await asyncio.wait_for(task, 5) == 4 << 20
            finally:
                t.close()
                reader.join(5)
                peer.close()
        assert len(got) == 4 << 20

    loop.run_until_complete(main())


def test_rst_during_write_surfaces_connection_lost(loop):
    # R-122: peer sets SO_LINGER=0 and closes -> RST. The writer's
    # transport must report connection_lost with an error, not hang.
    async def main():
        lost = loop.create_future()

        class Server(asyncio.Protocol):
            def connection_made(self, transport):
                # SO_LINGER(0) + close = RST instead of FIN. Wrap the
                # transport's fileno directly and detach() before the
                # wrapper is GC'd, rather than os.dup()+close(): os.dup()
                # assumes a CRT fd-table entry, which a raw Windows SOCKET
                # (what transport.fileno() returns there) is not — dup()
                # raises "Bad file descriptor" on Windows. detach() sets
                # the option on the real socket without ever needing a
                # second descriptor, so it works identically everywhere.
                sock = socket.socket(fileno=transport.fileno())
                sock.setsockopt(
                    socket.SOL_SOCKET, socket.SO_LINGER,
                    __import__("struct").pack("ii", 1, 0),
                )
                sock.detach()
                transport.abort()

        class Client(asyncio.Protocol):
            def __init__(self):
                self.transport = None

            def connection_made(self, transport):
                self.transport = transport

            def connection_lost(self, exc):
                if not lost.done():
                    lost.set_result(exc)

        server = await loop.create_server(Server, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        tr, client = await loop.create_connection(Client, "127.0.0.1", port)
        # Write into the (about-to-be-reset) connection until failure.
        for _ in range(50):
            if tr.is_closing():
                break
            tr.write(b"x" * 65536)
            await asyncio.sleep(0.02)
        await asyncio.wait_for(lost, 10)
        server.close()

    loop.run_until_complete(main())


def test_drip_fed_request_head_completes(loop):
    # R-122 drip-feed: one byte at a time must still parse into a full
    # request (no partial-buffer loss across recv boundaries).
    async def main():
        lid, bound, _fd = loop._core.http_listen(
            "127.0.0.1", 0, _drip_app, loop
        )
        port = bound[1]
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        raw = b"GET /drip HTTP/1.1\r\nhost: a\r\nconnection: close\r\n\r\n"
        for i in range(0, len(raw), 3):
            writer.write(raw[i : i + 3])
            await writer.drain()
            await asyncio.sleep(0.005)
        data = await asyncio.wait_for(reader.read(), 10)
        assert b"200" in data.split(b"\r\n", 1)[0]
        assert b"/drip" in data
        writer.close()
        loop._core.listener_close(lid)

    loop.run_until_complete(main())


async def _drip_app(scope, receive, send):
    await receive()
    await send(
        {"type": "http.response.start", "status": 200, "headers": []}
    )
    await send({"type": "http.response.body", "body": scope["raw_path"]})


def test_graceful_close_leaves_no_pool_slots_behind(loop):
    """Baseline for the two below: an ordinary close must not retain pool
    slots. Its recv has normally already completed with EOF, so this does
    not exercise the cancellation path — it pins the steady state that the
    cancellation tests measure against."""

    async def main():
        server, addr = await _echo_server(loop)
        for _ in range(25):
            reader, writer = await asyncio.open_connection(*addr)
            writer.write(b"ping")
            await writer.drain()
            assert await reader.readexactly(4) == b"ping"
            writer.close()
            try:
                await writer.wait_closed()
            except OSError:
                pass  # peer-reset flavours differ across platforms
        server.close()
        await server.wait_closed()
        for _ in range(20):
            await asyncio.sleep(0)
        await asyncio.sleep(0.05)

    loop.run_until_complete(main())
    assert loop._core.stats()["buffers_in_use"] == 0


def test_abort_with_ops_in_flight_releases_pool_slots(loop):
    """R-073: `abort()` cancels a posted recv, and `CancelIoEx`/`ECANCELED`
    only *requests* cancellation — the op's buffer reference is released
    when the completion is finally reaped. Dropping the op mapping at
    teardown (as the code used to) orphaned that completion, so every
    aborted connection leaked its pool slot for the life of the process.

    The queued writes matter too, though this counter cannot see them:
    `post_send` points the kernel straight at the queued `WriteBuf` memory,
    which teardown used to drop with the transport entry. That is a
    use-after-free rather than a leak, so it shows up under PageHeap/ASan,
    not here — this test at least drives the path. Both reported by Codex
    review on PR #1.
    """
    import threading

    payload = b"x" * (256 * 1024)  # big enough to stay queued

    # A peer that accepts and never reads, deliberately NOT a cadeloop
    # server: only the client side should own pool slots, so the assertion
    # measures this loop and nothing else.
    lsock = socket.socket()
    lsock.bind(("127.0.0.1", 0))
    lsock.listen(16)
    addr = lsock.getsockname()
    accepted = []
    stop = threading.Event()

    def acceptor():
        while not stop.is_set():
            try:
                c, _ = lsock.accept()
            except OSError:
                return
            accepted.append(c)

    t = threading.Thread(target=acceptor, daemon=True)
    t.start()

    async def main():
        for _ in range(10):
            _reader, writer = await asyncio.open_connection(*addr)
            for _ in range(8):
                writer.write(payload)
            writer.transport.abort()  # recv AND send cancelled in flight
        for _ in range(20):
            await asyncio.sleep(0)
        await asyncio.sleep(0.05)

    try:
        loop.run_until_complete(main())
        assert loop._core.stats()["buffers_in_use"] == 0
    finally:
        stop.set()
        lsock.close()
        for c in accepted:
            c.close()
        t.join(timeout=2)


def test_datagram_close_releases_its_recv_slot(loop):
    """A datagram endpoint's recv slot has a single reference, so releasing
    it straight after `cancel()` handed a still-kernel-owned buffer back to
    the pool. It now travels with the op and is released on reap."""

    class P(asyncio.DatagramProtocol):
        def datagram_received(self, data, addr):
            pass

    async def main():
        for _ in range(15):
            transport, _proto = await loop.create_datagram_endpoint(
                P, local_addr=("127.0.0.1", 0)
            )
            transport.close()
        for _ in range(20):
            await asyncio.sleep(0)
        await asyncio.sleep(0.05)

    loop.run_until_complete(main())
    assert loop._core.stats()["buffers_in_use"] == 0


def test_listener_keeps_accepting_after_many_connections(loop):
    """R-032: the accept pool must never end up empty on a live listener.
    Every path that removes an accept op — including one that completes
    with a cancellation error — has to re-arm, or the listener goes
    permanently deaf while still reporting itself as serving. Reported by
    Codex review on PR #1 (raised twice)."""

    async def main():
        server, addr = await _echo_server(loop)
        for i in range(60):
            reader, writer = await asyncio.open_connection(*addr)
            writer.write(b"ping")
            await writer.drain()
            assert await asyncio.wait_for(reader.readexactly(4), 5) == b"ping", f"stalled at {i}"
            writer.close()
        server.close()
        await server.wait_closed()

    loop.run_until_complete(main())
    assert loop._core.stats()["accept_starved"] == 0


def test_close_with_a_pending_connect_releases_it():
    """R-122: loop close sweeps transports, listeners and datagram
    endpoints, but a standalone `connect()` op belongs to none of them. It
    used to keep its future, its buffers and an open socket alive for as
    long as the closed core existed. Reported by Codex review on PR #1."""
    lp = cadeloop.new_event_loop()
    asyncio.set_event_loop(lp)
    try:
        # 198.51.100.0/24 is TEST-NET-2: reserved, so the connect stays
        # pending rather than completing or refusing promptly.
        fut = asyncio.ensure_future(
            asyncio.wait_for(lp.create_connection(asyncio.Protocol, "198.51.100.1", 9), 0.2),
            loop=lp,
        )
        try:
            lp.run_until_complete(asyncio.sleep(0.05))
        except Exception:
            pass
        fut.cancel()
    finally:
        asyncio.set_event_loop(None)
        lp.close()  # must not hang, leak the socket, or leave the op live
    assert lp.is_closed()


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX signal disposition")
def test_close_restores_signal_disposition():
    """A handler left installed by close() points the signal module at a
    _dispatch that returns immediately once the loop is closed, so the
    signal is silently swallowed for the rest of the process instead of
    resuming default behavior. Reported by Codex review on PR #1 (twice)."""
    import signal as signal_module

    before = signal_module.getsignal(signal_module.SIGUSR1)
    lp = cadeloop.new_event_loop()
    try:
        lp.add_signal_handler(signal_module.SIGUSR1, lambda: None)
        assert signal_module.getsignal(signal_module.SIGUSR1) is not before
    finally:
        lp.close()
    assert signal_module.getsignal(signal_module.SIGUSR1) is signal_module.SIG_DFL
    signal_module.signal(signal_module.SIGUSR1, before)


def test_sendfile_fallback_honors_offset_zero(loop, tmp_path):
    """The seek was guarded by `if offset:`, so the default offset=0 sent
    from the file's CURRENT position on any fallback path (BytesIO, SSL,
    Windows) while the native path sent from byte zero — the same call
    returning different bytes depending on which path ran. Reported by
    Codex review on PR #1 (twice)."""
    payload = b"HEADER" + bytes((i % 251) for i in range(1000))
    path = tmp_path / "payload.bin"
    path.write_bytes(payload)

    received = []

    async def main():
        async def handler(reader, writer):
            received.append(await reader.read(-1))
            writer.close()

        server = await asyncio.start_server(handler, "127.0.0.1", 0)
        addr = server.sockets[0].getsockname()
        _reader, writer = await asyncio.open_connection(*addr)
        with open(path, "rb") as fh:
            fh.read(6)  # advance past HEADER, as a prior read would
            assert fh.tell() == 6
            # offset=0 must mean byte zero, not "wherever the file is".
            await loop._sendfile_fallback(writer.transport, fh, 0, None)
        writer.close()
        await asyncio.sleep(0.1)
        server.close()
        await server.wait_closed()

    loop.run_until_complete(main())
    assert received, "handler never ran"
    assert received[0] == payload, (
        f"sent {len(received[0])} bytes starting {received[0][:8]!r}; "
        f"expected the whole {len(payload)}-byte file from byte zero"
    )


def test_write_after_write_eof_raises(loop):
    """The asyncio write-transport contract raises here. Silently
    succeeding let protocol code believe output was queued when it can
    never reach the peer — undetected truncation. A CLOSED transport still
    drops silently, which is also the contract. Reported by Codex review
    on PR #1 (twice)."""

    async def main():
        server, addr = await _echo_server(loop)
        _reader, writer = await asyncio.open_connection(*addr)
        t = writer.transport
        t.write(b"before")
        t.write_eof()
        with pytest.raises(RuntimeError, match="write_eof"):
            t.write(b"after")
        t.close()
        server.close()
        await server.wait_closed()

    loop.run_until_complete(main())


def test_set_write_buffer_limits_derives_high_from_low(loop):
    """asyncio defines high as 4 * low when only low is supplied; a fixed
    64 KiB rejected low > 64 KiB outright and gave a different pause
    threshold from every other loop. Reported by Codex review on PR #1."""

    async def main():
        server, addr = await _echo_server(loop)
        _reader, writer = await asyncio.open_connection(*addr)
        t = writer.transport
        t.set_write_buffer_limits(low=256 * 1024)  # would have raised
        assert t.get_write_buffer_limits() == (256 * 1024, 4 * 256 * 1024)
        t.close()
        server.close()
        await server.wait_closed()

    loop.run_until_complete(main())


@pytest.mark.skipif(sys.platform == "win32", reason="fd counting is POSIX-only")
def test_failing_protocol_factory_does_not_leak_the_connected_socket(loop):
    """Between a successful connect and the transport that would own it,
    the descriptor has no owner. A protocol_factory that raises therefore
    leaked one connected socket per failure -- invisible until the process
    ran out of them."""

    def open_fds():
        return len(os.listdir("/proc/self/fd"))

    async def main():
        server, addr = await _echo_server(loop)
        try:

            def boom():
                raise RuntimeError("no protocol for you")

            for _ in range(3):  # warm any lazily-created fds first
                with pytest.raises(RuntimeError, match="no protocol"):
                    await loop.create_connection(boom, *addr)
            before = open_fds()
            for _ in range(20):
                with pytest.raises(RuntimeError, match="no protocol"):
                    await loop.create_connection(boom, *addr)
            leaked = open_fds() - before
        finally:
            server.close()
            await server.wait_closed()
        # One-sided on purpose: deferred closes from EARLIER tests can
        # land inside this window under full-suite ordering, driving the
        # delta negative. The bug this pins was strictly positive (+1 per
        # failed connect), so only growth is a failure.
        assert leaked <= 0, f"{leaked} descriptors leaked across 20 failed connects"

    loop.run_until_complete(main())


def test_get_extra_info_socket_is_live_and_non_owning(loop):
    """Libraries reach for the socket through the standard transport API
    to read the family or set an option such as keepalive; returning None
    for a live connection made them fail or silently skip that setup.

    The object must not be a second owner of the engine's descriptor: the
    engine closes that one at teardown, and a second close could land on
    a number the OS has since handed to an unrelated connection."""

    class P(asyncio.Protocol):
        pass

    async def main():
        server, addr = await _echo_server(loop)
        try:
            transport, _ = await loop.create_connection(P, *addr)
            sock = transport.get_extra_info("socket")
            assert sock is not None, 'get_extra_info("socket") returned None'
            assert sock.family == socket.AF_INET
            assert sock.type == socket.SOCK_STREAM
            assert sock.getpeername()[:2] == tuple(addr[:2])
            # Standard use: read and set an option through the wrapper.
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
            assert sock.getsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE) == 1
            # Stable across calls -- not a fresh dup each time.
            assert transport.get_extra_info("socket") is sock
            # The transport's close must be final even though this
            # object wraps the transport's own handle: closed under it, the
            # handle is let go first, so the object reads -1 rather than a
            # number the OS may hand to an unrelated connection.
            transport.close()
            await asyncio.sleep(0.05)
            assert sock.fileno() == -1, "the transport's close left its socket open"
            with pytest.raises(OSError):
                sock.getsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE)
        finally:
            server.close()
            await server.wait_closed()

    loop.run_until_complete(main())


def test_a_read_taken_before_a_pause_stays_ahead_of_one_held_during_it(loop):
    """The smallest case of test_a_stream_read_through_pauses_arrives_in_order.
    The peer's bytes are in the socket; the loop takes the first 4 KiB,
    queues it for the protocol and reads the next 16 KiB straight away.
    Before the 4 KiB is delivered a callback pauses reading, and another
    transport's write applies the read that has just finished: paused, so
    it was put with the held bytes -- and the 4 KiB joined them a moment
    later, behind it."""
    payload = os.urandom(4096 + 16384 + 8000)
    received = bytearray()

    class Reader(asyncio.Protocol):
        def data_received(self, data):
            received.extend(data)

    async def main():
        listener = socket.socket()
        listener.bind(("127.0.0.1", 0))
        listener.listen(4)
        addr = listener.getsockname()
        x, _ = await loop.create_connection(Reader, *addr)
        peer, _ = listener.accept()
        z, _ = await loop.create_connection(asyncio.Protocol, *addr)
        stalled, _ = listener.accept()  # reads nothing
        await asyncio.sleep(0.02)
        taken = loop.stats()["bytes_received"]

        def once_the_first_read_is_in():
            # Run before the iteration's I/O callbacks: the loop counts a
            # read when it takes it off the socket, ahead of delivering it.
            if loop.stats()["bytes_received"] == taken:
                loop.call_soon(once_the_first_read_is_in)
                return
            x.pause_reading()
            z.write(b"\0" * (16 << 20))  # more than the socket takes

        def go():
            peer.sendall(payload)
            loop.call_soon(once_the_first_read_is_in)

        loop.call_soon(go)
        await asyncio.sleep(0.1)
        assert not received, "reading was paused before anything was delivered"
        x.resume_reading()
        deadline = loop.time() + 5
        while len(received) < len(payload) and loop.time() < deadline:
            await asyncio.sleep(0.005)
        for transport in (x, z):
            transport.abort()
        for sock in (peer, stalled, listener):
            sock.close()
        await asyncio.sleep(0.01)

    loop.run_until_complete(main())
    assert bytes(received) == payload


def test_ipv6_addresses_keep_flowinfo_and_scope_id(loop):
    """Python represents an IPv6 address as (host, port, flowinfo,
    scope_id). Flattening it to two elements loses the interface scope,
    and a link-local peer's address then cannot be passed back to
    sendto()."""

    class P(asyncio.Protocol):
        pass

    async def main():
        # The callback closes its side. One that keeps the writer open and
        # forgets it leaves the connection to the interpreter: 3.11's
        # wait_closed() does not wait for it and 3.13 drops the writer at
        # once, but on 3.12 the protocol holds the writer and
        # wait_closed() waits for good -- on asyncio's own loop as well.
        server = await asyncio.start_server(lambda r, w: w.close(), "::1", 0)
        try:
            addr = server.sockets[0].getsockname()
            transport, _ = await loop.create_connection(P, "::1", addr[1])
            peer = transport.get_extra_info("peername")
            name = transport.get_extra_info("sockname")
            assert len(peer) == 4, f"IPv6 peername lost its scope fields: {peer!r}"
            assert len(name) == 4, f"IPv6 sockname lost its scope fields: {name!r}"
            assert peer[1] == addr[1]
            transport.close()
            await asyncio.sleep(0.05)
        finally:
            server.close()
            await server.wait_closed()

    try:
        loop.run_until_complete(main())
    except OSError as exc:  # no IPv6 loopback on this host
        pytest.skip(f"IPv6 unavailable: {exc}")


def test_datagram_sendto_round_trips_an_ipv6_address(loop):
    """The four-element form has to be accepted on the way back out --
    it is exactly what datagram_received hands the application."""

    got = []

    class Echo(asyncio.DatagramProtocol):
        def datagram_received(self, data, addr):
            got.append((data, addr))

    async def main():
        t1, _ = await loop.create_datagram_endpoint(Echo, local_addr=("::1", 0))
        t2, _ = await loop.create_datagram_endpoint(Echo, local_addr=("::1", 0))
        try:
            dest = t1.get_extra_info("sockname")
            assert len(dest) == 4, dest
            t2.sendto(b"ping", dest)  # 4-tuple straight back into sendto
            for _ in range(50):
                await asyncio.sleep(0.01)
                if got:
                    break
            assert got, "no datagram arrived at the 4-tuple address"
            assert got[0][0] == b"ping"
            assert len(got[0][1]) == 4, got[0][1]
        finally:
            t1.close()
            t2.close()
            await asyncio.sleep(0.05)

    try:
        loop.run_until_complete(main())
    except OSError as exc:
        pytest.skip(f"IPv6 unavailable: {exc}")


def test_sendto_rejects_a_malformed_address_tuple(loop):
    """The 4-element form is IPv6-only, and neither form may be a
    different length -- worth checking on a host without IPv6, where the
    round-trip test above can only skip."""

    class P(asyncio.DatagramProtocol):
        pass

    async def main():
        transport, _ = await loop.create_datagram_endpoint(P, local_addr=("127.0.0.1", 0))
        try:
            with pytest.raises(ValueError, match="IPv6-only"):
                transport.sendto(b"x", ("127.0.0.1", 9, 0, 0))
            with pytest.raises(ValueError, match="2 elements"):
                transport.sendto(b"x", ("127.0.0.1", 9, 0))
            # A host name is resolved, as by the socket module's sendto();
            # a failed lookup goes to error_received, as in asyncio.
            errors = []
            transport.get_protocol().error_received = errors.append
            transport.sendto(b"x", ("name.invalid", 9))
            assert len(errors) == 1 and isinstance(errors[0], OSError), errors
        finally:
            transport.close()
            await asyncio.sleep(0.05)

    loop.run_until_complete(main())


def test_create_server_rejects_a_datagram_socket(loop):
    """A SOCK_DGRAM sock= was detached and registered as a listener;
    accept() then failed forever while the listener rearmed after each
    failure, so the caller got an apparently serving Server that only
    logged accept errors."""
    udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    udp.bind(("127.0.0.1", 0))
    try:
        with pytest.raises(ValueError, match="stream socket"):
            loop.run_until_complete(
                loop.create_server(asyncio.Protocol, sock=udp)
            )
        # Rejected before ownership transferred, so it is still ours.
        assert udp.fileno() != -1
    finally:
        udp.close()


def test_data_received_exception_closes_the_transport(loop):
    """The next receive is already posted by the time the callback runs,
    so reporting the exception and carrying on kept feeding bytes to a
    protocol whose state may be inconsistent. The stdlib's socket
    transport treats this as fatal."""
    lost = []
    seen = []

    class Boom(asyncio.Protocol):
        def data_received(self, data):
            seen.append(data)
            raise RuntimeError("protocol is confused now")

        def connection_lost(self, exc):
            lost.append(exc)

    reported = []
    loop.set_exception_handler(lambda lp, ctx: reported.append(ctx.get("message", "")))

    async def main():
        server, addr = await _echo_server(loop)
        try:
            transport, _ = await loop.create_connection(Boom, *addr)
            transport.write(b"first")
            for _ in range(100):
                await asyncio.sleep(0.02)
                if lost:
                    break
            assert seen, "the protocol never received anything"
            assert lost, "connection_lost never ran; the transport stayed open"
            assert transport.is_closing()
            assert any("protocol.data_received() call failed" in m for m in reported), reported
        finally:
            server.close()
            await server.wait_closed()

    loop.run_until_complete(main())


def test_pause_reading_withholds_the_in_flight_read(loop):
    """A protocol pauses to bound its own memory. The read already in
    flight when it paused was delivered anyway, handing it another full
    buffer past the limit that prompted the pause.

    The count is asserted against the chunk that TRIGGERED the pause, not
    against a count sampled afterwards -- the extra delivery lands in the
    same tick, so sampling later sees it as the baseline and the test
    proves nothing. (It did, until this was checked against the unfixed
    build.)"""
    total = 512 * 1024
    chunks = []

    class Pauser(asyncio.Protocol):
        def connection_made(self, transport):
            self.transport = transport

        def data_received(self, data):
            chunks.append(data)
            if len(chunks) == 1:
                self.transport.pause_reading()

    async def main():
        server, addr = await _echo_server(loop)
        try:
            transport, _ = await loop.create_connection(Pauser, *addr)
            transport.write(b"z" * total)
            for _ in range(100):
                await asyncio.sleep(0.02)
                if chunks:
                    break
            assert chunks, "nothing was received at all"
            assert not transport.is_reading()
            # Exactly the chunk that caused the pause -- no more, however
            # long the peer keeps sending.
            await asyncio.sleep(0.5)
            assert len(chunks) == 1, (
                f"{len(chunks) - 1} chunk(s) delivered to a paused protocol"
            )
            transport.resume_reading()
            for _ in range(200):
                await asyncio.sleep(0.02)
                if sum(len(c) for c in chunks) >= total:
                    break
            # Every byte arrives exactly once: the held read is delivered
            # on resume, ahead of the next one, and nothing is duplicated.
            assert sum(len(c) for c in chunks) == total, (
                f"{sum(len(c) for c in chunks)} of {total} bytes"
            )
            assert b"".join(chunks) == b"z" * total
            transport.close()
            await asyncio.sleep(0.05)
        finally:
            server.close()
            await server.wait_closed()

    loop.run_until_complete(main())


def test_create_server_starts_listening_on_a_bound_socket(loop):
    """stdlib create_server() accepts a bound-but-not-listening socket and
    calls listen() itself. Without that, native accepts were posted
    against a socket in no state to accept them: every post failed, the
    listener rearmed after each failure, and the caller got a Server that
    looked healthy and could never take a connection."""
    bound = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    bound.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    bound.bind(("127.0.0.1", 0))  # deliberately NOT listening
    addr = bound.getsockname()
    got = []

    class P(asyncio.Protocol):
        def data_received(self, data):
            got.append(data)

    async def main():
        server = await loop.create_server(P, sock=bound)
        try:
            r, w = await asyncio.open_connection(*addr)
            w.write(b"hello")
            await w.drain()
            for _ in range(100):
                await asyncio.sleep(0.02)
                if got:
                    break
            assert got == [b"hello"], got
            w.close()
        finally:
            server.close()
            await server.wait_closed()

    loop.run_until_complete(main())


def test_tfo_and_loopback_fast_path_reach_the_core(loop_factory=None):
    """Both were exposed in Config, documented under R-038, and read by
    nothing -- `tfo=True` was a silent no-op and the default-on loopback
    fast path was never applied."""
    # The observable contract at this layer is that the core accepts them
    # and a listener still comes up; the options themselves are
    # kernel-side and platform-specific.
    lp = cadeloop.Loop(tfo=False, loopback_fast_path=True)
    try:
        assert lp._core is not None
    finally:
        lp.close()
    cfg = cadeloop.Config(tfo=True, loopback_fast_path=False)
    assert cfg.tfo is True and cfg.loopback_fast_path is False


def test_create_connection_rejects_a_datagram_socket(loop):
    """A datagram sock= got the native STREAM transport, which applies
    byte-stream flow control and EOF semantics to packet I/O."""
    udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    udp.bind(("127.0.0.1", 0))
    try:
        with pytest.raises(ValueError, match="stream socket"):
            loop.run_until_complete(loop.create_connection(asyncio.Protocol, sock=udp))
        assert udp.fileno() != -1, "rejected before ownership transferred"
    finally:
        udp.close()


@pytest.mark.skipif(
    not hasattr(os, "sendfile"),
    reason="the native sendfile path is only reachable where os.sendfile exists",
)
def test_sendfile_reports_position_after_an_interrupted_transfer(loop, monkeypatch):
    """sendfile leaves the file positioned after the bytes actually sent.
    `os.sendfile` takes an explicit offset and does NOT advance the file
    position itself, so the seek is the only thing that establishes it --
    and doing it solely on the success path left tell() at the original
    offset after a transfer that had already put bytes on the wire, so a
    caller retrying from the reported position sent them twice.

    The failure is injected rather than raced: a cancel loses to loopback
    every time, and a test that cannot reach the path it names proves
    nothing."""
    import tempfile

    payload = b"abcdefghij" * 4096
    sent_before_failure = 1024

    with tempfile.TemporaryFile() as fh:
        fh.write(payload)
        fh.flush()
        fh.seek(0)
        a, b = socket.socketpair()
        real_sendfile = os.sendfile
        calls = []

        def flaky(out_fd, in_fd, offset, blocksize, *args):
            calls.append(1)
            if len(calls) > 1:
                raise BrokenPipeError(32, "peer went away mid-transfer")
            return real_sendfile(out_fd, in_fd, offset, sent_before_failure)

        class _Wrapper:
            # _sendfile_native_fd revalidates the transport per iteration
            # now; this stands in for one over the raw socketpair end.
            def is_closing(self):
                return False

            def fileno(self):
                return a.fileno()

        monkeypatch.setattr(os, "sendfile", flaky)
        try:
            with pytest.raises(BrokenPipeError):
                loop.run_until_complete(loop._sendfile_native_fd(_Wrapper(), fh, 0, None))
            assert fh.tell() == sent_before_failure, (
                f"tell() reports {fh.tell()} after {sent_before_failure} bytes were sent"
            )
        finally:
            a.close()
            b.close()


@pytest.mark.skipif(sys.platform == "win32", reason="AF_UNIX transports are POSIX-only (R-057)")
def test_unix_transport_reports_its_addresses(loop, tmp_path):
    """netsys::peername/sockname only parsed Internet sockaddrs, so an
    AF_UNIX connection's addresses failed to parse and were dropped:
    get_extra_info returned None on a live transport, leaving no way to
    learn the socket path."""
    path = str(tmp_path / "s.sock")
    got = {}

    class P(asyncio.Protocol):
        def connection_made(self, transport):
            got["server_peer"] = transport.get_extra_info("peername")
            got["server_sock"] = transport.get_extra_info("sockname")

    async def main():
        server = await loop.create_unix_server(P, path)
        try:
            transport, _ = await loop.create_unix_connection(asyncio.Protocol, path)
            try:
                assert transport.get_extra_info("sockname") is not None
                assert transport.get_extra_info("peername") == path, (
                    transport.get_extra_info("peername")
                )
                for _ in range(50):
                    await asyncio.sleep(0.02)
                    if got:
                        break
                assert got.get("server_sock") == path, got
            finally:
                transport.close()
                await asyncio.sleep(0.05)
        finally:
            server.close()
            await server.wait_closed()

    loop.run_until_complete(main())


def test_sendfile_fallback_reports_position_after_a_failed_write(loop):
    """The same contract on the path Windows and every SSL transport
    actually take. Here the reads advance the position on their own, so
    it only diverges when the transfer stops between a read and its
    write -- and then tell() is ahead of what reached the peer, which is
    the direction that makes a retrying caller SKIP bytes."""
    import io

    payload = b"abcdefghij" * 4096
    fh = io.BytesIO(payload)

    class FailingTransport:
        def __init__(self):
            self.written = 0
            self.writes = 0

        def write(self, data):
            self.writes += 1
            if self.writes > 1:
                raise ConnectionResetError("peer went away")
            self.written += len(data)

        def get_write_buffer_size(self):
            return 0

        def is_closing(self):
            # Part of the WriteTransport ABC, so every real transport has
            # it. This double failed here on a RAISING write, which is a
            # different path from the silent-discard one is_closing()
            # guards -- it must stay open for the raise to be reached.
            return False

    t = FailingTransport()
    with pytest.raises(ConnectionResetError):
        loop.run_until_complete(loop._sendfile_fallback(t, fh, 0, None))
    assert fh.tell() == t.written, (
        f"tell() reports {fh.tell()} but only {t.written} bytes reached the transport"
    )


def test_close_wakes_serve_forever(loop):
    """The future serve_forever parked on was anonymous, so close() could
    not reach it: a server closed by another task left the coroutine
    pending for good, even after wait_closed() had returned, and the
    caller had to separately cancel a server it had already closed."""

    async def main():
        server = await loop.create_server(asyncio.Protocol, "127.0.0.1", 0)
        task = loop.create_task(server.serve_forever())
        await asyncio.sleep(0.05)
        assert not task.done()
        server.close()
        await server.wait_closed()
        # The point: no explicit task.cancel() here.
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 5.0)

    loop.run_until_complete(main())


def test_close_reaps_the_ops_it_cancels(loop):
    """close() cancels every in-flight op, and R-073 forbids freeing a
    cancelled op's buffers until its completion comes back -- the kernel
    may still be writing into a receive slot or reading from a send
    buffer. So teardown parks them in `reap_guards` and leaves the release
    to the next dispatch. A closed loop has no next dispatch: without a
    reap at close, whatever those ops held stayed resident for as long as
    anything referenced the dead loop.

    The datagram endpoint is the portable case -- a UDP endpoint always
    has a receive posted, so closing the loop always cancels one and
    always parks its slot. The queued-send case below only arises where
    the platform actually parks a partial write.
    """

    async def main():
        await loop.create_datagram_endpoint(asyncio.DatagramProtocol, local_addr=("127.0.0.1", 0))
        await asyncio.sleep(0)

    loop.run_until_complete(main())
    assert loop.stats()["ops_by_target"]["dgram"] >= 1, (
        "no datagram op outstanding; the test is not exercising the guard"
    )
    loop.close()
    assert loop.stats()["unreaped_ops"] == 0, (
        "close() left a receive slot pinned to a cancelled op it never reaped"
    )


def test_close_reaps_the_buffers_of_the_sends_it_cancels(loop):
    """The stream half of the same discipline: a send cancelled at close
    still owns its write queue until the completion is dequeued.

    Whether a send can be made to park with a remainder is a platform
    property -- IOCP takes a large WSASend whole where writev on a socket
    with a small peer receive buffer stops short -- so the precondition is
    a skip, not a failure. The guard itself is covered portably above.
    """
    srv = socket.socket()
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    # A small receive buffer is what makes the send stop short with a
    # remainder still queued; on a default-sized loopback socket the whole
    # payload is absorbed and there is nothing left in flight to cancel.
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
    srv.bind(("127.0.0.1", 0))
    srv.listen(1)
    peer = None
    transport = None
    parked = False
    try:

        async def main():
            nonlocal peer, transport, parked
            transport, _ = await loop.create_connection(asyncio.Protocol, *srv.getsockname())
            peer, _ = srv.accept()
            transport.write(b"x" * (8 * 1024 * 1024))
            for _ in range(20):
                await asyncio.sleep(0.01)
                if transport.get_write_buffer_size() > 0 and loop.stats()["ops_by_target"]["send"]:
                    parked = True
                    return

        loop.run_until_complete(main())
        if not parked:
            pytest.skip("this platform did not park a send with a queued remainder")
        loop.close()
        assert loop.stats()["unreaped_ops"] == 0, (
            "close() left write buffers pinned to cancelled ops it never reaped"
        )
    finally:
        if peer is not None:
            peer.close()
        srv.close()


def test_a_failed_ssl_protocol_build_does_not_leak_the_connection(loop):
    """`_make_ssl_context` returns anything that is not a bool unchanged,
    so `ssl="bad"` reaches `_make_ssl_protocol` and raises inside
    wrap_bio. The protocol was built outside the rollback try, so that
    raised past the only code that would have closed the descriptor --
    one connected socket leaked per failure, invisible until the process
    ran out. Reported by Codex on PR #1."""
    srv = socket.socket()
    srv.bind(("127.0.0.1", 0))
    # Every attempt completes a connection the server never accepts, so
    # the backlog must outlast the run or the connects themselves block.
    srv.listen(128)
    try:

        async def attempt():
            # AttributeError: _make_ssl_context hands back the non-bool
            # unchanged, so wrap_bio is looked up on a str.
            with pytest.raises(AttributeError):
                await loop.create_connection(asyncio.Protocol, *srv.getsockname(), ssl="bad")

        before = _open_fd_count()
        for _ in range(12):
            loop.run_until_complete(attempt())
        after = _open_fd_count()
        # A few descriptors of slack for unrelated churn; the bug leaked
        # one per attempt, so 12 attempts moved this by 12.
        assert after - before < 6, (
            f"open descriptors grew from {before} to {after} over 12 failed attempts"
        )
    finally:
        srv.close()


def _open_fd_count():
    """Open descriptors for this process, or handles on Windows."""
    if hasattr(os, "listdir") and os.path.isdir("/proc/self/fd"):
        return len(os.listdir("/proc/self/fd"))
    import gc as _gc

    return len([o for o in _gc.get_objects() if isinstance(o, socket.socket)])


def test_sendfile_validates_its_parameters_like_sock_sendfile(loop):
    """`sock_sendfile` validated binary mode, offset and count; `sendfile`
    validated none of them, despite sock_sendfile's docstring claiming the
    two mirrored each other's "validation shape exactly". count=0 quietly
    returned zero instead of raising and a text-mode file went straight to
    os.sendfile. Both now share one `_check_sendfile_params`. Reported by
    Codex on PR #1."""
    import tempfile

    async def main():
        transport, _ = await loop.create_connection(asyncio.Protocol, *srv.getsockname())
        try:
            with tempfile.NamedTemporaryFile("wb", suffix=".bin", delete=False) as fh:
                fh.write(b"payload" * 100)
                path = fh.name
            with open(path, "rb") as binf:
                with pytest.raises(ValueError, match="count must be a positive"):
                    await loop.sendfile(transport, binf, count=0)
                with pytest.raises(ValueError, match="count must be a positive"):
                    await loop.sendfile(transport, binf, count=-1)
                with pytest.raises(TypeError, match="count must be a positive"):
                    await loop.sendfile(transport, binf, count="lots")
                with pytest.raises(ValueError, match="offset must be a non-negative"):
                    await loop.sendfile(transport, binf, offset=-1)
            with open(path, "r") as textf:
                with pytest.raises(ValueError, match="binary mode"):
                    await loop.sendfile(transport, textf)
            os.unlink(path)
        finally:
            transport.close()

    srv = socket.socket()
    srv.bind(("127.0.0.1", 0))
    srv.listen(8)
    try:
        loop.run_until_complete(main())
    finally:
        srv.close()


def test_sendfile_fallback_stops_when_the_peer_goes_away(loop):
    """A closing transport DISCARDS write() silently. Counting every
    non-raising write as sent meant that once the peer went away the
    fallback -- the path every Windows and SSL transport takes -- read the
    rest of the file, reported bytes that never left the process, and left
    the file positioned past a transfer that never happened. Reported by
    Codex on PR #1."""
    import io

    class ClosingTransport:
        """Accepts one write, then behaves as asyncio does after loss."""

        def __init__(self):
            self.written = 0
            self._closing = False

        def write(self, data):
            if self._closing:
                return  # silently discarded, exactly like the real one
            self.written += len(data)
            self._closing = True  # peer went away right after the first write

        def is_closing(self):
            return self._closing

        def get_write_buffer_size(self):
            return 0

    payload = b"z" * (16384 * 8)
    fh = io.BytesIO(payload)
    fh.mode = "rb"
    t = ClosingTransport()

    with pytest.raises(ConnectionResetError):
        loop.run_until_complete(loop._sendfile_fallback(t, fh, 0, None))
    assert t.written == 16384, t.written
    assert fh.tell() == t.written, (
        f"file left at {fh.tell()} after only {t.written} bytes actually reached the peer"
    )


def test_create_server_rejects_a_connected_socket(loop):
    """listen() on a CONNECTED socket raises EINVAL -- the same errno an
    already-listening socket gives -- and swallowing it handed back a
    Server whose every accept fails. On epoll each failure is an inline
    completion that re-arms another, so it spins reporting accept errors
    and never serves. Reported by Codex on PR #1."""
    srv = socket.socket()
    srv.bind(("127.0.0.1", 0))
    srv.listen(1)
    client = socket.socket()
    try:
        client.connect(srv.getsockname())
        with pytest.raises(ValueError, match="listening socket was expected"):
            loop.run_until_complete(loop.create_server(asyncio.Protocol, sock=client))
        # An actually-listening socket still works: repeated listen() is
        # legal, and that path must not have been broken by the check.
        again = socket.socket()
        again.bind(("127.0.0.1", 0))
        again.listen(1)
        server = loop.run_until_complete(loop.create_server(asyncio.Protocol, sock=again))
        server.close()
        loop.run_until_complete(server.wait_closed())
    finally:
        client.close()
        srv.close()


# --------------------------------------------------------------------- #
# large reads                                                           #
# --------------------------------------------------------------------- #
#
# On the readiness backend a plain protocol's read of 32 KiB or more stays
# in its receive slot until the tick dispatches it, becomes a bytes object
# there, and has its next receive posted after the delivery. These drive
# that path through everything a protocol can do from inside
# data_received, and check the stream each time: every byte, once, in
# order. (Elsewhere the reads arrive as they always did, and the same
# assertions hold.)

LARGE_READ = 32 * 1024


class _Collector(asyncio.Protocol):
    """Collects what it receives; `on_data(self, data)` runs first."""

    def __init__(self, done, on_data=None):
        self.chunks = []
        self.calls = 0
        self.lost = []
        self.done = done
        self.on_data = on_data
        self.transport = None

    def connection_made(self, transport):
        self.transport = transport

    def data_received(self, data):
        self.calls += 1
        self.chunks.append(data)
        if self.on_data is not None:
            self.on_data(self, data)

    def connection_lost(self, exc):
        self.lost.append(exc)
        if not self.done.done():
            self.done.set_result(None)

    def received(self):
        return b"".join(self.chunks)


async def _collecting_server(loop, make):
    protos = []

    def factory():
        p = make()
        protos.append(p)
        return p

    server = await loop.create_server(factory, "127.0.0.1", 0)
    return server, server.sockets[0].getsockname(), protos


def _send_all_and_finish(addr, payload, piece=256 * 1024):
    """A blocking client, for a worker thread: send, then FIN."""
    with socket.create_connection(addr) as s:
        for off in range(0, len(payload), piece):
            s.sendall(payload[off:off + piece])
        s.shutdown(socket.SHUT_WR)
        while s.recv(65536):
            pass


async def _settle(loop):
    for _ in range(20):
        await asyncio.sleep(0)
    await asyncio.sleep(0.05)


def test_bulk_receive_arrives_intact_in_large_reads(loop):
    payload = os.urandom(8 * 1024 * 1024)

    async def main():
        done = loop.create_future()
        server, addr, protos = await _collecting_server(loop, lambda: _Collector(done))
        await loop.run_in_executor(None, _send_all_and_finish, addr, payload)
        await asyncio.wait_for(done, 10)
        p = protos[0]
        assert p.received() == payload
        assert max(len(c) for c in p.chunks) >= LARGE_READ, "no large read: the test proves nothing"
        assert all(type(c) is bytes for c in p.chunks)
        assert p.lost == [None]
        server.close()
        await server.wait_closed()
        await _settle(loop)

    loop.run_until_complete(main())
    assert loop._core.stats()["buffers_in_use"] == 0
    assert loop._core.stats()["stale_buffer_ids"] == 0


def test_large_messages_echo_intact(loop):
    """An echo of messages that fill the receive buffer exactly: each is
    written back whole (and sent, and released) from inside
    data_received, and the next receive is posted after it."""

    class Echo(asyncio.Protocol):
        def connection_made(self, transport):
            self.transport = transport

        def data_received(self, data):
            self.transport.write(data)

    async def main():
        server = await loop.create_server(Echo, "127.0.0.1", 0)
        addr = server.sockets[0].getsockname()
        conns = [await asyncio.open_connection(*addr) for _ in range(4)]

        async def run(reader, writer, size):
            for _ in range(40):
                msg = os.urandom(size)
                writer.write(msg)
                await writer.drain()
                assert await reader.readexactly(size) == msg
            writer.close()
            await writer.wait_closed()

        sizes = (65536, 65536, 65537, 200_000)
        runs = [run(r, w, n) for (r, w), n in zip(conns, sizes, strict=True)]
        await asyncio.wait_for(asyncio.gather(*runs), 30)
        server.close()
        await server.wait_closed()
        await _settle(loop)

    loop.run_until_complete(main())
    assert loop._core.stats()["buffers_in_use"] == 0
    assert loop._core.stats()["stale_buffer_ids"] == 0


def test_pausing_inside_every_large_read_loses_nothing(loop):
    payload = os.urandom(4 * 1024 * 1024)

    def pause_then_resume(p, data):
        p.transport.pause_reading()
        assert not p.transport.is_reading()
        loop.call_soon(p.transport.resume_reading)

    async def main():
        done = loop.create_future()
        server, addr, protos = await _collecting_server(loop, lambda: _Collector(done, pause_then_resume))
        await loop.run_in_executor(None, _send_all_and_finish, addr, payload)
        await asyncio.wait_for(done, 20)
        p = protos[0]
        assert p.received() == payload
        assert max(len(c) for c in p.chunks) >= LARGE_READ
        server.close()
        await server.wait_closed()
        await _settle(loop)

    loop.run_until_complete(main())
    assert loop._core.stats()["buffers_in_use"] == 0


def test_closing_inside_a_large_read_ends_the_stream_there(loop):
    payload = os.urandom(2 * 1024 * 1024)
    after_close = []

    def close_on_large(p, data):
        if p.transport.is_closing():
            after_close.append(len(data))
        elif len(data) >= LARGE_READ:
            p.transport.close()

    def client(addr):
        try:
            _send_all_and_finish(addr, payload)
        except OSError:
            pass  # the server hung up mid-stream, as intended

    async def main():
        done = loop.create_future()
        server, addr, protos = await _collecting_server(loop, lambda: _Collector(done, close_on_large))
        await loop.run_in_executor(None, client, addr)
        await asyncio.wait_for(done, 10)
        p = protos[0]
        assert p.lost == [None], p.lost
        assert not after_close, f"data_received after close(): {after_close}"
        assert payload.startswith(p.received())
        server.close()
        await server.wait_closed()
        await _settle(loop)

    loop.run_until_complete(main())
    assert loop._core.stats()["buffers_in_use"] == 0


def test_a_large_read_that_raises_closes_only_its_own_transport(loop):
    payload = os.urandom(1024 * 1024)

    def boom_on_large(p, data):
        if p.tag == "bad" and len(data) >= LARGE_READ:
            raise RuntimeError("protocol is confused now")

    reported = []
    loop.set_exception_handler(lambda lp, ctx: reported.append(ctx.get("message", "")))

    def client(addr):
        try:
            _send_all_and_finish(addr, payload)
        except OSError:
            pass

    async def main():
        dones = [loop.create_future(), loop.create_future()]
        tags = iter(("bad", "good"))

        def make():
            p = _Collector(dones[len(made)], boom_on_large)
            p.tag = next(tags)
            made.append(p)
            return p

        made = []
        server, addr, protos = await _collecting_server(loop, make)
        await loop.run_in_executor(None, client, addr)
        await asyncio.wait_for(dones[0], 10)
        await loop.run_in_executor(None, client, addr)
        await asyncio.wait_for(dones[1], 10)
        bad, good = protos
        assert len(bad.lost) == 1 and isinstance(bad.lost[0], RuntimeError), bad.lost
        assert any("protocol.data_received() call failed" in m for m in reported), reported
        assert good.received() == payload and good.lost == [None]
        server.close()
        await server.wait_closed()
        await _settle(loop)

    loop.run_until_complete(main())
    assert loop._core.stats()["buffers_in_use"] == 0


@pytest.mark.parametrize("first", ["plain", "buffered"])
def test_switching_protocol_kind_between_large_reads(loop, first):
    """set_protocol() from inside a delivery: the reads already made, and
    the ones after, go to whichever protocol is current, whole."""
    payload = os.urandom(4 * 1024 * 1024)
    got = bytearray()
    kinds = []

    class Plain(asyncio.Protocol):
        def data_received(self, data):
            kinds.append("plain")
            got.extend(data)
            if len(data) >= LARGE_READ and len(kinds) % 3 == 0:
                state["transport"].set_protocol(Buffered())

        def connection_lost(self, exc):
            state["done"].set_result(exc)

    class Buffered(asyncio.BufferedProtocol):
        def __init__(self):
            self.buf = bytearray(1 << 16)

        def get_buffer(self, sizehint):
            return self.buf

        def buffer_updated(self, nbytes):
            kinds.append("buffered")
            got.extend(self.buf[:nbytes])
            if nbytes >= LARGE_READ and len(kinds) % 3 == 0:
                state["transport"].set_protocol(Plain())

        def connection_lost(self, exc):
            state["done"].set_result(exc)

    state = {}

    def factory():
        p = Plain() if first == "plain" else Buffered()
        return p

    async def main():
        state["done"] = loop.create_future()

        class Entry(asyncio.Protocol):
            def connection_made(self, transport):
                state["transport"] = transport
                transport.set_protocol(factory())

        server = await loop.create_server(Entry, "127.0.0.1", 0)
        addr = server.sockets[0].getsockname()
        await loop.run_in_executor(None, _send_all_and_finish, addr, payload)
        assert await asyncio.wait_for(state["done"], 20) is None
        assert bytes(got) == payload
        assert {"plain", "buffered"} <= set(kinds), "the protocol never switched"
        server.close()
        await server.wait_closed()
        await _settle(loop)

    loop.run_until_complete(main())
    assert loop._core.stats()["buffers_in_use"] == 0


def test_a_large_read_survives_another_callback_cycling_its_transport(loop):
    """Two connections whose large reads land in the same tick, each
    protocol pausing and resuming the OTHER's transport from its own
    data_received: the second one's read is still waiting to be delivered
    at that moment, with its next receive not yet posted. It must arrive
    once, ahead of everything read after it."""
    first = [os.urandom(96 * 1024), os.urandom(96 * 1024)]
    second = [os.urandom(96 * 1024), os.urandom(96 * 1024)]
    protos = []

    def cycle_the_other(p, data):
        for other in protos:
            if other is not p and other.transport is not None and not other.transport.is_closing():
                other.transport.pause_reading()
                other.transport.resume_reading()

    async def main():
        dones = [loop.create_future(), loop.create_future()]
        made = []

        def make():
            p = _Collector(dones[len(made)], cycle_the_other)
            made.append(p)
            protos.append(p)
            return p

        server = await loop.create_server(make, "127.0.0.1", 0)
        addr = server.sockets[0].getsockname()
        socks = [socket.create_connection(addr), socket.create_connection(addr)]
        try:
            for _ in range(100):
                await asyncio.sleep(0.01)
                if len(protos) == 2:
                    break
            assert len(protos) == 2
            # Peer address -> protocol, so each stream is checked against
            # what its own client sent.
            by_peer = {p.transport.get_extra_info("peername"): p for p in protos}
            mine = [by_peer[s.getsockname()] for s in socks]

            async def wait_for_bytes(n):
                for _ in range(500):
                    if all(len(p.received()) >= n for p in mine):
                        return
                    await asyncio.sleep(0.01)
                raise AssertionError([len(p.received()) for p in mine])

            # Both written before the loop polls again: one tick sees both.
            for s, data in zip(socks, first, strict=True):
                s.sendall(data)
            await wait_for_bytes(96 * 1024)
            for s, data in zip(socks, second, strict=True):
                s.sendall(data)
            await wait_for_bytes(192 * 1024)
            for p, a, b in zip(mine, first, second, strict=True):
                assert p.received() == a + b
                assert max(len(c) for c in p.chunks) >= LARGE_READ
        finally:
            for s in socks:
                s.close()
        await asyncio.wait_for(asyncio.gather(*dones), 10)
        server.close()
        await server.wait_closed()
        await _settle(loop)

    loop.run_until_complete(main())
    assert loop._core.stats()["buffers_in_use"] == 0
    assert loop._core.stats()["stale_buffer_ids"] == 0


# --------------------------------------------------------------------- #
# commands from other threads, and from finalizers                      #
# --------------------------------------------------------------------- #
#
# The garbage collector runs finalizers on whichever thread it is
# collecting on, and asyncio's own close what they held:
# StreamWriter.__del__ calls transport.close() -- through sslproto, for a
# TLS stream, which writes and pauses on the way. Applications make the
# same calls on purpose when a main thread shuts down a loop running on
# another. Such a command used to raise "Non-thread-safe operation ...
# (the loop is waiting for I/O)" whenever the loop happened to be parked
# in its poll, and the connection it was closing stayed open. It is
# handed to the loop's thread instead, and carried out there, in order.


async def _on_another_thread(loop, fn, *args):
    """Run `fn(*args)` on a new thread while this loop waits for I/O;
    return what it returned, or raise what it raised."""
    done = loop.create_future()

    def run():
        time.sleep(0.05)  # the coroutine awaiting `done` has parked the loop
        try:
            outcome = (fn(*args), None)
        except BaseException as exc:  # noqa: BLE001 - reported to the test
            outcome = (None, exc)
        loop.call_soon_threadsafe(done.set_result, outcome)

    threading.Thread(target=run, daemon=True).start()
    value, exc = await asyncio.wait_for(done, 10)
    if exc is not None:
        raise exc
    return value


@pytest.fixture()
def unraisable(monkeypatch):
    """What reached sys.unraisablehook: the "Exception ignored in ..." of
    a finalizer that raised."""
    seen = []
    monkeypatch.setattr(sys, "unraisablehook", lambda u: seen.append((u.object, u.exc_value)))
    return seen


class _Threads(asyncio.Protocol):
    """Records the thread each protocol callback ran on."""

    def __init__(self):
        self.calls = []
        self.data = bytearray()
        self.lost = None

    def connection_made(self, transport):
        self.transport = transport
        self.lost = asyncio.get_running_loop().create_future()

    def data_received(self, data):
        self.calls.append(("data_received", threading.get_ident()))
        self.data += data

    def eof_received(self):
        self.calls.append(("eof_received", threading.get_ident()))

    def pause_writing(self):
        self.calls.append(("pause_writing", threading.get_ident()))

    def resume_writing(self):
        self.calls.append(("resume_writing", threading.get_ident()))

    def connection_lost(self, exc):
        self.calls.append(("connection_lost", threading.get_ident()))
        self.lost.set_result(exc)


async def _connected_pair(loop):
    """A cadeloop transport and the plain socket at its other end."""
    a, peer = socket.socketpair()
    transport, protocol = await loop.create_connection(_Threads, sock=a)
    return transport, protocol, peer


@pytest.mark.filterwarnings("ignore::ResourceWarning")
def test_stream_writer_finalized_on_another_thread_closes_its_connection(loop, unraisable):
    """The reported failure: the last reference to a StreamWriter dropped
    by a thread other than the loop's, with the loop waiting for I/O.
    StreamWriter.__del__ printed "Exception ignored ... RuntimeError:
    Non-thread-safe operation" and the connection was never closed."""

    async def main():
        peer_saw_eof = loop.create_future()

        async def handler(reader, writer):
            data = await reader.read()
            peer_saw_eof.set_result(data)
            writer.close()

        server = await asyncio.start_server(handler, "127.0.0.1", 0)
        reader, writer = await asyncio.open_connection(*server.sockets[0].getsockname()[:2])
        transport = writer.transport
        holder = [writer]
        del reader, writer

        await _on_another_thread(loop, holder.clear)  # __del__ runs there
        assert not unraisable, f"the finalizer raised: {unraisable}"
        assert transport.is_closing()
        assert await asyncio.wait_for(peer_saw_eof, 5) == b""
        server.close()
        await server.wait_closed()

    loop.run_until_complete(main())


@pytest.mark.filterwarnings("ignore::ResourceWarning")
def test_tls_stream_writer_finalized_on_another_thread_shuts_down(loop, unraisable):
    """The same finalizer over TLS goes through sslproto's shutdown, which
    writes the close_notify to the transport under it, and pauses or
    resumes its reading, from the collecting thread. Refused, the stream
    hung in mid-shutdown until sslproto's 30 s timeout."""
    trustme = pytest.importorskip("trustme")
    import ssl

    ca = trustme.CA()
    server_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ca.issue_cert("localhost", "127.0.0.1").configure_cert(server_ctx)
    client_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ca.configure_trust(client_ctx)

    async def main():
        peer_saw_eof = loop.create_future()

        async def handler(reader, writer):
            assert await reader.readexactly(5) == b"hello"
            writer.write(b"world")
            await writer.drain()
            peer_saw_eof.set_result(await reader.read())
            writer.close()

        server = await asyncio.start_server(handler, "127.0.0.1", 0, ssl=server_ctx)
        addr = server.sockets[0].getsockname()
        reader, writer = await asyncio.open_connection(
            addr[0], addr[1], ssl=client_ctx, server_hostname="localhost"
        )
        writer.write(b"hello")
        assert await reader.readexactly(5) == b"world"
        holder = [writer]
        del reader, writer

        t0 = time.monotonic()
        await _on_another_thread(loop, holder.clear)
        assert not unraisable, f"the finalizer raised: {unraisable}"
        assert await asyncio.wait_for(peer_saw_eof, 10) == b""
        assert time.monotonic() - t0 < 5, "the TLS shutdown waited out a timeout"
        server.close()
        await server.wait_closed()

    loop.run_until_complete(main())


def test_commands_from_another_thread_are_carried_out_in_order_on_the_loop_thread(loop):
    async def main():
        transport, protocol, peer = await _connected_pair(loop)
        loop_thread = threading.get_ident()
        scratch = bytearray(b"mutable ")

        def commands():
            assert threading.get_ident() != loop_thread
            transport.write(b"bytes ")
            transport.write(scratch)
            scratch[:] = b"XXXXXXXX"  # what was written is what it held then
            transport.write(memoryview(b"view "))
            transport.writelines([b"lines ", bytearray(b"too")])
            transport.pause_reading()
            transport.resume_reading()
            transport.write(b"")
            transport.write_eof()

        await _on_another_thread(loop, commands)
        peer.settimeout(5)
        got = bytearray()
        while chunk := peer.recv(4096):
            got += chunk
        assert bytes(got) == b"bytes mutable view lines too"
        assert transport.is_reading()

        # The transport still reads: its side was only half-closed.
        peer.sendall(b"reply")
        for _ in range(200):
            if protocol.data == b"reply":
                break
            await asyncio.sleep(0.01)
        assert protocol.data == b"reply"

        assert await _on_another_thread(loop, lambda: (transport.close(), transport.is_closing())[1])
        assert await asyncio.wait_for(protocol.lost, 5) is None
        assert {tid for _name, tid in protocol.calls} == {loop_thread}, protocol.calls
        peer.close()

    loop.run_until_complete(main())


def test_a_bad_write_from_another_thread_still_raises_there(loop):
    """What a write() can tell from the call itself is still told to the
    caller, not to the loop's exception handler a moment later."""

    async def main():
        transport, protocol, peer = await _connected_pair(loop)

        def bad_type():
            with pytest.raises(TypeError):
                transport.write("text")
            with pytest.raises(TypeError):
                transport.writelines([b"fine", 5])

        await _on_another_thread(loop, bad_type)
        await _on_another_thread(loop, transport.write_eof)
        await asyncio.sleep(0.05)

        def after_eof():
            with pytest.raises(RuntimeError, match="after write_eof"):
                transport.write(b"late")

        await _on_another_thread(loop, after_eof)
        peer.settimeout(5)
        assert peer.recv(100) == b"", "nothing of the refused writes went out"
        transport.abort()
        peer.close()

    loop.run_until_complete(main())


@pytest.mark.parametrize("how", ["abort", "force_close"])
def test_abort_from_another_thread(loop, how):
    async def main():
        transport, protocol, peer = await _connected_pair(loop)
        boom = OSError("handed over with the call")

        def command():
            if how == "abort":
                transport.abort()
            else:
                transport._force_close(boom)
            return transport.is_closing()

        assert await _on_another_thread(loop, command), "not closing once abort() returned"
        lost = await asyncio.wait_for(protocol.lost, 5)
        assert lost is (None if how == "abort" else boom)
        assert protocol.calls[-1] == ("connection_lost", threading.get_ident())
        peer.close()

    loop.run_until_complete(main())


def test_flow_control_callbacks_of_a_write_from_another_thread_run_on_the_loop_thread(loop):
    """A write past the high-water mark pauses the protocol. Made from
    another thread it used to call pause_writing() on that thread -- or
    raise, with the loop parked."""

    async def main():
        transport, protocol, peer = await _connected_pair(loop)
        loop_thread = threading.get_ident()
        chunk = b"x" * (1 << 20)

        def flood():
            for _ in range(64):
                transport.write(chunk)

        await _on_another_thread(loop, flood)
        for _ in range(200):
            if any(name == "pause_writing" for name, _tid in protocol.calls):
                break
            await asyncio.sleep(0.01)
        assert ("pause_writing", loop_thread) in protocol.calls, protocol.calls
        assert transport.get_write_buffer_size() > 0
        transport.abort()
        await asyncio.wait_for(protocol.lost, 5)
        assert {tid for _name, tid in protocol.calls} == {loop_thread}, protocol.calls
        peer.close()

    loop.run_until_complete(main())


def test_writes_from_another_thread_keep_their_order_while_the_loop_is_busy(loop):
    """One thread's writes arrive as it made them, whether the loop was
    parked, running callbacks or between the two when each was made."""
    count, size = 4000, 257

    async def main():
        transport, protocol, peer = await _connected_pair(loop)
        received = bytearray()
        done = threading.Event()

        def drain():
            peer.settimeout(10)
            try:
                while len(received) < count * size:
                    chunk = peer.recv(1 << 16)
                    if not chunk:
                        break  # closed under us: the test has failed already
                    received.extend(chunk)
            except OSError:
                pass
            finally:
                done.set()

        threading.Thread(target=drain, daemon=True).start()

        def writer():
            for i in range(count):
                transport.write(i.to_bytes(4, "big") * (size // 4) + b"\n")
                if i % 500 == 0:
                    time.sleep(0.003)  # let the loop park now and then

        busy = True

        async def churn():
            while busy:
                await asyncio.sleep(0)  # the loop runs, and yields the GIL

        task = loop.create_task(churn())
        fut = loop.run_in_executor(None, writer)
        await asyncio.sleep(0.02)
        busy = False  # ... and from here on it parks between events
        await task
        await fut
        while not done.is_set():
            await asyncio.sleep(0.01)
        expected = b"".join(i.to_bytes(4, "big") * (size // 4) + b"\n" for i in range(count))
        assert bytes(received) == expected
        transport.abort()
        peer.close()

    loop.run_until_complete(main())


def test_debug_mode_takes_a_close_from_another_thread_too(loop, unraisable):
    """Debug mode refuses call_soon() from another thread, as asyncio's
    does; a finalizer's close() is not the application's mistake to be
    told about, and goes the way call_soon_threadsafe() does."""
    loop.set_debug(True)

    async def main():
        transport, protocol, peer = await _connected_pair(loop)
        await _on_another_thread(loop, transport.close)
        assert await asyncio.wait_for(protocol.lost, 5) is None
        peer.close()

    loop.run_until_complete(main())
    assert not unraisable


def test_datagram_close_from_another_thread(loop):
    class Proto(asyncio.DatagramProtocol):
        def __init__(self):
            self.lost = asyncio.get_running_loop().create_future()
            self.thread = None

        def connection_lost(self, exc):
            self.thread = threading.get_ident()
            self.lost.set_result(exc)

    async def main():
        for how in ("close", "abort"):
            transport, protocol = await loop.create_datagram_endpoint(Proto, local_addr=("127.0.0.1", 0))
            await _on_another_thread(loop, getattr(transport, how))
            assert transport.is_closing()
            assert await asyncio.wait_for(protocol.lost, 5) is None
            assert protocol.thread == threading.get_ident()

    loop.run_until_complete(main())


def test_server_closed_from_another_thread_stops_accepting(loop):
    """Server.close() took the refusal for "the loop is already closed":
    closed from another thread with the loop waiting for I/O, the server
    reported itself closed and its port went on accepting connections."""

    async def main():
        server = await loop.create_server(asyncio.Protocol, "127.0.0.1", 0)
        addr = server.sockets[0].getsockname()[:2]
        socket.create_connection(addr, timeout=5).close()  # it is listening

        await _on_another_thread(loop, server.close)
        await asyncio.wait_for(server.wait_closed(), 5)
        await asyncio.sleep(0.05)
        with pytest.raises(OSError):
            await asyncio.wait_for(loop.run_in_executor(None, socket.create_connection, addr, 2), 5)
        assert loop._core.listener_count() == 0

    loop.run_until_complete(main())
