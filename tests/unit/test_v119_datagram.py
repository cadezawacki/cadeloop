"""Datagram endpoints: findings of the v1.1.9 audit.

Sends finished inside the post no longer pass for sends in flight (a burst
from one callback goes straight to the socket), AF_UNIX datagrams are
received whole up to asyncio's 256 KiB, the transport pauses and resumes
reading, slow protocol callbacks are reported in debug mode, and a
port-unreachable report reaches only a socket Linux would tell.
"""

import asyncio
import logging
import socket
import sys
import time

import cadeloop
import pytest

unix_only = pytest.mark.skipif(
    sys.platform == "win32" or not hasattr(socket, "AF_UNIX"), reason="AF_UNIX datagram sockets"
)


@pytest.fixture()
def loop():
    lp = cadeloop.new_event_loop()
    asyncio.set_event_loop(lp)
    yield lp
    asyncio.set_event_loop(None)
    if not lp.is_closed():
        lp.close()


class Collect(asyncio.DatagramProtocol):
    def __init__(self):
        self.data = []
        self.errors = []
        self.lost = asyncio.get_event_loop().create_future()
        self.transport = None

    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data, addr):
        self.data.append(data)

    def error_received(self, exc):
        self.errors.append(exc)

    def connection_lost(self, exc):
        if not self.lost.done():
            self.lost.set_result(exc)


async def _wait_for(predicate, timeout=5.0):
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            return False
        await asyncio.sleep(0.005)
    return True


def _dead_address():
    """A loopback UDP port nobody listens on."""
    nobody = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    nobody.bind(("127.0.0.1", 0))
    addr = nobody.getsockname()
    nobody.close()
    return addr


# --------------------------------------------------------------------- #
# D1: a send finished at post is not a send in flight                   #
# --------------------------------------------------------------------- #


def test_a_burst_of_sends_from_one_callback_goes_straight_to_the_socket(loop):
    """epoll makes the sendto inside the post, but the completion it
    staged for the next poll was taken for a send in flight: every later
    datagram of the callback was queued, the queue drained one per loop
    iteration, and past 1 MiB the rest were dropped with ENOBUFS -- 14,538
    of 20,000 64-byte datagrams. asyncio's sendto() writes straight to the
    socket and drops none."""

    async def main():
        rt, rp = await loop.create_datagram_endpoint(Collect, local_addr=("127.0.0.1", 0))
        st, sp = await loop.create_datagram_endpoint(Collect, remote_addr=rt.get_extra_info("sockname"))
        payload = b"x" * 64
        for _ in range(20_000):
            st.sendto(payload)
        buffered = st.get_write_buffer_size()
        await asyncio.sleep(0.05)
        st.close()
        rt.close()
        await sp.lost
        await rp.lost
        return buffered, sp.errors

    buffered, errors = loop.run_until_complete(main())
    assert buffered == 0
    assert errors == []


@unix_only
def test_sends_queued_behind_a_full_socket_keep_their_order(loop):
    """Once the socket refuses (EAGAIN) the rest queue, and leave in the
    order they were sent as the receiver makes room."""
    a, b = socket.socketpair(socket.AF_UNIX, socket.SOCK_DGRAM)
    a.setblocking(False)
    b.setblocking(False)
    n = 3000

    async def main():
        rt, rp = await loop.create_datagram_endpoint(Collect, sock=b)
        st, sp = await loop.create_datagram_endpoint(Collect, sock=a)
        for i in range(n):
            st.sendto(i.to_bytes(4, "big"))
        assert await _wait_for(lambda: len(rp.data) == n)
        st.close()
        rt.close()
        await sp.lost
        await rp.lost
        return [int.from_bytes(d, "big") for d in rp.data], sp.errors

    received, errors = loop.run_until_complete(main())
    assert errors == []
    assert received == list(range(n))


@unix_only
def test_output_past_one_mib_queued_behind_the_socket_is_dropped_with_enobufs(loop):
    """The documented bound still holds where the socket really backs up:
    a peer that never reads."""
    a, b = socket.socketpair(socket.AF_UNIX, socket.SOCK_DGRAM)
    a.setblocking(False)

    async def main():
        st, sp = await loop.create_datagram_endpoint(Collect, sock=a)
        peak = 0
        for _ in range(20_000):
            st.sendto(b"y" * 100)
            peak = max(peak, st.get_write_buffer_size())
        await asyncio.sleep(0.05)
        # abort(), not close(): the queue can never drain, and abort() does
        # not wait for the send parked on the full socket.
        st.abort()
        await sp.lost
        return peak, sp.errors

    try:
        peak, errors = loop.run_until_complete(main())
    finally:
        b.close()
    assert 0 < peak <= 1 << 20
    assert errors and all(isinstance(e, OSError) and e.errno == 105 for e in errors)


# --------------------------------------------------------------------- #
# D2: AF_UNIX datagrams over 64 KiB                                     #
# --------------------------------------------------------------------- #


@unix_only
@pytest.mark.parametrize("size", [65_537, 200_000, 256 * 1024])
def test_a_unix_datagram_larger_than_64_kib_arrives_whole(loop, size):
    """The receive went into a 64 KiB pool slot, so a 200,000-byte AF_UNIX
    datagram reached datagram_received cut to 65,536 bytes, and nothing
    said so. asyncio receives up to 256 KiB."""
    a, b = socket.socketpair(socket.AF_UNIX, socket.SOCK_DGRAM)
    a.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 1 << 20)
    b.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1 << 20)
    b.setblocking(False)

    async def main():
        rt, rp = await loop.create_datagram_endpoint(Collect, sock=b)
        payload = bytes(range(256)) * (size // 256) + b"z" * (size % 256)
        a.send(payload)
        a.send(b"after")
        assert await _wait_for(lambda: len(rp.data) == 2)
        rt.close()
        await rp.lost
        return payload, rp.data

    try:
        payload, data = loop.run_until_complete(main())
    finally:
        a.close()
    assert data == [payload, b"after"]


@unix_only
def test_closing_a_unix_endpoint_with_its_receive_posted_releases_everything(loop):
    a, b = socket.socketpair(socket.AF_UNIX, socket.SOCK_DGRAM)
    b.setblocking(False)

    async def main():
        rt, rp = await loop.create_datagram_endpoint(Collect, sock=b)
        a.send(b"one")
        assert await _wait_for(lambda: rp.data == [b"one"])
        rt.close()
        await rp.lost

    try:
        loop.run_until_complete(main())
    finally:
        a.close()
    assert b.fileno() == -1
    assert loop._core.stats()["buffers_in_use"] == 0


# --------------------------------------------------------------------- #
# D4: pause_reading / resume_reading / is_reading                       #
# --------------------------------------------------------------------- #


def test_reading_can_be_paused_and_resumed_as_in_asyncio(loop):
    """The three were asyncio.ReadTransport's stubs and raised
    NotImplementedError; the selector loop's datagram transport has them,
    and ignores them once closing."""

    async def main():
        t, p = await loop.create_datagram_endpoint(Collect, local_addr=("127.0.0.1", 0))
        states = [t.is_reading()]
        t.pause_reading()
        t.pause_reading()
        states.append(t.is_reading())
        t.resume_reading()
        t.resume_reading()
        states.append(t.is_reading())
        t.close()
        states.append(t.is_reading())
        t.pause_reading()
        t.resume_reading()
        states.append(t.is_reading())
        await p.lost
        return states

    assert loop.run_until_complete(main()) == [True, False, True, False, False]


def test_a_paused_endpoint_delivers_nothing_until_resumed_then_everything_in_order(loop):
    async def main():
        rt, rp = await loop.create_datagram_endpoint(Collect, local_addr=("127.0.0.1", 0))
        addr = rt.get_extra_info("sockname")
        sender = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            rt.pause_reading()
            for i in range(20):
                sender.sendto(b"%d" % i, addr)
            await asyncio.sleep(0.1)
            paused = list(rp.data)
            rt.resume_reading()
            assert await _wait_for(lambda: len(rp.data) == 20)
            for i in range(20, 25):
                sender.sendto(b"%d" % i, addr)
            assert await _wait_for(lambda: len(rp.data) == 25)
        finally:
            sender.close()
        rt.close()
        await rp.lost
        return paused, rp.data

    paused, data = loop.run_until_complete(main())
    assert paused == []
    assert data == [b"%d" % i for i in range(25)]


def test_pausing_from_datagram_received_holds_the_rest(loop):
    """Paused from its own callback, with more datagrams already read in
    the same iteration: none of them is delivered until resume_reading(),
    and then all of them, in order."""

    class PauseAfterFirst(Collect):
        def datagram_received(self, data, addr):
            super().datagram_received(data, addr)
            if len(self.data) == 1:
                self.transport.pause_reading()

    async def main():
        rt, rp = await loop.create_datagram_endpoint(PauseAfterFirst, local_addr=("127.0.0.1", 0))
        st, sp = await loop.create_datagram_endpoint(Collect, remote_addr=rt.get_extra_info("sockname"))
        for i in range(50):
            st.sendto(b"%d" % i)
        await asyncio.sleep(0.1)
        while_paused = list(rp.data)
        rt.resume_reading()
        assert await _wait_for(lambda: len(rp.data) == 50)
        st.close()
        rt.close()
        await rp.lost
        return while_paused, rp.data

    while_paused, data = loop.run_until_complete(main())
    assert while_paused == [b"0"]
    assert data == [b"%d" % i for i in range(50)]


def test_closing_a_paused_endpoint_delivers_nothing_more(loop):
    async def main():
        rt, rp = await loop.create_datagram_endpoint(Collect, local_addr=("127.0.0.1", 0))
        addr = rt.get_extra_info("sockname")
        sender = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            rt.pause_reading()
            for _ in range(5):
                sender.sendto(b"x", addr)
            await asyncio.sleep(0.05)
            rt.close()
            exc = await rp.lost
            await asyncio.sleep(0.05)
        finally:
            sender.close()
        return exc, rp.data

    exc, data = loop.run_until_complete(main())
    assert exc is None
    assert data == []
    assert loop._core.stats()["buffers_in_use"] == 0


def test_pause_and_resume_from_another_thread_are_handed_to_the_loop(loop):
    async def main():
        rt, rp = await loop.create_datagram_endpoint(Collect, local_addr=("127.0.0.1", 0))
        addr = rt.get_extra_info("sockname")
        await loop.run_in_executor(None, rt.pause_reading)
        assert not rt.is_reading()
        sender = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            sender.sendto(b"held", addr)
            await asyncio.sleep(0.05)
            held = list(rp.data)
            await loop.run_in_executor(None, rt.resume_reading)
            assert await _wait_for(lambda: rp.data == [b"held"])
        finally:
            sender.close()
        rt.close()
        await rp.lost
        return held

    assert loop.run_until_complete(main()) == []


# --------------------------------------------------------------------- #
# D5: slow protocol callbacks in debug mode                             #
# --------------------------------------------------------------------- #


def _slow_logs(caplog):
    return [r.getMessage() for r in caplog.records if r.getMessage().startswith("Executing ")]


def test_a_slow_datagram_received_is_reported_in_debug_mode(loop, caplog):
    """asyncio runs protocol callbacks inside the transport's _read_ready
    handle and logs one that blocks past slow_callback_duration; dispatched
    natively, they were never timed."""

    class Slow(Collect):
        def datagram_received(self, data, addr):
            super().datagram_received(data, addr)
            time.sleep(0.12)

    loop.set_debug(True)
    loop.slow_callback_duration = 0.05

    async def main():
        rt, rp = await loop.create_datagram_endpoint(Slow, local_addr=("127.0.0.1", 0))
        st, sp = await loop.create_datagram_endpoint(Collect, remote_addr=rt.get_extra_info("sockname"))
        st.sendto(b"x")
        assert await _wait_for(lambda: rp.data)
        st.close()
        rt.close()
        await rp.lost

    with caplog.at_level(logging.WARNING, logger="asyncio"):
        loop.run_until_complete(main())
    logs = _slow_logs(caplog)
    assert any("Slow.datagram_received()" in m and "took 0.1" in m for m in logs), logs


@pytest.mark.parametrize("which", ["connection_made", "data_received", "eof_received"])
def test_a_slow_stream_protocol_callback_is_reported_in_debug_mode(loop, caplog, which):
    class Slow(asyncio.Protocol):
        def connection_made(self, transport):
            if which == "connection_made":
                time.sleep(0.12)

        def data_received(self, data):
            if which == "data_received":
                time.sleep(0.12)

        def eof_received(self):
            if which == "eof_received":
                time.sleep(0.12)

    loop.set_debug(True)
    loop.slow_callback_duration = 0.05

    async def main():
        server = await loop.create_server(Slow, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(b"hi")
        await writer.drain()
        writer.write_eof()
        await asyncio.sleep(0.4)
        writer.close()
        server.close()
        await server.wait_closed()

    with caplog.at_level(logging.WARNING, logger="asyncio"):
        loop.run_until_complete(main())
    logs = _slow_logs(caplog)
    assert any(which in m and "took 0.1" in m for m in logs), logs


def test_fast_callbacks_and_debug_off_report_nothing(loop, caplog):
    class Slow(Collect):
        def datagram_received(self, data, addr):
            super().datagram_received(data, addr)
            time.sleep(0.12)

    loop.slow_callback_duration = 0.05  # debug mode off

    async def main():
        rt, rp = await loop.create_datagram_endpoint(Slow, local_addr=("127.0.0.1", 0))
        st, sp = await loop.create_datagram_endpoint(Collect, remote_addr=rt.get_extra_info("sockname"))
        st.sendto(b"x")
        assert await _wait_for(lambda: rp.data)
        st.close()
        rt.close()
        await rp.lost

    with caplog.at_level(logging.WARNING, logger="asyncio"):
        loop.run_until_complete(main())
    assert _slow_logs(caplog) == []


# --------------------------------------------------------------------- #
# D6: port-unreachable reports                                          #
# --------------------------------------------------------------------- #


def test_an_unconnected_endpoint_goes_on_receiving_past_a_closed_port(loop):
    """Linux reports no ICMP error to an unconnected UDP socket, so neither
    does asyncio's selector loop. Windows does, and the endpoint passes it
    on as asyncio's proactor loop does: error_received with a
    ConnectionResetError (CPython 3.13's own tests require the call).
    Either way the endpoint keeps receiving."""

    async def main():
        t, p = await loop.create_datagram_endpoint(Collect, local_addr=("127.0.0.1", 0))
        dead = _dead_address()
        for _ in range(5):
            t.sendto(b"to nobody", dead)
            await asyncio.sleep(0.01)
        t.sendto(b"ping", t.get_extra_info("sockname"))
        assert await _wait_for(lambda: b"ping" in p.data)
        t.close()
        await p.lost
        return p.errors, p.data

    errors, data = loop.run_until_complete(main())
    if sys.platform == "win32":
        assert {type(e) for e in errors} <= {ConnectionResetError}
    else:
        assert errors == []
    assert data == [b"ping"]


def test_a_connected_endpoint_is_told_its_peer_port_is_closed(loop):
    """...while a connected one is, as on Linux: ConnectionRefusedError,
    and the endpoint keeps working."""

    async def main():
        t, p = await loop.create_datagram_endpoint(Collect, remote_addr=_dead_address())
        t.sendto(b"to nobody")
        assert await _wait_for(lambda: p.errors)
        t.sendto(b"again")
        assert await _wait_for(lambda: len(p.errors) == 2)
        assert not t.is_closing()
        t.close()
        await p.lost
        return p.errors

    errors = loop.run_until_complete(main())
    assert [type(e) for e in errors] == [ConnectionRefusedError, ConnectionRefusedError]


@pytest.mark.skipif(
    sys.platform == "win32",
    reason="Windows: the report is an empty datagram from no address, as asyncio's proactor returns it",
)
def test_sock_recvfrom_on_an_unconnected_socket_waits_past_a_closed_port_report(loop):
    """Linux reports no ICMP error to an unconnected socket. (On Windows
    the report comes back as (b"", None), which CPython's own
    test_datagram_send_to_non_listening_address_recvfrom waits for.)"""

    async def main():
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setblocking(False)
        sock.bind(("127.0.0.1", 0))
        try:
            sock.sendto(b"to nobody", _dead_address())
            await asyncio.sleep(0.05)
            loop.call_later(0.05, sock.sendto, b"real", sock.getsockname())
            data, addr = await asyncio.wait_for(loop.sock_recvfrom(sock, 100), 5)
            sock.sendto(b"to nobody", _dead_address())
            await asyncio.sleep(0.05)
            loop.call_later(0.05, sock.sendto, b"into", sock.getsockname())
            buf = bytearray(100)
            n, addr2 = await asyncio.wait_for(loop.sock_recvfrom_into(sock, buf), 5)
            return data, addr, bytes(buf[:n]), addr2, sock.getsockname()
        finally:
            sock.close()

    data, addr, data2, addr2, own = loop.run_until_complete(main())
    assert (data, addr) == (b"real", own)
    assert (data2, addr2) == (b"into", own)


@pytest.mark.parametrize("into", [False, True])
def test_sock_recvfrom_on_a_connected_socket_raises_connection_refused(loop, into):
    """On Windows it returned (b"", None) / (0, None) where Linux raises."""

    async def main():
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setblocking(False)
        sock.connect(_dead_address())
        try:
            sock.send(b"to nobody")
            await asyncio.sleep(0.05)
            if into:
                await asyncio.wait_for(loop.sock_recvfrom_into(sock, bytearray(100)), 5)
            else:
                await asyncio.wait_for(loop.sock_recvfrom(sock, 100), 5)
        finally:
            sock.close()

    with pytest.raises(ConnectionRefusedError):
        loop.run_until_complete(main())


@pytest.mark.skipif(sys.platform != "win32", reason="Windows reports ICMP errors to unconnected sockets")
def test_reports_waiting_on_a_windows_socket_do_not_stop_an_unconnected_endpoint(loop):
    """Several reports already waiting when the socket becomes an endpoint
    (each fails a WSARecvFrom at once): each is an error_received with
    what Windows said, as asyncio's proactor loop makes it, and the
    endpoint receives."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setblocking(False)
    sock.bind(("127.0.0.1", 0))
    for _ in range(10):
        sock.sendto(b"x", _dead_address())
    time.sleep(0.05)

    async def main():
        t, p = await loop.create_datagram_endpoint(Collect, sock=sock)
        for _ in range(10):
            t.sendto(b"x", _dead_address())
        await asyncio.sleep(0.05)
        t.sendto(b"ping", sock.getsockname())
        assert await _wait_for(lambda: p.data == [b"ping"])
        t.close()
        await p.lost
        return p.errors

    errors = loop.run_until_complete(main())
    assert errors and {type(e) for e in errors} == {ConnectionResetError}
