"""Regression cases for connection, socket and pipe lifetimes."""

import asyncio
import os
import socket
import sys
import weakref
from array import array
from types import SimpleNamespace

import cadeloop
import pytest
from cadeloop import _winpipes


@pytest.fixture
def loop():
    loop = cadeloop.Loop(resolver_threads=1)
    try:
        yield loop
    finally:
        loop.close()


def test_cancelled_dns_waiter_ignores_already_queued_relay(loop):
    errors = []
    loop.set_exception_handler(lambda _, context: errors.append(context))

    async def main():
        shared = loop.create_future()
        loop._dns_inflight["a.test", 80, 0, 0, 0, 0] = shared
        first = loop.create_task(loop.getaddrinfo("a.test", 80))
        second = loop.create_task(loop.getaddrinfo("a.test", 80))
        await asyncio.sleep(0)
        # The cancellation runs before the relay but after it left
        # shared's callback list, so remove_done_callback cannot stop it.
        first.cancel()
        shared.set_result(["answer"])
        with pytest.raises(asyncio.CancelledError):
            await first
        assert await second == ["answer"]

    loop.run_until_complete(main())
    assert not errors


def test_failed_attempt_before_success_releases_factory(loop, monkeypatch):
    class Factory:
        pass

    async def addresses(*args, **kwargs):
        return [(socket.AF_INET, socket.SOCK_STREAM, 0, "", ("127.0.0.1", port)) for port in (1, 2)]

    async def attempt(address, *args):
        del args  # _connect_one drops its reference to the per-attempt error list
        if address[1] == 1:
            raise ConnectionRefusedError
        return 42  # stand-in for the descriptor handed to wrap()

    async def wrap(fd, *args):
        assert fd == 42

    monkeypatch.setattr(loop, "_ensure_resolved", addresses)
    monkeypatch.setattr(loop, "_connect_one", attempt)
    monkeypatch.setattr(loop, "_wrap_outgoing", wrap)

    async def main():
        factory = Factory()
        ref = weakref.ref(factory)
        await loop.create_connection(factory, "a.test", 80)
        del factory
        assert ref() is None

    loop.run_until_complete(main())


def test_deferred_recv_error_frees_socket_without_collection(loop):
    class BrokenReader:
        def __init__(self, sock):
            self.fileno = sock.fileno
            self.gettimeout = sock.gettimeout
            self.blocked = False

        def recv(self, n):
            if not self.blocked:
                self.blocked = True
                raise BlockingIOError
            raise ConnectionResetError

    async def main():
        a, b = socket.socketpair()
        with a, b:
            a.setblocking(False)
            reader = BrokenReader(a)
            ref = weakref.ref(reader)
            b.sendall(b"x")
            try:
                await loop.sock_recv(reader, 1)
            except ConnectionResetError:
                pass
            else:
                pytest.fail("expected a failed read")
            del reader
            await asyncio.sleep(0)
            assert ref() is None

    loop.run_until_complete(main())


@pytest.mark.parametrize("step", [3, 4])
def test_sock_sendall_short_writes_use_byte_offsets(loop, step):
    class ShortWrite(socket.socket):
        def send(self, data):
            return super().send(memoryview(data).cast("B")[:step])

    async def main():
        a, b = socket.socketpair()
        with ShortWrite(fileno=a.detach()) as writer, b:
            writer.setblocking(False)
            b.setblocking(False)
            data = array("I", range(4))
            await loop.sock_sendall(writer, data)
            writer.shutdown(socket.SHUT_WR)
            received = bytearray()
            while chunk := await loop.sock_recv(b, 64):
                received.extend(chunk)
            assert received == data.tobytes()

    loop.run_until_complete(main())


def test_sock_recvfrom_into_uses_all_bytes_by_default(loop):
    async def main():
        with socket.socket(type=socket.SOCK_DGRAM) as sock:
            sock.bind(("127.0.0.1", 0))
            sock.setblocking(False)
            buf = array("I", range(4))
            payload = bytes(range(buf.itemsize * len(buf)))
            sock.sendto(payload, sock.getsockname())
            n, _ = await loop.sock_recvfrom_into(sock, buf)
            assert n == len(payload)
            assert buf.tobytes() == payload

    loop.run_until_complete(main())


def test_datagram_failed_factory_releases_bound_port(loop):
    def broken():
        raise ValueError("factory failed")

    async def main():
        with socket.socket(type=socket.SOCK_DGRAM) as probe:
            probe.bind(("127.0.0.1", 0))
            addr = probe.getsockname()
        with pytest.raises(ValueError, match="factory failed") as failure:
            await loop.create_datagram_endpoint(broken, local_addr=addr)
        # Retaining the exception and its frames must not keep the port open.
        with socket.socket(type=socket.SOCK_DGRAM) as retry:
            retry.bind(addr)
        assert failure.value is not None

    loop.run_until_complete(main())


def test_idle_windows_pipe_writer_releases_last_payload(monkeypatch):
    class Payload(bytearray):
        pass

    def write(handle, view):
        return len(view), 0

    monkeypatch.setitem(sys.modules, "_winapi", SimpleNamespace(WriteFile=write))
    writer = _winpipes._PipeWriter(42, None)
    transport = SimpleNamespace(_loop=SimpleNamespace(call_soon_threadsafe=lambda *a: None), _written=None)
    payload = Payload(b"done")
    ref = weakref.ref(payload)
    jobs = [payload]
    del payload

    def get():
        if jobs:
            return jobs.pop()
        # In a real writer this call may block for the life of the pipe.
        assert ref() is None

    writer.jobs = SimpleNamespace(get=get)
    writer.run(lambda: transport)


@pytest.mark.skipif(not hasattr(os, "sendfile"), reason="native sendfile")
@pytest.mark.parametrize(
    "action, expected",
    [("socket", ConnectionResetError), ("source", ValueError), ("cancel", asyncio.CancelledError)],
)
def test_sock_sendfile_interrupted_while_parked(loop, tmp_path, action, expected):
    async def main():
        path = tmp_path / "payload"
        path.write_bytes(b"data")
        a, b = socket.socketpair()
        with a, b, path.open("rb") as source:
            a.setblocking(False)
            a.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)
            with pytest.raises(BlockingIOError):
                while True:
                    a.send(b"x" * 8192)
            task = loop.create_task(loop.sock_sendfile(a, source))
            await asyncio.sleep(0)
            assert not task.done()
            if action == "socket":
                a.close()
            elif action == "source":
                source.close()
            else:
                task.cancel()
            with pytest.raises(expected):
                await asyncio.wait_for(task, 2)
            if a.fileno() >= 0:
                assert not loop.remove_writer(a.fileno())

    loop.run_until_complete(main())
