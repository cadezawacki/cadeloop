"""Focused lifecycle regressions for the v1.1.5 audit."""

import asyncio
import gc
import socket
import sys
import weakref

import cadeloop
import pytest
from cadeloop.config import Config
from cadeloop.server import _arm_timeout_sweep


@pytest.mark.parametrize("resolver_threads", [0, 2])
def test_cached_address_lists_belong_to_each_caller(resolver_threads, monkeypatch):
    real = socket.getaddrinfo
    calls = []

    def resolve(*args):
        calls.append(args)
        return real("127.0.0.1", args[1], *args[2:])

    monkeypatch.setattr(socket, "getaddrinfo", resolve)
    loop = cadeloop.Loop(dns_cache=True, resolver_threads=resolver_threads)

    async def main():
        first = await loop.getaddrinfo("example.test", 80, type=socket.SOCK_STREAM)
        original = list(first)
        first.clear()
        second = await loop.getaddrinfo("example.test", 80, type=socket.SOCK_STREAM)
        assert second == original
        second.clear()
        third = await loop.getaddrinfo("example.test", 80, type=socket.SOCK_STREAM)
        assert third == original
        assert len(calls) == 1

    try:
        loop.run_until_complete(main())
    finally:
        loop.close()
    assert not loop._dns_cache


def test_dns_cache_evicts_one_old_entry(monkeypatch):
    import cadeloop.loop as loop_module

    monkeypatch.setattr(loop_module, "_DNS_CACHE_MAX", 3)
    loop = cadeloop.Loop(dns_cache=True, dns_cache_ttl=60)
    try:
        for key in ("a", "b", "c"):
            loop._remember_lookup(key, [key])
        loop._remember_lookup("a", ["a"])
        loop._remember_lookup("d", ["d"])
        assert list(loop._dns_cache) == ["c", "a", "d"]
    finally:
        loop.close()


def test_cancelled_server_wait_closed_releases_waiters():
    loop = cadeloop.Loop()

    async def main():
        server = await loop.create_server(asyncio.Protocol, "127.0.0.1", 0)
        try:
            task = loop.create_task(server.wait_closed())
            await asyncio.sleep(0)
            assert len(server._waiters) == 1
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert not server._waiters
        finally:
            server.close()
            await server.wait_closed()

    try:
        loop.run_until_complete(main())
    finally:
        loop.close()


@pytest.mark.skipif(sys.platform != "linux", reason="epoll reaps cancelled reads synchronously")
def test_loop_close_releases_idle_stream_receive():
    loop = cadeloop.Loop()
    ours, peer = socket.socketpair()
    try:
        transport, _ = loop.run_until_complete(loop.create_connection(asyncio.Protocol, sock=ours))
        assert loop.stats()["ops_by_target"]["recv"] == 1
        loop.close()
        assert loop.stats()["ops_by_target"]["recv"] == 0
        assert loop.stats()["buffers_in_use"] == 0
        assert transport.is_closing()
    finally:
        loop.close()
        ours.close()
        peer.close()


def test_sweep_remains_armed_when_both_configured_timeouts_are_disabled():
    loop = cadeloop.Loop()
    try:
        _arm_timeout_sweep(loop, Config(request_line_timeout=0, keepalive_idle=0))
        assert loop.stats()["timers_len"] == 1
    finally:
        loop.close()


def test_close_releases_access_log_and_sink(tmp_path):
    class Sink:
        def __call__(self, *args):
            pass

    loop = cadeloop.Loop()
    try:
        sink = Sink()
        ref = weakref.ref(sink)
        loop._core.set_access_log(sink)
        del sink
        loop._core.open_access_log(str(tmp_path / "access.log"))
        assert "access_log_records" in loop.stats()
        loop.close()
        assert "access_log_records" not in loop.stats()
        assert ref() is None
    finally:
        loop.close()


def test_native_access_sink_cycle_is_collected():
    class Sink:
        def __call__(self, *args):
            pass

    core = cadeloop._core.CoreLoop()
    sink = Sink()
    sink.core = core
    core.set_access_log(sink)
    ref = weakref.ref(sink)
    del sink, core
    gc.collect()
    assert ref() is None


def test_native_queue_gc_releases_its_items():
    class Item:
        pass

    q = cadeloop.Queue()
    item = Item()
    item.queue = q
    q.put_nowait(item)
    ref = weakref.ref(item)
    del item, q
    gc.collect()
    assert ref() is None


def test_app_task_reports_escaping_cancellation():
    loop = cadeloop.Loop()
    ready = asyncio.Event()
    done = loop.create_future()
    drivers = []

    async def app(scope, receive, send):
        driver = asyncio.current_task()
        drivers.append(driver)
        driver.add_done_callback(lambda t: done.set_result((t.done(), t.cancelled())))
        ready.set()
        await loop.create_future()

    async def main():
        lid, address, _ = loop._core.http_listen("127.0.0.1", 0, app, loop, eager=True)
        writer = None
        try:
            _, writer = await asyncio.open_connection(*address)
            writer.write(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
            await writer.drain()
            await asyncio.wait_for(ready.wait(), 2)
            drivers[0].cancel()
            assert await asyncio.wait_for(done, 2) == (True, True)
        finally:
            if writer is not None:
                writer.close()
                await writer.wait_closed()
            loop._core.listener_close(lid)

    try:
        loop.run_until_complete(main())
    finally:
        loop.close()


@pytest.mark.skipif(sys.version_info < (3, 13), reason="CPython 3.13 rescinds pending cancellation")
def test_app_task_uncancel_rescinds_undelivered_request():
    loop = cadeloop.Loop()
    done = loop.create_future()

    async def app(scope, receive, send):
        driver = asyncio.current_task()
        driver.cancel()
        assert driver.uncancel() == 0
        await asyncio.sleep(0)
        done.set_result(driver.cancelling())
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"ok"})

    async def main():
        lid, address, _ = loop._core.http_listen("127.0.0.1", 0, app, loop, eager=True)
        writer = None
        try:
            reader, writer = await asyncio.open_connection(*address)
            writer.write(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            await writer.drain()
            assert await asyncio.wait_for(done, 2) == 0
            response = await asyncio.wait_for(reader.read(), 2)
            assert response.startswith(b"HTTP/1.1 200") and response.endswith(b"ok")
        finally:
            if writer is not None:
                writer.close()
                await writer.wait_closed()
            loop._core.listener_close(lid)

    try:
        loop.run_until_complete(main())
    finally:
        loop.close()
