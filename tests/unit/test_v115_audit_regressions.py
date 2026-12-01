"""Focused lifecycle regressions for the v1.1.5 audit."""

import asyncio
import errno
import gc
import os
import socket
import sys
import threading
import time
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


# --------------------------------------------------------------------- #
# Follow-ups from the cross-audit evaluation (A14-A52)                  #
# --------------------------------------------------------------------- #


def test_run_forever_undoes_its_setup_when_part_of_it_fails():
    """A28: the asyncgen hooks and the running loop were set before the
    `try` whose `finally` restores them, so a failure installing the
    signal wakeup left this loop running on the thread for good."""
    loop = cadeloop.Loop()
    hooks = sys.get_asyncgen_hooks()

    def fail():
        raise RuntimeError("no wakeup")

    loop._install_signal_wakeup = fail
    try:
        with pytest.raises(RuntimeError, match="no wakeup"):
            loop.run_forever()
        assert asyncio.events._get_running_loop() is None
        assert sys.get_asyncgen_hooks() == hooks
    finally:
        loop.close()
    other = asyncio.new_event_loop()
    try:
        other.run_until_complete(asyncio.sleep(0))
    finally:
        other.close()


def test_sock_connect_settles_when_reading_its_result_fails():
    """A28: SO_ERROR was read outside any handler. A socket closed under
    the connect raised into the exception handler, and the level-
    triggered watch fired again at once -- a spin, and a connect that
    never finished."""

    class ClosedUnderUs(socket.socket):
        def getsockopt(self, *args):
            raise OSError(errno.EBADF, "closed under the connect")

    loop = cadeloop.Loop()
    handled = []
    loop.set_exception_handler(lambda _loop, context: handled.append(context))
    listener = socket.create_server(("127.0.0.1", 0))
    sock = ClosedUnderUs(socket.AF_INET, socket.SOCK_STREAM)
    sock.setblocking(False)

    async def main():
        with pytest.raises(OSError) as raised:
            await asyncio.wait_for(loop.sock_connect(sock, listener.getsockname()), 2)
        assert raised.value.errno == errno.EBADF

    try:
        loop.run_until_complete(main())
    finally:
        loop.close()
        sock.close()
        listener.close()
    assert not handled


def test_finalize_loop_holds_every_stage_to_one_deadline(monkeypatch):
    """A40: async generators were finalized with no timeout at all, and on
    3.11 a wait_for() around shutdown_default_executor() still joined its
    thread once cancelled: a slow generator or executor job held shutdown
    past the grace budget for as long as it took."""
    import cadeloop.loop as loop_module
    from cadeloop.server import _finalize_loop

    monkeypatch.setattr(loop_module, "_PY312", False)  # 3.11's executor path
    loop = cadeloop.Loop()
    release = threading.Event()

    async def slow_cleanup():
        try:
            yield 1
        finally:
            await asyncio.sleep(3)

    async def start():
        gen = slow_cleanup()
        await gen.__anext__()
        loop.run_in_executor(None, release.wait, 3)
        return gen

    gen = loop.run_until_complete(start())
    started = time.monotonic()
    try:
        _finalize_loop(loop, 0.3)
        assert time.monotonic() - started < 1.5
    finally:
        release.set()
        del gen
        loop.close()


def test_an_interrupted_drain_leaves_no_poll_armed():
    """A40: the drain's poll re-armed itself and was never cancelled. A
    drain stopped by anything but the poll left it to stop whatever ran
    the loop next."""
    from cadeloop.server import _drain_connections

    real = cadeloop.Loop()

    class Core:
        connections = 1

        def http_begin_shutdown(self):
            return 1

        def http_connection_count(self):
            return self.connections

        def http_detached_count(self):
            return 0

    class Draining:
        _core = Core()

        def __getattr__(self, name):
            return getattr(real, name)

    draining = Draining()

    def stop_elsewhere():
        # Someone else stops the drain -- just as the last connection goes,
        # which is what makes the still-armed poll call stop() later.
        draining._core.connections = 0
        real.stop()

    try:
        real.call_later(0.05, stop_elsewhere)
        _drain_connections(draining, grace=30)
        real.run_until_complete(asyncio.sleep(0.1))
    finally:
        real.close()


def test_spawn_worker_closes_a_connection_offered_as_its_writer_retires():
    """A42: offer() checked the worker's flags, then queued. A writer that
    retired in between had already emptied its queue for the last time,
    so the connection was owned by nobody: open, with its client waiting."""
    from cadeloop.server import _SpawnWorker

    class Proc:
        pid = 0

        def poll(self):
            return None

    worker = _SpawnWorker(Proc(), None, None, 0, time.monotonic())
    # Where the race leaves it: every check offer() makes has passed, and
    # the writer has gone (its `finally` drained the queue and retired).
    worker._retired = True
    ours, theirs = socket.socketpair()
    try:
        assert worker.offer(ours)
        assert ours.fileno() == -1
        theirs.settimeout(2)
        assert theirs.recv(1) == b""
    finally:
        ours.close()
        theirs.close()
    worker.close()
    with socket.socket() as late:
        assert not worker.offer(late)  # refused once closing


def test_spawn_supervisor_listens_on_every_address_the_host_resolves_to(monkeypatch):
    """A42: the spawn supervisor (the multi-worker model on Windows) bound
    only getaddrinfo's first answer. Windows resolves localhost to ::1
    first, so IPv4 clients were refused with workers > 1 and served with
    workers=1 -- and on a host without IPv6 it did not start at all."""
    from cadeloop import server

    real = socket.getaddrinfo

    def windows_order(host, port, *args, **kwargs):
        if host != "localhost":
            return real(host, port, *args, **kwargs)
        return [
            (socket.AF_INET6, socket.SOCK_STREAM, 6, "", ("::1", port, 0, 0)),
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", port)),
        ]

    monkeypatch.setattr(server._socket, "getaddrinfo", windows_order)
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    try:
        socket.socket(socket.AF_INET6, socket.SOCK_STREAM).close()
        families = [("127.0.0.1", port), ("::1", port)]
    except OSError:
        families = [("127.0.0.1", port)]  # no IPv6 here: ::1 is skipped
    reached = []

    class Started(Exception):
        pass

    def spawn(*args, **kwargs):
        # Workers are spawned once the listeners are up: every address the
        # name resolves to accepts a client by now.
        for address in families:
            with socket.create_connection(address, timeout=2):
                reached.append(address[0])
        raise Started

    monkeypatch.setattr(server, "_spawn_shared_worker", spawn)
    with pytest.raises(Started):
        server._serve_multi_spawn(
            "test_multiworker:_reject_port_zero_app", "localhost", port, server.Config(workers=2), 2
        )
    assert reached == [host for host, _ in families]


def test_auto_worker_count_respects_a_cgroup_cpu_quota(tmp_path, monkeypatch):
    """A43: workers=0 counted the affinity mask only. A container held to
    two CPUs' time on a large host started a worker per host CPU."""
    from cadeloop import server

    v2 = tmp_path / "v2"
    v2.mkdir()
    (v2 / "cpu.max").write_text("150000 100000\n")
    assert server._cgroup_cpu_limit(str(v2)) == 2  # 1.5 CPUs, rounded up
    (v2 / "cpu.max").write_text("max 100000\n")
    assert server._cgroup_cpu_limit(str(v2)) is None
    v1 = tmp_path / "v1"
    (v1 / "cpu").mkdir(parents=True)
    (v1 / "cpu" / "cpu.cfs_quota_us").write_text("300000\n")
    (v1 / "cpu" / "cpu.cfs_period_us").write_text("100000\n")
    assert server._cgroup_cpu_limit(str(v1)) == 3
    (v1 / "cpu" / "cpu.cfs_quota_us").write_text("-1\n")
    assert server._cgroup_cpu_limit(str(v1)) is None
    assert server._cgroup_cpu_limit(str(tmp_path / "absent")) is None

    monkeypatch.setattr(server, "_allowed_cpus", lambda: list(range(64)))
    monkeypatch.setattr(server, "_cgroup_cpu_limit", lambda: 2)
    monkeypatch.setattr(server.sys, "platform", "linux")
    assert server._worker_count(0) == 2
    assert server._worker_count(5) == 5  # an explicit count is the operator's


@pytest.mark.skipif(not hasattr(socket, "AF_UNIX"), reason="Unix sockets")
def test_unix_server_that_fails_to_start_leaves_no_socket_or_file(tmp_path, monkeypatch):
    """A28: a create_unix_server(path=...) that failed after binding left
    its socket open and its file on disk."""
    loop = cadeloop.Loop()
    path = tmp_path / "s.sock"

    async def refuse(*args, **kwargs):
        raise OSError(errno.EMFILE, "no more")

    monkeypatch.setattr(loop, "create_server", refuse)
    import warnings as _warnings

    try:
        with _warnings.catch_warnings():
            _warnings.simplefilter("error", ResourceWarning)
            with pytest.raises(OSError, match="no more"):
                loop.run_until_complete(loop.create_unix_server(asyncio.Protocol, str(path)))
            with pytest.raises(IndexError):
                loop.run_until_complete(loop.create_unix_server(asyncio.Protocol, ""))
            gc.collect()
        assert not path.exists()
    finally:
        loop.close()


def test_loop_refuses_settings_config_refuses():
    """A45: Loop(...) built directly accepted inverted watermarks (and
    resume_writing() then came above the high mark) and a NaN or infinite
    DNS cache TTL, all of which Config refuses for serve()."""
    with pytest.raises(ValueError, match="low_water"):
        cadeloop.Loop(high_water=1000, low_water=5000)
    with pytest.raises(ValueError, match="low_water"):
        cadeloop._core.CoreLoop(high_water=1000, low_water=5000)
    for ttl in (float("nan"), float("inf"), -1):
        with pytest.raises(ValueError, match="dns_cache_ttl"):
            cadeloop.Loop(dns_cache_ttl=ttl)
    with pytest.raises(TypeError, match="dns_cache_ttl"):
        cadeloop.Loop(dns_cache_ttl="5")
    cadeloop.Loop(high_water=1000, low_water=1000, dns_cache_ttl=0).close()


def test_datagram_set_protocol_keeps_both_sides_on_one_protocol():
    """A26: set_protocol() published the new protocol before swapping the
    native callbacks. One that could not be bound raised with
    get_protocol() reporting it while datagrams still went to the old one."""
    loop = cadeloop.Loop()

    async def main():
        transport, original = await loop.create_datagram_endpoint(
            asyncio.DatagramProtocol, local_addr=("127.0.0.1", 0)
        )
        try:
            with pytest.raises(AttributeError):
                transport.set_protocol(object())
            assert transport.get_protocol() is original
        finally:
            transport.close()

    try:
        loop.run_until_complete(main())
    finally:
        loop.close()


def _open_fds():
    return len(os.listdir("/proc/self/fd"))


@pytest.mark.skipif(not os.path.isdir("/proc/self/fd"), reason="counts descriptors through /proc")
@pytest.mark.parametrize("holding", ["connection", "server", "datagram"])
def test_an_unclosed_loop_holding_network_objects_is_collected(holding):
    """A19: the references the loop's network state holds were not shown
    to the collector, and each transport, server or endpoint refers back
    to the loop. A loop dropped without close() was never collected: its
    descriptors stayed open for the life of the process, and its
    __del__, which closes it, never ran. asyncio's loop is collected."""
    import warnings as _warnings

    listener = socket.create_server(("127.0.0.1", 0))

    def make():
        loop = cadeloop.Loop()

        async def main():
            if holding == "connection":
                await loop.create_connection(asyncio.Protocol, *listener.getsockname())
            elif holding == "server":
                await loop.create_server(asyncio.Protocol, "127.0.0.1", 0)
            else:
                await loop.create_datagram_endpoint(asyncio.DatagramProtocol, local_addr=("127.0.0.1", 0))

        loop.run_until_complete(main())
        return weakref.ref(loop)

    try:
        gc.collect()
        before = _open_fds()
        with _warnings.catch_warnings():
            _warnings.simplefilter("ignore", ResourceWarning)
            ref = make()
            for _ in range(3):
                gc.collect()
        assert ref() is None
        assert _open_fds() <= before
    finally:
        listener.close()


def test_a_connection_whose_server_attach_raises_is_closed():
    """A16: between registering an accepted socket and inserting its
    transport, three exits (the id, the Transport's allocation, and
    Server._attach() raising KeyboardInterrupt or SystemExit) left the
    socket registered and owned by nothing -- open past loop.close()."""
    loop = cadeloop.Loop()
    server = loop.run_until_complete(loop.create_server(asyncio.Protocol, "127.0.0.1", 0))
    port = server.sockets[0].getsockname()[1]

    def interrupted():
        raise KeyboardInterrupt

    server._attach = interrupted
    client = socket.create_connection(("127.0.0.1", port))
    try:
        with pytest.raises(KeyboardInterrupt):
            loop.run_until_complete(asyncio.sleep(1))
        server.close()
        loop.close()
        client.settimeout(2)
        assert client.recv(1) == b""  # the server's end was closed
    finally:
        client.close()
        loop.close()


@pytest.mark.skipif(not os.path.isdir("/proc/self/fd"), reason="counts descriptors through /proc")
def test_tcp_connect_from_another_thread_leaks_no_socket():
    """A16: a connect refused because the loop's state belongs to another
    thread returned before closing the socket it had just made."""
    listener = socket.create_server(("127.0.0.1", 0))
    loop = cadeloop.Loop()
    seen = {}

    def elsewhere():
        time.sleep(0.1)  # the loop is parked in its poll by now
        before = _open_fds()
        for _ in range(5):
            with pytest.raises(RuntimeError):
                loop._core.tcp_connect(listener.getsockname(), None, None)
        seen["delta"] = _open_fds() - before

    thread = threading.Thread(target=elsewhere)
    thread.start()
    try:
        loop.run_until_complete(asyncio.sleep(0.5))
        thread.join()
        assert seen["delta"] == 0
    finally:
        loop.close()
        listener.close()


def test_set_protocol_after_connection_lost_releases_outside_the_state():
    """A27: with the connection gone, set_protocol() kept only the new
    protocol out of the state cell; its cached methods were dropped inside
    it, where a finalizer reached by that drop could not use the loop."""
    seen = []

    class Finalized:
        def __init__(self, transport):
            self.transport = transport

        def __call__(self, *args):
            pass

        def __del__(self):
            try:
                self.transport.get_protocol()
                seen.append("ok")
            except RuntimeError as exc:
                seen.append(str(exc))

    class Fresh(asyncio.Protocol):
        def __init__(self, transport):
            self._transport = transport

        @property
        def eof_received(self):  # a new object each time: the cache holds the last reference
            return Finalized(self._transport)

    loop = cadeloop.Loop()

    async def main():
        server = await loop.create_server(asyncio.Protocol, "127.0.0.1", 0)
        transport, _ = await loop.create_connection(asyncio.Protocol, *server.sockets[0].getsockname())
        transport.close()
        await asyncio.sleep(0.05)  # connection_lost has run: the entry is gone
        transport.set_protocol(Fresh(transport))
        server.close()
        await server.wait_closed()

    try:
        loop.run_until_complete(main())
    finally:
        loop.close()
    gc.collect()
    assert seen and all(s == "ok" for s in seen), seen


def test_a_context_variable_is_released_while_the_loop_idles():
    """A20: the scratch context the last context-less callback ran in was
    kept, values and all, for as long as only callbacks with contexts of
    their own followed -- asyncio frees it as the callback returns."""
    import contextvars

    var = contextvars.ContextVar("held")

    class Value:
        pass

    loop = cadeloop.Loop()

    async def main():
        value = Value()
        ref = weakref.ref(value)
        var.set(value)
        loop.call_soon(lambda: None)  # runs in the scratch context
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        var.set(None)
        del value
        for _ in range(3):
            done = loop.create_future()
            loop.call_soon(done.set_result, None, context=contextvars.Context())
            await done
        gc.collect()
        return ref() is None

    try:
        assert loop.run_until_complete(main())
    finally:
        loop.close()


class _FutureLike:
    """Claims the asyncio future protocol, but cannot be subscribed to."""

    _asyncio_future_blocking = False

    def __await__(self):
        self._asyncio_future_blocking = True
        yield self


class _YieldedNotAwaited:
    """`yield fut` instead of `await fut`: the blocking flag stays False."""

    _asyncio_future_blocking = False

    def __await__(self):
        yield self


async def _first_line(port, path):
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    writer.write(f"GET {path} HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n".encode())
    try:
        data = await asyncio.wait_for(reader.read(), 5)
    finally:
        writer.close()
    return data.split(b"\r\n", 1)[0]


@pytest.mark.parametrize("awaitable", [_FutureLike, _YieldedNotAwaited])
def test_an_application_awaiting_a_bad_future_fails_its_request_only(awaitable):
    """A33: the eager driver's first step raised the application object's
    own error (no add_done_callback) out of the native tick, which stopped
    the worker's loop -- every connection, for one request. A `yield` of a
    future (blocking flag False) was subscribed to instead of refused."""
    loop = cadeloop.Loop()
    handled = []
    loop.set_exception_handler(lambda _loop, context: handled.append(context))

    async def app(scope, receive, send):
        if scope["path"] == "/bad":
            await awaitable()
        await send({"type": "http.response.start", "status": 200, "headers": [(b"content-length", b"2")]})
        await send({"type": "http.response.body", "body": b"ok"})

    lid, address, _ = loop._core.http_listen("127.0.0.1", 0, app, loop, eager=True)

    async def main():
        bad = await _first_line(address[1], "/bad")
        good = await _first_line(address[1], "/ok")
        return bad, good

    try:
        bad, good = loop.run_until_complete(main())
        assert bad.startswith(b"HTTP/1.1 500"), bad
        assert good.startswith(b"HTTP/1.1 200"), good
        assert handled, "the application's error was reported"
    finally:
        loop._core.listener_close(lid)
        loop.close()


@pytest.mark.parametrize("eager", [True, False])
@pytest.mark.parametrize("hangup", ["close", "reset"])
def test_a_request_whose_client_left_is_reclaimed_either_way(eager, hangup):
    """A32: an abandoned request is cancelled after the dead-peer deadline
    (ADR-18) -- but only the eager driver was. With eager_tasks=False its
    asyncio Task was kept, never cancelled, until shutdown."""
    import struct

    from cadeloop.server import _arm_timeout_sweep

    loop = cadeloop.Loop()
    started = asyncio.Event()
    cancelled = []

    async def app(scope, receive, send):
        if scope["type"] != "http":
            return
        started.set()
        try:
            await asyncio.Event().wait()  # parked on something that never comes
        except asyncio.CancelledError:
            cancelled.append(True)
            raise

    lid, address, _ = loop._core.http_listen("127.0.0.1", 0, app, loop, eager=eager, keepalive_idle=0.2)
    _arm_timeout_sweep(loop, Config(request_line_timeout=0, keepalive_idle=0.2))

    async def main():
        sock = socket.create_connection(("127.0.0.1", address[1]))
        sock.sendall(b"GET / HTTP/1.1\r\nhost: x\r\n\r\n")
        await asyncio.wait_for(started.wait(), 5)
        if hangup == "reset":
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        sock.close()
        for _ in range(300):
            if cancelled and loop._core.http_detached_count() == 0:
                break
            await asyncio.sleep(0.01)

    try:
        loop.run_until_complete(main())
        assert cancelled, "the abandoned request was never cancelled"
        assert loop._core.http_detached_count() == 0
    finally:
        loop._core.listener_close(lid)
        loop.close()


def test_config_refuses_rio_queues_no_completion_queue_can_hold():
    """A45: each RIO request-queue depth was checked alone, never their
    sum -- which is what each socket reserves, past which every
    registration failed (and which wrapped in a release build)."""
    with pytest.raises(ValueError, match="rio_rq_recv"):
        Config(rio_rq_recv=5_000_000, rio_rq_send=5_000_000)
    with pytest.raises(ValueError, match="rio_rq_recv"):
        Config(rio_rq_recv=2**31, rio_rq_send=2**31)
    Config(rio_rq_recv=4 * 1024 * 1024, rio_rq_send=4 * 1024 * 1024)


@pytest.mark.skipif(not os.path.isdir("/proc/self/fd"), reason="counts descriptors through /proc")
def test_a_connect_whose_coroutine_is_closed_leaks_no_socket():
    """A16: a connect awaited by a coroutine that was closed (its task
    destroyed while pending) rather than cancelled left its future
    uncancelled; the completion then gave it a connected descriptor that
    nothing would ever close."""
    listener = socket.create_server(("127.0.0.1", 0))
    loop = cadeloop.Loop()
    try:
        loop.run_until_complete(asyncio.sleep(0))  # its signal wakeup pair exists from here on
        before = _open_fds()
        coro = loop._connect_one(listener.getsockname(), socket.AF_INET, None, [])
        coro.send(None)  # the connect is posted; the coroutine waits for it
        coro.close()
        loop.run_until_complete(asyncio.sleep(0.2))  # its completion arrives
        accepted, _ = listener.accept()
        accepted.close()
        assert _open_fds() <= before
    finally:
        loop.close()
        listener.close()
