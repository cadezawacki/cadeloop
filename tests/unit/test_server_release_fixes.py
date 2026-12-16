"""Server shutdown and spawn startup failure regressions."""

import asyncio
import io
import socket
import time
from unittest.mock import Mock

import cadeloop
import pytest
from cadeloop import server


def test_async_generator_that_resists_cancellation_cannot_hold_shutdown():
    loop = cadeloop.new_event_loop()
    release = asyncio.Event()
    cancelled = []

    async def stubborn():
        try:
            yield 1
        finally:
            try:
                await release.wait()
            except asyncio.CancelledError:
                cancelled.append(True)
                await release.wait()

    async def start():
        gen = stubborn()
        await anext(gen)
        return gen

    gen = loop.run_until_complete(start())
    try:
        loop.call_later(3, release.set)  # bound the test even on a regression
        started = time.monotonic()
        server._finalize_loop(loop, 0.3)
        assert cancelled
        assert time.monotonic() - started < 1.5
    finally:
        release.set()
        loop.run_until_complete(asyncio.sleep(0))
        del gen
        loop.close()


def test_async_generator_that_honors_cancellation_finishes_its_cleanup():
    # No default executor here, so nothing after the cancellation keeps the
    # loop running: the wait for it has to.
    loop = cadeloop.new_event_loop()
    released = []

    async def flush():
        await asyncio.sleep(30)

    async def resource():
        try:
            yield 1
        finally:
            try:
                await asyncio.gather(flush(), flush())
            finally:
                released.append(True)

    async def start():
        gen = resource()
        await anext(gen)
        return gen

    gen = loop.run_until_complete(start())
    try:
        started = time.monotonic()
        server._finalize_loop(loop, 0.3)
        assert time.monotonic() - started < 1.5
        assert released
        assert not [task for task in asyncio.all_tasks(loop) if not task.done()]
    finally:
        del gen
        loop.close()


def _no_threads(self):
    raise RuntimeError("can't start new thread")


def test_writer_start_failure_reaps_the_spawned_worker(monkeypatch):
    proc = Mock(stdin=io.BytesIO())
    monkeypatch.setattr(server, "_WIN", True)
    monkeypatch.setattr(server, "_worker_command", lambda: (["python"], None))
    monkeypatch.setattr(server.subprocess, "Popen", lambda *a, **kw: proc)
    monkeypatch.setattr(server.threading.Thread, "start", _no_threads)

    with pytest.raises(RuntimeError, match="can't start new thread"):
        server._spawn_shared_worker("example:app", server.Config(), 0, [])
    proc.kill.assert_called_once_with()
    proc.wait.assert_called_once_with()
    assert proc.stdin.closed


def test_accept_thread_start_failure_stops_workers_and_restores_handlers(monkeypatch):
    worker = Mock()
    worker.proc.poll.return_value = 0
    restore = Mock()
    monkeypatch.setattr(server, "_install_supervisor_stop", lambda *a: {})
    monkeypatch.setattr(server, "_restore_supervisor_stop", restore)
    monkeypatch.setattr(server, "_spawn_shared_worker", lambda *a: worker)
    monkeypatch.setattr(server.threading.Thread, "start", _no_threads)

    with socket.socket() as listener:
        monkeypatch.setattr(server, "_spawn_listeners", lambda *a: [listener])
        with pytest.raises(RuntimeError, match="can't start new thread"):
            server._serve_multi_spawn("example:app", "127.0.0.1", 8000, server.Config(), 1)
        assert listener.fileno() == -1
    worker.request_stop.assert_called_once_with()
    worker.close.assert_called_once_with()
    restore.assert_called_once_with({})


def test_closing_writer_releases_the_connection_it_just_dequeued():
    worker = server._SpawnWorker(Mock(), None, None, 0, time.monotonic())
    with socket.socket() as conn:
        assert worker.offer(conn)
        worker._closing = True
        worker._write_loop()
        assert conn.fileno() == -1


def test_access_log_survives_a_failing_drop_warning_and_error_handler(monkeypatch):
    # Access records, warnings and even their error reports can all end up
    # at the same broken handler. A later working handler must still get logs.
    sink = Mock()
    sink.warning.side_effect = OSError("cannot write warning")
    sink.info.side_effect = [OSError("cannot write record"), None]
    sink.exception.side_effect = OSError("cannot write exception")
    monkeypatch.setattr(server, "logger", sink)
    log = server._AccessLog(sink, maxsize=0)
    try:
        record = (None, "GET", b"/a", 200, 1.0)
        log.sink(*record)
        log._report_drops()
        log._emit(record)
        log._emit(record)
        assert sink.info.call_count == 2
        sink.warning.assert_called_once()
    finally:
        log.close()
