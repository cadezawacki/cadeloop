"""Readiness watches on pipes (ADR-52): add_reader() on Windows pipes, and
connect_read_pipe() on pipes opened without FILE_FLAG_OVERLAPPED.

Windows has no readiness API for pipes; the backend keeps a zero-byte read
outstanding instead -- through a wait completion packet for an overlapped
handle, from a worker thread for a synchronous one, polling for a
PIPE_NOWAIT one. These run on win32 only.
"""

import asyncio
import faulthandler
import multiprocessing
import os
import subprocess
import sys
import time

import cadeloop
import pytest

pytestmark = pytest.mark.skipif(sys.platform != "win32", reason="Windows pipes")


_WATCHDOG_FILE = None


def _watchdog_file(config):
    """Where a hang's traceback goes: the stderr pytest's capture set aside.
    Dumped into the capture file instead, it died with the process, and CI
    showed only a run that stopped mid-line with exit code 1."""
    global _WATCHDOG_FILE
    if _WATCHDOG_FILE is None:
        try:
            capman = config.pluginmanager.getplugin("capturemanager")
            saved = capman._global_capturing.err.targetfd_save
            _WATCHDOG_FILE = os.fdopen(os.dup(saved), "w")
        except Exception:  # capture off, or another pytest: the plain stream
            _WATCHDOG_FILE = sys.__stderr__
    return _WATCHDOG_FILE


@pytest.fixture()
def loop(request):
    lp = cadeloop.new_event_loop()
    asyncio.set_event_loop(lp)
    # A hang here is the failure these tests exist to catch: fail loudly. A
    # faulthandler thread needs no GIL, which a loop stuck in a system call
    # still holds, so it fires where pytest-timeout cannot.
    faulthandler.dump_traceback_later(60, exit=True, file=_watchdog_file(request.config))
    yield lp
    faulthandler.cancel_dump_traceback_later()
    asyncio.set_event_loop(None)
    if not lp.is_closed():
        lp.close()


@pytest.fixture(params=["packet", "thread"])
def waiter_mode(request, monkeypatch):
    """Overlapped pipes: the wait completion packet, and the worker thread
    used where packets are unavailable."""
    if request.param == "thread":
        monkeypatch.setenv("CADELOOP_PIPE_WATCH_THREADS", "1")
    else:
        monkeypatch.delenv("CADELOOP_PIPE_WATCH_THREADS", raising=False)
    return request.param


def _overlapped_pipe():
    """(read HANDLE, write HANDLE) of an overlapped named pipe."""
    from asyncio import windows_utils

    return windows_utils.pipe(overlapped=(True, True), duplex=False)


def _write_overlapped(handle, data):
    import _winapi

    ov, _err = _winapi.WriteFile(handle, data, overlapped=True)
    ov.GetOverlappedResult(True)


def _read_overlapped(handle, n):
    import _winapi

    ov, _err = _winapi.ReadFile(handle, n, overlapped=True)
    ov.GetOverlappedResult(True)
    return bytes(ov.getbuffer())


def _close_handle(handle):
    import _winapi

    _winapi.CloseHandle(handle)


def _await(loop, fut, timeout=10):
    return loop.run_until_complete(asyncio.wait_for(fut, timeout))


# --------------------------------------------------------------------- #
# add_reader                                                             #
# --------------------------------------------------------------------- #


def test_os_pipe_reader_fires_when_data_arrives(loop):
    r, w = os.pipe()
    try:
        got = loop.create_future()

        def readable():
            loop.remove_reader(r)
            got.set_result(os.read(r, 100))

        loop.add_reader(r, readable)
        loop.call_later(0.05, os.write, w, b"hello")
        assert _await(loop, got) == b"hello"
    finally:
        os.close(r)
        os.close(w)


def test_overlapped_pipe_reader_fires_when_data_arrives(loop, waiter_mode):
    r, w = _overlapped_pipe()
    try:
        got = loop.create_future()

        def readable():
            loop.remove_reader(r)
            got.set_result(_read_overlapped(r, 100))

        loop.add_reader(r, readable)
        loop.call_later(0.05, _write_overlapped, w, b"hello")
        assert _await(loop, got) == b"hello"
    finally:
        _close_handle(r)
        _close_handle(w)


def test_multiprocessing_pipe_connection_can_be_watched(loop):
    """PipeConnection.fileno() is the HANDLE itself, not a C descriptor."""
    reader, writer = multiprocessing.Pipe(duplex=False)
    try:
        got = loop.create_future()

        def readable():
            loop.remove_reader(reader)
            got.set_result(reader.recv_bytes())

        loop.add_reader(reader, readable)
        loop.call_later(0.05, writer.send_bytes, b"payload")
        assert _await(loop, got) == b"payload"
    finally:
        reader.close()
        writer.close()


@pytest.mark.parametrize("kind", ["synchronous", "overlapped"])
def test_pipe_watches_are_level_triggered(loop, kind):
    """Unread data keeps the pipe readable: the callback runs again every
    iteration until it reads, as with select()."""
    if kind == "synchronous":
        r, w = os.pipe()
        os.write(w, b"x")
        read = lambda: os.read(r, 10)  # noqa: E731
        close = os.close
    else:
        r, w = _overlapped_pipe()
        _write_overlapped(w, b"x")
        read = lambda: _read_overlapped(r, 10)  # noqa: E731
        close = _close_handle
    try:
        calls = []
        done = loop.create_future()

        def readable():
            calls.append(1)
            if len(calls) == 3:
                assert read() == b"x"
                loop.remove_reader(r)
                done.set_result(None)

        loop.add_reader(r, readable)
        _await(loop, done)
        assert len(calls) == 3
    finally:
        close(r)
        close(w)


def test_end_of_file_is_readable(loop):
    r, w = os.pipe()
    try:
        got = loop.create_future()

        def readable():
            loop.remove_reader(r)
            got.set_result(os.read(r, 100))

        loop.add_reader(r, readable)
        loop.call_later(0.05, os.close, w)
        assert _await(loop, got) == b""
    finally:
        os.close(r)


def test_a_watch_can_be_replaced_and_removed(loop):
    r, w = os.pipe()
    try:
        fired = []
        loop.add_reader(r, fired.append, "first")
        loop.add_reader(r, fired.append, "second")
        os.write(w, b"x")
        loop.run_until_complete(asyncio.sleep(0.2))
        assert fired and set(fired) == {"second"}
        assert loop.remove_reader(r) is True
        assert loop.remove_reader(r) is False
    finally:
        os.close(r)
        os.close(w)


def test_removing_a_waiting_watch_cancels_its_read(loop):
    """The worker's read on a synchronous pipe lasts until data arrives;
    remove_reader() must end it rather than wait, and closing the pipe
    afterwards must not hang either."""
    r, w = os.pipe()
    loop.add_reader(r, lambda: None)
    loop.run_until_complete(asyncio.sleep(0.1))  # the worker is now in its read
    t0 = time.monotonic()
    assert loop.remove_reader(r) is True
    os.close(r)
    assert time.monotonic() - t0 < 2
    os.close(w)


def test_closing_a_watched_pipe_does_not_hang(loop):
    """Closing the last handle to a synchronous pipe waits for any read in
    progress on it. The watch reads through its own duplicate, so the
    caller's close is never the last."""
    r, w = os.pipe()
    loop.add_reader(r, lambda: None)
    loop.run_until_complete(asyncio.sleep(0.1))
    t0 = time.monotonic()
    os.close(r)
    assert time.monotonic() - t0 < 2
    loop.remove_reader(r)
    os.close(w)


@pytest.mark.skipif(sys.version_info < (3, 12), reason="os.set_blocking() takes pipes on Windows from 3.12")
def test_a_nonblocking_pipe_is_polled(loop):
    """A PIPE_NOWAIT pipe's reads return at once, so none can wait: the
    watch polls it instead."""
    r, w = os.pipe()
    os.set_blocking(r, False)
    try:
        got = loop.create_future()

        def readable():
            loop.remove_reader(r)
            got.set_result(os.read(r, 100))

        loop.add_reader(r, readable)
        loop.call_later(0.1, os.write, w, b"late")
        assert _await(loop, got) == b"late"
    finally:
        os.close(r)
        os.close(w)


def test_many_pipes_at_once(loop):
    pipes = [os.pipe() for _ in range(16)]
    try:
        seen = set()
        done = loop.create_future()

        def readable(i, r):
            loop.remove_reader(r)
            assert os.read(r, 10) == b"%d" % i
            seen.add(i)
            if len(seen) == len(pipes) and not done.done():
                done.set_result(None)

        for i, (r, _w) in enumerate(pipes):
            loop.add_reader(r, readable, i, r)
        for i, (_r, w) in enumerate(pipes):
            os.write(w, b"%d" % i)
        _await(loop, done)
    finally:
        for r, w in pipes:
            os.close(r)
            os.close(w)


def test_loop_close_ends_every_pipe_watch(loop):
    sync = [os.pipe() for _ in range(3)]
    over = [_overlapped_pipe() for _ in range(3)]
    for r, _w in sync + over:
        loop.add_reader(r, lambda: None)
    loop.run_until_complete(asyncio.sleep(0.1))
    t0 = time.monotonic()
    loop.close()
    assert time.monotonic() - t0 < 5
    for r, w in sync:
        os.close(r)
        os.close(w)
    for r, w in over:
        _close_handle(r)
        _close_handle(w)


def test_add_writer_refuses_a_pipe_with_a_reason(loop):
    r, w = os.pipe()
    try:
        with pytest.raises(NotImplementedError, match="connect_write_pipe"):
            loop.add_writer(w, lambda: None)
        assert loop.remove_writer(w) is False
        # The refusal left nothing behind: the reader still works.
        got = loop.create_future()
        loop.add_reader(r, lambda: (loop.remove_reader(r), got.set_result(os.read(r, 10))))
        os.write(w, b"ok")
        assert _await(loop, got) == b"ok"
    finally:
        os.close(r)
        os.close(w)


def test_regular_files_are_refused_as_on_linux(loop, tmp_path):
    path = tmp_path / "f"
    path.write_bytes(b"data")
    with open(path, "rb") as f:
        with pytest.raises(PermissionError):
            loop.add_reader(f, lambda: None)
        assert loop.remove_reader(f) is False


def test_a_number_that_is_nothing_is_still_refused(loop):
    with pytest.raises(OSError):
        loop.add_reader(987_654, lambda: None)
    assert loop.remove_reader(987_654) is False


def test_sockets_still_take_the_socket_path(loop):
    import socket

    a, b = socket.socketpair()
    try:
        a.setblocking(False)
        got = loop.create_future()
        loop.add_reader(a, lambda: (loop.remove_reader(a), got.set_result(a.recv(10))))
        b.send(b"sock")
        assert _await(loop, got) == b"sock"
    finally:
        a.close()
        b.close()


# --------------------------------------------------------------------- #
# connect_read_pipe on synchronous pipes                                 #
# --------------------------------------------------------------------- #


class _Collect(asyncio.Protocol):
    def __init__(self, loop):
        self.data = bytearray()
        self.eof = False
        self.lost = loop.create_future()

    def data_received(self, data):
        self.data += data

    def eof_received(self):
        self.eof = True

    def connection_lost(self, exc):
        self.lost.set_result(exc)


def test_connect_read_pipe_reads_an_os_pipe(loop):
    r, w = os.pipe()
    rf = os.fdopen(r, "rb", buffering=0)

    async def main():
        transport, proto = await loop.connect_read_pipe(lambda: _Collect(loop), rf)
        os.write(w, b"one ")
        await asyncio.sleep(0.05)
        os.write(w, b"two")
        os.close(w)
        assert await asyncio.wait_for(proto.lost, 10) is None
        return transport, proto

    transport, proto = loop.run_until_complete(main())
    assert bytes(proto.data) == b"one two"
    assert proto.eof
    assert transport.is_closing()
    with pytest.raises(OSError):
        os.fstat(r)  # the transport closed the file object it was given


def test_connect_read_pipe_pause_and_resume(loop):
    r, w = os.pipe()
    rf = os.fdopen(r, "rb", buffering=0)

    async def main():
        transport, proto = await loop.connect_read_pipe(lambda: _Collect(loop), rf)
        transport.pause_reading()
        assert not transport.is_reading()
        os.write(w, b"held")
        await asyncio.sleep(0.2)
        assert proto.data == b""
        transport.resume_reading()
        for _ in range(100):
            if proto.data:
                break
            await asyncio.sleep(0.01)
        assert proto.data == b"held"
        transport.close()
        await asyncio.wait_for(proto.lost, 10)

    try:
        loop.run_until_complete(main())
    finally:
        os.close(w)


def test_connect_read_pipe_reads_a_child_process(loop):
    proc = subprocess.Popen(
        [sys.executable, "-c", "import sys; sys.stdout.write('from child')"],
        stdout=subprocess.PIPE,
    )

    async def main():
        _transport, proto = await loop.connect_read_pipe(lambda: _Collect(loop), proc.stdout)
        await asyncio.wait_for(proto.lost, 30)
        return proto

    try:
        proto = loop.run_until_complete(main())
        assert bytes(proto.data) == b"from child"
    finally:
        proc.wait(30)


def test_connect_read_pipe_still_reads_overlapped_pipes(loop):
    from asyncio import windows_utils

    r, w = _overlapped_pipe()
    handle = windows_utils.PipeHandle(r)

    async def main():
        transport, proto = await loop.connect_read_pipe(lambda: _Collect(loop), handle)
        assert type(transport).__name__ == "ReadPipeTransport"
        _write_overlapped(w, b"overlapped")
        _close_handle(w)
        await asyncio.wait_for(proto.lost, 10)
        return proto

    proto = loop.run_until_complete(main())
    assert bytes(proto.data) == b"overlapped"


# --------------------------------------------------------------------- #
# connect_write_pipe on synchronous pipes                                #
# --------------------------------------------------------------------- #


class _Writer(asyncio.Protocol):
    def __init__(self, loop):
        self.paused = 0
        self.resumed = 0
        self.lost = loop.create_future()

    def pause_writing(self):
        self.paused += 1

    def resume_writing(self):
        self.resumed += 1

    def connection_lost(self, exc):
        if not self.lost.done():
            self.lost.set_result(exc)


def _connect_writer(loop, fd):
    return loop.connect_write_pipe(lambda: _Writer(loop), os.fdopen(fd, "wb", buffering=0))


def _drain_in_thread(fd, delay=0.0):
    import threading

    got = bytearray()

    def run():
        time.sleep(delay)
        while chunk := os.read(fd, 65536):
            got.extend(chunk)

    t = threading.Thread(target=run, daemon=True)
    t.start()
    return t, got


def test_connect_write_pipe_writes_an_os_pipe(loop):
    r, w = os.pipe()
    reader, got = _drain_in_thread(r)

    async def main():
        transport, proto = await _connect_writer(loop, w)
        assert type(transport).__name__ == "SyncWritePipeTransport"
        transport.write(b"one ")
        transport.write(b"two")
        transport.close()
        assert await asyncio.wait_for(proto.lost, 10) is None

    loop.run_until_complete(main())
    reader.join(10)
    os.close(r)
    assert bytes(got) == b"one two"


def test_a_large_write_to_a_slow_reader_does_not_stall_the_loop(loop):
    """A pipe buffer holds a few KiB; the rest waits on the reader. That
    wait is the writer thread's, never the loop's."""
    r, w = os.pipe()
    reader, got = _drain_in_thread(r, delay=1.0)
    payload = os.urandom(4 << 20)

    async def main():
        transport, proto = await _connect_writer(loop, w)
        beats = []

        async def heartbeat():
            while True:
                beats.append(time.monotonic())
                await asyncio.sleep(0.02)

        hb = asyncio.ensure_future(heartbeat())
        transport.write(payload)
        assert transport.get_write_buffer_size() > 0
        assert proto.paused == 1  # past the high-water mark
        transport.close()
        await asyncio.wait_for(proto.lost, 30)
        hb.cancel()
        gaps = [b - a for a, b in zip(beats, beats[1:], strict=False)]
        assert max(gaps) < 0.5, max(gaps)

    loop.run_until_complete(main())
    reader.join(30)
    os.close(r)
    assert bytes(got) == payload


def test_abort_cancels_a_write_nobody_reads(loop):
    r, w = os.pipe()

    async def main():
        transport, proto = await _connect_writer(loop, w)
        transport.write(b"x" * (1 << 20))  # far more than the pipe holds
        await asyncio.sleep(0.2)  # the writer is now blocked in WriteFile
        t0 = time.monotonic()
        transport.abort()
        assert await asyncio.wait_for(proto.lost, 10) is None
        assert time.monotonic() - t0 < 3

    loop.run_until_complete(main())
    os.close(r)


def test_a_reader_that_goes_away_is_a_broken_pipe(loop):
    r, w = os.pipe()

    async def main():
        transport, proto = await _connect_writer(loop, w)
        os.close(r)
        transport.write(b"nobody")
        exc = await asyncio.wait_for(proto.lost, 10)
        assert isinstance(exc, BrokenPipeError), exc

    loop.run_until_complete(main())


def test_connect_write_pipe_feeds_a_child_process(loop):
    proc = subprocess.Popen(
        [sys.executable, "-c", "import sys; sys.stdout.write(sys.stdin.read().upper())"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
    )

    async def main():
        transport, proto = await loop.connect_write_pipe(lambda: _Writer(loop), proc.stdin)
        transport.write(b"shout")
        transport.close()
        await asyncio.wait_for(proto.lost, 30)

    try:
        loop.run_until_complete(main())
        assert proc.stdout.read() == b"SHOUT"
    finally:
        proc.wait(30)


# --------------------------------------------------------------------- #
# review fixes                                                           #
# --------------------------------------------------------------------- #


def test_a_number_that_is_nothing_still_fails_as_a_socket_for_writers(loop):
    """add_writer() on a number that names nothing raises what it always
    did, not the pipe refusal (which used to answer before anything
    checked that the number was a pipe)."""
    with pytest.raises(OSError):
        loop.add_writer(987_654, lambda: None)
    assert loop.remove_writer(987_654) is False


def test_the_loops_own_socket_paths_never_fall_back_to_pipes(loop):
    """sock_* and the private watch methods name sockets: a number that is
    not one fails as it did, even when it happens to name a pipe."""
    r, w = os.pipe()
    try:
        handle = __import__("msvcrt").get_osfhandle(r)
        with pytest.raises(OSError):
            loop._add_reader(handle, lambda: None)
        with pytest.raises(OSError):
            loop._add_writer(987_654, lambda: None)
    finally:
        os.close(r)
        os.close(w)


def test_a_watched_synchronous_pipe_is_not_watched_twice(loop):
    """Every call on a synchronous pipe waits for a read in progress on it;
    a second watch -- or its probes -- would stop the loop until data came.
    It is refused instead, without asking the handle anything."""
    import msvcrt

    r, w = os.pipe()
    try:
        loop.add_reader(r, lambda: None)
        loop.run_until_complete(asyncio.sleep(0.1))  # the first watch's read is pending
        t0 = time.monotonic()
        with pytest.raises(RuntimeError, match="already being watched"):
            loop.add_reader(msvcrt.get_osfhandle(r), lambda: None)
        assert time.monotonic() - t0 < 2
        assert loop.remove_reader(r) is True
    finally:
        os.close(r)
        os.close(w)


def test_a_pipe_that_cannot_be_read_is_reported_once(loop):
    """A pipe's write end fails every read: reported readable once (the
    callback's own read raises), then no more -- not every iteration."""
    r, w = os.pipe()
    try:
        calls = []
        loop.add_reader(w, calls.append, 1)
        loop.run_until_complete(asyncio.sleep(0.3))
        assert calls == [1]
        loop.remove_reader(w)
    finally:
        os.close(r)
        os.close(w)


def test_closing_a_watched_descriptor_ends_its_watch(loop):
    """A callback that closes its descriptor at end of file without
    remove_reader(): the watch ends, as epoll forgets a closed descriptor,
    instead of reporting the end of file forever through its own duplicate
    -- which it also lets go of, so the pipe really closes."""
    r, w = os.pipe()
    calls = []

    def readable():
        calls.append(os.read(r, 10))
        if not calls[-1]:
            os.close(r)

    loop.add_reader(r, readable)
    os.write(w, b"x")
    loop.run_until_complete(asyncio.sleep(0.2))
    os.close(w)
    loop.run_until_complete(asyncio.sleep(0.3))
    assert calls == [b"x", b""], calls
    loop.remove_reader(r)


def test_closing_a_watched_descriptor_releases_the_pipe(loop):
    r, w = os.pipe()
    loop.add_reader(r, lambda: os.read(r, 10))
    loop.run_until_complete(asyncio.sleep(0.1))
    os.close(r)
    os.write(w, b"wake")  # the watch's read returns, and finds r closed
    loop.run_until_complete(asyncio.sleep(0.3))
    # The reader is gone for good: the write fails (EINVAL through the C
    # runtime's os.write on Windows) instead of filling the pipe and then
    # blocking for ever behind a duplicate nobody reads.
    with pytest.raises(OSError):
        for _ in range(64):
            os.write(w, b"x" * 4096)
    os.close(w)


def test_an_unclosed_write_transport_is_collected_and_closes_its_pipe(loop):
    import gc
    import threading

    r, w = os.pipe()
    eof = threading.Event()

    def drain():
        while os.read(r, 65536):
            pass
        eof.set()

    threading.Thread(target=drain, daemon=True).start()

    async def main():
        transport, _proto = await _connect_writer(loop, w)
        transport.write(b"left behind")
        await asyncio.sleep(0.2)

    # Nothing holds the transport once main() returns (the writer thread
    # only has a weak reference), so it goes then, by reference count.
    with pytest.warns(ResourceWarning, match="unclosed transport"):
        loop.run_until_complete(main())
        gc.collect()
    assert eof.wait(10), "the reader never saw EOF: the pipe stayed open"
    os.close(r)
