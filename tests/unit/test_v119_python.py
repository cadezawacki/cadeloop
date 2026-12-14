"""Regressions for the Python layer's findings of the v1.1.9 audit: sendfile
latency, console control events and the spawn supervisor's stop handling
(simulated off Windows by faking ctypes.windll, and for real on Windows),
reference cycles left by failed connects and lookups, refreeze and the
collector's threshold, and asyncio parity details."""

import asyncio
import contextvars
import ctypes
import gc
import os
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
import types
import weakref

import cadeloop
import pytest
from cadeloop import server
from cadeloop.config import Config
from cadeloop.server import _FROZEN_BY_THE_INTERPRETER as OWN_FROZEN

PKG = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "python"))

CTRL_C, CTRL_BREAK, CTRL_CLOSE, CTRL_LOGOFF, CTRL_SHUTDOWN = 0, 1, 2, 5, 6


def _run(coro):
    # (asyncio.run()'s loop_factory is 3.12's.)
    loop = cadeloop.new_event_loop()
    try:
        return loop.run_until_complete(coro)
    finally:
        loop.close()


# --------------------------------------------------------------------- #
# P1: loop.sendfile() after a write                                     #
# --------------------------------------------------------------------- #


def test_sendfile_after_a_write_does_not_wait_a_millisecond():
    """The drain before a native sendfile started with a 1 ms sleep even
    when one loop pass flushed the corked write: every write+sendfile
    response took at least 1.2 ms (asyncio: 0.06 ms)."""
    body = bytes(range(256)) * 4
    with tempfile.TemporaryFile() as f:
        f.write(body)
        f.flush()

        async def main():
            loop = asyncio.get_running_loop()
            accepted = []

            class Server(asyncio.Protocol):
                def connection_made(self, transport):
                    accepted.append(transport)

            srv = await loop.create_server(Server, "127.0.0.1", 0)
            reader, writer = await asyncio.open_connection("127.0.0.1", srv.sockets[0].getsockname()[1])
            while not accepted:
                await asyncio.sleep(0.001)
            transport = accepted[0]
            took = []
            for i in range(60):
                head = b"HEAD%04d" % i
                t0 = time.perf_counter()
                transport.write(head)
                sent = await loop.sendfile(transport, f, 0, len(body))
                got = await reader.readexactly(len(head) + len(body))
                took.append(time.perf_counter() - t0)
                assert sent == len(body)
                assert got == head + body
            writer.close()
            srv.close()
            return statistics.median(took)

        median = _run(main())
    # The old floor was the 1 ms sleep itself; a round trip here is tens
    # of microseconds.
    assert median < 0.0006, f"median write+sendfile+read {median * 1e6:.0f} us"


def test_write_buffer_wait_is_one_pass_then_backs_off():
    """The first wait is one loop pass, the next ones back off: a reader
    that drains slowly is polled a handful of times, not spun on."""
    from cadeloop.loop import _write_buffer_at_most

    class Transport:
        def __init__(self, drained_at):
            self.drained_at = drained_at
            self.polls = 0

        def get_write_buffer_size(self):
            self.polls += 1
            return 0 if time.monotonic() >= self.drained_at else 1 << 20

        def is_closing(self):
            return False

    async def main():
        loop = asyncio.get_running_loop()
        # Drained by the next pass: no millisecond sleep.
        quick = Transport(float("inf"))
        loop.call_soon(setattr, quick, "drained_at", 0.0)
        t0 = time.perf_counter()
        await _write_buffer_at_most(quick, 0)
        fast = time.perf_counter() - t0
        # Drained 150 ms from now: 0, 1, 2, 4, 8, 16, 20, 20... ms.
        slow = Transport(time.monotonic() + 0.15)
        await _write_buffer_at_most(slow, 0)
        return fast, quick.polls, slow.polls

    fast, quick_polls, slow_polls = _run(main())
    assert quick_polls == 2 and fast < 0.0008, (quick_polls, fast)
    assert slow_polls <= 16, f"{slow_polls} polls in 150 ms: not backing off"


# --------------------------------------------------------------------- #
# P2/P3: console control events (simulated: a fake ctypes.windll)       #
# --------------------------------------------------------------------- #


class _FakeKernel32:
    """Stands in for kernel32's SetConsoleCtrlHandler: remembers what is
    registered, so a test can call it as Windows would."""

    class _SetConsoleCtrlHandler:
        def __init__(self):
            self.argtypes = None
            self.restype = None
            self.registered = []

        def __call__(self, fn, add):
            if add:
                self.registered.append(fn)
            elif fn in self.registered:
                self.registered.remove(fn)
            return 1

    def __init__(self):
        self.SetConsoleCtrlHandler = self._SetConsoleCtrlHandler()


@pytest.fixture
def fake_console(monkeypatch):
    kernel32 = _FakeKernel32()
    monkeypatch.setattr(ctypes, "windll", types.SimpleNamespace(kernel32=kernel32), raising=False)
    monkeypatch.setattr(ctypes, "WINFUNCTYPE", lambda *a: (lambda f: f), raising=False)
    monkeypatch.setattr(signal, "SIGBREAK", 21, raising=False)
    return kernel32.SetConsoleCtrlHandler.registered


def _loop_with_stop_callbacks(fake_console, seen, stop=False):
    loop = cadeloop.new_event_loop()
    for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGBREAK):
        # What server._install_stop_handlers registers, without the
        # signal module (which knows no SIGBREAK off Windows).
        cb = (lambda s: (seen.append(s), loop.stop())) if stop else seen.append
        loop._signal_handlers[sig] = (cb, (sig,), contextvars.copy_context())
    loop._install_console_ctrl_handler()
    assert len(fake_console) == 1
    return loop, fake_console[0]


def test_each_console_event_reaches_the_callback_of_its_own_signal(fake_console):
    """Ctrl+Break was reported as SIGTERM -- the first registered of
    SIGTERM/SIGINT/SIGBREAK -- so serve()'s _Shutdown never saw an
    interrupt and a second Ctrl+Break never forced the stop."""
    seen = []
    loop, handler = _loop_with_stop_callbacks(fake_console, seen)
    try:
        assert handler(CTRL_BREAK) == 1
        loop.run_until_complete(asyncio.sleep(0))
        assert seen == [signal.SIGBREAK]
        seen.clear()
        # Left to Python's own SIGINT handling: passed on, nothing run.
        assert handler(CTRL_C) == 0
        loop.run_until_complete(asyncio.sleep(0))
        assert seen == []
        # Without a SIGBREAK callback, Ctrl+Break is an interrupt still.
        del loop._signal_handlers[signal.SIGBREAK]
        assert handler(CTRL_BREAK) == 1
        loop.run_until_complete(asyncio.sleep(0))
        assert seen == [signal.SIGINT]
    finally:
        loop.close()
    assert fake_console == []  # close() unregistered it


@pytest.mark.parametrize("event", [CTRL_CLOSE, CTRL_LOGOFF, CTRL_SHUTDOWN])
def test_a_console_close_waits_for_the_loop_to_close(fake_console, event):
    """Windows ends the process as soon as the handler of a close, logoff
    or shutdown event returns. It returned at once, so the stop it had
    just scheduled never ran: no drain, no lifespan shutdown."""
    seen = []
    loop, handler = _loop_with_stop_callbacks(fake_console, seen, stop=True)
    outcome = {}

    def windows():
        t0 = time.monotonic()
        outcome["rc"] = handler(event)
        outcome["took"] = time.monotonic() - t0
        outcome["closed"] = loop.is_closed()

    thread = threading.Thread(target=windows)
    try:
        # The handler runs while the loop serves; the stop it schedules
        # ends run_forever(), and what follows (serve()'s drain and
        # lifespan shutdown) runs before close().
        loop.call_later(0.05, thread.start)
        loop.run_forever()
        assert seen == [signal.SIGTERM]
        loop.run_until_complete(asyncio.sleep(0.3))
        assert thread.is_alive(), "the handler let Windows end the process before close()"
    finally:
        loop.close()
    thread.join(5)
    assert outcome["rc"] == 1 and outcome["closed"], outcome
    # 0.25, not 0.3: the Windows clock ticks in ~16 ms steps.
    assert 0.25 <= outcome["took"] < 2.0, outcome


def test_a_console_close_never_waits_where_it_cannot_be_answered(fake_console):
    """No wait on the loop's own thread (it would wait for itself), and
    none once the loop is closed."""
    seen = []
    loop, handler = _loop_with_stop_callbacks(fake_console, seen)
    took = []

    def on_the_loop():
        t0 = time.monotonic()
        took.append((handler(CTRL_CLOSE), time.monotonic() - t0))

    loop.call_soon(on_the_loop)
    loop.run_until_complete(asyncio.sleep(0.01))
    assert took[0][0] == 1 and took[0][1] < 0.5, took
    loop.close()  # (which also forgets the callbacks: the event passes on)
    t0 = time.monotonic()
    handler(CTRL_CLOSE)
    assert time.monotonic() - t0 < 0.5


def test_a_console_close_with_nothing_registered_is_passed_on(fake_console):
    loop = cadeloop.new_event_loop()
    try:
        loop._install_console_ctrl_handler()
        t0 = time.monotonic()
        assert fake_console[0](CTRL_CLOSE) == 0
        assert time.monotonic() - t0 < 0.5
    finally:
        loop.close()


def test_a_loop_with_a_console_handler_stays_collectable(fake_console):
    """The handler, and the event it waits on, must not keep an unclosed
    loop alive (A19's discipline): collected, it is closed by __del__,
    which unregisters the handler."""
    seen = []
    loop, _handler = _loop_with_stop_callbacks(fake_console, seen)
    ref = weakref.ref(loop)
    del loop, _handler
    fake_console.clear()  # the fake's own reference, which Windows does not hold
    import warnings

    with warnings.catch_warnings():
        warnings.simplefilter("ignore", ResourceWarning)
        gc.collect()
    assert ref() is None


def test_a_console_handler_removed_mid_call_is_kept_until_the_call_returns(fake_console):
    """close() unregisters the handler while a close event's call into it
    is still waiting for that very close(): freeing the callback then
    would pull its machine code out from under the returning thread."""
    from cadeloop import loop as loop_module

    seen = []
    loop, handler = _loop_with_stop_callbacks(fake_console, seen, stop=True)
    registration = loop._console_ctrl_handler_ref
    before = len(loop_module._CONSOLE_CTRL_IN_USE)
    thread = threading.Thread(target=handler, args=(CTRL_CLOSE,))
    loop.call_later(0.02, thread.start)
    loop.run_forever()
    while not registration._calls:
        time.sleep(0.001)
    loop.close()
    thread.join(5)
    try:
        assert len(loop_module._CONSOLE_CTRL_IN_USE) == before + 1
    finally:
        del loop_module._CONSOLE_CTRL_IN_USE[before:]


# --------------------------------------------------------------------- #
# P4: the spawn supervisor's stop handling                               #
# --------------------------------------------------------------------- #


class _FakeProc:
    def __init__(self, drain):
        self.returncode = None
        self.drain = drain
        self.stop_at = None
        self.killed = False

    def poll(self):
        if self.returncode is None and self.stop_at is not None and time.monotonic() >= self.stop_at:
            self.returncode = 0
        return self.returncode

    def wait(self, timeout=None):
        end = None if timeout is None else time.monotonic() + timeout
        while self.poll() is None:
            if end is not None and time.monotonic() >= end:
                raise subprocess.TimeoutExpired("worker", timeout)
            time.sleep(0.005)
        return self.returncode

    def kill(self):
        self.killed = True
        self.returncode = -9


class _FakeWorker:
    def __init__(self, idx, drain):
        self.idx = idx
        self.proc = _FakeProc(drain)
        self.spawned = time.monotonic()
        self.stopped_at = None

    def alive(self):
        return self.proc.poll() is None

    def request_stop(self):
        if self.proc.stop_at is None:
            self.proc.stop_at = time.monotonic() + self.proc.drain

    def close(self):
        pass


def _fake_pool(monkeypatch, drain):
    workers = []

    def spawn(spec, config, idx, cpus):
        w = _FakeWorker(idx, drain)
        workers.append(w)
        return w

    monkeypatch.setattr(server, "_spawn_shared_worker", spawn)
    monkeypatch.setattr(server, "_send_frame", lambda *a, **k: None)
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    return workers, port


def test_spawn_supervisor_holds_a_console_close_until_its_workers_stop(fake_console, monkeypatch):
    """The spawn supervisor had no console handler: closing the console
    ended it at once, with its workers -- in process groups of their own --
    draining with nobody enforcing `grace`. Now the close stops the pool
    the way a signal does, and Windows is held off until the workers have
    stopped. The supervisor's previous signal handlers are put back."""
    monkeypatch.setattr(server, "_WIN", True)
    workers, port = _fake_pool(monkeypatch, drain=0.3)
    before = {sig: signal.getsignal(sig) for sig in server._STOP_SIGNALS}
    outcome = {}

    def windows():
        while len(fake_console) != 1 or len(workers) != 2:
            time.sleep(0.005)
        outcome["rc"] = fake_console[0](CTRL_CLOSE)
        outcome["workers_done"] = all(w.proc.returncode is not None for w in workers)
        outcome["returned"] = time.monotonic()

    thread = threading.Thread(target=windows, daemon=True)
    thread.start()
    server._serve_multi_spawn("x:app", "127.0.0.1", port, Config(workers=2, grace=5.0), 2)
    finished = time.monotonic()
    thread.join(5)
    assert outcome["rc"] == 1 and outcome["workers_done"], outcome
    assert outcome["returned"] <= finished + 0.5
    assert not any(w.proc.killed for w in workers)  # drained within grace
    assert fake_console == []  # unregistered
    assert {sig: signal.getsignal(sig) for sig in server._STOP_SIGNALS} == before


def test_spawn_supervisor_forces_the_stop_on_a_second_interrupt(monkeypatch, caplog):
    """A repeated Ctrl+C (or Ctrl+Break) stops waiting for the drain, as
    the fork supervisor's does, and says so instead of blaming grace."""
    import logging

    workers, port = _fake_pool(monkeypatch, drain=60.0)

    def interrupt():
        # On Windows os.kill(pid, SIGINT) is TerminateProcess: it would end
        # the test run. raise_signal trips the same handler there.
        if sys.platform == "win32":
            signal.raise_signal(signal.SIGINT)
        else:
            os.kill(os.getpid(), signal.SIGINT)

    def person():
        while len(workers) != 2:
            time.sleep(0.005)
        time.sleep(0.1)
        interrupt()
        while not all(w.proc.stop_at for w in workers):
            time.sleep(0.005)
        time.sleep(0.1)
        interrupt()

    thread = threading.Thread(target=person, daemon=True)
    thread.start()
    t0 = time.monotonic()
    with caplog.at_level(logging.WARNING, logger="cadeloop"):
        server._serve_multi_spawn("x:app", "127.0.0.1", port, Config(workers=2, grace=30.0), 2)
    assert time.monotonic() - t0 < 10
    assert all(w.proc.killed for w in workers)
    assert "stop was forced" in caplog.text and "exceeded grace" not in caplog.text


SPAWN_APP = """\
import os, time
async def app(scope, receive, send):
    if scope["type"] == "lifespan":
        await receive()
        with open(os.path.join(os.environ["MARKS"], f"up-{os.getpid()}"), "w"):
            pass
        await send({"type": "lifespan.startup.complete"})
        await receive()
        if os.environ.get("HANG"):
            time.sleep(60)  # a shutdown hook wedged in blocking code
        with open(os.path.join(os.environ["MARKS"], f"down-{os.getpid()}"), "w"):
            pass
        await send({"type": "lifespan.shutdown.complete"})
        return
    await receive()
    await send({"type": "http.response.start", "status": 200, "headers": []})
    await send({"type": "http.response.body", "body": b"ok"})
"""


def _start_spawn_pool(tmp_path, grace, hang=False, cli=False):
    (tmp_path / "spawnapp.py").write_text(SPAWN_APP)
    marks = tmp_path / "marks"
    marks.mkdir()
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    env = dict(os.environ, MARKS=str(marks))
    if hang:
        env["HANG"] = "1"
    env["PYTHONPATH"] = os.pathsep.join([str(tmp_path), PKG, env.get("PYTHONPATH", "")])
    if cli:
        cmd = [sys.executable, "-m", "cadeloop", "spawnapp:app", "--port", str(port),
               "--workers", "2", "--grace", str(grace)]
    else:
        driver = (
            "import logging; logging.basicConfig(level=logging.INFO)\n"
            "from cadeloop.server import _serve_multi_spawn\n"
            "from cadeloop.config import Config\n"
            f"_serve_multi_spawn('spawnapp:app', '127.0.0.1', {port}, Config(workers=2, grace={grace}), 2)\n"
        )
        cmd = [sys.executable, "-c", driver]
    kwargs = {}
    if sys.platform == "win32":
        kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
    proc = subprocess.Popen(
        cmd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, **kwargs
    )
    deadline = time.monotonic() + 20
    while len(list(marks.glob("up-*"))) < 2:
        if time.monotonic() > deadline or proc.poll() is not None:
            proc.kill()
            raise AssertionError(f"pool never came up: {proc.communicate()[0][-2000:]}")
        time.sleep(0.05)
    return proc, marks


def _pids(marks, kind):
    return {int(p.name.split("-")[1]) for p in marks.glob(f"{kind}-*")}


def _gone(pid):
    if sys.platform == "win32":
        out = subprocess.run(["tasklist", "/FI", f"PID eq {pid}"], capture_output=True, text=True).stdout
        return str(pid) not in out
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    return False


@pytest.mark.skipif(sys.platform == "win32", reason="SIGTERM is TerminateProcess on Windows")
def test_spawn_supervisor_stops_its_workers_on_sigterm(tmp_path):
    """SIGTERM was SIG_DFL in the spawn supervisor: it died at once (exit
    -15) and its workers only noticed through their control channel."""
    proc, marks = _start_spawn_pool(tmp_path, grace=10.0)
    try:
        proc.send_signal(signal.SIGTERM)
        out, _ = proc.communicate(timeout=20)
    finally:
        if proc.poll() is None:
            proc.kill()
    assert proc.returncode == 0, out[-2000:]
    assert _pids(marks, "down") == _pids(marks, "up"), out[-2000:]


@pytest.mark.skipif(sys.platform == "win32", reason="SIGTERM is TerminateProcess on Windows")
def test_spawn_supervisor_enforces_grace_after_sigterm(tmp_path):
    """A worker wedged in its shutdown hook is killed `grace` after the
    stop, by the supervisor -- which used to be dead already."""
    proc, marks = _start_spawn_pool(tmp_path, grace=1.0, hang=True)
    try:
        t0 = time.monotonic()
        proc.send_signal(signal.SIGTERM)
        out, _ = proc.communicate(timeout=20)
        took = time.monotonic() - t0
    finally:
        if proc.poll() is None:
            proc.kill()
    assert proc.returncode == 0, out[-2000:]
    assert "exceeded grace=1.0s" in out, out[-2000:]
    assert took < 10, took
    deadline = time.monotonic() + 5
    while not all(_gone(pid) for pid in _pids(marks, "up")) and time.monotonic() < deadline:
        time.sleep(0.05)
    assert all(_gone(pid) for pid in _pids(marks, "up"))


@pytest.mark.skipif(sys.platform != "win32", reason="CTRL_BREAK_EVENT is Windows'")
def test_spawn_supervisor_stops_its_workers_on_ctrl_break(tmp_path):
    """Ctrl+Break (SIG_DFL) killed the spawn supervisor outright, and its
    workers, each in a process group of its own, never saw it."""
    proc, marks = _start_spawn_pool(tmp_path, grace=10.0, cli=True)
    try:
        os.kill(proc.pid, signal.CTRL_BREAK_EVENT)
        out, _ = proc.communicate(timeout=30)
    finally:
        if proc.poll() is None:
            proc.kill()
    assert proc.returncode == 0, out[-2000:]
    assert _pids(marks, "down") == _pids(marks, "up"), out[-2000:]


SINGLE_APP = """\
import asyncio, sys
async def app(scope, receive, send):
    if scope["type"] == "lifespan":
        await receive()
        await send({"type": "lifespan.startup.complete"})
        await receive()
        print("SHUTDOWN_HOOK", flush=True)
        await asyncio.sleep(60)
        await send({"type": "lifespan.shutdown.complete"})
        return
    await receive()
    await send({"type": "http.response.start", "status": 200, "headers": []})
    await send({"type": "http.response.body", "body": b"ok"})
"""


@pytest.mark.skipif(sys.platform != "win32", reason="CTRL_BREAK_EVENT is Windows'")
def test_a_second_ctrl_break_forces_a_single_server_to_stop(tmp_path):
    """Ctrl+Break reached serve() as SIGTERM, which never escalates: a
    second one left the server waiting out a hung shutdown hook."""
    import urllib.request

    (tmp_path / "hangapp.py").write_text(SINGLE_APP)
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join([str(tmp_path), PKG, env.get("PYTHONPATH", "")])
    proc = subprocess.Popen(
        [sys.executable, "-m", "cadeloop", "hangapp:app", "--port", str(port), "--grace", "60"],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        creationflags=subprocess.CREATE_NEW_PROCESS_GROUP,
    )
    lines = []
    reader = threading.Thread(target=lambda: lines.extend(proc.stdout), daemon=True)
    reader.start()
    try:
        deadline = time.monotonic() + 15
        while True:
            try:
                urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=1).read()
                break
            except OSError:
                if time.monotonic() > deadline:
                    raise AssertionError("".join(lines)[-2000:]) from None
                time.sleep(0.1)
        os.kill(proc.pid, signal.CTRL_BREAK_EVENT)
        deadline = time.monotonic() + 15
        while not any("SHUTDOWN_HOOK" in line for line in lines):
            assert time.monotonic() < deadline, "".join(lines)[-2000:]
            time.sleep(0.05)
        os.kill(proc.pid, signal.CTRL_BREAK_EVENT)
        proc.wait(timeout=15)
    finally:
        if proc.poll() is None:
            proc.kill()
    reader.join(5)
    assert "lifespan shutdown interrupted" in "".join(lines), "".join(lines)[-2000:]


# --------------------------------------------------------------------- #
# P8(c): the fork supervisor's message for a forced stop                #
# --------------------------------------------------------------------- #


@pytest.mark.skipif(not hasattr(os, "fork"), reason="the fork supervisor's helper")
def test_a_forced_stop_is_not_reported_as_exceeding_grace(caplog):
    import logging

    child = subprocess.Popen(
        [
            sys.executable,
            "-c",
            "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); "
            "print('ready', flush=True); time.sleep(60)",
        ],
        stdout=subprocess.PIPE,
        text=True,
    )
    assert child.stdout.readline().strip() == "ready"
    r, w = os.pipe()
    os.close(w)
    children = {child.pid: (0, time.monotonic(), r)}
    with caplog.at_level(logging.WARNING, logger="cadeloop"):
        server._stop_children(children, 3.0, lambda: True)
    child.stdout.close()
    child.wait()  # reaped already: returns at once
    assert not children
    assert "stop was forced" in caplog.text and "exceeded grace" not in caplog.text


# --------------------------------------------------------------------- #
# P5: no reference cycle per failed connect or lookup                    #
# --------------------------------------------------------------------- #


def _cycles_per_call(loop, op, n=100, warm=3):
    async def main():
        for _ in range(warm):
            await op()
        gc.collect()
        gc.disable()
        try:
            for _ in range(n):
                await op()
            return gc.collect()
        finally:
            gc.enable()

    return loop.run_until_complete(main())


# Windows retries a refused loopback connect for about 2 s before it
# reports the refusal: a hundred of them outlast any test timeout.
_REFUSALS = {"n": 5, "warm": 1} if sys.platform == "win32" else {}


def _dead_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def test_a_refused_create_connection_leaves_no_cycle():
    loop = cadeloop.new_event_loop()
    port = _dead_port()

    async def refused():
        try:
            await loop.create_connection(asyncio.Protocol, "127.0.0.1", port)
        except OSError as exc:
            assert "Connect call failed" in str(exc)
        else:  # pragma: no cover
            raise AssertionError("connected to a closed port")

    try:
        assert _cycles_per_call(loop, refused, **_REFUSALS) == 0
    finally:
        loop.close()


def test_a_refused_sock_connect_leaves_no_cycle():
    loop = cadeloop.new_event_loop()
    port = _dead_port()

    async def refused():
        sock = socket.socket()
        sock.setblocking(False)
        try:
            await loop.sock_connect(sock, ("127.0.0.1", port))
        except OSError:
            pass
        else:  # pragma: no cover
            raise AssertionError("connected to a closed port")
        finally:
            sock.close()

    try:
        assert _cycles_per_call(loop, refused, **_REFUSALS) == 0
    finally:
        loop.close()


def _failing_resolver(monkeypatch, delay=0.0):
    calls = []

    def getaddrinfo(host, *args, **kwargs):
        calls.append(host)
        if delay:
            time.sleep(delay)
        raise socket.gaierror(socket.EAI_NONAME, "Name or service not known")

    monkeypatch.setattr(socket, "getaddrinfo", getaddrinfo)
    return calls


def test_a_failed_lookup_on_the_resolver_threads_leaves_no_cycle(monkeypatch):
    # (A lookup that fails before its caller awaits it never showed it.)
    _failing_resolver(monkeypatch, delay=0.001)
    loop = cadeloop.Loop(resolver_threads=2)

    async def failed():
        try:
            await loop.getaddrinfo("nothing.invalid", 80, type=socket.SOCK_STREAM)
        except socket.gaierror:
            pass
        else:  # pragma: no cover
            raise AssertionError("resolved")

    try:
        assert _cycles_per_call(loop, failed) == 0
    finally:
        loop.close()


def test_coalesced_failed_lookups_each_raise_an_error_of_their_own(monkeypatch):
    """Every caller of one coalesced lookup awaited it through shield(),
    so its one exception was raised in each in turn, each prepending its
    frames: the traceback grew a frame per caller, and each caller's copy
    of it carried all the earlier callers' frames."""
    calls = _failing_resolver(monkeypatch, delay=0.1)
    loop = cadeloop.Loop(resolver_threads=2)

    async def caller(i):
        try:
            await loop.getaddrinfo("nothing.invalid", 80, type=socket.SOCK_STREAM)
        except socket.gaierror as exc:
            return exc
        raise AssertionError("resolved")  # pragma: no cover

    async def main():
        return await asyncio.gather(*(caller(i) for i in range(5)))

    try:
        errors = loop.run_until_complete(main())
    finally:
        loop.close()
    assert len(calls) == 1  # one lookup, five callers
    assert len({id(e) for e in errors}) == 5
    lookup = cadeloop.Loop.getaddrinfo.__code__
    for i, exc in enumerate(errors):
        assert exc.args == (socket.EAI_NONAME, "Name or service not known")
        callers = [
            tb.tb_frame.f_locals.get("i")
            for tb in _walk(exc.__traceback__)
            if tb.tb_frame.f_code is caller.__code__
        ]
        assert callers == [i], f"error {i} carries the frames of callers {callers}"
        frames = [tb for tb in _walk(exc.__traceback__) if tb.tb_frame.f_code is lookup]
        assert len(frames) == 1, f"error {i} carries {len(frames)} callers' getaddrinfo frames"
    lengths = {len(list(_walk(e.__traceback__))) for e in errors}
    assert len(lengths) == 1, lengths


def _walk(tb):
    while tb is not None:
        yield tb
        tb = tb.tb_next


def test_a_cancelled_coalesced_caller_leaves_the_lookup_to_the_others(monkeypatch):
    real = socket.getaddrinfo

    def slow(host, port, *args, **kwargs):
        time.sleep(0.1)
        return real("127.0.0.1", port, *args, **kwargs)

    monkeypatch.setattr(socket, "getaddrinfo", slow)
    loop = cadeloop.Loop(resolver_threads=2)

    async def main():
        first = asyncio.ensure_future(loop.getaddrinfo("x.invalid", 80, type=socket.SOCK_STREAM))
        second = asyncio.ensure_future(loop.getaddrinfo("x.invalid", 80, type=socket.SOCK_STREAM))
        await asyncio.sleep(0.01)
        first.cancel()
        result = await second
        assert first.cancelled()
        return result

    try:
        result = loop.run_until_complete(main())
    finally:
        loop.close()
    assert result and result[0][4][0] == "127.0.0.1"


# --------------------------------------------------------------------- #
# P6/P7: refreeze, and the collector's threshold                         #
# --------------------------------------------------------------------- #


def test_refreeze_does_not_freeze_young_cyclic_garbage():
    """The refreeze runs as a loop callback after the full collection that
    asked for it, and froze whatever the young generations held by then
    -- reference cycles already dead among it, for good."""
    from cadeloop.server import _GcWatch

    if gc.get_freeze_count() > OWN_FROZEN:
        pytest.skip("test needs a clean permanent generation")

    class Garbage:
        def __init__(self):
            self.me = self

    loop = cadeloop.new_event_loop()
    watch = _GcWatch(loop, refreeze=True)
    watch.SLOW = 0.0  # every full collection counts as slow here
    try:
        gc.collect(2)  # asks for a refreeze, on the loop's thread
        dead = Garbage()
        ref = weakref.ref(dead)
        del dead  # garbage before the refreeze runs
        loop.run_until_complete(asyncio.sleep(0))
        assert watch.refreezes == 1
        gc.collect()
        assert ref() is None, "a dead cycle was frozen"
    finally:
        watch.close()
        gc.unfreeze()
        loop.close()


def test_gc_threshold_is_validated():
    assert Config().gc_threshold is None
    assert Config(gc_threshold=10_000).gc_threshold == 10_000
    for bad in (0, -1, 2**31):
        with pytest.raises(ValueError, match="gc_threshold"):
            Config(gc_threshold=bad)
    for bad in (1.5, "10000", True):
        with pytest.raises(TypeError, match="gc_threshold"):
            Config(gc_threshold=bad)


def test_gc_threshold_from_the_environment_and_the_command_line(monkeypatch):
    from cadeloop import __main__ as cli

    monkeypatch.setenv("CADELOOP_GC_THRESHOLD", "5000")
    assert Config.from_env().gc_threshold == 5000
    seen = {}
    monkeypatch.setattr(cli, "load_app", lambda spec: None)
    monkeypatch.setattr(cli, "serve", lambda *a, **kw: seen.update(kw))
    cli.main(["m:app", "--gc-threshold", "20000"])
    assert seen["gc_threshold"] == 20000
    seen.clear()
    cli.main(["m:app"])
    assert "gc_threshold" not in seen


@pytest.mark.parametrize("gc_mode", ["freeze", "default"])
def test_gc_threshold_applies_while_serving_and_is_put_back(gc_mode):
    from cadeloop.server import _serve_single

    if gc.get_freeze_count() > OWN_FROZEN:
        pytest.skip("test needs a clean permanent generation")
    before = gc.get_threshold()
    inside = {}

    async def app(scope, receive, send):
        if scope["type"] != "lifespan":
            return  # pragma: no cover
        await receive()
        await send({"type": "lifespan.startup.complete"})
        lp = asyncio.get_running_loop()

        def sample():
            inside["threshold"] = gc.get_threshold()
            inside["stats"] = lp._gc_watch.snapshot()

        lp.call_later(0.1, sample)
        lp.call_later(0.2, lp.stop)
        await receive()
        await send({"type": "lifespan.shutdown.complete"})

    _serve_single(app, "127.0.0.1", 0, Config(grace=0.0, gc_mode=gc_mode, gc_threshold=12_345))
    assert inside["threshold"] == (12_345, *before[1:])
    assert inside["stats"]["thresholds"] == [12_345, *before[1:]]
    assert gc.get_threshold() == before


# --------------------------------------------------------------------- #
# P8: asyncio parity                                                      #
# --------------------------------------------------------------------- #


def test_run_in_executor_checks_for_coroutines_in_debug_mode_only():
    async def coro_fn():  # pragma: no cover - never awaited
        pass

    for factory in (asyncio.SelectorEventLoop, cadeloop.new_event_loop):
        loop = factory()
        try:
            fut = loop.run_in_executor(None, coro_fn)
            coro = loop.run_until_complete(fut)
            assert asyncio.iscoroutine(coro)
            coro.close()
            loop.set_debug(True)
            with pytest.raises(TypeError, match="coroutines cannot be used with run_in_executor"):
                loop.run_in_executor(None, coro_fn)
            with pytest.raises(TypeError, match="callable object"):
                loop.run_in_executor(None, 42)
        finally:
            loop.set_debug(False)
            loop.close()


def test_thread_id_names_the_running_thread():
    loop = cadeloop.new_event_loop()
    try:
        assert loop._thread_id is None

        async def main():
            return loop._thread_id

        assert loop.run_until_complete(main()) == threading.get_ident()
        assert loop._thread_id is None
        with pytest.raises(AttributeError):
            loop._thread_id = 1

        seen = []
        other = threading.Thread(target=lambda: seen.append(loop.run_until_complete(main())))
        other.start()
        other.join(10)
        assert seen == [other.ident]
    finally:
        loop.close()


def test_loop_module_has_no_milestone_stubs():
    from cadeloop import loop as loop_module

    assert not hasattr(loop_module, "_not_yet")
    assert not hasattr(loop_module, "_MILESTONES")
    assert "NotImplementedError" not in textwrap.dedent(loop_module.__doc__)
