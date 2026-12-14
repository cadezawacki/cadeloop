"""Regressions for the v1.1.9 audit: handles, native TLS, the context fast
path, slow-callback reporting and AF_UNIX names."""

import asyncio
import contextvars
import gc
import logging
import math
import os
import socket
import ssl
import subprocess
import sys
import textwrap
import time
import weakref

import cadeloop
import pytest

LOOPS = [
    pytest.param(asyncio.new_event_loop, id="asyncio"),
    pytest.param(cadeloop.new_event_loop, id="cadeloop"),
]

_var = contextvars.ContextVar("v119_var", default="unset")


# --- a callback that cancels its own handle and then raises ---------------


def test_self_cancelled_failing_callback_frees_what_its_context_held():
    """On 3.12+ a failed callback's scratch context is kept on its handle
    for the report. One that had cancelled its own handle first (a common
    cleanup shape) kept it for good: the release that should have dropped
    it found the handle released already, and handles are not GC-tracked,
    so object -> handle -> context -> variable -> object leaked."""
    loop = cadeloop.new_event_loop()
    loop.set_exception_handler(lambda lp, ctx: None)

    class Conn:
        def on_timeout(self):
            self.h.cancel()
            raise ValueError("timeout handling failed")

    def setup():
        c = Conn()
        _var.set(c)
        c.h = loop.call_soon(c.on_timeout)
        _var.set(None)
        return weakref.ref(c)

    try:
        ref = contextvars.Context().run(setup)
        loop.call_soon(loop.call_soon, loop.stop)
        loop.run_forever()
        gc.collect()
        assert ref() is None, "the object stayed reachable through the handle's context"
    finally:
        loop.close()


@pytest.mark.skipif(sys.version_info < (3, 12), reason="3.12 runs the handler in the handle's context")
@pytest.mark.parametrize("make_loop", LOOPS)
def test_self_cancelled_failure_is_reported_in_the_context_it_ran_in(make_loop):
    """asyncio's cancel() keeps `_context`, so the exception handler runs in
    the context the callback ran in, with what it had set -- also when the
    callback cancelled its own handle before raising."""
    loop = make_loop()
    seen = []
    loop.set_exception_handler(lambda lp, ctx: seen.append(_var.get()))

    class Conn:
        def cb(self):
            _var.set("set in the callback")
            self.h.cancel()
            raise ValueError

    def plain():
        _var.set("plain")
        raise ValueError

    try:
        token = _var.set("outer")
        c = Conn()
        c.h = loop.call_soon(c.cb)
        loop.call_soon(plain)
        _var.reset(token)
        loop.call_soon(loop.stop)
        loop.run_forever()
    finally:
        loop.close()
    assert seen == ["set in the callback", "plain"]


# --- no Python inside the handle's cell -------------------------------------


def test_args_survive_a_collection_that_cancels_the_handle():
    """`Handle._args` built its tuple while borrowing the handle's arguments
    inside the handle's cell. On 3.11 that allocation can run a collection,
    and a finalizer that cancels the handle released the arguments before
    they were referenced by the tuple: a use-after-free. Run in a child: the
    failure mode is a crash or garbage, not an exception. (3.12+ collect
    only at eval-breaker checks, so there this passes either way.)"""
    code = textwrap.dedent(
        """
        import gc, sys
        import cadeloop
        loop = cadeloop.new_event_loop()
        for _ in range(200):
            h = loop.call_soon(print, ["only", "the", "handle"] * 50, "second" * 20)

            class Bomb:
                def __del__(self):
                    h.cancel()

            gc.collect()
            gc.disable()
            b = Bomb()
            b.cycle = b
            del b
            gc.set_threshold(1)
            gc.enable()
            args = h._args
            gc.set_threshold(700)
            assert h.cancelled(), "the collection did not run inside _args"
            assert args[0] == ["only", "the", "handle"] * 50, args
            assert args[1] == "second" * 20, args
        loop.close()
        print("ok")
        """
    )
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(p for p in sys.path if p)
    r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=60, env=env)
    if sys.version_info >= (3, 12) and "did not run inside _args" in r.stderr:
        pytest.skip("this interpreter does not collect on allocation")
    assert r.returncode == 0 and r.stdout.strip() == "ok", (r.returncode, r.stdout, r.stderr)


# --- native TLS and BufferedProtocol ----------------------------------------


trustme = pytest.importorskip("trustme")


@pytest.fixture(scope="module")
def tls_pair():
    ca = trustme.CA()
    cert = ca.issue_cert("localhost")
    server = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    cert.configure_cert(server)
    client = ssl.create_default_context()
    ca.configure_trust(client)
    return server, client


def test_buffered_protocol_may_resize_its_buffer_in_buffer_updated_over_tls(tls_pair):
    """Native TLS read into get_buffer()'s bytearray through a memoryview it
    still held while calling buffer_updated(), so a protocol that trimmed
    its bytearray there got BufferError ("Existing exports") and a
    force-closed connection after the first record. (asyncio's sslproto
    takes the resize too, but on 3.11-3.13 reads every record after the
    first into a copy of a bytearray -- see tls.rs -- so its bytes are not
    the ones sent; cadeloop's are checked here.)"""
    server_ctx, client_ctx = tls_pair
    total = 100_000
    errors = []

    class Trimming(asyncio.BufferedProtocol):
        def __init__(self, done):
            self.buf = bytearray()
            self.got = bytearray()
            self.done = done

        def get_buffer(self, n):
            self.buf = bytearray(max(n, 65536))
            return self.buf

        def buffer_updated(self, n):
            self.got += self.buf[:n]
            del self.buf[n:]  # trim the buffer handed out
            if len(self.got) >= total and not self.done.done():
                self.done.set_result(None)

        def connection_lost(self, exc):
            if not self.done.done():
                self.done.set_result(exc)

    async def main():
        loop = asyncio.get_running_loop()
        loop.set_exception_handler(lambda lp, ctx: errors.append(ctx))

        async def handle(r, w):
            w.write(b"y" * total)
            await w.drain()
            await r.read()
            w.close()

        srv = await asyncio.start_server(handle, "127.0.0.1", 0, ssl=server_ctx)
        port = srv.sockets[0].getsockname()[1]
        done = loop.create_future()
        tr, proto = await loop.create_connection(
            lambda: Trimming(done), "127.0.0.1", port, ssl=client_ctx, server_hostname="localhost"
        )
        try:
            assert await asyncio.wait_for(done, 10) is None
            assert bytes(proto.got) == b"y" * total
        finally:
            tr.close()
            srv.close()
            await srv.wait_closed()

    # native_tls=True whatever CADELOOP_NATIVE_TLS says: with sslproto the
    # bytes are wrong for the reason above, and this is the native path's
    # test.
    loop = cadeloop.Loop(native_tls=True)
    try:
        loop.run_until_complete(main())
    finally:
        loop.close()
    assert not [e for e in errors if isinstance(e.get("exception"), BufferError)], errors


# --- slow_callback_duration ---------------------------------------------------


def _slow_reports(value, caplog):
    """How many callbacks a debug-mode loop reports as slow with
    `slow_callback_duration = value`, out of three quick ones."""
    lp = cadeloop.new_event_loop()
    lp.set_debug(True)
    caplog.clear()
    caplog.set_level(logging.WARNING, logger="cadeloop")
    try:
        lp.slow_callback_duration = value
        assert lp.slow_callback_duration is value
        for _ in range(3):
            lp.call_soon(int)
        lp.call_soon(lp.stop)
        lp.run_forever()
    finally:
        lp.close()
    return sum("took" in r.getMessage() for r in caplog.records)


def test_slow_callback_duration_zero_reports_every_callback(caplog):
    """asyncio keeps slow_callback_duration as a plain attribute and reports
    `dt >= duration`: 0 (or less) reports every callback. cadeloop refused 0
    with ValueError and compared with `>`."""
    assert _slow_reports(0, caplog) >= 4  # the three, and the stop
    assert _slow_reports(-1.5, caplog) >= 4
    assert _slow_reports(0.0, caplog) >= 4


def test_slow_callback_duration_nan_and_inf_report_nothing(caplog):
    # `dt >= nan` and `dt >= inf` are never true in asyncio either.
    assert _slow_reports(math.nan, caplog) == 0
    assert _slow_reports(math.inf, caplog) == 0
    assert _slow_reports(10**30, caplog) == 0


def test_slow_callback_duration_refuses_what_is_not_a_number():
    # asyncio takes a str and then fails the comparison inside run_forever
    # (debug mode); refusing it up front is the sane end of that.
    lp = cadeloop.new_event_loop()
    try:
        with pytest.raises(TypeError):
            lp.slow_callback_duration = "0.1"
        assert lp.slow_callback_duration == 0.1  # unchanged
    finally:
        lp.close()


# --- the context fast path ------------------------------------------------------


@pytest.mark.skipif(
    sys.implementation.name != "cpython" or sys.version_info >= (3, 14),
    reason="the private layouts are described for CPython 3.11-3.13",
)
def test_context_fast_paths_are_live_on_every_supported_cpython():
    """Scheduling without an explicit context reads the current context in
    place through `PyThreadState.context`, under an import-time check of the
    struct's layout. Only 3.11's layout was described, so 3.12 and 3.13
    failed the check and copied the context on every call_soon (ADR-31's
    cost) without anything showing it."""
    assert cadeloop._core._CTXSNAP_PATHS == (True, True)


def test_snapshot_callbacks_still_see_the_scheduling_context():
    # The fast path's job: each callback sees the variables current when it
    # was scheduled, and what one sets stays its own.
    loop = cadeloop.new_event_loop()
    seen = []

    def cb(expected):
        seen.append((_var.get(), expected))
        _var.set("mutated")

    try:
        for value in ("a", "a", "b", "unset"):
            if value == "unset":
                contextvars.Context().run(loop.call_soon, cb, value)
            else:
                token = _var.set(value)
                loop.call_soon(cb, value)
                _var.reset(token)
        loop.call_soon(loop.stop)
        loop.run_forever()
    finally:
        loop.close()
    assert seen == [("a", "a"), ("a", "a"), ("b", "b"), ("unset", "unset")]


# --- AF_UNIX abstract names ------------------------------------------------------


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="Linux abstract namespace")
@pytest.mark.parametrize("make_loop", LOOPS)
def test_abstract_unix_names_keep_their_trailing_nuls(make_loop):
    """Every byte of an abstract name up to the address length is part of
    it; cadeloop trimmed trailing NULs, reporting another socket's name."""
    name = b"\0cadeloop-v119-%d\0\0" % os.getpid()
    client_name = b"\0cadeloop-v119-cli-%d\0" % os.getpid()
    got = {}

    class P(asyncio.Protocol):
        def connection_made(self, tr):
            got["srv_sockname"] = tr.get_extra_info("sockname")
            got["srv_peername"] = tr.get_extra_info("peername")

    async def main():
        loop = asyncio.get_running_loop()
        srv = await loop.create_unix_server(P, name.decode("latin1"))
        c = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        c.bind(client_name)
        c.setblocking(False)
        await loop.sock_connect(c, name)
        tr, _ = await loop.create_unix_connection(asyncio.Protocol, sock=c)
        got["cli_sockname"] = tr.get_extra_info("sockname")
        got["cli_peername"] = tr.get_extra_info("peername")
        deadline = time.monotonic() + 5
        while "srv_peername" not in got and time.monotonic() < deadline:
            await asyncio.sleep(0.01)
        tr.close()
        srv.close()
        await srv.wait_closed()

    loop = make_loop()
    try:
        loop.run_until_complete(main())
    finally:
        loop.close()
    assert got == {
        "srv_sockname": name,
        "srv_peername": client_name,
        "cli_sockname": client_name,
        "cli_peername": name,
    }
