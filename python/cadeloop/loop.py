"""L3 facade: the ``asyncio.AbstractEventLoop`` subclass (R-013, R-050).

The scheduling hot paths (call_soon / timers / run_forever / time /
call_soon_threadsafe) are implemented natively in ``cadeloop._core`` and
bound directly onto the instance in ``__init__``, so calls bypass Python-level
wrapper frames entirely. This module supplies the rest of the surface:
futures/tasks integration, executors, DNS (R-055), exception-handler
machinery, signals and console control events, sendfile, pipes and
subprocesses, and asyncgen shutdown. The socket and transport surface is
``TcpSurface`` (tcp.py).
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextvars
import errno
import functools
import io
import math
import numbers
import os
import signal as signal_module
import socket
import stat
import subprocess
import sys
import threading
import time
import traceback
import warnings
import weakref
from asyncio import base_events, constants, events, format_helpers, futures, tasks, timeouts

# asyncio's own logger, as uvloop uses it too: "Task exception was never
# retrieved", exception-handler output and slow-callback warnings are
# routed, filtered and silenced through logging.getLogger("asyncio") by
# applications and test harnesses alike.
from asyncio.log import logger
from collections import OrderedDict

from . import _core
from .tcp import _PY312, _PY313, TcpSurface, _DatagramTransport, _fileno, _seekable


def _exception_of_its_own(exc):
    """A copy of ``exc`` to raise in one of several tasks that all waited
    for the same thing: same type, same arguments, the traceback of where
    it was first raised. The original, when its type cannot be copied."""
    import copy

    try:
        own = copy.copy(exc)
    except Exception:
        return exc
    if type(own) is not type(exc):
        return exc
    return own.with_traceback(exc.__traceback__)

__all__ = ["Loop"]


def _native_tls_from_env() -> bool:
    """CADELOOP_NATIVE_TLS: unset or empty means on; 0/false/no/off, off."""
    asked = os.environ.get("CADELOOP_NATIVE_TLS", "").strip().lower()
    return asked not in ("0", "false", "no", "off")


async def _write_buffer_at_most(transport, limit):
    """Wait until ``transport`` has at most ``limit`` bytes queued.

    Polled, as there is no event for "the queue fell below N" to wait on.
    The first wait is one pass of the loop: writes are corked until the
    tick's flush phase, so what a handler wrote just before sendfile()
    has usually left by the next pass, and a first wait of 1 ms made every
    write-then-sendfile response at least 1.2 ms (twenty times asyncio's)
    for bytes that were already gone. After that the poll backs off, 1 ms
    doubling to 20 ms: a 1 ms poll was a thousand wakeups a second for
    every transfer to a slow reader, and a zero-delay one would spin. The
    doubling never sleeps past twice the time the queue took to drain to
    the limit, and the ``limit`` bytes still queued cover that for the 16
    KiB blocks the fallback writes, so the connection is not left idle.
    """
    delay = 0.0
    while transport.get_write_buffer_size() > limit:
        if transport.is_closing():
            raise ConnectionResetError("transport closed while sending file")
        await tasks.sleep(delay)
        delay = min(max(delay * 2, 0.001), 0.02)

_DNS_CACHE_MAX = 1024

# Console control events (wincon.h).
_CTRL_C_EVENT = 0
_CTRL_BREAK_EVENT = 1
_CTRL_CLOSE_EVENT = 2
_CTRL_LOGOFF_EVENT = 5
_CTRL_SHUTDOWN_EVENT = 6

# The events after which Windows ends the process as soon as the handler
# returns, and how long a handler may hold that off: Windows waits 5
# seconds for a handler of CTRL_CLOSE_EVENT and 20 for CTRL_LOGOFF_EVENT
# or CTRL_SHUTDOWN_EVENT before it ends the process regardless (the
# HandlerRoutine documentation). A little less, so it is the handler that
# lets go, not the system that gives up on it.
_CTRL_END_WAIT = {_CTRL_CLOSE_EVENT: 4.5, _CTRL_LOGOFF_EVENT: 19.0, _CTRL_SHUTDOWN_EVENT: 19.0}


def _ctrl_event_signals(ctrl_type):
    """The stop signals a console control event stands for, in the order
    a registered handler is looked for: Ctrl+Break is SIGBREAK first, as
    Ctrl+C is SIGINT, so the handler a server registers for each sees
    which one the person pressed -- and a second Ctrl+Break escalates
    the way a second Ctrl+C does. An event that ends the process is a
    SIGTERM. None for CTRL_C_EVENT: Python's own SIGINT machinery (the C
    runtime's console handler, then the signal module) delivers it.

    Read at the call, not at import: SIGBREAK exists on Windows only."""
    sigbreak = getattr(signal_module, "SIGBREAK", None)
    if ctrl_type == _CTRL_BREAK_EVENT:
        order = (sigbreak, signal_module.SIGINT, signal_module.SIGTERM)
    elif ctrl_type in _CTRL_END_WAIT:
        order = (signal_module.SIGTERM, signal_module.SIGINT, sigbreak)
    else:
        return None
    return tuple(s for s in order if s is not None)


# Callbacks that were unregistered while a call into them was still in
# progress (see _ConsoleCtrlHandler.remove), kept for the rest of the
# process.
_CONSOLE_CTRL_IN_USE = []


class _ConsoleCtrlHandler:
    """One SetConsoleCtrlHandler registration (win32), of ``fn(ctrl_type)
    -> int``: nonzero when it handled the event, 0 to pass it on to the
    next handler (the C runtime's, which turns Ctrl+C and Ctrl+Break into
    signals; last, Windows' default, which ends the process).

    Windows calls it on a thread it starts for each event, never on a
    thread of the process's own."""

    __slots__ = ("_ref", "_calls")

    def __init__(self, fn):
        import ctypes

        routine = ctypes.WINFUNCTYPE(ctypes.c_int, ctypes.c_uint)
        calls = self._calls = []

        def call(ctrl_type):
            calls.append(None)  # (list operations are atomic: no lock)
            try:
                return fn(ctrl_type)
            finally:
                calls.pop()

        self._ref = routine(call)
        kernel32 = ctypes.windll.kernel32
        kernel32.SetConsoleCtrlHandler.argtypes = [routine, ctypes.c_int]
        kernel32.SetConsoleCtrlHandler.restype = ctypes.c_int
        if not kernel32.SetConsoleCtrlHandler(self._ref, 1):
            self._ref = None
            raise OSError("SetConsoleCtrlHandler registration failed")

    def remove(self):
        ref, self._ref = self._ref, None
        if ref is None:
            return
        try:
            import ctypes

            ctypes.windll.kernel32.SetConsoleCtrlHandler(ref, 0)
        except (AttributeError, OSError):
            pass  # not Windows, or the console is already gone
        if self._calls:
            # A call is still running -- one holding Windows' termination
            # of the process until the loop closes, typically, which is
            # what is removing it. Freed now, the callback's machine code
            # would be gone under that thread when it returned into it:
            # a crash, instead of the clean end it was waiting to allow.
            # Kept for the rest of the process instead -- which, after the
            # events a call waits through, Windows ends once it returns.
            _CONSOLE_CTRL_IN_USE.append(ref)


# asyncio's own, not a copy of it: anyio recognizes the task
# run_until_complete() drives -- its "root task", which it pools the
# worker threads behind to_thread.run_sync under -- by this very function
# (uvloop's by module name). With an identical copy, no task was ever the
# root, and every task that offloaded work started a worker thread of its
# own and stopped it again when it finished.
_run_until_complete_cb = base_events._run_until_complete_cb


class Loop(TcpSurface, asyncio.AbstractEventLoop):
    """A cadeloop event loop (portable dev backend off-Windows; IOCP/RIO on
    Windows). Drop-in compatible with ``asyncio.run()`` and stdlib tasks."""

    def __init__(
        self,
        *,
        backend: str | None = None,
        spin_us: int = 20,
        high_water: int = 64 * 1024,
        low_water: int = 16 * 1024,
        accept_pool: int = 64,
        rio_cq_size: int = 65536,
        rio_rq_recv: int = 32,
        rio_rq_send: int = 32,
        dns_cache: bool = False,
        dns_cache_ttl: float = 5.0,
        resolver_threads: int = 0,
        tfo: bool = False,
        loopback_fast_path: bool = True,
        adaptive_spin: bool = True,
        native_tls: bool | None = None,
    ):
        # Checked before anything is built: there is no half-made loop to
        # take apart when it is wrong.
        if isinstance(resolver_threads, bool) or not isinstance(resolver_threads, int):
            raise TypeError(f"resolver_threads must be an int, got {resolver_threads!r}")
        if resolver_threads < 0:
            raise ValueError("resolver_threads must be >= 0")
        # What Config checks for serve(), checked for a loop built directly
        # as well. Inverted watermarks were accepted and reported back as
        # such, and resume_writing() then came while the buffer was still
        # above the high mark. A NaN TTL made a cache that never hits, an
        # infinite one a cache that never forgets.
        if (
            isinstance(low_water, int)
            and isinstance(high_water, int)
            and low_water > high_water
        ):
            raise ValueError("low_water must be <= high_water")
        if isinstance(dns_cache_ttl, bool) or not isinstance(dns_cache_ttl, numbers.Real):
            raise TypeError(f"dns_cache_ttl must be a number, got {type(dns_cache_ttl).__name__}")
        if not math.isfinite(dns_cache_ttl) or dns_cache_ttl < 0:
            raise ValueError(f"dns_cache_ttl must be a finite number >= 0, got {dns_cache_ttl!r}")
        # Backend resolution: explicit arg > CADELOOP_BACKEND env (lets the
        # whole test/bench suite run against a chosen backend, e.g. "rio"
        # on Windows) > "auto".
        if backend is None:
            backend = os.environ.get("CADELOOP_BACKEND", "auto")
        if backend == "rio":
            # R-020: 'auto' never selects RIO -- it has not worked on any
            # Windows machine it was run on, for reasons inside Windows,
            # and work on it has stopped (docs/roadmap.md M3). An explicit
            # request gets a loud, dismissible warning rather than a
            # silent footgun.
            # cadeloop.Config/serve() additionally require
            # CADELOOP_ALLOW_EXPERIMENTAL_RIO=1 for this exact reason; this
            # low-level constructor stays unblocked for RIO diagnosis
            # (tools/windows/rio_smoke.py, rio_bisect.py).
            warnings.warn(
                "cadeloop: backend='rio' is experimental and unvalidated on "
                "real Windows hardware — every machine tested so far has hit "
                "either an OS-level RIO initialization failure or a data-path "
                "stall. 'auto' stays on the hardware-validated IOCP backend.",
                RuntimeWarning,
                stacklevel=2,
            )
        core = _core.CoreLoop(
            backend=backend,
            spin_us=spin_us,
            high_water=high_water,
            low_water=low_water,
            rio_cq_size=rio_cq_size,
            rio_rq_recv=rio_rq_recv,
            rio_rq_send=rio_rq_send,
            tfo=tfo,
            loopback_fast_path=loopback_fast_path,
            adaptive_spin=adaptive_spin,
        )
        self._core = core
        # R-059: TLS for create_connection/create_server/start_tls driven
        # by the Rust port of asyncio.sslproto (cadeloop._core.SSLProtocol)
        # rather than the standard library's (ADR-38): the explicit
        # argument, else the CADELOOP_NATIVE_TLS environment variable, else
        # on. `native_tls=False` or CADELOOP_NATIVE_TLS=0 selects sslproto.
        if native_tls is None:
            native_tls = _native_tls_from_env()
        self._native_tls = bool(native_tls)
        self._accept_pool = accept_pool  # R-032
        self._signal_handlers = {}
        self._signal_wakeup_pair = None  # R-052, made on first main-thread run
        self._console_ctrl_handler_ref = None  # R-052: keeps the ctypes callback alive
        # Set by close(): what a console close/logoff/shutdown handler waits
        # for before it lets Windows end the process. Made with the handler
        # (_install_console_ctrl_handler), so a loop that never installs one
        # never pays for it.
        self._console_ctrl_closed = None
        self._running_thread = None  # the thread inside run_forever(), if any
        core.set_error_hook(self._on_callback_error)
        core.set_net_error_hook(self._on_net_error)
        core.set_slow_callback_hook(self._on_slow_callback)
        # asyncio's own knob, and a real attribute rather than a stub: the
        # native dispatcher had 100ms baked in, so tuning this silently did
        # nothing and merely READING it raised AttributeError. A property
        # keeps the two sides from drifting apart again.
        self._slow_callback_duration = 0.1

        # R-050: native fast paths bound straight onto the instance —
        # attribute lookup finds the bound native method, no Python frame.
        # The scheduling four are raw METH_FASTCALL builtins (no generic
        # argument parsing, no per-call *args tuple); asyncio's C Task and
        # Future look `call_soon` up here on every step and done-callback.
        # Not where a subclass overrides one: the instance attribute would
        # shadow the override, which then silently never ran (see the
        # class-level forms below).
        fast = core.fast_methods()
        (
            self._fast_call_soon,
            self._fast_call_soon_threadsafe,
            self._fast_call_later,
            self._fast_call_at,
        ) = fast
        natives = {
            "call_soon": fast[0],
            "call_soon_threadsafe": fast[1],
            "call_later": fast[2],
            "call_at": fast[3],
            "time": core.time,
            "stop": core.stop,
            "is_running": core.is_running,
            "is_closed": core.is_closed,
            "get_debug": core.get_debug,
        }
        cls = type(self)
        overridden = {n for n in natives if getattr(cls, n) is not getattr(Loop, n)}
        if overridden & {"time", "call_at"}:
            # asyncio's call_later is call_at(time() + delay): an override
            # of either must be honored by it too.
            overridden.add("call_later")
        for name, native in natives.items():
            if name not in overridden:
                setattr(self, name, native)

        self._task_factory = None
        core.set_owner(self)
        self._rebind_task_fastpath()
        self._exception_handler = None
        self._default_executor = None
        self._executor_shutdown_called = False
        self._dns_cache: OrderedDict = OrderedDict()
        # R-055: off by default (matches the AbstractEventLoop contract —
        # real asyncio.getaddrinfo never caches). cadeloop.Config/serve()
        # default this on (documented: RFC TTLs ignored) since a short
        # server-side cache is a deliberate, reasonable tradeoff there;
        # direct Loop() construction gets stdlib-faithful behavior unless
        # asked for otherwise.
        self._dns_cache_enabled = dns_cache
        self._dns_cache_ttl = dns_cache_ttl
        # ADR-44. 0: lookups run in the default executor, as asyncio's do.
        # N: on up to N threads of their own, one lookup per name at a time.
        self._resolver_threads = resolver_threads
        self._resolver = None  # the pool, made by the first lookup
        self._dns_inflight: dict = {}
        self._dns_lookups = 0
        self._dns_coalesced = 0
        self._dns_cache_hits = 0
        self._asyncgens = weakref.WeakSet()
        self._asyncgens_shutdown_called = False
        self._coroutine_origin_tracking_enabled = False
        self._coroutine_origin_tracking_saved_depth = 0

        # R-142: honor PYTHONASYNCIODEBUG / -X dev.
        core.set_debug(
            sys.flags.dev_mode or bool(os.environ.get("PYTHONASYNCIODEBUG"))
        )

    # ------------------------------------------------------------------ #
    # lifecycle                                                          #
    # ------------------------------------------------------------------ #

    def _check_running(self):
        """The two running-loop refusals, in one place.

        run_until_complete needs them BEFORE it creates a Task, and
        run_forever needs them at entry; duplicating the pair is how the
        two come to disagree.
        """
        if self.is_running():
            raise RuntimeError("This event loop is already running")
        if events._get_running_loop() is not None:
            raise RuntimeError(
                "Cannot run the event loop while another loop is running"
            )

    def run_forever(self):
        self._check_closed()
        self._check_running()
        old_agen_hooks = sys.get_asyncgen_hooks()
        # Everything installed below is undone by the `finally`, including
        # when installing a later piece fails: a signal wakeup that could
        # not be set up left this loop as the thread's running loop, and
        # every loop run on the thread after it refused to start.
        wakeup = None
        try:
            self._set_coroutine_origin_tracking(self.get_debug())
            sys.set_asyncgen_hooks(
                firstiter=self._asyncgen_firstiter_hook,
                finalizer=self._asyncgen_finalizer_hook,
            )
            self._running_thread = threading.get_ident()
            events._set_running_loop(self)
            wakeup = self._install_signal_wakeup()
            self._core.run_forever()
        finally:
            self._remove_signal_wakeup(wakeup)
            events._set_running_loop(None)
            self._running_thread = None
            sys.set_asyncgen_hooks(*old_agen_hooks)
            self._set_coroutine_origin_tracking(False)

    @property
    def _thread_id(self):
        """asyncio's private attribute, which libraries read to tell
        whether they are on the loop's thread: the identifier
        (threading.get_ident()) of the thread running the loop, None while
        it is not running. Read-only; it is the loop's to keep."""
        return self._running_thread

    def _set_coroutine_origin_tracking(self, enabled):
        """R-142: sys.set_coroutine_origin_tracking_depth ports directly
        from base_events._set_coroutine_origin_tracking — debug mode
        previously only flipped the core loop's own debug flag, missing
        the richer "Object created at (most recent call last)"
        coroutine-origin tracebacks real asyncio's debug mode adds."""
        if bool(enabled) == bool(self._coroutine_origin_tracking_enabled):
            return
        if enabled:
            self._coroutine_origin_tracking_saved_depth = sys.get_coroutine_origin_tracking_depth()
            sys.set_coroutine_origin_tracking_depth(10)  # asyncio.constants.DEBUG_STACK_DEPTH
        else:
            sys.set_coroutine_origin_tracking_depth(self._coroutine_origin_tracking_saved_depth)
        self._coroutine_origin_tracking_enabled = enabled

    def _install_signal_wakeup(self):
        """R-052: CPython's C-level signal handler writes one byte to the
        wakeup fd; watching the read end makes a parked kernel poll return
        immediately, so CTRL+C interrupts an idle loop at once. This is
        the proactor CTRL+C fix on Windows, and on POSIX it also closes
        the race of a signal landing between the tick's signal check and
        the park. Main thread only (set_wakeup_fd's own rule).

        The socket pair and its watch are made once per loop and kept until
        close(): only the set_wakeup_fd swap is per run. Building and
        tearing them down on every run_forever() -- a socketpair, two
        fcntls, an epoll_ctl pair and two closes -- made
        run_until_complete() over twice as slow as asyncio's."""
        if threading.current_thread() is not threading.main_thread():
            return None
        pair = self._signal_wakeup_pair
        if pair is None:
            pair = self._signal_wakeup_pair = self._make_signal_wakeup_pair()
            if pair is None:
                return None
        try:
            old_fd = signal_module.set_wakeup_fd(pair[1].fileno(), warn_on_full_buffer=False)
        except (ValueError, OSError):
            return None
        return (old_fd,)

    def _make_signal_wakeup_pair(self):
        try:
            rsock, csock = socket.socketpair()
            rsock.setblocking(False)
            csock.setblocking(False)
        except OSError:
            return None

        def drain():
            try:
                while rsock.recv(4096):
                    pass
            except (BlockingIOError, InterruptedError, OSError):
                pass

        try:
            self._core.add_reader(rsock.fileno(), drain)
        except OSError:
            rsock.close()
            csock.close()
            return None
        # The wake pipe's watch is infrastructure, not I/O interest:
        # without this, its permanent registration would keep the poll
        # elision (pure-scheduling fast path) from ever engaging.
        self._core.set_signal_wakeup_fd(rsock.fileno())
        return (rsock, csock)

    def _remove_signal_wakeup(self, wakeup):
        if wakeup is None:
            return
        try:
            signal_module.set_wakeup_fd(wakeup[0])
        except (ValueError, OSError):
            pass

    def _close_signal_wakeup_pair(self):
        pair, self._signal_wakeup_pair = self._signal_wakeup_pair, None
        if pair is None:
            return
        rsock, csock = pair
        self._core.set_signal_wakeup_fd(None)
        try:
            self._core.remove_reader(rsock.fileno())
        except OSError:
            pass
        rsock.close()
        csock.close()

    def run_until_complete(self, future):
        self._check_closed()
        # BEFORE ensure_future, as base_events does. Scheduling first meant
        # a call made while a loop was already running in this thread had
        # already created and queued a Task by the time run_forever()
        # raised -- so the coroutine the caller was told had been REJECTED
        # went on executing as an unobserved background task.
        self._check_running()
        new_task = not futures.isfuture(future)
        future = tasks.ensure_future(future, loop=self)
        if new_task:
            # An exception is raised if the future didn't complete, so there
            # is no need to log the "destroy pending task" message.
            future._log_destroy_pending = False
        future.add_done_callback(_run_until_complete_cb)
        try:
            self.run_forever()
        except BaseException:
            if new_task and future.done() and not future.cancelled():
                # The coroutine raised a BaseException. Consume the exception
                # to not log a warning; the caller doesn't have access to the
                # local task.
                future.exception()
            raise
        finally:
            future.remove_done_callback(_run_until_complete_cb)
        if not future.done():
            raise RuntimeError("Event loop stopped before Future completed.")
        return future.result()

    def close(self):
        # Check-before-teardown (base_events.close()'s own order): a
        # close() on a running loop must fail cleanly, not leave the
        # executors permanently shut down as a side effect of a call
        # that itself raised.
        if self.is_running():
            raise RuntimeError("Cannot close a running event loop")
        # Restore process-level signal disposition before tearing the core
        # down. Leaving handlers installed pointed the signal module at a
        # _dispatch that returns immediately once the loop is closed, so
        # SIGINT/SIGTERM were silently swallowed for the rest of the
        # process instead of resuming default behavior -- and the closed
        # loop stayed referenced from the signal module. Matches what the
        # stdlib Unix loop does in its own close().
        for sig in list(self._signal_handlers):
            try:
                self.remove_signal_handler(sig)
            except (OSError, ValueError, RuntimeError):
                self._signal_handlers.pop(sig, None)
        self._remove_console_ctrl_handler()
        self._close_signal_wakeup_pair()
        if self._default_executor is not None:
            self._default_executor.shutdown(wait=False)
            self._default_executor = None
        if self._resolver is not None:
            # Lookups still queued have nobody left to answer to; one a
            # thread is in the middle of runs to its end, as it would in
            # the default executor.
            self._resolver.shutdown(wait=False, cancel_futures=True)
            self._resolver = None
        self._dns_inflight.clear()
        self._dns_cache.clear()
        self._core.close()
        closed = self._console_ctrl_closed
        if closed is not None:
            # A console close/logoff/shutdown handler is holding Windows'
            # termination of the process until now.
            closed.set()

    def _check_closed(self):
        if self._core.is_closed():
            raise RuntimeError("Event loop is closed")

    def __del__(self, _warn=warnings.warn):
        # base_events.BaseEventLoop.__del__: an unclosed loop is a resource
        # leak worth hearing about, and closing it here releases its
        # sockets and pending callbacks now instead of never. `_core` is
        # read from the instance dict: __init__ may have failed before
        # setting it.
        core = self.__dict__.get("_core")
        if core is None or core.is_closed():
            return
        _warn(f"unclosed event loop {self!r}", ResourceWarning, source=self)
        if not core.is_running():
            self.close()

    def set_debug(self, enabled):
        self._core.set_debug(bool(enabled))
        if self.is_running():
            # Deferred to the loop's own thread (matches base_events):
            # sys.set_coroutine_origin_tracking_depth is process-global
            # state, so mutating it off-thread while the loop runs would
            # race. If not running, run_forever() applies it at startup.
            self.call_soon_threadsafe(self._set_coroutine_origin_tracking, enabled)

    def __repr__(self):
        return (
            f"<cadeloop.Loop running={self.is_running()} "
            f"closed={self.is_closed()} debug={self.get_debug()}>"
        )

    # ------------------------------------------------------------------ #
    # futures & tasks                                                    #
    # ------------------------------------------------------------------ #

    # Both of these are shadowed on the instance by native vectorcall fast
    # paths (see _rebind_task_fastpath). They stay here as the general
    # implementation: the native create_task hands anything it does not
    # model -- debug mode, a **kwarg a newer CPython grew -- straight back
    # to this method, and a task factory unbinds the fast path outright.

    def create_future(self):
        return futures.Future(loop=self)

    def create_task(self, coro, *, name=None, context=None, **kwargs):
        self._check_closed()
        if self._task_factory is None:
            task = tasks.Task(coro, loop=self, name=name, context=context, **kwargs)
            if task._source_traceback:
                del task._source_traceback[-1]
        else:
            if context is None:
                task = self._task_factory(self, coro, **kwargs)
            else:
                task = self._task_factory(self, coro, context=context, **kwargs)
            if name is not None:
                try:
                    set_name = task.set_name
                except AttributeError:
                    pass
                else:
                    set_name(name)
        return task

    # Class-level forms of the fast paths __init__ binds per instance: what
    # a subclass's super().call_soon(...) reaches, and what an instance of
    # a subclass that overrides one of them runs for the others.

    def call_soon(self, callback, *args, context=None):
        return self._fast_call_soon(callback, *args, context=context)

    def call_soon_threadsafe(self, callback, *args, context=None):
        return self._fast_call_soon_threadsafe(callback, *args, context=context)

    def call_later(self, delay, callback, *args, context=None):
        cls = type(self)
        if cls.time is Loop.time and cls.call_at is Loop.call_at:
            return self._fast_call_later(delay, callback, *args, context=context)
        # asyncio's own definition, so an overridden time() or call_at()
        # is honored.
        timer = self.call_at(self.time() + delay, callback, *args, context=context)
        if timer._source_traceback:
            del timer._source_traceback[-1]
        return timer

    def call_at(self, when, callback, *args, context=None):
        return self._fast_call_at(when, callback, *args, context=context)

    def time(self):
        return self._core.time()

    def stop(self):
        self._core.stop()

    def is_running(self):
        return self._core.is_running()

    def is_closed(self):
        return self._core.is_closed()

    def get_debug(self):
        return self._core.get_debug()

    def stats(self):
        stats = self._core.stats()  # R-103
        stats["dns_lookups"] = self._dns_lookups
        stats["dns_coalesced"] = self._dns_coalesced
        stats["dns_cache_hits"] = self._dns_cache_hits
        return stats

    def _rebind_task_fastpath(self):
        """(Re)install the native create_task/create_future fast paths.

        R-050: binding the native method straight onto the instance means
        ``loop.create_task(coro)`` resolves to it with no Python frame in
        between. Two things take that back:

        * a task factory -- the native path only builds ``asyncio.Task``;
        * a subclass that overrides either method -- an instance attribute
          would otherwise shadow the override, which is a silent way to
          break a subclass that has every right to expect its method to be
          called.
        """
        cls = type(self)
        if cls.create_future is Loop.create_future:
            self.create_future = self._core.create_future
        if self._task_factory is None and cls.create_task is Loop.create_task:
            self.create_task = self._core.create_task
        else:
            self.__dict__.pop("create_task", None)

    def set_task_factory(self, factory):
        if factory is not None and not callable(factory):
            raise TypeError("task factory must be a callable or None")
        self._task_factory = factory
        self._rebind_task_fastpath()

    def get_task_factory(self):
        return self._task_factory

    # ------------------------------------------------------------------ #
    # executors & DNS (R-055)                                            #
    # ------------------------------------------------------------------ #

    def run_in_executor(self, executor, func, *args):
        self._check_closed()
        if self.get_debug():
            # asyncio checks in debug mode only, and code that runs under
            # asyncio must run here: outside debug mode it calls whatever
            # it is given in the executor -- an object that merely looks
            # like a coroutine function to the check (a mock, a callable
            # class flagged with asyncio's marker) included. Its own check,
            # so the refusals are worded as each version words them.
            base_events.BaseEventLoop._check_callback(self, func, "run_in_executor")
        if executor is None:
            executor = self._default_executor
            if self._executor_shutdown_called:
                raise RuntimeError("Executor shutdown has been called")
            if executor is None:
                executor = concurrent.futures.ThreadPoolExecutor(
                    thread_name_prefix="cadeloop"
                )
                self._default_executor = executor
        return futures.wrap_future(executor.submit(func, *args), loop=self)

    def set_default_executor(self, executor):
        if not isinstance(executor, concurrent.futures.ThreadPoolExecutor):
            raise TypeError("executor must be ThreadPoolExecutor instance")
        self._default_executor = executor

    # Where a lookup runs (ADR-44). With resolver_threads=0, a plain
    # Loop()'s default: in the default executor, as asyncio's do, so that
    # set_default_executor() governs them too (an application sizing or
    # instrumenting its executor sees its DNS work there). With
    # resolver_threads=N, serve()'s default: on up to N threads that do
    # nothing else, so a lookup never waits behind the application's own
    # blocking calls -- an executor whose threads are all inside database
    # queries would otherwise hold every new outgoing connection until one
    # returned -- and concurrent lookups of one name are one lookup.
    # Either way the answer is the operating system's (getaddrinfo: hosts
    # file, search domains, split DNS), and callers skip it altogether for
    # numeric hosts (TcpSurface._ensure_resolved).

    async def getaddrinfo(self, host, port, *, family=0, type=0, proto=0, flags=0):
        self._check_closed()
        key = (host, port, family, type, proto, flags)
        if self._dns_cache_enabled:
            hit = self._dns_cache.get(key)
            if hit is not None:
                if hit[0] > self.time():
                    self._dns_cache_hits += 1
                    self._dns_cache.move_to_end(key)
                    # socket.getaddrinfo returns a mutable list of immutable
                    # address tuples. Never expose the cache's own list.
                    return list(hit[1]) if isinstance(hit[1], list) else hit[1]
                del self._dns_cache[key]
        if self._resolver_threads:
            shared = self._dns_inflight.get(key)
            if shared is None:
                shared = self._start_lookup(key)
            else:
                self._dns_coalesced += 1
            # Each caller waits on a future of its own that the lookup's
            # outcome is relayed to, so one that is cancelled leaves the
            # lookup to the others waiting for it. Each gets a list of its
            # own -- and, if the lookup failed, an exception of its own,
            # carrying the traceback of where the lookup raised it, as an
            # uncoalesced failure does. The lookup's own exception is
            # raised in no task: raised in each in turn, as when every
            # caller awaited the lookup through shield(), each prepended
            # its frames to that one traceback, which grew by a frame per
            # caller, kept every one of their frames alive and handed the
            # next caller's copy all of the earlier callers' frames.
            waiter = self.create_future()

            def relay(lookup):
                if waiter.done():
                    return  # the caller was cancelled
                if lookup.cancelled():
                    waiter.cancel()
                elif lookup.exception() is not None:
                    waiter.set_exception(_exception_of_its_own(lookup.exception()))
                else:
                    waiter.set_result(lookup.result())

            shared.add_done_callback(relay)
            try:
                result = await waiter
            finally:
                shared.remove_done_callback(relay)
                # A failure is in `waiter`, its traceback holds this frame,
                # and the frame holds `waiter` (through relay's cell too):
                # a reference cycle per failed lookup, left to the
                # collector.
                waiter = shared = None
            # (`type` is this function's own parameter.)
            return list(result) if isinstance(result, list) else result
        self._dns_lookups += 1
        getaddr_func = self._getaddrinfo_debug if self.get_debug() else socket.getaddrinfo
        result = await self.run_in_executor(None, getaddr_func, host, port, family, type, proto, flags)
        self._remember_lookup(key, result)
        return result

    def _remember_lookup(self, key, result):
        if self._dns_cache_enabled and self._dns_cache_ttl > 0:
            # The non-coalesced caller also receives the original result.
            # Keep a private copy on insertion, and evict one LRU entry
            # rather than invalidating every hot name at the capacity cliff.
            stored = list(result) if isinstance(result, list) else result
            self._dns_cache[key] = (self.time() + self._dns_cache_ttl, stored)
            self._dns_cache.move_to_end(key)
            if len(self._dns_cache) > _DNS_CACHE_MAX:
                self._dns_cache.popitem(last=False)

    def _resolver_pool(self):
        self._check_closed()
        pool = self._resolver
        if pool is None:
            # Threads start as lookups need them, and stay.
            pool = self._resolver = concurrent.futures.ThreadPoolExecutor(
                max_workers=self._resolver_threads, thread_name_prefix="cadeloop-dns"
            )
        return pool

    def _start_lookup(self, key):
        getaddr_func = self._getaddrinfo_debug if self.get_debug() else socket.getaddrinfo
        shared = futures.wrap_future(self._resolver_pool().submit(getaddr_func, *key), loop=self)
        self._dns_lookups += 1
        self._dns_inflight[key] = shared
        # Added before any waiter's callback, so it runs before they do: a
        # caller that looks the name up again the moment it has its answer
        # finds the cache filled, or starts a fresh lookup -- never this
        # finished one.
        shared.add_done_callback(functools.partial(self._lookup_finished, key))
        return shared

    def _lookup_finished(self, key, shared):
        if self._dns_inflight.get(key) is shared:
            del self._dns_inflight[key]
        # A failure is each waiter's to raise, and is not remembered.
        if not shared.cancelled() and shared.exception() is None:
            self._remember_lookup(key, shared.result())

    def _getaddrinfo_debug(self, host, port, family, type, proto, flags):
        # base_events' debug-mode lookup log. Runs in the executor, so it
        # times itself with time.monotonic() rather than the loop's clock.
        msg = [f"{host}:{port!r}"]
        if family:
            msg.append(f"family={family!r}")
        if type:
            msg.append(f"type={type!r}")
        if proto:
            msg.append(f"proto={proto!r}")
        if flags:
            msg.append(f"flags={flags!r}")
        msg = ", ".join(msg)
        logger.debug("Get address info %s", msg)
        t0 = time.monotonic()
        addrinfo = socket.getaddrinfo(host, port, family, type, proto, flags)
        dt = time.monotonic() - t0
        msg = f"Getting address info {msg} took {dt * 1e3:.3f}ms: {addrinfo!r}"
        if dt >= self.slow_callback_duration:
            logger.info(msg)
        else:
            logger.debug(msg)
        return addrinfo

    async def getnameinfo(self, sockaddr, flags=0):
        if self._resolver_threads:
            pool = self._resolver_pool()
            return await futures.wrap_future(pool.submit(socket.getnameinfo, sockaddr, flags), loop=self)
        return await self.run_in_executor(None, socket.getnameinfo, sockaddr, flags)

    async def shutdown_default_executor(self, timeout=None):  # noqa: ASYNC109 -- asyncio's signature
        """Shut the default executor down, waiting for its threads.

        `timeout` (asyncio's from 3.12, taken on every version): how long
        to wait for them. Past it a RuntimeWarning is issued and the
        executor is left to finish without being waited for.
        """
        self._executor_shutdown_called = True
        if self._default_executor is None:
            return
        future = self.create_future()
        thread = threading.Thread(target=self._do_shutdown, args=(future,))
        thread.start()
        if timeout is None and not _PY312:
            # 3.11, as it always was: the thread is joined even when the
            # wait is cancelled.
            try:
                await future
            finally:
                thread.join()
            return
        try:
            async with timeouts.timeout(timeout):
                await future
        except TimeoutError:
            warnings.warn(
                f"The executor did not finishing joining its threads within {timeout} seconds.",
                RuntimeWarning,
                stacklevel=2,
            )
            self._default_executor.shutdown(wait=False)
        else:
            thread.join()

    def _do_shutdown(self, future):
        try:
            self._default_executor.shutdown(wait=True)
            if not self.is_closed():
                # Not future.set_result: the awaiting task may have been
                # cancelled, and resolving a cancelled future raises
                # InvalidStateError through the exception handler for a
                # perfectly valid cancellation (CPython schedules the
                # same cancellation-aware setter here).
                self.call_soon_threadsafe(
                    futures._set_result_unless_cancelled, future, None
                )
        except Exception as ex:
            if not self.is_closed() and not future.cancelled():
                self.call_soon_threadsafe(future.set_exception, ex)

    # ------------------------------------------------------------------ #
    # async generators                                                   #
    # ------------------------------------------------------------------ #

    def _asyncgen_firstiter_hook(self, agen):
        if self._asyncgens_shutdown_called:
            warnings.warn(
                f"asynchronous generator {agen!r} was scheduled after "
                f"loop.shutdown_asyncgens() call",
                ResourceWarning,
                source=self,
                stacklevel=2,
            )
        self._asyncgens.add(agen)

    def _asyncgen_finalizer_hook(self, agen):
        self._asyncgens.discard(agen)
        if not self.is_closed():
            self.call_soon_threadsafe(self.create_task, agen.aclose())

    async def shutdown_asyncgens(self):
        self._asyncgens_shutdown_called = True
        if not len(self._asyncgens):
            return
        closing_agens = list(self._asyncgens)
        self._asyncgens.clear()
        results = await tasks.gather(
            *[ag.aclose() for ag in closing_agens], return_exceptions=True
        )
        for result, agen in zip(results, closing_agens, strict=True):
            # `Exception`, not `BaseException`, verbatim from CPython's
            # base_events.shutdown_asyncgens. Widening it was suggested on
            # the grounds that the standard loop tests BaseException; it
            # does not (checked against 3.11), and for a drop-in loop
            # matching the stdlib's reporting is the point.
            if isinstance(result, Exception):
                self.call_exception_handler(
                    {
                        "message": f"an error occurred during closing of "
                        f"asynchronous generator {agen!r}",
                        "exception": result,
                        "asyncgen": agen,
                    }
                )

    # ------------------------------------------------------------------ #
    # exception handling                                                 #
    # ------------------------------------------------------------------ #

    def set_exception_handler(self, handler):
        if handler is not None and not callable(handler):
            raise TypeError(
                f"A callable object or None is expected, got {handler!r}"
            )
        self._exception_handler = handler

    def get_exception_handler(self):
        return self._exception_handler

    def default_exception_handler(self, context):
        # asyncio's BaseEventLoop.default_exception_handler, line for line
        # (less the `_current_handle` fallback: the native dispatcher does
        # not track one; handles pass their traceback explicitly instead).
        message = context.get("message")
        if not message:
            message = "Unhandled exception in event loop"
        exception = context.get("exception")
        if exception is not None:
            exc_info = (type(exception), exception, exception.__traceback__)
        else:
            exc_info = False
        log_lines = [message]
        for key in sorted(context):
            if key in {"message", "exception"}:
                continue
            value = context[key]
            if key == "source_traceback":
                tb = "".join(traceback.format_list(value))
                value = "Object created at (most recent call last):\n"
                value += tb.rstrip()
            elif key == "handle_traceback":
                tb = "".join(traceback.format_list(value))
                value = "Handle created at (most recent call last):\n"
                value += tb.rstrip()
            else:
                value = repr(value)
            log_lines.append(f"{key}: {value}")
        logger.error("\n".join(log_lines), exc_info=exc_info)

    def call_exception_handler(self, context):
        if self._exception_handler is None:
            try:
                self.default_exception_handler(context)
            except (SystemExit, KeyboardInterrupt):
                raise
            except BaseException:
                logger.error(
                    "Exception in default exception handler", exc_info=True
                )
            return
        try:
            ctx = None
            if _PY312:
                # 3.12: the handler runs in the context of what failed --
                # the task, else the future if it is one, else the handle
                # -- so the context variables set where the work was
                # started are the ones the handler reads.
                thing = context.get("task")
                if thing is None:
                    thing = context.get("future")
                if thing is None:
                    thing = context.get("handle")
                if thing is not None and hasattr(thing, "get_context"):
                    ctx = thing.get_context()
            if ctx is not None and hasattr(ctx, "run"):
                ctx.run(self._exception_handler, self, context)
            else:
                self._exception_handler(self, context)
        except (SystemExit, KeyboardInterrupt):
            raise
        except BaseException as exc:
            try:
                self.default_exception_handler(
                    {
                        "message": "Unhandled error in exception handler",
                        "exception": exc,
                        "context": context,
                    }
                )
            except (SystemExit, KeyboardInterrupt):
                raise
            except BaseException:
                logger.error(
                    "Exception in default exception handler "
                    "while handling an unexpected error "
                    "in custom exception handler",
                    exc_info=True,
                )

    # Hooks invoked from the native dispatcher.

    def _on_callback_error(self, handle, exc):
        # asyncio's Handle._run report, same message and keys.
        if _PY313:
            # The arguments only in debug mode, from 3.13 on.
            cb = format_helpers._format_callback_source(
                handle._callback, handle._args, debug=self.get_debug()
            )
        else:
            cb = format_helpers._format_callback_source(handle._callback, handle._args)
        context = {
            "message": f"Exception in callback {cb}",
            "exception": exc,
            "handle": handle,
        }
        if handle._source_traceback:
            context["source_traceback"] = handle._source_traceback
        self.call_exception_handler(context)

    def _on_net_error(self, message, exc, transport=None, protocol=None):
        context = {"message": message, "exception": exc}
        # A transport's own failures carry these, as asyncio's
        # _fatal_error and flow-control reports do.
        if transport is not None:
            context["transport"] = transport
        if protocol is not None:
            context["protocol"] = protocol
        self.call_exception_handler(context)

    @property
    def slow_callback_duration(self):
        return self._slow_callback_duration

    @slow_callback_duration.setter
    def slow_callback_duration(self, seconds):
        # Pushed straight through: a value the core never hears about is
        # exactly the bug this replaces.
        self._core.set_slow_callback_duration(seconds)
        self._slow_callback_duration = seconds

    def _on_slow_callback(self, handle, seconds):
        # R-142: slow-callback warnings in debug mode, worded and formatted
        # as asyncio's (a Task step names the task, not its __step). A
        # transport event's protocol callback, which runs in no handle,
        # comes described already.
        what = handle if isinstance(handle, str) else base_events._format_handle(handle)
        logger.warning("Executing %s took %.3f seconds", what, seconds)

    # ------------------------------------------------------------------ #
    # I/O surface — milestone-gated (see docs/roadmap.md)                #
    # ------------------------------------------------------------------ #



    async def create_datagram_endpoint(
        self,
        protocol_factory,
        local_addr=None,
        remote_addr=None,
        *,
        family=0,
        proto=0,
        flags=0,
        reuse_port=None,
        allow_broadcast=None,
        sock=None,
    ):
        """R-058: native datagram endpoint (WSARecvFrom/WSASendTo on IOCP,
        recvfrom/sendto on epoll — no readiness probes, which would
        truncate datagrams on Windows)."""
        import socket as socket_module

        local_res = remote_res = None
        if sock is not None:
            if sock.type == socket_module.SOCK_STREAM:
                # Otherwise a stream socket is driven by the datagram
                # machinery, which then applies recvfrom/sendto semantics
                # and datagram callbacks to a byte stream.
                raise ValueError(f"A datagram socket was expected, got {sock!r}")
            opts = dict(
                local_addr=local_addr,
                remote_addr=remote_addr,
                family=family,
                proto=proto,
                flags=flags,
                reuse_port=reuse_port,
                allow_broadcast=allow_broadcast,
            )
            problems = ", ".join(f"{k}={v}" for k, v in opts.items() if v)
            if problems:
                raise ValueError(
                    "socket modifier keyword arguments can not be used "
                    f"when sock is specified. ({problems})"
                )
            udp_sock = sock
        else:
            if not (local_addr or remote_addr) and family == 0:
                # asyncio refuses to guess: there is no address to take a
                # family from.
                raise ValueError("unexpected address family")
            fam = family or socket_module.AF_INET
            # Resolve BOTH addresses here and keep the sockaddrs, rather
            # than resolving one to pick a family and throwing the result
            # away. bind()/connect() below would otherwise resolve the
            # hostname again -- synchronously, on the loop thread, so a
            # slow resolver stalls every other connection this worker is
            # serving -- and the second lookup can return a different
            # family than the socket was created with.
            if (
                hasattr(socket_module, "AF_UNIX")
                and fam == socket_module.AF_UNIX
                and (local_addr or remote_addr)
            ):
                # AF_UNIX datagram addresses are filesystem paths, not
                # (host, port) pairs: the resolver either refuses them or
                # addr[0]/addr[1] below indexes characters out of the
                # path. CPython parity: type-check, clear a stale socket
                # file at local_addr, and hand the raw paths to
                # bind()/connect() via pseudo-addrinfo entries.
                for addr in (local_addr, remote_addr):
                    if addr is not None and not isinstance(addr, str):
                        raise TypeError(f"string is expected, got {addr!r}")
                if local_addr and local_addr[0] not in (0, "\x00"):
                    # Not the abstract namespace: remove a leftover
                    # socket file so bind() does not fail EADDRINUSE.
                    try:
                        if stat.S_ISSOCK(os.stat(local_addr).st_mode):
                            os.remove(local_addr)
                    except FileNotFoundError:
                        pass
                if local_addr:
                    local_res = (fam, socket_module.SOCK_DGRAM, proto, "", local_addr)
                if remote_addr:
                    remote_res = (fam, socket_module.SOCK_DGRAM, proto, "", remote_addr)
            elif local_addr or remote_addr:
                candidates = {}
                for key, addr in (("local", local_addr), ("remote", remote_addr)):
                    if not addr:
                        continue
                    if not (isinstance(addr, tuple) and len(addr) == 2):
                        raise TypeError("2-tuple is expected")
                    infos = await self._ensure_resolved(
                        addr,
                        family=family,
                        type=socket_module.SOCK_DGRAM,
                        proto=proto,
                        flags=flags,
                    )
                    if not infos:
                        raise OSError(f"getaddrinfo({addr!r}) returned empty list")
                    candidates[key] = infos
                # A family both ends can speak, not merely the family the
                # first result of one of them happens to have. With
                # AF_UNSPEC an IPv4 local_addr and a dual-stack remote that
                # lists IPv6 first are perfectly compatible, and comparing
                # only infos[0] rejected exactly that pair.
                families = [
                    dict.fromkeys(i[0] for i in infos) for infos in candidates.values()
                ]
                common = [f for f in families[0] if all(f in fs for fs in families[1:])]
                if not common:
                    raise ValueError(
                        "local_addr and remote_addr have no address family in common "
                        f"({[list(fs) for fs in families]})"
                    )
                fam = common[0]
                local_res = next(
                    (i for i in candidates.get("local", ()) if i[0] == fam), None
                )
                remote_res = next(
                    (i for i in candidates.get("remote", ()) if i[0] == fam), None
                )
            udp_sock = socket_module.socket(fam, socket_module.SOCK_DGRAM, proto)
            try:
                # From 3.12 only for the internet families: Linux 6.12.9
                # and later refuse SO_REUSEPORT on anything else.
                if reuse_port and (
                    not _PY312 or fam in (socket_module.AF_INET, socket_module.AF_INET6)
                ):
                    if not hasattr(socket_module, "SO_REUSEPORT"):
                        raise ValueError("reuse_port not supported on this platform")
                    udp_sock.setsockopt(
                        socket_module.SOL_SOCKET, socket_module.SO_REUSEPORT, 1
                    )
                if allow_broadcast:
                    udp_sock.setsockopt(
                        socket_module.SOL_SOCKET, socket_module.SO_BROADCAST, 1
                    )
                if local_addr:
                    # The already-resolved sockaddr, not the original
                    # tuple: no second (blocking) lookup.
                    udp_sock.bind(local_res[4])
                if remote_addr and not allow_broadcast:
                    # CPython skips connect() under allow_broadcast: a
                    # connected UDP socket only receives from its peer,
                    # which drops the unicast replies broadcast discovery
                    # exists to collect. The transport still targets
                    # remote_addr on default sends (see sendto).
                    udp_sock.connect(remote_res[4])
            except BaseException:
                udp_sock.close()
                raise
        udp_sock.setblocking(False)
        protocol = protocol_factory()
        # The resolved sockaddr, so a connected endpoint's peername is an
        # address rather than whatever hostname the caller typed.
        peer = remote_res[4] if remote_res is not None else remote_addr
        transport = _DatagramTransport(self, udp_sock, protocol, peer)
        try:
            transport._open()
        except BaseException:
            if sock is None:
                udp_sock.close()
            raise
        return transport, protocol

    async def sendfile(self, transport, file, offset=0, count=None, *, fallback=True):
        """R-036. Native path: drain the transport's corked writes, then
        os.sendfile straight on the borrowed socket fd (zero-copy).
        TransmitFile on Windows is the remaining native refinement; there
        (and for SSL transports, which have no raw fd) the chunked
        transport-write fallback applies.

        Dispatch follows base_events: the transport's
        `_sendfile_compatible` mode says whether to try the native path,
        fall back, or refuse (a datagram or pipe transport)."""
        if transport.is_closing():
            raise RuntimeError("Transport is closing")
        # Validated BEFORE a path is chosen, and by the same helper
        # sock_sendfile uses: without it `count=0` quietly returned zero
        # instead of raising, a text-mode file went straight to
        # os.sendfile, and every other bad value failed later with an
        # exception that depended on which path had been taken. (After the
        # closing check, which asyncio makes first.)
        self._check_sendfile_params(file, offset, count)
        mode = getattr(transport, "_sendfile_compatible", constants._SendfileMode.UNSUPPORTED)
        if mode is constants._SendfileMode.UNSUPPORTED:
            raise RuntimeError(f"sendfile is not supported for transport {transport!r}")
        if mode is constants._SendfileMode.TRY_NATIVE:
            try:
                return await self._sendfile_native(transport, file, offset, count)
            except asyncio.SendfileNotAvailableError:
                if not fallback:
                    raise
        if not fallback:
            raise RuntimeError(
                "fallback is disabled and native sendfile is not supported "
                f"for transport {transport!r}"
            )
        return await self._sendfile_fallback(transport, file, offset, count)

    async def _sendfile_native(self, transport, file, offset, count):
        # base_events' contract: SendfileNotAvailableError when the syscall
        # cannot serve this transport/file pair; the caller decides whether
        # to fall back.
        fileno = getattr(transport, "fileno", None)
        if fileno is None or not hasattr(os, "sendfile"):
            raise asyncio.SendfileNotAvailableError("os.sendfile() is not available")
        try:
            os.fstat(file.fileno())
        except (AttributeError, OSError, ValueError, io.UnsupportedOperation):
            raise asyncio.SendfileNotAvailableError("not a regular file") from None
        # No byte may interleave: write() raises until the transfer ends
        # (asyncio's "sendfile is in progress"), a second sendfile() on the
        # transport is refused with RuntimeError, and writes already queued
        # in the engine go out first. Claimed before the try: a refused
        # claim must not release the running transfer's.
        transport._set_sendfile_active(True)
        try:
            await _write_buffer_at_most(transport, 0)
            return await self._sendfile_native_fd(transport, file, offset, count)
        finally:
            transport._set_sendfile_active(False)

    async def _sendfile_native_fd(self, transport, file, offset, count):
        in_fd = file.fileno()
        total = 0
        # The file position must reflect what actually reached the peer
        # even when this raises or is cancelled part-way. Advancing it only
        # on the success path left tell() at the original offset after an
        # interrupted transfer whose bytes had already gone out, so a
        # caller retrying from the reported position duplicated them.
        # `total` is a local of this frame, so the finally sees whatever
        # the loop reached and concurrent sendfiles stay independent.
        try:
            while True:
                # Revalidated after EVERY suspension, and re-read rather
                # than cached: the transport can close while this
                # coroutine is parked, freeing its descriptor number for
                # reuse -- a cached integer then aims os.sendfile at
                # whatever unrelated connection inherited it. Between
                # this check and the syscall there is no await, so a
                # close cannot interleave on the loop thread.
                if transport.is_closing():
                    raise ConnectionResetError("transport closed during sendfile")
                fd = transport.fileno()
                blocksize = 256 * 1024 if count is None else min(count - total, 256 * 1024)
                if blocksize <= 0:
                    break
                try:
                    sent = os.sendfile(fd, in_fd, offset + total, blocksize)
                except BlockingIOError:
                    sent = None
                except InterruptedError:
                    continue
                except OSError as exc:
                    if total:
                        raise
                    # Nothing sent yet: most often a file os.sendfile
                    # cannot read from (a pipe, a character device), and
                    # sendfile() falls back to writes, as asyncio's does.
                    raise asyncio.SendfileNotAvailableError("os.sendfile call failed") from exc
                if sent == 0:
                    break  # end of file
                if sent is not None:
                    total += sent
                    # Let the loop run between chunks, as asyncio's
                    # writer-driven sendfile does: a fast peer would
                    # otherwise hold the loop for the whole file.
                    await tasks.sleep(0)
                    continue
                # Socket buffer full: wait for writability.
                fut = self.create_future()

                # Bound as a default; see the matching note in tcp.py.
                def on_writable(fut=fut):
                    if not fut.done():
                        fut.set_result(None)

                handle = self._core.add_writer(fd, on_writable)
                try:
                    # Bounded waits, not a bare await: closing the fd
                    # removes it from the poller, so a transport that
                    # dies while this is parked would otherwise leave the
                    # future unresolved forever. shield() keeps the
                    # timeout from cancelling the future we re-await.
                    while not fut.done():
                        if transport.is_closing():
                            raise ConnectionResetError(
                                "transport closed during sendfile"
                            )
                        if handle.cancelled():
                            # Another add_writer() on this descriptor replaced
                            # the watch (which cancels it), so nothing will
                            # resolve `fut` now. Retry the send instead: it
                            # parks on a fresh watch if the socket is still
                            # full. Waiting on regardless parked for good.
                            break
                        try:
                            await tasks.wait_for(tasks.shield(fut), 0.1)
                        except TimeoutError:
                            pass
                finally:
                    # The transport may have closed (and its fd with it):
                    # see TcpSurface._watch_done.
                    self._watch_done(handle, self._core.remove_writer, fd)
            return total
        finally:
            # stdlib convention: leave the file positioned after the bytes
            # actually sent -- and alone when none were (the fallback that
            # follows positions it itself) or it has no position (a pipe).
            # From 3.13 it is positioned either way: at `offset` when
            # nothing was sent.
            if (total or _PY313) and _seekable(file):
                file.seek(offset + total)

    async def _sendfile_fallback(self, transport, file, offset, count):
        # Seek even for the default offset=0 (any seekable file): the old guard
        # skipped the seek entirely, so a fallback (BytesIO, SSL, Windows)
        # sent from the file's CURRENT position while the native path sent
        # from byte zero — the same call returning different bytes
        # depending on which path was taken.
        #
        # File I/O goes through the executor. This path serves EVERY
        # Windows transport and every SSL one, so a disk (or network-
        # backed file) that is slow to read would otherwise stall every
        # connection the loop is serving for the duration of each read.
        # asyncio's own fallback does the same.
        total = 0
        # A pipe has no position to start from or restore (and asyncio
        # seeks neither for it at offset 0).
        seekable = _seekable(file)
        try:
            if offset or seekable:
                await self.run_in_executor(None, file.seek, offset)
            while True:
                blocksize = 16384 if count is None else min(count - total, 16384)
                if blocksize <= 0:
                    break
                data = await self.run_in_executor(None, file.read, blocksize)
                if not data:
                    break
                # A closing transport DISCARDS write() silently, so
                # counting every non-raising write as sent meant that once
                # the peer went away this loop read the rest of the file,
                # reported bytes that never left the process, and left the
                # file positioned past a transfer that never happened.
                if transport.is_closing():
                    raise ConnectionResetError("transport closed while sending file")
                transport.write(data)
                total += len(data)
                await _write_buffer_at_most(transport, 64 * 1024)
            return total
        finally:
            # Synchronous, unlike the reads above: awaiting here would
            # re-raise during a cancellation unwind and the position would
            # never be corrected. One lseek is not worth an executor hop.
            if seekable:
                file.seek(offset + total)

    def add_signal_handler(self, sig, callback, *args):
        """R-052. The Python-level handler runs on the main thread once
        the parked poll wakes (the run_forever wakeup fd guarantees that
        promptly) and enqueues the callback thread-safely. On Windows the
        deliverable console signals are SIGINT (CTRL+C) and SIGBREAK
        (CTRL+BREAK); SIGTERM is accepted for artificial delivery
        (os.kill / raise_signal) like CPython itself.

        A genuinely external stop request — a process supervisor, Docker,
        or ``Popen.send_signal(SIGTERM)`` — reaches none of these:
        Windows has no real SIGTERM delivery, and ``Popen.send_signal``
        maps SIGTERM straight to ``TerminateProcess`` (uncatchable by any
        process, full stop — no workaround exists or ever will). What
        *can* be caught is ``GenerateConsoleCtrlEvent`` (CTRL_BREAK_EVENT
        et al.), which arrives through ``SetConsoleCtrlHandler``, not
        Python's ``signal`` module — so this installs that handler
        (idempotently, once per loop) and routes each event to a callback
        registered here, giving external supervisors a real graceful-
        shutdown path if they send CTRL_BREAK_EVENT instead of a blind
        kill:

        * CTRL_BREAK_EVENT: the SIGBREAK callback, else SIGINT's, else
          SIGTERM's.
        * CTRL_CLOSE_EVENT (the console window closed), CTRL_LOGOFF_EVENT,
          CTRL_SHUTDOWN_EVENT: the SIGTERM callback, else SIGINT's, else
          SIGBREAK's.
        * CTRL_C_EVENT is left to Python's own SIGINT handling, which
          reaches the SIGINT callback.

        With no callback for any of them registered the event passes on,
        and Windows' default ends the process.

        After CLOSE, LOGOFF and SHUTDOWN Windows ends the process as soon
        as the handler returns, so the handler holds it off until this
        loop is closed: serve() closes it after the connection drain, the
        lifespan shutdown and the access log's close. What is guaranteed
        is only that much, and only within Windows' own limit -- about 5
        seconds after CLOSE, 20 after LOGOFF or SHUTDOWN; the handler lets
        go a little before (Windows ends the process at the limit either
        way). Not guaranteed: anything after close() -- the rest of
        serve()'s caller, atexit handlers, the flush of buffered standard
        output at interpreter exit -- and a stop that takes longer than
        the limit (keep serve()'s ``grace`` under it for a console that
        may be closed). A loop whose callback does not lead to close()
        holds the process for the whole limit. LOGOFF and SHUTDOWN reach
        only console processes that have not loaded user32.dll or
        gdi32.dll (a GUI toolkit, for one, loads them); Windows does not
        deliver them to the others at all. And LOGOFF, which a service
        receives when any user logs off, stops this loop as SHUTDOWN does.

        cadeloop's own multi-worker supervisor already gets this for its
        spawned children via CREATE_NEW_PROCESS_GROUP + a control pipe
        (server.py); this covers the top-level process an external
        manager controls, which that mechanism does not reach."""
        import signal as signal_module

        if (
            asyncio.iscoroutine(callback)
            or asyncio.iscoroutinefunction(callback)
        ):
            raise TypeError("coroutines cannot be used with add_signal_handler()")
        self._check_signal(sig)
        self._check_closed()
        if sys.platform == "win32":
            self._install_console_ctrl_handler()
        # The callback runs in the context current HERE, as asyncio's
        # does (its Handle is built now): not in whatever context the main
        # thread happens to be in when the signal arrives.
        self._signal_handlers[sig] = (callback, args, contextvars.copy_context())

        def _dispatch(signum, frame):
            entry = self._signal_handlers.get(signum)
            if entry is None or self.is_closed():
                return
            cb, cb_args, ctx = entry
            self.call_soon_threadsafe(cb, *cb_args, context=ctx)

        try:
            signal_module.signal(sig, _dispatch)
            if hasattr(signal_module, "siginterrupt"):
                # SA_RESTART, as asyncio sets it: fewer EINTRs elsewhere.
                signal_module.siginterrupt(sig, False)
        except (OSError, ValueError) as exc:
            # Nothing was installed, so nothing may stay registered: a
            # stale entry made the next remove_signal_handler() raise
            # instead of answering False.
            del self._signal_handlers[sig]
            if isinstance(exc, ValueError):
                # Not the main thread: asyncio reports a RuntimeError.
                raise RuntimeError(str(exc)) from None
            if exc.errno == errno.EINVAL:
                raise RuntimeError(f"sig {sig:d} cannot be caught") from None
            raise

    def remove_signal_handler(self, sig):
        import signal as signal_module

        self._check_signal(sig)
        try:
            del self._signal_handlers[sig]
        except KeyError:
            return False
        if sig == signal_module.SIGINT:
            handler = signal_module.default_int_handler
        else:
            handler = signal_module.SIG_DFL
        try:
            signal_module.signal(sig, handler)
        except OSError as exc:
            if exc.errno == errno.EINVAL:
                raise RuntimeError(f"sig {sig:d} cannot be caught") from None
            raise
        return True

    def _check_signal(self, sig):
        """unix_events' validation, shared by add and remove: TypeError
        for a non-int, ValueError for a number this platform cannot
        deliver."""
        import signal as signal_module

        if not isinstance(sig, int):
            raise TypeError(f"sig must be an int, not {sig!r}")
        if sys.platform == "win32":
            allowed = {signal_module.SIGINT, signal_module.SIGTERM}
            if hasattr(signal_module, "SIGBREAK"):
                allowed.add(signal_module.SIGBREAK)
            if sig not in allowed:
                raise ValueError(f"signal {sig!r} not supported on this platform")
        elif sig not in signal_module.valid_signals():
            raise ValueError(f"invalid signal number {sig}")

    def _remove_console_ctrl_handler(self):
        """R-052 (win32 only): unregister the console-control callback so a
        closed loop stops intercepting CTRL_BREAK/CLOSE/LOGOFF/SHUTDOWN."""
        handler, self._console_ctrl_handler_ref = self._console_ctrl_handler_ref, None
        if handler is not None:
            handler.remove()

    def _install_console_ctrl_handler(self):
        """R-052 (win32 only, idempotent). See add_signal_handler's
        docstring for why this exists alongside the signal-module path,
        and for what it guarantees."""
        if self._console_ctrl_handler_ref is not None:
            return
        if self._console_ctrl_closed is None:
            self._console_ctrl_closed = threading.Event()
        closed = self._console_ctrl_closed

        def handler(ctrl_type):
            # Runs on a thread Windows starts to deliver the event, never
            # this loop's own (R-022 discipline).
            order = _ctrl_event_signals(ctrl_type)
            if order is None:
                return 0  # CTRL_C_EVENT: Python's own SIGINT plumbing acts
            for sig in order:
                entry = self._signal_handlers.get(sig)
                if entry is None:
                    continue
                cb, cb_args, ctx = entry
                try:
                    self.call_soon_threadsafe(cb, *cb_args, context=ctx)
                except RuntimeError:
                    return 1  # closed already: there is nothing to wait for
                wait = _CTRL_END_WAIT.get(ctrl_type)
                if wait is not None and threading.get_ident() != self._running_thread:
                    # Windows ends the process the moment this returns:
                    # returning at once, as this did, meant the stop just
                    # scheduled never ran. Held until the loop is closed
                    # -- serve() closes it after the drain and the
                    # lifespan shutdown -- or for as long as Windows
                    # allows. (Never on the loop's own thread, which would
                    # then wait for itself.)
                    closed.wait(wait)
                return 1
            return 0  # nothing registered: let Windows apply the default

        try:
            self._console_ctrl_handler_ref = _ConsoleCtrlHandler(handler)
        except OSError:
            warnings.warn(
                "cadeloop: SetConsoleCtrlHandler registration failed — "
                "CTRL_CLOSE/LOGOFF/SHUTDOWN events won't trigger graceful "
                "shutdown (CTRL+C/CTRL+BREAK are unaffected).",
                RuntimeWarning,
                stacklevel=3,
            )

    # ---- pipes + subprocess (R-051) ----------------------------------
    # POSIX rides the stdlib 3.11 machinery (this project pins CPython
    # 3.11): the _Unix*PipeTransport / _UnixSubprocessTransport classes
    # drive readiness through the selector-loop-private _add_reader
    # family, which maps 1:1 onto our public watch surface. Windows rides
    # its own _winpipes transports over overlapped ReadFile/WriteFile
    # (IOCP backend) — see connect_read_pipe/connect_write_pipe/
    # _make_subprocess_transport below.

    # The private pair returns the watch's Handle, as asyncio's does (the
    # public add_* return None): stdlib code like _sock_read_done keeps it
    # to tell its own watch from a newer one that replaced it -- a
    # replaced or removed watch's handle is cancelled.
    def _add_reader(self, fd, callback, *args):
        return self._core.add_reader(_fileno(fd), callback, *args)

    def _remove_reader(self, fd):
        return self.remove_reader(fd)

    def _add_writer(self, fd, callback, *args):
        return self._core.add_writer(_fileno(fd), callback, *args)

    def _remove_writer(self, fd):
        return self.remove_writer(fd)

    async def connect_read_pipe(self, protocol_factory, pipe):
        protocol = protocol_factory()
        waiter = self.create_future()
        if sys.platform == "win32":
            from . import _winpipes

            transport = _winpipes.read_pipe_transport(self, pipe, protocol, waiter)
        else:
            from asyncio import unix_events

            transport = unix_events._UnixReadPipeTransport(self, pipe, protocol, waiter)
        try:
            await waiter
        except BaseException:
            transport.close()
            raise
        return transport, protocol

    async def connect_write_pipe(self, protocol_factory, pipe):
        protocol = protocol_factory()
        waiter = self.create_future()
        if sys.platform == "win32":
            from . import _winpipes

            transport = _winpipes.write_pipe_transport(self, pipe, protocol, waiter)
        else:
            from asyncio import unix_events

            transport = unix_events._UnixWritePipeTransport(self, pipe, protocol, waiter)
        try:
            await waiter
        except BaseException:
            transport.close()
            raise
        return transport, protocol

    async def _make_subprocess_transport(
        self, protocol, args, shell, stdin, stdout, stderr, bufsize, extra=None, **kwargs
    ):
        if sys.platform == "win32":
            from . import _winpipes

            waiter = self.create_future()
            transp = _winpipes.SubprocessTransport(
                self, protocol, args, shell, stdin, stdout, stderr, bufsize,
                waiter=waiter, extra=extra, **kwargs,
            )
            try:
                await waiter
            except (SystemExit, KeyboardInterrupt):
                raise
            except BaseException:
                transp.close()
                await transp._wait()
                raise
            return transp

        from asyncio import events as _events
        from asyncio import unix_events

        if _PY312:
            # Deprecated from 3.12 (gone in 3.14), and still what asyncio's
            # own loop calls here -- quietly.
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", DeprecationWarning)
                manager = _events.get_child_watcher()
        else:
            manager = _events.get_child_watcher()
        with manager as entered:
            # 3.11 goes on with what __enter__ returned, 3.12 with the
            # watcher itself (the same object for every real watcher).
            watcher = manager if _PY312 else entered
            if not watcher.is_active():
                raise RuntimeError(
                    "asyncio child watcher is not activated, "
                    "subprocess support is not installed"
                )
            waiter = self.create_future()
            transp = unix_events._UnixSubprocessTransport(
                self,
                protocol,
                args,
                shell,
                stdin,
                stdout,
                stderr,
                bufsize,
                waiter=waiter,
                extra=extra,
                **kwargs,
            )
            watcher.add_child_handler(
                transp.get_pid(), self._child_watcher_callback, transp
            )
            try:
                await waiter
            except (SystemExit, KeyboardInterrupt):
                raise
            except BaseException:
                transp.close()
                await transp._wait()
                raise
        return transp

    def _child_watcher_callback(self, pid, returncode, transp):
        # Thread-safe: the watcher reaps from its waiter thread. Through
        # 3.11 asyncio skips one loop iteration before the transport hears
        # of the exit; from 3.12 it does not.
        if _PY312:
            self.call_soon_threadsafe(transp._process_exited, returncode)
        else:
            self.call_soon_threadsafe(self.call_soon, transp._process_exited, returncode)

    async def subprocess_shell(
        self,
        protocol_factory,
        cmd,
        *,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        universal_newlines=False,
        shell=True,
        bufsize=0,
        encoding=None,
        errors=None,
        text=None,
        **kwargs,
    ):
        if not isinstance(cmd, (bytes, str)):
            raise ValueError("cmd must be a string")
        if universal_newlines or text or encoding is not None or errors is not None:
            raise ValueError("text mode is not supported")
        if not shell:
            raise ValueError("shell must be True")
        if bufsize != 0:
            raise ValueError("bufsize must be 0")
        protocol = protocol_factory()
        transport = await self._make_subprocess_transport(
            protocol, cmd, True, stdin, stdout, stderr, bufsize, **kwargs
        )
        return transport, protocol

    async def subprocess_exec(
        self,
        protocol_factory,
        program,
        *args,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        universal_newlines=False,
        shell=False,
        bufsize=0,
        encoding=None,
        errors=None,
        text=None,
        **kwargs,
    ):
        if universal_newlines or text or encoding is not None or errors is not None:
            raise ValueError("text mode is not supported")
        if shell:
            raise ValueError("shell must be False")
        if bufsize != 0:
            raise ValueError("bufsize must be 0")
        popen_args = (program,) + args
        for arg in popen_args:
            # os.PathLike included: CPython performs no check here at all
            # and hands the tuple to Popen, which accepts path-likes -- a
            # pathlib.Path program must not fail only on this loop.
            if not isinstance(arg, (str, bytes, os.PathLike)):
                raise TypeError(
                    f"program arguments must be a bytes or text string "
                    f"or os.PathLike, not {type(arg).__name__}"
                )
        protocol = protocol_factory()
        transport = await self._make_subprocess_transport(
            protocol, popen_args, False, stdin, stdout, stderr, bufsize, **kwargs
        )
        return transport, protocol
