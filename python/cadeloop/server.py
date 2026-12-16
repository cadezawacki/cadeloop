"""``cadeloop.serve`` (R-101): the native HTTP/1.1 + ASGI 3.0 server (M2).

The hot path lives in Rust (``CoreLoop.http_listen``): llhttp parsing,
scope construction, eager coroutine stepping, and response serialization
all happen without touching this module. Python owns only the cold path —
config validation, app loading, the ASGI *lifespan* protocol (R-081), GC
tuning (R-075), and signal wiring.
"""

from __future__ import annotations

import asyncio
import collections
import contextlib
import dataclasses
import errno
import gc
import importlib
import importlib.util
import itertools
import json
import logging
import os
import queue
import re
import signal as _signal
import socket as _socket
import stat
import subprocess
import sys
import threading
import time
import warnings

from . import _core
from .config import Config
from .loop import _CTRL_END_WAIT, Loop, _ConsoleCtrlHandler, _run_until_complete_cb

__all__ = ["serve", "load_app"]

logger = logging.getLogger("cadeloop")

_WIN = sys.platform == "win32"

# What "stop" means to a worker: Ctrl-C, a service manager, CTRL+BREAK (R-052)...
_STOP_SIGNALS = tuple(
    s for s in (_signal.SIGINT, _signal.SIGTERM, getattr(_signal, "SIGBREAK", None)) if s is not None
)
# ...and the interactive subset: repeating one of these is a person asking to hurry.
_INTERRUPT_SIGNALS = frozenset(
    s for s in (_signal.SIGINT, getattr(_signal, "SIGBREAK", None)) if s is not None
)

# An address this host cannot use at all (::1 with IPv6 disabled, an
# address that is not local), as opposed to one it refuses to give us.
# POSIX values plus their Winsock twins (WSAEPROTONOSUPPORT/EAFNOSUPPORT/
# EADDRNOTAVAIL); the native listener reports either.
_UNUSABLE_ADDRESS_ERRNOS = frozenset(
    {errno.EAFNOSUPPORT, errno.EADDRNOTAVAIL, errno.EPROTONOSUPPORT, 10043, 10047, 10049}
)
_ADDRINUSE_ERRNOS = frozenset({errno.EADDRINUSE, 10048})
_OS_ERROR_RE = re.compile(r"\(os error (\d+)\)")


def _os_errno(exc: OSError):
    """The errno of an OSError -- including the native listener's, which
    PyO3 builds from a Rust io::Error as OSError(message): the code then
    survives only as the message's "(os error N)" suffix."""
    if exc.errno is not None:
        return exc.errno
    m = _OS_ERROR_RE.search(str(exc))
    return int(m.group(1)) if m else None


def load_app(spec: str):
    """Resolve a ``module:attribute`` ASGI application spec."""
    module_name, sep, attr = spec.partition(":")
    if not sep or not module_name or not attr:
        raise ValueError(
            f"invalid application spec {spec!r} — expected 'module:attribute'"
        )
    module = importlib.import_module(module_name)
    try:
        return getattr(module, attr)
    except AttributeError:
        raise AttributeError(
            f"module {module_name!r} has no attribute {attr!r}"
        ) from None


def _check_app_spec(spec: str) -> None:
    """Validate a spec for the spawn model WITHOUT importing the app.

    The spawn supervisor never serves: importing the application there only
    to check its name cost a full extra copy of its import-time state --
    models, pools, threads -- next to the N workers that actually use it.
    Locating the module still catches the typo before anything binds.
    """
    module_name, sep, attr = spec.partition(":")
    if not sep or not module_name or not attr:
        raise ValueError(
            f"invalid application spec {spec!r} — expected 'module:attribute'"
        )
    if module_name == "__main__":
        # A spawned worker is `python -m cadeloop._winworker`: its __main__
        # is not the caller's script, so this spec could never resolve there.
        raise ValueError(
            f"{spec!r}: spawned workers cannot import the __main__ module -- move "
            "the application into an importable module"
        )
    if importlib.util.find_spec(module_name) is None:
        raise ModuleNotFoundError(f"No module named {module_name!r}", name=module_name)


class _Lifespan:
    """ASGI lifespan driver (R-081), uvicorn-style ``auto``: if the app
    errors before startup completes, lifespan is disabled and serving
    proceeds (frameworks without lifespan support keep working)."""

    def __init__(self, app, loop: Loop):
        self.app = app
        self.loop = loop
        self.enabled = True
        self.state: dict = {}
        self._queue: asyncio.Queue | None = None
        self._startup: asyncio.Future | None = None
        self._shutdown: asyncio.Future | None = None
        self._task = None
        # Set when the lifespan task ENDS after startup completed without
        # a shutdown having been asked for -- by raising, or by simply
        # returning. Either way the worker is serving and the
        # application's lifespan is gone.
        self.crashed: BaseException | None = None
        self._shutdown_requested = False
        # Did the app take the lifespan.startup message? An exception after
        # that is its startup failing, not a framework without lifespan.
        self._startup_delivered = False
        self._startup_failed = False
        self._shutdown_failure_reported = False
        # Set by _serve_single when it gives the startup up (a repeated
        # Ctrl-C, or the supervisor gone): the cancellation that follows
        # is the server's doing, not the app lacking lifespan support.
        self.abandoned = False
        # What a crash while serving does; _serve_single routes it through
        # its shutdown controller.
        self.on_crash = loop.stop

    async def _receive(self):
        assert self._queue is not None
        message = await self._queue.get()
        if message.get("type") == "lifespan.startup":
            self._startup_delivered = True
        return message

    async def _send(self, message):
        kind = message.get("type")
        if kind == "lifespan.startup.complete":
            if not self._startup.done():
                self._startup.set_result(None)
        elif kind == "lifespan.startup.failed":
            if not self._startup.done():
                self._startup_failed = True
                self._startup.set_exception(
                    RuntimeError(message.get("message") or "lifespan startup failed")
                )
        elif kind == "lifespan.shutdown.complete":
            if not self._shutdown.done():
                self._shutdown.set_result(None)
        elif kind == "lifespan.shutdown.failed":
            self._shutdown_failure_reported = True
            if not self._shutdown.done():
                self._shutdown.set_result(None)
            logger.error("lifespan shutdown failed: %s", message.get("message", ""))
        else:
            raise RuntimeError(f"unexpected lifespan message type: {kind!r}")

    def startup(self) -> None:
        loop = self.loop
        self._queue = asyncio.Queue()
        self._startup = loop.create_future()
        self._shutdown = loop.create_future()
        scope = {
            "type": "lifespan",
            "asgi": {"version": "3.0", "spec_version": "2.0"},
            "state": self.state,
        }

        async def _run():
            try:
                await self.app(scope, self._receive, self._send)
            except (KeyboardInterrupt, SystemExit):
                # Process-control exceptions are not "no lifespan
                # support": a Ctrl-C landing in synchronous startup code
                # (or the app's deliberate exit) must stop the worker,
                # not silently disable lifespan and serve on. The task
                # machinery re-raises these out of the loop tick.
                raise
            except BaseException as exc:  # noqa: BLE001 — app may not do lifespan
                if isinstance(exc, asyncio.CancelledError) and (
                    self._shutdown_requested or self.abandoned
                ):
                    # _finalize_loop cancelling a shutdown hook that overran
                    # its timeout -- shutdown() has already said so -- or a
                    # startup that was given up on. Logged as "lifespan
                    # shutdown raised" with a traceback, or as a startup
                    # failure, it blamed the application for the server's
                    # own cancellation.
                    logger.debug("lifespan task cancelled")
                elif self._shutdown_requested:
                    # The application's shutdown hook raised. The worker is
                    # already stopping, so this is not a crash of a serving
                    # worker: report it once (Starlette has already sent
                    # shutdown.failed carrying the traceback) and let
                    # shutdown() finish -- the crash path below stopped the
                    # loop under it, which then read as "timed out".
                    if not self._shutdown_failure_reported:
                        logger.error("lifespan shutdown raised", exc_info=exc)
                elif self._startup_failed:
                    # startup.failed carries the error; startup() raises it.
                    logger.debug("lifespan task ended after startup.failed: %r", exc)
                elif not self._startup.done():
                    # Errored before startup completed: app has no lifespan
                    # support -> disable, keep serving ('auto' behavior).
                    self.enabled = False
                    self._startup.set_result(None)
                    if self._startup_delivered:
                        # ...except this one took lifespan.startup first: it
                        # does speak lifespan, and its startup broke.
                        # uvicorn's 'auto' serves on here as well, but at
                        # DEBUG it was invisible that whatever startup was
                        # meant to build -- pools, clients -- is missing.
                        logger.warning(
                            "lifespan startup raised after receiving lifespan.startup; "
                            "serving WITHOUT the application's lifespan",
                            exc_info=exc,
                        )
                    else:
                        logger.info("ASGI 'lifespan' protocol appears unsupported (%r)", exc)
                else:
                    # Startup already succeeded, so the worker is serving
                    # -- but the application's lifespan task is gone, and
                    # whatever it was holding open (pools, clients,
                    # background tasks) may have failed or been torn down
                    # with it. Logging and carrying on left a worker that
                    # looks healthy and is not. Stop serving instead.
                    logger.exception("lifespan task crashed")
                    self.crashed = exc
                    self.on_crash()
            if not self._startup.done():
                # Returned without startup.complete: no lifespan support.
                self.enabled = False
                self._startup.set_result(None)
            elif (
                self.enabled
                and self.crashed is None
                and not self._shutdown_requested
                and not self._startup_failed
            ):
                # Returned NORMALLY after startup.complete, with nobody
                # having asked for shutdown. Nothing raised, so the branch
                # above never ran -- but the lifespan context has exited
                # and taken its pools, clients and background tasks with
                # it, and the worker was about to serve as though it had
                # not. Exactly the "looks healthy and is not" state the
                # crash path exists to prevent, reached without an
                # exception, so it gets the same outcome.
                self.crashed = RuntimeError(
                    "lifespan task returned after startup.complete without a shutdown "
                    "request; its context and resources are already gone"
                )
                logger.error("%s", self.crashed)
                self.on_crash()
            if not self._shutdown.done():
                self._shutdown.set_result(None)

        self._task = loop.create_task(_run())
        self._queue.put_nowait({"type": "lifespan.startup"})
        loop.run_until_complete(self._startup)  # raises on startup.failed
        if self.crashed is not None:
            # Crashed in the same breath as startup.complete: the future
            # was already resolved, so the wait above saw success.
            raise RuntimeError("lifespan task crashed during startup") from self.crashed

    def shutdown(self, timeout: float = 10.0) -> None:
        self._shutdown_requested = True
        if not self.enabled or self._startup_failed or self._task is None or self._task.done():
            # Never started, or already over -- including an app that
            # reported startup.failed: uvicorn does not send it
            # lifespan.shutdown either, and nothing was started to stop.
            return
        self._queue.put_nowait({"type": "lifespan.shutdown"})
        try:
            self.loop.run_until_complete(
                asyncio.wait_for(asyncio.shield(self._shutdown), timeout=timeout)
            )
        except (TimeoutError, asyncio.TimeoutError):
            logger.warning("lifespan shutdown did not complete within %ss", timeout)
        except RuntimeError:
            # The loop was stopped under the wait: a forced exit.
            logger.warning("lifespan shutdown interrupted")


class _Shutdown:
    """Where every request to stop a worker goes, and what it means now.

    A stop comes from a signal, from the supervisor (a STOP frame, or EOF
    on the control channel or the lifeline: the supervisor is gone), from
    a lifespan task that died while serving, or from the application
    calling ``loop.stop()`` itself. Only the first request starts the
    shutdown; later ones never cut it short. The stop handlers used to be
    put back -- SIG_DFL, in a pool worker -- before the drain, so the
    second SIGTERM a group-wide stop delivers (Ctrl-C reaching the
    terminal's whole process group; systemd's default
    KillMode=control-group: once from outside, once forwarded by the
    supervisor) killed workers mid-drain. On a busy 4-worker pool
    lifespan.shutdown then ran in 0-1 of 4 workers and every in-flight
    request failed, while the supervisor exited 0.

    Only a person repeating an interrupt escalates, and only in a
    single-process server (uvicorn's "CTRL+C to force quit"): during
    startup it abandons the startup, during the drain it stops waiting for
    in-flight requests, during lifespan shutdown it stops waiting for the
    hook. A repeated SIGTERM never escalates -- an orchestrator escalates
    with SIGKILL on its own clock -- and nothing does inside a pool
    worker, whose deadline the supervisor owns.
    """

    __slots__ = ("loop", "interactive", "phase", "reason", "hurry", "abandoned")

    def __init__(self, loop, *, interactive: bool):
        self.loop = loop
        self.interactive = interactive
        # "starting" -> "serving" -> "draining" -> "closing" -> "closed"
        self.phase = "starting"
        self.reason = None
        self.hurry = False  # stop waiting for in-flight requests
        self.abandoned = False  # the lifespan startup was given up on

    def request(self, reason: str) -> None:
        if reason == "supervisor" and self.phase == "starting" and not self.abandoned:
            # The supervisor is gone, and with it whoever would have
            # enforced `grace` on a startup that does not finish (one
            # retrying a database that is down): give the startup up. Left
            # to finish, the worker lived on as an orphan for as long as
            # the startup hung -- for good, if it never returned.
            self.abandoned = True
            self.loop.stop()
        if self.reason is not None:
            return
        self.reason = reason
        if self.phase == "serving":
            self.loop.stop()

    def on_signal(self, signum: int) -> None:
        if self.reason is None:
            self.request("signal")
        elif self.interactive and signum in _INTERRUPT_SIGNALS:
            if self.phase == "starting":
                self.abandoned = True
                self.loop.stop()
            elif self.phase in ("serving", "draining"):
                self.hurry = True
            elif self.phase == "closing":
                self.loop.stop()


def _allowed_cpus() -> list[int]:
    """The CPUs this process may run on: its affinity mask (taskset, a
    container's cpuset), not the machine's CPU count."""
    if hasattr(os, "sched_getaffinity"):
        try:
            cpus = sorted(os.sched_getaffinity(0))
        except OSError:
            cpus = []
        if cpus:
            return cpus
    return list(range(os.cpu_count() or 1))


def _cgroup_cpu_limit(root: str = "/sys/fs/cgroup") -> int | None:
    """The CPUs a cgroup CPU quota allows, rounded up; None for no quota
    or nothing readable. cgroup v2's ``cpu.max`` ("max 100000" or
    "<quota> <period>"), else v1's ``cpu.cfs_quota_us`` (-1: none) over
    ``cpu.cfs_period_us``. Read at the mount a container sees as its own."""
    def read(path):
        try:
            with open(path) as f:
                return f.read().split()
        except (OSError, ValueError):
            return None

    fields = read(os.path.join(root, "cpu.max"))
    if fields and len(fields) == 2:
        quota, period = fields
    else:
        quota = read(os.path.join(root, "cpu", "cpu.cfs_quota_us"))
        period = read(os.path.join(root, "cpu", "cpu.cfs_period_us"))
        if not quota or not period:
            return None
        quota, period = quota[0], period[0]
    try:
        quota, period = int(quota), int(period)
    except ValueError:
        return None  # "max": no quota
    if quota <= 0 or period <= 0:
        return None
    return max(1, -(-quota // period))


def _worker_count(workers: int) -> int:
    """``workers=0``: one per CPU the process may use. os.cpu_count() counts
    the machine, so `taskset -c 2,3 ... -w 0` started four workers on a
    four-CPU box, two of them on CPUs the operator had excluded. A CPU
    quota caps it too: a container limited to 2 CPUs on a 64-CPU host saw
    64 CPUs in its affinity mask, and 64 workers then shared 2 CPUs' time
    -- each one's memory, and all of them preempting each other."""
    if workers > 0:
        return workers
    n = len(_allowed_cpus())
    quota = _cgroup_cpu_limit() if sys.platform.startswith("linux") else None
    if quota is not None and quota < n:
        logger.info("cadeloop: workers=0 -> %d (CPU quota), of %d CPUs in the affinity mask", quota, n)
        n = quota
    return n


def serve(
    app,
    host: str = "127.0.0.1",
    port: int = 8000,
    *,
    workers: int = 1,
    backend: str = "auto",
    ssl=None,
    latency_mode: str = "balanced",
    access_log: bool = False,
    access_log_tap=None,
    **cfg,
):
    """Serve an ASGI 3.0 application on the native HTTP engine (R-101).

    Blocks until stopped (SIGINT/SIGTERM or ``loop.stop()`` from a
    handler). ``app`` may be a callable or a ``"module:attribute"`` spec.
    ``workers`` > 1 forks a supervised worker pool (§8, R-090..R-093);
    ``workers=0`` means one per CPU the process may run on.

    ``access_log_tap``: a callable (or its ``"module:callable"`` spec)
    given, once per loop tick, the list of requests that finished in it
    as ``(client, method, target, status, duration_ms)`` tuples.
    """
    tap = None
    if access_log_tap is not None:
        if isinstance(access_log_tap, str):
            cfg["access_log_tap"] = access_log_tap
        elif callable(access_log_tap):
            tap = access_log_tap
        else:
            raise TypeError(
                "access_log_tap must be a callable or a 'module:callable' string, "
                f"got {type(access_log_tap).__name__}"
            )
    config = Config(
        workers=workers,
        backend=backend,
        latency_mode=latency_mode,
        access_log=access_log,
        **cfg,
    )
    if tap is not None:
        # Carried on the Config object, which every worker entry point is
        # handed: a forked worker inherits the callable as it is. It is
        # not a field, so it is not in what a spawned worker is sent (see
        # the spawn-model check below).
        config._access_log_tap = tap
    if config.access_log_file not in (None, "-"):
        # Fail here, before any worker starts or the application's
        # startup runs, if the log cannot be written where it was asked.
        with open(config.access_log_file, "ab"):
            pass
    if ssl is not None:
        import ssl as _ssl_mod

        if not isinstance(ssl, _ssl_mod.SSLContext):
            raise TypeError(f"ssl must be an ssl.SSLContext, got {type(ssl).__name__}")
        # The engine speaks HTTP/1.1 only. A context built for a
        # general-purpose server usually advertises h2 as well, and a
        # client that prefers it would negotiate h2 successfully and then
        # have every request rejected as malformed -- a working TLS
        # handshake followed by a server that looks broken. SSLContext
        # exposes no way to read the list back, so the only way to know
        # what it advertises is to set it. (The engine also refuses an
        # unsupported ALPN selection at handshake time, which covers the
        # contexts that reach it without passing through here.)
        ssl.set_alpn_protocols(["http/1.1"])
    if config.ssl_certfile is not None:
        if ssl is not None:
            raise ValueError("pass ssl= (an SSLContext of your own) or ssl_certfile, not both")
        # Built here so a missing or unreadable file fails before any
        # worker starts or the application's startup runs. Forked workers
        # inherit it; spawned ones build their own from the same settings
        # (_serve_single), which is what lets HTTPS cross a spawn boundary
        # that an SSLContext cannot.
        ssl = _server_tls(config)
    n = _worker_count(config.workers)
    spawn = n > 1 and not hasattr(os, "fork")
    app_spec = app if isinstance(app, str) else None
    if app_spec is not None and spawn:
        _check_app_spec(app_spec)  # the workers import it; the supervisor never serves
    else:
        if app_spec is not None:
            app = load_app(app_spec)
        if not callable(app):
            raise TypeError(f"ASGI app must be callable, got {app!r}")

    if n > 1:
        if hasattr(os, "fork"):
            return _serve_multi(app, host, port, config, n, ssl_ctx=ssl)
        if ssl is not None and config.ssl_certfile is None:
            raise ValueError(
                "workers > 1 with ssl requires the fork worker model "
                "(an SSLContext cannot cross a spawn boundary); use "
                "ssl_certfile/ssl_keyfile instead, run one worker, or "
                "terminate TLS upstream"
            )
        if tap is not None:
            raise ValueError(
                f"workers={n} on this platform needs access_log_tap as a "
                "'module:callable' string, not a callable -- spawned workers "
                "import it, as they import the app"
            )
        if app_spec is not None:
            # Fork-free model (R-090): the supervisor owns the listener and
            # the accept loop and hands each ACCEPTED connection to a
            # worker. The listener itself never crosses the boundary — see
            # ADR-25 for why sharing it cannot work on Windows.
            return _serve_multi_spawn(app_spec, host, port, config, n)
        # Spawned workers re-import the app, so a bare callable cannot
        # cross the process boundary (uvicorn has the same rule). Matches
        # the ssl+workers>1 precedent above: fail loudly rather than
        # silently running 1 worker when workers=N was explicitly asked
        # for — a warning buried in logs reads as "scaling isn't working"
        # instead of the actual, easy-to-fix configuration mistake.
        raise ValueError(
            f"workers={n} on this platform requires an app import string "
            '("module:attribute"), not a bare callable — spawned workers '
            "re-import the app, so it cannot cross the process boundary. "
            "Pass app as a string, or workers=1 to run a single process "
            "with the callable as given."
        )
    _serve_single(app, host, port, config, ssl_ctx=ssl)


_CLIENT_AUTH = {0: "none", 1: "optional", 2: "required"}


def _server_tls(config: Config):
    """What the engine terminates HTTPS with when cadeloop loads the
    certificate itself (ADR-51): a rustls configuration, or with
    ``tls_backend="openssl"`` (or a build without rustls) an SSLContext
    made from the same files. Either way ALPN offers only http/1.1."""
    keyfile = config.ssl_keyfile or config.ssl_certfile
    if config.tls_backend == "rustls":
        if getattr(_core, "HAS_RUSTLS", False):
            return _core.rustls_server_config(
                config.ssl_certfile,
                keyfile,
                ca_certs=config.ssl_ca_certs,
                client_auth=_CLIENT_AUTH[config.ssl_cert_reqs],
            )
        logger.warning("cadeloop: this build has no rustls; serving HTTPS with OpenSSL")
    import ssl as _ssl_mod

    ctx = _ssl_mod.SSLContext(_ssl_mod.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(config.ssl_certfile, keyfile, password=config.ssl_keyfile_password)
    if config.ssl_ca_certs is not None:
        ctx.load_verify_locations(config.ssl_ca_certs)
    ctx.verify_mode = _ssl_mod.VerifyMode(config.ssl_cert_reqs)
    ctx.set_alpn_protocols(["http/1.1"])
    return ctx


def _bind_candidates(host, port):
    """Bind addresses the native listener will accept, in preference order.

    ``http_listen`` parses its host with Rust's ``IpAddr``, so a name --
    ``localhost``, or any DNS host -- was rejected outright with
    ``ValueError: invalid IP address``. Only the spawn supervisor resolved
    anything, so ``serve(app, host="localhost")`` and the equivalent CLI
    invocation failed at startup on every other worker model.

    Returns ``(ip, flowinfo, scope_id)`` triples: getaddrinfo is also what
    carries the scope of a link-local address (``fe80::1%eth0``), which
    the listener needs as separate sockaddr fields.
    """
    if host is None or host == "":
        # asyncio spells "every interface" as None; the native listener
        # binds one socket, so name the family explicitly.
        host = "0.0.0.0"
    infos = _socket.getaddrinfo(host, port, type=_socket.SOCK_STREAM, flags=_socket.AI_PASSIVE)
    out = []
    for family, _t, _p, _canon, sockaddr in infos:
        if family == _socket.AF_INET:
            cand = (sockaddr[0], 0, 0)
        elif family == _socket.AF_INET6:
            cand = (sockaddr[0], sockaddr[2] if len(sockaddr) > 2 else 0,
                    sockaddr[3] if len(sockaddr) > 3 else 0)
        else:
            continue
        if cand not in out:
            out.append(cand)
    if not out:
        raise OSError(f"getaddrinfo returned no bindable address for {host!r}:{port}")
    return out


def _listen_all(loop, host, port, app, lifespan, config: Config, *, reuse_port, ssl_ctx):
    """Listen on every address the host resolves to, as create_server does.

    Returns ``(listener ids, first bound address)``. Stopping at the first
    candidate that bound left a name resolving to several addresses with
    ONE listener: ``serve(host="localhost")`` on a dual-stack host (::1
    resolves first) refused every client of 127.0.0.1. An address the host
    cannot use at all is skipped -- ::1 with IPv6 disabled -- but any other
    failure (the port taken, no permission) is the caller's error, not a
    reason to quietly serve on fewer addresses. With port 0, the later
    addresses take the port the first one got, so one server is one port.
    """
    lids = []
    first = None
    skipped = None
    try:
        for ip, flowinfo, scope_id in _bind_candidates(host, port):
            want = first[1] if (port == 0 and first is not None) else port
            try:
                lid, bound, _fd = loop._core.http_listen(
                    ip,
                    want,
                    app,
                    loop,
                    state=lifespan.state,
                    reuse_port=reuse_port,
                    accept_pool=config.accept_pool,
                    eager=config.eager_tasks,
                    max_header_bytes=config.max_header_bytes,
                    max_headers=config.max_headers,
                    max_url=config.max_url,
                    max_body=config.max_body,
                    request_line_timeout=config.request_line_timeout,
                    keepalive_idle=config.keepalive_idle,
                    tls=ssl_ctx,
                    flowinfo=flowinfo,
                    scope_id=scope_id,
                    ws_ping_interval=config.ws_ping_interval,
                    ws_ping_timeout=config.ws_ping_timeout,
                )
            except OSError as exc:
                code = _os_errno(exc)
                if code in _UNUSABLE_ADDRESS_ERRNOS or (want != port and code in _ADDRINUSE_ERRNOS):
                    skipped = exc
                    continue
                raise
            lids.append(lid)
            if first is None:
                first = bound
    except BaseException:
        for lid in lids:
            loop._core.listener_close(lid)
        raise
    if not lids:
        raise skipped
    return lids, first


def _current_event_loop():
    """The loop set_event_loop() last installed in this thread (or None),
    read without get_event_loop()'s side effects: it creates a loop, or
    warns, when there is none."""
    local = getattr(asyncio.get_event_loop_policy(), "_local", None)
    return getattr(local, "_loop", None)


def _install_stop_handlers(loop, shutdown, prior: dict) -> list:
    """Route SIGINT/SIGTERM (and SIGBREAK) to ``shutdown``; returns what was
    installed, with the handler each one replaced recorded in ``prior``."""
    if threading.current_thread() is not threading.main_thread():
        return []  # CPython delivers signals to the main thread only
    installed = []
    for sig in _STOP_SIGNALS:
        try:
            current = _signal.getsignal(sig)
        except (OSError, ValueError):
            continue
        if sig in _INTERRUPT_SIGNALS and current is _signal.SIG_IGN:
            # An inherited SIG_IGN is a decision made upstream: a
            # background job, nohup, or a pool worker whose supervisor
            # handles Ctrl-C and forwards a TERM. CPython leaves SIGINT
            # alone at startup in that case; overriding it here made every
            # Ctrl-C reach a pool worker twice, from the terminal and from
            # its supervisor.
            continue
        try:
            loop.add_signal_handler(sig, shutdown.on_signal, sig)
        except (NotImplementedError, RuntimeError, ValueError):
            continue
        prior[sig] = current
        installed.append(sig)
    return installed


def _restore_stop_handlers(loop, installed, prior: dict) -> None:
    """Put the embedder's handlers back -- after the drain and the lifespan
    shutdown, never before (see _Shutdown) -- each in one step: the loop's
    handler is swapped for the previous one, with no moment at the default
    in between.

    It used to go through remove_signal_handler(), which resets to SIG_DFL,
    and then install the previous handler, with the signal blocked around
    the two calls. That covered the calling thread. The kernel hands a
    signal sent to the process to any thread that has it unblocked -- an
    executor's, anyio's -- and a stop that arrived in between killed the
    process.
    """
    for sig in installed:
        previous = prior.get(sig)
        swapped = False
        if previous is not None:
            try:
                _signal.signal(sig, previous)
                swapped = True
            except (OSError, ValueError, TypeError):
                pass
        if swapped:
            # The loop forgets its handler; the disposition is already set.
            loop._signal_handlers.pop(sig, None)
            continue
        # (None: a handler installed from C, which Python cannot put back.)
        try:
            loop.remove_signal_handler(sig)
        except (NotImplementedError, RuntimeError, ValueError):
            pass


def _watch_lifeline(loop, fd, shutdown) -> None:
    """Stop when the supervisor dies: it holds the only write end of the
    lifeline pipe, so its death -- SIGKILL, the OOM killer -- is EOF here.
    Fork workers had no way to notice, and kept serving the port for good."""

    def readable():
        try:
            data = os.read(fd, 64)
        except BlockingIOError:
            return
        except OSError:
            data = b""
        if not data:
            loop.remove_reader(fd)
            shutdown.request("supervisor")

    loop.add_reader(fd, readable)


def _serve_single(
    app,
    host,
    port,
    config: Config,
    *,
    reuse_port: bool = False,
    worker_id=None,
    control_channel=None,
    ssl_ctx=None,
    ready_fd=None,
    lifeline_fd=None,
    unblock_signals=None,
    gc_inherited: bool = False,
):
    """One worker: loop + lifespan + native listener (the M2 path).

    ``control_channel``: set for a spawn-model worker (R-090). Such a
    worker never listens — the supervisor owns the accept loop and hands
    over already-accepted connections, which this process adopts into its
    own completion port. b"STOP" (or EOF, a dead supervisor) drains it.
    See ADR-25 for why the listener cannot simply be shared instead.

    Fork-model workers also pass ``lifeline_fd`` (EOF: the supervisor is
    gone), ``unblock_signals`` (the stop signals the fork kept blocked until
    this worker's own handlers are in place) and ``gc_inherited`` (the
    supervisor froze the inherited heap before forking).

    Returns why it stopped: ``"app"`` (the application stopped the loop
    itself), ``"signal"``, ``"supervisor"`` or ``"lifespan"``.
    """
    if ssl_ctx is None and config.ssl_certfile is not None:
        # A spawned worker: the supervisor's TLS object cannot be sent
        # across, so each worker builds its own from the same files.
        ssl_ctx = _server_tls(config)
    loop = Loop(
        backend=config.backend,
        spin_us=config.spin_us,
        adaptive_spin=config.adaptive_spin,
        high_water=config.write_high_water,
        low_water=config.write_low_water,
        accept_pool=config.accept_pool,
        rio_cq_size=config.rio_cq_size,
        rio_rq_recv=config.rio_rq_recv,
        rio_rq_send=config.rio_rq_send,
        dns_cache=config.dns_cache,
        dns_cache_ttl=config.dns_cache_ttl,
        resolver_threads=config.resolver_threads,
        tfo=config.tfo,
        loopback_fast_path=config.loopback_fast_path,
        # True means "not turned off": the environment may still turn it off.
        native_tls=None if config.native_tls else False,
    )
    # Restored on the way out: serve() is an ordinary callable, and setting
    # None left an embedder's own current loop gone after it returned.
    prev_loop = _current_event_loop()
    asyncio.set_event_loop(loop)
    lifespan = _Lifespan(app, loop)
    shutdown = _Shutdown(loop, interactive=worker_id is None)
    lifespan.on_crash = lambda: shutdown.request("lifespan")
    lids = []
    stats_lid = None
    access_log = None
    native_log = False
    hook = None
    installed_signals = []
    prior_handlers: dict = {}
    served = False
    # What the collector looked like before we touched it, so the finally
    # can put it back exactly -- and only what WE changed.
    gc_was_enabled = gc.isenabled()
    gc_thresholds = None  # what gc_threshold replaced, once it has
    gc_froze = False
    gc_watch = None
    try:
        # Stop signals are handled from the start, so one that lands during
        # lifespan startup lets the startup finish and then shuts down
        # cleanly (uvicorn's order) instead of killing the worker with its
        # resources half built.
        installed_signals = _install_stop_handlers(loop, shutdown, prior_handlers)
        if lifeline_fd is not None:
            # A forked worker is not handing the process back to anyone:
            # it flushes and exits when this returns. So what follows the
            # shutdown is "ignore", not the SIG_DFL it started with. A stop
            # reaches a worker more than once -- the supervisor forwards it
            # and says it again before it waits, a group-wide stop adds its
            # own -- and one that landed between the handlers coming off
            # and the exit killed the worker with its buffered output
            # unflushed and its logging handlers unclosed.
            for sig in installed_signals:
                prior_handlers[sig] = _signal.SIG_IGN
        if unblock_signals:
            # Held since before the fork (see _spawn_worker): one that
            # arrived in between is delivered now, to the handler above.
            _signal.pthread_sigmask(_signal.SIG_UNBLOCK, unblock_signals)
        if lifeline_fd is not None:
            _watch_lifeline(loop, lifeline_fd, shutdown)
        try:
            lifespan.startup()
        except RuntimeError:
            if not shutdown.abandoned:
                raise
            lifespan.abandoned = True
            logger.warning("lifespan startup interrupted")
        if shutdown.reason is None:
            if control_channel is not None:
                # Spawn-model worker: nothing to bind. Connections arrive over
                # the channel already accepted (R-090 / ADR-25).
                bound = None
                threading.Thread(
                    target=_channel_pump,
                    args=(
                        control_channel,
                        loop,
                        _make_adopter(loop, app, config, lifespan, ssl_ctx),
                        shutdown,
                    ),
                    daemon=True,
                ).start()
            else:
                lids, bound = _listen_all(
                    loop, host, port, app, lifespan, config, reuse_port=reuse_port, ssl_ctx=ssl_ctx
                )
            if config.immediate_flush:
                loop._core.set_immediate_flush(True)
            if config.ws_compression:
                loop._core.set_ws_compression(True)
            hook = _RequestHook(loop)
            if config.access_log:
                access_log = _AccessLog(logging.getLogger("cadeloop.access"))
                hook.attach_access_log(access_log)
            native_log = _open_native_access_log(loop, config)
            if config.stats_endpoint is not None and worker_id in (None, 0):
                stats_lid, _ = _start_stats_endpoint(loop, config.stats_endpoint, worker_id)
            _arm_timeout_sweep(loop, config)
            gc_froze = _gc_after_startup(config, inherited=gc_inherited)
            if config.gc_threshold is not None:
                gc_thresholds = gc.get_threshold()
                gc.set_threshold(config.gc_threshold, *gc_thresholds[1:])
            gc_watch = _GcWatch(loop, refreeze=gc_froze and config.gc_mode == "refreeze")
            loop._gc_watch = gc_watch
            if gc_froze and config.warmup > 0:
                hook.count_requests(config.warmup, _freeze_warm_heap)
            hook.start()
            shown = bound if bound else (host, port)
            who = f"worker {worker_id} " if worker_id is not None else ""
            logger.info("cadeloop %sserving on http://%s:%s", who, shown[0], shown[1])
            served = True
            shutdown.phase = "serving"
            if ready_fd is not None:
                # Tells the supervisor this worker reached the serving
                # state, so a death from here on is a crash rather than a
                # failure to start. Written here and nowhere earlier:
                # everything above (bind, lifespan startup, listener setup)
                # is precisely what "not ready" has to cover. The pipe
                # stays open: _spawn_worker reports how the worker ended.
                try:
                    os.write(ready_fd, b"R")
                except OSError:
                    pass
            if shutdown.reason is None:  # asked to stop while setting up
                try:
                    _serve_in_root_task(loop)
                except KeyboardInterrupt:
                    # Only reachable when no SIGINT handler could be
                    # installed (a thread other than the main one).
                    shutdown.request("signal")
            if shutdown.reason is None:
                shutdown.reason = "app"  # the application stopped the loop
        if lifespan.crashed is not None:
            # Raised inside the try, so the drain and teardown below still
            # run -- in-flight requests finish, then the caller (or the
            # supervisor, which restarts on a non-zero exit) learns the
            # worker is not serviceable.
            raise RuntimeError(
                "lifespan task crashed; worker stopped serving"
            ) from lifespan.crashed
        return shutdown.reason
    finally:
        shutdown.phase = "draining"
        started = time.monotonic()
        try:
            for lid in lids:
                loop._core.listener_close(lid)
            if stats_lid is not None:
                loop._core.listener_close(stats_lid)
            if served:
                # Not the whole grace budget: the supervisor SIGKILLs
                # `grace` after shutdown begins, and lifespan.shutdown()
                # below needs a slice of it -- a drain that spends all of
                # the budget means the app's cleanup hook never runs.
                _drain_connections(loop, _drain_budget(config.grace), shutdown)
                # What the drain could not finish is cancelled before
                # lifespan.shutdown (uvicorn's order; the ASGI spec sends it
                # once connections are closed). Left to _finalize_loop, the
                # handlers ran on while the shutdown hook closed the pools
                # and clients they were still using.
                _cancel_requests(loop, min(1.0, (config.grace - (time.monotonic() - started)) / 4))
            if hook is not None:
                hook.stop()
            if access_log is not None:
                access_log.close()
            if native_log:
                _close_native_access_log(loop)
            shutdown.phase = "closing"
            if not shutdown.abandoned:
                # Whatever is left of `grace`: a fixed 10s cut a slow hook
                # off with most of a long budget unspent, and ran a short
                # budget past the supervisor's SIGKILL.
                lifespan.shutdown(timeout=max(0.25, config.grace - (time.monotonic() - started)))
            _finalize_loop(loop, config.grace - (time.monotonic() - started))
        finally:
            if lifeline_fd is not None:
                try:
                    loop.remove_reader(lifeline_fd)
                except (OSError, ValueError, RuntimeError):
                    pass
            _restore_stop_handlers(loop, installed_signals, prior_handlers)
            # serve() is an ordinary callable: it returns, and the process
            # carries on. Leaving the collector as we reconfigured it made
            # every object alive at startup permanently uncollectable for
            # the rest of that process -- including the caller's, and
            # including cycles created before serve() and dropped after it.
            if gc_watch is not None:
                gc_watch.close()
            if gc_froze:
                gc.unfreeze()
            if gc_thresholds is not None:
                gc.set_threshold(*gc_thresholds)
            if gc_was_enabled and not gc.isenabled():
                gc.enable()
            elif not gc_was_enabled and gc.isenabled():
                gc.disable()
            loop.close()
            asyncio.set_event_loop(prev_loop)
            shutdown.phase = "closed"


def _serve_in_root_task(loop) -> None:
    """run_forever(), with a root task for anyio.

    anyio pools the worker threads behind to_thread.run_sync -- FastAPI's
    plain `def` routes and sync dependencies -- under a "root task": the
    one run_until_complete() drives, else the calling task itself. Under a
    bare run_forever() there was none, so each request's own task was its
    root: every request that offloaded work started a worker thread and
    stopped it again when it finished (200 requests, 200 threads; uvicorn,
    which serves inside asyncio.run(), starts 1).

    The task waits for nothing and stays pending past the drain, so the
    workers stay pooled while requests are still finishing; _finalize_loop
    cancels it with the other tasks left over, which is what releases them.
    """

    async def serving():
        await loop.create_future()

    root = loop.create_task(serving(), name="cadeloop.serve")
    # What run_until_complete() attaches, and what anyio looks for -- without
    # run_until_complete()'s RuntimeError when loop.stop() ends serving.
    root.add_done_callback(_run_until_complete_cb)
    try:
        loop.run_forever()
    finally:
        root.remove_done_callback(_run_until_complete_cb)


# What `gc.get_freeze_count()` can read without anybody having called
# `gc.freeze()`. CPython 3.12's collector moves immortal objects -- the
# constants of the interpreter's built-in frozen modules, 375 tuples in
# 3.12.3 and 3.12.13 alike -- into the permanent generation on every full
# collection, so there the count is never zero for long; 3.11 and 3.13
# keep nothing there. A real freeze is of another size: `gc.freeze()` as
# the first statement of a bare interpreter takes more than 4,000 objects.
_FROZEN_BY_THE_INTERPRETER = 2048 if sys.version_info[:2] == (3, 12) else 0


def _caller_froze_the_heap() -> bool:
    """Has somebody other than the interpreter itself put objects in the
    permanent generation?"""
    return gc.get_freeze_count() > _FROZEN_BY_THE_INTERPRETER


def _gc_after_startup(config: Config, *, inherited: bool) -> bool:
    """R-075: tune the collector once startup is done. True when this froze
    the heap, which the caller must unfreeze on the way out.

    ``inherited``: a pool worker whose supervisor froze the heap before
    forking (see _freeze_for_fork). Those objects are the supervisor's, so
    they are no reason to skip freezing the worker's own -- and with them
    already in the permanent generation, the collection here only walks
    what the worker allocated itself.
    """
    if config.gc_mode in ("freeze", "refreeze"):
        gc.collect()
        # gc.unfreeze() is all-or-nothing, so it cannot separate our
        # startup heap from a permanent generation the caller built
        # themselves. Freezing anyway and skipping the unfreeze -- which
        # is what this did when the restore was first added -- just moves
        # the leak: our objects join theirs and stay there. With no way to
        # undo it, the honest choice is not to do it: skip the optimization
        # and leave the caller's policy alone.
        if inherited or not _caller_froze_the_heap():
            gc.freeze()
            return True
        logger.info(
            "gc_mode='freeze' skipped: %d objects were already frozen by the "
            "caller, and gc.unfreeze() could not later separate ours from theirs",
            gc.get_freeze_count(),
        )
    elif config.gc_mode == "disable":
        gc.collect()
        gc.disable()
    return False


class _GcWatch:
    """Times every garbage collection of the process, and with
    ``gc_mode="refreeze"`` keeps the old generation out of the next ones.

    What it is for, in numbers measured on this server (ADR-43; one
    worker, a handler building 5,000 records per request, 100 requests/s):

    * A handler that allocates and frees -- the ordinary case -- hardly
      involves the collector at all: 100,000 FastAPI requests ran two
      generation-0 passes, because reference counting frees what a
      request made and the collector's counter never climbs.
    * A handler that builds thousands of objects runs young collections
      (about 5% of its time), and a full one about ten times a second. A
      full collection walks every tracked object that is not frozen.
      With 400,000 objects built *after* startup -- a cache, a loaded
      dataset -- each took 70-95 ms: half the CPU in the collector, and a
      median latency of 115 ms where it should be 7.

    ``freeze`` (the default) freezes what exists at startup and after
    ``warmup`` requests, which covers state built by then. ``refreeze``
    also freezes after any full collection that took longer than
    ``SLOW``: what survived a full collection is live, so it joins the
    permanent generation and the next full collection walks only what
    was made since. Same workload: median 7.1 ms, 6% of time in the
    collector. The price is the one ``gc.freeze()`` always has, paid
    again each time: a reference cycle among frozen objects that later
    dies is never reclaimed (objects freed by reference counting -- most
    -- still are). That is why it is a choice and not the default.

    The timings are kept in every mode and served with the stats; a full
    collection slower than ``WARN`` is also logged, at most once a
    minute, since it is a pause of the whole worker that nothing else
    reports.
    """

    SLOW = 0.010
    WARN = 0.050
    WARN_EVERY = 60.0

    def __init__(self, loop, *, refreeze: bool):
        self._loop = loop
        self._refreeze = refreeze
        self._started = 0.0
        self._warned = float("-inf")  # time.monotonic() of the last warning
        self.collections = [0, 0, 0]
        self.seconds = [0.0, 0.0, 0.0]
        self.longest = [0.0, 0.0, 0.0]
        self.refreezes = 0
        gc.callbacks.append(self._on_gc)

    def close(self) -> None:
        with contextlib.suppress(ValueError):
            gc.callbacks.remove(self._on_gc)

    def _on_gc(self, phase, info) -> None:
        # Runs on whichever thread's allocation started the collection,
        # inside it: keep to arithmetic, and hand anything else to the
        # loop's thread.
        if phase == "start":
            self._started = time.perf_counter()
            return
        took = time.perf_counter() - self._started
        gen = info["generation"]
        self.collections[gen] += 1
        self.seconds[gen] += took
        if took > self.longest[gen]:
            self.longest[gen] = took
        if gen == 2 and took >= self.SLOW:
            with contextlib.suppress(RuntimeError):  # the loop is closed
                self._loop.call_soon_threadsafe(self._after_slow_full_collection, took)

    def _after_slow_full_collection(self, took: float) -> None:
        if self._refreeze:
            # Everything that survived it is live: out of the collector's
            # way, so the next full collection does not walk it again.
            # This runs a loop callback or more after that collection,
            # though, and gc.freeze() takes every generation as it is by
            # then: whatever was made since, reference cycles that are
            # already garbage among it, was kept for good (80 dead
            # request objects after 139 refreezes, measured; 9 with this).
            # So the young generations are collected first, as
            # _freeze_warm_heap collects first -- generation 1, which
            # walks only what was made since, and which _on_gc does not
            # take for a slow full collection. (What the 9 were: objects
            # of the request the full collection interrupted, alive then,
            # garbage a moment later: the price every freeze has.)
            gc.collect(1)
            gc.freeze()
            self.refreezes += 1
            return
        now = time.monotonic()
        if took >= self.WARN and now - self._warned >= self.WARN_EVERY:
            self._warned = now
            logger.warning(
                "a full garbage collection paused this worker for %.0f ms. It walks every "
                "tracked object created since startup; gc_mode='refreeze' keeps what survives "
                "one out of the next (see the README on garbage collection)",
                took * 1e3,
            )

    def snapshot(self) -> dict:
        return {
            "collections": list(self.collections),
            "pause_ms_total": [round(s * 1e3, 3) for s in self.seconds],
            "pause_ms_longest": [round(s * 1e3, 3) for s in self.longest],
            "refreezes": self.refreezes,
            "frozen_objects": gc.get_freeze_count(),
            # What the counts above are relative to: gc_threshold raises
            # the first, and with it how rarely generation 0 is collected.
            "thresholds": list(gc.get_threshold()),
        }


def _freeze_warm_heap() -> None:
    """R-075 ``warmup``: freeze again once the first requests have built
    what applications build lazily -- route and template caches, compiled
    statements, validators. Frozen only at startup, those stayed in the
    oldest generation and every full collection walked them again."""
    gc.collect()
    gc.freeze()


def _drain_budget(grace):
    """Portion of the grace budget the connection drain may spend. The
    rest is reserved for the application's lifespan.shutdown hook, which
    runs after the drain but before the supervisor's SIGKILL deadline: a
    quarter of the budget, capped at 5 seconds -- enough for typical
    pool/client teardown without starving the drain."""
    return max(0.0, grace - min(5.0, grace * 0.25))


def _drain_connections(loop, grace, shutdown=None):
    """R-092: let in-flight requests finish before the loop is closed.

    ``loop.close()`` cancels every pending operation, so going straight
    there from ``run_forever()`` truncated whatever was mid-response --
    ``grace`` was honored between *workers* but never inside one. The
    listener is already closed when this runs, so the connection set only
    shrinks: the native side ends keep-alive on every connection (each
    then closes as its response completes), closes the ones that are idle
    right now, and sends a 1012 close frame to live WebSockets, which is
    what keeps them from waiting out the whole deadline.
    """
    if grace <= 0 or loop.is_closed() or (shutdown is not None and shutdown.hurry):
        return
    busy = loop._core.http_begin_shutdown()
    if not busy:
        return
    logger.info("cadeloop: draining %d connection(s), grace=%ss", busy, grace)
    deadline = loop.time() + grace
    pending = None

    def poll():
        nonlocal pending
        pending = None
        if (
            loop._core.http_connection_count() + loop._core.http_detached_count() == 0
            or loop.time() >= deadline
            or (shutdown is not None and shutdown.hurry)
        ):
            loop.stop()
        else:
            pending = loop.call_later(0.02, poll)

    pending = loop.call_soon(poll)
    try:
        loop.run_forever()
    except KeyboardInterrupt:
        # A second interrupt during the drain means "now", not "later".
        return
    finally:
        # Stopped by anything but poll itself (an interrupt, the app's own
        # loop.stop()), the poll still armed would stop whatever runs the
        # loop next: request cancellation, lifespan shutdown, finalizing.
        if pending is not None:
            pending.cancel()
    left = loop._core.http_connection_count()
    if left:
        logger.warning(
            "cadeloop: %d connection(s) still open after grace=%ss - closing", left, grace
        )


def _cancel_requests(loop, budget: float) -> None:
    """Cancel the requests still in flight and give their cleanup up to
    ``budget`` seconds to run. At least one pass runs, so the cancellation
    is delivered and cleanup that does not await completes; cleanup that
    outlasts the budget carries on alongside lifespan.shutdown."""
    if loop.is_closed():
        return
    drivers = loop._core.http_request_drivers()
    if not drivers:
        return
    for driver in drivers:
        driver.cancel()
    finished = [_when_finished(loop, driver) for driver in drivers]
    try:
        loop.run_until_complete(asyncio.wait(finished, timeout=max(budget, 0.0)))
    except RuntimeError as exc:
        # A forced exit stopped the loop under the wait.
        logger.debug("cadeloop: request cancellation cut short: %r", exc)


def _finalize_loop(loop, budget: float) -> None:
    """What asyncio.run() does before closing its loop, bounded by what is
    left of the grace budget: cancel the tasks the application left
    running and let their cleanup run, finalize async generators, join the
    default executor. Going straight to close() meant a background task's
    ``finally`` (a metrics flusher, a consumer committing its offsets) and
    an async generator's cleanup never ran at all.

    The budget is one deadline for all three. Each stage used to get the
    whole budget, async generators none at all -- one whose cleanup
    awaited held the shutdown for as long as it took -- and on 3.11 a
    cancelled wait for the executor still joined its thread.
    """
    if loop.is_closed():
        return
    # Even at grace=0, one pass to run cleanup that does not await.
    deadline = time.monotonic() + max(budget, 0.25)

    def left() -> float:
        return max(deadline - time.monotonic(), 0.05)

    try:
        tasks = [t for t in asyncio.all_tasks(loop) if not t.done()]
        # The eager engine runs a request without an asyncio Task (R-056),
        # so all_tasks() never lists it: a handler still awaiting here was
        # never cancelled, its cleanup never ran, and close() then dropped
        # it mid-await. Its driver is cancelled with the tasks.
        # Non-eager requests run as asyncio Tasks, which all_tasks() lists
        # already: counted twice, one still running read as two.
        listed = {id(t) for t in tasks}
        drivers = [d for d in loop._core.http_request_drivers() if id(d) not in listed]
        if tasks or drivers:
            for task in tasks:
                task.cancel()
            for driver in drivers:
                driver.cancel()
            finished = [_when_finished(loop, driver) for driver in drivers]
            loop.run_until_complete(asyncio.wait(tasks + finished, timeout=left()))
            for task in tasks:
                if task.done() and not task.cancelled() and task.exception() is not None:
                    loop.call_exception_handler(
                        {
                            "message": "unhandled exception during shutdown",
                            "exception": task.exception(),
                            "task": task,
                        }
                    )
            pending = sum(not t.done() for t in tasks) + sum(not d.done() for d in drivers)
            if pending:
                logger.warning("cadeloop: %d task(s) still running after cancellation", pending)
        # wait_for waits for cancellation to finish. A generator can catch
        # CancelledError in its finally and wait forever. Bound the wait
        # itself, and the wait for the cancellation after it.
        closing = loop.create_task(loop.shutdown_asyncgens())
        done, _ = loop.run_until_complete(asyncio.wait([closing], timeout=left()))
        if done:
            closing.result()
        else:
            closing.cancel()
            # A generator that honors the cancellation takes a few passes of
            # the loop to unwind: the tasks its cleanup awaits first, then
            # its own finally. The executor's shutdown below runs none
            # without an executor, which left that finally unrun and the
            # task above pending when the loop was closed.
            loop.run_until_complete(asyncio.wait([closing], timeout=left()))
            logger.warning("cadeloop: async generator cleanup did not finish in time")
        with warnings.catch_warnings(record=True) as raised:
            warnings.simplefilter("always")
            # A timeout, on every version: 3.11's own path joins the
            # executor's thread even when the wait for it is cancelled.
            loop.run_until_complete(loop.shutdown_default_executor(timeout=left()))
        for w in raised:
            if issubclass(w.category, RuntimeWarning) and "did not finish" in str(w.message):
                # asyncio's warning for this, logged with the rest of shutdown.
                logger.warning("cadeloop: default executor still busy at shutdown; not waited for")
            else:
                warnings.warn_explicit(w.message, w.category, w.filename, w.lineno)
    except (RuntimeError, TimeoutError, asyncio.TimeoutError) as exc:
        # A forced exit stopped the loop under us: close anyway.
        logger.debug("cadeloop: loop finalization cut short: %r", exc)


def _when_finished(loop, driver):
    """A future resolved when an eager request driver finishes: the driver
    is not an asyncio Future, so asyncio.wait() cannot take it as is."""
    fut = loop.create_future()

    def finished(_driver):
        if not fut.done():
            fut.set_result(None)

    driver.add_done_callback(finished)
    return fut


def _start_stats_endpoint(loop, port: int, worker_id):
    """R-141: serve `loop.stats()` as JSON, bound to loopback only.

    Documented in docs/ops.md since M2 but never implemented -- setting
    the option configured nothing and the endpoint was silently absent.

    Bound on one worker only. Every worker binding the same port would
    hand each scrape whichever process the kernel happened to pick,
    making a counter series meaningless; the payload carries `worker` so
    the reader knows whose numbers these are.
    """

    async def stats_app(scope, receive, send):
        if scope["type"] != "http":
            return
        await receive()
        payload = dict(loop.stats())
        payload["worker"] = 0 if worker_id is None else worker_id
        watch = getattr(loop, "_gc_watch", None)
        if watch is not None:
            payload["gc"] = watch.snapshot()
        body = json.dumps(payload).encode()
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [
                    (b"content-type", b"application/json"),
                    (b"cache-control", b"no-store"),
                ],
            }
        )
        await send({"type": "http.response.body", "body": body})

    # max_body=0: the engine buffers a whole request body before the app
    # reaches receive(), and this listener inherited http_listen()'s
    # max_body=None ("no cap") rather than the server's own limit -- so
    # anything able to reach loopback could stream an arbitrarily large
    # POST and exhaust the serving worker. A read-only endpoint needs no
    # body at all.
    lid, bound, _fd = loop._core.http_listen("127.0.0.1", port, stats_app, loop, max_body=0)
    logger.info("cadeloop stats endpoint on http://127.0.0.1:%s", bound[1])
    return lid, bound[1]


# ASGI Path Send (`http.response.pathsend`). A file up to this size is read
# whole, on the loop thread: one read of something almost certainly in the
# page cache, cheaper than the thread hand-off that would avoid it.
_SEND_FILE_INLINE = 256 * 1024
# Anything larger is read this much at a time on a thread of its own pool,
# so that a file that is not in the cache -- or lives on a slow or network
# disk -- never stalls the loop. One megabyte makes the hand-off (about
# 0.1 ms) small against the read and the send it buys.
_SEND_FILE_CHUNK = 1024 * 1024
_send_file_pool = None
_send_file_pool_pid = None


def _file_reader():
    """The threads that read large files being sent. Their own pool, not
    the loop's default executor: an application that fills that with
    blocking work should not thereby stall its downloads."""
    global _send_file_pool, _send_file_pool_pid
    if _send_file_pool is None or _send_file_pool_pid != os.getpid():  # a forked worker makes its own
        from concurrent.futures import ThreadPoolExecutor

        _send_file_pool = ThreadPoolExecutor(max_workers=4, thread_name_prefix="cadeloop-file")
        _send_file_pool_pid = os.getpid()
    return _send_file_pool


def _open_without_waiting(path, flags):
    """open() for a file about to be sent, on the loop's thread. Opening a
    FIFO for reading waits until something opens it for writing -- for
    ever, if nothing does, and the whole loop with it. O_NONBLOCK makes
    that open return at once (the caller then refuses anything that is
    not a regular file) and changes nothing for a regular file. Where the
    flag does not exist (Windows) there is no such open to guard."""
    return os.open(path, flags | getattr(os, "O_NONBLOCK", 0))


async def _send_file(send, path, bodyless=False) -> None:
    """Send the file at ``path`` as the response body: what the engine's
    ``send`` does with an ``http.response.pathsend`` message.

    The contents go out as ordinary ``http.response.body`` messages
    through the same ``send``, so framing, the check against a declared
    content-length, write backpressure and TLS are the ones every body
    gets; each piece is queued by reference, not copied.

    ``bodyless``: the response has no body on the wire (a HEAD request, a
    204 or a 304), so the file is not read at all.
    """
    if bodyless:
        await send({"type": "http.response.body", "body": b""})
        return
    file = open(path, "rb", buffering=0, opener=_open_without_waiting)  # noqa: ASYNC230 - see _SEND_FILE_INLINE
    reading = None
    try:
        status = os.fstat(file.fileno())
        if not stat.S_ISREG(status.st_mode):
            # A pipe, a device, a socket: nothing with a length to send,
            # and nothing a read on the loop's thread may wait for.
            raise OSError(errno.EINVAL, "http.response.pathsend: not a regular file", os.fspath(path))
        size = status.st_size
        if size <= _SEND_FILE_INLINE:
            await send({"type": "http.response.body", "body": file.read(size) if size else b""})
            return
        loop = asyncio.get_running_loop()
        pool = _file_reader()
        remaining = size
        while True:
            reading = pool.submit(file.read, min(_SEND_FILE_CHUNK, remaining))
            chunk = await asyncio.wrap_future(reading, loop=loop)
            reading = None
            remaining -= len(chunk)
            last = remaining <= 0 or not chunk
            await send({"type": "http.response.body", "body": chunk, "more_body": not last})
            if last:
                return
    finally:
        if reading is not None and not reading.done():
            # Cancelled, or the client left, while a thread is still in
            # read(): the descriptor must outlive that call. Closed under
            # it, its number could be handed to another file before the
            # read returned.
            reading.add_done_callback(lambda _f: file.close())
        else:
            file.close()


def _open_native_access_log(loop, config: Config) -> bool:
    """Start the native access log if the config asks for one: a file the
    engine writes itself, a tap, or both. True if it was started."""
    tap = getattr(config, "_access_log_tap", None)
    if tap is None and config.access_log_tap is not None:
        tap = load_app(config.access_log_tap)  # any "module:attribute"
        if not callable(tap):
            raise TypeError(f"access_log_tap {config.access_log_tap!r} is not callable")
    if config.access_log_file is None and tap is None:
        return False
    loop._core.open_access_log(config.access_log_file, config.access_log_format, tap)
    return True


def _close_native_access_log(loop) -> None:
    """Deliver the tap's last batch and let the writer finish the file.

    What the log lost is said once here: its totals leave ``stats()``
    with it, and a writer that missed its shutdown budget was otherwise
    reported nowhere at all."""
    try:
        summary = loop._core.close_access_log()
    except Exception:  # the tap's own failure must not undo the shutdown
        logger.exception("access log tap raised while the server was stopping")
        return
    if not summary:
        return
    lost = summary["dropped"] or summary["reopen_failures"]
    if lost or not summary["finished"]:
        logger.warning(
            "cadeloop: native access log closed after %d record(s): %d dropped "
            "(%d in failed writes), %d failed reopen(s) after rotation%s",
            summary["records"],
            summary["dropped"],
            summary["write_failed_records"],
            summary["reopen_failures"],
            "" if summary["finished"] else "; its writer did not finish within the shutdown budget",
        )


class _RequestHook:
    """The engine's one per-request callback (``set_access_log``), shared by
    the access log and the R-075 warmup counter.

    It is installed only while someone needs it: with no sink the engine
    records nothing per request, and a sink that is called only to discard
    its record -- an access log whose logger is not enabled for INFO, the
    README's own default -- cost 18% of plain-text throughput. Whether the
    logger is enabled is re-read once a second, so a level changed at
    runtime takes effect without a restart.
    """

    _REFRESH_SECS = 1.0

    def __init__(self, loop):
        self._loop = loop
        self._access_log = None
        self._log_sink = None  # the access log's sink while its logger is enabled
        self._warmup_left = 0
        self._on_warm = None
        self._installed = None
        self._timer = None
        # Bound once: `self._count is self._count` is False for a fresh
        # bound method, and the install check compares identities.
        self._count_cb = self._count
        self._both_cb = self._both

    def attach_access_log(self, access_log) -> None:
        self._access_log = access_log

    def count_requests(self, n: int, on_warm) -> None:
        self._warmup_left = n
        self._on_warm = on_warm

    def start(self) -> None:
        self._refresh()

    def stop(self) -> None:
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None
        self._install(None)

    def _refresh(self) -> None:
        log = self._access_log
        self._log_sink = log.sink if log is not None and log.enabled() else None
        self._update()
        if log is not None and not self._loop.is_closed():
            self._timer = self._loop.call_later(self._REFRESH_SECS, self._refresh)

    def _update(self) -> None:
        if self._warmup_left > 0:
            want = self._both_cb if self._log_sink is not None else self._count_cb
        else:
            want = self._log_sink
        self._install(want)

    def _install(self, sink) -> None:
        if sink is not self._installed and not self._loop.is_closed():
            self._loop._core.set_access_log(sink)
            self._installed = sink

    def _count(self, *_record) -> None:
        self._warmup_left -= 1
        if self._warmup_left == 0:
            # Outside the engine's callback: uninstalling a sink from
            # inside its own call is not something to rely on.
            self._loop.call_soon(self._update)
            self._loop.call_soon(self._on_warm)

    def _both(self, *record) -> None:
        self._log_sink(*record)
        self._count()


class _AccessLog:
    """R-140 access log, emitted off the loop thread.

    The engine calls the sink inline, on the loop thread, once per
    completed request. A logging handler is free to block -- a file
    handler on a slow disk, a stream into a full pipe, anything
    network-backed -- and one such call stalls every connection the
    worker is holding and adds its own latency to the request it is
    logging. Records go to a bounded buffer instead and a daemon thread
    does the emitting.

    The per-request cost is two C calls: no lock, no Condition.notify.
    The queue.Queue this replaced woke the writer thread once per record
    and the two then traded the GIL record by record (35k req/s logging to
    a file vs 62k here, single worker); the writer now wakes on a timer
    and emits whatever has accumulated in one batch.

    The buffer is bounded on purpose: a writer that cannot keep up should
    cost bounded memory, not unbounded memory and not the request path.
    Records past the bound are dropped and counted, and the count is
    reported once the writer catches up -- silently losing them would
    make the log quietly wrong, which is worse than a gap you can see.
    """

    __slots__ = (
        "_logger", "_records", "_maxsize", "_dropped", "_reported", "_wake", "_closing", "_thread",
    )

    _POLL_SECS = 0.05

    def __init__(self, logger, maxsize: int = 10_000):
        self._logger = logger
        self._records = collections.deque()
        self._maxsize = maxsize
        # Counted on the loop thread only and read by the writer, which
        # keeps its own tally of what it has reported: no shared counter
        # needs a lock.
        self._dropped = 0
        self._reported = 0
        self._wake = threading.Event()
        self._closing = False
        self._thread = threading.Thread(
            target=self._run, name="cadeloop-access-log", daemon=True
        )
        self._thread.start()

    def enabled(self) -> bool:
        return self._logger.isEnabledFor(logging.INFO)

    def sink(self, peer, method, target, status, dur_ms):
        """Called from the engine, on the loop thread. Must not block."""
        records = self._records
        if len(records) >= self._maxsize:
            self._dropped += 1
        else:
            records.append((peer, method, target, status, dur_ms))

    def _run(self):
        records = self._records
        while True:
            if not records:
                if self._closing:
                    break
                self._wake.wait(self._POLL_SECS)
                continue
            self._report_drops()
            # Bounded by maxsize: what was there when the batch started,
            # plus at most what the loop adds meanwhile.
            for _ in range(len(records)):
                try:
                    self._emit(records.popleft())
                except IndexError:
                    break
        self._report_drops()

    def _report_drops(self):
        dropped = self._dropped - self._reported
        if dropped:
            self._reported += dropped
            try:
                self._logger.warning("access log fell behind: %d record(s) dropped", dropped)
            except Exception:
                self._handler_error()

    @staticmethod
    def _handler_error():
        # cadeloop.access and its parent can share the failing handler.
        # Reporting its error must not kill the writer or abort shutdown.
        with contextlib.suppress(Exception):
            logger.exception("access log handler raised")

    def _emit(self, record):
        peer, method, target, status, dur_ms = record
        if peer:
            host = peer[0]
            client = f"[{host}]:{peer[1]}" if ":" in str(host) else f"{host}:{peer[1]}"
        else:
            client = "-"
        try:
            self._logger.info(
                '%s "%s %s" %d %.2fms',
                client,
                method,
                target.decode("latin-1"),
                status,
                dur_ms,
            )
        except Exception:  # a handler failing must not kill the writer
            self._handler_error()

    def close(self, timeout: float = 2.0):
        """Flush what is queued, then stop the writer."""
        self._closing = True
        self._wake.set()
        self._thread.join(timeout)
        if self._thread.is_alive():
            # The writer is stuck in a handler: whatever it has not taken
            # is lost, and counted as such rather than silently. The count
            # is the writer's to report, once its handler returns: a
            # handler runs holding its own lock, so a warning through the
            # same logger from here would wait on that lock -- past
            # `timeout`, for as long as the handler is stuck -- and hold
            # up the shutdown this timeout exists to bound.
            self._dropped += len(self._records)
            self._records.clear()
            return
        # Anything counted after the writer's last report would otherwise
        # go unsaid.
        self._report_drops()


def _arm_timeout_sweep(loop, config: Config):
    """R-080: arm the coarse repeating timer driving the head/idle
    timeout sweep. Interval adapts so short (test-sized) timeouts still
    fire promptly; 0 disables the corresponding window, not housekeeping
    for lingering closes and disconnected request drivers."""
    windows = [
        t
        for t in (
            config.request_line_timeout,
            config.keepalive_idle,
            config.ws_ping_interval,
            config.ws_ping_timeout,
        )
        if t and t > 0
    ]
    interval = max(0.05, min(1.0, min(windows) / 4)) if windows else 1.0

    def sweep():
        loop._core.http_sweep()
        loop.call_later(interval, sweep)

    loop.call_later(interval, sweep)


def _socket_from_frame(body: bytes, fd):
    """Materialise a handed-over connection (worker side).

    Neither branch has ever been associated with a completion port: the
    supervisor accepts with a plain blocking ``accept()`` on a listener it
    deliberately never registers with an IOCP, which is precisely what
    makes the receiving worker's association legal (ADR-25).
    """
    if fd is not None:
        return _socket.socket(fileno=fd)  # POSIX: arrived via SCM_RIGHTS
    return _socket.fromshare(body)  # win32: WSADuplicateSocketW blob


def _make_adopter(loop, app, config: Config, lifespan, ssl_ctx):
    """Build the loop-thread callback that adopts one handed-over socket
    into the native HTTP engine."""

    def adopt(sock):
        fd = sock.detach()  # the engine owns the handle from here
        adopted = False
        try:
            loop._core.http_adopt(
                fd,
                app,
                loop,
                state=lifespan.state,
                eager=config.eager_tasks,
                max_header_bytes=config.max_header_bytes,
                max_headers=config.max_headers,
                max_url=config.max_url,
                max_body=config.max_body,
                request_line_timeout=config.request_line_timeout,
                keepalive_idle=config.keepalive_idle,
                tls=ssl_ctx,
                ws_ping_interval=config.ws_ping_interval,
                ws_ping_timeout=config.ws_ping_timeout,
            )
            adopted = True
        except Exception:  # noqa: BLE001 — one bad handoff must not kill the worker
            logger.exception("worker %s could not adopt a connection", os.getpid())
        finally:
            if not adopted:
                # detach() gave up Python's ownership and the engine never
                # took it, so nothing would ever close this handle.
                # Re-wrapping is the portable close (closesocket on
                # Windows, close(2) elsewhere).
                try:
                    _socket.socket(fileno=fd).close()
                except OSError:
                    pass

    return adopt


# Handoffs this worker will hold un-adopted before it starts refusing
# them. Reaching it means the loop thread has not run a tick in the time
# it took the supervisor to send this many connections.
_MAX_PENDING_ADOPTIONS = 1024


def _channel_pump(chan, loop, adopt, shutdown):
    """Worker side of the spawn channel: adopt handed-over connections
    until STOP or EOF (a dead supervisor), then ask the worker to stop.

    This thread is independent of the event loop, so nothing here is
    paced by the loop making progress. When the loop thread is wedged in
    synchronous application code, every frame still became an open socket
    plus a callback on the loop's unbounded cross-thread queue, and the
    supervisor -- which sees only a live process -- kept sending. The
    worker grew both without limit until it ran out of handles or memory.

    A connection a wedged worker is holding is not being served anyway, so
    beyond the cap it is closed rather than queued: the client learns at
    once and can be retried elsewhere, the worker stays bounded, and the
    stall is logged instead of silently absorbed.

    The stop goes through the worker's shutdown controller, not straight
    to loop.stop(): EOF arriving while the worker is already draining (it
    got its own signal, then the supervisor died) used to stop the drain
    loop early and cut every in-flight request.
    """
    slots = threading.Semaphore(_MAX_PENDING_ADOPTIONS)
    refused = 0

    def adopt_and_release(sock):
        try:
            adopt(sock)
        finally:
            slots.release()

    try:
        while True:
            cmd, body, fd = chan.recv_frame()
            if cmd is None or cmd == b"STOP":
                break
            if cmd != b"CONN":
                continue
            try:
                sock = _socket_from_frame(body, fd)
            except OSError:
                logger.exception("worker could not materialise a handed-over connection")
                continue
            if not slots.acquire(blocking=False):
                sock.close()
                refused += 1
                if refused == 1 or refused % 100 == 0:
                    logger.warning(
                        "worker refused %d handoff(s): %d adoptions still queued, "
                        "the event loop is not draining them",
                        refused,
                        _MAX_PENDING_ADOPTIONS,
                    )
                continue
            try:
                loop.call_soon_threadsafe(adopt_and_release, sock)
            except RuntimeError:
                slots.release()
                sock.close()
                break  # loop already closing
    except OSError:
        pass
    try:
        loop.call_soon_threadsafe(shutdown.request, "supervisor")
    except RuntimeError:
        pass  # loop already closed


# --------------------------------------------------------------------- #
# multi-process worker model (§8, R-090..R-093)                          #
# --------------------------------------------------------------------- #

# Give up when a worker keeps dying immediately (R-092 supervision):
_CRASH_STREAK_LIMIT = 5
_CRASH_FAST_SECS = 1.0
# How long a worker must stay up to count as stable when we cannot tell
# whether it ever served. Well past any plausible startup: the whole point
# is that a deterministic startup failure -- a database connection timing
# out after five seconds -- must not read as a healthy run.
_STABLE_SECS = 30.0
# The stop signals a fork keeps blocked from just before fork() until the
# child has its own handlers (and the parent has recorded the child).
_FORK_BLOCKED_SIGNALS = frozenset({_signal.SIGINT, _signal.SIGTERM})
# A spawn-model worker that stopped because something signalled it alone
# exits with this (EX_TEMPFAIL), not 0: a clean exit stops the whole pool.
_EXIT_RESTART = 75


def _crash_streak_next(streak: int, *, became_ready, uptime: float) -> int:
    """The restart-limit rule, in ONE place for both supervisors, applied
    per worker slot.

    It lived twice, and the two copies were not the same: the fork
    supervisor was taught to use readiness while the spawn supervisor kept
    asking only "did this die within a second of starting". A worker that
    fails slowly -- which is the ordinary shape of a startup failure --
    therefore reset the streak on every death there and was restarted
    forever, with no worker ever serving.

    `became_ready` is True/False where a supervisor has a readiness
    signal, and None where it does not; without one, staying up for
    `_STABLE_SECS` is the stand-in. Never serving always advances the
    streak, however long the failure took. A worker that did serve only
    counts when it died at once: one that served for seconds and then
    crashed is a crash to restart, not a crash LOOP -- with a single
    counter for the whole pool and a 30 s bar even for workers that had
    served, five one-off crashes on five healthy workers (a request that
    segfaults a C extension, retried by its client) shut the server down.
    """
    if became_ready is False:
        return streak + 1
    stable = _CRASH_FAST_SECS if became_ready else _STABLE_SECS
    if uptime >= stable:
        return 1
    return streak + 1


def _describe_status(status) -> str:
    if status is None:
        return "status unknown: reaped by another waiter"
    code = os.waitstatus_to_exitcode(status)
    if code < 0:
        try:
            return f"killed by {_signal.Signals(-code).name}"
        except ValueError:
            return f"killed by signal {-code}"
    return f"exit code {code}"


@contextlib.contextmanager
def _signals_blocked(sigs):
    if not hasattr(_signal, "pthread_sigmask"):
        yield
        return
    old = _signal.pthread_sigmask(_signal.SIG_BLOCK, sigs)
    try:
        yield
    finally:
        _signal.pthread_sigmask(_signal.SIG_SETMASK, old)


def _exit_worker(status: int):
    """End a forked worker -- os._exit, since returning would unwind into
    the supervisor's own frames -- after doing what multiprocessing does
    for its fork children: flush the standard streams. Plus
    logging.shutdown(), so buffered handlers flush too. Without it a
    worker's print() output to a pipe (systemd, docker, supervisord:
    block-buffered unless PYTHONUNBUFFERED) was discarded -- none of the
    lines a 2-worker pool printed reached its log.
    """
    try:
        logging.shutdown()
    except BaseException:  # noqa: BLE001 — nothing may stop the exit
        pass
    for stream in (sys.stdout, sys.stderr):
        try:
            if stream is not None:
                stream.flush()
        except BaseException:  # noqa: BLE001
            pass
    os._exit(status)


def _pin_loop_thread(cpu: int, cpus, idx=None) -> None:
    """R-091: pin the calling thread -- the worker's loop thread -- to
    ``cpu``, but not the threads it starts later.

    sched_setaffinity(0) pins the calling thread, and every thread it
    starts afterwards inherits the mask: the default executor, anyio's
    threadpool behind sync endpoints, the access-log writer. Pinned with
    the loop, GIL-releasing work in them (hashing, compression, image or
    numpy work) could never run beside it: a 2-worker pool did 13.9 req/s
    of executor work pinned against 22.2 unpinned (-37%). The loop thread
    keeps the cache locality pinning is for; a new thread widens its own
    mask back to ``cpus`` before it runs anything (threading's profile
    hook runs in each new thread ahead of run(), then hands back whatever
    profiler was set).
    """
    if not hasattr(os, "sched_setaffinity"):
        return
    try:
        os.sched_setaffinity(0, {cpu})
    except OSError as exc:
        logger.warning("worker %s could not be pinned to CPU %d: %s", idx, cpu, exc)
        return
    widen = set(cpus)
    previous = threading.getprofile()

    def _unpin_new_thread(_frame, _event, _arg):
        sys.setprofile(previous)
        try:
            os.sched_setaffinity(0, widen)
        except OSError:
            pass

    threading.setprofile(_unpin_new_thread)


def _spawn_worker(app, host, port, config: Config, idx: int, cpus, ssl_ctx=None, inherited=(),
                  *, lifeline=None, gc_inherited=False):
    """Fork one worker. Returns (pid, ready_fd).

    `ready_fd` is the read end of a pipe the child writes b"R" to once it
    is actually serving. The supervisor needs that distinction: its
    crash-loop guard used to ask only "did this die within
    _CRASH_FAST_SECS of being forked", so an application that fails
    SLOWLY -- a database connection that times out after five seconds is
    the ordinary case -- reset the streak on every death and was restarted
    forever. "Died without ever serving" is the signal that matters, and
    it does not depend on how long the failure took. The child adds b"S"
    when it stopped because the APPLICATION stopped its own loop: the one
    clean exit that asks for the whole pool to stop, as opposed to a worker
    that was signalled on its own (recycling one bloated worker with a
    SIGTERM is standard practice, and used to stop the entire server).

    Call with the stop signals blocked (``_signals_blocked``): the child
    resets the supervisor's handlers and installs its own before they are
    unblocked, so a signal can never run the supervisor's _forward inside
    a worker -- which would SIGTERM every sibling -- and one that arrives
    early is held for the worker's own handler instead of killing it.
    """
    ready_r, ready_w = os.pipe()
    # What the supervisor has buffered but not yet written -- an import-time
    # print() of the application, with stdout a pipe -- would otherwise be
    # copied into the child and written again by _exit_worker's flush: once
    # per worker, and once more per replacement. multiprocessing flushes
    # before forking for the same reason.
    for stream in (sys.stdout, sys.stderr):
        try:
            if stream is not None:
                stream.flush()
        except (OSError, ValueError):
            pass
    try:
        pid = os.fork()
    except BaseException:
        os.close(ready_r)
        os.close(ready_w)
        raise
    if pid != 0:
        os.close(ready_w)
        os.set_blocking(ready_r, False)
        return pid, ready_r
    # ---- child: nothing here may unwind into the supervisor's frames ----
    status = 1
    try:
        os.close(ready_r)
        # fork (no exec) ignores close-on-exec, so this child also inherited
        # a read end for every worker already running, and the lifeline's
        # write end: holding that one would keep its own lifeline open.
        for fd in inherited:
            try:
                os.close(fd)
            except OSError:
                pass
        # A worker owns its own signal handling (installed by
        # _serve_single via the loop); drop the supervisor's handlers.
        _signal.signal(_signal.SIGTERM, _signal.SIG_DFL)
        _signal.signal(_signal.SIGINT, _signal.SIG_IGN)  # supervisor forwards TERM
        if config.pin and cpus:
            # R-091: pin each worker to one CPU (accept balancing is the
            # kernel's job via SO_REUSEPORT) -- one the process may use.
            _pin_loop_thread(cpus[idx % len(cpus)], cpus, idx)
        reason = _serve_single(
            app,
            host,
            port,
            config,
            reuse_port=True,
            worker_id=idx,
            ssl_ctx=ssl_ctx,
            ready_fd=ready_w,
            lifeline_fd=lifeline,
            unblock_signals=_FORK_BLOCKED_SIGNALS,
            gc_inherited=gc_inherited,
        )
        if reason == "app":
            try:
                os.write(ready_w, b"S")
            except OSError:
                pass
        status = 0
    except BaseException:  # noqa: BLE001 — worker death is the supervisor's signal
        logger.exception("worker %d crashed", idx)
    finally:
        _exit_worker(status)
    return 0  # unreachable


def _close_ready_fd(entry) -> None:
    """Release a supervised worker's readiness pipe.

    Every path that forgets a child has to come through here, or the
    supervisor leaks one descriptor per worker per restart -- which a
    crash-restart cycle turns into a slow exhaustion of the one process
    that is supposed to survive it.
    """
    if not isinstance(entry, tuple) or len(entry) < 3:
        return
    try:
        os.close(entry[2])
    except OSError:
        pass


def _read_worker_report(ready_fd) -> tuple[bool, bool]:
    """(became_ready, app_stopped) for a dead worker.

    Non-blocking: the bytes are either already in the pipe or the worker
    died before writing them. Closes the descriptor either way.
    """
    try:
        data = os.read(ready_fd, 16)
    except OSError:  # BlockingIOError included: never wrote anything
        data = b""
    finally:
        try:
            os.close(ready_fd)
        except OSError:
            pass
    return b"R" in data, b"S" in data


def _reap(children):
    """(pid, status) for one of OUR exited children, or (0, 0).

    waitpid(-1) reaped any child of the process -- including ones the
    embedding application started itself, whose exit statuses it then lost
    (Popen.wait() reports 0 for a child already gone; a job that exited 7
    read as a success). A status of None: something else reaped it.
    """
    for pid in list(children):
        try:
            rpid, status = os.waitpid(pid, os.WNOHANG)
        except ChildProcessError:
            return pid, None
        if rpid:
            return rpid, status
    return 0, 0


def _stop_children(children, grace, hurry) -> None:
    """SIGTERM every supervised worker, give them ``grace`` seconds to
    drain (``hurry()`` cuts that short), then SIGKILL what is left; reap
    and forget them all."""
    for pid in list(children):
        try:
            os.kill(pid, _signal.SIGTERM)
        except ProcessLookupError:
            pass
    deadline = time.monotonic() + grace
    while children and time.monotonic() < deadline and not hurry():
        pid, _status = _reap(children)
        if pid == 0:
            time.sleep(0.05)
            continue
        _close_ready_fd(children.pop(pid, None))
    forced = hurry()
    for pid in list(children):
        if forced:
            # A repeated interrupt cut the drain short: the worker did not
            # run out of grace, it was not given the rest of it.
            logger.warning("worker pid %d still draining when the stop was forced — SIGKILL", pid)
        else:
            logger.warning("worker pid %d exceeded grace=%ss — SIGKILL", pid, grace)
        try:
            os.kill(pid, _signal.SIGKILL)
            os.waitpid(pid, 0)
        except (ProcessLookupError, ChildProcessError):
            pass
        _close_ready_fd(children.pop(pid, None))


def _kill_children(children) -> None:
    """SIGKILL and reap every supervised worker, then forget them.

    The last resort on a supervisor-side failure, when even the graceful
    stop failed (or the failure was an interrupt): a half-started fleet
    with no supervisor left to signal it would otherwise keep the port
    bound and the application's resources held for the life of the
    machine.
    """
    for pid, entry in list(children.items()):
        try:
            os.kill(pid, _signal.SIGKILL)
            os.waitpid(pid, 0)
        except (ProcessLookupError, ChildProcessError):
            pass
        _close_ready_fd(entry)
    children.clear()


def _probe_port(host, port) -> None:
    """Refuse to start a pool on a port that something already holds.

    Every worker binds with SO_REUSEPORT, which Linux grants to any socket
    of the same user that sets it too -- so a second pool started on a
    live port (a deploy overlapping the old instance, two services sharing
    a port, the workers of a supervisor that was killed) bound without
    error and the kernel split connections between the two: 36 / 24 of 60
    requests, measured. A bind WITHOUT SO_REUSEPORT fails while any
    listener holds the port, so a throwaway one here turns that into
    EADDRINUSE before anything is forked -- and before every worker ran the
    application's lifespan startup only to find the port taken.
    """
    for ip, flowinfo, scope_id in _bind_candidates(host, port):
        family = _socket.AF_INET6 if ":" in ip else _socket.AF_INET
        try:
            probe = _socket.socket(family, _socket.SOCK_STREAM)
        except OSError as exc:
            if _os_errno(exc) in _UNUSABLE_ADDRESS_ERRNOS:
                continue
            raise
        with probe:
            if family == _socket.AF_INET6:
                probe.setsockopt(_socket.IPPROTO_IPV6, _socket.IPV6_V6ONLY, 1)
            # As the native listener does: a port held only by connections
            # in TIME_WAIT is free to take.
            probe.setsockopt(_socket.SOL_SOCKET, _socket.SO_REUSEADDR, 1)
            addr = (ip, port, flowinfo, scope_id) if family == _socket.AF_INET6 else (ip, port)
            try:
                probe.bind(addr)
            except OSError as exc:
                code = _os_errno(exc)
                if code in _UNUSABLE_ADDRESS_ERRNOS:
                    continue
                if code in _ADDRINUSE_ERRNOS:
                    raise OSError(
                        exc.errno,
                        f"{ip}:{port} is already in use -- by another server, or by the "
                        "workers of one whose supervisor died",
                    ) from exc
                raise


def _freeze_for_fork(config: Config) -> bool:
    """Freeze the supervisor's heap right before forking (R-075), as
    CPython's gc.freeze() documentation prescribes for fork without exec.
    True when this froze it; the caller unfreezes after the pool ends.

    Each worker used to run its own full gc.collect() after forking, which
    writes the GC header of every object it inherited and so copies every
    page those objects live on: with ~190 MB of import-time objects, each
    worker of a 4-worker pool held 193 MB of private memory (6 MB with
    gc_mode='default'). Frozen here, the inherited objects sit in the
    permanent generation, which no collection in a worker touches.
    """
    if config.gc_mode not in ("freeze", "refreeze", "disable") or _caller_froze_the_heap():
        return False  # 'default' opts out; an existing freeze is the caller's
    gc.collect()
    gc.freeze()
    return True


def _serve_multi(app, host, port, config: Config, n: int, ssl_ctx=None):
    """Supervisor: fork N workers each binding with SO_REUSEPORT (the
    kernel load-balances accepts), restart crashed ones (R-092), forward
    SIGTERM/SIGINT, and drain within ``config.grace`` seconds."""
    if port == 0:
        raise ValueError(
            "workers > 1 requires an explicit port (each worker binds it "
            "with SO_REUSEPORT; port 0 would scatter workers across ports)"
        )
    if threading.current_thread() is not threading.main_thread():
        # The supervisor's job is signal handling, which CPython allows on
        # the main thread only. It used to fork the whole pool first and
        # then call signal.signal(), whose ValueError escaped with every
        # worker already running, serving and unsupervised.
        raise RuntimeError(
            "serve() with workers > 1 must run on the main thread: the pool's "
            "supervisor handles the stop signals"
        )
    _probe_port(host, port)
    cpus = _allowed_cpus()
    logger.info("cadeloop supervisor: %d workers on http://%s:%s", n, host, port)
    # pid -> (idx, spawn_time, ready_fd)
    children: dict[int, tuple[int, float, int]] = {}
    streaks: dict[int, int] = {}
    stopping = False
    force = False
    exit_code = 0

    def _forward(signum, _frame):
        nonlocal stopping, force
        if stopping and signum == _signal.SIGINT:
            force = True  # a second Ctrl-C: stop waiting for the drain
        stopping = True
        for pid in list(children):
            try:
                os.kill(pid, _signal.SIGTERM)
            except ProcessLookupError:
                pass

    lifeline_r = lifeline_w = None
    handlers_installed = False
    old_term = old_int = old_chld = None
    gc_frozen = False

    def spawn(idx):
        # Blocked across fork() AND the bookkeeping: a stop signal handled
        # between the two ran _forward over a `children` that did not have
        # the new worker yet, which was then never told to stop and was
        # SIGKILLed `grace` later without its lifespan shutdown.
        with _signals_blocked(_FORK_BLOCKED_SIGNALS):
            pid, ready_fd = _spawn_worker(
                app,
                host,
                port,
                config,
                idx,
                cpus,
                ssl_ctx=ssl_ctx,
                inherited=[e[2] for e in children.values()] + [lifeline_w],
                lifeline=lifeline_r,
                gc_inherited=gc_frozen,
            )
            children[pid] = (idx, time.monotonic(), ready_fd)

    try:
        # The workers' lifeline: only this process holds the write end, so
        # its death, however it happens, is EOF in every worker.
        lifeline_r, lifeline_w = os.pipe()
        os.set_blocking(lifeline_r, False)
        # Installed before the first fork. It used to come after the whole
        # pool was forked, so a SIGTERM during startup (a service stopped
        # right after it started) found SIGTERM still at SIG_DFL and killed
        # this process outright, leaving the workers forked so far serving
        # the port with no supervisor.
        old_term = _signal.signal(_signal.SIGTERM, _forward)
        old_int = _signal.signal(_signal.SIGINT, _forward)
        handlers_installed = True
        # An embedder that set SIGCHLD to SIG_IGN has the kernel reap
        # children by itself: no death would ever be seen, and when the
        # last worker died waitpid's ECHILD ended serve() as though it had
        # been asked to stop.
        if hasattr(_signal, "SIGCHLD") and _signal.getsignal(_signal.SIGCHLD) == _signal.SIG_IGN:
            old_chld = _signal.signal(_signal.SIGCHLD, _signal.SIG_DFL)
        gc_frozen = _freeze_for_fork(config)
        for idx in range(n):
            if stopping:
                break
            spawn(idx)
        while children and not stopping:
            # WNOHANG, not a blocking wait. A blocking waitpid() is
            # restarted by CPython after a signal handler that does not
            # raise -- and _forward does not raise -- so the `stopping`
            # check above was unreachable until some child happened to
            # exit, and a worker wedged in synchronous application code
            # never exits.
            pid, status = _reap(children)
            if pid == 0:
                # Nothing exited. Sleep briefly rather than spinning; the
                # signal handler runs between iterations either way.
                time.sleep(0.05)
                continue
            idx, spawned, ready_fd = children.pop(pid)
            # Consumes and closes ready_fd, so every reaped child is
            # accounted for on this path.
            became_ready, app_stopped = _read_worker_report(ready_fd)
            if stopping:
                continue
            if status is not None and os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0:
                if app_stopped:
                    # The application stopped its own loop: a request to
                    # stop serving, exactly as with a single process.
                    _forward(None, None)
                    continue
                logger.info("worker %d stopped after a signal sent to it alone — restarting", idx)
                spawn(idx)
                continue
            streaks[idx] = _crash_streak_next(
                streaks.get(idx, 0),
                became_ready=became_ready,
                uptime=time.monotonic() - spawned,
            )
            if streaks[idx] >= _CRASH_STREAK_LIMIT:
                logger.error(
                    "worker %d died %d times in a row %s — giving up",
                    idx,
                    streaks[idx],
                    "without ever serving" if not became_ready else "right after starting",
                )
                exit_code = 1
                _forward(None, None)
                continue
            logger.warning("worker %d died (%s) — restarting", idx, _describe_status(status))
            spawn(idx)
        # Drain: give survivors `grace` seconds, then SIGKILL (R-092). Told
        # once more first: harmless to a worker already stopping, and it
        # covers one forked after the signal that started the shutdown.
        _stop_children(children, config.grace, lambda: force)
    except Exception:
        # A fork failing partway (a process limit, say), at startup or as a
        # replacement, raised with workers already running: they keep
        # serving with no supervisor unless stopped. Stopped the way any
        # other stop stops them -- SIGKILLed outright, every in-flight
        # request was cut off and no worker ran its lifespan shutdown,
        # where the spawn model's supervisor drains on the same failure.
        try:
            _stop_children(children, config.grace, lambda: force)
        except BaseException:
            _kill_children(children)
            raise
        raise
    except BaseException:
        _kill_children(children)
        raise
    finally:
        for entry in children.values():
            _close_ready_fd(entry)
        for fd in (lifeline_r, lifeline_w):
            if fd is not None:
                try:
                    os.close(fd)
                except OSError:
                    pass
        if handlers_installed:
            # (None: a handler installed from C, which Python cannot put back.)
            _signal.signal(_signal.SIGTERM, _signal.SIG_DFL if old_term is None else old_term)
            _signal.signal(_signal.SIGINT, _signal.SIG_DFL if old_int is None else old_int)
        if old_chld is not None:
            _signal.signal(_signal.SIGCHLD, old_chld)
        if gc_frozen:
            gc.unfreeze()
    if exit_code:
        raise SystemExit(exit_code)


# --------------------------------------------------------------------- #
# spawn worker model — fork-free platforms (Windows), R-090..R-093       #
# --------------------------------------------------------------------- #

# Connections the supervisor queues for one worker beyond what its channel
# holds. When every worker's queue is full the accept thread waits for room
# -- backpressure into the kernel's accept backlog, as a blocking handoff
# gave -- but a little at a time per worker, rotating, so a stalled worker
# can delay a connection and never wedge accepting. Past the wait the
# connection is dropped.
_HANDOFF_QUEUE = 256
_HANDOFF_WAIT = 5.0
# accept() failures that mean "out of a resource", where retrying at once
# only spins: asyncio backs off for ACCEPT_RETRY_DELAY. POSIX values plus
# WSAEMFILE/WSAENOBUFS.
_ACCEPT_RESOURCE_ERRNOS = frozenset(
    {errno.EMFILE, errno.ENFILE, errno.ENOBUFS, errno.ENOMEM, 10024, 10055}
)
_ACCEPT_RETRY_DELAY = 1.0
# ...and the ones that mean the listener itself is unusable (WSAEBADF,
# WSAEINVAL, WSAENOTSOCK).
_ACCEPT_FATAL_ERRNOS = frozenset(
    {errno.EBADF, errno.EINVAL, errno.ENOTSOCK, 10009, 10022, 10038}
)


class _SpawnWorker:
    """Supervisor's handle on one spawned worker: the process, our end of
    its control/handoff channel, and the thread that writes to it.

    Every write to the channel happens on that thread. They used to happen
    on the supervisor's single accept thread, as blocking writes: a worker
    that stopped reading (stalled, stopped, its pump starved) filled its
    channel and then blocked the accept loop for EVERY worker -- after
    ~280 handoffs to one SIGSTOPped worker of two, the healthy one stopped
    getting connections -- and the STOP frame sent on shutdown blocked on
    the same channel, so grace was never enforced. Now a worker whose
    queue is full is simply skipped.
    """

    __slots__ = ("proc", "sock", "stdin", "idx", "spawned", "broken", "_outq", "_writer",
                 "_stop_requested", "_closing", "_retired")

    def __init__(self, proc, sock, stdin, idx, spawned):
        self.proc = proc
        self.sock = sock
        self.stdin = stdin
        self.idx = idx
        self.spawned = spawned
        self.broken = False
        self._outq: queue.Queue = queue.Queue(_HANDOFF_QUEUE)
        self._writer = None
        self._stop_requested = False
        self._closing = False
        # Set once nothing will take from the queue again (the writer has
        # exited, or close() has emptied it for the last time).
        self._retired = False

    def alive(self) -> bool:
        return self.proc.poll() is None

    def start_writer(self):
        writer = threading.Thread(
            target=self._write_loop, name=f"cadeloop-handoff-{self.idx}", daemon=True
        )
        writer.start()
        self._writer = writer  # close() may only join a started thread

    def offer(self, conn, timeout=None) -> bool:
        """Queue one ACCEPTED connection for this worker (R-090): at once,
        or within ``timeout`` seconds. False when its queue stayed full or
        the worker is gone; the caller still owns ``conn`` then. Once
        queued, it belongs to the writer, which sends it and then closes
        this process's copy.

        The socket has never been associated with a completion port — the
        supervisor's listener is deliberately never registered with one —
        so the receiving worker may legally associate it with its own
        (ADR-25).
        """
        if self.broken or self._stop_requested or self._closing:
            return False
        try:
            if timeout is None:
                self._outq.put_nowait(conn)
            else:
                self._outq.put(conn, timeout=timeout)
        except queue.Full:
            return False
        if self._retired:
            # The writer retired between the check above and the put (the
            # accept thread offers from a snapshot of the live workers):
            # nothing would ever take this connection or close it, and its
            # client would wait on it until the snapshot was collected.
            # Closed now, it at least sees its connection end.
            self._drop_queued()
        return True

    def request_stop(self):
        """Ask for STOP after whatever is already queued -- never blocking:
        the writer delivers it, behind the backlog it belongs after."""
        self._stop_requested = True
        try:
            self._outq.put_nowait(None)
        except queue.Full:
            pass  # the writer is busy; it sends STOP once the queue drains

    def _write_loop(self):
        q = self._outq
        try:
            while True:
                conn = q.get()
                if self._closing:
                    if conn is not None:
                        conn.close()
                    return
                if conn is not None:
                    try:
                        if _WIN:
                            # WSADuplicateSocketW for the worker; the blob is
                            # independent of our handle once made.
                            _send_frame(self, b"CONN " + conn.share(self.proc.pid))
                        else:
                            _send_frame(self, b"CONN", conn.fileno())
                    finally:
                        conn.close()
                if self._stop_requested and q.empty():
                    _send_frame(self, b"STOP")
                    return
        except (OSError, ValueError):
            # The worker is gone (or its channel is): nothing queued for it
            # can be delivered any more.
            self.broken = True
        finally:
            self._retired = True
            self._drop_queued()

    def _drop_queued(self):
        while True:
            try:
                conn = self._outq.get_nowait()
            except queue.Empty:
                return
            if conn is not None:
                conn.close()

    def close(self):
        # Wake an idle writer so it exits; one still inside a send to a
        # process that just died fails out of it promptly. Give it that
        # moment before closing the channel under it (on Windows close()
        # would block on the writer's buffer lock until it does).
        self._closing = True
        try:
            self._outq.put_nowait(None)
        except queue.Full:
            pass
        if self._writer is not None:
            self._writer.join(1.0)
        if self._writer is None or not self._writer.is_alive():
            for closer in (self.sock, self.stdin):
                try:
                    if closer is not None:
                        closer.close()
                except OSError:
                    pass
        self._retired = True
        self._drop_queued()


def _send_frame(worker: _SpawnWorker, payload: bytes, fd=None) -> None:
    """Write one length-prefixed frame to a worker.

    POSIX rides an AF_UNIX SOCK_SEQPACKET pair so a descriptor can be
    attached to the frame it belongs to (SCM_RIGHTS needs a message
    boundary); Windows rides the child's stdin pipe and carries the
    connection inline as ``socket.share()`` bytes instead. The length
    prefix is redundant on SEQPACKET but kept so both sides parse one
    format.
    """
    frame = len(payload).to_bytes(4, "big") + payload
    if worker.sock is not None:
        if fd is None:
            worker.sock.sendall(frame)
        else:
            _socket.send_fds(worker.sock, [frame], [fd])
    else:
        worker.stdin.write(frame)
        worker.stdin.flush()


def _worker_command():
    """The command (and environment) that starts a worker interpreter.

    A Windows venv's ``python.exe`` is a launcher that runs the base
    interpreter as a CHILD process. Spawned through it, a worker's
    ``proc.pid`` named the launcher, and every connection the supervisor
    handed over with ``socket.share(proc.pid)`` was duplicated into the
    launcher instead of the worker: the worker's ``fromshare`` produced a
    handle value that was invalid in its own process ("could not adopt a
    connection: the handle is invalid"; no request was ever served), and
    the launcher leaked a socket handle per connection. As multiprocessing
    does since bpo-35797, the base interpreter is started directly and
    told which venv it is running for.
    """
    exe = sys.executable
    base = getattr(sys, "_base_executable", None) or exe
    if _WIN and os.path.normcase(os.path.abspath(base)) != os.path.normcase(os.path.abspath(exe)):
        return [base, "-m", "cadeloop._winworker"], dict(os.environ, __PYVENV_LAUNCHER__=exe)
    return [exe, "-m", "cadeloop._winworker"], None


def _spawn_shared_worker(spec, config: Config, idx: int, cpus) -> _SpawnWorker:
    """Spawn one worker and hand it its startup header. Unlike the model
    this replaced, no listener crosses the boundary — only connections do."""
    if _WIN:
        cmd, env = _worker_command()
        proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE,
            env=env,
            creationflags=getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0),
        )
        worker = _SpawnWorker(proc, None, proc.stdin, idx, time.monotonic())
    else:
        sup, child = _socket.socketpair(_socket.AF_UNIX, _socket.SOCK_SEQPACKET)
        try:
            proc = subprocess.Popen(
                [sys.executable, "-m", "cadeloop._winworker"],
                stdin=child.fileno(),
            )
        except BaseException:
            sup.close()
            raise
        finally:
            child.close()
        worker = _SpawnWorker(proc, sup, None, idx, time.monotonic())
    try:
        header = {
            "spec": spec,
            "config": dataclasses.asdict(config) | {"workers": 1},
            "worker_id": idx,
            "pin": cpus[idx % len(cpus)] if config.pin and cpus else None,
            # Spawned interpreters do not inherit changes to the supervisor's
            # import path (the application's directory, for example).
            "sys_path": list(sys.path),
        }
        _send_frame(worker, b"HELLO " + json.dumps(header).encode())
        worker.start_writer()
    except BaseException:
        # The supervisor cannot clean up a worker it hasn't received yet.
        proc.kill()
        proc.wait()  # reaped here, not left to Popen's own cleanup
        worker.close()
        raise
    return worker


def _serve_multi_spawn(spec: str, host, port, config: Config, n: int):
    """Fork-free supervisor (R-090..R-093): the supervisor owns the
    listener AND the accept loop, and hands each accepted connection to a
    worker round-robin.

    It does NOT share the listener itself. On Windows a file object binds
    to exactly one completion port for life, so a duplicated listener can
    only ever be driven by whichever worker associated it first — the
    others' completions get delivered to that worker's port carrying
    pointers into their own address space, which is a crash, not a race
    (ADR-25). Accepting centrally costs one handoff per connection and
    keeps every socket associated exactly once, by the process that
    drives it.

    The listener is deliberately never registered with a completion port:
    a plain blocking ``accept()`` keeps the sockets it yields unassociated,
    which is what makes them legal to hand over.
    """
    if port == 0:
        raise ValueError(
            "workers > 1 requires an explicit port (the supervisor binds "
            "one listener; port 0 would be unknowable to callers)"
        )
    if spec.partition(":")[0] == "__main__":
        _check_app_spec(spec)  # raises: a spawned worker has a different __main__
    listeners = _spawn_listeners(host, port)
    cpus = _allowed_cpus()
    logger.info("cadeloop supervisor: %d workers on http://%s:%s (accept+handoff)", n, host, port)

    # `workers` is read by the accept thread and mutated by the
    # supervision loop, so every access goes through this lock. Without it
    # the accept thread could evaluate len(workers), lose the race to a
    # removal, and index out of range — killing the only thread that
    # distributes connections.
    workers_lock = threading.Lock()
    workers = []
    stopping = False
    stop_event = threading.Event()
    accept_failure: list = []
    exit_code = 0
    # A stop asked for by a signal or a console event, and whether a
    # repeated interrupt asked to stop waiting for the drain. Plain flags:
    # a signal handler runs on the main thread between any two bytecodes
    # -- inside `workers_lock`, say -- so it may not take a lock or stop
    # anything itself; the supervision loop acts on them. A console event
    # sets them from a thread of Windows'.
    asked = False
    force = False
    # Set once every worker has stopped: what a console close, logoff or
    # shutdown handler holds Windows' termination of this process until.
    ended = threading.Event()

    def _on_stop(signum, _frame=None):
        # The fork supervisor's _forward: a repeated Ctrl+C -- or
        # Ctrl+Break, its twin -- stops waiting for the drain.
        nonlocal asked, force
        if asked and signum in _INTERRUPT_SIGNALS:
            force = True
        asked = True

    def _on_console_event(ctrl_type):
        # CTRL_C/CTRL_BREAK pass on to the C runtime, which turns them into
        # SIGINT/SIGBREAK for _on_stop. Without this, CLOSE/LOGOFF/SHUTDOWN
        # ended the supervisor outright -- with the workers, in their own
        # process groups, left to drain with nobody enforcing `grace` --
        # and Windows ends the process the moment this returns: held until
        # the workers have stopped, or for as long as Windows allows.
        wait = _CTRL_END_WAIT.get(ctrl_type)
        if wait is None:
            return 0
        _on_stop(_signal.SIGTERM)
        ended.wait(wait)
        return 1

    prior = _install_supervisor_stop(_on_stop, _on_console_event)

    def _live_workers():
        with workers_lock:
            return list(workers)

    try:
        for idx in range(n):
            if asked:
                break
            w = _spawn_shared_worker(spec, config, idx, cpus)
            with workers_lock:
                workers.append(w)
    except BaseException:
        # A failure partway through startup used to leave the children
        # already spawned running and the listener bound, because the
        # cleanup below had not been entered yet.
        for w in _live_workers():
            try:
                _send_frame(w, b"STOP")
            except (OSError, ValueError):
                pass
        for w in _live_workers():
            try:
                w.proc.wait(timeout=2.0)
            except subprocess.TimeoutExpired:
                w.proc.kill()
                w.proc.wait()
            w.close()
        _close_listeners(listeners)
        ended.set()
        _restore_supervisor_stop(prior)
        raise

    def _stop_all():
        nonlocal stopping
        stopping = True
        stop_event.set()
        for lsock in listeners:
            try:
                # Wakes a blocked accept() on Linux, where close() alone
                # does not (the descriptor stays referenced by the call in
                # progress and the socket keeps listening).
                lsock.shutdown(_socket.SHUT_RDWR)
            except OSError:
                pass
        _close_listeners(listeners)  # unblocks the accept loops on Windows
        for w in _live_workers():
            w.request_stop()

    # One accept thread per listener, one round-robin over the workers for
    # all of them: `next()` on a count is a single atomic step.
    turns = itertools.count()
    dropped_lock = threading.Lock()
    dropped = 0

    def _accept_loop(lsock):
        """Distribute connections round-robin over the live workers."""
        nonlocal dropped
        failures = 0
        while not stopping:
            try:
                conn, _addr = lsock.accept()
            except OSError as exc:
                if stopping:
                    return  # listener closed: shutting down
                code = _os_errno(exc)
                if code in _ACCEPT_FATAL_ERRNOS:
                    accept_failure.append(exc)
                    return
                # Anything else is transient: a connection reset before we
                # took it (Windows reports WSAECONNRESET from accept()),
                # ECONNABORTED, EPROTO, descriptors running out. Returning
                # on the first one -- as this did for any OSError -- ended
                # accepting for good while the supervisor and its workers
                # stayed up: a silent, total outage that any client
                # resetting early could trigger.
                failures += 1
                if code in _ACCEPT_RESOURCE_ERRNOS:
                    if failures == 1:
                        logger.warning(
                            "accept() failed (%s); retrying in %ss", exc, _ACCEPT_RETRY_DELAY
                        )
                    stop_event.wait(_ACCEPT_RETRY_DELAY)
                elif failures > 100:
                    stop_event.wait(0.01)  # an error that keeps recurring: do not spin
                continue
            failures = 0
            handed = False
            try:
                # One snapshot per connection: the supervision loop may
                # add or remove workers at any moment.
                live = [w for w in _live_workers() if w.alive()]
                for _ in range(len(live)):
                    w = live[next(turns) % len(live)]
                    if w.offer(conn):
                        handed = True
                        break
                if not handed and live:
                    # Every queue is full: a burst, or stalled workers.
                    deadline = time.monotonic() + _HANDOFF_WAIT
                    while not handed and not stopping and time.monotonic() < deadline:
                        w = live[next(turns) % len(live)]
                        handed = w.offer(conn, timeout=0.05)
                if not handed:
                    with dropped_lock:
                        dropped += 1
                        total = dropped
                    if total == 1 or total % 100 == 0:
                        logger.warning(
                            "no worker could take a connection (%d dropped so far): "
                            "workers dead or not reading their channels",
                            total,
                        )
            finally:
                if not handed:
                    conn.close()  # handed: the worker's writer owns it now

    streaks: dict[int, int] = {}
    try:
        # Workers are already running. Even failure to start the first
        # accept thread must stop them and restore the caller's handlers.
        accepters = [
            threading.Thread(target=_accept_loop, args=(lsock,), name=f"cadeloop-accept-{i}", daemon=True)
            for i, lsock in enumerate(listeners)
        ]
        for accepter in accepters:
            accepter.start()
        while _live_workers():
            if stopping or asked:
                # Same reason as the fork supervisor: once shutdown starts,
                # the bounded drain in `finally` owns the deadline. Spinning
                # here waiting for a wedged worker to exit meant grace was
                # only ever enforced after it already had.
                break
            time.sleep(0.2)
            if not all(a.is_alive() for a in accepters) and not stopping:
                exc = accept_failure[0] if accept_failure else None
                logger.error("the accept loop stopped (%r); shutting the pool down", exc)
                exit_code = 1
                _stop_all()
                break
            for w in [w for w in _live_workers() if not w.alive()]:
                with workers_lock:
                    if w in workers:
                        workers.remove(w)
                w.close()
                if stopping:
                    continue
                rc = w.proc.returncode
                if rc == 0:
                    # Clean self-exit means stop was requested inside the
                    # worker — treat as a shutdown signal (fork parity).
                    _stop_all()
                    continue
                if rc == _EXIT_RESTART:
                    logger.info(
                        "worker %d stopped after a signal sent to it alone — restarting", w.idx
                    )
                else:
                    # became_ready=None: this model's control channel runs
                    # supervisor -> worker only on Windows, so there is no
                    # readiness frame to read. `_STABLE_SECS` stands in --
                    # which is the point of sharing the rule rather than
                    # keeping a second copy that quietly says something else.
                    streaks[w.idx] = _crash_streak_next(
                        streaks.get(w.idx, 0),
                        became_ready=None,
                        uptime=time.monotonic() - w.spawned,
                    )
                    if streaks[w.idx] >= _CRASH_STREAK_LIMIT:
                        logger.error(
                            "worker %d died %d times in a row without staying up — giving up",
                            w.idx,
                            streaks[w.idx],
                        )
                        exit_code = 1
                        _stop_all()
                        continue
                    logger.warning("worker %d died (status %s) — restarting", w.idx, rc)
                replacement = _spawn_shared_worker(spec, config, w.idx, cpus)
                with workers_lock:
                    workers.append(replacement)
    except KeyboardInterrupt:
        _stop_all()
    finally:
        if not stopping:
            _stop_all()
        deadline = time.monotonic() + config.grace
        try:
            for w in _live_workers():
                # In short waits, so a repeated interrupt (`force`) is seen
                # while the workers drain: Popen.wait() is not interrupted
                # by a signal handler that returns.
                while not force:
                    budget = deadline - time.monotonic()
                    if budget <= 0:
                        break
                    try:
                        w.proc.wait(timeout=min(budget, 0.05))
                        break
                    except subprocess.TimeoutExpired:
                        continue
                if w.proc.poll() is None:
                    if force:
                        logger.warning(
                            "worker %d still draining when the stop was forced — killing", w.idx
                        )
                    else:
                        logger.warning("worker %d exceeded grace=%ss — killing", w.idx, config.grace)
                    w.proc.kill()
                    w.proc.wait()
        except KeyboardInterrupt:
            # A second Ctrl-C where no handler of ours could be installed
            # (serve() off the main thread): stop waiting for the drain
            # (uvicorn's force quit).
            for w in _live_workers():
                w.proc.kill()
                w.proc.wait()
        finally:
            for w in _live_workers():
                w.close()
            _close_listeners(listeners)
            ended.set()
            _restore_supervisor_stop(prior)
    if exit_code:
        raise SystemExit(exit_code)


def _install_supervisor_stop(on_signal, on_console_event):
    """The spawn supervisor's stop handling: ``on_signal`` for SIGINT,
    SIGTERM and SIGBREAK, and on Windows ``on_console_event`` for the
    console's control events, as the fork supervisor installs _forward.
    Returns what _restore_supervisor_stop puts back.

    It had none: Ctrl+C reached it as KeyboardInterrupt, but SIGTERM and
    Ctrl+Break (SIG_DFL) and closing the console ended it on the spot,
    while its workers -- each in a process group of its own, which the
    Ctrl+Break never reached -- drained with nobody enforcing `grace`.
    Off the main thread no signal handler is installed (CPython's rule
    for signal.signal), and Ctrl+C stays a KeyboardInterrupt; the console
    handler, which Windows calls on a thread of its own, is installed
    either way.
    """
    prior = {}
    if threading.current_thread() is threading.main_thread():
        for sig in _STOP_SIGNALS:
            try:
                prior[sig] = _signal.signal(sig, on_signal)
            except (OSError, ValueError):
                continue
    console = None
    if _WIN:
        try:
            console = _ConsoleCtrlHandler(on_console_event)
        except (AttributeError, OSError):
            console = None  # no console API: CLOSE stays Windows' default
    prior[None] = console
    return prior


def _restore_supervisor_stop(prior) -> None:
    console = prior.pop(None, None)
    if console is not None:
        console.remove()
    for sig, previous in prior.items():
        # (None: a handler installed from C, which Python cannot put back.)
        with contextlib.suppress(OSError, ValueError, TypeError):
            _signal.signal(sig, _signal.SIG_DFL if previous is None else previous)
    prior.clear()


def _spawn_listeners(host, port) -> list:
    """The spawn supervisor's listening sockets: one per address the host
    resolves to, as ``_listen_all`` binds them for the other worker models.

    It bound only getaddrinfo's FIRST answer. On Windows -- the platform
    this model exists for -- ``localhost`` resolves to ::1 first and a
    passive ``None`` to ``::``, and with V6ONLY set every IPv4 client was
    refused under ``workers > 1`` while ``workers=1`` served it. An address
    the host cannot use at all is skipped; any other failure is raised,
    with every socket already bound closed.
    """
    listeners = []
    skipped = None
    try:
        for ip, flowinfo, scope_id in _bind_candidates(host, port):
            v6 = ":" in ip
            lsock = None
            try:
                lsock = _socket.socket(_socket.AF_INET6 if v6 else _socket.AF_INET, _socket.SOCK_STREAM)
                if v6 and hasattr(_socket, "IPV6_V6ONLY"):
                    # Keep a wildcard IPv6 listener off the IPv4 port,
                    # matching create_server's per-family listeners.
                    lsock.setsockopt(_socket.IPPROTO_IPV6, _socket.IPV6_V6ONLY, 1)
                if hasattr(_socket, "SO_EXCLUSIVEADDRUSE"):
                    # Windows lets a later socket that sets SO_REUSEADDR
                    # bind over this one and take its connections; the
                    # native listener is exclusive, and so is this one.
                    lsock.setsockopt(_socket.SOL_SOCKET, _socket.SO_EXCLUSIVEADDRUSE, 1)
                lsock.bind((ip, port, flowinfo, scope_id) if v6 else (ip, port))
                lsock.listen(1024)
            except OSError as exc:
                if lsock is not None:
                    lsock.close()
                if _os_errno(exc) in _UNUSABLE_ADDRESS_ERRNOS:
                    skipped = exc
                    continue
                raise
            listeners.append(lsock)
    except BaseException:
        _close_listeners(listeners)
        raise
    if not listeners:
        raise skipped
    return listeners


def _close_listeners(listeners) -> None:
    for lsock in listeners:
        try:
            lsock.close()
        except OSError:
            pass
