"""``cadeloop.Config`` (R-102): every spec tunable, validated eagerly.

Unknown kwargs raise ``TypeError`` (dataclass-generated ``__init__``), as
does a value of the wrong type; an out-of-range value raises
``ValueError``.
``Config.from_env(prefix="CADELOOP_")`` reads typed overrides from the
environment.
"""

from __future__ import annotations

import dataclasses
import math
import numbers
import operator
import os
import sys
import typing

__all__ = ["Config", "LATENCY_PRESETS"]

# R-060: latency_mode presets -> spin window (µs).
LATENCY_PRESETS = {"throughput": 0, "balanced": 20, "spin": 200}

# R-020. "epoll" is the Linux dev backend the CLI offers on
# non-Windows platforms; rejecting it here made that flag always
# raise before binding (Codex review, PR #1).
_BACKENDS = ("auto", "iocp", "rio", "epoll")
_GC_MODES = ("default", "freeze", "refreeze", "disable")  # R-075
_ACCESS_LOG_FORMATS = ("text", "json")  # R-140, the native access log
_TLS_BACKENDS = ("rustls", "openssl")  # ADR-51
_TLS_FILE_FIELDS = ("ssl_certfile", "ssl_keyfile", "ssl_keyfile_password", "ssl_ca_certs")

_BOOL_FIELDS = (
    "loopback_fast_path",
    "tfo",
    "dns_cache",
    "eager_tasks",
    "pin",
    "access_log",
    "native_tls",
    "ws_compression",
)
_USIZE_MAX = sys.maxsize * 2 + 1
_U32_MAX = 2**32 - 1
# The RIO completion queue's cap (crates/core/src/backend/rio.rs CQ_MAX):
# each socket's request queue reserves rio_rq_recv + rio_rq_send of it.
_RIO_CQ_MAX = 8 * 1024 * 1024
# field: (minimum, maximum). The maxima are the native integer types these
# end up in: past them the failure used to surface as an OverflowError
# from deep inside startup -- after the application's lifespan startup
# had already run -- instead of here.
_INT_FIELDS = {
    "accept_pool": (1, _USIZE_MAX),
    "rio_cq_size": (1, _U32_MAX),
    "rio_rq_recv": (1, _U32_MAX),
    "rio_rq_send": (1, _U32_MAX),
    "max_header_bytes": (1, _USIZE_MAX),
    "max_headers": (1, _USIZE_MAX),
    "max_url": (1, _USIZE_MAX),
    "warmup": (0, None),
    "resolver_threads": (0, 1024),
    "workers": (0, None),
    "spin_us": (0, 2**64 - 1),
    "write_high_water": (0, _USIZE_MAX),
    "write_low_water": (0, _USIZE_MAX),
    "ssl_cert_reqs": (0, 2),
}
# gc_threshold: gc.set_threshold() takes a C int, and 0 would turn
# automatic collection off -- which is gc_mode="disable", said plainly.
_OPTIONAL_INT_FIELDS = {
    "max_body": (0, _USIZE_MAX),
    "stats_endpoint": (1, 65535),
    "gc_threshold": (1, 2**31 - 1),
}
_FLOAT_FIELDS = ("request_line_timeout", "keepalive_idle", "grace", "dns_cache_ttl")
# Seconds, where None (or 0) turns the feature off.
_OPTIONAL_FLOAT_FIELDS = ("ws_ping_interval", "ws_ping_timeout")


def _checked_int(name, value):
    # operator.index takes any real integer (numpy's included) and refuses
    # floats; bool is an int subclass, but `workers=True` is a mistake.
    if isinstance(value, bool):
        raise TypeError(f"{name} must be an int, not bool")
    try:
        return operator.index(value)
    except TypeError:
        raise TypeError(f"{name} must be an int, got {type(value).__name__}") from None


@dataclasses.dataclass
class Config:
    # --- loop / reactor -------------------------------------------------
    backend: str = "auto"  # R-020
    latency_mode: str = "balanced"  # R-060
    spin_us: int | None = None  # R-060 (None -> derived from latency_mode)
    # R-060: spin only while spins are finding work, instead of before
    # every park. A spin that nothing arrives during is spin_us of CPU
    # burned for no gain, and under sparse traffic that is nearly all of
    # them; the gate keeps spinning while more than about one spin in four
    # finds work and, below that, probes one park in eight, so dense
    # traffic reopens it within a few parks.
    # None -> derived from latency_mode (on unless "spin", whose
    # deployments have dedicated the core to it).
    adaptive_spin: bool | None = None
    # R-060/R-035: put each HTTP response on the wire the moment it is
    # wire-ready instead of corking it until the tick's flush phase.
    # Corking is the throughput choice and stays the default; immediate
    # flush costs syscalls and buys tail latency, because a response that
    # was ready first otherwise waits behind however many *other*
    # connections' app dispatch the same tick batched ahead of it.
    # None -> derived from latency_mode (on for "spin").
    immediate_flush: bool | None = None
    # --- kernel I/O -----------------------------------------------------
    accept_pool: int = 64  # R-032
    rio_cq_size: int = 65536  # R-041
    rio_rq_recv: int = 32  # R-042
    rio_rq_send: int = 32  # R-042
    loopback_fast_path: bool = True  # R-038 (benchmark-only relevance)
    tfo: bool = False  # R-038 TCP Fast Open on listeners
    # --- DNS (R-055) ------------------------------------------------------
    # serve()'s own default (on): a short server-side cache is a
    # reasonable tradeoff for a request-serving process. Loop() built
    # directly (bypassing Config) defaults to off, matching the
    # AbstractEventLoop contract (real asyncio.getaddrinfo never caches).
    dns_cache: bool = True
    dns_cache_ttl: float = 5.0  # documented: RFC TTLs ignored
    # ADR-44: lookups on up to this many threads of their own (started as
    # lookups need them), one per name at a time, instead of in the
    # default executor behind the application's blocking calls. 0 is
    # asyncio's arrangement, and what a Loop() built directly does.
    resolver_threads: int = 16
    # --- tasks / GC -------------------------------------------------------
    eager_tasks: bool = True  # R-056 / §16 (switchable interop escape hatch)
    gc_mode: str = "freeze"  # R-075 server default
    # R-075: with gc_mode="freeze", requests served before a second
    # gc.freeze() takes in what the first requests built lazily (route and
    # template caches, compiled statements); 0 freezes at startup only.
    warmup: int = 1000
    # R-075: generation 0's collection threshold once startup is done --
    # gc.set_threshold()'s first value, in every worker; the other two
    # stay as they are, and all three are put back when serve() returns.
    # None leaves the interpreter's (700 on CPython 3.11-3.13). Raising it
    # suits handlers that build thousands of objects per request and drop
    # them by reference counting: the young collections such a request
    # triggers find almost nothing to free, and each promotes what is
    # still being built towards the next full collection. On ADR-43's
    # workload (5,000 records built per request, 400,000 objects built
    # after startup) with gc_mode="freeze", 10_000 took the time in the
    # collector from 50% to 0% and the p99 from 33 ms to 1.1 ms. The
    # price: cyclic garbage waits for more allocations to be collected.
    gc_threshold: int | None = None
    # --- HTTP engine (R-080) ----------------------------------------------
    max_header_bytes: int = 64 * 1024
    max_headers: int = 100
    max_url: int = 8 * 1024
    request_line_timeout: float = 5.0
    keepalive_idle: float = 75.0
    # Finite by default: the engine buffers a whole request body before
    # dispatch, so `None` (unlimited) lets an unauthenticated client turn
    # one request into unbounded memory. Raise it, or set None explicitly,
    # for large-upload workloads; over the limit the client gets a 413.
    max_body: int | None = 16 * 1024 * 1024
    # R-087: accept a WebSocket client's offer of permessage-deflate. Off by
    # default: compression is CPU spent on the loop's thread for every
    # message of 1 KiB to 1 MiB, in exchange for bandwidth. It is negotiated
    # without context takeover, so it costs no memory per connection.
    ws_compression: bool = False
    # WebSocket keepalive, uvicorn's names and defaults: a Ping after this
    # many seconds without a frame from the peer, and the connection failed
    # (1011, which the application's websocket.disconnect reports) when
    # nothing arrives within ws_ping_timeout after it. Without it a peer
    # that vanished without closing (a dropped NAT mapping, a suspended
    # laptop) held its socket and the application's task for good. None
    # or 0 disables either: no Pings at all, or Pings that never fail.
    ws_ping_interval: float | None = 20.0
    ws_ping_timeout: float | None = 20.0
    # --- transports ---------------------------------------------------------
    write_high_water: int = 64 * 1024  # R-122 backpressure defaults
    write_low_water: int = 16 * 1024
    # R-059: TLS on the transports the application opens itself --
    # create_connection(ssl=...), start_tls(), create_server(ssl=...) --
    # driven by the Rust port of asyncio.sslproto rather than the standard
    # library's (ADR-38). (serve()'s own HTTPS is terminated in the engine
    # either way.) False, or CADELOOP_NATIVE_TLS=0 for any cadeloop loop,
    # selects the standard library's.
    native_tls: bool = True
    # --- HTTPS from certificate files (ADR-51) ------------------------------
    # uvicorn's names. With these, serve() loads the certificate itself and
    # terminates TLS with rustls -- TLS 1.2/1.3, ALPN http/1.1, no Python
    # per record -- or, with tls_backend="openssl", with an SSLContext built
    # from the same files. serve(ssl=SSLContext) remains for a context of
    # your own (it is always OpenSSL's).
    ssl_certfile: str | None = None  # PEM: the certificate chain, leaf first
    ssl_keyfile: str | None = None  # PEM private key; default: in ssl_certfile
    ssl_keyfile_password: str | None = None  # an encrypted key: OpenSSL only
    ssl_ca_certs: str | None = None  # PEM CAs that client certificates must chain to
    ssl_cert_reqs: int = 0  # client certificates: 0 none, 1 optional, 2 required (ssl.CERT_*)
    tls_backend: str = "rustls"
    # --- multi-process (§8) --------------------------------------------------
    workers: int = 0  # 0 -> one per CPU the process may run on (R-090)
    # R-091: pin each worker's loop thread to one CPU. Off by default:
    # measured on loopback it bought nothing (73.5k vs 76.3k requests per
    # worker CPU-second, pinned vs not), and pinning is a deployment
    # decision -- RSS-aligned NIC queues on dedicated hardware -- that
    # shared or virtualised CPUs mostly punish (a pinned worker cannot move
    # off a busy core). uvicorn and gunicorn do not pin either.
    pin: bool = False
    grace: float = 10.0  # R-092 graceful drain seconds
    # --- misc ----------------------------------------------------------------
    access_log: bool = False  # R-140
    # R-140, the native access log: written from Rust by a thread that
    # never takes the GIL, instead of through the logging module (which
    # costs several times the request it logs). A path to append to, or
    # "-" for standard output. Independent of `access_log`: both can be on.
    access_log_file: str | None = None
    access_log_format: str = "text"
    # A "module:callable" called once per loop tick with a list of the
    # requests that finished in it, as (client, method, target, status,
    # duration_ms) tuples. serve() also takes the callable itself.
    access_log_tap: str | None = None
    # R-141: serve stats() as JSON on 127.0.0.1:<port>. Bound by one
    # worker only (see server._start_stats_endpoint) -- the payload names
    # which. None disables it.
    stats_endpoint: int | None = None

    def __post_init__(self):
        for field in _BOOL_FIELDS:
            if not isinstance(getattr(self, field), bool):
                # A string here was stored as given and read as truthy:
                # access_log="false" turned the access log ON.
                raise TypeError(
                    f"{field} must be a bool, got {type(getattr(self, field)).__name__}"
                )
        for field in ("adaptive_spin", "immediate_flush"):
            value = getattr(self, field)
            if value is not None and not isinstance(value, bool):
                raise TypeError(f"{field} must be a bool or None, got {type(value).__name__}")
        if self.backend not in _BACKENDS:
            raise ValueError(
                f"backend must be one of {_BACKENDS}, got {self.backend!r}"
            )
        if self.backend == "rio" and not os.environ.get("CADELOOP_ALLOW_EXPERIMENTAL_RIO"):
            raise ValueError(
                "backend='rio' is experimental and unvalidated on real Windows "
                "hardware — every machine tested so far has hit either an "
                "OS-level RIO initialization failure or a data-path stall (see "
                "docs/roadmap.md's M3 entry). 'auto' already avoids it and stays "
                "on the hardware-validated IOCP backend. To opt in anyway (e.g. "
                "for RIO diagnosis with tools/windows/rio_smoke.py or "
                "rio_bisect.py), set CADELOOP_ALLOW_EXPERIMENTAL_RIO=1, or "
                "construct cadeloop.Loop(backend='rio') directly."
            )
        if self.latency_mode not in LATENCY_PRESETS:
            raise ValueError(
                f"latency_mode must be one of {tuple(LATENCY_PRESETS)}, "
                f"got {self.latency_mode!r}"
            )
        if self.gc_mode not in _GC_MODES:
            raise ValueError(
                f"gc_mode must be one of {_GC_MODES}, got {self.gc_mode!r}"
            )
        if self.access_log_format not in _ACCESS_LOG_FORMATS:
            raise ValueError(
                f"access_log_format must be one of {_ACCESS_LOG_FORMATS}, got {self.access_log_format!r}"
            )
        if self.tls_backend not in _TLS_BACKENDS:
            raise ValueError(f"tls_backend must be one of {_TLS_BACKENDS}, got {self.tls_backend!r}")
        for field in _TLS_FILE_FIELDS:
            value = getattr(self, field)
            if value is not None and (not isinstance(value, str) or not value):
                raise TypeError(f"{field} must be a non-empty str or None, got {value!r}")
        if self.ssl_certfile is None:
            stray = [f for f in _TLS_FILE_FIELDS[1:] if getattr(self, f) is not None]
            if stray:
                raise ValueError(f"{', '.join(stray)} given without ssl_certfile")
        for field in ("access_log_file", "access_log_tap"):
            value = getattr(self, field)
            if value is not None and (not isinstance(value, str) or not value):
                raise TypeError(f"{field} must be a non-empty str or None, got {value!r}")
        if self.access_log_tap is not None:
            module, sep, attr = self.access_log_tap.partition(":")
            if not sep or not module or not attr:
                raise ValueError(
                    f"access_log_tap must be 'module:callable', got {self.access_log_tap!r}"
                )
        if self.spin_us is None:
            self.spin_us = LATENCY_PRESETS[self.latency_mode]
        if self.adaptive_spin is None:
            self.adaptive_spin = self.latency_mode != "spin"
        if self.immediate_flush is None:
            self.immediate_flush = self.latency_mode == "spin"
        for field, (minimum, maximum) in _INT_FIELDS.items():
            value = _checked_int(field, getattr(self, field))
            if value < minimum:
                raise ValueError(f"{field} must be >= {minimum}")
            if maximum is not None and value > maximum:
                raise ValueError(f"{field} must be <= {maximum}")
            setattr(self, field, value)
        for field, (minimum, maximum) in _OPTIONAL_INT_FIELDS.items():
            value = getattr(self, field)
            if value is None:
                continue
            value = _checked_int(field, value)
            if not minimum <= value <= maximum:
                raise ValueError(f"{field} must be None or in {minimum}..{maximum}")
            setattr(self, field, value)
        for field in _FLOAT_FIELDS:
            value = getattr(self, field)
            if isinstance(value, bool) or not isinstance(value, numbers.Real):
                raise TypeError(f"{field} must be a number, got {type(value).__name__}")
            value = float(value)
            # NaN fails every comparison, so a bare `< 0` check waves it
            # through -- and a NaN request timeout converts to zero
            # downstream, silently disabling the slow-request guard it was
            # meant to configure. An infinite grace is the same shape:
            # a shutdown that waits without a usable bound. These arrive
            # from environment variables and CLI flags as readily as from
            # code, so they are worth rejecting where they are read.
            if not math.isfinite(value):
                raise ValueError(f"{field} must be a finite number, got {value!r}")
            if value < 0:
                raise ValueError(f"{field} must be >= 0")
            setattr(self, field, value)
        for field in _OPTIONAL_FLOAT_FIELDS:
            value = getattr(self, field)
            if value is None:
                continue
            if isinstance(value, bool) or not isinstance(value, numbers.Real):
                raise TypeError(f"{field} must be a number or None, got {type(value).__name__}")
            value = float(value)
            if not math.isfinite(value) or value < 0:
                raise ValueError(f"{field} must be None or a finite number >= 0, got {value!r}")
            setattr(self, field, value)
        # (Non-negative watermarks are checked above, BEFORE this ordering:
        # `write_low_water=-1, write_high_water=0` is ordered, and the
        # negative value used to reach CoreLoop's usize argument.)
        if self.write_low_water > self.write_high_water:
            raise ValueError("write_low_water must be <= write_high_water")
        # Each alone fits a u32; their sum is what a request queue reserves,
        # and past the queue's cap every connection's registration failed.
        if self.rio_rq_recv + self.rio_rq_send > _RIO_CQ_MAX:
            raise ValueError(f"rio_rq_recv + rio_rq_send must be <= {_RIO_CQ_MAX}")
        if self.ssl_cert_reqs and self.ssl_ca_certs is None:
            raise ValueError("ssl_cert_reqs verifies client certificates against ssl_ca_certs: set it")
        if self.ssl_keyfile_password is not None and self.tls_backend == "rustls":
            raise ValueError(
                "ssl_keyfile_password: rustls does not decrypt private keys -- "
                "use tls_backend='openssl', or an unencrypted key"
            )

    @classmethod
    def from_env(cls, prefix: str = "CADELOOP_") -> "Config":
        """Build a Config from ``{prefix}{FIELD}`` environment variables."""
        kwargs = {}
        hints = typing.get_type_hints(cls)
        for f in dataclasses.fields(cls):
            raw = os.environ.get(prefix + f.name.upper())
            if raw is None:
                continue
            kwargs[f.name] = _parse(raw, hints[f.name], f.name)
        return cls(**kwargs)


def _parse(raw: str, hint, name: str):
    optional = typing.get_origin(hint) in (typing.Union, __import__("types").UnionType)
    if optional:
        args = [a for a in typing.get_args(hint) if a is not type(None)]
        if raw.strip().lower() in ("none", ""):
            return None
        hint = args[0]
    if hint is bool:
        low = raw.strip().lower()
        if low in ("1", "true", "yes", "on"):
            return True
        if low in ("0", "false", "no", "off"):
            return False
        raise ValueError(f"invalid boolean for {name}: {raw!r}")
    try:
        if hint is int:
            return int(raw)
        if hint is float:
            return float(raw)
    except ValueError:
        raise ValueError(f"invalid {hint.__name__} for {name}: {raw!r}") from None
    return raw
