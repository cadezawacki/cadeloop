"""TCP surface of the facade: create_connection / create_server / Server,
sock_* readiness helpers, and TLS via the stdlib ``asyncio.sslproto``
compatibility path (R-059: "fall back to a compatibility path built on
ssl.MemoryBIO in Python (correctness first)"; the native OpenSSL engine
replaces it in M4). Mixed into ``cadeloop.Loop``.
"""

from __future__ import annotations

import asyncio
import collections.abc
import errno
import itertools
import os
import socket
import stat
import sys
from asyncio import sslproto, staggered, tasks, trsock
from asyncio.base_events import _interleave_addrinfos, _ipaddr_info

# Everything logged here is a message asyncio itself logs, so it goes to
# asyncio's logger, where applications already route it.
from asyncio.log import logger

from . import _core

try:
    import ssl as ssl_module
except ImportError:  # pragma: no cover
    ssl_module = None

__all__ = ["TcpSurface", "Server"]

# asyncio is not one thing: 3.12 and 3.13 each changed behavior a caller
# can see (ADR-45). cadeloop follows the asyncio of the interpreter it is
# running on, so these are consulted wherever the versions part ways. On
# 3.11 both are False and every path below is the one it always was.
_PY312 = sys.version_info >= (3, 12)
_PY313 = sys.version_info >= (3, 13)

_SSL_STATE = getattr(sslproto, "SSLProtocolState", None)


class _SSLProtocol(sslproto.SSLProtocol):
    """asyncio's SSLProtocol without two faults in how it shuts down.

    Both start in the same place. When the peer's EOF arrives while the
    application has reading paused, sslproto goes to FLUSHING and waits
    for resume_reading() to hand over what it still holds and finish.

    * An application that calls close() instead is ignored -- FLUSHING
      reads as a shutdown already under way -- and nothing ends the
      connection after that: no connection_lost, and the socket stays
      open. asyncio's own transport is found by the garbage collector in
      the end and closed with a ResourceWarning; one this loop owns is
      not garbage, so here the descriptor was gone for the life of the
      loop. aiohttp over HTTPS gets there by leaving a large response
      unread after the server has closed its side.
    * abort() from the data_received which the resumed flush delivers
      leaves _do_flush asking for SHUTDOWN from UNWRAPPED: a RuntimeError
      in the loop's exception handler for a connection closed as asked.

    CPython 3.11, 3.12 and 3.13 alike. The native port carries the same
    two changes (crates/pyshim/src/tls.rs; ADR-38).
    """

    _flush_parked = False

    def eof_received(self):
        keep_open = super().eof_received()
        # True comes from one place: the branch that parks the flush.
        self._flush_parked = keep_open is True
        return keep_open

    def _resume_reading(self):
        # A parked flush is now the queued resume()'s to carry out.
        self._flush_parked = False
        super()._resume_reading()

    def _start_shutdown(self):
        if self._flush_parked and self._state == _SSL_STATE.FLUSHING:
            # It will not resume: finish, without what it chose not to read.
            self._flush_parked = False
            self._do_flush()
        else:
            super()._start_shutdown()

    def _do_flush(self):
        self._do_read()
        if self._state == _SSL_STATE.FLUSHING:
            self._set_state(_SSL_STATE.SHUTDOWN)
            self._do_shutdown()


# The overrides lean on sslproto's private names, which 3.11 to 3.13 share.
# An asyncio that has moved on from them gets its own class, untouched.
_LEANS_ON = ("_do_flush", "_do_read", "_do_shutdown", "_resume_reading", "_set_state", "_start_shutdown")
_STDLIB_SSL_PROTOCOL = (
    _SSLProtocol
    if _SSL_STATE is not None and all(hasattr(sslproto.SSLProtocol, name) for name in _LEANS_ON)
    else sslproto.SSLProtocol
)


def _fileno(fd):
    """selectors' _fileobj_to_fd: an int, or an object with fileno();
    anything else is a ValueError, not an AttributeError/OverflowError
    from deeper down."""
    if isinstance(fd, int):
        fileno = fd
    else:
        try:
            fileno = int(fd.fileno())
        except (AttributeError, TypeError, ValueError):
            raise ValueError(f"Invalid file object: {fd!r}") from None
    if fileno < 0:
        raise ValueError(f"Invalid file descriptor: {fileno}")
    return fileno


def _pipe_handle(fd, fileno):
    """Windows: the HANDLE a watch on ``fileno`` reads through if it is not
    a socket (ADR-52). Passing it is what lets the core watch a pipe at all;
    the loop's own socket paths pass none.

    A number alone is ambiguous there: C runtime descriptors (``os.pipe()``,
    ``sys.stdin.fileno()``, any file object) and raw HANDLEs are both small
    integers. Descriptors are what ``fileno()`` means to Python, so they win,
    except for the objects whose ``fileno()`` is documented to be the HANDLE
    itself; a number no descriptor has is taken as a HANDLE. The core tries
    sockets before any of this.
    """
    if not isinstance(fd, int):
        from asyncio.windows_utils import PipeHandle
        from multiprocessing.connection import PipeConnection

        if isinstance(fd, (PipeHandle, PipeConnection)):
            return fileno
    import msvcrt

    try:
        handle = msvcrt.get_osfhandle(fileno)
    except (OSError, OverflowError, ValueError):
        return fileno
    # -2: a descriptor with no stream behind it (stdin in a GUI process).
    return handle if handle >= 0 else fileno


def _seekable(file):
    """Whether the sendfile paths may set `file`'s position. They restore
    it (and the fallbacks start from `offset` even when it is 0), but a
    pipe or a socket file has no position: seeking one raised
    UnsupportedOperation after its data had already gone out."""
    try:
        return file.seekable()
    except AttributeError:
        return hasattr(file, "seek")
    except (OSError, ValueError):
        return False


def _check_ssl_socket(sock):
    """base_events._check_ssl_socket: a sock= passed to
    create_connection/create_server/connect_accepted_socket must be a
    plain socket cadeloop can wrap in its own transport — an
    already-wrapped ssl.SSLSocket has its own I/O semantics that would
    silently double-wrap or misbehave."""
    if ssl_module is not None and isinstance(sock, ssl_module.SSLSocket):
        raise TypeError("Socket cannot be of type SSLSocket")


def _port_unreachable(sock, exc):
    """Whether `exc`, raised by a receive on `sock`, is Windows reporting
    the ICMP "port unreachable" that an earlier datagram from the socket
    drew. A plain receive gets that report as WSAECONNRESET; the socket
    keeps working (`_port_unreachable_error` says what it stands for)."""
    return (
        sys.platform == "win32"
        and isinstance(exc, ConnectionResetError)
        and sock.type == socket.SOCK_DGRAM
    )


def _port_unreachable_error(sock):
    """What a sock_recvfrom() that got a port-unreachable report on Windows
    raises: ConnectionRefusedError for a connected socket, as Linux raises
    there, and nothing (None) for an unconnected one. That one gets what
    asyncio's proactor returns, an empty datagram from no address:
    CPython's own test_datagram_send_to_non_listening_address_recvfrom
    waits for exactly that, so waiting on for a real datagram, as Linux
    does (it reports no ICMP error to an unconnected socket), hangs code
    written for asyncio on Windows."""
    try:
        sock.getpeername()
    except OSError:
        return None
    return ConnectionRefusedError(errno.ECONNREFUSED, "Connection refused")


# socket()-creation failures that CPython's create_server treats as
# "skip this address family" during multi-family resolution. The core
# reports those by returning None (tcp_listen's skip_unavailable); this
# covers one that raises instead. WSAEAFNOSUPPORT rides along because the
# native listener surfaces raw Winsock codes on Windows.
_AF_UNAVAILABLE = frozenset(
    {errno.EAFNOSUPPORT, getattr(errno, "WSAEAFNOSUPPORT", errno.EAFNOSUPPORT)}
)

# How the core words a bind failure (asyncio's wording).
_BIND_ERROR_PREFIX = "error while attempting to bind on address"



class Server(asyncio.AbstractServer):
    """asyncio.AbstractServer implementation over native listeners."""

    def __init__(self, loop, entries, factory, accept_pool, serving, sock=None):
        # entries: list of (lid, sockname, rawfd)
        self._loop = loop
        self._entries = entries
        self._factory = factory
        self._accept_pool = accept_pool
        self._serving = serving
        self._closed = False
        # create_server(sock=...): the caller's socket, which the listener
        # uses (and closes) itself rather than a detached descriptor.
        self._sock = sock
        # Duplicates behind `sockets` for listeners the core created.
        self._dups = None
        # Connections accepted and not yet lost (asyncio's _active_count):
        # wait_closed() waits for them, not merely for close().
        self._active_count = 0
        self._waiters = []
        # The future serve_forever() parks on, so close() can wake it.
        self._serving_forever = None
        # create_unix_server(cleanup_socket=True): (path, inode) of the
        # socket file to remove when the server closes.
        self._unix_cleanup = None
        for lid, _name, _fd in entries:
            loop._core.listener_set_server(lid, self)

    # -- connection accounting (called by the core) -----------------------

    def _attach(self):
        self._active_count += 1

    def _detach(self):
        self._active_count -= 1
        if self._active_count == 0 and self._closed:
            self._wakeup()

    def _wakeup(self):
        waiters, self._waiters = self._waiters, None
        for waiter in waiters or ():
            if not waiter.done():
                waiter.set_result(None if _PY312 else waiter)

    # -- the connections it accepted (asyncio's from 3.13) -----------------

    def _client_transports(self):
        # Asked of the core when wanted, rather than kept here: a set to
        # maintain per accepted connection would be paid by every server
        # for a call made once, at shutdown.
        try:
            return self._loop._core.server_transports(self)
        except RuntimeError:
            return []  # the loop is closed, and its connections with it

    def close_clients(self):
        """Close every connection this server accepted: buffered data is
        still sent."""
        for transport in self._client_transports():
            transport.close()

    def abort_clients(self):
        """Close every connection this server accepted, immediately."""
        for transport in self._client_transports():
            transport.abort()

    # -- introspection ----------------------------------------------------

    @property
    def sockets(self):
        if self._closed:
            # asyncio reports an empty tuple after close. Rebuilding here
            # would duplicate descriptors the native listener has already
            # closed -- raising EBADF, or worse, handing back a duplicate
            # of whatever unrelated socket has since reused the number.
            return ()
        # TransportSockets, as asyncio returns: they refuse close() and
        # setblocking(True), either of which would break the listener.
        if self._sock is not None:
            return (trsock.TransportSocket(self._sock),)
        if self._dups is None:
            socks = []
            for _lid, _name, fd in self._entries:
                # Duplicate so the reporting socket's lifetime is
                # independent of the native listener. On Windows a SOCKET
                # is a kernel handle, not a CRT fd — os.dup() raises EBADF
                # there (found by the first Windows run); WSADuplicateSocket
                # via share/fromshare is the documented dup.
                if sys.platform == "win32":
                    tmp = socket.socket(fileno=fd)
                    try:
                        socks.append(socket.fromshare(tmp.share(os.getpid())))
                    finally:
                        tmp.detach()  # never close the native listener
                else:
                    socks.append(socket.socket(fileno=os.dup(fd)))
            self._dups = socks
        return tuple(trsock.TransportSocket(s) for s in self._dups)

    @property
    def _sockets(self):
        # asyncio's attribute (code and tests read it): the listening
        # socket objects, None once the server is closed.
        if self._closed:
            return None
        return [s._sock for s in self.sockets]

    def get_loop(self):
        return self._loop

    def is_serving(self):
        return self._serving and not self._closed

    # -- lifecycle --------------------------------------------------------

    async def start_serving(self):
        if self._closed:
            raise RuntimeError(f"server {self!r} is closed")
        if not self._serving:
            self._serving = True
            for lid, _name, _fd in self._entries:
                self._loop._core.listener_start(lid)

    async def serve_forever(self):
        if self._serving_forever is not None:
            raise RuntimeError(f"server {self!r} is already being awaited on serve_forever()")
        if self._closed:
            raise RuntimeError(f"server {self!r} is closed")
        await self.start_serving()
        # Held, not anonymous. An anonymous future is unreachable from
        # close(), so a server closed by another task left this coroutine
        # parked for good -- even after wait_closed() returned -- and the
        # caller had to separately cancel a server it had already closed.
        self._serving_forever = self._loop.create_future()
        try:
            await self._serving_forever
        except asyncio.CancelledError:
            try:
                self.close()
                if _PY313:
                    # 3.13 closes the connections too: wait_closed() now
                    # waits for them, and nobody else is going to.
                    self.close_clients()
                await self.wait_closed()
            finally:
                raise
        finally:
            self._serving_forever = None

    def close(self):
        if self._closed:
            return
        self._closed = True
        self._serving = False
        for lid, _name, _fd in self._entries:
            try:
                self._loop._core.listener_close(lid)
            except RuntimeError:
                pass  # loop already closed
        if self._dups:
            for s in self._dups:
                s.close()
        self._dups = None
        self._entries = []  # the raw descriptors are gone; do not reuse them
        cleanup, self._unix_cleanup = self._unix_cleanup, None
        if cleanup is not None:
            # Only the file this server made: a path that has since been
            # replaced by somebody else's socket is theirs.
            path, inode = cleanup
            try:
                if os.stat(path).st_ino == inode:
                    os.unlink(path)
            except FileNotFoundError:
                pass
            except OSError as err:
                logger.error("Unable to clean up listening UNIX socket %r: %r", path, err)
        # Cancelled rather than resolved, matching the stdlib: serve_forever
        # raises CancelledError when its server is closed underneath it.
        fut, self._serving_forever = self._serving_forever, None
        if fut is not None and not fut.done():
            fut.cancel()
        if self._active_count == 0:
            self._wakeup()

    async def wait_closed(self):
        # The interpreter's own semantics. 3.12 and later: until the server
        # is closed AND every connection it accepted is lost, in whichever
        # order that happens. 3.11: the same for a call made before
        # close(), but a call made after close() returns at once, live
        # connections or not -- a quirk programs written for 3.11 may
        # rely on, so it is kept there.
        if self._waiters is None or (self._closed and not _PY312):
            return
        waiter = self._loop.create_future()
        self._waiters.append(waiter)
        try:
            await waiter
        finally:
            # _wakeup takes the whole list once the server closes. Until
            # then, cancelled waits must not accumulate for its lifetime.
            if self._waiters is not None:
                self._waiters.remove(waiter)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        self.close()
        await self.wait_closed()

    def __repr__(self):
        return f"<{self.__class__.__name__} sockets={self.sockets!r}>"


class TcpSurface:
    """create_connection / create_server / sock_* mixin for Loop."""

    # -- outgoing ---------------------------------------------------------

    async def create_connection(
        self,
        protocol_factory,
        host=None,
        port=None,
        *,
        ssl=None,
        family=0,
        proto=0,
        flags=0,
        sock=None,
        local_addr=None,
        server_hostname=None,
        ssl_handshake_timeout=None,
        ssl_shutdown_timeout=None,
        happy_eyeballs_delay=None,
        interleave=None,
        all_errors=False,
    ):
        # all_errors: asyncio's from 3.12, taken on every version.
        if server_hostname is not None and not ssl:
            raise ValueError("server_hostname is only meaningful with ssl")
        if ssl:
            if server_hostname is None:
                if not host:
                    raise ValueError("You must set server_hostname when using ssl without a host")
                server_hostname = host
        if ssl_handshake_timeout is not None and not ssl:
            raise ValueError("ssl_handshake_timeout is only meaningful with ssl")
        if ssl_shutdown_timeout is not None and not ssl:
            raise ValueError("ssl_shutdown_timeout is only meaningful with ssl")

        if sock is not None:
            if host is not None or port is not None:
                raise ValueError("host/port and sock can not be specified at the same time")
            _check_ssl_socket(sock)
            # Checked before ownership transfers, as create_server() and
            # connect_accepted_socket() already do. A datagram socket here
            # got the native STREAM transport, which applies byte-stream
            # flow control and EOF semantics to packet I/O -- and an
            # unconnected UDP socket then fails on the first write with no
            # destination.
            if sock.type != socket.SOCK_STREAM:
                raise ValueError(f"a stream socket was expected, got {sock!r}")
            # Not detached: the caller's socket keeps owning the
            # descriptor, so it stays usable (getsockname(), options) while
            # the transport lives, and the transport's close closes it --
            # asyncio's contract.
            sock.setblocking(False)
            return await self._wrap_outgoing(
                sock.fileno(),
                protocol_factory,
                ssl,
                server_hostname,
                ssl_handshake_timeout,
                ssl_shutdown_timeout,
                owner=sock,
            )

        # Either one is enough to resolve, as in base_events: a missing
        # host is getaddrinfo's loopback, a missing port is port 0.
        if host is None and port is None:
            raise ValueError("host and port was not specified and no sock specified")

        if happy_eyeballs_delay is not None and interleave is None:
            # RFC 6555 default: interleave by address family once racing
            # is on (matches base_events.create_connection).
            interleave = 1

        infos = await self._ensure_resolved(
            (host, port), family=family, type=socket.SOCK_STREAM, proto=proto, flags=flags
        )
        if not infos:
            raise OSError("getaddrinfo() returned empty list")
        laddr_infos = None
        if local_addr is not None:
            laddr_infos = await self._ensure_resolved(
                local_addr, family=family, type=socket.SOCK_STREAM, proto=proto, flags=flags
            )
            if not laddr_infos:
                raise OSError("getaddrinfo() returned empty list")
        if interleave:
            infos = _interleave_addrinfos(infos, interleave)

        # One list per attempt, flattened at the end -- the shape of
        # base_events._connect_sock, so the error raised when every
        # attempt fails is the one asyncio would raise.
        exceptions = []
        # Every descriptor an attempt connected, until one of them is
        # wrapped in a transport. A connect hands back a bare descriptor,
        # not a socket object a collector would close, so anything that
        # drops one -- a cancellation unwinding this call after an attempt
        # connected (the caller's timeout, staggered_race abandoning the
        # winner it had picked), or a second attempt that connected too --
        # left that connection open for good.
        connected = []

        # No frame may be left holding a list an error is in: a failed
        # attempt's frames stay alive through the traceback of the error
        # they raised, so a list kept in one makes that error reachable
        # from itself -- a cycle only the collector can free, with the
        # frames and whatever they hold. Hence the `= None`s below, the
        # lambda (functools.partial would hold its arguments), and taking
        # only the first item of what staggered_race returns.
        async def attempt(address, af):
            my_exceptions = []
            exceptions.append(my_exceptions)
            try:
                try:
                    fd = await self._connect_one(address, af, laddr_infos, my_exceptions)
                except OSError as exc:
                    my_exceptions.append(exc)
                    raise
            finally:
                my_exceptions = None
            connected.append(fd)
            return fd

        fd = None
        try:
            if happy_eyeballs_delay is None:
                for af, _st, _pr, _cname, address in infos:
                    try:
                        fd = await attempt(address, af)
                        break
                    except OSError:
                        continue
            else:
                # Staggered concurrent attempts (RFC 6555): a slow/broken
                # address family no longer stalls every later candidate
                # behind it — reuses stdlib's own racing logic, just racing
                # the native tcp_connect fast path instead of a plain socket.
                fd = (
                    await staggered.staggered_race(
                        (
                            (lambda address=address, af=af: attempt(address, af))
                            for af, _st, _pr, _cname, address in infos
                        ),
                        happy_eyeballs_delay,
                        loop=self,
                    )
                )[0]
            if fd is None:
                exceptions = [exc for sub in exceptions for exc in sub]
                if all_errors:
                    raise ExceptionGroup("create_connection failed", exceptions)
                if len(exceptions) == 1:
                    raise exceptions[0]
                if not exceptions and _PY313:
                    # Nothing was collected: the attempts ran out of time
                    # rather than failing (3.13's wording for it).
                    raise TimeoutError("create_connection failed")
                # If they all have the same str(), raise one.
                model = str(exceptions[0])
                if all(str(exc) == model for exc in exceptions):
                    raise exceptions[0]
                raise OSError(
                    "Multiple exceptions: {}".format(", ".join(str(exc) for exc in exceptions))
                )
        finally:
            # A successful fallback or cancellation can also leave earlier
            # errors pointing back to this list through attempt's closure.
            exceptions = None
            for other in connected:
                if other != fd:
                    self._core.discard_socket(other)
        return await self._wrap_outgoing(
            fd, protocol_factory, ssl, server_hostname, ssl_handshake_timeout, ssl_shutdown_timeout
        )

    async def _ensure_resolved(self, address, *, family=0, type=socket.SOCK_STREAM, proto=0, flags=0):
        """base_events._ensure_resolved: an address whose host is already
        an IP literal needs no lookup. Sending it through getaddrinfo cost
        an executor round trip per call -- about 38us each, three of them
        for a create_server/create_connection/create_datagram_endpoint
        triple -- and its result is the same."""
        host, port = address[:2]
        info = _ipaddr_info(host, port, family, type, proto, *address[2:])
        if info is not None:
            return [info]
        return await self.getaddrinfo(host, port, family=family, type=type, proto=proto, flags=flags)

    async def _connect_one(self, address, af, laddr_infos, my_exceptions):
        """One native connect to `address` (a full sockaddr: an IPv6 one
        carries the interface scope a link-local peer needs), bound to the
        first of `laddr_infos` of the same family that will bind."""
        fut = self.create_future()
        try:
            if laddr_infos is None:
                op = self._core.tcp_connect(address, fut, None)
            else:
                op = None
                for lfamily, _lst, _lpr, _lcname, laddr in laddr_infos:
                    if lfamily != af:
                        continue
                    try:
                        op = self._core.tcp_connect(address, fut, laddr)
                        break
                    except OSError as exc:
                        # The core words a bind failure as asyncio does; any
                        # other failure (no socket of this family) ends the
                        # attempt, as socket() failing does in base_events.
                        if not (exc.strerror or "").startswith(_BIND_ERROR_PREFIX):
                            raise
                        my_exceptions.append(exc)
                if op is None:
                    if my_exceptions:
                        raise my_exceptions.pop()
                    raise OSError(f"no matching local address with family={af!r} found")
        finally:
            # This frame outlives the call in the traceback of what it
            # raises; see create_connection.
            my_exceptions = None
        try:
            return await fut
        except (asyncio.CancelledError, GeneratorExit):
            # GeneratorExit too: a coroutine closed rather than cancelled
            # (its task destroyed while pending) left `fut` uncancelled, and
            # the connect's completion then handed it a connected descriptor
            # nobody would ever close.
            if fut.done() and not fut.cancelled() and fut.exception() is None:
                # Connected before the cancellation landed -- a timeout
                # firing in the iteration the connect completed, or a
                # Happy Eyeballs attempt that finished alongside the
                # winner: the future holds a connected descriptor that
                # nothing else will ever close.
                self._core.discard_socket(fut.result())
            else:
                # Cancel the native op too. Every losing Happy Eyeballs
                # attempt lands here, so without this each connection
                # leaves N-1 sockets in a half-open connect until the OS
                # times them out -- which can be minutes. The completion
                # still arrives and closes the socket; this only brings
                # that forward. Cancelled here as well (a no-op after a
                # task's cancel()), so the completion closes its socket.
                fut.cancel()
                self._core.cancel_connect(op)
            raise
        except OSError as exc:
            if exc.errno is None:
                raise
            # base_events' wording, so the address that refused is named.
            raise OSError(exc.errno, f"Connect call failed {address}") from None
        finally:
            # `fut` holds the failure, whose traceback holds this frame,
            # which holds `fut`: a reference cycle per refused connect,
            # left to the collector. (The OSError raised above carries
            # this frame as well; with `fut` cleared it no longer reaches
            # back to it.)
            fut = None

    async def _wrap_outgoing(
        self,
        fd,
        protocol_factory,
        ssl,
        server_hostname,
        ssl_handshake_timeout,
        ssl_shutdown_timeout,
        *,
        server_side=False,
        owner=None,
    ):
        # Without an `owner` socket object, nothing owns this descriptor
        # until attach_stream() takes it: it came back from a native
        # connect. A protocol_factory that raises (or an SSLContext that
        # will not build) therefore leaked one connected socket per failure
        # -- invisible until the process ran out. A caller's own socket
        # (`owner`) is left to the caller on failure, as asyncio leaves it.
        def discard():
            if owner is None:
                self._core.discard_socket(fd)

        if not ssl:
            try:
                protocol = protocol_factory()
            except BaseException:
                discard()
                raise
            transport = self._core.attach_stream(fd, protocol, owner)
            return transport, protocol
        # Everything up to attach_stream() belongs in the rollback, not
        # just the factory calls: `_make_ssl_context` hands back anything
        # that is not a bool unchanged, so `ssl="bad"` reaches
        # `_make_ssl_protocol` and raises inside wrap_bio -- and with the
        # protocol built outside this try, that raised past the only code
        # that would have closed the descriptor.
        try:
            sslcontext = self._make_ssl_context(ssl, server_side=server_side)
            app_protocol = protocol_factory()
            waiter = self.create_future()
            protocol = self._make_ssl_protocol(
                app_protocol,
                sslcontext,
                waiter,
                server_side=server_side,
                server_hostname=server_hostname,
                ssl_handshake_timeout=ssl_handshake_timeout,
                ssl_shutdown_timeout=ssl_shutdown_timeout,
            )
            # Taken now, as selector_events._make_ssl_transport does:
            # SSLProtocol.connection_lost clears the attribute, so reading
            # it after the handshake returned None for any connection that
            # had already died -- a handshake that failed without failing
            # the waiter came back as a successful `(None, protocol)`.
            app_transport = protocol._app_transport
        except BaseException:
            discard()
            raise
        transport = self._core.attach_stream(fd, protocol, owner)
        try:
            await waiter  # handshake
        except BaseException:
            # Cancellation (an application wrapping this in wait_for) or a
            # handshake failure both land here. The transport is already
            # attached and the SSL protocol would otherwise keep the socket
            # until its own handshake timeout -- and could still complete
            # and call into the application protocol after the caller
            # believes the connection attempt was abandoned.
            transport.close()
            raise
        return app_transport, app_protocol

    async def connect_accepted_socket(
        self,
        protocol_factory,
        sock,
        *,
        ssl=None,
        ssl_handshake_timeout=None,
        ssl_shutdown_timeout=None,
    ):
        """Wrap an already-connected, externally-accepted socket (e.g.
        handed off between processes) in a transport/protocol pair —
        the generic counterpart to this project's own multi-worker
        socket.share/fromshare handoff (server.py), at the public
        AbstractEventLoop level."""
        if sock.type != socket.SOCK_STREAM:
            raise ValueError(f"A Stream Socket was expected, got {sock!r}")
        if ssl_handshake_timeout is not None and not ssl:
            raise ValueError("ssl_handshake_timeout is only meaningful with ssl")
        if ssl_shutdown_timeout is not None and not ssl:
            raise ValueError("ssl_shutdown_timeout is only meaningful with ssl")
        _check_ssl_socket(sock)
        sock.setblocking(False)
        return await self._wrap_outgoing(
            sock.fileno(),
            protocol_factory,
            ssl,
            None,
            ssl_handshake_timeout,
            ssl_shutdown_timeout,
            server_side=True,
            owner=sock,
        )

    async def start_tls(
        self,
        transport,
        protocol,
        sslcontext,
        *,
        server_side=False,
        server_hostname=None,
        ssl_handshake_timeout=None,
        ssl_shutdown_timeout=None,
    ):
        """Upgrade an established transport to TLS (sslproto path)."""
        if ssl_module is None:
            raise RuntimeError("Python ssl module is not available")
        # base_events.start_tls's checks. Without the first, a missing
        # context reached SSLProtocol, which builds a default *client*
        # context for it -- a server-side upgrade then waited out the
        # handshake timeout instead of failing at the call.
        if not isinstance(sslcontext, ssl_module.SSLContext):
            raise TypeError(
                f"sslcontext is expected to be an instance of ssl.SSLContext, got {sslcontext!r}"
            )
        if not getattr(transport, "_start_tls_compatible", False):
            raise TypeError(f"transport {transport!r} is not supported by start_tls()")
        waiter = self.create_future()
        ssl_protocol = self._make_ssl_protocol(
            protocol,
            sslcontext,
            waiter,
            server_side=server_side,
            server_hostname=server_hostname,
            ssl_handshake_timeout=ssl_handshake_timeout,
            ssl_shutdown_timeout=ssl_shutdown_timeout,
            call_connection_made=False,
        )
        transport.pause_reading()
        if _PY313 and server_side:
            # 3.13 (gh-142352): what a StreamReader already read past the
            # point of the upgrade is the start of the client's handshake,
            # and belongs to the TLS layer, not to the application.
            from asyncio.streams import StreamReaderProtocol

            if isinstance(protocol, StreamReaderProtocol):
                reader = getattr(protocol, "_stream_reader", None)
                buffered = getattr(reader, "_buffer", None)
                if buffered:
                    ssl_protocol._incoming.write(buffered)
                    buffered.clear()
        transport.set_protocol(ssl_protocol)
        conmade = self.call_soon(ssl_protocol.connection_made, transport)
        resume = self.call_soon(transport.resume_reading)
        try:
            await waiter
        except BaseException:
            transport.close()
            conmade.cancel()
            resume.cancel()
            raise
        return ssl_protocol._app_transport

    def _make_ssl_context(self, ssl, *, server_side):
        if ssl_module is None:
            raise RuntimeError("stdlib ssl module is not available")
        if isinstance(ssl, bool):
            # None: SSLProtocol builds the default context itself, exactly
            # as asyncio does -- including dropping the hostname check for
            # `server_hostname=''`, and refusing ssl=True server-side.
            return None
        return ssl

    def _make_ssl_protocol(self, app_protocol, sslcontext, waiter, **kwargs):
        # R-059: the protocol that sits between the application's and the
        # native transport. The standard library's sslproto by default;
        # with `native_tls`, its Rust port -- the same state machine over
        # the same SSLObject and MemoryBIO pair, without the Python frames
        # or the 256 KiB receive buffer per connection (crates/pyshim/src/
        # tls.rs).
        timeout = kwargs.pop("ssl_handshake_timeout", None)
        shutdown = kwargs.pop("ssl_shutdown_timeout", None)
        extra = {}
        if timeout is not None:
            extra["ssl_handshake_timeout"] = timeout
        if shutdown is not None and sys.version_info >= (3, 11):
            extra["ssl_shutdown_timeout"] = shutdown
        cls = _core.SSLProtocol if self._native_tls else _STDLIB_SSL_PROTOCOL
        return cls(self, app_protocol, sslcontext, waiter, **kwargs, **extra)

    # -- serving ----------------------------------------------------------

    async def create_server(
        self,
        protocol_factory,
        host=None,
        port=None,
        *,
        family=socket.AF_UNSPEC,
        flags=socket.AI_PASSIVE,
        sock=None,
        backlog=100,
        ssl=None,
        reuse_address=None,
        reuse_port=None,
        keep_alive=None,
        ssl_handshake_timeout=None,
        ssl_shutdown_timeout=None,
        start_serving=True,
    ):
        # keep_alive: asyncio's from 3.13, taken on every version.
        if ssl is not None and isinstance(ssl, bool):
            raise TypeError("ssl argument must be an SSLContext or None")
        if ssl_handshake_timeout is not None and ssl is None:
            raise ValueError("ssl_handshake_timeout is only meaningful with ssl")
        if ssl_shutdown_timeout is not None and ssl is None:
            raise ValueError("ssl_shutdown_timeout is only meaningful with ssl")
        if sock is not None:
            _check_ssl_socket(sock)
        if host is not None or port is not None:
            if sock is not None:
                raise ValueError("host/port and sock can not be specified at the same time")
        elif sock is None:
            # Not a random port: asyncio refuses a call that names nothing
            # to serve on, and binding something anyway hid the mistake.
            raise ValueError("Neither host/port nor sock were specified")
        elif sock.type != socket.SOCK_STREAM:
            # Checked before ownership transfers. A SOCK_DGRAM socket got
            # detached and registered as a listener, and then accept() on
            # it failed forever -- the listener rearms after each failure,
            # so the caller was handed an apparently serving Server that
            # only logged accept errors, instead of a ValueError here.
            raise ValueError(f"a stream socket was expected, got {sock!r}")
        if reuse_port and not hasattr(socket, "SO_REUSEPORT"):
            raise ValueError("reuse_port not supported by socket module")

        factory = protocol_factory
        if ssl is not None:
            sslcontext = ssl

            def factory():
                return self._make_ssl_protocol(
                    protocol_factory(),
                    sslcontext,
                    None,
                    server_side=True,
                    ssl_handshake_timeout=ssl_handshake_timeout,
                    ssl_shutdown_timeout=ssl_shutdown_timeout,
                )

        accept_pool = getattr(self, "_accept_pool", 64)  # R-032 default
        entries = []

        if sock is not None:
            sock.setblocking(False)
            # stdlib create_server() accepts a bound-but-not-listening
            # socket and calls listen() itself. Without this the native
            # accepts were posted against a socket in no state to accept
            # them: every post failed, the listener rearmed after each
            # failure, and the caller got a Server that looked like it was
            # serving and could never take a connection.
            try:
                sock.listen(backlog)
            except OSError as exc:
                # Already listening is fine and is the common case for a
                # socket handed in ready to go.
                if exc.errno not in (errno.EINVAL, errno.EISCONN):
                    raise
                # ...but EINVAL is ambiguous: a CONNECTED socket reports it
                # too, and swallowing that handed back a Server whose every
                # accept fails. On epoll each failure is an inline
                # completion that re-arms another, so it spins reporting
                # accept errors and never serves. getpeername() separates
                # the two -- it succeeds only on the connected one.
                try:
                    sock.getpeername()
                except OSError:
                    pass  # not connected: genuinely already listening
                else:
                    raise ValueError(
                        f"A listening socket was expected, got a connected socket {sock!r}"
                    ) from exc
            # Not detached: the listener uses the caller's socket, which
            # stays usable while the server runs (asyncio's contract) and
            # is closed by Server.close(). On failure it is left open for
            # the caller.
            lid, name, rawfd = self._core.listen_fd(
                sock.fileno(), factory, accept_pool, start_serving, sock
            )
            entries.append((lid, name, rawfd))
            return Server(self, entries, factory, accept_pool, start_serving, sock=sock)

        if reuse_address is None:
            reuse_address = os.name == "posix" and sys.platform != "cygwin"
        if host == "":
            hosts = [None]
        elif isinstance(host, str) or not isinstance(host, collections.abc.Iterable):
            hosts = [host]
        else:
            hosts = host

        async def resolve(h):
            infos = await self._ensure_resolved(
                (h, port), family=family, type=socket.SOCK_STREAM, flags=flags
            )
            if not infos:
                raise OSError(f"getaddrinfo({h!r}) returned empty list")
            return infos

        # Every host at once, then de-duplicated (several hosts can
        # resolve to one address) -- base_events' rule. Ordered rather than
        # a set, so which address binds first does not vary run to run.
        resolved = await tasks.gather(*[resolve(h) for h in hosts])
        infos = list(dict.fromkeys(itertools.chain.from_iterable(resolved)))

        completed = False
        try:
            for af, socktype, proto, _cname, sa in infos:
                if af not in (socket.AF_INET, socket.AF_INET6):
                    continue
                # Keep the flow info and interface scope an IPv6 sockaddr
                # carries: a scoped bind address (fe80::1%eth0) resolves
                # with a scope_id naming the interface, and dropping it
                # bound with scope zero -- the wrong interface, or nothing
                # at all, despite a clean resolution.
                flowinfo, scope_id = (sa[2], sa[3]) if len(sa) >= 4 else (0, 0)
                try:
                    entry = self._core.tcp_listen(
                        sa[0],
                        sa[1],
                        factory,
                        backlog,
                        reuse_address,
                        bool(reuse_port),
                        accept_pool,
                        start_serving,
                        flowinfo,
                        scope_id,
                        True,  # skip_unavailable
                        **({"keep_alive": True} if keep_alive else {}),
                    )
                except OSError as exc:
                    # EADDRNOTAVAIL: asyncio assumes the family is not
                    # enabled on this host (bpo-30945) and moves on.
                    if exc.errno == errno.EADDRNOTAVAIL or exc.errno in _AF_UNAVAILABLE:
                        if self.get_debug():
                            logger.warning(exc.strerror)
                        continue
                    raise
                if entry is None:
                    # No socket of this family can be made here (a host
                    # without IPv6): skipped, as asyncio skips it, so a
                    # wildcard server still serves on IPv4.
                    if self.get_debug():
                        logger.warning(
                            "create_server() failed to create socket.socket(%r, %r, %r)",
                            af,
                            socktype,
                            proto,
                        )
                    continue
                entries.append(entry)
            if not entries:
                raise OSError(
                    "could not bind on any address out of %r" % ([info[4] for info in infos],)
                )
            completed = True
        finally:
            if not completed:
                for lid, _name, _fd in entries:
                    self._core.listener_close(lid)
        return Server(self, entries, factory, accept_pool, start_serving)

    # -- AF_UNIX (delegates to create_connection/create_server's sock= ----
    # path — the native transport/listener machinery operates on a raw
    # socket fd via recv/send-style ops, family-agnostic, so an AF_UNIX
    # stream socket works through it exactly like AF_INET does).

    async def create_unix_connection(
        self,
        protocol_factory,
        path=None,
        *,
        ssl=None,
        sock=None,
        server_hostname=None,
        ssl_handshake_timeout=None,
        ssl_shutdown_timeout=None,
    ):
        if not hasattr(socket, "AF_UNIX"):
            raise NotImplementedError("Unix sockets are not supported on this platform")
        assert server_hostname is None or isinstance(server_hostname, str)
        if ssl:
            if server_hostname is None:
                raise ValueError("you have to pass server_hostname when using ssl")
        else:
            if server_hostname is not None:
                raise ValueError("server_hostname is only meaningful with ssl")
            if ssl_handshake_timeout is not None:
                raise ValueError("ssl_handshake_timeout is only meaningful with ssl")
            if ssl_shutdown_timeout is not None:
                raise ValueError("ssl_shutdown_timeout is only meaningful with ssl")

        if path is not None:
            if sock is not None:
                raise ValueError("path and sock can not be specified at the same time")
            path = os.fspath(path)
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM, 0)
            try:
                sock.setblocking(False)
                await self.sock_connect(sock, path)
            except BaseException:
                sock.close()
                raise
        else:
            if sock is None:
                raise ValueError("no path and sock were specified")
            if sock.family != socket.AF_UNIX or sock.type != socket.SOCK_STREAM:
                raise ValueError(f"A UNIX Domain Stream Socket was expected, got {sock!r}")
            sock.setblocking(False)

        return await self.create_connection(
            protocol_factory,
            sock=sock,
            ssl=ssl,
            server_hostname=server_hostname,
            ssl_handshake_timeout=ssl_handshake_timeout,
            ssl_shutdown_timeout=ssl_shutdown_timeout,
        )

    async def create_unix_server(
        self,
        protocol_factory,
        path=None,
        *,
        sock=None,
        backlog=100,
        ssl=None,
        ssl_handshake_timeout=None,
        ssl_shutdown_timeout=None,
        start_serving=True,
        cleanup_socket=_PY313,
    ):
        # cleanup_socket: remove the socket file when the server closes.
        # asyncio's from 3.13, where it is on unless turned off; before
        # that asyncio left the file behind, so there it is off unless
        # asked for.
        if not hasattr(socket, "AF_UNIX"):
            raise NotImplementedError("Unix sockets are not supported on this platform")
        if isinstance(ssl, bool):
            raise TypeError("ssl argument must be an SSLContext or None")
        if ssl_handshake_timeout is not None and not ssl:
            raise ValueError("ssl_handshake_timeout is only meaningful with ssl")
        if ssl_shutdown_timeout is not None and not ssl:
            raise ValueError("ssl_shutdown_timeout is only meaningful with ssl")

        if path is not None:
            if sock is not None:
                raise ValueError("path and sock can not be specified at the same time")
            path = os.fspath(path)
            # Clear a stale socket file left by a crashed prior instance
            # (matches stdlib: abstract-namespace paths start with a NUL
            # and have no filesystem entry to check). Before the socket is
            # made: an empty path fails here, and left that socket open.
            if path[0] not in (0, "\x00"):
                try:
                    if stat.S_ISSOCK(os.stat(path).st_mode):
                        os.remove(path)
                except FileNotFoundError:
                    pass
                except OSError as err:
                    logger.error("Unable to check or remove stale UNIX socket %r: %r", path, err)
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                sock.bind(path)
            except OSError as exc:
                sock.close()
                if exc.errno == errno.EADDRINUSE:
                    raise OSError(errno.EADDRINUSE, f"Address {path!r} is already in use") from None
                raise
            except BaseException:
                sock.close()
                raise
        else:
            if sock is None:
                raise ValueError("path was not specified, and no sock specified")
            if sock.family != socket.AF_UNIX or sock.type != socket.SOCK_STREAM:
                raise ValueError(f"A UNIX Domain Stream Socket was expected, got {sock!r}")

        made = None  # (path, inode) of a socket file this call created
        if path is not None and path[0] not in (0, "\x00"):
            try:
                made = (path, os.stat(path).st_ino)
            except OSError:
                pass
        try:
            cleanup = None
            if cleanup_socket:
                bound = sock.getsockname()
                # Not for the abstract namespace (no file); str and bytes paths.
                if bound and bound[0] not in (0, "\x00"):
                    try:
                        cleanup = (bound, os.stat(bound).st_ino)
                    except FileNotFoundError:
                        pass

            sock.listen(backlog)  # create_server's sock= path expects this done already
            sock.setblocking(False)
            server = await self.create_server(
                protocol_factory,
                sock=sock,
                ssl=ssl,
                ssl_handshake_timeout=ssl_handshake_timeout,
                ssl_shutdown_timeout=ssl_shutdown_timeout,
                start_serving=start_serving,
            )
        except BaseException:
            # Failed after this call made the socket and its file: neither
            # is anyone else's to clean up. (A sock= the caller passed in
            # is handed back untouched, as asyncio does.)
            if path is not None:
                sock.close()
                if made is not None:
                    try:
                        if os.stat(made[0]).st_ino == made[1]:
                            os.remove(made[0])
                    except OSError:
                        pass
            raise
        server._unix_cleanup = cleanup
        return server

    # -- readiness callbacks (R-057) ---------------------------------------

    def add_reader(self, fd, callback, *args):
        fileno = self._ensure_fd_no_transport(fd)
        if sys.platform == "win32":
            self._core.add_reader(fileno, callback, *args, pipe_handle=_pipe_handle(fd, fileno))
        else:
            self._core.add_reader(fileno, callback, *args)

    def remove_reader(self, fd):
        return self._core.remove_reader(self._ensure_fd_no_transport(fd))

    def add_writer(self, fd, callback, *args):
        fileno = self._ensure_fd_no_transport(fd)
        if sys.platform == "win32":
            self._core.add_writer(fileno, callback, *args, pipe_handle=_pipe_handle(fd, fileno))
        else:
            self._core.add_writer(fileno, callback, *args)

    def remove_writer(self, fd):
        return self._core.remove_writer(self._ensure_fd_no_transport(fd))

    def _ensure_fd_no_transport(self, fd):
        """base_events' guard: a descriptor a live transport drives is not
        the application's to watch -- a watch on it fights the transport's
        own registration. Returns the descriptor number."""
        fileno = _fileno(fd)
        transport = self._core.transport_for_fd(fileno)
        if transport is not None and not transport.is_closing():
            raise RuntimeError(f"File descriptor {fd!r} is used by transport {transport!r}")
        return fileno

    def _check_sock(self, sock):
        # base_events' preamble for every sock_* method.
        _check_ssl_socket(sock)
        if self.get_debug() and sock.gettimeout() != 0:
            raise ValueError("the socket must be non-blocking")

    # -- sock_* (readiness-based; cold path by design) ---------------------

    @staticmethod
    def _watch_done(handle, remove, fd):
        """Drop a sock_* call's readiness watch -- but only its own.

        A newer call on the same socket (cancel-and-retry, or two tasks
        racing) displaces this call's watch, which cancels it. Removing
        "the" reader regardless removed the newer call's instead, and that
        call then waited forever: base_events' _sock_read_done checks
        `handle.cancelled()` for exactly this. And a socket closed in the
        meantime has no watch left to remove: the EBADF that removal can
        hit must not replace the exception (usually CancelledError)
        unwinding through the caller.
        """
        if not handle.cancelled():
            try:
                remove(fd)
            except OSError:
                pass

    async def sock_recv(self, sock, n):
        self._check_sock(sock)
        try:
            return sock.recv(n)
        except (BlockingIOError, InterruptedError):
            pass
        fut = self.create_future()
        fd = sock.fileno()

        def on_readable():
            if fut.done():
                return
            try:
                data = sock.recv(n)
            except (BlockingIOError, InterruptedError):
                return
            except (SystemExit, KeyboardInterrupt):
                raise
            except BaseException as exc:
                fut.set_exception(exc)
            else:
                fut.set_result(data)

        handle = self._core.add_reader(fd, on_readable)
        try:
            return await fut
        finally:
            self._watch_done(handle, self._core.remove_reader, fd)
            # Here and in the other sock_* calls: a failed future owns
            # the traceback through this frame, as in sock_connect.
            fut = None

    async def sock_recv_into(self, sock, buf):
        self._check_sock(sock)
        try:
            return sock.recv_into(buf)
        except (BlockingIOError, InterruptedError):
            pass
        fut = self.create_future()
        fd = sock.fileno()

        def on_readable():
            if fut.done():
                return
            try:
                nbytes = sock.recv_into(buf)
            except (BlockingIOError, InterruptedError):
                return
            except (SystemExit, KeyboardInterrupt):
                raise
            except BaseException as exc:
                fut.set_exception(exc)
            else:
                fut.set_result(nbytes)

        handle = self._core.add_reader(fd, on_readable)
        try:
            return await fut
        finally:
            self._watch_done(handle, self._core.remove_reader, fd)
            fut = None

    async def sock_sendall(self, sock, data):
        self._check_sock(sock)
        try:
            n = sock.send(data)
        except (BlockingIOError, InterruptedError):
            n = 0
        if isinstance(data, (bytes, bytearray)) and n == len(data):
            return
        # send() counts bytes. A typed buffer's length and slice offsets
        # count elements, which can skip the tail of a partial write.
        view = memoryview(data).cast("B")[n:]
        if not view:
            return
        fut = self.create_future()
        fd = sock.fileno()
        pos = [0]

        def on_writable():
            if fut.done():
                return
            try:
                sent = sock.send(view[pos[0] :])
            except (BlockingIOError, InterruptedError):
                return
            except (SystemExit, KeyboardInterrupt):
                raise
            except BaseException as exc:
                fut.set_exception(exc)
                return
            pos[0] += sent
            if pos[0] >= len(view):
                fut.set_result(None)

        handle = self._core.add_writer(fd, on_writable)
        try:
            await fut
        finally:
            self._watch_done(handle, self._core.remove_writer, fd)
            fut = None
            view.release()

    async def sock_connect(self, sock, address):
        self._check_sock(sock)
        # Resolution only applies to AF_INET/AF_INET6 (matches stdlib):
        # AF_UNIX addresses are filesystem paths, not (host, port) pairs,
        # and any other family's address is used exactly as given.
        if sock.family in (socket.AF_INET, socket.AF_INET6):
            infos = await self._ensure_resolved(
                address, family=sock.family, type=sock.type, proto=sock.proto
            )
            if not infos:
                raise OSError(f"getaddrinfo({address!r}) returned empty list")
            address = infos[0][4]
        err = sock.connect_ex(address)
        if err == 0:
            return
        if err not in (
            getattr(os, "EINPROGRESS", 115),
            115,  # EINPROGRESS
            10035,  # WSAEWOULDBLOCK
            36,  # EINPROGRESS (BSD)
        ):
            raise OSError(err, os.strerror(err))
        fut = self.create_future()
        fd = sock.fileno()

        def on_writable():
            if fut.done():
                return
            try:
                e = sock.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR)
            except (SystemExit, KeyboardInterrupt):
                raise
            except BaseException as exc:
                # The socket closed under the connect, say (EBADF), as
                # asyncio's _sock_connect_cb settles it. Raised from here
                # instead, it went to the exception handler and the
                # level-triggered watch fired again at once: a spin, and
                # a connect that never finished.
                fut.set_exception(exc)
                return
            if e == 0:
                if sys.platform == "win32":
                    # IOCP writable watches are AFD polls (R-057). SO_ERROR
                    # reads 0 until the handshake resolves, so a watch that
                    # reports before then must not read as connected: only
                    # resolve once getpeername() says so; the
                    # level-triggered watch re-fires.
                    try:
                        sock.getpeername()
                    except OSError:
                        return
                fut.set_result(None)
            else:
                fut.set_exception(OSError(e, f"Connect call failed {address}"))

        handle = self._core.add_writer(fd, on_writable)
        try:
            await fut
        finally:
            self._watch_done(handle, self._core.remove_writer, fd)
            # As asyncio's sock_connect does: a failed connect's exception
            # is in `fut`, its traceback holds this frame, and the frame
            # holds `fut` (here, through on_writable's cell as well) -- a
            # reference cycle per refused connect, left to the collector.
            fut = None

    async def sock_accept(self, sock):
        self._check_sock(sock)
        try:
            conn, addr = sock.accept()
        except (BlockingIOError, InterruptedError):
            pass
        else:
            # A connection already queued takes this fast path, which must
            # normalize the socket exactly as the deferred path does: an
            # accepted socket does NOT inherit the listener's nonblocking
            # flag on Linux, so a later `await loop.sock_recv(conn, ...)`
            # would run a blocking recv() and freeze the whole loop.
            conn.setblocking(False)
            return conn, addr
        fut = self.create_future()
        fd = sock.fileno()

        def on_readable():
            if fut.done():
                return
            try:
                conn, addr = sock.accept()
            except (BlockingIOError, InterruptedError):
                return
            except (SystemExit, KeyboardInterrupt):
                raise
            except BaseException as exc:
                fut.set_exception(exc)
            else:
                conn.setblocking(False)
                fut.set_result((conn, addr))

        handle = self._core.add_reader(fd, on_readable)
        try:
            return await fut
        finally:
            self._watch_done(handle, self._core.remove_reader, fd)
            fut = None

    async def sock_recvfrom(self, sock, bufsize):
        self._check_sock(sock)
        try:
            return sock.recvfrom(bufsize)
        except (BlockingIOError, InterruptedError):
            pass
        except ConnectionResetError as exc:
            if not _port_unreachable(sock, exc):
                raise
            refused = _port_unreachable_error(sock)
            if refused is not None:
                raise refused from None
            return b"", None
        fut = self.create_future()
        fd = sock.fileno()

        def on_readable():
            if fut.done():
                return
            try:
                result = sock.recvfrom(bufsize)
            except (BlockingIOError, InterruptedError):
                return
            except (SystemExit, KeyboardInterrupt):
                raise
            except BaseException as exc:
                if not _port_unreachable(sock, exc):
                    fut.set_exception(exc)
                elif (refused := _port_unreachable_error(sock)) is not None:
                    fut.set_exception(refused)
                else:
                    fut.set_result((b"", None))
            else:
                fut.set_result(result)

        handle = self._core.add_reader(fd, on_readable)
        try:
            return await fut
        finally:
            self._watch_done(handle, self._core.remove_reader, fd)
            fut = None

    async def sock_recvfrom_into(self, sock, buf, nbytes=0):
        self._check_sock(sock)
        # Passing 0 lets recvfrom_into use the full buffer in bytes, even
        # when len(buf) counts larger elements.
        try:
            return sock.recvfrom_into(buf, nbytes)
        except (BlockingIOError, InterruptedError):
            pass
        except ConnectionResetError as exc:
            if not _port_unreachable(sock, exc):
                raise
            refused = _port_unreachable_error(sock)
            if refused is not None:
                raise refused from None
            return 0, None
        fut = self.create_future()
        fd = sock.fileno()

        def on_readable():
            if fut.done():
                return
            try:
                result = sock.recvfrom_into(buf, nbytes)
            except (BlockingIOError, InterruptedError):
                return
            except (SystemExit, KeyboardInterrupt):
                raise
            except BaseException as exc:
                if not _port_unreachable(sock, exc):
                    fut.set_exception(exc)
                elif (refused := _port_unreachable_error(sock)) is not None:
                    fut.set_exception(refused)
                else:
                    fut.set_result((0, None))
            else:
                fut.set_result(result)

        handle = self._core.add_reader(fd, on_readable)
        try:
            return await fut
        finally:
            self._watch_done(handle, self._core.remove_reader, fd)
            fut = None

    async def sock_sendto(self, sock, data, address):
        self._check_sock(sock)
        try:
            return sock.sendto(data, address)
        except (BlockingIOError, InterruptedError):
            pass
        fut = self.create_future()
        fd = sock.fileno()

        def on_writable():
            if fut.done():
                return
            try:
                sent = sock.sendto(data, address)
            except (BlockingIOError, InterruptedError):
                return
            except (SystemExit, KeyboardInterrupt):
                raise
            except BaseException as exc:
                fut.set_exception(exc)
            else:
                # The immediate path returns the byte count, so this one
                # must too: discarding it made sock_sendto's return type
                # depend on transient socket readiness.
                fut.set_result(sent)

        handle = self._core.add_writer(fd, on_writable)
        try:
            return await fut
        finally:
            self._watch_done(handle, self._core.remove_writer, fd)
            fut = None

    @staticmethod
    def _check_sendfile_params(file, offset, count):
        """The checks both sendfile entry points owe their callers.

        ONE definition, deliberately. `sock_sendfile`'s docstring used to
        claim it mirrored `sendfile()`'s "native-first/fallback/validation
        shape exactly" -- and `sendfile()` had no validation at all, so
        `count=0` returned zero instead of raising and a text-mode file
        went straight to os.sendfile. A comment is not a mechanism.
        """
        if "b" not in getattr(file, "mode", "b"):
            raise ValueError("file should be opened in binary mode")
        if count is not None:
            if not isinstance(count, int):
                raise TypeError(f"count must be a positive integer (got {count!r})")
            if count <= 0:
                raise ValueError(f"count must be a positive integer (got {count!r})")
        if not isinstance(offset, int):
            raise TypeError(f"offset must be a non-negative integer (got {offset!r})")
        if offset < 0:
            raise ValueError(f"offset must be a non-negative integer (got {offset!r})")

    async def sock_sendfile(self, sock, file, offset=0, count=None, *, fallback=True):
        """Native os.sendfile first (TransmitFile is the remaining R-036
        refinement on Windows, same caveat as loop.py's sendfile()), the
        chunked read + sock_sendall path as the fallback. Shares its
        parameter validation with `sendfile()` via
        `_check_sendfile_params`; this previously always took the chunked
        path regardless of fallback= and skipped every one of these
        checks."""
        if self.get_debug() and sock.gettimeout() != 0:
            raise ValueError("the socket must be non-blocking")
        _check_ssl_socket(sock)
        self._check_sendfile_params(file, offset, count)
        if sock.type != socket.SOCK_STREAM:
            raise ValueError("only SOCK_STREAM type sockets are supported")

        can_native = hasattr(os, "sendfile") and hasattr(file, "fileno")
        if can_native:
            try:
                file.fileno()
            except (OSError, AttributeError, ValueError):
                can_native = False
        if can_native:
            try:
                return await self._sock_sendfile_native(sock, file, offset, count)
            except asyncio.SendfileNotAvailableError:
                if not fallback:
                    raise
        elif not fallback:
            raise asyncio.SendfileNotAvailableError(
                "syscall sendfile is not available for this socket/file combination"
            )
        return await self._sock_sendfile_fallback(sock, file, offset, count)

    async def _wait_sendfile_writable(self, fd):
        # Called only on EAGAIN. Closing a socket silently drops the
        # poller entry, and another writer may replace our watch. Wake
        # periodically so the caller rechecks both descriptors and
        # retries the send even if no readiness event ever arrives.
        fut = self.create_future()

        def wake():
            if not fut.done():
                fut.set_result(None)

        handle = self._core.add_writer(fd, wake)
        try:
            timer = self.call_later(0.1, wake)
            try:
                await fut
            finally:
                timer.cancel()
        finally:
            self._watch_done(handle, self._core.remove_writer, fd)

    async def _sock_sendfile_native(self, sock, file, offset, count):
        fd = sock.fileno()
        total = 0
        # Position restored in a finally, as in Loop._sendfile_native_fd:
        # an interrupted transfer whose bytes already went out must not
        # leave tell() at the original offset, or a caller retrying from
        # the reported position sends them twice.
        try:
            while True:
                blocksize = 256 * 1024 if count is None else min(count - total, 256 * 1024)
                if blocksize <= 0:
                    break
                # The socket may have closed while we were waiting. Its
                # descriptor number could already name another connection.
                if sock.fileno() != fd:
                    raise ConnectionResetError("socket closed during sendfile")
                in_fd = file.fileno()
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
                    # cannot read from (a pipe, a character device).
                    # asyncio falls back to plain sends then.
                    raise asyncio.SendfileNotAvailableError("os.sendfile call failed") from exc
                if sent == 0:
                    break  # end of file
                if sent is not None:
                    total += sent
                    continue
                await self._wait_sendfile_writable(fd)
            return total
        finally:
            # stdlib convention: positioned after what was sent, and left
            # alone when nothing was (or there is no position to set).
            # From 3.13 it is positioned either way: at `offset` when
            # nothing was sent.
            if (total or _PY313) and _seekable(file):
                file.seek(offset + total)

    async def _sock_sendfile_fallback(self, sock, file, offset, count):
        # Even at offset 0, matching Loop._sendfile_fallback: the old guard
        # skipped the seek for the default offset=0, so this path sent from
        # the file's current position while the native path sent from byte
        # zero.
        #
        # Reads go through the executor and the position is restored in a
        # finally, for the same reasons as Loop._sendfile_fallback: a
        # blocking read here stalls every connection on the loop, and a
        # transfer interrupted part-way must still report how far it got.
        blocksize = min(count, 16384) if count else 16384
        total = 0
        # A pipe has no position to start from or restore (and asyncio
        # seeks neither for it at offset 0).
        seekable = _seekable(file)
        try:
            if offset or seekable:
                await self.run_in_executor(None, file.seek, offset)
            while True:
                if count:
                    blocksize = min(count - total, blocksize)
                    if blocksize <= 0:
                        break
                data = await self.run_in_executor(None, file.read, blocksize)
                if not data:
                    break
                await self.sock_sendall(sock, data)
                total += len(data)
            return total
        finally:
            # Synchronous for the same reason as Loop._sendfile_fallback:
            # an await here is skipped when unwinding a cancellation.
            if seekable:
                file.seek(offset + total)


class _DatagramTransport(asyncio.DatagramTransport, asyncio.Transport):
    """R-058 datagram transport over the native endpoint (core `udp_*`).

    The engine drives the socket's descriptor from `_open`, while the
    socket object keeps owning it (asyncio's contract: the caller's
    socket stays usable, and the transport closes it after
    connection_lost); sends are copied into the core (fire-and-forget,
    serialized per endpoint), receives arrive via
    protocol.datagram_received from the event dispatch.
    """

    def __init__(self, loop, sock, protocol, remote_addr):
        self._loop = loop
        self._core_sendto = loop._core.udp_sendto
        self._sock_obj = sock
        self._family = sock.family
        self._inet = self._family in (socket.AF_INET, socket.AF_INET6)
        self._protocol = protocol
        self._remote_addr = remote_addr
        self._did = None
        self._closing = False
        self._paused = False
        self._extra = {}

    def _open(self):
        sock = self._sock_obj
        # asyncio's extra info for a datagram transport -- 'socket' is what
        # multicast setups reach for to set their options.
        self._extra["socket"] = trsock.TransportSocket(sock)
        try:
            self._extra["sockname"] = sock.getsockname()
        except OSError:
            self._extra["sockname"] = None
        if self._extra["sockname"] is None and sys.platform == "win32":
            # An endpoint made with neither local_addr nor remote_addr has an
            # unbound socket. Windows binds one implicitly on its first
            # sendto, but IOCP cannot post the receive this endpoint keeps
            # outstanding on a socket with no address (WSARecvFrom fails
            # with WSAEINVAL), so do now what that first send would do.
            wildcard = "::" if sock.family == socket.AF_INET6 else "0.0.0.0"
            sock.bind((wildcard, 0))
            self._extra["sockname"] = sock.getsockname()
        try:
            self._extra["peername"] = sock.getpeername()
        except OSError:
            self._extra["peername"] = None
        # On failure the socket object still owns its descriptor, so the
        # caller's (or create_datagram_endpoint's) cleanup closes it.
        self._did = self._loop._core.udp_open(
            sock.fileno(),
            self._protocol.datagram_received,
            self._protocol.error_received,
            self._connection_lost,
            sock,
        )
        # Synchronous: guarantees connection_made precedes any
        # datagram_received (those dispatch only from future loop ticks).
        try:
            self._protocol.connection_made(self)
        except BaseException:
            # udp_open already installed the native endpoint, so the
            # caller's cleanup (which only closes the Python socket) would
            # leave its outstanding receive and the protocol callbacks
            # alive until the whole loop closed. Tear the endpoint down
            # before propagating.
            did, self._did = self._did, None
            if did is not None:
                try:
                    self._loop._core.udp_close(did, abort=True)
                except (OSError, RuntimeError):
                    pass
            raise

    def _connection_lost(self, exc):
        self._closing = True
        self._protocol.connection_lost(exc)

    # ---- asyncio.DatagramTransport surface ----------------------------

    def sendto(self, data, addr=None):
        if type(data) is not bytes and not isinstance(data, (bytes, bytearray, memoryview)):
            raise TypeError(f"data argument must be a bytes-like object, not {type(data).__name__!r}")
        if not data and not _PY313:
            return  # before 3.13 asyncio sends no empty datagram
        if self._closing:
            return
        remote_addr = self._remote_addr
        if remote_addr is not None:
            if addr is not None and addr != remote_addr:
                raise ValueError(f"Invalid address: must be None or {remote_addr}")
            if addr is None and self._extra.get("peername") is None:
                # remote_addr without connect() (allow_broadcast): the
                # default destination still has to reach the wire as an
                # explicit sendto address -- a plain send() on an
                # unconnected socket is EDESTADDRREQ.
                addr = remote_addr
        try:
            self._core_sendto(self._did, data, addr)
            return
        except (ValueError, TypeError):
            if not (
                self._inet
                and isinstance(addr, tuple)
                and len(addr) >= 2
                and _ipaddr_info(addr[0], addr[1], self._family, socket.SOCK_DGRAM, 0) is None
            ):
                raise
        # A host name (or family mismatch), which the socket module's sendto()
        # resolves (synchronously) for asyncio; the native send takes a sockaddr.
        try:
            addr = socket.getaddrinfo(addr[0], addr[1], self._family, socket.SOCK_DGRAM)[0][4]
        except OSError as exc:
            # Where asyncio's sendto() delivers that lookup's failure.
            self._protocol.error_received(exc)
            return
        self._core_sendto(self._did, data, addr)

    def close(self):
        if self._closing:
            return
        self._closing = True
        self._loop._core.udp_close(self._did, abort=False)

    def abort(self):
        self._closing = True
        self._loop._core.udp_close(self._did, abort=True)

    def is_closing(self):
        return self._closing

    # asyncio's selector datagram transport reads through its socket
    # watcher, which these three remove and re-add; the inherited
    # ReadTransport stubs raised NotImplementedError instead. Paused, the
    # endpoint posts no receive, and a datagram its receive in flight
    # still brings is held for resume_reading() rather than delivered.
    def is_reading(self):
        return not self._closing and not self._paused

    def pause_reading(self):
        if not self.is_reading():
            return
        self._paused = True
        self._loop._core.udp_set_reading(self._did, False)
        if self._loop.get_debug():
            logger.debug("%r pauses reading", self)

    def resume_reading(self):
        if self._closing or not self._paused:
            return
        self._paused = False
        self._loop._core.udp_set_reading(self._did, True)
        if self._loop.get_debug():
            logger.debug("%r resumes reading", self)

    def get_extra_info(self, name, default=None):
        return self._extra.get(name, default)

    def get_protocol(self):
        return self._protocol

    def set_protocol(self, protocol):
        # _open() cached BOUND methods of the previous protocol in the
        # native endpoint, so without this every datagram and send error
        # kept going to the old object while get_protocol() reported the
        # new one. connection_lost already routes through a transport
        # method, which is why only these two need swapping. Swapped
        # first: a protocol whose methods cannot be bound, or a swap the
        # core refuses, leaves the old protocol in place on both sides
        # rather than reported by one and called by the other.
        if self._did is not None:
            self._loop._core.udp_set_callbacks(
                self._did, protocol.datagram_received, protocol.error_received
            )
        self._protocol = protocol

    def get_write_buffer_size(self):
        # Payloads are copied into the engine, but they still sit in its
        # send queue behind the one in-flight datagram — reporting zero
        # made monitoring and flow control claim there was never anything
        # queued, no matter how far behind the socket fell.
        if self._did is None:
            return 0
        return self._loop._core.udp_queued_bytes(self._did)
