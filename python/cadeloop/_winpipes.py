"""Windows named-pipe transports (R-051): subprocess stdio + connect_read_pipe
/connect_write_pipe/subprocess_exec/subprocess_shell support.

Ported from ``asyncio.proactor_events``'s ``_Proactor*PipeTransport``
classes and ``asyncio.windows_events``'s ``_WindowsSubprocessTransport``,
with the stdlib IocpProactor calls (``self._loop._proactor.recv/send``,
which are deeply coupled to ``_overlapped``/``ProactorEventLoop``
internals we don't have) swapped for cadeloop's own primitives
(``CoreLoop.pipe_register/pipe_read/pipe_write``, backed by overlapped
ReadFile/WriteFile on the IOCP backend — see crates/core/src/backend/
iocp.rs). Process-exit detection uses a dedicated waiter thread blocked
on ``WaitForSingleObject`` instead of stdlib's IOCP-integrated
``RegisterWaitForSingleObject`` path, mirroring this project's own POSIX
child-watcher precedent (``asyncio.ThreadedChildWatcher``) rather than
adding a second wait-for-handle mechanism to the backend.

Win32-only APIs (``_winapi``, ``asyncio.windows_utils``) are imported
lazily inside the functions that need them, so this module stays
importable (for tests, syntax checks) on any platform — actually
constructing a transport still requires running on win32.

``asyncio.base_subprocess.BaseSubprocessTransport`` and the pipe/socket
transport ABCs in ``asyncio.transports`` are pure Python and
platform-agnostic, so they're used directly (the same reuse the POSIX
path already gets from ``asyncio.unix_events``).
"""

from __future__ import annotations

import queue
import threading
import time
import warnings
import weakref
from asyncio import base_subprocess, futures, protocols, transports
from asyncio.log import logger

__all__ = [
    "ReadPipeTransport",
    "SyncReadPipeTransport",
    "SyncWritePipeTransport",
    "WritePipeTransport",
    "SubprocessTransport",
    "read_pipe_transport",
    "write_pipe_transport",
]


def _resolve(loop, pipe):
    """The HANDLE behind a pipe object given to connect_*_pipe, and whether
    it was opened without FILE_FLAG_OVERLAPPED.

    ``fileno()`` is a C runtime descriptor for most objects (``open()``,
    ``os.fdopen()``, ``sys.stdin``, ``subprocess.Popen.stdout``) and the
    HANDLE itself only for the pipe types made for asyncio and
    multiprocessing; it used to be taken as a HANDLE regardless.
    """
    from .tcp import _fileno, _pipe_handle

    handle = _pipe_handle(pipe, _fileno(pipe))
    try:
        synchronous = loop._core.pipe_is_synchronous(handle)
    except (OSError, NotImplementedError):
        synchronous = False  # not something to classify: the overlapped path, as before
    return handle, synchronous


def read_pipe_transport(loop, pipe, protocol, waiter):
    """connect_read_pipe's transport. An overlapped pipe is read through the
    completion port; a synchronous one, which no completion port accepts and
    whose reads block, by readiness (ADR-52)."""
    handle, synchronous = _resolve(loop, pipe)
    cls = SyncReadPipeTransport if synchronous else ReadPipeTransport
    return cls(loop, pipe, protocol, waiter, fileno=handle)


def write_pipe_transport(loop, pipe, protocol, waiter):
    """connect_write_pipe's transport: the completion port for an overlapped
    pipe, a writer thread for a synchronous one (which no completion port
    accepts)."""
    handle, synchronous = _resolve(loop, pipe)
    cls = SyncWritePipeTransport if synchronous else WritePipeTransport
    return cls(loop, pipe, protocol, waiter, fileno=handle)


class _PipeTransportBase(transports._FlowControlMixin, transports.BaseTransport):
    """Shared state/close machinery for both pipe directions."""

    # Bind the handle to the loop's completion port (the overlapped paths).
    _register = True

    def __init__(self, loop, handle, protocol, waiter=None, extra=None, fileno=None):
        super().__init__(extra, loop)
        self._extra["pipe"] = handle
        self._handle = handle
        # The HANDLE to drive, when the object's own fileno() is not it.
        self._fileno = handle.fileno() if fileno is None else fileno
        self.set_protocol(protocol)
        self._buffer = None
        self._read_fut = None
        self._write_fut = None
        self._posted = None  # the bytes the in-flight WriteFile was given
        self._pending_write = 0
        self._conn_lost = 0
        self._closing = False
        self._called_connection_lost = False
        self._eof_written = False
        self._empty_waiter = None
        self._core = loop._core
        if self._register:
            self._core.pipe_register(self._fileno)
        self._loop.call_soon(self._protocol.connection_made, self)
        if waiter is not None:
            self._loop.call_soon(futures._set_result_unless_cancelled, waiter, None)

    def __repr__(self):
        info = [self.__class__.__name__]
        if self._handle is None:
            info.append("closed")
        elif self._closing:
            info.append("closing")
        return "<{}>".format(" ".join(info))

    def set_protocol(self, protocol):
        self._protocol = protocol

    def get_protocol(self):
        return self._protocol

    def is_closing(self):
        return self._closing

    def close(self):
        if self._closing:
            return
        self._closing = True
        self._conn_lost += 1
        if not self._buffer and self._write_fut is None:
            self._loop.call_soon(self._call_connection_lost, None)
        if self._read_fut is not None:
            self._read_fut.cancel()
            self._read_fut = None

    def __del__(self, _warn=warnings.warn):
        if self._handle is not None:
            _warn(f"unclosed transport {self!r}", ResourceWarning, source=self)
            self._handle.close()

    def _fatal_error(self, exc, message="Fatal error on pipe transport"):
        if not isinstance(exc, OSError) and self._loop is not None:
            self._loop.call_exception_handler({
                "message": message,
                "exception": exc,
                "transport": self,
                "protocol": self._protocol,
            })
        self._force_close(exc)

    def _force_close(self, exc):
        if self._empty_waiter is not None and not self._empty_waiter.done():
            if exc is None:
                self._empty_waiter.set_result(None)
            else:
                self._empty_waiter.set_exception(exc)
        if self._closing and self._called_connection_lost:
            return
        self._closing = True
        self._conn_lost += 1
        if self._write_fut:
            self._write_fut.cancel()
            self._write_fut = None
        if self._read_fut:
            self._read_fut.cancel()
            self._read_fut = None
        self._pending_write = 0
        self._buffer = None
        self._posted = None
        self._loop.call_soon(self._call_connection_lost, exc)

    def _call_connection_lost(self, exc):
        if self._called_connection_lost:
            return
        try:
            self._protocol.connection_lost(exc)
        finally:
            if self._handle is not None:
                self._handle.close()
            self._handle = None
            self._called_connection_lost = True

    def get_write_buffer_size(self):
        size = self._pending_write
        if self._buffer is not None:
            size += len(self._buffer)
        return size


class ReadPipeTransport(_PipeTransportBase, transports.ReadTransport):
    """Overlapped ReadFile, re-posted after each completion (R-051)."""

    def __init__(self, loop, handle, protocol, waiter=None, extra=None, buffer_size=65536, fileno=None):
        self._paused = True
        self._pending_data_length = -1
        self._pending_data = b""
        self._buffer_size = buffer_size
        super().__init__(loop, handle, protocol, waiter, extra, fileno=fileno)
        self._loop.call_soon(self._loop_reading)
        self._paused = False

    def is_reading(self):
        return not self._paused and not self._closing

    def pause_reading(self):
        if self._closing or self._paused:
            return
        self._paused = True

    def resume_reading(self):
        if self._closing or not self._paused:
            return
        self._paused = False
        if self._read_fut is None:
            self._loop.call_soon(self._loop_reading)
        length = self._pending_data_length
        data = self._pending_data
        self._pending_data_length = -1
        self._pending_data = b""
        if length > -1:
            # After _loop_reading() so the protocol can re-pause first.
            self._loop.call_soon(self._data_received, data, length)

    def _eof_received(self):
        try:
            keep_open = self._protocol.eof_received()
        except (SystemExit, KeyboardInterrupt):
            raise
        except BaseException as exc:
            self._fatal_error(exc, "Fatal error: protocol.eof_received() call failed.")
            return
        if not keep_open:
            self.close()

    def _data_received(self, data, length):
        if self._paused:
            self._pending_data_length = length
            self._pending_data = data
            return
        if length == 0:
            self._eof_received()
            return
        if isinstance(self._protocol, protocols.BufferedProtocol):
            try:
                protocols._feed_data_to_buffered_proto(self._protocol, data)
            except (SystemExit, KeyboardInterrupt):
                raise
            except BaseException as exc:
                self._fatal_error(exc, "Fatal error: protocol.buffer_updated() call failed.")
                return
        else:
            # Symmetric with the buffered branch above. Unguarded, an
            # ordinary exception out of data_received() escaped to the
            # loop's callback error handler -- but _loop_reading() has
            # already posted the next read, so the pipe stayed open and
            # kept feeding a protocol whose state may be inconsistent.
            try:
                self._protocol.data_received(data)
            except (SystemExit, KeyboardInterrupt):
                raise
            except BaseException as exc:
                self._fatal_error(exc, "Fatal error: protocol.data_received() call failed.")

    def _loop_reading(self, fut=None):
        length = -1
        data = None
        try:
            if fut is not None:
                self._read_fut = None
                if fut.cancelled():
                    if self._closing:
                        return
                    raise futures.CancelledError
                data = fut.result()  # b"" == EOF (translated from
                length = len(data)  # ERROR_BROKEN_PIPE too, pyshim/net.rs)
                if length == 0:
                    return  # EOF: no reschedule

            if self._closing:
                return

            if not self._paused:
                new_fut = self._loop.create_future()
                self._core.pipe_read(self._fileno, self._buffer_size, new_fut)
                self._read_fut = new_fut
        except OSError as exc:
            self._fatal_error(exc, "Fatal read error on pipe transport")
        except futures.CancelledError:
            if not self._closing:
                raise
        else:
            if not self._paused:
                self._read_fut.add_done_callback(self._loop_reading)
        finally:
            if length > -1:
                self._data_received(data, length)


# Readiness watches a transport keeps for itself are keyed apart from any
# number an application watches: a HANDLE and a C runtime descriptor are
# both small integers, and sharing a key would let one replace the other's
# callback. No descriptor, socket or HANDLE has this bit set.
_TRANSPORT_WATCH = 1 << 62


class SyncReadPipeTransport(_PipeTransportBase, transports.ReadTransport):
    """A pipe opened without FILE_FLAG_OVERLAPPED -- ``os.pipe()``,
    ``subprocess`` pipes, a redirected stdin -- read by readiness (ADR-52).

    Its ReadFile blocks the calling thread whatever OVERLAPPED it is given,
    so it is never posted from the loop. A pipe watch says when the pipe has
    data or its writer is gone; PeekNamedPipe then says how much is there,
    and the read asks for no more, so it returns at once. Pausing removes
    the watch (its worker's read is cancelled); nothing else touches the
    handle between reads.
    """

    _register = False

    def __init__(self, loop, handle, protocol, waiter=None, extra=None, buffer_size=65536, fileno=None):
        self._paused = False
        self._watched = False
        self._buffer_size = buffer_size
        super().__init__(loop, handle, protocol, waiter, extra, fileno=fileno)
        # After connection_made, which the base scheduled first.
        self._loop.call_soon(self._watch)

    def is_reading(self):
        return not self._paused and not self._closing

    def pause_reading(self):
        if self._closing or self._paused:
            return
        self._paused = True
        self._unwatch()

    def resume_reading(self):
        if self._closing or not self._paused:
            return
        self._paused = False
        self._watch()

    def _watch(self):
        if self._watched or self._paused or self._closing:
            return
        self._core.add_reader(_TRANSPORT_WATCH | self._fileno, self._read_ready, pipe_handle=self._fileno)
        self._watched = True

    def _unwatch(self):
        if not self._watched:
            return
        self._watched = False
        try:
            self._core.remove_reader(_TRANSPORT_WATCH | self._fileno)
        except (OSError, RuntimeError):
            pass

    def close(self):
        self._unwatch()
        super().close()

    def _force_close(self, exc):
        self._unwatch()
        super()._force_close(exc)

    def _read_ready(self):
        import _winapi

        try:
            available = _winapi.PeekNamedPipe(self._fileno)[0]
            if not available:
                # A zero-length message, consumed by the watch's own read:
                # nothing to deliver, and the watch waits again.
                return
            data, _err = _winapi.ReadFile(self._fileno, min(available, self._buffer_size))
        except BrokenPipeError:
            data = b""  # the writer is gone and the pipe is drained: EOF
        except OSError as exc:
            self._fatal_error(exc, "Fatal read error on pipe transport")
            return
        if data:
            self._deliver(data)
            return
        # As _UnixReadPipeTransport: EOF ends the transport whatever
        # eof_received() answers.
        self._closing = True
        self._unwatch()
        self._loop.call_soon(self._protocol.eof_received)
        self._loop.call_soon(self._call_connection_lost, None)

    def _deliver(self, data):
        try:
            if isinstance(self._protocol, protocols.BufferedProtocol):
                protocols._feed_data_to_buffered_proto(self._protocol, data)
            else:
                self._protocol.data_received(data)
        except (SystemExit, KeyboardInterrupt):
            raise
        except BaseException as exc:
            self._fatal_error(exc, "Fatal error: protocol.data_received() call failed.")


class _BaseWritePipeTransport(_PipeTransportBase, transports.WriteTransport):
    """Transport for write pipes (subprocess stdin, connect_write_pipe)."""

    def write(self, data):
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise TypeError(f"data argument must be a bytes-like object, not {type(data).__name__}")
        if self._eof_written:
            raise RuntimeError("write_eof() already called")
        if self._empty_waiter is not None:
            raise RuntimeError("unable to write; sendfile is in progress")
        if not data:
            return
        if self._conn_lost:
            self._conn_lost += 1
            return

        # IDLE -> WRITING / WRITING -> BACKED UP / BACKED UP (R-035 style
        # corking, minus gather — WriteFile takes one buffer).
        if self._write_fut is None:
            self._loop_writing(data=bytes(data))
        elif not self._buffer:
            self._buffer = bytearray(data)
            self._maybe_pause_protocol()
        else:
            self._buffer.extend(data)
            self._maybe_pause_protocol()

    def _loop_writing(self, fut=None, data=None):
        try:
            if fut is not None and self._write_fut is None and self._closing:
                return
            if fut is not None:
                self._write_fut = None
                self._pending_write = 0
                written = fut.result()
                posted, self._posted = self._posted, None
                if posted is not None and written < len(posted):
                    # A short write: WriteFile takes a DWORD count and the
                    # backend caps one write at 1 GiB (MAX_PIPE_WRITE in
                    # iocp.rs), so a bigger write completes with only part
                    # of it written. The rest goes out next, ahead of
                    # anything buffered since; dropping it would truncate
                    # the stream silently.
                    data = posted[written:]
            if data is None:
                data = self._buffer
                self._buffer = None
            if not data:
                if self._closing:
                    self._loop.call_soon(self._call_connection_lost, None)
                self._maybe_resume_protocol()
            else:
                new_fut = self._loop.create_future()
                posted = bytes(data)
                self._core.pipe_write(self._fileno, posted, new_fut)
                self._write_fut = new_fut
                self._posted = posted
                self._pending_write = len(posted)
                new_fut.add_done_callback(self._loop_writing)
                self._maybe_pause_protocol()
            if self._empty_waiter is not None and self._write_fut is None:
                self._empty_waiter.set_result(None)
        except OSError as exc:
            self._fatal_error(exc, "Fatal write error on pipe transport")

    def can_write_eof(self):
        return True

    def write_eof(self):
        self.close()

    def abort(self):
        self._force_close(None)

    def _make_empty_waiter(self):
        if self._empty_waiter is not None:
            raise RuntimeError("Empty waiter is already set")
        self._empty_waiter = self._loop.create_future()
        if self._write_fut is None:
            self._empty_waiter.set_result(None)
        return self._empty_waiter

    def _reset_empty_waiter(self):
        self._empty_waiter = None


class WritePipeTransport(_BaseWritePipeTransport):
    """Adds the "detect the peer closing" probe read (stdlib parity):
    subprocess stdin pipes are opened DUPLEX (windows_utils.pipe) exactly
    so this small ReadFile can double as a close signal."""

    def __init__(self, *args, **kw):
        super().__init__(*args, **kw)
        probe = self._loop.create_future()
        self._core.pipe_read(self._fileno, 16, probe)
        self._read_fut = probe
        probe.add_done_callback(self._pipe_closed)

    def _pipe_closed(self, fut):
        if fut.cancelled():
            return  # the transport was closed
        if self._closing:
            self._read_fut = None
            return
        self._read_fut = None
        exc = fut.exception()
        if exc is None:
            data = fut.result()
            assert data == b"", data
        if self._write_fut is not None:
            self._force_close(exc or BrokenPipeError())
        else:
            self.close()


class _PipeWriter:
    """What a SyncWritePipeTransport shares with its writer thread -- never
    the transport itself. A thread holding the transport kept an abandoned
    one alive for good, and with it the pipe: a child reading the other end
    never saw EOF, and a ``proc.wait()`` behind it never returned."""

    # WriteFile takes a DWORD count.
    CHUNK = 1 << 30

    def __init__(self, handle, core):
        self.handle = handle
        self.core = core
        self.jobs = queue.SimpleQueue()
        self.lock = threading.Lock()
        self.in_write = False
        self.abandoned = False
        self.thread_id = None
        self.alive = True
        self.orphan = None  # a pipe the thread closes when it ends

    def stop(self):
        """Stop the thread, cancelling a write in progress (a reader that is
        not draining it would otherwise hold it for good). True once the
        thread is out of WriteFile; a second call does not wait again."""
        if self.abandoned:
            return not self.in_write
        self.abandoned = True
        self.jobs.put(None)
        deadline = time.monotonic() + 1.0
        while self.in_write and time.monotonic() < deadline:
            if self.thread_id is not None:
                try:
                    self.core.cancel_thread_io(self.thread_id)
                except (OSError, RuntimeError):
                    break
            # Lets the writer reach (or leave) its WriteFile.
            time.sleep(0.001)
        return not self.in_write

    def release(self, pipe):
        """Close ``pipe`` -- now, or when the thread ends if a write that
        would not cancel is still in WriteFile: closing a synchronous
        handle waits for the I/O in progress on it."""
        if pipe is None:
            return
        with self.lock:
            if self.alive and self.in_write:
                self.orphan = pipe
                return
        pipe.close()

    def run(self, transport_ref):
        import _winapi

        self.thread_id = threading.get_native_id()
        try:
            while (job := self.jobs.get()) is not None:
                view = memoryview(job)
                exc = None
                try:
                    while view and not self.abandoned:
                        self.in_write = True
                        try:
                            if self.abandoned:
                                break
                            n, _err = _winapi.WriteFile(self.handle, view[: self.CHUNK])
                        finally:
                            self.in_write = False
                        if not n:
                            time.sleep(0.001)  # a PIPE_NOWAIT pipe with no room yet
                        view = view[n:]
                except OSError as e:
                    exc = e
                finally:
                    # Even a zero-length tail view pins the entire write
                    # while the worker waits for its next job.
                    del view, job
                if self.abandoned:
                    continue
                transport = transport_ref()
                if transport is None:
                    break  # collected: its __del__ released the pipe
                try:
                    transport._loop.call_soon_threadsafe(transport._written, exc)
                except RuntimeError:
                    break  # the loop is closed
                finally:
                    transport = None
        finally:
            with self.lock:
                self.alive = False
                orphan, self.orphan = self.orphan, None
            if orphan is not None:
                orphan.close()


class SyncWritePipeTransport(_PipeTransportBase, transports.WriteTransport):
    """A pipe opened without FILE_FLAG_OVERLAPPED, written from a thread of
    its own (ADR-52).

    Its WriteFile blocks the calling thread until the reader has made room
    for all of it, and Windows has no signal for that room, so the loop never
    issues one: a writer thread takes what the loop has buffered, writes it,
    and reports back. Flow control counts what is buffered plus what is being
    written. ``abort()`` cancels a write the reader is not draining
    (CancelSynchronousIo) rather than wait on it. The reader going away shows
    at the next write, as BrokenPipeError: Windows cannot say so sooner for
    a write-only handle. The thread holds no reference to the transport, so
    one dropped unclosed is still collected, and its pipe closed.
    """

    _register = False

    def __init__(self, loop, handle, protocol, waiter=None, extra=None, fileno=None):
        super().__init__(loop, handle, protocol, waiter, extra, fileno=fileno)
        self._pending = bytearray()  # buffered here, not yet handed over
        self._in_flight = 0  # bytes the writer thread is writing
        self._writer = _PipeWriter(self._fileno, self._core)
        threading.Thread(
            target=self._writer.run, args=(weakref.ref(self),), name="cadeloop-pipe-writer", daemon=True
        ).start()

    def __del__(self, _warn=warnings.warn):
        if getattr(self, "_handle", None) is None:
            return
        _warn(f"unclosed transport {self!r}", ResourceWarning, source=self)
        writer = getattr(self, "_writer", None)
        pipe, self._handle = self._handle, None
        if writer is None:
            pipe.close()
            return
        writer.stop()
        writer.release(pipe)

    def get_write_buffer_size(self):
        return len(self._pending) + self._in_flight

    def write(self, data):
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise TypeError(f"data argument must be a bytes-like object, not {type(data).__name__}")
        if self._eof_written:
            raise RuntimeError("write_eof() already called")
        if not data:
            return
        if self._conn_lost or self._closing:
            self._conn_lost += 1
            return
        self._pending += data
        self._hand_over()
        self._maybe_pause_protocol()

    def _hand_over(self):
        if self._in_flight or not self._pending:
            return
        job = bytes(self._pending)
        self._pending.clear()
        self._in_flight = len(job)
        self._writer.jobs.put(job)

    def _written(self, exc):
        self._in_flight = 0
        if self._writer.abandoned:
            return
        if exc is not None:
            self._fatal_error(exc, "Fatal write error on pipe transport")
            return
        self._hand_over()
        self._maybe_resume_protocol()
        if self._closing and not self._in_flight:
            self._loop.call_soon(self._call_connection_lost, None)

    def can_write_eof(self):
        return True

    def write_eof(self):
        self.close()

    def close(self):
        if self._closing:
            return
        self._closing = True
        if not self._in_flight and not self._pending:
            self._loop.call_soon(self._call_connection_lost, None)

    def abort(self):
        self._force_close(None)

    def _force_close(self, exc):
        if self._closing and self._called_connection_lost:
            return
        self._closing = True
        self._conn_lost += 1
        self._pending.clear()
        self._writer.stop()
        self._loop.call_soon(self._call_connection_lost, exc)

    def _call_connection_lost(self, exc):
        if self._called_connection_lost:
            return
        self._writer.stop()
        # The base closes the handle it still holds; the writer decides when.
        pipe, self._handle = self._handle, None
        try:
            super()._call_connection_lost(exc)
        finally:
            self._writer.release(pipe)


def _deliver_exit(loop, pid, callback, returncode):
    """Hand a child's exit status to its loop from the waiter thread.

    The loop may have closed while the child ran (a subprocess that outlives
    asyncio.run(), say). call_soon_threadsafe then raises RuntimeError, which
    used to escape the daemon thread as an unhandled-exception traceback per
    child. stdlib's ThreadedChildWatcher logs this same warning instead; the
    except clause covers a close that lands between the check and the call."""
    if not loop.is_closed():
        try:
            loop.call_soon_threadsafe(callback, returncode)
            return
        except RuntimeError:
            if not loop.is_closed():
                raise
    logger.warning("Loop %r that handles pid %r is closed", loop, pid)


def _watch_process_exit(loop, proc, callback):
    """Windows has no SIGCHLD; block on the process HANDLE in a dedicated
    thread (mirrors asyncio.ThreadedChildWatcher's os.waitpid thread on
    POSIX — same architecture, Windows' blocking-wait primitive)."""
    import _winapi

    def waiter():
        _winapi.WaitForSingleObject(int(proc._handle), _winapi.INFINITE)
        rc = proc.poll()
        _deliver_exit(loop, proc.pid, callback, rc)

    threading.Thread(target=waiter, daemon=True, name="cadeloop-subprocess-wait").start()


class SubprocessTransport(base_subprocess.BaseSubprocessTransport):
    def _start(self, args, shell, stdin, stdout, stderr, bufsize, **kwargs):
        from asyncio import windows_utils

        self._proc = windows_utils.Popen(
            args, shell=shell, stdin=stdin, stdout=stdout, stderr=stderr, bufsize=bufsize, **kwargs
        )
        _watch_process_exit(self._loop, self._proc, self._process_exited)
