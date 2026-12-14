//! L0 kernel I/O backend interface (R-020).
//!
//! One internal trait, [`IoBackend`], implemented by:
//!
//! * [`iocp`] — production backend, Windows IOCP (R-030..R-038);
//! * [`rio`] — production backend, Windows Registered I/O (R-040..R-044,
//!   milestone M3; currently a scaffold that reports unavailability);
//! * [`portable`] — dev/test backend for non-Windows hosts. It supports
//!   only completion-queue + wakeup semantics (timers, `call_soon`,
//!   `call_soon_threadsafe`) so the L1/L3 layers can be developed and
//!   conformance-tested anywhere. It implements no socket ops and is never
//!   published in wheels (wheels are cp311-win_amd64 only, R-110).
//!
//! Backend selection at loop creation (R-020): `"auto" | "iocp" | "rio" |
//! "epoll"`, where auto probes RIO availability and falls back to IOCP.
//! `"epoll"` is the Linux dev backend's explicit name (Linux-only).

use std::io;
use std::time::Duration;

use crate::opslab::OpId;

#[cfg(target_os = "linux")]
pub mod epoll;
#[cfg(windows)]
pub mod iocp;
#[cfg(windows)]
mod iocp_pipes;
#[cfg(windows)]
pub use iocp_pipes::cancel_thread_io;
pub mod iocp_util;
#[cfg(not(any(windows, target_os = "linux")))]
pub mod portable;
#[cfg(windows)]
pub mod rio;
pub mod rio_util;

/// A reaped completion, translated out of backend-specific form.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Completion {
    /// Cross-thread wakeup (R-022) or timer-park interruption; carries no
    /// payload — the reactor drains the cross-thread queue after any poll.
    Wakeup,
    /// A kernel I/O op finished. `bytes` is the transfer count;
    /// `os_error` is the WSA/Win32 (or errno on the epoll backend) error
    /// code when the op failed (0 == success). Errno mapping to Python
    /// OSError happens in pyshim.
    Io { op: OpId, bytes: u32, os_error: u32 },
    /// Level-triggered readiness for a watched fd (R-057:
    /// add_reader/add_writer and the sock_* surface). Delivered every poll
    /// while the condition holds and the watch is armed.
    Ready { socket: RawSocket, readable: bool, writable: bool },
}

/// Socket handle abstraction: SOCKET (usize) on Windows; unused by the
/// portable backend.
pub type RawSocket = usize;

/// Does this `Completion::Io::os_error` mean "op cancelled by us"
/// (CancelIoEx / ECANCELED), as opposed to a real transport error?
pub fn is_cancelled_error(code: u32) -> bool {
    #[cfg(windows)]
    {
        code == 995 // ERROR_OPERATION_ABORTED / WSA_OPERATION_ABORTED
    }
    #[cfg(not(windows))]
    {
        code == 125 // ECANCELED
    }
}

/// Is this failed accept's error about the CONNECTION being accepted (the
/// client reset or vanished first) rather than about the listener?
///
/// Such failures are retried at once and never reported -- accept(2)
/// says to treat them like EAGAIN, and asyncio swallows
/// ConnectionAbortedError the same way. Anything else (descriptor or
/// memory exhaustion, most often) is a listener-level failure.
pub fn is_transient_accept_error(code: u32) -> bool {
    #[cfg(windows)]
    {
        // ERROR_NETNAME_DELETED, ERROR_CONNECTION_ABORTED, WSAECONNABORTED,
        // WSAECONNRESET: what a failed AcceptEx reports for a peer that
        // went away before the accept completed.
        matches!(code, 64 | 1236 | 10053 | 10054)
    }
    #[cfg(target_os = "linux")]
    {
        matches!(
            code as i32,
            libc::ECONNABORTED
                | libc::EPROTO
                | libc::ECONNRESET
                | libc::ENETDOWN
                | libc::ENOPROTOOPT
                | libc::EHOSTDOWN
                | libc::ENONET
                | libc::EHOSTUNREACH
                | libc::EOPNOTSUPP
                | libc::ENETUNREACH
                | libc::EINTR
        )
    }
    #[cfg(not(any(windows, target_os = "linux")))]
    {
        let _ = code;
        false
    }
}

/// Gather list entry for scatter/gather sends (R-035: up to 16 per send).
#[derive(Debug, Clone, Copy)]
pub struct IoSlice {
    pub ptr: *const u8,
    pub len: u32,
}

pub const MAX_GATHER: usize = 16;

/// The most bytes one send post carries (R-035).
///
/// IoSlice lengths are u32 and a completion reports a DWORD count: a slice
/// of a 4 GiB+ buffer was truncated to `len mod 2^32` -- ZERO for an exact
/// multiple, a zero-byte send that completed, advanced nothing and was
/// re-posted forever -- and a gather past 4 GiB wrapped the count the
/// transport advances its queue by. Bigger writes go out in parts through
/// the partial-send resumption every backend already performs.
pub const MAX_SEND_BYTES: usize = 1 << 30;

/// `len` as an [`IoSlice`] length, capped at [`MAX_SEND_BYTES`].
#[inline]
pub fn io_len(len: usize) -> u32 {
    len.min(MAX_SEND_BYTES) as u32
}

/// R-020 op surface. Ops return an `OpId` whose completion is later
/// delivered by `poll`. Backends that cannot support an op return
/// `io::ErrorKind::Unsupported`.
///
/// Buffer registration (`register_buffers`/`deregister_buffers`, R-043) is
/// a no-op on IOCP and required on RIO; the reactor calls it whenever the
/// buffer pool grows a slab.
pub trait IoBackend {
    /// Associate a socket with the completion mechanism before posting ops
    /// on it. On IOCP this binds the handle to the port and applies
    /// `SetFileCompletionNotificationModes` (R-031, with the LSP guard).
    fn register_socket(&mut self, _socket: RawSocket) -> io::Result<()> {
        Err(io::Error::new(io::ErrorKind::Unsupported, "register_socket"))
    }

    /// Fetch the accepted socket of a completed accept op and release the
    /// op slot. Applies `SO_UPDATE_ACCEPT_CONTEXT` (R-032).
    fn take_accept_socket(&mut self, _op: OpId) -> io::Result<RawSocket> {
        Err(io::Error::new(io::ErrorKind::Unsupported, "take_accept_socket"))
    }

    fn post_accept(&mut self, listener: RawSocket) -> io::Result<OpId>;
    fn post_recv(&mut self, socket: RawSocket, buf: *mut u8, len: u32) -> io::Result<OpId>;
    fn post_send(&mut self, socket: RawSocket, bufs: &[IoSlice]) -> io::Result<OpId>;
    fn post_connect(&mut self, socket: RawSocket, addr: &[u8]) -> io::Result<OpId>;
    fn post_disconnect_reuse(&mut self, socket: RawSocket) -> io::Result<OpId>;

    // ---- datagrams (R-058) — Unsupported by default (portable) --------

    fn post_recv_from(&mut self, _socket: RawSocket, _buf: *mut u8, _len: u32) -> io::Result<OpId> {
        Err(io::Error::new(io::ErrorKind::Unsupported, "datagrams unsupported on this backend"))
    }

    /// Consume the peer address of a completed recv_from op — releases
    /// the op slot (the accept-socket lifecycle, applied to datagrams).
    fn take_recv_from_addr(&mut self, _op: OpId) -> Option<crate::netsys::Addr> {
        None
    }

    /// The datagram is COPIED into the op (small payloads; no caller
    /// buffer pinning). `addr` None = connected-mode send().
    fn post_send_to(
        &mut self,
        _socket: RawSocket,
        _data: &[u8],
        _addr: Option<&std::net::SocketAddr>,
    ) -> io::Result<OpId> {
        Err(io::Error::new(io::ErrorKind::Unsupported, "datagrams unsupported on this backend"))
    }

    // ---- named pipes (R-051 Windows subprocess/pipe support) ----------
    // Unsupported by default: POSIX rides stdlib's unix_events pipe
    // transports directly (no backend involvement needed there).

    /// Associate a pipe HANDLE with the completion mechanism, mirroring
    /// `register_socket` for sockets.
    fn register_pipe(&mut self, _handle: RawSocket) -> io::Result<()> {
        Err(io::Error::new(io::ErrorKind::Unsupported, "named pipes unsupported on this backend"))
    }

    fn post_pipe_read(&mut self, _handle: RawSocket, _buf: *mut u8, _len: u32) -> io::Result<OpId> {
        Err(io::Error::new(io::ErrorKind::Unsupported, "named pipes unsupported on this backend"))
    }

    /// `data` follows the same pinning discipline as `post_send`'s gather
    /// list: the kernel reads it until the completion is reaped, so the
    /// caller must keep it alive (the pyshim layer parks an owned
    /// `Vec<u8>` inside the pending-op bookkeeping for exactly this).
    fn post_pipe_write(&mut self, _handle: RawSocket, _data: &[u8]) -> io::Result<OpId> {
        Err(io::Error::new(io::ErrorKind::Unsupported, "named pipes unsupported on this backend"))
    }

    /// The loop is closed and will never poll again: release the OS object
    /// only the poll needs (the epoll instance) now, as asyncio's close()
    /// closes its selector, instead of when the loop is garbage-collected.
    /// The wakeup object is NOT released: other threads may still hold a
    /// handle to it, and a closed fd number could be recycled under their
    /// write. Idempotent; a no-op where nothing can safely go early.
    fn release_poller(&mut self) {}

    /// Before the loop's own state is freed: cancel what the kernel may
    /// still own and reap it, for up to `budget`. Returns how many
    /// operations are still in flight -- the memory they point into, the
    /// loop's receive buffers and write queues included, must then never
    /// be freed. A backend whose operations end synchronously (epoll, the
    /// portable one) has nothing to wait for.
    fn quiesce(&mut self, _budget: Duration) -> usize {
        0
    }

    /// Request cancellation of an in-flight op. MUST tolerate the op having
    /// already completed (ERROR_NOT_FOUND) — the completion is still
    /// delivered via `poll` either way (R-037).
    fn cancel(&mut self, op: OpId) -> io::Result<()>;

    /// Arm/disarm level-triggered readiness watches for a raw fd (R-057).
    /// `readable`/`writable` express the DESIRED watch set (both false =
    /// fully unwatched). On IOCP it is an `IOCTL_AFD_POLL` request issued
    /// through a socket of the backend's own; on epoll it is native
    /// interest.
    fn set_watch(&mut self, _socket: RawSocket, _readable: bool, _writable: bool) -> io::Result<()> {
        Err(io::Error::new(io::ErrorKind::Unsupported, "set_watch"))
    }

    /// Windows: watch `key`, which is not a socket, through the pipe
    /// `handle` -- the HANDLE a C runtime descriptor maps to, which only
    /// the caller's runtime can answer, or `key` itself when it is a raw
    /// HANDLE. Readable only; `set_watch` on `key` then updates or ends the
    /// watch like any other (ADR-52). Elsewhere every descriptor is a
    /// socket to `set_watch` already.
    fn set_pipe_watch(
        &mut self,
        _key: RawSocket,
        _handle: RawSocket,
        _readable: bool,
        _writable: bool,
    ) -> io::Result<()> {
        Err(io::Error::new(io::ErrorKind::Unsupported, "set_pipe_watch"))
    }

    /// Windows: refuse a watch of `handle` under `key` when another key
    /// already watches that pipe and it is synchronous. Answered without
    /// asking the handle anything, and so called before `set_watch` tries
    /// it as a socket: Winsock's question about a handle it does not know
    /// goes to the handle, and on a synchronous pipe every call waits
    /// behind the watch's pending read -- the loop with it, until data
    /// arrives.
    fn check_pipe_conflict(&self, _key: RawSocket, _handle: RawSocket) -> io::Result<()> {
        Ok(())
    }

    /// Windows: was the pipe `handle` opened without FILE_FLAG_OVERLAPPED?
    /// Answered from a watch already on that pipe when there is one, since
    /// asking the handle itself would wait behind that watch's read.
    fn pipe_is_synchronous(&mut self, _handle: RawSocket) -> io::Result<bool> {
        Err(io::Error::new(io::ErrorKind::Unsupported, "Windows pipes only"))
    }

    /// Forget all backend state for a socket (pending-op bookkeeping,
    /// watches, interest registrations) ahead of `closesocket`/`close`.
    /// In-flight ops on the socket still deliver their (failed/aborted)
    /// completions where the OS queues them.
    fn detach_socket(&mut self, _socket: RawSocket) {}

    /// Reap up to `out.capacity()` completions, blocking up to `timeout`
    /// (None = non-blocking). Returns the number appended to `out`.
    /// Called with the GIL released (R-021).
    fn poll(&mut self, out: &mut Vec<Completion>, timeout: Option<Duration>) -> io::Result<usize>;

    /// `poll`, told whether `timeout` is a deadline that should end the
    /// wait on time (a timer is due then) rather than an idle clamp.
    /// Backends whose waits are already precise, or that cannot do
    /// better, keep the default.
    fn poll_precise(
        &mut self,
        out: &mut Vec<Completion>,
        timeout: Option<Duration>,
        precise: bool,
    ) -> io::Result<usize> {
        let _ = precise;
        self.poll(out, timeout)
    }

    /// Whether `poll_precise` ends deadline-bound parks on time.
    fn precise_parks(&self) -> bool {
        false
    }

    /// Non-blocking poll used by the spin phase of spin-then-park (R-060).
    fn try_poll(&mut self, out: &mut Vec<Completion>) -> io::Result<usize> {
        self.poll(out, Some(Duration::ZERO))
    }

    /// Move completions the backend already holds in user space -- inline
    /// successes and staged cancellations -- into `out`, WITHOUT a kernel
    /// call. The reactor uses it on busy ticks inside its poll-skip
    /// window: skipping the syscall is the point of the window, but
    /// holding back completions that need no syscall only added latency.
    /// Returns the number appended.
    fn take_staged(&mut self, _out: &mut Vec<Completion>) -> usize {
        0
    }

    /// Does this backend carry operations out itself, in user space -- the
    /// syscall made when the op is posted, or inside a poll once the
    /// descriptor is ready -- rather than hand them to the kernel to
    /// complete on its own? True of the readiness backend (epoll): a send
    /// there has normally finished by the time its post returns
    /// (`take_staged_op`), and a parked receive reads nothing until a poll
    /// finds its descriptor readable, however early it was posted.
    fn completes_inline(&self) -> bool {
        false
    }

    /// [`take_staged`](Self::take_staged) for one op: the completion of
    /// `op`, if the backend is holding it in user space and it is the most
    /// recent one staged -- which is where an op that completed inside the
    /// `post_*` call that just returned it is. Lets the caller settle its
    /// own send at once without also applying whatever else is staged.
    /// `None` when there is nothing to take (always, for a backend whose
    /// completions come from the kernel's queue).
    fn take_staged_op(&mut self, _op: OpId) -> Option<Completion> {
        None
    }

    /// [`take_staged_op`](Self::take_staged_op) for a datagram send, kept
    /// apart because IOCP answers this one and not the other: a WSASendTo
    /// on a socket in skip-completion mode usually finishes inside the
    /// post, and its completion is then held in user space exactly as
    /// epoll's is. A datagram transport that left it there counted the
    /// send as in flight until the next poll, so a burst drained one
    /// datagram per loop iteration and was dropped with ENOBUFS past
    /// 1 MiB queued. Stream sends keep their path on the completion
    /// backends (ADR-13's note on `settle_inline`), which is why this is
    /// not simply IOCP's `take_staged_op`.
    fn take_staged_send_to(&mut self, op: OpId) -> Option<Completion> {
        self.take_staged_op(op)
    }

    /// Can this backend possibly produce a completion right now -- any op
    /// in flight, readiness watch armed, or completion already staged?
    /// `false` lets the reactor elide zero-timeout kernel polls entirely
    /// during pure-scheduling workloads (cross-thread wakeups are exempt:
    /// their queue is drained in-memory every tick, and the wake signal
    /// only matters to a PARKED poll, which is never elided). Backends
    /// that cannot answer cheaply keep the conservative default.
    fn has_io_interest(&self) -> bool {
        true
    }

    /// Mark (or clear) the loop's signal-wakeup descriptor (R-052). Its
    /// watch exists only to interrupt PARKED polls -- signal dispatch
    /// itself rides the interpreter's pending-signal machinery -- so it
    /// must not count as I/O interest, or a loop whose only registered
    /// fd is this one could never elide busy-tick polls.
    fn set_wake_only(&mut self, _fd: Option<RawSocket>) {}

    fn register_buffers(&mut self, _regions: &mut [(*mut u8, usize, &mut Option<u64>)]) -> io::Result<()> {
        Ok(())
    }
    /// Does `register_buffers` hand regions to the kernel? Then the buffer
    /// pool commits each region whole as it allocates it (RIO locks the
    /// pages it registers), instead of slot by slot.
    fn registers_buffers(&self) -> bool {
        false
    }
    fn deregister_buffers(&mut self, _cookies: &[u64]) -> io::Result<()> {
        Ok(())
    }

    /// A cheap, cloneable, thread-safe wakeup poster (R-022):
    /// `PostQueuedCompletionStatus` on IOCP, condvar notify on the portable
    /// backend.
    fn wakeup_handle(&self) -> std::sync::Arc<dyn Wakeup>;

    /// Human-readable backend name for stats/diagnostics.
    fn name(&self) -> &'static str;

    /// Backend diagnostic counters (R-103): RIO reports
    /// (notifications_received, watchdog_reaps); None elsewhere.
    fn diag(&self) -> Option<(u64, u64)> {
        None
    }

    /// ADR-25: completions dequeued carrying an OVERLAPPED outside our
    /// slab, which are dropped rather than dereferenced. Should always be
    /// zero; exposed so that a non-zero value is visible rather than a
    /// silently swallowed completion.
    fn foreign_completions(&self) -> u64 {
        0
    }
}

/// Cross-thread wakeup poster. Must be safe to call from any thread and
/// after (or concurrently with) loop shutdown.
pub trait Wakeup: Send + Sync {
    fn wake(&self);
}

/// Milliseconds to wait: truncated, except that a nonzero duration under
/// a millisecond is rounded UP to 1. (A truncated wait can end up to a
/// millisecond early; the loop then re-parks for the rest, never late.)
///
/// `as_millis()` truncates, so any deadline under a millisecond became a
/// zero-timeout wait: the syscall returned at once, the tick ran again,
/// and the loop burned a full core spinning until the timer finally
/// expired -- past the configured spin window, on every sub-millisecond
/// timer. Zero in means zero out (a deliberate poll); anything positive
/// waits at least 1ms.
pub(crate) fn wait_millis(t: std::time::Duration) -> u128 {
    if t.is_zero() {
        return 0;
    }
    t.as_millis().max(1)
}

/// Requested backend kind (R-020 `backend="auto"|"iocp"|"rio"|"epoll"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]

pub enum BackendKind {
    Auto,
    Iocp,
    Rio,
    Epoll,
}

impl BackendKind {
    pub fn parse(s: &str) -> Option<BackendKind> {
        match s {
            "auto" => Some(BackendKind::Auto),
            "iocp" => Some(BackendKind::Iocp),
            "rio" => Some(BackendKind::Rio),
            "epoll" => Some(BackendKind::Epoll),
            _ => None,
        }
    }
}

/// Backend construction options (R-041/R-042 RIO sizing; ignored by
/// backends that have no use for them).
#[derive(Debug, Clone, Copy)]
pub struct BackendOptions {
    pub rio_cq_size: u32,
    pub rio_rq_recv: u32,
    pub rio_rq_send: u32,
}

impl Default for BackendOptions {
    fn default() -> Self {
        BackendOptions { rio_cq_size: 65536, rio_rq_recv: 32, rio_rq_send: 32 }
    }
}

/// Instantiate the platform backend.
///
/// On Windows: `"rio"` builds the Registered I/O hybrid (R-040..R-044).
/// `"auto"` resolves to IOCP, and that is settled: RIO has not worked on
/// any Windows machine it was run on (the OS's RIO subsystem fails to
/// initialize, or the data path stalls), work on it has stopped, and it
/// stays an explicit experimental choice that `auto` never selects or
/// probes (docs/roadmap.md, M3). On other platforms every kind resolves to the dev backend so
/// loop-semantics tests run unmodified everywhere.
pub fn create(kind: BackendKind, opts: &BackendOptions) -> io::Result<Box<dyn IoBackend + Send>> {
    #[cfg(windows)]
    {
        match kind {
            BackendKind::Iocp | BackendKind::Auto => Ok(Box::new(iocp::IocpBackend::new()?)),
            BackendKind::Rio => {
                Ok(Box::new(rio::RioBackend::new(opts.rio_cq_size, opts.rio_rq_recv, opts.rio_rq_send)?))
            }
            BackendKind::Epoll => Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "epoll backend is Linux-only (use 'auto', 'iocp' or 'rio')",
            )),
        }
    }
    #[cfg(target_os = "linux")]
    {
        // Iocp/Rio deliberately resolve to the dev backend too, so
        // backend-parameterized test sweeps run unmodified everywhere.
        let _ = (kind, opts);
        Ok(Box::new(epoll::EpollBackend::new()?))
    }
    #[cfg(not(any(windows, target_os = "linux")))]
    {
        let _ = (kind, opts);
        Ok(Box::new(portable::PortableBackend::new()))
    }
}

#[cfg(test)]
mod io_len_tests {
    use super::{io_len, MAX_SEND_BYTES};

    #[test]
    fn huge_lengths_are_capped_never_wrapped() {
        assert_eq!(io_len(7), 7);
        assert_eq!(io_len(MAX_SEND_BYTES), MAX_SEND_BYTES as u32);
        // `as u32` made these 0 and 1 GiB short of the truth respectively:
        // the first never advanced at all.
        assert_eq!(io_len(1usize << 32), MAX_SEND_BYTES as u32);
        assert_eq!(io_len((5usize << 30) + 3), MAX_SEND_BYTES as u32);
        assert!(MAX_SEND_BYTES as u64 * 16 > u32::MAX as u64, "callers must cap the gather total too");
    }
}

#[cfg(test)]
mod wait_millis_tests {
    use super::wait_millis;
    use std::time::Duration;

    #[test]
    fn a_sub_millisecond_wait_does_not_become_a_busy_poll() {
        // The bug: 400us truncated to 0, so the wait returned instantly
        // and the loop spun until the timer expired.
        assert_eq!(wait_millis(Duration::from_micros(400)), 1);
        assert_eq!(wait_millis(Duration::from_nanos(1)), 1);
        // Zero stays zero: that is a deliberate non-blocking poll.
        assert_eq!(wait_millis(Duration::ZERO), 0);
        // Whole milliseconds are unchanged.
        assert_eq!(wait_millis(Duration::from_millis(7)), 7);
        assert_eq!(wait_millis(Duration::from_micros(7_400)), 7);
    }
}
