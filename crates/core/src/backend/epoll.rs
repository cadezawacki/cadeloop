//! Linux epoll backend: the IOCP op surface emulated over readiness.
//!
//! Purpose: make cadeloop a *working* drop-in event loop on Linux so the
//! full asyncio surface (transports, sock_*, add_reader) is developed and
//! tested everywhere, and so Linux benchmarks exercise real socket I/O.
//! Windows/IOCP remains the production performance target; this backend
//! favors correctness and a shared L2, with known Linux-specific headroom
//! documented below.
//!
//! Model: `post_*` performs the syscall immediately (fast path — mirrors
//! IOCP's FILE_SKIP_COMPLETION_PORT_ON_SUCCESS inline completions, R-031);
//! on `EWOULDBLOCK`/`EINPROGRESS` the op parks in the fd's slot and epoll
//! interest is (re)computed. `poll` waits on epoll + an eventfd waker,
//! performs the parked syscalls for ready fds, and emits the same
//! `Completion::Io` events IOCP produces. Readiness watches (R-057) are
//! native level-triggered interest emitting `Completion::Ready`.
//!
//! Invariants:
//! * at most ONE parked recv-side and ONE parked send-side op per fd
//!   (the transport layer guarantees this; enforced with debug_asserts);
//! * op payload buffers stay pinned by the op slab until completion, same
//!   contract as IOCP (R-037);
//! * `cancel` completes the parked op with `ECANCELED` at the next poll —
//!   completions are never dropped (state machine parity with IOCP).
//!
//! Perf headroom intentionally left for later (Linux is not the
//! acceptance platform): EPOLLET + always-armed interest would cut
//! `epoll_ctl` churn; `recvmmsg`/`sendmmsg` batching; io_uring backend.

use std::io;
use std::mem::zeroed;
use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd, OwnedFd, RawFd};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use super::{Completion, IoBackend, IoSlice, RawSocket, Wakeup, MAX_GATHER};
use crate::netsys;
use crate::opslab::{OpId, OpKind, OpSlab};

/// The calling thread's `errno`, read directly. `io::Error::last_os_error`
/// builds a whole error value to get at the same integer, and the old
/// helper was called twice per failed syscall (once to test for EAGAIN,
/// once to report).
#[inline(always)]
fn errno() -> i32 {
    // SAFETY: __errno_location always returns this thread's errno slot.
    unsafe { *libc::__errno_location() }
}

/// `accept4` failures that belong to the CONNECTION being accepted, not to
/// the listener: the peer reset or the route vanished between the SYN and
/// our accept. accept(2) says to treat these like EAGAIN and retry, and
/// asyncio swallows ConnectionAbortedError the same way. Reporting them as
/// listener errors turned a client that hung up early into an "Accept
/// failed" log line, and handed the pool a failed op to replace.
#[inline]
fn accept_error_is_transient(e: i32) -> bool {
    super::is_transient_accept_error(e as u32)
}

fn cvt(rc: i32) -> io::Result<i32> {
    if rc < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(rc)
    }
}

/// Payload of a parked (or in-flight) op.
// Variant sizes differ by design: ops live in preallocated fixed-size slab
// slots (R-037 pinning), so the large Send gather array costs nothing per
// op — boxing it would add an allocation to the hot write path.
#[allow(clippy::large_enum_variant)]
enum Pending {
    Accept,
    Recv {
        buf: *mut u8,
        len: u32,
    },
    Send {
        bufs: [IoSlice; MAX_GATHER],
        n: u8,
        done: u32,
    },
    Connect,
    /// R-058: peer address captured into the op; the slot lives until
    /// `take_recv_from_addr` (accept-socket lifecycle).
    RecvFrom {
        buf: *mut u8,
        len: u32,
        from: [u8; 128],
        from_len: u32,
    },
    /// R-058: the datagram is copied in (no caller pinning); UDP sendto
    /// either sends whole or fails — no partial resumption.
    SendTo {
        data: Box<[u8]>,
        to: [u8; 128],
        to_len: u32,
    },
}

struct EpollOp {
    fd: RawFd,
    pending: Pending,
    /// Accept result parked until take_accept_socket.
    accepted: RawFd,
}

fn empty_op() -> EpollOp {
    EpollOp { fd: -1, pending: Pending::Accept, accepted: -1 }
}

#[derive(Default)]
struct FdEntry {
    /// The slot is in use (the `HashMap` this table replaced had an entry).
    present: bool,
    /// Parked recv-side op (recv or accept).
    read_op: Option<OpId>,
    /// Parked send-side op (send or connect).
    write_op: Option<OpId>,
    watch_r: bool,
    watch_w: bool,
    registered: bool,
    /// Event mask currently installed in the kernel. May be a SUPERSET of
    /// `interest()` between an op completing and its re-post (lazy disarm
    /// — see `sync_interest`), which is what removes the per-message
    /// `epoll_ctl` pair from steady-state connections.
    kernel: u32,
    /// The last recv returned less than the buffer: the socket buffer is
    /// drained, so the next `post_recv` parks without the speculative
    /// inline `recv` (it would EAGAIN). Mirrors the readiness-transport
    /// pattern aiofastnet/uvloop use (ADR-20).
    drained: bool,
    /// The last recv filled its buffer, so more may be waiting and the
    /// next `post_recv` probes for it with an inline `recv` -- unless
    /// those probes have been coming up empty (`probe_misses`).
    filled: bool,
    /// Consecutive probes after a full read that found nothing (EAGAIN).
    /// A full buffer usually means a stream with more behind it, but it
    /// is also what a peer sending messages of exactly the buffer's size
    /// produces, and there every probe is a wasted syscall: one per
    /// message, for good. Past `PROBE_MISS_LIMIT` the probe is skipped
    /// and the recv parks; level-triggered epoll reports the socket at
    /// the next poll if data was there after all.
    probe_misses: u8,
    /// Probes skipped since the last one made (see `PROBE_EVERY`).
    probe_skips: u8,
}

/// Probes after a full read that may come up empty in a row before they
/// are skipped (`FdEntry::probe_misses`).
const PROBE_MISS_LIMIT: u8 = 2;

/// While probes are being skipped, one full read in this many is probed
/// anyway: a hit means the traffic has turned into a stream, and resets
/// the count.
const PROBE_EVERY: u8 = 16;

impl FdEntry {
    /// Should the next `post_recv` park without first trying the `recv`?
    /// Counts the probes it skips, so that one in `PROBE_EVERY` is made.
    #[inline]
    fn skip_probe(&mut self) -> bool {
        if self.drained {
            return true;
        }
        if !self.filled || self.probe_misses < PROBE_MISS_LIMIT {
            return false;
        }
        self.probe_skips += 1;
        if self.probe_skips >= PROBE_EVERY {
            self.probe_skips = 0;
            return false;
        }
        true
    }

    fn interest(&self) -> u32 {
        let mut ev = 0u32;
        if self.read_op.is_some() || self.watch_r {
            ev |= libc::EPOLLIN as u32;
        }
        if self.write_op.is_some() || self.watch_w {
            ev |= libc::EPOLLOUT as u32;
        }
        ev
    }
}

struct WakeShared {
    // A wake handle may outlive the backend. Keep ownership with the
    // shared state so its syscall never addresses a closed descriptor.
    eventfd: OwnedFd,
    armed: AtomicBool,
}

struct EpollWakeup {
    shared: Arc<WakeShared>,
}

impl Wakeup for EpollWakeup {
    fn wake(&self) {
        // Collapse redundant writes: one un-consumed eventfd tick is enough.
        if !self.shared.armed.swap(true, Ordering::AcqRel) {
            let one: u64 = 1;
            unsafe {
                libc::write(self.shared.eventfd.as_raw_fd(), (&one as *const u64).cast(), 8);
            }
        }
    }
}

/// Per-fd state, indexed directly by descriptor number.
///
/// Descriptors are small dense integers the kernel hands out lowest-first,
/// so a flat table is both smaller and much faster than the SipHash
/// `HashMap` it replaces: every op post, every readiness event and every
/// tick's `has_io_interest` did at least one hash of an `i32`, and the
/// per-tick one was a measurable share of a pure-scheduling tick.
struct FdTable {
    slots: Vec<FdEntry>,
    /// Number of `present` slots.
    live: usize,
    /// The signal-wakeup pipe's read end (R-052, `set_wake_only`; -1 if
    /// none) and whether it is present. It is watched, but is not I/O
    /// interest (see `has_io_interest`); tracked here so that per-tick
    /// test reads one cache line instead of also indexing that fd's slot.
    wake_fd: RawFd,
    wake_present: bool,
}

impl Default for FdTable {
    fn default() -> Self {
        FdTable { slots: Vec::new(), live: 0, wake_fd: -1, wake_present: false }
    }
}

impl FdTable {
    #[inline]
    fn get(&self, fd: RawFd) -> Option<&FdEntry> {
        self.slots.get(fd as usize).filter(|e| e.present)
    }

    #[inline]
    fn get_mut(&mut self, fd: RawFd) -> Option<&mut FdEntry> {
        self.slots.get_mut(fd as usize).filter(|e| e.present)
    }

    #[inline]
    fn contains(&self, fd: RawFd) -> bool {
        self.get(fd).is_some()
    }

    /// The entry for `fd`, created (as `Default`) if absent.
    #[inline]
    fn entry(&mut self, fd: RawFd) -> &mut FdEntry {
        let i = fd as usize;
        if i >= self.slots.len() {
            // Geometric growth, never below a page's worth of entries.
            let want = (i + 1).max(self.slots.len() * 2).max(64);
            self.slots.resize_with(want, FdEntry::default);
        }
        let e = &mut self.slots[i];
        if !e.present {
            *e = FdEntry { present: true, ..FdEntry::default() };
            self.live += 1;
            self.wake_present |= fd == self.wake_fd;
        }
        e
    }

    /// Remove and return the entry for `fd`, if present.
    #[inline]
    fn remove(&mut self, fd: RawFd) -> Option<FdEntry> {
        let e = self.slots.get_mut(fd as usize)?;
        if !e.present {
            return None;
        }
        self.live -= 1;
        if fd == self.wake_fd {
            self.wake_present = false;
        }
        Some(std::mem::take(e))
    }

    fn set_wake_fd(&mut self, fd: Option<RawFd>) {
        self.wake_fd = fd.unwrap_or(-1);
        self.wake_present = fd.is_some_and(|fd| self.contains(fd));
    }

    /// Present entries other than the signal-wakeup fd.
    #[inline]
    fn interest_len(&self) -> usize {
        self.live - usize::from(self.wake_present)
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.live == 0
    }
}

/// Reserved OpId index for inline-completed ops that never needed a slab slot.
/// Never collides with real slab indices (0..capacity) and leaves +1 safe.
const INLINE_OP_INDEX: u32 = u32::MAX - 1;

pub struct EpollBackend {
    epfd: RawFd,
    wake: Arc<WakeShared>,
    slab: OpSlab<EpollOp>,
    fds: FdTable,
    /// Ops completed inline or cancelled, delivered on the next poll.
    inline_completions: Vec<Completion>,
    events: Vec<libc::epoll_event>,
    next_inline_gen: u32,
    pub syscalls_saved_inline: u64,
    /// Probes after a full read that found nothing (`FdEntry::probe_misses`).
    pub recv_probe_misses: u64,
}

// SAFETY: thread-affine by the loop contract (see gil_boundary); raw fds
// move with the owning loop.
unsafe impl Send for EpollBackend {}

impl EpollBackend {
    #[inline]
    fn next_inline_id(&mut self) -> OpId {
        let generation = self.next_inline_gen;
        self.next_inline_gen = self.next_inline_gen.wrapping_add(1);
        OpId { index: INLINE_OP_INDEX, generation }
    }

    pub fn new() -> io::Result<Self> {
        // Own each successful descriptor before the next fallible syscall.
        let epfd = unsafe { OwnedFd::from_raw_fd(cvt(libc::epoll_create1(libc::EPOLL_CLOEXEC))?) };
        let eventfd =
            unsafe { OwnedFd::from_raw_fd(cvt(libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK))?) };
        let mut ev = libc::epoll_event { events: libc::EPOLLIN as u32, u64: eventfd.as_raw_fd() as u64 };
        cvt(unsafe { libc::epoll_ctl(epfd.as_raw_fd(), libc::EPOLL_CTL_ADD, eventfd.as_raw_fd(), &mut ev) })?;
        Ok(EpollBackend {
            epfd: epfd.into_raw_fd(),
            wake: Arc::new(WakeShared { eventfd, armed: AtomicBool::new(false) }),
            slab: OpSlab::new(empty_op),
            fds: FdTable::default(),
            inline_completions: Vec::with_capacity(32),
            events: vec![unsafe { zeroed() }; 1024],
            next_inline_gen: 0,
            syscalls_saved_inline: 0,
            recv_probe_misses: 0,
        })
    }

    /// Bring the kernel's event mask in line with `interest()`.
    ///
    /// `lazy=true` (op completion paths): a kernel mask that is a SUPERSET
    /// of the interest is left stale — the transport re-posts within the
    /// same tick, at which point desired == kernel and no `epoll_ctl` runs
    /// at all. If nothing re-posts, the next spurious event disarms it
    /// (`poll` calls back with `lazy=false`). This is the aiofastnet
    /// mirror (ADR-20): steady-state connections keep one persistent
    /// level-triggered registration instead of a DEL/ADD pair per message.
    fn sync_interest(&mut self, fd: RawFd, lazy: bool) -> io::Result<()> {
        let Some(entry) = self.fds.get_mut(fd) else { return Ok(()) };
        let interest = entry.interest();
        if interest == entry.kernel {
            return Ok(());
        }
        if lazy && interest & !entry.kernel == 0 {
            return Ok(()); // kernel is a superset: leave it armed
        }
        let registered = entry.registered;
        let epfd = self.epfd;
        if registered && interest == 0 {
            // ENOENT/EBADF: the kernel already dropped the registration
            // -- epoll forgets an fd once its file is closed, which is what
            // close()-then-remove_reader() does. The entry must go anyway:
            // failing here kept it, the fd number got recycled, and the
            // next add_reader matched the stale kernel mask and skipped the
            // EPOLL_CTL_ADD the new file needed, so it never fired.
            let rc = Self::ctl(epfd, libc::EPOLL_CTL_DEL, fd, 0);
            self.fds.remove(fd);
            return match rc {
                Err(e) if matches!(e.raw_os_error(), Some(libc::ENOENT | libc::EBADF)) => Ok(()),
                other => other,
            };
        }
        if interest == 0 {
            self.fds.remove(fd);
            return Ok(());
        }
        let rc = if registered {
            match Self::ctl(epfd, libc::EPOLL_CTL_MOD, fd, interest) {
                // Registration gone (file closed, number possibly reused by
                // a file never added): add the file now behind the number.
                Err(e) if e.raw_os_error() == Some(libc::ENOENT) => {
                    Self::ctl(epfd, libc::EPOLL_CTL_ADD, fd, interest)
                }
                other => other,
            }
        } else {
            Self::add_interest(epfd, fd, interest)
        };
        let Some(entry) = self.fds.get_mut(fd) else { return rc };
        match rc {
            Ok(()) => {
                entry.registered = true;
                entry.kernel = interest;
                Ok(())
            }
            Err(e) => {
                if e.raw_os_error() == Some(libc::EBADF) {
                    // Nothing open behind the number: nothing is
                    // registered either, whatever the table believed.
                    entry.registered = false;
                    entry.kernel = 0;
                }
                Err(e)
            }
        }
    }

    #[inline]
    fn add_interest(epfd: RawFd, fd: RawFd, interest: u32) -> io::Result<()> {
        match Self::ctl(epfd, libc::EPOLL_CTL_ADD, fd, interest) {
            // Already in the set (the table lost track): adopt it.
            Err(e) if e.raw_os_error() == Some(libc::EEXIST) => {
                Self::ctl(epfd, libc::EPOLL_CTL_MOD, fd, interest)
            }
            other => other,
        }
    }

    #[inline]
    fn ctl(epfd: RawFd, op: i32, fd: RawFd, events: u32) -> io::Result<()> {
        let mut ev = libc::epoll_event { events, u64: fd as u64 };
        cvt(unsafe { libc::epoll_ctl(epfd, op, fd, &mut ev) }).map(drop)
    }

    /// Park an op on the fd's read or write side. Readiness is per-fd here,
    /// so there is exactly ONE parked slot per side -- a second park would
    /// overwrite the first, stranding its slab entry as permanently
    /// unreachable while still counted live. Callers that maintain a pool
    /// (accepts) must therefore treat WouldBlock as "the pool is full".
    fn park(&mut self, id: OpId, fd: RawFd, write_side: bool) -> io::Result<OpId> {
        let entry = self.fds.entry(fd);
        let slot = if write_side { &mut entry.write_op } else { &mut entry.read_op };
        if slot.is_some() {
            // Release the slab entry we were about to strand, and report a
            // would-block so the caller stops rather than silently leaking.
            self.slab.complete(id);
            self.release_with_payload(id);
            return Err(io::Error::from(io::ErrorKind::WouldBlock));
        }
        *slot = Some(id);
        if let Err(err) = self.sync_interest(fd, false) {
            // No operation was successfully posted. Undo the table slot
            // and recycle the slab entry; its caller may release the buffer
            // as soon as we return this error.
            if let Some(entry) = self.fds.get_mut(fd) {
                let slot = if write_side { &mut entry.write_op } else { &mut entry.read_op };
                *slot = None;
                if entry.interest() == 0 && !entry.registered {
                    self.fds.remove(fd);
                }
            }
            self.slab.complete(id);
            self.release_with_payload(id);
            return Err(err);
        }
        Ok(id)
    }

    /// A completed or cancelled sendto owns a copied payload. Do not
    /// leave it on a free slot until another operation reuses the slot.
    /// Called on datagram completion and the cold cancellation paths.
    fn release_with_payload(&mut self, id: OpId) {
        if let Some(slot) = self.slab.get_mut(id) {
            if matches!(&slot.data.pending, Pending::SendTo { .. }) {
                slot.data.pending = Pending::Accept;
            }
        }
        self.slab.release(id);
    }

    /// Attempt the syscall for a parked op. Returns Some(completion data)
    /// when it finished (success or error), None to stay parked.
    fn attempt(&mut self, id: OpId) -> Option<(u32, u32)> {
        let slot = self.slab.get_mut(id)?;
        let fd = slot.data.fd;
        match &mut slot.data.pending {
            Pending::Recv { buf, len } => loop {
                let rc = unsafe { libc::recv(fd, (*buf).cast(), *len as usize, 0) };
                if rc >= 0 {
                    break Some((rc as u32, 0));
                }
                match errno() {
                    libc::EINTR => continue,
                    libc::EAGAIN => break None,
                    e => break Some((0, e as u32)),
                }
            },
            Pending::Send { bufs, n, done } => {
                let mut iov: [libc::iovec; MAX_GATHER] = unsafe { zeroed() };
                let mut skip = *done as usize;
                let mut cnt = 0usize;
                for b in bufs.iter().take(*n as usize) {
                    let blen = b.len as usize;
                    if skip >= blen {
                        skip -= blen;
                        continue;
                    }
                    iov[cnt] = libc::iovec {
                        iov_base: unsafe { b.ptr.add(skip) as *mut libc::c_void },
                        iov_len: blen - skip,
                    };
                    skip = 0;
                    cnt += 1;
                }
                if cnt == 0 {
                    return Some((*done, 0));
                }
                // sendmsg(MSG_NOSIGNAL), not writev: a write to a socket the
                // peer has reset raises SIGPIPE, and only Python's own
                // startup ignores that signal. An embedder that initialized
                // without signal handling -- or an application that put
                // SIGPIPE back to SIG_DFL to behave under `| head` -- was
                // killed outright by a client disconnecting mid-response.
                //
                // One buffer -- most sends: a response, an echoed message --
                // goes through send(), the same call without the msghdr and
                // iovec the kernel otherwise copies in and validates first.
                let mut msg: libc::msghdr = unsafe { zeroed() };
                msg.msg_iov = iov.as_mut_ptr();
                msg.msg_iovlen = cnt as _;
                loop {
                    let rc = if cnt == 1 {
                        unsafe { libc::send(fd, iov[0].iov_base, iov[0].iov_len, libc::MSG_NOSIGNAL) }
                    } else {
                        unsafe { libc::sendmsg(fd, &msg, libc::MSG_NOSIGNAL) }
                    };
                    if rc >= 0 {
                        *done += rc as u32;
                        // Any progress completes the op, a short count
                        // included: the transport retires what the kernel
                        // took and posts the rest. Parked until the whole
                        // gather was written, the bytes the kernel had
                        // already accepted stayed counted as buffered --
                        // get_write_buffer_size() and the pause/resume marks
                        // with them -- so two peers that each write and then
                        // drain() before reading deadlocked where asyncio's
                        // loop does not.
                        break if *done > 0 { Some((*done, 0)) } else { None };
                    }
                    match errno() {
                        libc::EINTR => continue,
                        libc::EAGAIN => break None,
                        e => break Some((*done, e as u32)),
                    }
                }
            }
            Pending::Accept => loop {
                let rc = unsafe {
                    libc::accept4(
                        fd,
                        std::ptr::null_mut(),
                        std::ptr::null_mut(),
                        libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC,
                    )
                };
                if rc >= 0 {
                    slot.data.accepted = rc;
                    break Some((0, 0));
                }
                match errno() {
                    libc::EAGAIN => break None,
                    // The failed connection is gone; the next one in the
                    // backlog (if any) is still there to take.
                    e if accept_error_is_transient(e) => continue,
                    e => break Some((0, e as u32)),
                }
            },
            Pending::Connect => {
                let mut err: i32 = 0;
                let mut len = std::mem::size_of::<i32>() as libc::socklen_t;
                let rc = unsafe {
                    libc::getsockopt(
                        fd,
                        libc::SOL_SOCKET,
                        libc::SO_ERROR,
                        (&mut err as *mut i32).cast(),
                        &mut len,
                    )
                };
                if rc < 0 {
                    Some((0, errno() as u32))
                } else if err == 0 {
                    Some((0, 0))
                } else if err == libc::EINPROGRESS || err == libc::EALREADY {
                    None
                } else {
                    Some((0, err as u32))
                }
            }
            Pending::RecvFrom { buf, len, from, from_len } => loop {
                let mut sl: libc::socklen_t = from.len() as libc::socklen_t;
                let rc = unsafe {
                    libc::recvfrom(fd, (*buf).cast(), *len as usize, 0, from.as_mut_ptr().cast(), &mut sl)
                };
                if rc >= 0 {
                    *from_len = sl as u32;
                    break Some((rc as u32, 0));
                }
                match errno() {
                    libc::EINTR => continue,
                    libc::EAGAIN => break None,
                    e => break Some((0, e as u32)),
                }
            },
            Pending::SendTo { data, to, to_len } => {
                let (to_ptr, sl): (*const libc::sockaddr, libc::socklen_t) = if *to_len == 0 {
                    (std::ptr::null(), 0) // connected-mode send()
                } else {
                    (to.as_ptr().cast(), *to_len as libc::socklen_t)
                };
                loop {
                    // MSG_NOSIGNAL for the same reason as the stream path:
                    // a connected AF_UNIX datagram peer that went away is
                    // EPIPE, and must not be a SIGPIPE.
                    let rc = unsafe {
                        libc::sendto(fd, data.as_ptr().cast(), data.len(), libc::MSG_NOSIGNAL, to_ptr, sl)
                    };
                    if rc >= 0 {
                        break Some((rc as u32, 0));
                    }
                    match errno() {
                        libc::EINTR => continue,
                        libc::EAGAIN => break None,
                        e => break Some((0, e as u32)),
                    }
                }
            }
        }
    }

    /// Run the parked op for one side of a ready fd. Returns whether the
    /// event had a consumer (a parked op on that side), so `poll` can
    /// lazily disarm stale kernel interest only when nothing wanted it.
    fn drive_side(&mut self, fd: RawFd, write_side: bool, out: &mut Vec<Completion>) -> bool {
        let Some(entry) = self.fds.get_mut(fd) else { return false };
        let op_slot = if write_side { &mut entry.write_op } else { &mut entry.read_op };
        let Some(id) = *op_slot else { return false };
        // Buffer size of a recv op, read before `attempt` releases the slot
        // (feeds the drained-socket heuristic below); None for a recvfrom.
        let recv_len = self.slab.get(id).and_then(|s| match s.data.pending {
            Pending::Recv { len, .. } => Some(Some(len)),
            Pending::RecvFrom { .. } => Some(None),
            _ => None,
        });
        if let Some((bytes, os_error)) = self.attempt(id) {
            if let Some(entry) = self.fds.get_mut(fd) {
                let op_slot = if write_side { &mut entry.write_op } else { &mut entry.read_op };
                *op_slot = None;
                // A short read means the socket buffer is drained: the next
                // post_recv should park straight away instead of paying a
                // speculative recv that will EAGAIN (ADR-20). A datagram
                // (recvfrom) says nothing either way about the ones behind
                // it, so one received counts as a full read: the next post
                // probes, unless probes have been missing (ADR-35).
                if let Some(len) = recv_len {
                    let ok = os_error == 0;
                    entry.drained = ok && len.is_some_and(|len| bytes < len);
                    entry.filled = ok && len.is_none_or(|len| bytes >= len);
                }
            }
            // Lazy: leave the kernel mask armed — the transport re-posts
            // within this tick and the re-park then costs no epoll_ctl.
            let _ = self.sync_interest(fd, true);
            let kind = self.slab.get(id).map(|s| s.kind);
            self.slab.complete(id);
            match kind {
                // Slot lives until take_accept_socket / take_recv_from_addr.
                Some(OpKind::Accept | OpKind::RecvFrom) if os_error == 0 => {}
                Some(OpKind::SendTo) => self.release_with_payload(id),
                _ => self.slab.release(id),
            }
            out.push(Completion::Io { op: id, bytes, os_error });
        }
        true
    }
}

impl Drop for EpollBackend {
    fn drop(&mut self) {
        self.release_poller();
    }
}

impl IoBackend for EpollBackend {
    fn register_socket(&mut self, socket: RawSocket) -> io::Result<()> {
        // Registration is lazy (first parked op / watch); just enforce
        // non-blocking mode, which the completion emulation requires.
        let fd = socket as RawFd;
        // Re-register guard, two cases sharing one rule: (a) fd-number
        // reuse — a previous owner's lazily-kept entry outlived its close;
        // (b) same-socket re-register (connect → attach_stream) — the
        // connect op's lazily-kept EPOLLOUT is still armed in the kernel.
        // Reset both views: drop the entry AND best-effort-DEL the kernel
        // registration (ENOENT for case (a), success for case (b)) so the
        // next park's ADD starts from a clean slate.
        if let Some(entry) = self.fds.remove(fd) {
            if entry.registered {
                let mut ev: libc::epoll_event = unsafe { zeroed() };
                unsafe { libc::epoll_ctl(self.epfd, libc::EPOLL_CTL_DEL, fd, &mut ev) };
            }
        }
        let flags = cvt(unsafe { libc::fcntl(fd, libc::F_GETFL) })?;
        if flags & libc::O_NONBLOCK == 0 {
            // Accepted sockets are created SOCK_NONBLOCK and connects use a
            // non-blocking socket already: skip the second syscall then.
            cvt(unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) })?;
        }
        Ok(())
    }

    fn take_accept_socket(&mut self, op: OpId) -> io::Result<RawSocket> {
        let slot = self
            .slab
            .get_mut(op)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "accept op not live"))?;
        let fd = slot.data.accepted;
        slot.data.accepted = -1;
        self.slab.release(op);
        if fd < 0 {
            return Err(io::Error::new(io::ErrorKind::NotFound, "accept op has no socket"));
        }
        Ok(fd as RawSocket)
    }

    fn post_accept(&mut self, listener: RawSocket) -> io::Result<OpId> {
        let fd = listener as RawFd;
        // An accept is already parked on this listener: readiness is
        // per-fd, so a second one could only be refused by `park` -- after
        // paying an accept4 that, with an accept parked, the kernel has
        // just told us would block. Every accepted connection used to
        // spend exactly that wasted syscall refilling the pool.
        if self.fds.get(fd).is_some_and(|e| e.read_op.is_some()) {
            return Err(io::Error::from(io::ErrorKind::WouldBlock));
        }
        let id = self.slab.post(OpKind::Accept);
        {
            let s = self.slab.get_mut(id).unwrap();
            s.data = EpollOp { fd, pending: Pending::Accept, accepted: -1 };
        }
        match self.attempt(id) {
            Some((bytes, 0)) => {
                self.syscalls_saved_inline += 1;
                // complete_now handles accept-slot retention/teardown.
                self.complete_now_keeping_accept(id, bytes, 0);
                Ok(id)
            }
            Some((_, err)) => {
                // A synchronous failure is the POST failing (as it is on
                // IOCP), not an op that completed: report it as such. As a
                // completion, every op a pool refill posted failed the same
                // way in the same breath -- one listener at its descriptor
                // limit produced a whole pool's worth of errors per retry.
                self.slab.complete(id);
                self.slab.release(id);
                Err(io::Error::from_raw_os_error(err as i32))
            }
            None => self.park(id, fd, false),
        }
    }

    fn post_recv(&mut self, socket: RawSocket, buf: *mut u8, len: u32) -> io::Result<OpId> {
        let fd = socket as RawFd;
        // Drained socket (last recv came up short): the speculative inline
        // recv would EAGAIN — park directly. Level-triggered epoll covers
        // the race where data arrived in between: the next poll reports it
        // immediately (ADR-20). The same goes for a socket whose reads
        // fill the buffer exactly and leave nothing behind (`probe_misses`).
        if !self.fds.get_mut(fd).is_some_and(FdEntry::skip_probe) {
            let res = loop {
                let rc = unsafe { libc::recv(fd, buf.cast(), len as usize, 0) };
                if rc >= 0 {
                    break Some((rc as u32, 0u32));
                }
                match errno() {
                    libc::EINTR => continue,
                    libc::EAGAIN => break None,
                    e => break Some((0, e as u32)),
                }
            };
            if let Some((bytes, err)) = res {
                self.syscalls_saved_inline += 1;
                if err == 0 {
                    let entry = self.fds.entry(fd);
                    entry.drained = bytes < len;
                    entry.filled = bytes >= len;
                    entry.probe_misses = 0;
                }
                let id = self.next_inline_id();
                self.inline_completions.push(Completion::Io { op: id, bytes, os_error: err });
                return Ok(id);
            }
            if let Some(entry) = self.fds.get_mut(fd) {
                if entry.filled {
                    entry.probe_misses = entry.probe_misses.saturating_add(1);
                    self.recv_probe_misses += 1;
                }
            }
        }
        let (id, s) = self.slab.post_with(OpKind::Recv);
        s.data = EpollOp { fd, pending: Pending::Recv { buf, len }, accepted: -1 };
        self.park(id, fd, false)
    }

    fn post_send(&mut self, socket: RawSocket, bufs: &[IoSlice]) -> io::Result<OpId> {
        debug_assert!(!bufs.is_empty() && bufs.len() <= MAX_GATHER);
        let fd = socket as RawFd;
        let n = bufs.len().min(MAX_GATHER);
        // Try the send inline before allocating a slab slot or zeroing a
        // 256-byte gather array. One slice (99%+ of sends) goes straight to
        // send(MSG_NOSIGNAL); multi-slice gathers use an uninitialized stack
        // iovec array and sendmsg(MSG_NOSIGNAL).
        let res = if n == 1 {
            let b = bufs[0];
            if b.len == 0 {
                Some((0u32, 0u32))
            } else {
                loop {
                    let rc = unsafe { libc::send(fd, b.ptr.cast(), b.len as usize, libc::MSG_NOSIGNAL) };
                    if rc >= 0 {
                        break if rc > 0 { Some((rc as u32, 0)) } else { None };
                    }
                    match errno() {
                        libc::EINTR => continue,
                        libc::EAGAIN => break None,
                        e => break Some((0, e as u32)),
                    }
                }
            }
        } else {
            let mut iov: [std::mem::MaybeUninit<libc::iovec>; MAX_GATHER] =
                unsafe { std::mem::MaybeUninit::uninit().assume_init() };
            let mut cnt = 0usize;
            for b in &bufs[..n] {
                if b.len == 0 {
                    continue;
                }
                iov[cnt].write(libc::iovec { iov_base: b.ptr as *mut libc::c_void, iov_len: b.len as usize });
                cnt += 1;
            }
            if cnt == 0 {
                Some((0u32, 0u32))
            } else if cnt == 1 {
                let first = unsafe { iov[0].assume_init_ref() };
                loop {
                    let rc = unsafe { libc::send(fd, first.iov_base, first.iov_len, libc::MSG_NOSIGNAL) };
                    if rc >= 0 {
                        break if rc > 0 { Some((rc as u32, 0)) } else { None };
                    }
                    match errno() {
                        libc::EINTR => continue,
                        libc::EAGAIN => break None,
                        e => break Some((0, e as u32)),
                    }
                }
            } else {
                let mut msg: libc::msghdr = unsafe { zeroed() };
                msg.msg_iov = iov.as_mut_ptr().cast();
                msg.msg_iovlen = cnt as _;
                loop {
                    let rc = unsafe { libc::sendmsg(fd, &msg, libc::MSG_NOSIGNAL) };
                    if rc >= 0 {
                        break if rc > 0 { Some((rc as u32, 0)) } else { None };
                    }
                    match errno() {
                        libc::EINTR => continue,
                        libc::EAGAIN => break None,
                        e => break Some((0, e as u32)),
                    }
                }
            }
        };
        if let Some((bytes, err)) = res {
            self.syscalls_saved_inline += 1;
            let id = self.next_inline_id();
            self.inline_completions.push(Completion::Io { op: id, bytes, os_error: err });
            return Ok(id);
        }
        let (id, s) = self.slab.post_with(OpKind::Send);
        let mut arr: [IoSlice; MAX_GATHER] = [IoSlice { ptr: std::ptr::null(), len: 0 }; MAX_GATHER];
        arr[..n].copy_from_slice(&bufs[..n]);
        s.data = EpollOp { fd, pending: Pending::Send { bufs: arr, n: n as u8, done: 0 }, accepted: -1 };
        self.park(id, fd, true)
    }

    fn post_recv_from(&mut self, socket: RawSocket, buf: *mut u8, len: u32) -> io::Result<OpId> {
        let fd = socket as RawFd;
        let (id, s) = self.slab.post_with(OpKind::RecvFrom);
        s.data = EpollOp {
            fd,
            pending: Pending::RecvFrom { buf, len, from: [0; 128], from_len: 0 },
            accepted: -1,
        };
        // The adaptive probe of `post_recv` (ADR-35), with every datagram
        // received taken for a full read. The endpoint re-posts its receive
        // as soon as a datagram is in, and the inline recvfrom that always
        // followed came back EAGAIN whenever the traffic was one datagram
        // at a time: a failed syscall per datagram received (8,002
        // recvfrom, 4,002 of them failing, for 2,000 round trips of a UDP
        // ping-pong, where asyncio makes 4,000). After two misses in a row
        // the post parks instead, and level-triggered epoll reports the
        // socket at the next poll. Not "drained" after every datagram, as a
        // short stream read is: a burst queued behind it is then drained
        // by these probes -- which deliver without a kernel poll, inside
        // the reactor's poll-skip window as well -- where parking after
        // each one left it at a datagram per poll, a few thousand a second
        // on a busy loop.
        if self.fds.get_mut(fd).is_some_and(FdEntry::skip_probe) {
            return self.park(id, fd, false);
        }
        match self.attempt(id) {
            Some((bytes, err)) => {
                if err == 0 {
                    let entry = self.fds.entry(fd);
                    entry.drained = false;
                    entry.filled = true;
                    entry.probe_misses = 0;
                }
                self.slab.complete(id);
                if err != 0 {
                    self.slab.release(id);
                }
                self.inline_completions.push(Completion::Io { op: id, bytes, os_error: err });
                Ok(id)
            }
            None => {
                if let Some(entry) = self.fds.get_mut(fd) {
                    if entry.filled {
                        entry.probe_misses = entry.probe_misses.saturating_add(1);
                        self.recv_probe_misses += 1;
                    }
                }
                self.park(id, fd, false)
            }
        }
    }

    fn take_recv_from_addr(&mut self, op: OpId) -> Option<netsys::Addr> {
        let addr = self.slab.get(op).and_then(|s| match &s.data.pending {
            // Any family: a unix-datagram sender's path must not be
            // dropped just because it is not an Internet address.
            Pending::RecvFrom { from, from_len, .. } => {
                netsys::parse_any_sockaddr(&from[..*from_len as usize])
            }
            _ => None,
        });
        if self.slab.get(op).is_some() {
            self.slab.release(op);
        }
        addr
    }

    fn post_send_to(
        &mut self,
        socket: RawSocket,
        data: &[u8],
        addr: Option<&std::net::SocketAddr>,
    ) -> io::Result<OpId> {
        let fd = socket as RawFd;
        let sa = addr.map(|a| netsys::build_sockaddr(*a));
        let (to_ptr, to_len) = match &sa {
            Some(sa) => (sa.buf.as_ptr().cast::<libc::sockaddr>(), sa.len as libc::socklen_t),
            None => (std::ptr::null(), 0),
        };
        // Try sendto directly on the caller's slice before allocating a boxed
        // copy or touching the slab: almost all UDP sends complete inline.
        let res = loop {
            let rc = unsafe {
                libc::sendto(fd, data.as_ptr().cast(), data.len(), libc::MSG_NOSIGNAL, to_ptr, to_len)
            };
            if rc >= 0 {
                break Some((rc as u32, 0u32));
            }
            match errno() {
                libc::EINTR => continue,
                libc::EAGAIN => break None,
                e => break Some((0, e as u32)),
            }
        };
        if let Some((bytes, err)) = res {
            let id = self.next_inline_id();
            self.inline_completions.push(Completion::Io { op: id, bytes, os_error: err });
            return Ok(id);
        }
        let mut to = [0u8; 128];
        let mut to_len_u32 = 0u32;
        if let Some(sa) = sa {
            to[..sa.len].copy_from_slice(&sa.buf[..sa.len]);
            to_len_u32 = sa.len as u32;
        }
        let (id, s) = self.slab.post_with(OpKind::SendTo);
        s.data = EpollOp {
            fd,
            pending: Pending::SendTo { data: data.to_vec().into_boxed_slice(), to, to_len: to_len_u32 },
            accepted: -1,
        };
        self.park(id, fd, true)
    }

    fn post_connect(&mut self, socket: RawSocket, addr: &[u8]) -> io::Result<OpId> {
        let fd = socket as RawFd;
        let rc = unsafe { libc::connect(fd, addr.as_ptr().cast(), addr.len() as libc::socklen_t) };
        let id = self.slab.post(OpKind::Connect);
        {
            let s = self.slab.get_mut(id).unwrap();
            s.data = EpollOp { fd, pending: Pending::Connect, accepted: -1 };
        }
        if rc == 0 {
            self.syscalls_saved_inline += 1;
            self.slab.complete(id);
            self.slab.release(id);
            self.inline_completions.push(Completion::Io { op: id, bytes: 0, os_error: 0 });
            return Ok(id);
        }
        let e = errno();
        if e == libc::EINPROGRESS {
            return self.park(id, fd, true);
        }
        self.slab.complete(id);
        self.slab.release(id);
        self.inline_completions.push(Completion::Io { op: id, bytes: 0, os_error: e as u32 });
        Ok(id)
    }

    fn post_disconnect_reuse(&mut self, socket: RawSocket) -> io::Result<OpId> {
        // No DisconnectEx equivalent; sockets are simply closed. Signal
        // Unsupported so the transport layer takes the close path.
        let _ = socket;
        Err(io::Error::new(io::ErrorKind::Unsupported, "socket reuse is IOCP-only"))
    }

    fn cancel(&mut self, op: OpId) -> io::Result<()> {
        if !self.slab.mark_cancelled(op) {
            return Ok(());
        }
        // Unpark and deliver ECANCELED on the next poll (completion is
        // never dropped — parity with IOCP's CancelIoEx semantics).
        let (fd, write_side, is_accept, accepted) = {
            let slot = self.slab.get(op).expect("cancelled op is live");
            (
                slot.data.fd,
                matches!(slot.data.pending, Pending::Send { .. } | Pending::Connect | Pending::SendTo { .. }),
                matches!(slot.data.pending, Pending::Accept),
                slot.data.accepted,
            )
        };
        if let Some(entry) = self.fds.get_mut(fd) {
            let op_slot = if write_side { &mut entry.write_op } else { &mut entry.read_op };
            if *op_slot == Some(op) {
                *op_slot = None;
                let _ = self.sync_interest(fd, true);
            }
        }
        if is_accept && accepted >= 0 {
            unsafe { libc::close(accepted) };
        }
        self.slab.complete(op);
        self.release_with_payload(op);
        self.inline_completions.push(Completion::Io { op, bytes: 0, os_error: libc::ECANCELED as u32 });
        Ok(())
    }

    fn set_watch(&mut self, socket: RawSocket, readable: bool, writable: bool) -> io::Result<()> {
        // Watch numbers come from callers. Never truncate one to a
        // different fd, or grow the dense table for an invalid number.
        let fd = RawFd::try_from(socket).map_err(|_| io::Error::from_raw_os_error(libc::EBADF))?;
        if !self.fds.contains(fd) {
            if !readable && !writable {
                return Ok(());
            }
            let mut entry =
                FdEntry { present: true, watch_r: readable, watch_w: writable, ..Default::default() };
            entry.kernel = entry.interest();
            Self::add_interest(self.epfd, fd, entry.kernel)?;
            entry.registered = true;
            *self.fds.entry(fd) = entry;
            return Ok(());
        }
        let prev = {
            let entry = self.fds.entry(fd);
            let prev = (entry.watch_r, entry.watch_w);
            if (readable && prev.0) || (writable && prev.1) {
                // Re-adding a watch the table already holds: the fd may
                // have been closed and its number recycled without a
                // remove_* in between, leaving a kernel mask that matches
                // on paper for a registration that no longer exists. Force
                // the epoll_ctl (MOD, falling back to ADD) instead of
                // trusting it; replacing a watcher is rare, the syscall
                // cheap next to a callback that never fires.
                entry.kernel = 0;
            }
            entry.watch_r = readable;
            entry.watch_w = writable;
            prev
        };
        // Watches sync EAGERLY. Lazy removal would let an entry outlive
        // remove_reader() + close(); when the kernel recycles the fd
        // number, the next add_reader would see desired == stale kernel
        // mask and silently skip the epoll_ctl the new fd needs. The lazy
        // path is reserved for transport ops, whose teardown always
        // detaches (removing the entry) before close.
        let res = self.sync_interest(fd, false);
        if res.is_err() {
            // The caller keeps the existing watcher on registration failure.
            if let Some(entry) = self.fds.get_mut(fd) {
                entry.watch_r = prev.0;
                entry.watch_w = prev.1;
                if entry.interest() == 0 && !entry.registered {
                    self.fds.remove(fd);
                }
            }
        }
        res
    }

    fn detach_socket(&mut self, socket: RawSocket) {
        let fd = socket as RawFd;
        if let Some(entry) = self.fds.remove(fd) {
            if entry.registered {
                let mut ev: libc::epoll_event = unsafe { zeroed() };
                unsafe { libc::epoll_ctl(self.epfd, libc::EPOLL_CTL_DEL, fd, &mut ev) };
            }
            for id in [entry.read_op, entry.write_op].into_iter().flatten() {
                self.slab.mark_cancelled(id);
                self.slab.complete(id);
                self.release_with_payload(id);
                self.inline_completions.push(Completion::Io {
                    op: id,
                    bytes: 0,
                    os_error: libc::ECANCELED as u32,
                });
            }
        }
    }

    fn release_poller(&mut self) {
        if self.epfd >= 0 {
            unsafe { libc::close(self.epfd) };
            self.epfd = -1; // later epoll_ctl/epoll_wait fail with EBADF, never hit a recycled fd
        }
    }

    fn has_io_interest(&self) -> bool {
        // A staged completion or an op the kernel may still finish is
        // always interest. Registered fds count too -- except the
        // signal-wakeup pipe, which exists only to interrupt parked
        // polls (its bytes are drained by a Ready callback whenever a
        // real poll does run; an un-drained buffer merely keeps the fd
        // readable, which is exactly what a later park wants).
        if !self.inline_completions.is_empty() || self.slab.in_flight() > 0 {
            return true;
        }
        self.fds.interest_len() > 0
    }

    fn take_staged(&mut self, out: &mut Vec<Completion>) -> usize {
        // Inline successes and the ECANCELED completions `cancel` /
        // `detach_socket` stage: all already known, none needs epoll_wait.
        let n = self.inline_completions.len();
        if n > 0 {
            out.append(&mut self.inline_completions);
        }
        n
    }

    fn completes_inline(&self) -> bool {
        true
    }

    fn take_staged_op(&mut self, op: OpId) -> Option<Completion> {
        match self.inline_completions.last() {
            Some(Completion::Io { op: staged, .. }) if *staged == op => self.inline_completions.pop(),
            _ => None,
        }
    }

    fn set_wake_only(&mut self, fd: Option<RawSocket>) {
        self.fds.set_wake_fd(fd.map(|w| w as RawFd));
    }

    fn poll(&mut self, out: &mut Vec<Completion>, timeout: Option<Duration>) -> io::Result<usize> {
        let before = out.len();
        if !self.inline_completions.is_empty() {
            out.append(&mut self.inline_completions);
        }
        let timeout_ms: i32 = if out.len() > before {
            0
        } else {
            match timeout {
                Some(t) => crate::backend::wait_millis(t).min(i32::MAX as u128) as i32,
                None => 0,
            }
        };
        // Fast path: a zero-timeout poll with no fds registered and no
        // pending wakeup has nothing to discover — skip the epoll_wait
        // syscall entirely. This keeps pure-scheduling ticks (call_soon
        // chains, timer cascades) at userspace-only cost; the cross-thread
        // queue is drained by the reactor regardless, and `armed` covers
        // the eventfd (a Wakeup completion carries no payload).
        if timeout_ms == 0 && self.fds.is_empty() && !self.wake.armed.load(Ordering::Acquire) {
            return Ok(out.len() - before);
        }
        let n = loop {
            let rc = unsafe {
                libc::epoll_wait(self.epfd, self.events.as_mut_ptr(), self.events.len() as i32, timeout_ms)
            };
            if rc >= 0 {
                break rc as usize;
            }
            let e = errno();
            if e == libc::EINTR {
                if timeout_ms != 0 {
                    // Let the reactor re-evaluate timers/signals.
                    break 0;
                }
                continue;
            }
            return Err(io::Error::from_raw_os_error(e));
        };
        for i in 0..n {
            let ev = self.events[i];
            let fd = ev.u64 as RawFd;
            if fd == self.wake.eventfd.as_raw_fd() {
                let mut buf: u64 = 0;
                unsafe { libc::read(self.wake.eventfd.as_raw_fd(), (&mut buf as *mut u64).cast(), 8) };
                self.wake.armed.store(false, Ordering::Release);
                out.push(Completion::Wakeup);
                continue;
            }
            let flags = ev.events;
            let read_ready =
                flags & (libc::EPOLLIN as u32 | libc::EPOLLHUP as u32 | libc::EPOLLERR as u32) != 0;
            let write_ready =
                flags & (libc::EPOLLOUT as u32 | libc::EPOLLHUP as u32 | libc::EPOLLERR as u32) != 0;
            let mut read_used = false;
            let mut write_used = false;
            if read_ready {
                read_used = self.drive_side(fd, false, out);
            }
            if write_ready {
                write_used = self.drive_side(fd, true, out);
            }
            // Watches: emit readiness for whatever remains watched.
            if let Some(entry) = self.fds.get(fd) {
                let wr = entry.watch_r && read_ready;
                let ww = entry.watch_w && write_ready;
                if wr || ww {
                    out.push(Completion::Ready { socket: fd as RawSocket, readable: wr, writable: ww });
                    read_used |= wr;
                    write_used |= ww;
                }
            }
            // A side fired with no consumer: its kernel bit is stale (op
            // completed and was never re-posted, or a watch was removed).
            // Pay the epoll_ctl NOW to quiet it — this is the only place
            // lazily-kept interest is torn down, so level-triggered epoll
            // can never storm.
            if (read_ready && !read_used) || (write_ready && !write_used) {
                let _ = self.sync_interest(fd, false);
            }
        }
        Ok(out.len() - before)
    }

    fn wakeup_handle(&self) -> Arc<dyn Wakeup> {
        Arc::new(EpollWakeup { shared: self.wake.clone() })
    }

    fn name(&self) -> &'static str {
        "epoll-dev"
    }
}

impl EpollBackend {
    /// Inline accept success: keep the slot (holds the accepted fd) until
    /// `take_accept_socket`, mirroring the IOCP accept lifecycle.
    fn complete_now_keeping_accept(&mut self, id: OpId, bytes: u32, os_error: u32) {
        self.slab.complete(id);
        if os_error != 0 {
            if let Some(slot) = self.slab.get(id) {
                let afd = slot.data.accepted;
                if afd >= 0 {
                    unsafe { libc::close(afd) };
                }
            }
            self.slab.release(id);
        }
        self.inline_completions.push(Completion::Io { op: id, bytes, os_error });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::os::fd::{AsRawFd, IntoRawFd};

    fn drain(b: &mut EpollBackend, timeout: Duration) -> Vec<Completion> {
        let mut out = Vec::with_capacity(64);
        b.poll(&mut out, Some(timeout)).unwrap();
        out
    }

    #[test]
    fn wakeup_interrupts_and_coalesces() {
        let mut b = EpollBackend::new().unwrap();
        let wake = b.wakeup_handle();
        wake.wake();
        wake.wake();
        let out = drain(&mut b, Duration::from_secs(1));
        assert_eq!(out, vec![Completion::Wakeup]);
        assert!(drain(&mut b, Duration::ZERO).is_empty());
    }

    #[test]
    fn wake_descriptor_lives_with_shared_waker() {
        let b = EpollBackend::new().unwrap();
        let wake = b.wake.clone();
        drop(b);
        // The last shared owner, not the backend, closes the descriptor.
        assert!(unsafe { libc::fcntl(wake.eventfd.as_raw_fd(), libc::F_GETFD) } >= 0);
    }

    #[test]
    fn accept_recv_send_roundtrip() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let lfd = listener.into_raw_fd();

        let mut b = EpollBackend::new().unwrap();
        b.register_socket(lfd as RawSocket).unwrap();
        let accept_op = b.post_accept(lfd as RawSocket).unwrap();

        let mut client = TcpStream::connect(addr).unwrap();
        let out = drain(&mut b, Duration::from_secs(2));
        let accepted = match out.as_slice() {
            [Completion::Io { op, os_error: 0, .. }] => {
                assert_eq!(*op, accept_op);
                b.take_accept_socket(*op).unwrap()
            }
            other => panic!("unexpected completions: {other:?}"),
        };
        b.register_socket(accepted).unwrap();

        // Parked recv completes when the client writes.
        let mut buf = [0u8; 64];
        let recv_op = b.post_recv(accepted, buf.as_mut_ptr(), buf.len() as u32).unwrap();
        assert!(drain(&mut b, Duration::from_millis(50)).is_empty(), "recv must park");
        client.write_all(b"ping").unwrap();
        let out = drain(&mut b, Duration::from_secs(2));
        assert_eq!(out, vec![Completion::Io { op: recv_op, bytes: 4, os_error: 0 }]);
        assert_eq!(&buf[..4], b"ping");

        // Gather send: two slices arrive concatenated (inline fast path).
        let (a, z) = (b"he".to_vec(), b"llo".to_vec());
        let slices = [IoSlice { ptr: a.as_ptr(), len: 2 }, IoSlice { ptr: z.as_ptr(), len: 3 }];
        b.post_send(accepted, &slices).unwrap();
        let out = drain(&mut b, Duration::from_secs(1));
        assert!(matches!(out.as_slice(), [Completion::Io { bytes: 5, os_error: 0, .. }]));
        let mut got = [0u8; 5];
        client.read_exact(&mut got).unwrap();
        assert_eq!(&got, b"hello");
        unsafe { libc::close(accepted as RawFd) };
    }

    #[test]
    fn steady_state_pingpong_keeps_lazy_interest_correct() {
        // The ADR-20 fast path: after a parked recv completes, the next
        // post_recv parks without a speculative syscall (drained flag) and
        // without touching epoll_ctl (kernel mask stays armed) — and data
        // must still be delivered reliably across many messages.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let lfd = listener.into_raw_fd();
        let mut b = EpollBackend::new().unwrap();
        b.register_socket(lfd as RawSocket).unwrap();
        b.post_accept(lfd as RawSocket).unwrap();
        let mut client = TcpStream::connect(addr).unwrap();
        let out = drain(&mut b, Duration::from_secs(2));
        let accepted = match out.as_slice() {
            [Completion::Io { op, os_error: 0, .. }] => b.take_accept_socket(*op).unwrap(),
            other => panic!("{other:?}"),
        };
        b.register_socket(accepted).unwrap();

        let mut buf = [0u8; 64 * 1024];
        let inline_before = b.syscalls_saved_inline;
        for i in 0..50u8 {
            let op = b.post_recv(accepted, buf.as_mut_ptr(), buf.len() as u32).unwrap();
            client.write_all(&[i; 8]).unwrap();
            let out = drain(&mut b, Duration::from_secs(2));
            assert_eq!(out, vec![Completion::Io { op, bytes: 8, os_error: 0 }]);
            assert_eq!(&buf[..8], &[i; 8]);
        }
        // After the first short read the drained flag suppresses every
        // speculative inline recv: at most the very first post attempts.
        assert!(
            b.syscalls_saved_inline - inline_before <= 1,
            "speculative recvs not suppressed: {}",
            b.syscalls_saved_inline - inline_before
        );
        unsafe { libc::close(accepted as RawFd) };
    }

    #[test]
    fn full_buffer_read_keeps_inline_attempt() {
        // Streaming pattern: a read that FILLS the buffer clears the
        // drained flag, so the next post_recv drains the socket inline.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let lfd = listener.into_raw_fd();
        let mut b = EpollBackend::new().unwrap();
        b.register_socket(lfd as RawSocket).unwrap();
        b.post_accept(lfd as RawSocket).unwrap();
        let mut client = TcpStream::connect(addr).unwrap();
        let out = drain(&mut b, Duration::from_secs(2));
        let accepted = match out.as_slice() {
            [Completion::Io { op, os_error: 0, .. }] => b.take_accept_socket(*op).unwrap(),
            other => panic!("{other:?}"),
        };
        b.register_socket(accepted).unwrap();

        let mut buf = [0u8; 4];
        // Park, then send 10 bytes: first completion fills the 4-byte
        // buffer (bytes == len -> NOT drained).
        let op = b.post_recv(accepted, buf.as_mut_ptr(), 4).unwrap();
        client.write_all(&[7u8; 10]).unwrap();
        let out = drain(&mut b, Duration::from_secs(2));
        assert_eq!(out, vec![Completion::Io { op, bytes: 4, os_error: 0 }]);
        // Next post must complete INLINE (drained flag clear, data queued).
        let before = b.syscalls_saved_inline;
        let op2 = b.post_recv(accepted, buf.as_mut_ptr(), 4).unwrap();
        assert_eq!(b.syscalls_saved_inline, before + 1, "inline attempt suppressed wrongly");
        let out = drain(&mut b, Duration::ZERO);
        assert_eq!(out, vec![Completion::Io { op: op2, bytes: 4, os_error: 0 }]);
        unsafe { libc::close(accepted as RawFd) };
    }

    /// A backend with one accepted connection: (backend, its socket, the
    /// client end).
    fn connected() -> (EpollBackend, RawSocket, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let lfd = listener.into_raw_fd();
        let mut b = EpollBackend::new().unwrap();
        b.register_socket(lfd as RawSocket).unwrap();
        b.post_accept(lfd as RawSocket).unwrap();
        let client = TcpStream::connect(addr).unwrap();
        let out = drain(&mut b, Duration::from_secs(2));
        let accepted = match out.as_slice() {
            [Completion::Io { op, os_error: 0, .. }] => b.take_accept_socket(*op).unwrap(),
            other => panic!("{other:?}"),
        };
        b.register_socket(accepted).unwrap();
        b.detach_socket(lfd as RawSocket);
        unsafe { libc::close(lfd) };
        (b, accepted, client)
    }

    /// One message of exactly the buffer's size per round trip, `n` times.
    fn exact_fit_round_trips(b: &mut EpollBackend, s: RawSocket, client: &mut TcpStream, n: u8) {
        let mut buf = [0u8; 8];
        for i in 0..n {
            let op = b.post_recv(s, buf.as_mut_ptr(), 8).unwrap();
            client.write_all(&[i; 8]).unwrap();
            let out = drain(b, Duration::from_secs(2));
            assert_eq!(out, vec![Completion::Io { op, bytes: 8, os_error: 0 }]);
            assert_eq!(buf, [i; 8]);
        }
    }

    #[test]
    fn exact_fit_reads_stop_probing() {
        // Messages that fill the buffer exactly, one in flight at a time:
        // every read is "full", and every probe after one finds nothing.
        // It was made anyway, a wasted recv per message.
        let (mut b, s, mut client) = connected();
        exact_fit_round_trips(&mut b, s, &mut client, 100);
        let most = PROBE_MISS_LIMIT as u64 + 100 / PROBE_EVERY as u64 + 1;
        assert!(b.recv_probe_misses <= most, "{} of 100 probes made and missed", b.recv_probe_misses);
        assert_eq!(b.syscalls_saved_inline, 0, "nothing was ever waiting");
        unsafe { libc::close(s as RawFd) };
    }

    #[test]
    fn a_skipped_probe_loses_nothing() {
        // With probes being skipped, data that IS waiting behind a full
        // read is reported by the next poll (level-triggered), not lost.
        let (mut b, s, mut client) = connected();
        exact_fit_round_trips(&mut b, s, &mut client, 8);
        assert!(b.fds.get(s as RawFd).unwrap().probe_misses >= PROBE_MISS_LIMIT);
        let mut buf = [0u8; 8];
        let op = b.post_recv(s, buf.as_mut_ptr(), 8).unwrap();
        client.write_all(&[1u8; 8]).unwrap();
        client.write_all(&[2u8; 8]).unwrap();
        let mut seen = Vec::new();
        let mut op = Some(op);
        while seen.len() < 16 {
            for c in drain(&mut b, Duration::from_secs(2)) {
                match c {
                    Completion::Io { op: done, bytes, os_error: 0 } => {
                        assert_eq!(Some(done), op.take());
                        seen.extend_from_slice(&buf[..bytes as usize]);
                    }
                    other => panic!("{other:?}"),
                }
            }
            if op.is_none() && seen.len() < 16 {
                // Parks without a probe (or probes and completes inline:
                // either way the bytes arrive through a poll).
                op = Some(b.post_recv(s, buf.as_mut_ptr(), 8).unwrap());
            }
        }
        assert_eq!(seen, [[1u8; 8], [2u8; 8]].concat());
        unsafe { libc::close(s as RawFd) };
    }

    #[test]
    fn a_probe_that_hits_resumes_probing() {
        // The traffic turns into a stream: the periodic probe finds data,
        // and from then on every full read is followed by an inline one.
        let (mut b, s, mut client) = connected();
        exact_fit_round_trips(&mut b, s, &mut client, 8);
        let chunks = 4 * PROBE_EVERY as usize;
        client.write_all(&vec![9u8; 8 * chunks]).unwrap();
        let mut buf = [0u8; 8];
        let mut got = 0;
        let mut op = b.post_recv(s, buf.as_mut_ptr(), 8).unwrap();
        while got < chunks {
            for c in drain(&mut b, Duration::from_secs(2)) {
                assert_eq!(c, Completion::Io { op, bytes: 8, os_error: 0 });
                got += 1;
                if got < chunks {
                    op = b.post_recv(s, buf.as_mut_ptr(), 8).unwrap();
                }
            }
        }
        // At most the first PROBE_EVERY reads went without a probe; the
        // rest completed inline, one after another.
        let inline = b.syscalls_saved_inline as usize;
        assert!(inline >= chunks - PROBE_EVERY as usize - 1, "{inline} of {chunks} reads completed inline");
        assert_eq!(b.fds.get(s as RawFd).unwrap().probe_misses, 0);
        unsafe { libc::close(s as RawFd) };
    }

    #[test]
    fn take_staged_op_takes_only_the_op_just_staged() {
        let (mut b, s, mut client) = connected();
        let data = b"hello".to_vec();
        let send = b.post_send(s, &[IoSlice { ptr: data.as_ptr(), len: 5 }]).unwrap();
        // The send completed inside post_send: its completion is staged,
        // and is the latest one.
        let other = OpId { index: send.index + 1, generation: send.generation };
        assert_eq!(b.take_staged_op(other), None);
        assert_eq!(b.take_staged_op(send), Some(Completion::Io { op: send, bytes: 5, os_error: 0 }));
        assert_eq!(b.take_staged_op(send), None, "taken once");
        assert!(drain(&mut b, Duration::ZERO).is_empty(), "and not delivered again by a poll");
        let mut got = [0u8; 5];
        client.read_exact(&mut got).unwrap();
        assert_eq!(&got, b"hello");
        unsafe { libc::close(s as RawFd) };
    }

    #[test]
    fn recv_reports_peer_close_as_zero_bytes() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let lfd = listener.into_raw_fd();
        let mut b = EpollBackend::new().unwrap();
        b.register_socket(lfd as RawSocket).unwrap();
        b.post_accept(lfd as RawSocket).unwrap();
        let client = TcpStream::connect(addr).unwrap();
        let out = drain(&mut b, Duration::from_secs(2));
        let accepted = match out.as_slice() {
            [Completion::Io { op, os_error: 0, .. }] => b.take_accept_socket(*op).unwrap(),
            other => panic!("{other:?}"),
        };
        b.register_socket(accepted).unwrap();
        let mut buf = [0u8; 16];
        let op = b.post_recv(accepted, buf.as_mut_ptr(), 16).unwrap();
        drop(client); // orderly shutdown
        let out = drain(&mut b, Duration::from_secs(2));
        assert_eq!(out, vec![Completion::Io { op, bytes: 0, os_error: 0 }]);
        unsafe { libc::close(accepted as RawFd) };
    }

    #[test]
    fn cancel_delivers_ecanceled() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let lfd = listener.into_raw_fd();
        let mut b = EpollBackend::new().unwrap();
        b.register_socket(lfd as RawSocket).unwrap();
        let op = b.post_accept(lfd as RawSocket).unwrap();
        b.cancel(op).unwrap();
        b.cancel(op).unwrap(); // idempotent
        let out = drain(&mut b, Duration::from_millis(50));
        assert_eq!(out, vec![Completion::Io { op, bytes: 0, os_error: libc::ECANCELED as u32 }]);
    }

    #[test]
    fn connect_completes() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let mut b = EpollBackend::new().unwrap();
        let fd =
            cvt(unsafe { libc::socket(libc::AF_INET, libc::SOCK_STREAM | libc::SOCK_NONBLOCK, 0) }).unwrap();
        b.register_socket(fd as RawSocket).unwrap();
        let sockaddr = match addr {
            std::net::SocketAddr::V4(v4) => {
                let mut sa: libc::sockaddr_in = unsafe { zeroed() };
                sa.sin_family = libc::AF_INET as u16;
                sa.sin_port = v4.port().to_be();
                sa.sin_addr.s_addr = u32::from_ne_bytes(v4.ip().octets());
                sa
            }
            _ => unreachable!(),
        };
        let bytes = unsafe {
            std::slice::from_raw_parts(
                (&sockaddr as *const libc::sockaddr_in).cast::<u8>(),
                std::mem::size_of::<libc::sockaddr_in>(),
            )
        };
        let op = b.post_connect(fd as RawSocket, bytes).unwrap();
        let out = drain(&mut b, Duration::from_secs(2));
        assert_eq!(out, vec![Completion::Io { op, bytes: 0, os_error: 0 }]);
        let _server_side = listener.accept().unwrap();
        unsafe { libc::close(fd) };
    }

    #[test]
    fn refused_watch_does_not_allocate_an_fd_slot() {
        let mut b = EpollBackend::new().unwrap();
        // epoll will never accept a watch on the poller itself.
        assert!(b.set_watch(b.epfd as RawSocket, true, false).is_err());
        let err = b.set_watch(RawSocket::MAX, false, true).unwrap_err();
        assert_eq!(err.raw_os_error(), Some(libc::EBADF));
        assert!(b.fds.slots.is_empty());
    }

    #[test]
    fn watch_emits_level_triggered_readiness() {
        let (a, z) = std::os::unix::net::UnixStream::pair().unwrap();
        a.set_nonblocking(true).unwrap();
        let afd = a.as_raw_fd();
        let mut b = EpollBackend::new().unwrap();
        b.set_watch(afd as RawSocket, true, false).unwrap();
        assert!(drain(&mut b, Duration::from_millis(30)).is_empty());
        (&z).write_all(b"x").unwrap();
        let out = drain(&mut b, Duration::from_secs(1));
        assert_eq!(
            out,
            vec![Completion::Ready { socket: afd as RawSocket, readable: true, writable: false }]
        );
        // Level-triggered: still ready next poll.
        let out = drain(&mut b, Duration::from_millis(100));
        assert_eq!(out.len(), 1);
        // Unwatch stops delivery.
        b.set_watch(afd as RawSocket, false, false).unwrap();
        assert!(drain(&mut b, Duration::from_millis(30)).is_empty());
        drop((a, z));
    }

    #[test]
    fn detach_cancels_parked_ops() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let lfd = listener.into_raw_fd();
        let mut b = EpollBackend::new().unwrap();
        b.register_socket(lfd as RawSocket).unwrap();
        let op = b.post_accept(lfd as RawSocket).unwrap();
        b.detach_socket(lfd as RawSocket);
        let out = drain(&mut b, Duration::from_millis(30));
        assert_eq!(out, vec![Completion::Io { op, bytes: 0, os_error: libc::ECANCELED as u32 }]);
        unsafe { libc::close(lfd) };
    }

    #[test]
    fn send_completes_with_whatever_the_kernel_took() {
        // A send the socket buffer only partly takes completes with the
        // short count -- inline at post time, and from EPOLLOUT once parked
        // -- instead of waiting until every byte is written: the transport
        // retires the accepted bytes, and its write-buffer size and
        // pause/resume marks are computed from what is left.
        use std::os::unix::net::UnixStream;
        let data = vec![7u8; 4 << 20];
        let (ours, mut peer) = UnixStream::pair().unwrap();
        ours.set_nonblocking(true).unwrap();
        peer.set_nonblocking(true).unwrap();
        let fd = ours.as_raw_fd();
        let mut b = EpollBackend::new().unwrap();
        b.register_socket(fd as RawSocket).unwrap();

        let all = [IoSlice { ptr: data.as_ptr(), len: data.len() as u32 }];
        let op = b.post_send(fd as RawSocket, &all).unwrap();
        let first = match drain(&mut b, Duration::ZERO).as_slice() {
            [Completion::Io { op: o, bytes, os_error: 0 }] if *o == op => *bytes,
            other => panic!("a partly accepted send did not complete: {other:?}"),
        };
        assert!(first > 0 && (first as usize) < data.len(), "{first}");

        // The rest finds the buffer full and parks.
        let rest = [IoSlice { ptr: data[first as usize..].as_ptr(), len: data.len() as u32 - first }];
        let op = b.post_send(fd as RawSocket, &rest).unwrap();
        assert!(drain(&mut b, Duration::from_millis(20)).is_empty(), "a send to a full buffer must park");
        // The peer reads everything sent so far; EPOLLOUT then completes the
        // parked send with what fits, not with the whole remainder.
        let mut sink = vec![0u8; 1 << 20];
        let mut taken = 0usize;
        while let Ok(k) = peer.read(&mut sink) {
            if k == 0 {
                break;
            }
            taken += k;
        }
        assert_eq!(taken, first as usize);
        let second = match drain(&mut b, Duration::from_secs(2)).as_slice() {
            [Completion::Io { op: o, bytes, os_error: 0 }] if *o == op => *bytes,
            other => panic!("a parked send did not complete on progress: {other:?}"),
        };
        assert!(second > 0 && second < rest[0].len, "{second}");
        b.detach_socket(fd as RawSocket);
    }

    /// A UDP socket registered with a fresh backend, and a peer connected
    /// to it.
    fn udp_pair() -> (EpollBackend, RawSocket, std::net::UdpSocket) {
        let s = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        s.set_nonblocking(true).unwrap();
        let peer = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        peer.connect(s.local_addr().unwrap()).unwrap();
        let mut b = EpollBackend::new().unwrap();
        let fd = s.into_raw_fd() as RawSocket;
        b.register_socket(fd).unwrap();
        (b, fd, peer)
    }

    /// One datagram in flight at a time, as a ping-pong has it: posted,
    /// then sent, then reaped.
    fn datagram_round_trips(b: &mut EpollBackend, s: RawSocket, peer: &std::net::UdpSocket, n: u8) {
        let mut buf = [0u8; 2048];
        for i in 0..n {
            let op = b.post_recv_from(s, buf.as_mut_ptr(), buf.len() as u32).unwrap();
            peer.send(&[i; 32]).unwrap();
            let out = drain(b, Duration::from_secs(2));
            assert_eq!(out, vec![Completion::Io { op, bytes: 32, os_error: 0 }]);
            assert_eq!(buf[..32], [i; 32]);
            assert!(b.take_recv_from_addr(op).is_some());
        }
    }

    #[test]
    fn datagram_receives_stop_probing_when_nothing_follows() {
        // Every datagram received was followed by an inline recvfrom that
        // came back EAGAIN: a failed syscall per datagram of a ping-pong.
        let (mut b, s, peer) = udp_pair();
        datagram_round_trips(&mut b, s, &peer, 100);
        assert!(b.fds.get(s as RawFd).unwrap().probe_misses >= PROBE_MISS_LIMIT, "the probe never adapted");
        let most = PROBE_MISS_LIMIT as u64 + 100 / PROBE_EVERY as u64 + 1;
        assert!(b.recv_probe_misses <= most, "{} of 100 probes made and missed", b.recv_probe_misses);
        b.detach_socket(s);
        unsafe { libc::close(s as RawFd) };
    }

    #[test]
    fn a_skipped_datagram_probe_loses_nothing() {
        let (mut b, s, peer) = udp_pair();
        datagram_round_trips(&mut b, s, &peer, 8);
        // Waiting before the post, which then parks without looking: the
        // next poll reports the socket all the same.
        peer.send(b"one").unwrap();
        peer.send(b"two").unwrap();
        let mut buf = [0u8; 2048];
        let mut seen: Vec<Vec<u8>> = Vec::new();
        while seen.len() < 2 {
            let op = b.post_recv_from(s, buf.as_mut_ptr(), buf.len() as u32).unwrap();
            match drain(&mut b, Duration::from_secs(2)).as_slice() {
                [Completion::Io { op: done, bytes, os_error: 0 }] if *done == op => {
                    seen.push(buf[..*bytes as usize].to_vec());
                }
                other => panic!("{other:?}"),
            }
            b.take_recv_from_addr(op);
        }
        assert_eq!(seen, [b"one".to_vec(), b"two".to_vec()]);
        b.detach_socket(s);
        unsafe { libc::close(s as RawFd) };
    }

    #[test]
    fn a_burst_of_datagrams_is_read_without_a_poll_apiece() {
        // Datagrams queued behind the one just read are taken by the
        // re-post's own recvfrom -- staged, with no epoll_wait each -- so a
        // burst drains as fast as the endpoint re-posts.
        let (mut b, s, peer) = udp_pair();
        let n = 4 * PROBE_EVERY as usize;
        for i in 0..n {
            peer.send(&(i as u32).to_be_bytes()).unwrap();
        }
        let mut buf = [0u8; 2048];
        let mut op = b.post_recv_from(s, buf.as_mut_ptr(), buf.len() as u32).unwrap();
        let mut got = Vec::new();
        let mut inline = 0;
        while got.len() < n {
            let out = match b.take_staged_op(op) {
                Some(done) => {
                    inline += 1;
                    vec![done]
                }
                None => drain(&mut b, Duration::from_secs(2)),
            };
            for c in out {
                assert!(
                    matches!(c, Completion::Io { op: done, bytes: 4, os_error: 0 } if done == op),
                    "{c:?}"
                );
                got.push(u32::from_be_bytes(buf[..4].try_into().unwrap()));
                b.take_recv_from_addr(op);
                if got.len() < n {
                    op = b.post_recv_from(s, buf.as_mut_ptr(), buf.len() as u32).unwrap();
                }
            }
        }
        assert_eq!(got, (0..n as u32).collect::<Vec<_>>());
        assert!(inline >= n - 1, "{inline} of {n} datagrams read inline");
        b.detach_socket(s);
        unsafe { libc::close(s as RawFd) };
    }
}
