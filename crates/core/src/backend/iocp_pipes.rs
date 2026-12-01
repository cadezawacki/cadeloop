//! Readiness watches on pipes (R-057 for pipes, ADR-52).
//!
//! Windows has no readiness API for pipes: `select`, `WSAPoll` and the
//! `IOCTL_AFD_POLL` the socket watches use all stop at sockets. What a pipe
//! does offer is the zero-byte read: it waits until the pipe has data or its
//! writer is gone, and consumes nothing (libuv reads pipes this way). Each
//! watch keeps one such read outstanding, one of two ways:
//!
//! * A handle opened with FILE_FLAG_OVERLAPPED ([`PacketWaiter`]): an
//!   overlapped zero-byte read whose event a wait completion packet ties to
//!   the loop's port. Its completion is an ordinary dequeue; no thread.
//! * Everything else -- `os.pipe()`, `subprocess` pipes, a redirected stdin,
//!   and any pipe set PIPE_NOWAIT ([`ThreadWaiter`]): a worker thread makes
//!   the read (a synchronous handle blocks the calling thread whatever is
//!   asked) and posts a packet when it returns. A PIPE_NOWAIT pipe cannot
//!   wait at all, so its worker polls it, backing off to 16 ms.
//!
//! The watched handle is never associated with the port, for the reason the
//! socket watches avoid it (ADR-30): association is permanent, and every
//! overlapped operation the owner later issues on the handle would then post
//! its completion to a port that cannot interpret it. Every read here carries
//! an event with its low bit set, which keeps it off any port the handle may
//! already belong to.
//!
//! Each watch reads through a duplicate of the handle it was given, which it
//! owns. On a synchronous handle that is what keeps `os.close()` from
//! hanging: closing the last handle to a file object waits for any read in
//! progress on it, and the worker's read lasts until the pipe has data. With
//! the duplicate the caller's close is never the last.

use std::ffi::c_void;
use std::io;
use std::mem::{size_of, zeroed};
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::ptr::{null, null_mut};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use windows_sys::Wdk::Storage::FileSystem::{
    FileModeInformation, NtQueryInformationFile, FILE_MODE_INFORMATION,
};
use windows_sys::Win32::Foundation::{
    DuplicateHandle, GetLastError, DUPLICATE_SAME_ACCESS, ERROR_IO_PENDING, HANDLE, WAIT_OBJECT_0,
};
use windows_sys::Win32::Networking::WinSock::{getsockopt, SOCKET, SOL_SOCKET, SO_TYPE};
use windows_sys::Win32::Storage::FileSystem::{
    GetFileType, ReadFile, FILE_TYPE_CHAR, FILE_TYPE_DISK, FILE_TYPE_PIPE,
};
use windows_sys::Win32::System::Threading::{
    CreateEventW, CreateWaitableTimerExW, GetCurrentProcess, ResetEvent, SetEvent, SetWaitableTimer,
    WaitForMultipleObjects, WaitForSingleObject, CREATE_WAITABLE_TIMER_HIGH_RESOLUTION, INFINITE,
    TIMER_ALL_ACCESS,
};
use windows_sys::Win32::System::IO::{
    CancelIoEx, CancelSynchronousIo, PostQueuedCompletionStatus, IO_STATUS_BLOCK, OVERLAPPED,
};

use super::iocp::{wait_packet_fns, PortHandle, WaitPacketFns, KEY_PIPE};
use super::iocp_util::{
    is_synchronous_mode, next_pipe_poll_ms, overlapped_status, pipe_probe_from_status, pipe_probe_from_win32,
    PipeProbe, STATUS_PENDING,
};

/// The error a watch on something that is not a pipe reports: what the
/// socket path said first, so a bad descriptor reads as it always has.
fn not_a_socket() -> io::Error {
    io::Error::from_raw_os_error(10038) // WSAENOTSOCK
}

/// What a KEY_PIPE packet's byte count says: the watch is readable, or its
/// worker has stopped waiting for good (a read that can never succeed, or
/// a worker that could not go on) and the watch must be reported and ended.
pub(crate) const PIPE_READY: u32 = 0;
pub(crate) const PIPE_FAILED: u32 = 1;

type CompareObjectHandlesFn = unsafe extern "system" fn(HANDLE, HANDLE) -> i32;

/// Do two handles name the same kernel object? None where Windows cannot
/// say (CompareObjectHandles arrived in Windows 10 1607; resolved at run
/// time). It reads the handle table only, so unlike every query that goes
/// to the file object it never waits behind a read in progress on a
/// synchronous pipe.
pub(crate) fn same_object(a: HANDLE, b: HANDLE) -> Option<bool> {
    use std::sync::OnceLock;
    use windows_sys::Win32::System::LibraryLoader::{GetModuleHandleW, GetProcAddress};
    static F: OnceLock<Option<CompareObjectHandlesFn>> = OnceLock::new();
    let f = (*F.get_or_init(|| unsafe {
        let name: Vec<u16> = "kernelbase.dll\0".encode_utf16().collect();
        let module = GetModuleHandleW(name.as_ptr());
        if module.is_null() {
            return None;
        }
        let f = GetProcAddress(module, c"CompareObjectHandles".as_ptr().cast())?;
        Some(std::mem::transmute::<unsafe extern "system" fn() -> isize, CompareObjectHandlesFn>(f))
    }))?;
    Some(unsafe { f(a, b) } != 0)
}

/// Is `handle` a socket after all? GetFileType calls sockets pipes, and a
/// zero-byte read of one is a zero-byte recv: it would consume a datagram.
fn is_socket(handle: HANDLE) -> bool {
    let mut ty: i32 = 0;
    let mut len = size_of::<i32>() as i32;
    let rc =
        unsafe { getsockopt(handle as SOCKET, SOL_SOCKET, SO_TYPE, (&mut ty as *mut i32).cast(), &mut len) };
    rc == 0
}

/// Can `handle` be watched for readability? Pipes can. A console and a
/// regular file get errors that say why not; anything else (a stale number,
/// a non-handle, a socket the socket path refused) keeps that path's
/// WSAENOTSOCK.
pub(crate) fn check_watchable(handle: HANDLE) -> io::Result<()> {
    if is_socket(handle) {
        return Err(not_a_socket());
    }
    match unsafe { GetFileType(handle) } {
        FILE_TYPE_PIPE => Ok(()),
        FILE_TYPE_CHAR => Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "a console or other character device cannot be watched with add_reader() on Windows: \
             it signals on every input event, keys released and mouse moves included, so \
             'readable' would not mean a read can proceed",
        )),
        // On Linux epoll refuses regular files with EPERM, which asyncio
        // passes on; the same error, for the same request.
        FILE_TYPE_DISK => Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "add_reader() does not watch regular files (always readable; epoll refuses them too)",
        )),
        _ => Err(not_a_socket()),
    }
}

/// Is `handle` a pipe opened without FILE_FLAG_OVERLAPPED (`os.pipe()`,
/// `subprocess` pipes, a redirected stdin)? Its reads block the calling
/// thread whatever OVERLAPPED they carry, so `connect_read_pipe` must not
/// issue them from the loop (ADR-52). An error for anything not a pipe.
pub(crate) fn pipe_is_synchronous(handle: usize) -> io::Result<bool> {
    let handle = handle as HANDLE;
    check_watchable(handle)?;
    is_synchronous(handle)
}

/// End the synchronous I/O the thread `thread_id` is blocked in, if any:
/// how a write to a synchronous pipe whose reader has stopped reading is
/// abandoned. True if there was one to cancel.
pub fn cancel_thread_io(thread_id: u32) -> io::Result<bool> {
    use windows_sys::Win32::Foundation::ERROR_NOT_FOUND;
    use windows_sys::Win32::System::Threading::{OpenThread, THREAD_TERMINATE};
    let th = unsafe { OpenThread(THREAD_TERMINATE, 0, thread_id) };
    if th.is_null() {
        return Err(io::Error::last_os_error());
    }
    let th = unsafe { OwnedHandle::from_raw_handle(th) };
    if unsafe { CancelSynchronousIo(raw(&th)) } != 0 {
        return Ok(true);
    }
    let err = io::Error::last_os_error();
    if err.raw_os_error() == Some(ERROR_NOT_FOUND as i32) {
        return Ok(false);
    }
    Err(err)
}

/// A duplicate of `handle` for the watch to read through (see the module
/// docs for why it is not the caller's own).
fn duplicate(handle: HANDLE) -> io::Result<OwnedHandle> {
    let mut dup: HANDLE = null_mut();
    let me = unsafe { GetCurrentProcess() };
    let ok = unsafe { DuplicateHandle(me, handle, me, &mut dup, 0, 0, DUPLICATE_SAME_ACCESS) };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { OwnedHandle::from_raw_handle(dup) })
}

/// Was `handle` opened without FILE_FLAG_OVERLAPPED?
fn is_synchronous(handle: HANDLE) -> io::Result<bool> {
    let mut iosb: IO_STATUS_BLOCK = unsafe { zeroed() };
    let mut info = FILE_MODE_INFORMATION { Mode: 0 };
    let st = unsafe {
        NtQueryInformationFile(
            handle,
            &mut iosb,
            (&mut info as *mut FILE_MODE_INFORMATION).cast(),
            size_of::<FILE_MODE_INFORMATION>() as u32,
            FileModeInformation,
        )
    };
    if st < 0 {
        return Err(io::Error::from_raw_os_error(unsafe {
            windows_sys::Win32::Foundation::RtlNtStatusToDosError(st)
        } as i32));
    }
    Ok(is_synchronous_mode(info.Mode))
}

fn new_event(manual_reset: bool) -> io::Result<OwnedHandle> {
    let ev = unsafe { CreateEventW(null(), manual_reset as i32, 0, null()) };
    if ev.is_null() {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { OwnedHandle::from_raw_handle(ev) })
}

fn raw(h: &OwnedHandle) -> HANDLE {
    h.as_raw_handle() as HANDLE
}

/// An event whose low bit is set: the read signals it and posts nothing to
/// any completion port the handle belongs to.
fn no_port(event: HANDLE) -> HANDLE {
    (event as usize | 1) as HANDLE
}

fn wait_ms(d: Duration) -> u32 {
    d.as_millis().min(INFINITE as u128 - 1) as u32
}

/// The zero-byte read's request: pinned while it is in flight, since the
/// kernel writes its status into the OVERLAPPED when it completes.
#[repr(C)]
struct ZeroRead {
    ov: OVERLAPPED,
    byte: u8,
}

impl ZeroRead {
    fn new() -> Box<ZeroRead> {
        Box::new(ZeroRead { ov: unsafe { zeroed() }, byte: 0 })
    }

    /// Issue the read; `event` is signaled when it completes.
    /// `Ok(None)`: in flight. `Ok(Some(probe))`: it finished at once.
    fn issue(&mut self, handle: HANDLE, event: HANDLE) -> Option<PipeProbe> {
        unsafe { ResetEvent(event) };
        self.ov = unsafe { zeroed() };
        self.ov.hEvent = no_port(event);
        let ok = unsafe { ReadFile(handle, &mut self.byte, 0, null_mut(), &mut self.ov) };
        if ok != 0 {
            return Some(PipeProbe::Ready);
        }
        let err = unsafe { GetLastError() };
        if err == ERROR_IO_PENDING {
            return None;
        }
        Some(pipe_probe_from_win32(err))
    }

    fn status(&self) -> i32 {
        // The kernel writes it from another context; read it as such.
        overlapped_status(unsafe { std::ptr::read_volatile(&self.ov.Internal) })
    }

    fn pending(&self) -> bool {
        self.status() == STATUS_PENDING
    }

    /// Cancel the read in flight and wait, up to `budget`, for the cancel
    /// to land. False: it did not, and the request (with the event and
    /// handle it names) must outlive us.
    fn cancel(&mut self, handle: HANDLE, event: HANDLE, budget: Duration) -> bool {
        if !self.pending() {
            return true;
        }
        // ERROR_NOT_FOUND: completing already.
        unsafe { CancelIoEx(handle, &self.ov) };
        unsafe { WaitForSingleObject(event, wait_ms(budget)) };
        !self.pending()
    }
}

// ---- overlapped handles: a wait completion packet ------------------------

struct PacketWaiter {
    handle: OwnedHandle,
    req: Box<ZeroRead>,
    /// Manual-reset; the read signals it, the packet waits on it.
    event: OwnedHandle,
    packet: OwnedHandle,
    fns: &'static WaitPacketFns,
    /// The read is in flight.
    reading: bool,
    /// The packet may still be associated, or queued: cancel it (taking a
    /// queued one back) before associating it again.
    associated: bool,
}

enum PacketArm {
    Waiting,
    Now(PipeProbe),
    /// The previous association is being queued right now: try next tick.
    Later,
    /// The packet could not be associated; the read was taken back. A
    /// worker thread can wait instead.
    Fallback,
    /// As Fallback, but the read would not cancel: nothing more can be
    /// done with this handle.
    Failed,
}

/// What a dequeued packet meant.
enum PacketSeen {
    /// The read finished; what it found.
    Done(PipeProbe),
    /// From an association already superseded: nothing to report.
    Stale,
    /// The read is still in flight (never expected): the packet must be
    /// tied to it again.
    Spurious,
}

impl PacketWaiter {
    fn new(handle: OwnedHandle, fns: &'static WaitPacketFns) -> io::Result<PacketWaiter> {
        let event = new_event(true)?;
        let mut packet: HANDLE = null_mut();
        const GENERIC_ALL: u32 = 0x1000_0000;
        if unsafe { (fns.create)(&mut packet, GENERIC_ALL, null()) } < 0 || packet.is_null() {
            return Err(io::Error::other("NtCreateWaitCompletionPacket failed"));
        }
        let packet = unsafe { OwnedHandle::from_raw_handle(packet) };
        Ok(PacketWaiter {
            handle,
            req: ZeroRead::new(),
            event,
            packet,
            fns,
            reading: false,
            associated: false,
        })
    }

    fn arm(&mut self, port: HANDLE, token: usize) -> PacketArm {
        if !self.reading {
            if self.associated {
                // As HiResTimer::arm: STATUS_PENDING means the last signal
                // is being queued right now, and the packet is still in use.
                // Cancelling with RemoveSignaledPacket also takes back one
                // already queued, so no stale packet outlives this.
                if unsafe { (self.fns.cancel)(raw(&self.packet), 1) } == STATUS_PENDING {
                    return PacketArm::Later;
                }
                self.associated = false;
            }
            if let Some(probe) = self.req.issue(raw(&self.handle), raw(&self.event)) {
                return PacketArm::Now(probe);
            }
            self.reading = true;
        }
        if self.associated {
            return PacketArm::Waiting;
        }
        let mut signaled: u8 = 0;
        let st = unsafe {
            (self.fns.associate)(
                raw(&self.packet),
                port,
                raw(&self.event),
                KEY_PIPE as *const c_void,
                token as *const c_void,
                0,
                0,
                &mut signaled,
            )
        };
        if st < 0 {
            if self.req.cancel(raw(&self.handle), raw(&self.event), super::iocp::DROP_DRAIN_BUDGET) {
                self.reading = false;
                return PacketArm::Fallback;
            }
            return PacketArm::Failed;
        }
        self.associated = true;
        if signaled != 0 {
            // Completed between the read and the association (only the
            // read's completion signals this event). Whether a packet was
            // queued too is not documented; one that was finds `reading`
            // false and is dropped, and the next arm cancels it.
            self.reading = false;
            return PacketArm::Now(pipe_probe_from_status(self.req.status()));
        }
        PacketArm::Waiting
    }

    /// Its packet arrived.
    fn on_packet(&mut self) -> PacketSeen {
        self.associated = false;
        if !self.reading {
            return PacketSeen::Stale;
        }
        if self.req.pending() {
            return PacketSeen::Spurious;
        }
        self.reading = false;
        PacketSeen::Done(pipe_probe_from_status(self.req.status()))
    }

    /// Stop waiting. A read whose cancel never lands keeps its request,
    /// event and handle alive for good: the kernel still owns them.
    fn shutdown(mut self, budget: Duration) {
        if self.reading && !self.req.cancel(raw(&self.handle), raw(&self.event), budget) {
            if self.associated {
                unsafe { (self.fns.cancel)(raw(&self.packet), 1) };
            }
            std::mem::forget(self);
            return;
        }
        if self.associated {
            unsafe { (self.fns.cancel)(raw(&self.packet), 1) };
        }
    }
}

// ---- everything else: a worker thread ------------------------------------

struct Shared {
    handle: OwnedHandle,
    port: Arc<PortHandle>,
    token: usize,
    /// The handle is synchronous: the read blocks the worker until it ends.
    synchronous: bool,
    /// Manual-reset: the watch is going.
    stop: OwnedHandle,
    /// Auto-reset: make one read and post when it finds the pipe readable.
    arm: OwnedHandle,
    /// The worker is in (or about to enter) a blocking ReadFile, which only
    /// CancelSynchronousIo ends early.
    in_read: AtomicBool,
}

impl Shared {
    fn stopped(&self) -> bool {
        unsafe { WaitForSingleObject(raw(&self.stop), 0) == WAIT_OBJECT_0 }
    }

    fn post(&self, code: u32) {
        unsafe { PostQueuedCompletionStatus(self.port.0, code, KEY_PIPE, self.token as *mut OVERLAPPED) };
    }
}

/// How one probe of the pipe ended.
enum Probed {
    Is(PipeProbe),
    Stopped,
    /// Stopped, but the overlapped read's cancel never landed: the kernel
    /// still owns its request, which must therefore never be freed.
    StoppedInFlight,
}

fn probe_synchronous(sh: &Shared) -> Probed {
    // Published before the stop check, so a stop either sees the flag and
    // cancels, or is seen here first.
    sh.in_read.store(true, Ordering::SeqCst);
    if sh.stopped() {
        sh.in_read.store(false, Ordering::SeqCst);
        return Probed::Stopped;
    }
    let mut byte = 0u8;
    let mut n: u32 = 0;
    let ok = unsafe { ReadFile(raw(&sh.handle), &mut byte, 0, &mut n, null_mut()) };
    let err = if ok != 0 { 0 } else { unsafe { GetLastError() } };
    sh.in_read.store(false, Ordering::SeqCst);
    match pipe_probe_from_win32(err) {
        PipeProbe::Cancelled if sh.stopped() => Probed::Stopped,
        p => Probed::Is(p),
    }
}

fn probe_overlapped(sh: &Shared, req: &mut ZeroRead, event: HANDLE) -> Probed {
    let handle = raw(&sh.handle);
    if let Some(p) = req.issue(handle, event) {
        return Probed::Is(p);
    }
    let waits = [raw(&sh.stop), event];
    let w = unsafe { WaitForMultipleObjects(2, waits.as_ptr(), 0, INFINITE) };
    if w == WAIT_OBJECT_0 + 1 {
        return Probed::Is(pipe_probe_from_status(req.status()));
    }
    // Stopped (or the wait failed): the read must end before its request
    // can go.
    if req.cancel(handle, event, super::iocp::DROP_DRAIN_BUDGET) {
        Probed::Stopped
    } else {
        Probed::StoppedInFlight
    }
}

/// A high-resolution sleep that a stop interrupts; plain millisecond waits
/// where no such timer exists (they round up to the 15.6 ms clock tick).
struct Backoff {
    timer: Option<OwnedHandle>,
}

impl Backoff {
    fn new() -> Backoff {
        let t = unsafe {
            CreateWaitableTimerExW(null(), null(), CREATE_WAITABLE_TIMER_HIGH_RESOLUTION, TIMER_ALL_ACCESS)
        };
        let timer = (!t.is_null()).then(|| unsafe { OwnedHandle::from_raw_handle(t) });
        Backoff { timer }
    }

    /// Wait `ms`; true if the watch was stopped meanwhile.
    fn sleep(&self, sh: &Shared, ms: u32) -> bool {
        if let Some(t) = &self.timer {
            let due: i64 = -(ms as i64) * 10_000;
            if unsafe { SetWaitableTimer(raw(t), &due, 0, None, null(), 0) } != 0 {
                let waits = [raw(&sh.stop), raw(t)];
                return unsafe { WaitForMultipleObjects(2, waits.as_ptr(), 0, INFINITE) }
                    != WAIT_OBJECT_0 + 1;
            }
        }
        unsafe { WaitForSingleObject(raw(&sh.stop), ms) != WAIT_TIMEOUT_U32 }
    }
}

const WAIT_TIMEOUT_U32: u32 = windows_sys::Win32::Foundation::WAIT_TIMEOUT;

fn worker(sh: Arc<Shared>) {
    run_worker(&sh);
    // Every way out but a stop is a failure the loop must hear of: a watch
    // whose worker has gone would otherwise stay armed for good, waiting for
    // a packet nothing will send.
    if !sh.stopped() {
        sh.post(PIPE_FAILED);
    }
}

fn run_worker(sh: &Shared) {
    let backoff = Backoff::new();
    // The overlapped probe's own request and event (the synchronous one
    // needs neither).
    let mut req = ZeroRead::new();
    let event = if sh.synchronous { None } else { new_event(true).ok() };
    if !sh.synchronous && event.is_none() {
        return;
    }
    loop {
        let waits = [raw(&sh.stop), raw(&sh.arm)];
        if unsafe { WaitForMultipleObjects(2, waits.as_ptr(), 0, INFINITE) } != WAIT_OBJECT_0 + 1 {
            return; // stopped, or the wait failed
        }
        let mut poll_ms = 0;
        loop {
            let probed = match &event {
                None => probe_synchronous(sh),
                Some(ev) => probe_overlapped(sh, &mut req, raw(ev)),
            };
            match probed {
                Probed::Stopped => return,
                Probed::StoppedInFlight => {
                    std::mem::forget(req);
                    std::mem::forget(event);
                    return;
                }
                Probed::Is(PipeProbe::Ready) => {
                    sh.post(PIPE_READY);
                    break;
                }
                // Reading this handle can never succeed: stop (the caller
                // reports the failure).
                Probed::Is(PipeProbe::Failed) => return,
                // Someone else's CancelIo: just read again.
                Probed::Is(PipeProbe::Cancelled) => {}
                Probed::Is(PipeProbe::Empty) => {
                    poll_ms = next_pipe_poll_ms(poll_ms);
                    if backoff.sleep(sh, poll_ms) {
                        return;
                    }
                }
            }
        }
    }
}

struct ThreadWaiter {
    shared: Arc<Shared>,
    thread: Option<JoinHandle<()>>,
    /// Asked for a read whose packet has not arrived.
    armed: bool,
}

impl ThreadWaiter {
    fn new(handle: OwnedHandle, synchronous: bool, port: &Arc<PortHandle>, token: usize) -> io::Result<Self> {
        let shared = Arc::new(Shared {
            handle,
            port: port.clone(),
            token,
            synchronous,
            stop: new_event(true)?,
            arm: new_event(false)?,
            in_read: AtomicBool::new(false),
        });
        let sh = shared.clone();
        let thread = std::thread::Builder::new()
            .name("cadeloop-pipe-watch".into())
            .stack_size(64 * 1024)
            .spawn(move || worker(sh))?;
        Ok(ThreadWaiter { shared, thread: Some(thread), armed: false })
    }

    /// False: the worker has exited (it reported why, or could not).
    fn arm(&mut self) -> bool {
        if self.thread.as_ref().is_none_or(|t| t.is_finished()) {
            return false;
        }
        if !self.armed {
            self.armed = true;
            unsafe { SetEvent(raw(&self.shared.arm)) };
        }
        true
    }

    fn on_packet(&mut self, code: u32) -> Option<PipeProbe> {
        let armed = std::mem::replace(&mut self.armed, false);
        if code == PIPE_FAILED {
            return Some(PipeProbe::Failed);
        }
        armed.then_some(PipeProbe::Ready)
    }

    /// Stop the worker and wait, up to `budget`, for it to exit. One that
    /// does not is left to finish on its own: it holds its own reference
    /// to everything it uses, the handle included.
    fn shutdown(mut self, budget: Duration) {
        let deadline = Instant::now() + budget;
        unsafe { SetEvent(raw(&self.shared.stop)) };
        let Some(thread) = self.thread.take() else { return };
        let th = thread.as_raw_handle() as HANDLE;
        // A synchronous read lasts until the pipe has data: cancel it. The
        // worker may not have entered the read yet, when a cancel finds
        // nothing to cancel; keep at it until the flag drops.
        let mut spins = 0u32;
        while self.shared.in_read.load(Ordering::SeqCst) && Instant::now() < deadline {
            unsafe { CancelSynchronousIo(th) };
            spins += 1;
            if spins < 64 {
                std::thread::yield_now();
            } else {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if unsafe { WaitForSingleObject(th, wait_ms(left)) } == WAIT_OBJECT_0 {
            let _ = thread.join();
        }
        // Otherwise the JoinHandle drops here, detaching the thread.
    }
}

// ---- the watch ------------------------------------------------------------

enum Waiter {
    Packet(PacketWaiter),
    Thread(ThreadWaiter),
    /// Between two of the above (never observed outside `arm`).
    Gone,
}

/// One pipe readiness watch (readable only: Windows has no signal for a
/// pipe that has room to write).
pub(crate) struct PipeWatch {
    pub(crate) token: usize,
    waiter: Waiter,
    /// The handle the caller watches (its, not ours: ours is a duplicate).
    /// Once it no longer names our pipe the caller has closed it, and the
    /// watch ends, as epoll forgets a closed descriptor.
    source: usize,
    /// Opened without FILE_FLAG_OVERLAPPED: its worker's read holds the
    /// file object, and every other call on it waits until that read ends.
    pub(crate) synchronous: bool,
    /// In the loop's re-arm queue.
    pub(crate) queued: bool,
    /// Could not be waited on: reported once, never armed again.
    pub(crate) dead: bool,
}

/// What arming a watch did.
pub(crate) enum Armed {
    /// Its packet will say when the pipe is readable.
    Waiting,
    /// Readable now; no packet is coming.
    Ready,
    /// Try again at the next poll.
    Later,
    /// Cannot be waited on: report it readable once (the callback's own
    /// read surfaces the error) and stop.
    Failed,
}

/// `CADELOOP_PIPE_WATCH_THREADS`: wait on overlapped pipes from a thread
/// too, as when wait completion packets are unavailable (for tests).
fn threads_forced() -> bool {
    std::env::var_os("CADELOOP_PIPE_WATCH_THREADS").is_some()
}

impl PipeWatch {
    /// Watch `handle`, a pipe, for readability; packets go to `port` keyed
    /// KEY_PIPE, carrying `token`.
    pub(crate) fn new(handle: HANDLE, port: &Arc<PortHandle>, token: usize) -> io::Result<PipeWatch> {
        check_watchable(handle)?;
        let synchronous = is_synchronous(handle)?;
        let own = duplicate(handle)?;
        let waiter = match wait_packet_fns().filter(|_| !synchronous && !threads_forced()) {
            Some(fns) => Waiter::Packet(PacketWaiter::new(own, fns)?),
            None => Waiter::Thread(ThreadWaiter::new(own, synchronous, port, token)?),
        };
        Ok(PipeWatch { token, waiter, source: handle as usize, synchronous, queued: false, dead: false })
    }

    /// Our duplicate of the watched handle.
    fn own_handle(&self) -> HANDLE {
        match &self.waiter {
            Waiter::Packet(p) => raw(&p.handle),
            Waiter::Thread(t) => raw(&t.shared.handle),
            Waiter::Gone => null_mut(),
        }
    }

    /// Does `handle` name the pipe this watch reads? (See `same_object`.)
    pub(crate) fn same_object(&self, handle: HANDLE) -> Option<bool> {
        same_object(self.own_handle(), handle)
    }

    /// The caller closed the handle it watches (its number may even name
    /// something else by now): the watch should end, unreported.
    pub(crate) fn is_stale(&self) -> bool {
        self.same_object(self.source as HANDLE) == Some(false)
    }

    /// A read is outstanding, or a packet otherwise expected.
    pub(crate) fn waiting(&self) -> bool {
        match &self.waiter {
            Waiter::Packet(p) => p.reading,
            Waiter::Thread(t) => t.armed,
            Waiter::Gone => false,
        }
    }

    pub(crate) fn arm(&mut self, port: &Arc<PortHandle>) -> Armed {
        let outcome = match &mut self.waiter {
            Waiter::Thread(t) => {
                return if t.arm() { Armed::Waiting } else { Armed::Failed };
            }
            Waiter::Packet(p) => p.arm(port.0, self.token),
            Waiter::Gone => return Armed::Failed,
        };
        match outcome {
            PacketArm::Waiting => Armed::Waiting,
            PacketArm::Later | PacketArm::Now(PipeProbe::Cancelled) => Armed::Later,
            PacketArm::Now(PipeProbe::Ready) => Armed::Ready,
            PacketArm::Failed | PacketArm::Now(PipeProbe::Failed) => Armed::Failed,
            // PIPE_NOWAIT, or a server end with no client: a read cannot
            // wait, so hand the handle to a worker that polls it. Or the
            // packet could not be associated: a worker waits instead.
            PacketArm::Now(PipeProbe::Empty) | PacketArm::Fallback => {
                let Waiter::Packet(p) = std::mem::replace(&mut self.waiter, Waiter::Gone) else {
                    unreachable!("matched above")
                };
                // Nothing in flight (the read returned at once): the
                // handle moves out; the packet and event close with `p`.
                let PacketWaiter { handle, packet, event, .. } = p;
                drop((packet, event));
                match ThreadWaiter::new(handle, false, port, self.token) {
                    Ok(mut t) => {
                        let armed = t.arm();
                        self.waiter = Waiter::Thread(t);
                        if armed {
                            Armed::Waiting
                        } else {
                            Armed::Failed
                        }
                    }
                    Err(_) => Armed::Failed,
                }
            }
        }
    }

    /// A KEY_PIPE packet carrying this watch's token arrived. Some(probe):
    /// what its read found; None: nothing to report. Either way the watch
    /// is re-armed next, which a stale packet leaves unchanged.
    pub(crate) fn on_packet(&mut self, code: u32) -> Option<PipeProbe> {
        match &mut self.waiter {
            Waiter::Packet(p) => match p.on_packet() {
                PacketSeen::Done(probe) => Some(probe),
                PacketSeen::Stale | PacketSeen::Spurious => None,
            },
            Waiter::Thread(t) => t.on_packet(code),
            Waiter::Gone => None,
        }
    }

    /// Stop waiting and release the handle, waiting up to `budget` for an
    /// outstanding read to be cancelled.
    pub(crate) fn shutdown(self, budget: Duration) {
        match self.waiter {
            Waiter::Packet(p) => p.shutdown(budget),
            Waiter::Thread(t) => t.shutdown(budget),
            Waiter::Gone => {}
        }
    }
}
