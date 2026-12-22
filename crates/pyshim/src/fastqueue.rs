//! Native asyncio-compatible FIFO queue (`cadeloop.Queue`).
//!
//! Why: profiling `queue_pingpong` shows the loop's share of the bench is
//! ~1% -- the other 99% is `asyncio.Queue`'s pure-Python put/get
//! coroutines and their frames. No loop, however fast, can recover that
//! from underneath the stdlib class. This queue moves the hot paths into
//! Rust: `put_nowait`/`get_nowait` are single native calls, and awaited
//! `put()`/`get()` return native awaitables whose fast path never builds
//! a coroutine frame at all (a `StopIteration(value)` straight from
//! `__next__`).
//!
//! Semantics are stdlib-faithful, ported from CPython 3.11's
//! `asyncio/queues.py`:
//!   * parked waiters are loop futures resolved with None; the waker
//!     re-checks the queue on wake (never a direct item handoff, which
//!     would lose the item if the woken task is cancelled between the
//!     wake and its next step);
//!   * cancellation recovery matches `Queue.get`/`Queue.put`'s `except:`
//!     blocks byte for byte -- cancel the waiter, drop it from the deque,
//!     and if the condition it was waiting for now holds and it was NOT
//!     cancelled-before-resolution, wake the next waiter so the wake is
//!     not lost;
//!   * `join()`/`task_done()` follow the unfinished-count contract
//!     (`task_done` wakes join waiters in the order they joined, as
//!     `Event.set()` does);
//!   * `QueueFull`/`QueueEmpty` are asyncio's own exception classes.
//!
//! Threads: like asyncio.Queue, the queue is not thread-safe, but it is
//! usable from whichever thread runs the loop that uses it -- including a
//! thread other than the one that constructed it (a module-level queue
//! built at import time on the main thread and driven by a loop on a
//! worker thread is the ordinary case). It used to be `unsendable`, and
//! under `panic = "abort"` the thread check that buys turned ANY call from
//! another thread, even `qsize()`, into a SIGABRT of the whole
//! interpreter. RefCell borrows are never held across a Python call --
//! waker and parker both pop/push first, call second -- so re-entrancy
//! through GC or callbacks (or a GIL switch inside one) cannot trip a
//! double borrow.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;

use pyo3::exceptions::PyValueError;
use pyo3::gc::{PyTraverseError, PyVisit};
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;

static QUEUE_FULL: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static QUEUE_EMPTY: PyOnceLock<Py<PyAny>> = PyOnceLock::new();

fn asyncio_exc<'py>(
    py: Python<'py>,
    cell: &'static PyOnceLock<Py<PyAny>>,
    name: &str,
) -> PyResult<&'py Py<PyAny>> {
    cell.get_or_try_init(py, || Ok(py.import("asyncio")?.getattr(name)?.unbind()))
}

fn raise_full(py: Python<'_>) -> PyErr {
    match asyncio_exc(py, &QUEUE_FULL, "QueueFull") {
        Ok(cls) => match cls.bind(py).call0() {
            Ok(exc) => PyErr::from_value(exc),
            Err(e) => e,
        },
        Err(e) => e,
    }
}

fn raise_empty(py: Python<'_>) -> PyErr {
    match asyncio_exc(py, &QUEUE_EMPTY, "QueueEmpty") {
        Ok(cls) => match cls.bind(py).call0() {
            Ok(exc) => PyErr::from_value(exc),
            Err(e) => e,
        },
        Err(e) => e,
    }
}

/// Reclaim excess backing capacity once a deque drains empty past this warm
/// threshold (avoids thrashing small bounded queues like `maxsize=64`).
const DEQUE_SHRINK_MIN_CAP: usize = 256;

#[cold]
#[inline(never)]
fn shrink_deque<T>(dq: &mut VecDeque<T>) {
    dq.shrink_to(DEQUE_SHRINK_MIN_CAP);
}

/// Resolve the first still-pending waiter with None. Pops before calling
/// into Python (set_result can run arbitrary code re-entering the queue).
///
/// A wake counts only once a `set_result` has actually gone through. A
/// waiter whose loop is already closed fails there ("Event loop is
/// closed") -- a getter left parked by an earlier loop the queue outlived
/// -- and treating that as delivered handed the wake to a dead future
/// while the live waiter behind it hung with an item in the queue.
#[cold]
#[inline(never)]
fn wake_next(py: Python<'_>, waiters: &RefCell<VecDeque<Py<PyAny>>>, has_flag: &Cell<bool>) {
    let done_name = intern!(py, "done").as_ptr();
    let set_result_name = intern!(py, "set_result").as_ptr();
    let none_ptr = py.None().as_ptr();
    loop {
        let fut = {
            let mut w = waiters.borrow_mut();
            let fut = w.pop_front();
            if w.is_empty() {
                has_flag.set(false);
                if w.capacity() > DEQUE_SHRINK_MIN_CAP {
                    shrink_deque(&mut w);
                }
            }
            fut
        };
        let Some(fut) = fut else { return };
        let fptr = fut.as_ptr();
        let done = unsafe {
            let mut args = [fptr];
            let res = pyo3::ffi::PyObject_VectorcallMethod(
                done_name,
                args.as_mut_ptr(),
                1 | pyo3::ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                std::ptr::null_mut(),
            );
            if res.is_null() {
                pyo3::ffi::PyErr_Clear();
                true
            } else {
                let truthy = pyo3::ffi::PyObject_IsTrue(res);
                pyo3::ffi::Py_DECREF(res);
                if truthy < 0 {
                    pyo3::ffi::PyErr_Clear();
                    true
                } else {
                    truthy != 0
                }
            }
        };
        if !done {
            let ok = unsafe {
                let mut args = [fptr, none_ptr];
                let res = pyo3::ffi::PyObject_VectorcallMethod(
                    set_result_name,
                    args.as_mut_ptr(),
                    2 | pyo3::ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                    std::ptr::null_mut(),
                );
                if res.is_null() {
                    pyo3::ffi::PyErr_Clear();
                    false
                } else {
                    pyo3::ffi::Py_DECREF(res);
                    true
                }
            };
            if ok {
                return;
            }
        }
    }
}

#[pyclass(name = "FastQueue", module = "cadeloop._core", frozen)]
pub struct FastQueue {
    maxsize: i64,
    items: RefCell<VecDeque<Py<PyAny>>>,
    getters: RefCell<VecDeque<Py<PyAny>>>,
    putters: RefCell<VecDeque<Py<PyAny>>>,
    has_getters: Cell<bool>,
    has_putters: Cell<bool>,
    unfinished: Cell<i64>,
    join_waiters: RefCell<Vec<Py<PyAny>>>,
}

// SAFETY: the interior state is only ever touched from the #[pymethods]
// below, i.e. by a thread holding the GIL -- the fields are private to
// this module and nothing hands out a reference to them. This crate builds
// for CPython 3.11 only, where the GIL admits one thread at a time and its
// release/acquire orders every access before the next thread's, so the
// RefCell/Cell bookkeeping is never raced. No borrow is held across a call
// into Python (where the GIL can switch threads), so two threads can never
// hold overlapping borrows either.
unsafe impl Sync for FastQueue {}

impl FastQueue {
    #[inline]
    fn is_full(&self) -> bool {
        self.maxsize > 0 && self.items.borrow().len() as i64 >= self.maxsize
    }

    /// The shared put fast path: append + accounting + getter wake.
    #[inline]
    fn put_now(&self, py: Python<'_>, item: Py<PyAny>) {
        self.items.borrow_mut().push_back(item);
        self.unfinished.set(self.unfinished.get() + 1);
        if self.has_getters.get() {
            wake_next(py, &self.getters, &self.has_getters);
        }
    }

    /// The shared get fast path: pop + putter wake.
    #[inline]
    fn get_now(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        let item = {
            let mut q = self.items.borrow_mut();
            let item = q.pop_front();
            if q.is_empty() && q.capacity() > DEQUE_SHRINK_MIN_CAP {
                shrink_deque(&mut q);
            }
            item
        };
        if item.is_some() && self.has_putters.get() {
            wake_next(py, &self.putters, &self.has_putters);
        }
        item
    }
}

#[pymethods]
impl FastQueue {
    #[new]
    #[pyo3(signature = (maxsize=0))]
    fn new(maxsize: i64) -> Self {
        FastQueue {
            maxsize,
            items: RefCell::new(VecDeque::new()),
            getters: RefCell::new(VecDeque::new()),
            putters: RefCell::new(VecDeque::new()),
            has_getters: Cell::new(false),
            has_putters: Cell::new(false),
            unfinished: Cell::new(0),
            join_waiters: RefCell::new(Vec::new()),
        }
    }

    #[getter]
    fn maxsize(&self) -> i64 {
        self.maxsize
    }

    fn qsize(&self) -> usize {
        self.items.borrow().len()
    }

    fn empty(&self) -> bool {
        self.items.borrow().is_empty()
    }

    fn full(&self) -> bool {
        self.is_full()
    }

    fn put_nowait(&self, py: Python<'_>, item: Py<PyAny>) -> PyResult<()> {
        if self.is_full() {
            return Err(raise_full(py));
        }
        self.put_now(py, item);
        Ok(())
    }

    fn get_nowait(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        match self.get_now(py) {
            Some(v) => Ok(v),
            None => Err(raise_empty(py)),
        }
    }

    /// One-call put fast path for the Python `async def put` wrapper:
    /// False when full (no exception -- the wrapper parks), True after
    /// append + accounting + getter wake.
    fn try_put(&self, py: Python<'_>, item: Py<PyAny>) -> bool {
        if self.is_full() {
            return false;
        }
        self.put_now(py, item);
        true
    }

    /// One-call get fast path: pops (waking a putter) or hands back the
    /// caller's sentinel -- an identity check instead of an exception.
    fn get_or(&self, py: Python<'_>, default: Py<PyAny>) -> Py<PyAny> {
        match self.get_now(py) {
            Some(v) => v,
            None => default,
        }
    }

    /// Park a waiter future created by the wrapper's slow path.
    fn park_getter(&self, fut: Py<PyAny>) {
        self.getters.borrow_mut().push_back(fut);
        self.has_getters.set(true);
    }

    fn park_putter(&self, fut: Py<PyAny>) {
        self.putters.borrow_mut().push_back(fut);
        self.has_putters.set(true);
    }

    /// CPython 3.11 queues.py `except:` recovery for a parked get: cancel
    /// the waiter, drop it from the deque, and pass its wake along if the
    /// queue is non-empty and the future was resolved before the
    /// cancellation landed.
    fn getter_recovery(&self, py: Python<'_>, fut: Py<PyAny>) {
        let fut = fut.bind(py);
        let _ = fut.call_method0(intern!(py, "cancel"));
        {
            let mut w = self.getters.borrow_mut();
            if let Some(pos) = w.iter().position(|f| f.bind(py).is(fut)) {
                w.remove(pos);
            }
            if w.is_empty() {
                self.has_getters.set(false);
            }
        }
        let cancelled: bool =
            fut.call_method0(intern!(py, "cancelled")).and_then(|v| v.extract()).unwrap_or(true);
        if !self.items.borrow().is_empty() && !cancelled && self.has_getters.get() {
            wake_next(py, &self.getters, &self.has_getters);
        }
    }

    /// The put-side twin, keyed on free capacity instead of items.
    fn putter_recovery(&self, py: Python<'_>, fut: Py<PyAny>) {
        let fut = fut.bind(py);
        let _ = fut.call_method0(intern!(py, "cancel"));
        {
            let mut w = self.putters.borrow_mut();
            if let Some(pos) = w.iter().position(|f| f.bind(py).is(fut)) {
                w.remove(pos);
            }
            if w.is_empty() {
                self.has_putters.set(false);
            }
        }
        let cancelled: bool =
            fut.call_method0(intern!(py, "cancelled")).and_then(|v| v.extract()).unwrap_or(true);
        if !self.is_full() && !cancelled && self.has_putters.get() {
            wake_next(py, &self.putters, &self.has_putters);
        }
    }

    fn task_done(&self, py: Python<'_>) -> PyResult<()> {
        let n = self.unfinished.get();
        if n <= 0 {
            return Err(PyValueError::new_err("task_done() called too many times"));
        }
        self.unfinished.set(n - 1);
        if n == 1 {
            // In join order, as Event.set() wakes its waiters: popping from
            // the back of the Vec resumed the most recent join first. Taken
            // whole before any Python runs, so a set_result that re-enters
            // (a new join, an unjoin) sees a consistent, empty list.
            let waiters = std::mem::take(&mut *self.join_waiters.borrow_mut());
            for fut in waiters {
                let done: bool =
                    fut.bind(py).call_method0(intern!(py, "done")).and_then(|v| v.extract()).unwrap_or(true);
                if !done {
                    let _ = fut.bind(py).call_method1(intern!(py, "set_result"), (py.None(),));
                }
            }
        }
        Ok(())
    }

    /// Items put but not yet marked done -- `join()` waits only while this
    /// is non-zero, exactly like the stdlib's `_unfinished_tasks > 0` check.
    fn unfinished(&self) -> i64 {
        self.unfinished.get()
    }

    /// Park a join() waiter future created by the wrapper (which picks and
    /// checks the loop, as for get/put); resolved when the count reaches 0.
    fn park_joiner(&self, fut: Py<PyAny>) {
        self.join_waiters.borrow_mut().push(fut);
    }

    /// The join-side removal Event.wait() does in its finally: a join
    /// whose await was cancelled must not stay parked until the count
    /// happens to reach zero (it may never), or repeated timed-out joins
    /// retain one future each, without bound. No-op for waiters task_done
    /// already drained.
    fn unjoin(&self, py: Python<'_>, fut: Py<PyAny>) {
        let fut = fut.bind(py);
        let mut w = self.join_waiters.borrow_mut();
        if let Some(pos) = w.iter().position(|f| f.bind(py).is(fut)) {
            w.remove(pos);
        }
    }

    /// Test introspection only: parked join waiters.
    fn _join_waiter_count(&self) -> usize {
        self.join_waiters.borrow().len()
    }

    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        for v in self.items.borrow().iter() {
            visit.call(v)?;
        }
        for v in self.getters.borrow().iter() {
            visit.call(v)?;
        }
        for v in self.putters.borrow().iter() {
            visit.call(v)?;
        }
        for v in self.join_waiters.borrow().iter() {
            visit.call(v)?;
        }
        Ok(())
    }

    fn __clear__(&self) {
        // DECREF can run a finalizer which calls back into this queue.
        // Empty the containers before dropping anything, with no RefCell
        // borrow live during the drops.
        let items = std::mem::take(&mut *self.items.borrow_mut());
        let getters = std::mem::take(&mut *self.getters.borrow_mut());
        let putters = std::mem::take(&mut *self.putters.borrow_mut());
        let join_waiters = std::mem::take(&mut *self.join_waiters.borrow_mut());
        self.has_getters.set(false);
        self.has_putters.set(false);
        self.unfinished.set(0);
        drop((items, getters, putters, join_waiters));
    }
}
