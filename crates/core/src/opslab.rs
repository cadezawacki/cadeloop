//! Overlapped-operation slab and lifecycle state machine (R-037).
//!
//! Every in-flight kernel operation owns one pinned slab slot holding its
//! `OVERLAPPED` (on Windows) plus bookkeeping. The spec calls the
//! OVERLAPPED/buffer use-after-free under cancellation the #1 UAF risk
//! (§16); the mitigations required by R-037 are implemented here:
//!
//! * slots never move: the slab grows by appending fixed-size chunks, so a
//!   pointer to a slot's `OVERLAPPED` stays valid until the slot is freed;
//! * a `{Free, Posted, Completed, Cancelled}` state machine with
//!   `debug_assert`ed transitions guards every lifecycle edge;
//! * a slot can only return to the freelist from `Completed` — a cancelled
//!   op still waits for its completion to be reaped
//!   (`ERROR_OPERATION_ABORTED` or success-raced) before the slot is
//!   reusable, and `CancelIoEx` returning `ERROR_NOT_FOUND` must NOT free
//!   the slot early (the completion is still in flight to the port);
//! * generation counters make stale `op_id`s detectable: an `OpId` embeds
//!   the generation observed at allocation and refuses to resolve after the
//!   slot is recycled.

use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpState {
    /// Slot is on the freelist.
    Free,
    /// Operation submitted to the kernel; OVERLAPPED memory is pinned.
    Posted,
    /// Completion reaped; payload may be consumed, slot may be freed.
    Completed,
    /// `CancelIoEx` issued while `Posted`; completion not yet reaped.
    /// The only legal exit is `Completed` (the kernel always delivers a
    /// completion for a posted op, aborted or not).
    Cancelled,
}

/// Kind of I/O operation, used for dispatch and diagnostics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpKind {
    Accept,
    Recv,
    Send,
    Connect,
    Disconnect,
    /// Cross-thread wakeup posted via PostQueuedCompletionStatus.
    Wakeup,
    RecvFrom,
    SendTo,
    /// Overlapped ReadFile/WriteFile on a named-pipe HANDLE (R-051
    /// Windows: subprocess stdio pipes ride the same IOCP port as socket
    /// ops, distinguished only by which Win32 result-fetch call applies).
    PipeRead,
    PipeWrite,
    /// R-057 readiness poll for a watched socket (IOCTL_AFD_POLL on IOCP).
    Poll,
}

/// Stable identifier for an in-flight op: slot index + generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct OpId {
    pub index: u32,
    pub generation: u32,
}

impl fmt::Display for OpId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "op{}#{}", self.index, self.generation)
    }
}

pub struct OpSlot<D> {
    state: OpState,
    generation: u32,
    pub kind: OpKind,
    /// Backend-specific payload (OVERLAPPED, WSABUFs, buffer slot refs...).
    /// Boxed indirection is NOT used: `D` lives inline in the chunk and
    /// never moves (chunks are never reallocated).
    pub data: D,
}

const CHUNK: usize = 256;

/// Pinned slab: a `Vec` of boxed fixed-size chunks. Growing appends a chunk;
/// existing slots never move (R-037 pinning requirement).
///
/// `in_flight` counts ops the kernel may still touch (Posted | Cancelled);
/// a reaped-but-unreleased (Completed) slot is no longer in flight.
pub struct OpSlab<D> {
    chunks: Vec<Box<[OpSlot<D>; CHUNK]>>,
    /// Sorted base addresses for every chunk: the pointer screen's binary
    /// search (`contains_data_ptr`).
    by_addr: Vec<usize>,
    freelist: Vec<u32>,
    in_flight: usize,
    make_default: fn() -> D,
}

impl<D> OpSlab<D> {
    pub fn new(make_default: fn() -> D) -> Self {
        OpSlab { chunks: Vec::new(), by_addr: Vec::new(), freelist: Vec::new(), in_flight: 0, make_default }
    }

    pub fn in_flight(&self) -> usize {
        self.in_flight
    }

    pub fn capacity(&self) -> usize {
        self.chunks.len() * CHUNK
    }

    fn grow(&mut self) {
        let make = self.make_default;
        let base = self.capacity() as u32;
        let chunk: Vec<OpSlot<D>> = (0..CHUNK)
            .map(|_| OpSlot { state: OpState::Free, generation: 0, kind: OpKind::Wakeup, data: make() })
            .collect();
        let chunk: Box<[OpSlot<D>; CHUNK]> =
            chunk.into_boxed_slice().try_into().unwrap_or_else(|_| unreachable!());
        let addr = chunk.as_ptr() as usize;
        let at = self.by_addr.partition_point(|&a| a < addr);
        self.by_addr.insert(at, addr);
        self.chunks.push(chunk);
        // Push in reverse so low indices are handed out first.
        for i in (0..CHUNK as u32).rev() {
            self.freelist.push(base + i);
        }
    }

    /// Bounds-checked slot lookup.
    ///
    /// An index past the allocated chunks is not a programming error to
    /// panic on: an `OpId` can arrive from outside the slab -- recovered
    /// from a completion, or handed in across the Python boundary by
    /// `cancel_connect` -- and the whole point of the generation check is
    /// that a stale or bogus id resolves to `None`. Indexing directly
    /// panicked BEFORE that check could run, turning "id I do not
    /// recognize" into a crash. The modulo is always in range, so only
    /// the chunk lookup needs checking.
    #[inline]
    fn slot(&self, index: u32) -> Option<&OpSlot<D>> {
        self.chunks.get(index as usize / CHUNK).map(|c| &c[index as usize % CHUNK])
    }

    #[inline]
    fn slot_mut(&mut self, index: u32) -> Option<&mut OpSlot<D>> {
        self.chunks.get_mut(index as usize / CHUNK).map(|c| &mut c[index as usize % CHUNK])
    }

    /// Allocate a slot, transition Free -> Posted, and return both its id and
    /// mutable reference in a single lookup.
    #[inline]
    pub fn post_with(&mut self, kind: OpKind) -> (OpId, &mut OpSlot<D>) {
        if self.freelist.is_empty() {
            self.grow();
        }
        let index = self.freelist.pop().expect("freelist refilled by grow");
        self.in_flight += 1;
        // Freelist indices are ours and always in range.
        let slot = self.slot_mut(index).expect("freelist index within the slab");
        debug_assert_eq!(slot.state, OpState::Free, "post() on non-free slot");
        slot.state = OpState::Posted;
        slot.kind = kind;
        let id = OpId { index, generation: slot.generation };
        (id, slot)
    }

    /// Allocate a slot and transition Free -> Posted.
    #[inline]
    pub fn post(&mut self, kind: OpKind) -> OpId {
        self.post_with(kind).0
    }

    /// Access payload of a live (Posted/Cancelled/Completed) op.
    /// Returns None for stale ids (slot recycled) — callers MUST treat that
    /// as "completion already processed", never as an error to retry.
    #[inline]
    pub fn get(&self, id: OpId) -> Option<&OpSlot<D>> {
        let slot = self.slot(id.index)?;
        (slot.generation == id.generation && slot.state != OpState::Free).then_some(slot)
    }

    /// Is `ptr` exactly the address of some live chunk slot's `data` field?
    ///
    /// Backends hand the kernel a pointer INTO a slot (`&mut slot.data`,
    /// whose first field is the OVERLAPPED) and recover the op by casting
    /// the completion's pointer back. The generation check in [`OpId`]
    /// catches stale ids, but only AFTER that cast is dereferenced — which
    /// is fatal if the pointer never belonged to this slab at all. A
    /// completion can carry a foreign pointer whenever a handle is shared
    /// across processes: the kernel delivers to the port the FILE OBJECT is
    /// bound to, not the one the op was posted from (ADR-25). Screening the
    /// pointer here turns that from a wild read into a dropped completion.
    ///
    /// Chunks are boxed and never reallocated (R-037 pinning), so their
    /// address ranges are stable for the life of the slab. It runs once per
    /// dequeued completion, so it binary-searches the chunks by address
    /// rather than scanning them: a scan cost O(chunks) per completion, ~400
    /// comparisons each at 100k ops in flight.
    #[inline]
    pub fn contains_data_ptr(&self, ptr: *const u8) -> bool {
        let stride = core::mem::size_of::<OpSlot<D>>();
        if stride == 0 {
            return false;
        }
        let addr = ptr as usize;
        let base = match self.by_addr.as_slice() {
            [] => return false,
            [only] => {
                if addr < *only {
                    return false;
                }
                *only
            }
            addrs => {
                // The last chunk starting at or below `addr` is the only candidate.
                let at = addrs.partition_point(|&b| b <= addr);
                let Some(&b) = at.checked_sub(1).and_then(|i| addrs.get(i)) else { return false };
                b
            }
        };
        let offset = addr - base;
        if offset >= stride * CHUNK {
            return false;
        }
        // Must land exactly on a slot's `data`, not merely inside the
        // chunk: a pointer to any other field (or mid-struct) is not
        // something we ever handed out.
        let data_off = core::mem::offset_of!(OpSlot<D>, data);
        offset % stride == data_off
    }

    #[inline]
    pub fn get_mut(&mut self, id: OpId) -> Option<&mut OpSlot<D>> {
        let slot = self.slot_mut(id.index)?;
        (slot.generation == id.generation && slot.state != OpState::Free).then_some(slot)
    }

    /// Posted -> Cancelled (CancelIoEx issued). Idempotent for already
    /// cancelled ops; returns whether the caller should actually invoke
    /// CancelIoEx (only on the first Posted -> Cancelled edge).
    pub fn mark_cancelled(&mut self, id: OpId) -> bool {
        let Some(slot) = self.get_mut(id) else { return false };
        match slot.state {
            OpState::Posted => {
                slot.state = OpState::Cancelled;
                true
            }
            OpState::Cancelled => false,
            OpState::Completed => false,
            OpState::Free => unreachable!("get() filters Free"),
        }
    }

    /// {Posted, Cancelled} -> Completed, when the completion is reaped from
    /// the kernel. Returns the op kind, plus whether the op had been
    /// cancelled (so the dispatcher can suppress user callbacks).
    pub fn complete(&mut self, id: OpId) -> Option<(OpKind, bool)> {
        let Some(slot) = self.slot_mut(id.index) else {
            debug_assert!(false, "completion for out-of-range {id}");
            return None;
        };
        if slot.generation != id.generation {
            // Stale completion for a recycled slot: kernel bug or double
            // reap. Debug-fatal, ignore in release.
            debug_assert!(false, "stale completion for {id}");
            return None;
        }
        let was_cancelled = match slot.state {
            OpState::Posted => false,
            OpState::Cancelled => true,
            s @ (OpState::Free | OpState::Completed) => {
                debug_assert!(false, "complete() on {s:?} slot {id}");
                return None;
            }
        };
        slot.state = OpState::Completed;
        let kind = slot.kind;
        self.in_flight -= 1;
        Some((kind, was_cancelled))
    }

    /// Completed -> Free. The ONLY transition that recycles a slot.
    pub fn release(&mut self, id: OpId) {
        let Some(slot) = self.slot_mut(id.index) else {
            debug_assert!(false, "release() with out-of-range {id}");
            return;
        };
        debug_assert_eq!(slot.generation, id.generation, "release() with stale id {id}");
        debug_assert_eq!(slot.state, OpState::Completed, "release() on non-completed slot {id}");
        if slot.generation == id.generation && slot.state == OpState::Completed {
            slot.state = OpState::Free;
            slot.generation = slot.generation.wrapping_add(1);
            self.freelist.push(id.index);
        }
    }

    pub fn state(&self, id: OpId) -> Option<OpState> {
        let slot = self.slot(id.index)?;
        (slot.generation == id.generation).then_some(slot.state)
    }

    /// Iterate ids of all in-flight (Posted or Cancelled) ops — used by
    /// `loop.close()` to CancelIoEx-and-drain (R-122).
    pub fn in_flight_ids(&self) -> Vec<OpId> {
        let mut out = Vec::with_capacity(self.in_flight);
        for (ci, chunk) in self.chunks.iter().enumerate() {
            for (si, slot) in chunk.iter().enumerate() {
                if matches!(slot.state, OpState::Posted | OpState::Cancelled) {
                    out.push(OpId { index: (ci * CHUNK + si) as u32, generation: slot.generation });
                }
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn new_slab() -> OpSlab<u64> {
        OpSlab::new(|| 0)
    }

    #[test]
    fn post_complete_release_roundtrip() {
        let mut s = new_slab();
        let id = s.post(OpKind::Recv);
        assert_eq!(s.state(id), Some(OpState::Posted));
        assert_eq!(s.complete(id), Some((OpKind::Recv, false)));
        s.release(id);
        assert_eq!(s.in_flight(), 0);
        // Stale id no longer resolves.
        assert!(s.get(id).is_none());
        assert_eq!(s.state(id), None);
    }

    #[test]
    fn cancel_still_requires_completion_reap() {
        let mut s = new_slab();
        let id = s.post(OpKind::Send);
        assert!(s.mark_cancelled(id), "first cancel issues CancelIoEx");
        assert!(!s.mark_cancelled(id), "second cancel is a no-op");
        // Slot is NOT free yet — completion must still be reaped.
        assert_eq!(s.state(id), Some(OpState::Cancelled));
        assert_eq!(s.in_flight(), 1);
        assert_eq!(s.complete(id), Some((OpKind::Send, true)));
        assert_eq!(s.in_flight(), 0, "reaped op is no longer in flight");
        s.release(id);
        assert_eq!(s.state(id), None);
    }

    #[test]
    fn cancel_after_completion_is_noop() {
        // ERROR_NOT_FOUND path: op completed before CancelIoEx landed.
        let mut s = new_slab();
        let id = s.post(OpKind::Recv);
        assert_eq!(s.complete(id), Some((OpKind::Recv, false)));
        assert!(!s.mark_cancelled(id));
        s.release(id);
    }

    #[test]
    fn out_of_range_ids_resolve_to_none_rather_than_panicking() {
        // An OpId can arrive from outside the slab: recovered from a
        // completion, or handed across the Python boundary by
        // cancel_connect. The generation check is meant to reject those,
        // but indexing the chunk vec happened first and panicked.
        let mut s: OpSlab<u32> = OpSlab::new(|| 0);
        let live = s.post(OpKind::Recv);
        let bogus = OpId { index: 10_000_000, generation: 0 };
        assert!(s.get(bogus).is_none());
        assert!(s.get_mut(bogus).is_none());
        assert!(s.state(bogus).is_none());
        assert!(!s.mark_cancelled(bogus));
        // The live op is unaffected by the bogus lookups.
        assert_eq!(s.state(live), Some(OpState::Posted));
        assert!(s.complete(live).is_some());
        s.release(live);
    }

    #[test]
    fn slots_are_pinned_across_growth() {
        let mut s = new_slab();
        let first = s.post(OpKind::Recv);
        let addr_before = std::ptr::from_ref(&s.get(first).unwrap().data) as usize;
        // Force multiple chunk growths.
        let ids: Vec<_> = (0..CHUNK * 3).map(|_| s.post(OpKind::Send)).collect();
        let addr_after = std::ptr::from_ref(&s.get(first).unwrap().data) as usize;
        assert_eq!(addr_before, addr_after, "slot moved during growth (R-037 violation)");
        for id in ids {
            s.complete(id).unwrap();
            s.release(id);
        }
    }

    #[test]
    fn in_flight_ids_reports_posted_and_cancelled() {
        let mut s = new_slab();
        let a = s.post(OpKind::Recv);
        let b = s.post(OpKind::Send);
        let c = s.post(OpKind::Accept);
        s.mark_cancelled(b);
        s.complete(c).unwrap();
        s.release(c);
        let ids = s.in_flight_ids();
        assert_eq!(ids.len(), 2);
        assert!(ids.contains(&a) && ids.contains(&b));
    }

    /// Property test for the OVERLAPPED lifecycle (R-121/R-037): a random
    /// interleaving of post/cancel/complete/release actions never violates
    /// the state machine, never double-frees, and `in_flight` stays exact.
    #[derive(Debug, Clone)]
    enum Action {
        Post,
        Cancel(usize),
        Complete(usize),
        Release(usize),
    }

    fn action_strategy() -> impl Strategy<Value = Action> {
        prop_oneof![
            3 => Just(Action::Post),
            2 => (0usize..64).prop_map(Action::Cancel),
            2 => (0usize..64).prop_map(Action::Complete),
            2 => (0usize..64).prop_map(Action::Release),
        ]
    }

    proptest! {
        #[test]
        fn lifecycle_state_machine_holds(actions in proptest::collection::vec(action_strategy(), 0..500)) {
            let mut s = new_slab();
            let mut live: Vec<(OpId, OpState)> = Vec::new();
            for action in actions {
                match action {
                    Action::Post => {
                        let id = s.post(OpKind::Recv);
                        live.push((id, OpState::Posted));
                    }
                    Action::Cancel(i) => {
                        let idx = i % live.len().max(1);
                        if let Some(entry) = live.get_mut(idx) {
                            let should_cancelio = s.mark_cancelled(entry.0);
                            prop_assert_eq!(should_cancelio, entry.1 == OpState::Posted);
                            if entry.1 == OpState::Posted {
                                entry.1 = OpState::Cancelled;
                            }
                        }
                    }
                    Action::Complete(i) => {
                        let idx = i % live.len().max(1);
                        if let Some(entry) = live.get_mut(idx) {
                            if matches!(entry.1, OpState::Posted | OpState::Cancelled) {
                                let (_, was_cancelled) = s.complete(entry.0).unwrap();
                                prop_assert_eq!(was_cancelled, entry.1 == OpState::Cancelled);
                                entry.1 = OpState::Completed;
                            }
                        }
                    }
                    Action::Release(i) => {
                        if !live.is_empty() {
                            let idx = i % live.len();
                            if live[idx].1 == OpState::Completed {
                                let (id, _) = live.remove(idx);
                                s.release(id);
                                prop_assert!(s.get(id).is_none(), "stale id resolved after release");
                            }
                        }
                    }
                }
                let expected_in_flight =
                    live.iter().filter(|(_, st)| matches!(st, OpState::Posted | OpState::Cancelled)).count();
                prop_assert_eq!(s.in_flight(), expected_in_flight);
                for (id, st) in &live {
                    prop_assert_eq!(s.state(*id), Some(*st));
                }
            }
        }
    }
}

#[cfg(test)]
mod adr25_ptr_screen {
    use super::*;

    fn slab() -> OpSlab<u64> {
        OpSlab::new(|| 0u64)
    }

    #[test]
    fn accepts_pointers_it_handed_out() {
        let mut s = slab();
        let ids: Vec<OpId> = (0..CHUNK * 2 + 5).map(|_| s.post(OpKind::Send)).collect();
        for id in ids {
            let p = (&mut s.get_mut(id).unwrap().data) as *mut u64 as *const u8;
            assert!(s.contains_data_ptr(p), "own data pointer must be recognized");
        }
    }

    #[test]
    fn rejects_foreign_and_misaligned_pointers() {
        let mut s = slab();
        let id = s.post(OpKind::Recv);
        let good = (&mut s.get_mut(id).unwrap().data) as *mut u64 as *const u8;

        // A pointer from another allocation entirely (the cross-process case).
        let other = Box::new(0u64);
        assert!(!s.contains_data_ptr(&*other as *const u64 as *const u8));

        // Inside our chunk but not at a slot's `data` field.
        assert!(!s.contains_data_ptr(unsafe { good.add(1) }));

        // Null, and a wildly out-of-range address.
        assert!(!s.contains_data_ptr(core::ptr::null()));
        assert!(!s.contains_data_ptr(usize::MAX as *const u8));
    }

    #[test]
    fn screens_pointers_across_many_chunks() {
        // Enough chunks that their heap addresses interleave arbitrarily
        // with the order they were created in: the index must stay sorted.
        let mut s = slab();
        let ids: Vec<OpId> = (0..CHUNK * 40).map(|_| s.post(OpKind::Recv)).collect();
        for &id in ids.iter().step_by(37) {
            let p = (&mut s.get_mut(id).unwrap().data) as *mut u64 as *const u8;
            assert!(s.contains_data_ptr(p));
            assert!(!s.contains_data_ptr(unsafe { p.add(1) }), "mid-slot");
        }
        // One past the end of each chunk is never a slot.
        for base in s.by_addr.clone() {
            let end = base + core::mem::size_of::<OpSlot<u64>>() * CHUNK;
            assert!(!s.contains_data_ptr(end as *const u8) || s.by_addr.contains(&end));
        }
        assert!(s.by_addr.windows(2).all(|w| w[0] < w[1]), "index sorted by address");
    }

    #[test]
    fn still_recognizes_slots_after_growth_and_reuse() {
        let mut s = slab();
        let first = s.post(OpKind::Accept);
        let p_first = (&mut s.get_mut(first).unwrap().data) as *mut u64 as *const u8;
        // Force several new chunks; existing slots must stay valid (pinning).
        let more: Vec<OpId> = (0..CHUNK * 3).map(|_| s.post(OpKind::Send)).collect();
        assert!(s.contains_data_ptr(p_first), "growth must not invalidate earlier slots");
        for id in more {
            let p = (&mut s.get_mut(id).unwrap().data) as *mut u64 as *const u8;
            assert!(s.contains_data_ptr(p));
        }
    }

    #[test]
    fn post_with_initializes_and_screens_single_and_multi_chunk() {
        let mut s = slab();
        let (id, slot) = s.post_with(OpKind::Recv);
        slot.data = 0xDEAD_BEEF;
        let ptr = (&slot.data) as *const u64 as *const u8;
        assert_eq!(s.by_addr.len(), 1, "single-chunk fast path");
        assert!(s.contains_data_ptr(ptr));
        assert!(!s.contains_data_ptr(unsafe { ptr.add(1) }));
        assert_eq!(s.get(id).unwrap().data, 0xDEAD_BEEF);
        // Push past one chunk to verify transition into multi-chunk binary search.
        let extra: Vec<OpId> = (0..CHUNK + 2)
            .map(|i| {
                let (eid, eslot) = s.post_with(OpKind::Send);
                eslot.data = i as u64;
                eid
            })
            .collect();
        assert!(s.by_addr.len() >= 2);
        assert!(s.contains_data_ptr(ptr));
        for (i, eid) in extra.into_iter().enumerate() {
            assert_eq!(s.get(eid).unwrap().data, i as u64);
            assert!(s.complete(eid).is_some());
            s.release(eid);
        }
        assert!(s.complete(id).is_some());
        s.release(id);
    }
}
