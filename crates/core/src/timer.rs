//! Native timer heap (R-053).
//!
//! A 4-ary min-heap keyed on `u64` ticks (nanoseconds since loop epoch).
//! No Python objects are touched by the heap itself: each entry carries an
//! opaque payload `T` (the binding layer's timer handle) that answers
//! [`TimerPayload::is_cancelled`].
//!
//! Cancellation is read straight off the payload rather than through a
//! separately allocated, reference-counted token. The heap used to hold an
//! `Arc<AtomicBool>` per entry, which cost every `call_later` a heap
//! allocation plus four atomic read-modify-writes (two `Arc` clones and two
//! drops) -- on the single hottest timer path, for a flag the handle object
//! already carries.
//!
//! Cancelled entries stay in the heap as tombstones until they surface or
//! until compaction removes them. Compaction runs when tombstones exceed
//! 50% of the heap (R-053). The binding layer reports cancellations through
//! [`TimerHeap::note_cancelled`]; it only does so for a payload that is
//! still scheduled (see [`TimerPayload::mark_unscheduled`]), so cancelling
//! a timer that already fired costs the heap nothing.

use crate::time::Ticks;

/// What the heap needs to know about a scheduled payload.
pub trait TimerPayload {
    /// True once the timer was cancelled; the heap treats the entry as a
    /// tombstone from then on.
    fn is_cancelled(&self) -> bool;

    /// The payload just left the heap -- popped because it expired, or
    /// discarded as a tombstone. Lets the binding layer track asyncio's
    /// `TimerHandle._scheduled` so a later `cancel()` knows there is no
    /// tombstone to account for.
    #[inline]
    fn mark_unscheduled(&self) {}
}

struct Entry<T> {
    deadline: Ticks,
    /// Tie-breaker preserving FIFO order among equal deadlines, as asyncio
    /// semantics require for `call_at` with identical times.
    seq: u64,
    payload: T,
}

impl<T> Entry<T> {
    #[inline(always)]
    fn key(&self) -> (Ticks, u64) {
        (self.deadline, self.seq)
    }
}

const ARITY: usize = 4;

/// The capacity [`TimerHeap::release_excess_capacity`] always leaves: a
/// loop's everyday timers never reallocate.
pub const RETAINED_CAPACITY: usize = 1024;

/// The capacity to shrink a container of `len` items and `capacity` slots
/// to, if any: twice its length (at least [`RETAINED_CAPACITY`]), once
/// its capacity is more than four times that. See
/// [`TimerHeap::release_excess_capacity`]; the reactor applies the same
/// rule to its queue of expired timers, which a burst grows the same way.
#[inline]
pub fn excess_capacity_target(len: usize, capacity: usize) -> Option<usize> {
    let keep = len.saturating_mul(2).max(RETAINED_CAPACITY);
    (capacity / 4 > keep).then_some(keep)
}

pub struct TimerHeap<T> {
    entries: Vec<Entry<T>>,
    seq: u64,
    /// Number of entries believed cancelled. Maintained lazily: incremented
    /// by `note_cancelled`, decremented as tombstones surface, recomputed
    /// (to zero) by compaction.
    tombstones: usize,
    /// Payloads of removed tombstones. The heap NEVER drops a payload
    /// itself: payloads may be Python references whose decref can run
    /// arbitrary code (`__del__`/GC), which the binding layer must only do
    /// outside its state critical section. Collected via `take_graveyard`.
    graveyard: Vec<T>,
}

impl<T: TimerPayload> Default for TimerHeap<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: TimerPayload> TimerHeap<T> {
    pub fn new() -> Self {
        TimerHeap { entries: Vec::new(), seq: 0, tombstones: 0, graveyard: Vec::new() }
    }

    /// Take ownership of all tombstoned payloads removed so far, so the
    /// caller can drop them at a safe point (see `graveyard` field docs).
    pub fn take_graveyard(&mut self) -> Vec<T> {
        std::mem::take(&mut self.graveyard)
    }

    #[inline]
    pub fn has_graveyard(&self) -> bool {
        !self.graveyard.is_empty()
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Schedule `payload` at `deadline`.
    pub fn schedule(&mut self, deadline: Ticks, payload: T) {
        let seq = self.seq;
        self.seq += 1;
        self.entries.push(Entry { deadline, seq, payload });
        self.sift_up(self.entries.len() - 1);
    }

    /// Record `n` cancellations of still-scheduled payloads so the tombstone
    /// ratio can be tracked without scanning. Triggers compaction when
    /// tombstones exceed 50% of the heap (R-053).
    pub fn note_cancelled(&mut self, n: usize) {
        self.tombstones = self.tombstones.saturating_add(n);
        if self.tombstones * 2 > self.entries.len() {
            self.compact();
        }
    }

    /// Deadline of the earliest live (non-tombstone) entry.
    /// Pops tombstones from the top as a side effect.
    #[inline]
    pub fn next_deadline(&mut self) -> Option<Ticks> {
        self.drop_cancelled_top();
        self.entries.first().map(|e| e.deadline)
    }

    /// Every scheduled payload, in no particular order (GC traversal
    /// support; tombstones included).
    pub fn iter(&self) -> impl Iterator<Item = &T> {
        self.entries.iter().map(|e| &e.payload)
    }

    /// Deadline at the top without discarding tombstones (may be a
    /// cancelled entry's: callers use it only as a cheap lower bound).
    #[inline]
    pub fn peek_deadline(&self) -> Option<Ticks> {
        self.entries.first().map(|e| e.deadline)
    }

    /// Pop the earliest live entry if its deadline is <= `now`.
    pub fn pop_expired(&mut self, now: Ticks) -> Option<T> {
        loop {
            let first = self.entries.first()?;
            if first.deadline > now {
                // A cancelled entry above `now` is left for later: it is
                // removed when it surfaces or by compaction.
                return None;
            }
            let entry = self.pop_top();
            entry.payload.mark_unscheduled();
            if !entry.payload.is_cancelled() {
                return Some(entry.payload);
            }
            self.graveyard.push(entry.payload);
            self.saturating_dec_tombstones();
        }
    }

    fn drop_cancelled_top(&mut self) {
        while let Some(first) = self.entries.first() {
            if !first.payload.is_cancelled() {
                return;
            }
            let entry = self.pop_top();
            entry.payload.mark_unscheduled();
            self.graveyard.push(entry.payload);
            self.saturating_dec_tombstones();
        }
    }

    #[inline]
    fn saturating_dec_tombstones(&mut self) {
        self.tombstones = self.tombstones.saturating_sub(1);
    }

    /// Remove every entry, in no particular order (loop close). Payloads
    /// are handed back; the caller drops them outside its critical section.
    pub fn drain_all(&mut self) -> Vec<T> {
        let mut out: Vec<T> = Vec::with_capacity(self.entries.len() + self.graveyard.len());
        for e in self.entries.drain(..) {
            e.payload.mark_unscheduled();
            out.push(e.payload);
        }
        out.append(&mut self.graveyard);
        self.tombstones = 0;
        out
    }

    /// Rebuild the heap without tombstoned entries.
    fn compact(&mut self) {
        let mut live = 0usize;
        // In-place partition: no second allocation, and live entries keep
        // their relative order (the heap is rebuilt below regardless).
        for i in 0..self.entries.len() {
            if self.entries[i].payload.is_cancelled() {
                continue;
            }
            self.entries.swap(live, i);
            live += 1;
        }
        for e in self.entries.drain(live..) {
            e.payload.mark_unscheduled();
            self.graveyard.push(e.payload);
        }
        self.tombstones = 0;
        // Floyd heap construction: sift down from the last parent.
        if self.entries.len() > 1 {
            let last_parent = (self.entries.len() - 2) / ARITY;
            for i in (0..=last_parent).rev() {
                self.sift_down(i);
            }
        }
        self.release_excess_capacity();
    }

    /// Give back the capacity a burst left behind, once the heap is far
    /// smaller than it: a Vec never shrinks on its own, so a million timers
    /// scheduled and cancelled (or fired) once kept their ~40 MB of entries
    /// for the life of the loop. Leaves twice the current length (at least
    /// [`RETAINED_CAPACITY`]), so a heap that refills to its usual size
    /// does not reallocate, and acts only past four times that, so a heap
    /// oscillating around one size never shrinks and regrows. A capacity
    /// compare when there is nothing to do; the reactor calls it after
    /// firing timers, which empties a heap without ever compacting it.
    #[inline]
    pub fn release_excess_capacity(&mut self) {
        if let Some(keep) = excess_capacity_target(self.entries.len(), self.entries.capacity()) {
            self.entries.shrink_to(keep);
        }
    }

    fn pop_top(&mut self) -> Entry<T> {
        let last = self.entries.pop().expect("pop_top on empty TimerHeap");
        if self.entries.is_empty() {
            return last;
        }
        // SAFETY: `self.entries` is non-empty, so index 0 is valid. We read out
        // the root and immediately fill slot 0 via `Hole` (whose Drop writes
        // `last` into the final hole position).
        unsafe {
            let top = std::ptr::read(self.entries.as_ptr());
            if self.entries.len() > 1 {
                let hole = Hole::from_element(&mut self.entries, 0, last);
                sift_down_hole(hole);
            } else {
                std::ptr::write(self.entries.as_mut_ptr(), last);
            }
            top
        }
    }

    fn sift_up(&mut self, i: usize) {
        if i == 0 {
            return;
        }
        // Fast check: often the newly scheduled timer has a later deadline
        // than its parent (e.g. monotonic deadlines), so avoid constructing
        // the hole altogether when already in heap order.
        let parent = (i - 1) / ARITY;
        if self.entries[i].key() >= self.entries[parent].key() {
            return;
        }
        let mut hole = Hole::new(&mut self.entries, i);
        let key = hole.elt.key();
        hole.move_to(parent);
        while hole.pos > 0 {
            let p = (hole.pos - 1) / ARITY;
            if key < hole.get(p).key() {
                hole.move_to(p);
            } else {
                break;
            }
        }
    }

    fn sift_down(&mut self, i: usize) {
        if i * ARITY + 1 >= self.entries.len() {
            return;
        }
        let hole = Hole::new(&mut self.entries, i);
        sift_down_hole(hole);
    }

    /// The cancelled entries the heap believes it holds.
    #[cfg(test)]
    pub(crate) fn tombstones_for_test(&self) -> usize {
        self.tombstones
    }

    #[cfg(test)]
    pub(crate) fn capacity_for_test(&self) -> usize {
        self.entries.capacity()
    }

    #[cfg(test)]
    fn is_valid_heap(&self) -> bool {
        (1..self.entries.len()).all(|i| self.entries[i].key() >= self.entries[(i - 1) / ARITY].key())
    }
}

/// Panic-safe hole guard for sifting a 4-ary heap without swap traffic.
/// Moves one `Entry<T>` per level instead of three.
struct Hole<'a, T> {
    data: &'a mut [Entry<T>],
    elt: std::mem::ManuallyDrop<Entry<T>>,
    pos: usize,
}

impl<'a, T> Hole<'a, T> {
    #[inline]
    fn new(data: &'a mut [Entry<T>], pos: usize) -> Self {
        debug_assert!(pos < data.len());
        // SAFETY: `pos < data.len()`. `Drop` restores an initialized value to
        // `data[self.pos]` even on unwind.
        let elt = unsafe { std::ptr::read(data.as_ptr().add(pos)) };
        Hole { data, elt: std::mem::ManuallyDrop::new(elt), pos }
    }

    /// Create a hole over an already-vacated slot `pos` (caller has moved
    /// the original element out of `data[pos]`).
    #[inline]
    unsafe fn from_element(data: &'a mut [Entry<T>], pos: usize, elt: Entry<T>) -> Self {
        debug_assert!(pos < data.len());
        Hole { data, elt: std::mem::ManuallyDrop::new(elt), pos }
    }

    #[inline(always)]
    fn get(&self, index: usize) -> &Entry<T> {
        debug_assert!(index < self.data.len() && index != self.pos);
        // SAFETY: caller ensures `index < self.data.len()` and `index != self.pos`.
        unsafe { self.data.get_unchecked(index) }
    }

    #[inline(always)]
    fn move_to(&mut self, index: usize) {
        debug_assert!(index < self.data.len() && index != self.pos);
        // SAFETY: `index` and `self.pos` are distinct in-bounds indices;
        // derive both pointers from one `as_mut_ptr()` to satisfy Stacked Borrows.
        unsafe {
            let base = self.data.as_mut_ptr();
            std::ptr::copy_nonoverlapping(base.add(index), base.add(self.pos), 1);
        }
        self.pos = index;
    }
}

impl<T> Drop for Hole<'_, T> {
    #[inline]
    fn drop(&mut self) {
        // SAFETY: `self.pos < self.data.len()` and `self.elt` is valid until drop.
        unsafe {
            let dst = self.data.as_mut_ptr().add(self.pos);
            std::ptr::copy_nonoverlapping(&*self.elt, dst, 1);
        }
    }
}

#[inline]
fn sift_down_hole<T>(mut hole: Hole<'_, T>) {
    let len = hole.data.len();
    let key = hole.elt.key();
    loop {
        let first = hole.pos * ARITY + 1;
        if first >= len {
            break;
        }
        let min_child = if first + 4 <= len {
            // Unrolled 4-way tournament: 2 comparison levels instead of 4 serial
            // branches, exposing ILP across the 4 contiguous children.
            let m01 = if hole.get(first).key() < hole.get(first + 1).key() { first } else { first + 1 };
            let m23 =
                if hole.get(first + 2).key() < hole.get(first + 3).key() { first + 2 } else { first + 3 };
            if hole.get(m01).key() < hole.get(m23).key() {
                m01
            } else {
                m23
            }
        } else {
            let mut m = first;
            let mut m_key = hole.get(first).key();
            for c in (first + 1)..len {
                let ck = hole.get(c).key();
                if ck < m_key {
                    m = c;
                    m_key = ck;
                }
            }
            m
        };
        if hole.get(min_child).key() < key {
            hole.move_to(min_child);
        } else {
            break;
        }
    }
}

/// A plain payload for tests and Python-free users: a value plus a shared
/// cancellation flag.
#[cfg(test)]
pub mod testing {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    #[derive(Clone, Debug)]
    pub struct Tok<V> {
        pub value: V,
        pub cancelled: Arc<AtomicBool>,
        pub scheduled: Arc<AtomicBool>,
    }

    impl<V> Tok<V> {
        pub fn new(value: V) -> Self {
            Tok {
                value,
                cancelled: Arc::new(AtomicBool::new(false)),
                scheduled: Arc::new(AtomicBool::new(true)),
            }
        }

        /// Returns whether the token was still scheduled (i.e. whether the
        /// heap must be told about a new tombstone).
        pub fn cancel(&self) -> bool {
            self.cancelled.store(true, Ordering::Relaxed);
            self.scheduled.load(Ordering::Relaxed)
        }
    }

    impl<V> super::TimerPayload for Tok<V> {
        fn is_cancelled(&self) -> bool {
            self.cancelled.load(Ordering::Relaxed)
        }

        fn mark_unscheduled(&self) {
            self.scheduled.store(false, Ordering::Relaxed);
        }
    }

    impl<V: PartialEq> PartialEq for Tok<V> {
        fn eq(&self, other: &Self) -> bool {
            self.value == other.value
        }
    }
}

#[cfg(test)]
mod tests {
    use super::testing::Tok;
    use super::*;
    use proptest::prelude::*;

    fn vals<V: Clone>(v: Vec<Tok<V>>) -> Vec<V> {
        v.into_iter().map(|t| t.value).collect()
    }

    fn drain<V: Clone>(h: &mut TimerHeap<Tok<V>>) -> Vec<V> {
        let mut out = Vec::new();
        while let Some(v) = h.pop_expired(u64::MAX) {
            out.push(v.value);
        }
        out
    }

    #[test]
    fn pops_in_deadline_order() {
        let mut h = TimerHeap::new();
        for &d in &[50u64, 10, 30, 20, 40] {
            h.schedule(d, Tok::new(d));
        }
        assert_eq!(drain(&mut h), vec![10, 20, 30, 40, 50]);
    }

    #[test]
    fn fifo_for_equal_deadlines() {
        let mut h = TimerHeap::new();
        for i in 0..10u64 {
            h.schedule(7, Tok::new(i));
        }
        assert_eq!(drain(&mut h), (0..10).collect::<Vec<_>>());
    }

    #[test]
    fn respects_now_boundary() {
        let mut h = TimerHeap::new();
        h.schedule(10, Tok::new("early"));
        h.schedule(20, Tok::new("late"));
        assert_eq!(h.pop_expired(15).map(|t| t.value), Some("early"));
        assert!(h.pop_expired(15).is_none());
        assert_eq!(h.next_deadline(), Some(20));
    }

    #[test]
    fn cancelled_entries_are_skipped() {
        let mut h = TimerHeap::new();
        let t1 = Tok::new(1);
        h.schedule(10, t1.clone());
        h.schedule(20, Tok::new(2));
        assert!(t1.cancel());
        h.note_cancelled(1);
        assert_eq!(drain(&mut h), vec![2]);
    }

    #[test]
    fn popping_marks_unscheduled() {
        let mut h = TimerHeap::new();
        let t = Tok::new(1);
        h.schedule(10, t.clone());
        assert!(t.scheduled.load(std::sync::atomic::Ordering::Relaxed));
        assert_eq!(h.pop_expired(10).map(|t| t.value), Some(1));
        // A cancel after firing must not be reported as a new tombstone.
        assert!(!t.cancel(), "fired timer still claims to be scheduled");
    }

    #[test]
    fn graveyard_receives_every_discarded_payload() {
        let mut h = TimerHeap::new();
        let tokens: Vec<_> = (0..20u64).map(Tok::new).collect();
        for (i, t) in tokens.iter().enumerate() {
            h.schedule(i as u64, t.clone());
        }
        for t in tokens.iter().take(15) {
            if t.cancel() {
                h.note_cancelled(1); // trips compaction past 50%
            }
        }
        assert_eq!(drain(&mut h), (15..20).collect::<Vec<_>>());
        let mut dead = vals(h.take_graveyard());
        dead.sort();
        assert_eq!(dead, (0..15).collect::<Vec<_>>(), "no payload may be silently dropped");
        assert!(h.take_graveyard().is_empty());
    }

    #[test]
    fn compaction_removes_tombstones() {
        let mut h = TimerHeap::new();
        let tokens: Vec<_> = (0..100u64).map(Tok::new).collect();
        for (i, t) in tokens.iter().enumerate() {
            h.schedule(i as u64, t.clone());
        }
        // Cancel 60% — compaction must trip at >50%. It fires at the 51st
        // cancel (51 tombstones of 100), dropping the heap to 49 live
        // entries; the remaining 9 cancels re-accumulate as tombstones
        // (9/49 < 50%), so the post-cancel length is at most 49.
        for t in tokens.iter().take(60) {
            if t.cancel() {
                h.note_cancelled(1);
            }
        }
        assert!(h.len() <= 49, "tombstones not compacted: len={}", h.len());
        assert_eq!(h.take_graveyard().len(), 51, "compaction payloads routed to graveyard");
        assert_eq!(drain(&mut h), (60..100).collect::<Vec<_>>());
    }

    #[test]
    fn drain_all_returns_everything() {
        let mut h = TimerHeap::new();
        for i in 0..10u64 {
            h.schedule(i, Tok::new(i));
        }
        let t = Tok::new(99);
        h.schedule(5, t.clone());
        t.cancel();
        let _ = h.next_deadline(); // nothing surfaced yet (top is live)
        let mut all = vals(h.drain_all());
        all.sort();
        assert_eq!(all.len(), 11);
        assert!(h.is_empty());
        assert!(!t.scheduled.load(std::sync::atomic::Ordering::Relaxed));
    }

    /// A burst scheduled and cancelled gives its capacity back when it
    /// is compacted away, rather than holding its peak for good.
    #[cfg_attr(miri, ignore = "safe code only, and a heap this size takes Miri minutes")]
    #[test]
    fn compaction_releases_a_bursts_capacity() {
        let mut h = TimerHeap::new();
        let tokens: Vec<_> = (0..20_000u64).map(Tok::new).collect();
        for t in &tokens {
            h.schedule(3600, t.clone());
        }
        assert!(h.capacity_for_test() >= 20_000);
        for t in &tokens {
            if t.cancel() {
                h.note_cancelled(1);
            }
        }
        assert_eq!(h.len(), 0);
        assert!(h.capacity_for_test() <= 4 * RETAINED_CAPACITY, "kept {}", h.capacity_for_test());
        assert_eq!(h.take_graveyard().len(), 20_000);
    }

    /// Fired rather than cancelled, the heap never compacts: the explicit
    /// release (the reactor's, after firing) shrinks it.
    #[cfg_attr(miri, ignore = "safe code only, and a heap this size takes Miri minutes")]
    #[test]
    fn a_drained_heap_releases_its_capacity() {
        let mut h = TimerHeap::new();
        for i in 0..20_000u64 {
            h.schedule(i, Tok::new(i));
        }
        assert_eq!(drain(&mut h).len(), 20_000);
        assert!(h.capacity_for_test() >= 20_000);
        h.release_excess_capacity();
        assert!(h.capacity_for_test() <= 4 * RETAINED_CAPACITY, "kept {}", h.capacity_for_test());
        // Still a working heap afterwards.
        h.schedule(2, Tok::new(2));
        h.schedule(1, Tok::new(1));
        assert_eq!(drain(&mut h), vec![1, 2]);
    }

    /// Never below the everyday capacity, and not at all while the heap is
    /// within a factor of the size it grew to: no shrink/regrow churn.
    #[cfg_attr(miri, ignore = "safe code only, and a heap this size takes Miri minutes")]
    #[test]
    fn capacity_is_kept_for_a_heap_near_its_size() {
        let mut h = TimerHeap::new();
        for i in 0..20_000u64 {
            h.schedule(i, Tok::new(i));
        }
        while h.len() > 5_000 {
            h.pop_expired(u64::MAX);
        }
        let cap = h.capacity_for_test();
        h.release_excess_capacity();
        assert_eq!(h.capacity_for_test(), cap, "5000 of {cap}: within the factor");
        let mut small = TimerHeap::new();
        for i in 0..3_000u64 {
            small.schedule(i, Tok::new(i));
        }
        drain(&mut small);
        let cap = small.capacity_for_test();
        small.release_excess_capacity();
        assert_eq!(small.capacity_for_test(), cap, "4096 is not past four times the floor");
        assert_eq!(excess_capacity_target(0, 1 << 20), Some(RETAINED_CAPACITY));
        assert_eq!(excess_capacity_target(10_000, 1 << 20), Some(20_000));
        assert_eq!(excess_capacity_target(10_000, 80_000), None);
        assert_eq!(excess_capacity_target(0, 4 * RETAINED_CAPACITY), None);
    }

    proptest! {
        /// Property (R-121): for any interleaving of schedules and cancels,
        /// pops surface exactly the non-cancelled payloads in
        /// (deadline, insertion) order, and the heap invariant holds.
        #[test]
        fn heap_order_and_cancel_correct(
            ops in proptest::collection::vec((0u64..1000, proptest::bool::weighted(0.3)), 0..300)
        ) {
            let mut h = TimerHeap::new();
            let mut expected = Vec::new();
            for (i, &(deadline, cancel)) in ops.iter().enumerate() {
                let tok = Tok::new((deadline, i));
                h.schedule(deadline, tok.clone());
                if cancel {
                    if tok.cancel() {
                        h.note_cancelled(1);
                    }
                } else {
                    expected.push((deadline, i));
                }
                prop_assert!(h.is_valid_heap());
            }
            expected.sort();
            prop_assert_eq!(drain(&mut h), expected);
        }

        /// Interleaved pops and cancels: tombstone accounting never
        /// discards a live timer, whatever order things happen in.
        #[test]
        fn interleaved_pop_and_cancel(
            ops in proptest::collection::vec((0u64..200, 0u8..3), 0..400)
        ) {
            let mut h = TimerHeap::new();
            let mut live: Vec<Tok<u64>> = Vec::new();
            let mut now = 0u64;
            let mut fired: Vec<u64> = Vec::new();
            let mut cancelled: std::collections::HashSet<u64> = Default::default();
            for (i, &(d, action)) in ops.iter().enumerate() {
                match action {
                    0 => {
                        let t = Tok::new(i as u64);
                        h.schedule(now + d, t.clone());
                        live.push(t);
                    }
                    1 if !live.is_empty() => {
                        // `live` only ever holds still-scheduled tokens, so
                        // this cancel must win: the timer may never fire.
                        let t = live.remove(d as usize % live.len());
                        prop_assert!(t.cancel(), "live token not scheduled");
                        h.note_cancelled(1);
                        cancelled.insert(t.value);
                    }
                    _ => {
                        now += d;
                        while let Some(t) = h.pop_expired(now) {
                            fired.push(t.value);
                        }
                        live.retain(|t| t.scheduled.load(std::sync::atomic::Ordering::Relaxed));
                    }
                }
                prop_assert!(h.is_valid_heap());
            }
            for v in &fired {
                prop_assert!(!cancelled.contains(v), "cancelled timer {} fired", v);
            }
            while let Some(t) = h.pop_expired(u64::MAX) {
                prop_assert!(!cancelled.contains(&t.value));
                fired.push(t.value);
            }
            let total: usize = fired.len() + cancelled.len();
            let scheduled = ops.iter().filter(|(_, a)| *a == 0).count();
            prop_assert_eq!(total, scheduled);
        }
    }

    #[test]
    fn hole_sift_boundary_arities_and_fifo() {
        // Exercise every heap size from 1..=26 so sift_down_hole hits 0, 1, 2,
        // 3, and full-4 child layouts, and sift_up hits both early-out and
        // multi-level bubble-up.
        for n in 1u64..=26 {
            // Descending deadlines force sift_up to root on every insert.
            let mut h = TimerHeap::new();
            for i in 0..n {
                h.schedule(n - i, Tok::new(n - i));
                assert!(h.is_valid_heap());
            }
            let got = drain(&mut h);
            assert_eq!(got, (1..=n).collect::<Vec<_>>(), "descending n={n}");

            // Ascending deadlines hit sift_up early-out on every insert.
            let mut h = TimerHeap::new();
            for i in 1..=n {
                h.schedule(i, Tok::new(i));
                assert!(h.is_valid_heap());
            }
            assert_eq!(drain(&mut h), (1..=n).collect::<Vec<_>>(), "ascending n={n}");

            // Equal deadlines must pop in strict insertion (seq) order.
            let mut h = TimerHeap::new();
            for i in 0..n {
                h.schedule(42, Tok::new(i));
                assert!(h.is_valid_heap());
            }
            assert_eq!(drain(&mut h), (0..n).collect::<Vec<_>>(), "equal n={n}");
        }
    }
}
