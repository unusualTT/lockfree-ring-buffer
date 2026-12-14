//! Bounded lock-free single-producer / single-consumer queue.
//!
//! # Design
//!
//! * The buffer holds `capacity` slots, where `capacity` is a power of two
//!   so a position maps to a slot with `pos & mask` instead of a division.
//! * `tail` (next position to write) is written only by the producer and
//!   `head` (next position to read) only by the consumer. Both are
//!   free-running `usize` counters that wrap around; `tail - head` (wrapping)
//!   is the number of items in flight.
//! * A slot's contents are published with a `Release` store of `tail` and
//!   observed with an `Acquire` load of `tail` by the consumer. Symmetrically,
//!   the consumer releases a slot back to the producer with a `Release`
//!   store of `head`, which the producer `Acquire`-loads before reusing it.
//! * Each side keeps a private cached copy of the other side's index and only
//!   re-reads the shared atomic when the cached value says the queue is full
//!   (producer) or empty (consumer). In steady state this avoids touching the
//!   other core's cache line on most operations.
//! * `head` and `tail` live on separate cache lines ([`CachePadded`]).

use crate::cache_padded::CachePadded;
use core::cell::UnsafeCell;
use core::fmt;
use core::mem::MaybeUninit;
use core::ptr;
use core::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// Creates a bounded SPSC queue that can hold at least `capacity` items.
///
/// The capacity is rounded up to the next power of two.
///
/// # Panics
///
/// Panics if `capacity` is zero or rounds up to more than `usize::MAX`.
///
/// # Example
///
/// ```
/// let (mut tx, mut rx) = lockfree_ring_buffer::spsc::channel::<u32>(3);
/// assert_eq!(tx.capacity(), 4);
/// tx.try_push(7).unwrap();
/// assert_eq!(rx.try_pop(), Some(7));
/// ```
pub fn channel<T>(capacity: usize) -> (Producer<T>, Consumer<T>) {
    let capacity = crate::round_capacity(capacity);
    let buffer: Box<[UnsafeCell<MaybeUninit<T>>]> = (0..capacity)
        .map(|_| UnsafeCell::new(MaybeUninit::uninit()))
        .collect();
    let shared = Arc::new(Shared {
        head: CachePadded::new(AtomicUsize::new(0)),
        tail: CachePadded::new(AtomicUsize::new(0)),
        buffer,
        mask: capacity - 1,
    });
    let producer = Producer {
        shared: Arc::clone(&shared),
        tail: 0,
        cached_head: 0,
    };
    let consumer = Consumer {
        shared,
        head: 0,
        cached_tail: 0,
    };
    (producer, consumer)
}

struct Shared<T> {
    /// Next position the consumer will read. Written only by the consumer.
    head: CachePadded<AtomicUsize>,
    /// Next position the producer will write. Written only by the producer.
    tail: CachePadded<AtomicUsize>,
    buffer: Box<[UnsafeCell<MaybeUninit<T>>]>,
    mask: usize,
}

// SAFETY: `Shared` hands out access to each slot to exactly one thread at a
// time (the producer for slots in `[tail, head + cap)`, the consumer for
// slots in `[head, tail)`), with ownership transferred via Acquire/Release on
// `head`/`tail`. Values of `T` therefore move between threads, which requires
// `T: Send`, but are never accessed concurrently, so `T: Sync` is not needed.
unsafe impl<T: Send> Send for Shared<T> {}
// SAFETY: see above.
unsafe impl<T: Send> Sync for Shared<T> {}

impl<T> Shared<T> {
    #[inline]
    fn capacity(&self) -> usize {
        self.mask + 1
    }

    /// Raw pointer to the slot for position `pos`.
    #[inline]
    fn slot(&self, pos: usize) -> *mut T {
        // `UnsafeCell<MaybeUninit<T>>` is `repr(transparent)` over `T`'s
        // storage, so the cast yields a correctly aligned pointer to the slot.
        // `get_unchecked` is avoided: masking already keeps us in bounds.
        UnsafeCell::raw_get(&self.buffer[pos & self.mask]).cast::<T>()
    }

    /// Base pointer to the whole buffer, valid for `capacity` elements.
    #[inline]
    fn base(&self) -> *mut T {
        UnsafeCell::raw_get(self.buffer.as_ptr()).cast::<T>()
    }

    #[inline]
    fn len(&self) -> usize {
        // Load head first: head <= tail always holds, and tail only grows, so
        // reading tail second can never produce an underflowing difference.
        let head = self.head.load(Ordering::Acquire);
        let tail = self.tail.load(Ordering::Acquire);
        tail.wrapping_sub(head)
    }
}

impl<T> Drop for Shared<T> {
    fn drop(&mut self) {
        // Both handles are gone, so we have exclusive access.
        let head = *self.head.get_mut();
        let tail = *self.tail.get_mut();
        let mut pos = head;
        while pos != tail {
            // SAFETY: slots in `[head, tail)` were initialized by the producer
            // and not yet consumed; each is dropped exactly once here.
            unsafe { ptr::drop_in_place(self.slot(pos)) };
            pos = pos.wrapping_add(1);
        }
    }
}

/// The sending half of an SPSC queue. Created by [`channel`].
pub struct Producer<T> {
    shared: Arc<Shared<T>>,
    /// Local copy of `shared.tail`; only this handle ever writes it.
    tail: usize,
    /// Last observed value of `shared.head`. Stale values are conservative:
    /// they can only make the queue look fuller than it is.
    cached_head: usize,
}

/// The receiving half of an SPSC queue. Created by [`channel`].
pub struct Consumer<T> {
    shared: Arc<Shared<T>>,
    /// Local copy of `shared.head`; only this handle ever writes it.
    head: usize,
    /// Last observed value of `shared.tail`. Stale values are conservative:
    /// they can only make the queue look emptier than it is.
    cached_tail: usize,
}

impl<T> Producer<T> {
    /// Free slots according to the cached head, refreshing it if needed so
    /// that at least `want` slots are available (when possible).
    #[inline]
    fn free_slots(&mut self, want: usize) -> usize {
        let cap = self.shared.capacity();
        let mut free = cap - self.tail.wrapping_sub(self.cached_head);
        if free < want {
            // Acquire pairs with the consumer's Release store of `head`: the
            // consumer has finished reading every slot before `head`.
            self.cached_head = self.shared.head.load(Ordering::Acquire);
            free = cap - self.tail.wrapping_sub(self.cached_head);
        }
        free
    }

    /// Attempts to enqueue `value`, returning it back if the queue is full.
    #[inline]
    pub fn try_push(&mut self, value: T) -> Result<(), T> {
        if self.free_slots(1) == 0 {
            return Err(value);
        }
        // SAFETY: there is at least one free slot, so slot `tail` is not
        // owned by the consumer and holds no live value. Only this producer
        // writes slots, and `&mut self` excludes concurrent pushes.
        unsafe { self.shared.slot(self.tail).write(value) };
        self.tail = self.tail.wrapping_add(1);
        // Release publishes the slot write to the consumer.
        self.shared.tail.store(self.tail, Ordering::Release);
        Ok(())
    }

    /// Number of items currently queued (a snapshot; may be stale).
    pub fn len(&self) -> usize {
        self.shared.len()
    }

    /// Returns `true` if no items are queued (a snapshot; may be stale).
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns `true` if the queue is full (a snapshot; may be stale).
    pub fn is_full(&self) -> bool {
        self.len() == self.capacity()
    }

    /// Maximum number of items the queue can hold.
    pub fn capacity(&self) -> usize {
        self.shared.capacity()
    }
}

impl<T: Copy> Producer<T> {
    /// Copies as many items from `items` as fit and returns how many were
    /// enqueued. All copied items are published with a single atomic store.
    pub fn push_slice(&mut self, items: &[T]) -> usize {
        let n = self.free_slots(items.len()).min(items.len());
        if n == 0 {
            return 0;
        }
        let cap = self.shared.capacity();
        let start = self.tail & self.shared.mask;
        let first = n.min(cap - start);
        let base = self.shared.base();
        // SAFETY: the `n` slots starting at `tail` are free (checked above)
        // and split into at most two contiguous runs: `[start, start+first)`
        // and `[0, n-first)`, both within the buffer. `T: Copy`, so a bitwise
        // copy is a valid move and nothing needs dropping. The source slice
        // cannot overlap the buffer, which is owned by the queue.
        unsafe {
            ptr::copy_nonoverlapping(items.as_ptr(), base.add(start), first);
            ptr::copy_nonoverlapping(items.as_ptr().add(first), base, n - first);
        }
        self.tail = self.tail.wrapping_add(n);
        self.shared.tail.store(self.tail, Ordering::Release);
        n
    }
}

impl<T> Consumer<T> {
    /// Items available according to the cached tail, refreshing it if fewer
    /// than `want` appear to be available.
    #[inline]
    fn available(&mut self, want: usize) -> usize {
        let mut avail = self.cached_tail.wrapping_sub(self.head);
        if avail < want {
            // Acquire pairs with the producer's Release store of `tail`: every
            // slot before `tail` is fully written.
            self.cached_tail = self.shared.tail.load(Ordering::Acquire);
            avail = self.cached_tail.wrapping_sub(self.head);
        }
        avail
    }

    /// Attempts to dequeue the oldest item. Returns `None` if empty.
    #[inline]
    pub fn try_pop(&mut self) -> Option<T> {
        if self.available(1) == 0 {
            return None;
        }
        // SAFETY: slot `head` lies in `[head, tail)`, so it was initialized by
        // the producer (made visible by the Acquire load of `tail`) and has
        // not been read yet. Reading moves the value out; advancing `head`
        // below ensures it is never read or dropped again.
        let value = unsafe { self.shared.slot(self.head).read() };
        self.head = self.head.wrapping_add(1);
        // Release hands the slot back to the producer only after the read.
        self.shared.head.store(self.head, Ordering::Release);
        Some(value)
    }

    /// Number of items currently queued (a snapshot; may be stale).
    pub fn len(&self) -> usize {
        self.shared.len()
    }

    /// Returns `true` if no items are queued (a snapshot; may be stale).
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Maximum number of items the queue can hold.
    pub fn capacity(&self) -> usize {
        self.shared.capacity()
    }
}

impl<T: Copy> Consumer<T> {
    /// Copies up to `out.len()` items into `out` and returns how many were
    /// dequeued. All slots are released with a single atomic store.
    pub fn pop_batch(&mut self, out: &mut [T]) -> usize {
        let n = self.available(out.len()).min(out.len());
        if n == 0 {
            return 0;
        }
        let cap = self.shared.capacity();
        let start = self.head & self.shared.mask;
        let first = n.min(cap - start);
        let base = self.shared.base();
        // SAFETY: the `n` slots starting at `head` are initialized and owned
        // by the consumer (checked above), forming at most two contiguous runs
        // inside the buffer. `out` is a distinct `&mut` slice of length >= n.
        unsafe {
            ptr::copy_nonoverlapping(base.add(start), out.as_mut_ptr(), first);
            ptr::copy_nonoverlapping(base, out.as_mut_ptr().add(first), n - first);
        }
        self.head = self.head.wrapping_add(n);
        self.shared.head.store(self.head, Ordering::Release);
        n
    }
}

impl<T> fmt::Debug for Producer<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Producer")
            .field("len", &self.len())
            .field("capacity", &self.capacity())
            .finish()
    }
}

impl<T> fmt::Debug for Consumer<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Consumer")
            .field("len", &self.len())
            .field("capacity", &self.capacity())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[test]
    fn capacity_is_rounded_to_power_of_two() {
        for (req, cap) in [(1, 1), (2, 2), (3, 4), (5, 8), (1000, 1024), (1024, 1024)] {
            let (tx, rx) = channel::<u8>(req);
            assert_eq!(tx.capacity(), cap);
            assert_eq!(rx.capacity(), cap);
        }
    }

    #[test]
    #[should_panic(expected = "non-zero")]
    fn zero_capacity_panics() {
        let _ = channel::<u8>(0);
    }

    #[test]
    fn fill_and_drain() {
        let (mut tx, mut rx) = channel(8);
        assert!(rx.is_empty());
        for i in 0..8 {
            tx.try_push(i).unwrap();
        }
        assert!(tx.is_full());
        assert_eq!(tx.try_push(99), Err(99));
        assert_eq!(rx.len(), 8);
        for i in 0..8 {
            assert_eq!(rx.try_pop(), Some(i));
        }
        assert_eq!(rx.try_pop(), None);
        assert!(tx.is_empty());
    }

    #[test]
    fn wraparound_preserves_order() {
        let (mut tx, mut rx) = channel(4);
        let mut next_in = 0u32;
        let mut next_out = 0u32;
        // Interleave pushes and pops so positions wrap many times.
        for round in 0..1000 {
            for _ in 0..(round % 4 + 1) {
                if tx.try_push(next_in).is_ok() {
                    next_in += 1;
                }
            }
            for _ in 0..(round % 3 + 1) {
                if let Some(v) = rx.try_pop() {
                    assert_eq!(v, next_out);
                    next_out += 1;
                }
            }
        }
        while let Some(v) = rx.try_pop() {
            assert_eq!(v, next_out);
            next_out += 1;
        }
        assert_eq!(next_in, next_out);
    }

    #[test]
    fn index_counters_wrap_around_usize() {
        let (mut tx, mut rx) = channel(4);
        // Start both sides just below usize::MAX to exercise wrapping math.
        let start = usize::MAX - 2;
        tx.tail = start;
        tx.cached_head = start;
        rx.head = start;
        rx.cached_tail = start;
        tx.shared.head.store(start, Ordering::Relaxed);
        tx.shared.tail.store(start, Ordering::Relaxed);
        for i in 0..20 {
            tx.try_push(i).unwrap();
            tx.try_push(i + 100).unwrap();
            assert_eq!(rx.len(), 2);
            assert_eq!(rx.try_pop(), Some(i));
            assert_eq!(rx.try_pop(), Some(i + 100));
        }
    }

    #[test]
    fn batch_ops_wrap() {
        let (mut tx, mut rx) = channel::<u16>(8);
        let mut out = [0u16; 8];
        // Move the indices to the middle of the buffer first.
        assert_eq!(tx.push_slice(&[1, 2, 3, 4, 5]), 5);
        assert_eq!(rx.pop_batch(&mut out[..5]), 5);
        // This push straddles the end of the buffer.
        let data: Vec<u16> = (10..20).collect();
        assert_eq!(tx.push_slice(&data), 8);
        assert_eq!(tx.push_slice(&data), 0);
        assert_eq!(rx.pop_batch(&mut out[..3]), 3);
        assert_eq!(&out[..3], &[10, 11, 12]);
        assert_eq!(rx.pop_batch(&mut out), 5);
        assert_eq!(&out[..5], &[13, 14, 15, 16, 17]);
        assert_eq!(rx.pop_batch(&mut out), 0);
    }

    #[derive(Debug)]
    struct DropCounter(Arc<AtomicUsize>);

    impl Drop for DropCounter {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn remaining_items_are_dropped_exactly_once() {
        let drops = Arc::new(AtomicUsize::new(0));
        let (mut tx, mut rx) = channel(8);
        for _ in 0..6 {
            tx.try_push(DropCounter(drops.clone())).unwrap();
        }
        drop(rx.try_pop()); // 1 popped and dropped by the caller
        drop(rx.try_pop()); // 2
        assert_eq!(drops.load(Ordering::Relaxed), 2);
        drop(tx);
        assert_eq!(drops.load(Ordering::Relaxed), 2);
        drop(rx); // the 4 remaining items are dropped with the buffer
        assert_eq!(drops.load(Ordering::Relaxed), 6);
    }

    #[test]
    fn rejected_push_returns_value_without_dropping() {
        let drops = Arc::new(AtomicUsize::new(0));
        let (mut tx, _rx) = channel(1);
        tx.try_push(DropCounter(drops.clone())).unwrap();
        let back = tx.try_push(DropCounter(drops.clone())).unwrap_err();
        assert_eq!(drops.load(Ordering::Relaxed), 0);
        drop(back);
        assert_eq!(drops.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn heap_values_and_zero_sized_types() {
        let (mut tx, mut rx) = channel(2);
        tx.try_push(String::from("a")).unwrap();
        tx.try_push(String::from("b")).unwrap();
        assert_eq!(rx.try_pop().as_deref(), Some("a"));
        drop((tx, rx)); // "b" must be freed (checked under Miri)

        let (mut tx, mut rx) = channel::<()>(2);
        tx.try_push(()).unwrap();
        tx.try_push(()).unwrap();
        assert!(tx.try_push(()).is_err());
        assert_eq!(rx.try_pop(), Some(()));
    }

    #[test]
    fn handles_are_send() {
        fn assert_send<T: Send>() {}
        assert_send::<Producer<String>>();
        assert_send::<Consumer<String>>();
    }
}
