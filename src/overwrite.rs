//! Lossy single-producer / single-consumer ring that never blocks the
//! producer.
//!
//! When the ring is full, [`Producer::push`] overwrites the oldest entry.
//! This is the behaviour telemetry usually wants: a slow or stalled consumer
//! must never back-pressure the hot path, and recent samples are more useful
//! than old ones.
//!
//! # How lapping is detected
//!
//! Every write gets a monotonically increasing 64-bit position `p`, stored in
//! slot `p & mask`. Each slot carries a sequence number used seqlock-style:
//!
//! | slot `seq`  | meaning                                   |
//! |-------------|-------------------------------------------|
//! | `0`         | never written                             |
//! | `2p + 1`    | write of position `p` in progress         |
//! | `2p + 2`    | holds the completed value for position `p` |
//!
//! The writer stores the odd value, a `Release` fence, the payload, then the
//! even value with `Release`, and finally publishes `tail = p + 1`.
//!
//! The reader, wanting position `r`, loads `seq` with `Acquire`, copies the
//! payload, issues an `Acquire` fence and re-loads `seq`. The copy is valid
//! only if both loads returned `2r + 2`. If `seq` belongs to a newer position
//! `q`, the reader was lapped: positions `r ..= q - capacity` are gone, the
//! reader adds them to its [`lost`](Consumer::lost) count and jumps ahead.
//!
//! # Why `T: Pod`
//!
//! A seqlock reader may copy a slot while the writer is overwriting it. With
//! ordinary (non-atomic) memory that is a data race and undefined behaviour
//! in Rust, even if the torn value is discarded. Here the payload is stored
//! as `AtomicU64` words accessed with `Relaxed` ordering, so a racing copy is
//! merely torn, never UB. Converting `T` to and from words requires that `T`
//! has no padding and accepts any bit pattern, which is what [`Pod`] encodes.

use crate::cache_padded::CachePadded;
use crate::pod::Pod;
use core::fmt;
use core::marker::PhantomData;
use core::mem::{size_of, MaybeUninit};
use core::sync::atomic::{fence, AtomicU64, Ordering};
use std::sync::Arc;

const WORD: usize = size_of::<u64>();

/// Creates a lossy ring holding at least `capacity` entries (rounded up to a
/// power of two).
///
/// # Panics
///
/// Panics if `capacity` is zero or the rounded capacity overflows `usize`.
pub fn channel<T: Pod>(capacity: usize) -> (Producer<T>, Consumer<T>) {
    let capacity = crate::round_capacity(capacity);
    let words_per_slot = size_of::<T>().div_ceil(WORD);
    let shared = Arc::new(Shared {
        tail: CachePadded::new(AtomicU64::new(0)),
        head: CachePadded::new(AtomicU64::new(0)),
        seqs: (0..capacity).map(|_| AtomicU64::new(0)).collect(),
        words: (0..capacity * words_per_slot)
            .map(|_| AtomicU64::new(0))
            .collect(),
        words_per_slot,
        mask: capacity as u64 - 1,
    });
    let producer = Producer {
        shared: Arc::clone(&shared),
        pos: 0,
        dropped: 0,
        _marker: PhantomData,
    };
    let consumer = Consumer {
        shared,
        pos: 0,
        lost: 0,
        _marker: PhantomData,
    };
    (producer, consumer)
}

struct Shared {
    /// Number of completed writes. Written only by the producer.
    tail: CachePadded<AtomicU64>,
    /// Next position the consumer wants. Written only by the consumer and
    /// used by the producer purely for drop accounting.
    head: CachePadded<AtomicU64>,
    seqs: Box<[AtomicU64]>,
    words: Box<[AtomicU64]>,
    words_per_slot: usize,
    mask: u64,
}

impl Shared {
    #[inline]
    fn capacity(&self) -> u64 {
        self.mask + 1
    }

    #[inline]
    fn slot_words(&self, pos: u64) -> &[AtomicU64] {
        let start = (pos & self.mask) as usize * self.words_per_slot;
        &self.words[start..start + self.words_per_slot]
    }
}

/// Writing half of a lossy ring. Created by [`channel`].
pub struct Producer<T> {
    shared: Arc<Shared>,
    pos: u64,
    dropped: u64,
    _marker: PhantomData<fn(T)>,
}

/// Reading half of a lossy ring. Created by [`channel`].
pub struct Consumer<T> {
    shared: Arc<Shared>,
    pos: u64,
    lost: u64,
    _marker: PhantomData<fn() -> T>,
}

impl<T: Pod> Producer<T> {
    /// Writes `value`, overwriting the oldest entry if the ring is full.
    ///
    /// This never blocks, never spins and never fails.
    #[inline]
    pub fn push(&mut self, value: T) {
        let shared = &*self.shared;
        let p = self.pos;
        let cap = shared.capacity();
        if p >= cap && shared.head.load(Ordering::Relaxed) <= p - cap {
            // The entry at `p - cap` had not been taken by the consumer.
            self.dropped += 1;
        }

        let seq = &shared.seqs[(p & shared.mask) as usize];
        seq.store(2 * p + 1, Ordering::Relaxed);
        // Orders the "write in progress" marker before the payload stores: a
        // reader whose Acquire fence observes any payload word written below
        // is guaranteed to also observe this odd sequence (or a later one).
        fence(Ordering::Release);

        let src = (&value as *const T).cast::<u8>();
        let size = size_of::<T>();
        for (i, word) in shared.slot_words(p).iter().enumerate() {
            let offset = i * WORD;
            let n = WORD.min(size - offset);
            let mut buf = [0u8; WORD];
            // SAFETY: `offset + n <= size_of::<T>()`, so the source range is
            // inside `value`. `T: Pod` has no padding, so every byte read is
            // initialized. `buf` is a distinct local array of WORD bytes.
            unsafe { core::ptr::copy_nonoverlapping(src.add(offset), buf.as_mut_ptr(), n) };
            word.store(u64::from_ne_bytes(buf), Ordering::Relaxed);
        }

        // Release: a reader that sees this even value also sees the payload.
        seq.store(2 * p + 2, Ordering::Release);
        self.pos = p + 1;
        shared.tail.store(self.pos, Ordering::Release);
    }

    /// Total entries written so far.
    pub fn written(&self) -> u64 {
        self.pos
    }

    /// Entries overwritten before the consumer had taken them, as seen by
    /// the producer.
    ///
    /// This is an upper bound on [`Consumer::lost`]: an entry the consumer
    /// is copying at the very moment it is overwritten may be counted here
    /// and still be delivered. Use `Consumer::lost` for exact accounting.
    pub fn dropped(&self) -> u64 {
        self.dropped
    }

    /// Number of slots in the ring.
    pub fn capacity(&self) -> usize {
        self.shared.capacity() as usize
    }
}

impl<T: Pod> Consumer<T> {
    /// Takes the oldest entry still available, or `None` if the consumer has
    /// caught up with the producer.
    ///
    /// If the producer lapped the consumer since the last call, the skipped
    /// entries are added to [`lost`](Self::lost) and the oldest surviving
    /// entry is returned.
    pub fn try_pop(&mut self) -> Option<T> {
        let shared = &*self.shared;
        let cap = shared.capacity();
        let mut skip_to = |pos: &mut u64, new_pos: u64| {
            if new_pos > *pos {
                self.lost += new_pos - *pos;
                *pos = new_pos;
                shared.head.store(new_pos, Ordering::Relaxed);
            }
        };
        let mut pos = self.pos;
        loop {
            let tail = shared.tail.load(Ordering::Acquire);
            if pos == tail {
                self.pos = pos;
                return None;
            }
            if tail - pos > cap {
                // Already overwritten according to `tail` alone.
                skip_to(&mut pos, tail - cap);
            }

            let r = pos;
            let expected = 2 * r + 2;
            let seq = &shared.seqs[(r & shared.mask) as usize];
            let s1 = seq.load(Ordering::Acquire);
            if s1 != expected {
                // `tail > r` implies position `r` was completed, so the slot
                // can only hold a newer position `q >= r + cap` (complete or
                // in progress). Everything up to `q - cap` is gone.
                debug_assert!(s1 > expected);
                let q = (s1 - 1) / 2;
                skip_to(&mut pos, q + 1 - cap);
                continue;
            }

            let mut out = MaybeUninit::<T>::uninit();
            let dst = out.as_mut_ptr().cast::<u8>();
            let size = size_of::<T>();
            for (i, word) in shared.slot_words(r).iter().enumerate() {
                let offset = i * WORD;
                let n = WORD.min(size - offset);
                let buf = word.load(Ordering::Relaxed).to_ne_bytes();
                // SAFETY: `offset + n <= size_of::<T>()`, so the destination
                // range lies inside `out`; `buf` is a separate local array.
                unsafe { core::ptr::copy_nonoverlapping(buf.as_ptr(), dst.add(offset), n) };
            }
            // Pairs with the writer's Release fence: if any word above came
            // from a newer write, the re-load below sees its odd sequence.
            fence(Ordering::Acquire);
            if seq.load(Ordering::Relaxed) != s1 {
                // Torn read: the writer lapped us while copying. Retry.
                continue;
            }

            self.pos = r + 1;
            shared.head.store(self.pos, Ordering::Relaxed);
            // SAFETY: every byte of `out` was written by the loop above
            // (the words cover `size_of::<T>()` bytes), the sequence check
            // proves the bytes are one consistent value written by `push`,
            // and `T: Pod` accepts any bit pattern.
            return Some(unsafe { out.assume_init() });
        }
    }

    /// Total entries this consumer has missed because they were overwritten
    /// before it could read them. Exact once the producer has stopped: every
    /// written entry is either returned by `try_pop` or counted here.
    pub fn lost(&self) -> u64 {
        self.lost
    }

    /// Returns the lost count and resets it to zero.
    pub fn take_lost(&mut self) -> u64 {
        core::mem::take(&mut self.lost)
    }

    /// Entries currently readable without loss (a snapshot; may be stale).
    pub fn len(&self) -> usize {
        let tail = self.shared.tail.load(Ordering::Acquire);
        (tail - self.pos).min(self.shared.capacity()) as usize
    }

    /// Returns `true` if the consumer has caught up with the producer.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Number of slots in the ring.
    pub fn capacity(&self) -> usize {
        self.shared.capacity() as usize
    }
}

impl<T> fmt::Debug for Producer<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("overwrite::Producer")
            .field("written", &self.pos)
            .field("dropped", &self.dropped)
            .finish()
    }
}

impl<T> fmt::Debug for Consumer<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("overwrite::Consumer")
            .field("position", &self.pos)
            .field("lost", &self.lost)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delivers_everything_without_overflow() {
        let (mut tx, mut rx) = channel::<u32>(8);
        for i in 0..8 {
            tx.push(i);
        }
        for i in 0..8 {
            assert_eq!(rx.try_pop(), Some(i));
        }
        assert_eq!(rx.try_pop(), None);
        assert_eq!(rx.lost(), 0);
        assert_eq!(tx.dropped(), 0);
    }

    #[test]
    fn overflow_keeps_newest_and_counts_losses() {
        let (mut tx, mut rx) = channel::<u64>(4);
        for i in 0..10 {
            tx.push(i);
        }
        assert_eq!(tx.written(), 10);
        assert_eq!(tx.dropped(), 6);
        assert_eq!(rx.len(), 4);
        let got: Vec<u64> = std::iter::from_fn(|| rx.try_pop()).collect();
        assert_eq!(got, vec![6, 7, 8, 9]);
        assert_eq!(rx.lost(), 6);
        assert_eq!(rx.take_lost(), 6);
        assert_eq!(rx.lost(), 0);
    }

    #[test]
    fn partial_consumption_then_overflow() {
        let (mut tx, mut rx) = channel::<u16>(4);
        for i in 0..4 {
            tx.push(i);
        }
        assert_eq!(rx.try_pop(), Some(0));
        assert_eq!(rx.try_pop(), Some(1));
        // Two free slots; the next 2 pushes drop nothing, the 3rd drops `2`.
        tx.push(4);
        tx.push(5);
        assert_eq!(tx.dropped(), 0);
        tx.push(6);
        assert_eq!(tx.dropped(), 1);
        let got: Vec<u16> = std::iter::from_fn(|| rx.try_pop()).collect();
        assert_eq!(got, vec![3, 4, 5, 6]);
        assert_eq!(rx.lost(), 1);
    }

    #[test]
    fn multi_word_and_odd_sized_payloads() {
        // 20 bytes: three words, the last one only half used.
        let (mut tx, mut rx) = channel::<[u8; 20]>(2);
        let mut v = [0u8; 20];
        for (i, b) in v.iter_mut().enumerate() {
            *b = i as u8;
        }
        tx.push(v);
        assert_eq!(rx.try_pop(), Some(v));

        let (mut tx, mut rx) = channel::<()>(2);
        tx.push(());
        tx.push(());
        tx.push(());
        assert_eq!(rx.try_pop(), Some(()));
        assert_eq!(rx.lost(), 1);
    }
}
