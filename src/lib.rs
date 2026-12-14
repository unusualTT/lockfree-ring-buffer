//! Bounded, lock-free ring buffers for moving telemetry between two threads.
//!
//! The crate provides two queues, both strictly single-producer /
//! single-consumer:
//!
//! * [`spsc`]: a classic bounded SPSC queue. `try_push` fails when the
//!   buffer is full and hands the value back, so nothing is ever lost.
//! * [`overwrite`]: a lossy ring for [`Pod`] values in which the producer
//!   never blocks and never fails. When the buffer is full the oldest
//!   entry is overwritten; the consumer detects that it was lapped through
//!   per-slot sequence numbers and reports exactly how many entries it lost.
//!
//! Neither queue allocates after construction and neither uses locks or
//! system calls on the hot path.
//!
//! # Example
//!
//! ```
//! use lockfree_ring_buffer::spsc;
//! use std::thread;
//!
//! let (mut tx, mut rx) = spsc::channel::<u64>(1024);
//!
//! let producer = thread::spawn(move || {
//!     for i in 0..10_000u64 {
//!         let mut item = i;
//!         // Spin until there is room; a real system might back off or drop.
//!         while let Err(back) = tx.try_push(item) {
//!             item = back;
//!             std::hint::spin_loop();
//!         }
//!     }
//! });
//!
//! let mut expected = 0u64;
//! while expected < 10_000 {
//!     if let Some(v) = rx.try_pop() {
//!         assert_eq!(v, expected);
//!         expected += 1;
//!     } else {
//!         std::hint::spin_loop();
//!     }
//! }
//! producer.join().unwrap();
//! ```
//!
//! Lossy telemetry mode:
//!
//! ```
//! use lockfree_ring_buffer::overwrite;
//!
//! let (mut tx, mut rx) = overwrite::channel::<u64>(4);
//! for i in 0..10 {
//!     tx.push(i); // never blocks, never fails
//! }
//! let got: Vec<u64> = std::iter::from_fn(|| rx.try_pop()).collect();
//! assert_eq!(got, vec![6, 7, 8, 9]);
//! assert_eq!(rx.lost(), 6);
//! ```

#![deny(missing_docs)]
#![deny(unsafe_op_in_unsafe_fn)]
#![warn(clippy::undocumented_unsafe_blocks)]

mod cache_padded;
pub mod overwrite;
mod pod;
pub mod spsc;

pub use cache_padded::CachePadded;
pub use pod::Pod;

// Compile and run the README examples as doctests.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;

/// Rounds a requested capacity up to the next power of two.
///
/// # Panics
///
/// Panics if `requested` is zero or if the rounded value overflows `usize`.
pub(crate) fn round_capacity(requested: usize) -> usize {
    assert!(requested > 0, "ring buffer capacity must be non-zero");
    requested
        .checked_next_power_of_two()
        .expect("ring buffer capacity overflows usize")
}
