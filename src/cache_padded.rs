use core::fmt;
use core::ops::{Deref, DerefMut};

/// Pads and aligns a value to the size of a cache line.
///
/// Two atomics written by different cores should never share a cache line,
/// otherwise every write by one core invalidates the line in the other
/// core's cache ("false sharing"). Wrapping each in `CachePadded` gives it a
/// line of its own.
///
/// The alignment is 128 bytes on x86_64 and aarch64, where the hardware
/// prefetcher commonly pulls in cache lines in adjacent pairs, and 64 bytes
/// elsewhere.
#[cfg_attr(any(target_arch = "x86_64", target_arch = "aarch64"), repr(align(128)))]
#[cfg_attr(
    not(any(target_arch = "x86_64", target_arch = "aarch64")),
    repr(align(64))
)]
#[derive(Default)]
pub struct CachePadded<T> {
    value: T,
}

impl<T> CachePadded<T> {
    /// Wraps `value` so that it occupies its own cache line.
    pub const fn new(value: T) -> Self {
        Self { value }
    }

    /// Returns the inner value.
    pub fn into_inner(self) -> T {
        self.value
    }
}

impl<T> Deref for CachePadded<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.value
    }
}

impl<T> DerefMut for CachePadded<T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.value
    }
}

impl<T: fmt::Debug> fmt::Debug for CachePadded<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("CachePadded").field(&self.value).finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[test]
    fn padded_to_at_least_64_bytes() {
        assert!(core::mem::align_of::<CachePadded<AtomicUsize>>() >= 64);
        assert!(core::mem::size_of::<CachePadded<AtomicUsize>>() >= 64);
    }
}
