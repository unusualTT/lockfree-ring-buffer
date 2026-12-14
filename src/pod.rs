/// Marker for "plain old data" that may be copied as raw bytes.
///
/// The lossy [`overwrite`](crate::overwrite) ring stores values as a
/// sequence of atomic 64-bit words so that a reader racing with the writer
/// observes, at worst, a torn copy that it then discards. That is only sound
/// if converting a value to bytes and back is always valid.
///
/// # Safety
///
/// Implementors must guarantee that the type:
///
/// * is `Copy` and has no drop glue,
/// * contains **no padding bytes** (every byte of the value is initialized),
/// * is valid for **every** bit pattern of its size (so `bool`, `char`,
///   enums, references and `NonZero*` types do not qualify).
///
/// A `#[repr(C)]` struct whose fields are all `Pod` and laid out without
/// gaps satisfies these rules:
///
/// ```
/// use lockfree_ring_buffer::Pod;
///
/// #[derive(Clone, Copy)]
/// #[repr(C)]
/// struct Sample {
///     timestamp_ns: u64,
///     latency_ns: u32,
///     op: u32,
/// }
///
/// // SAFETY: repr(C), 16 bytes, no padding, all fields are integers.
/// unsafe impl Pod for Sample {}
/// ```
pub unsafe trait Pod: Copy + Send + 'static {}

macro_rules! impl_pod {
    ($($t:ty),* $(,)?) => {
        // SAFETY: primitive integers and floats have no padding and every
        // bit pattern is a valid value.
        $(unsafe impl Pod for $t {})*
    };
}

impl_pod!(
    u8,
    u16,
    u32,
    u64,
    u128,
    usize,
    i8,
    i16,
    i32,
    i64,
    i128,
    isize,
    f32,
    f64,
    ()
);

// SAFETY: an array of padding-free, any-bit-pattern elements has no padding
// between elements (size is a multiple of alignment) and inherits validity.
unsafe impl<T: Pod, const N: usize> Pod for [T; N] {}
