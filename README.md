# lockfree-ring-buffer

A bounded, lock-free single-producer / single-consumer (SPSC) ring buffer for
moving telemetry between threads, plus a lossy "overwrite oldest, never block"
mode for producers that must never stall.

The crate has no runtime dependencies, does not allocate after construction
and uses no locks or system calls on the push/pop path.

## Features

- `spsc::channel::<T>(capacity)`: classic bounded SPSC queue for any `T: Send`.
  `try_push` hands the value back when full, so nothing is lost.
- Batch operations for `T: Copy` (`push_slice`, `pop_batch`) that publish a
  whole run of items with a single atomic store.
- `overwrite::channel::<T>(capacity)`: lossy ring for plain-old-data events.
  `push` never blocks or fails; when full it overwrites the oldest entry. The
  consumer detects that it was lapped and reports exactly how many entries it
  missed.
- Capacity rounded up to a power of two (index masking instead of modulo),
  cache-line padded indices, cached copies of the opposite index.
- Every `unsafe` block carries a `SAFETY` comment; the test suite runs under
  Miri.

## Usage

```toml
[dependencies]
# not yet published on crates.io
lockfree-ring-buffer = { path = "../lockfree-ring-buffer" }
```

```rust
use lockfree_ring_buffer::spsc;
use std::thread;

let (mut tx, mut rx) = spsc::channel::<u64>(1024);

let producer = thread::spawn(move || {
    for i in 0..1_000u64 {
        let mut item = i;
        while let Err(back) = tx.try_push(item) {
            item = back; // full: retry, back off, or drop
            std::hint::spin_loop();
        }
    }
});

let mut next = 0;
while next < 1_000 {
    if let Some(v) = rx.try_pop() {
        assert_eq!(v, next);
        next += 1;
    }
}
producer.join().unwrap();
```

Lossy telemetry mode. Event types implement the `Pod` marker trait (see
[Lossy mode](#lossy-mode-sequencing) for why):

```rust
use lockfree_ring_buffer::{overwrite, Pod};

#[derive(Clone, Copy)]
#[repr(C)]
struct Sample { timestamp_ns: u64, latency_ns: u32, op: u32 }
// SAFETY: repr(C), 16 bytes, no padding, any bit pattern is valid.
unsafe impl Pod for Sample {}

let (mut tx, mut rx) = overwrite::channel::<Sample>(4096);
tx.push(Sample { timestamp_ns: 1, latency_ns: 850, op: 0 }); // never blocks
while let Some(s) = rx.try_pop() { /* aggregate */ }
println!("missed {} samples", rx.lost());
```

See `examples/telemetry.rs` for a producer thread emitting latency samples and
a deliberately slow consumer aggregating them:

```sh
cargo run --release --example telemetry
```

## Design notes

### Indices and memory ordering

`tail` (next write position) is written only by the producer, `head` (next
read position) only by the consumer. Both are free-running `usize` counters;
`tail - head` (wrapping) is the number of queued items and `pos & (cap - 1)`
selects the slot.

- The producer writes the slot, then stores `tail` with `Release`. The
  consumer loads `tail` with `Acquire`, so the slot contents are visible
  before it reads them.
- The consumer moves the value out of the slot, then stores `head` with
  `Release`. The producer loads `head` with `Acquire` before reusing a slot,
  so it never overwrites a value that is still being read.

No read-modify-write operations are needed: each index has exactly one writer.

### False sharing

`head` and `tail` are each wrapped in `CachePadded`, which aligns them to 128
bytes on x86_64 and aarch64 (adjacent-line prefetching pulls cache lines in
pairs) and 64 bytes elsewhere. Without this, every push would invalidate the
consumer's cache line and vice versa even when neither needs the other's
index.

### Cached indices

Each handle keeps a private copy of the other side's index. The producer only
reloads `head` when its cached value says the queue is full; the consumer only
reloads `tail` when its cached value says the queue is empty. A stale cache is
always conservative (the queue looks fuller or emptier than it really is), so
correctness does not depend on freshness. In steady state most operations
touch only the local cache line plus the slot itself.

### Lossy mode sequencing

Every write in the overwrite ring gets a 64-bit position `p`, and each slot
carries a sequence number used like a per-slot seqlock: `2p + 1` while the
write of position `p` is in progress, `2p + 2` once it is complete.

- Writer: store the odd sequence, `Release` fence, store the payload, store
  the even sequence with `Release`, then publish `tail = p + 1`.
- Reader at position `r`: load the sequence (`Acquire`), copy the payload,
  `Acquire` fence, reload the sequence. The copy is accepted only if both
  loads equal `2r + 2`. If the slot already belongs to a newer position `q`,
  the reader was lapped: it adds the skipped positions to `lost()` and jumps
  to the oldest surviving entry.

Every written entry is therefore either delivered or counted in
`Consumer::lost()`, and the stress test checks this invariant exactly.
`Producer::dropped()` is the producer's own count of overwrites of unread
entries; it is an upper bound because an entry being copied at the moment it
is overwritten may still be delivered.

A seqlock reader may copy a slot while the writer is modifying it. With plain
memory that is a data race, which is undefined behaviour in Rust even when the
torn copy is discarded. To stay sound, payloads are stored as `AtomicU64`
words accessed with `Relaxed` ordering, so a racing copy is merely torn.
Converting a value to words and back requires that it has no padding bytes and
accepts any bit pattern, which is what the `unsafe trait Pod` expresses (it is
implemented for integers, floats and arrays of them). `T: Copy` alone is not
sufficient: padding bytes are uninitialized and cannot be copied into an
integer.

## Benchmarks

Cross-thread transfer of 10 million `u64`s through a queue bounded at 1024
elements, producer and consumer each on their own thread, both spinning when
the queue is full or empty. Output of
`cargo run --release --example bench_report` (best of 5 runs):

```text
10000000 u64 per run, capacity 1024, best of 5 runs, 4 hardware threads
```

| implementation                     |     Mops/s |   ns/op |
|------------------------------------|-----------:|--------:|
| lockfree spsc (try_push/try_pop)   |      218.3 |    4.58 |
| lockfree spsc (batch of 64)        |      465.5 |    2.15 |
| std::sync::mpsc::sync_channel      |       39.9 |   25.04 |
| Mutex<VecDeque>                    |        5.6 |  177.46 |

Machine: shared cloud VM, 4 vCPUs (Intel Xeon @ 2.30GHz), Linux, rustc 1.97.
Numbers on shared VMs are noisy and only indicative; run the example on your
own hardware. The Criterion suite (`cargo bench`) measures the same workloads
with 1 million items per iteration, including thread start-up, and reports
lower absolute throughput on the same machine (median: spsc 114, batch 330,
`sync_channel` 35, `Mutex<VecDeque>` 2.9 million elements/s) with the same
ordering.

`std::sync::mpsc` is a multi-producer channel that can block and wake
threads, so it does more work per message; the comparison shows the cost of
generality, not a flaw in the standard library.

## Testing

- Unit tests: fill/drain, wraparound over many laps, index counters wrapping
  around `usize::MAX`, capacity rounding, batch operations straddling the end
  of the buffer, a drop-counting type to verify that queued items are dropped
  exactly once, ZSTs and heap values, and lossy-mode loss accounting.
- Stress tests (`tests/stress.rs`): 2 million sequential `u64`s through the
  SPSC queue at capacities 1, 7 (rounded to 8) and 1024, asserting exact
  in-order delivery; the same with odd-sized batches; and a lossy-mode run
  using a three-word payload with redundant fields to detect torn reads, while
  checking that `received + lost == written` at every step.
- All tests run in debug and `--release`, and under
  [Miri](https://github.com/rust-lang/miri) (with reduced item counts and
  several scheduling seeds) to check for undefined behaviour and data races.

```sh
cargo test
cargo test --release
cargo +nightly miri test
cargo bench
```

## Limitations

- Strictly single-producer / single-consumer. The handles are not `Clone`;
  fan-in from several threads needs one ring per producer.
- The lossy mode requires `T: Pod` (padding-free, any bit pattern valid),
  which is stricter than `Copy`.
- The lossy reader retries when it is lapped mid-copy. A writer that is
  continuously faster than one copy per slot could starve the reader in
  theory; the writer itself is never delayed.
- No blocking or async wait: callers spin, back off or poll. This is
  intentional for the telemetry use case but makes it a poor fit for
  low-rate, latency-insensitive channels.
- Loom model checking is not included; concurrency testing relies on stress
  tests and Miri.

## License

MIT. See [LICENSE](LICENSE).
