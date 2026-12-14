//! A hot-path thread records per-operation latency samples into the lossy
//! ring; a background thread aggregates them into per-operation statistics.
//!
//! The consumer deliberately sleeps between drains to simulate a slow
//! exporter, so some samples are overwritten. The producer is never slowed
//! down by this; the loss is reported instead.
//!
//! Run with: `cargo run --release --example telemetry`

use lockfree_ring_buffer::{overwrite, Pod};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug)]
#[repr(C)]
struct Sample {
    timestamp_ns: u64,
    latency_ns: u32,
    op: u32,
}

// SAFETY: repr(C) with fields 8 + 4 + 4 bytes and alignment 8: 16 bytes, no
// padding, and every bit pattern is a valid value.
unsafe impl Pod for Sample {}

const OPS: [&str; 3] = ["read", "write", "flush"];

#[derive(Default, Clone, Copy)]
struct Stats {
    count: u64,
    sum_ns: u64,
    max_ns: u32,
}

fn main() {
    let (mut tx, mut rx) = overwrite::channel::<Sample>(4096);
    let stop = Arc::new(AtomicBool::new(false));
    let start = Instant::now();

    let producer_stop = Arc::clone(&stop);
    let producer = thread::spawn(move || {
        // Cheap xorshift PRNG so the example has no dependencies.
        let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
        while !producer_stop.load(Ordering::Relaxed) {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            let op = (x % 3) as u32;
            let base = [800u32, 2_500, 40_000][op as usize];
            tx.push(Sample {
                timestamp_ns: start.elapsed().as_nanos() as u64,
                latency_ns: base + (x >> 40) as u32 % base,
                op,
            });
        }
        (tx.written(), tx.dropped())
    });

    let mut stats = [Stats::default(); 3];
    let mut received = 0u64;
    let deadline = Instant::now() + Duration::from_millis(500);
    while Instant::now() < deadline {
        while let Some(s) = rx.try_pop() {
            let st = &mut stats[s.op as usize];
            st.count += 1;
            st.sum_ns += u64::from(s.latency_ns);
            st.max_ns = st.max_ns.max(s.latency_ns);
            received += 1;
        }
        // Simulate an exporter that only wakes up periodically.
        thread::sleep(Duration::from_millis(1));
    }
    stop.store(true, Ordering::Relaxed);
    let (written, dropped) = producer.join().unwrap();
    while let Some(s) = rx.try_pop() {
        let st = &mut stats[s.op as usize];
        st.count += 1;
        st.sum_ns += u64::from(s.latency_ns);
        st.max_ns = st.max_ns.max(s.latency_ns);
        received += 1;
    }

    println!(
        "{:<8} {:>12} {:>12} {:>12}",
        "op", "samples", "mean_ns", "max_ns"
    );
    for (name, st) in OPS.iter().zip(stats) {
        let mean = st.sum_ns.checked_div(st.count).unwrap_or(0);
        println!(
            "{:<8} {:>12} {:>12} {:>12}",
            name, st.count, mean, st.max_ns
        );
    }
    println!();
    println!("written by producer : {written}");
    println!("received            : {received}");
    println!("lost (consumer view): {}", rx.lost());
    println!("dropped (producer)  : {dropped}");
    assert_eq!(received + rx.lost(), written);
}
