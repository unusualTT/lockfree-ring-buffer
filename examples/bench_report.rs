//! Quick throughput comparison without Criterion, printing a table suitable
//! for the README.
//!
//! Run with: `cargo run --release --example bench_report`
//!
//! Each implementation moves `N` `u64`s from one thread to another through a
//! queue bounded at `CAPACITY` elements. The best of `RUNS` runs is reported
//! to reduce noise from other tenants on shared machines.

use lockfree_ring_buffer::spsc;
use std::collections::VecDeque;
use std::hint::{black_box, spin_loop};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const N: u64 = 10_000_000;
const CAPACITY: usize = 1024;
const RUNS: usize = 5;

fn run_spsc() -> u64 {
    let (mut tx, mut rx) = spsc::channel::<u64>(CAPACITY);
    let producer = thread::spawn(move || {
        for i in 0..N {
            let mut v = i;
            while let Err(back) = tx.try_push(v) {
                v = back;
                spin_loop();
            }
        }
    });
    let mut sum = 0u64;
    let mut received = 0;
    while received < N {
        match rx.try_pop() {
            Some(v) => {
                sum = sum.wrapping_add(v);
                received += 1;
            }
            None => spin_loop(),
        }
    }
    producer.join().unwrap();
    sum
}

fn run_spsc_batch() -> u64 {
    const BATCH: usize = 64;
    let (mut tx, mut rx) = spsc::channel::<u64>(CAPACITY);
    let producer = thread::spawn(move || {
        let mut buf = [0u64; BATCH];
        let mut next = 0u64;
        while next < N {
            let len = BATCH.min((N - next) as usize);
            for (j, slot) in buf[..len].iter_mut().enumerate() {
                *slot = next + j as u64;
            }
            let mut sent = 0;
            while sent < len {
                let k = tx.push_slice(&buf[sent..len]);
                if k == 0 {
                    spin_loop();
                }
                sent += k;
            }
            next += len as u64;
        }
    });
    let mut buf = [0u64; BATCH];
    let mut sum = 0u64;
    let mut received = 0u64;
    while received < N {
        let k = rx.pop_batch(&mut buf);
        if k == 0 {
            spin_loop();
            continue;
        }
        sum = buf[..k].iter().fold(sum, |a, v| a.wrapping_add(*v));
        received += k as u64;
    }
    producer.join().unwrap();
    sum
}

fn run_sync_channel() -> u64 {
    let (tx, rx) = mpsc::sync_channel::<u64>(CAPACITY);
    let producer = thread::spawn(move || {
        for i in 0..N {
            tx.send(i).unwrap();
        }
    });
    let sum = rx.iter().fold(0u64, |a, v| a.wrapping_add(v));
    producer.join().unwrap();
    sum
}

fn run_mutex_vecdeque() -> u64 {
    let queue = Arc::new(Mutex::new(VecDeque::<u64>::with_capacity(CAPACITY)));
    let q = Arc::clone(&queue);
    let producer = thread::spawn(move || {
        let mut i = 0;
        while i < N {
            let mut guard = q.lock().unwrap();
            if guard.len() < CAPACITY {
                guard.push_back(i);
                i += 1;
            } else {
                drop(guard);
                spin_loop();
            }
        }
    });
    let mut sum = 0u64;
    let mut received = 0;
    while received < N {
        let v = queue.lock().unwrap().pop_front();
        match v {
            Some(v) => {
                sum = sum.wrapping_add(v);
                received += 1;
            }
            None => spin_loop(),
        }
    }
    producer.join().unwrap();
    sum
}

fn best_of(f: fn() -> u64) -> Duration {
    let expected = N * (N - 1) / 2;
    (0..RUNS)
        .map(|_| {
            let t = Instant::now();
            let sum = black_box(f());
            let elapsed = t.elapsed();
            assert_eq!(sum, expected, "lost or duplicated items");
            elapsed
        })
        .min()
        .unwrap()
}

fn main() {
    type Run = fn() -> u64;
    let impls: [(&str, Run); 4] = [
        ("lockfree spsc (try_push/try_pop)", run_spsc),
        ("lockfree spsc (batch of 64)", run_spsc_batch),
        ("std::sync::mpsc::sync_channel", run_sync_channel),
        ("Mutex<VecDeque>", run_mutex_vecdeque),
    ];
    println!(
        "{} u64 per run, capacity {}, best of {} runs, {} hardware threads",
        N,
        CAPACITY,
        RUNS,
        thread::available_parallelism().map_or(0, |n| n.get())
    );
    println!();
    println!(
        "| {:<34} | {:>10} | {:>7} |",
        "implementation", "Mops/s", "ns/op"
    );
    println!("|{:-<36}|{:->12}|{:->9}|", "", ":", ":");
    for (name, f) in impls {
        let d = best_of(f);
        let mops = N as f64 / d.as_secs_f64() / 1e6;
        let ns = d.as_nanos() as f64 / N as f64;
        println!("| {:<34} | {:>10.1} | {:>7.2} |", name, mops, ns);
    }
}
