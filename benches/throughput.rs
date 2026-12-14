//! Cross-thread transfer of N `u64`s: this crate's SPSC queue versus
//! `std::sync::mpsc::sync_channel` and a `Mutex<VecDeque>` baseline.

use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use lockfree_ring_buffer::spsc;
use std::collections::VecDeque;
use std::hint::spin_loop;
use std::sync::{mpsc, Arc, Mutex};
use std::thread;

const CAPACITY: usize = 1024;
const N: u64 = 1_000_000;

fn ring_spsc(n: u64) -> u64 {
    let (mut tx, mut rx) = spsc::channel::<u64>(CAPACITY);
    let producer = thread::spawn(move || {
        for i in 0..n {
            let mut v = i;
            while let Err(back) = tx.try_push(v) {
                v = back;
                spin_loop();
            }
        }
    });
    let mut sum = 0u64;
    let mut received = 0;
    while received < n {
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

fn ring_spsc_batch(n: u64) -> u64 {
    const BATCH: usize = 64;
    let (mut tx, mut rx) = spsc::channel::<u64>(CAPACITY);
    let producer = thread::spawn(move || {
        let mut next = 0u64;
        let mut buf = [0u64; BATCH];
        while next < n {
            let len = BATCH.min((n - next) as usize);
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
    let mut sum = 0u64;
    let mut received = 0u64;
    let mut buf = [0u64; BATCH];
    while received < n {
        let k = rx.pop_batch(&mut buf);
        if k == 0 {
            spin_loop();
            continue;
        }
        for v in &buf[..k] {
            sum = sum.wrapping_add(*v);
        }
        received += k as u64;
    }
    producer.join().unwrap();
    sum
}

fn std_sync_channel(n: u64) -> u64 {
    let (tx, rx) = mpsc::sync_channel::<u64>(CAPACITY);
    let producer = thread::spawn(move || {
        for i in 0..n {
            tx.send(i).unwrap();
        }
    });
    let sum = rx.iter().fold(0u64, |acc, v| acc.wrapping_add(v));
    producer.join().unwrap();
    sum
}

fn mutex_vecdeque(n: u64) -> u64 {
    let queue = Arc::new(Mutex::new(VecDeque::<u64>::with_capacity(CAPACITY)));
    let q = Arc::clone(&queue);
    let producer = thread::spawn(move || {
        let mut i = 0;
        while i < n {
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
    while received < n {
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

fn throughput(c: &mut Criterion) {
    let mut group = c.benchmark_group("transfer_u64");
    group.throughput(Throughput::Elements(N));
    group.sample_size(10);
    type Run = fn(u64) -> u64;
    let impls: [(&str, Run); 4] = [
        ("spsc", ring_spsc),
        ("spsc_batch64", ring_spsc_batch),
        ("std_sync_channel", std_sync_channel),
        ("mutex_vecdeque", mutex_vecdeque),
    ];
    for (name, f) in impls {
        group.bench_with_input(BenchmarkId::new(name, N), &N, |b, &n| {
            b.iter(|| black_box(f(black_box(n))))
        });
    }
    group.finish();
}

criterion_group!(benches, throughput);
criterion_main!(benches);
