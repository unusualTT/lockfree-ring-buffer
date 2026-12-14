//! Multi-threaded stress tests. Under Miri the item counts are reduced so
//! the tests finish in reasonable time.

use lockfree_ring_buffer::{overwrite, spsc};
use std::hint::spin_loop;
use std::thread;

#[cfg(not(miri))]
const ITEMS: u64 = 2_000_000;
#[cfg(miri)]
const ITEMS: u64 = 2_000;

#[test]
fn spsc_delivers_every_item_in_order() {
    for capacity in [1, 7, 1024] {
        let (mut tx, mut rx) = spsc::channel::<u64>(capacity);
        let producer = thread::spawn(move || {
            for i in 0..ITEMS {
                let mut v = i;
                while let Err(back) = tx.try_push(v) {
                    v = back;
                    spin_loop();
                }
            }
        });
        let mut expected = 0u64;
        while expected < ITEMS {
            match rx.try_pop() {
                Some(v) => {
                    assert_eq!(v, expected, "out-of-order delivery");
                    expected += 1;
                }
                None => spin_loop(),
            }
        }
        producer.join().unwrap();
        assert_eq!(rx.try_pop(), None);
    }
}

#[test]
fn spsc_batch_delivers_every_item_in_order() {
    let (mut tx, mut rx) = spsc::channel::<u64>(256);
    let producer = thread::spawn(move || {
        let data: Vec<u64> = (0..ITEMS).collect();
        let mut sent = 0;
        while sent < data.len() {
            let end = (sent + 37).min(data.len()); // odd chunk size to force wraps
            let n = tx.push_slice(&data[sent..end]);
            if n == 0 {
                spin_loop();
            }
            sent += n;
        }
    });
    let mut buf = [0u64; 53];
    let mut expected = 0u64;
    while expected < ITEMS {
        let n = rx.pop_batch(&mut buf);
        if n == 0 {
            spin_loop();
        }
        for &v in &buf[..n] {
            assert_eq!(v, expected);
            expected += 1;
        }
    }
    producer.join().unwrap();
}

#[test]
fn spsc_moves_heap_values_across_threads() {
    let n = ITEMS / 20;
    let (mut tx, mut rx) = spsc::channel::<Box<u64>>(64);
    let producer = thread::spawn(move || {
        for i in 0..n {
            let mut v = Box::new(i);
            while let Err(back) = tx.try_push(v) {
                v = back;
                spin_loop();
            }
        }
    });
    let mut expected = 0;
    while expected < n {
        if let Some(v) = rx.try_pop() {
            assert_eq!(*v, expected);
            expected += 1;
        }
    }
    producer.join().unwrap();
}

/// Payload whose words must stay consistent: detects torn reads.
type Sample = [u64; 3];

#[test]
fn overwrite_accounts_for_every_item_without_tearing() {
    let (mut tx, mut rx) = overwrite::channel::<Sample>(64);
    let producer = thread::spawn(move || {
        for i in 0..ITEMS {
            tx.push([i, !i, i.wrapping_mul(31)]);
        }
        tx.dropped()
    });

    let mut received = 0u64;
    let mut next_expected = 0u64;
    let mut done = false;
    while !done {
        // Check the producer state before draining so that no item can be
        // written after our final drain.
        done = producer.is_finished();
        while let Some([a, b, c]) = rx.try_pop() {
            assert_eq!(b, !a, "torn read");
            assert_eq!(c, a.wrapping_mul(31), "torn read");
            assert!(a >= next_expected, "values must be strictly increasing");
            next_expected = a + 1;
            received += 1;
            // Every gap is accounted for by the lost counter.
            assert_eq!(received + rx.lost(), next_expected);
        }
    }
    let dropped = producer.join().unwrap();
    assert_eq!(received + rx.lost(), ITEMS);
    assert!(dropped >= rx.lost(), "producer count is an upper bound");
}
