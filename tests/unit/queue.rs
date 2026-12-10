//! Unit tests of `src/blocking/queue.rs`, compiled as its child module, so they reach its private items.
#![cfg(not(loom))]

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::SeqCst},
};

use super::*;

fn take<J: Send + 'static>(q: &RingQueue<J>) -> Option<J> {
    loop {
        match q.pop(0) {
            Pop::Taken(mut j) => return j.next(),
            Pop::Busy => std::hint::spin_loop(),
            Pop::Empty => return None,
        }
    }
}

#[test]
fn locate_covers_the_lanes_in_order() {
    let mut expected = (0, 0);
    for i in 0..10_000 {
        assert_eq!(locate(i), expected, "lane {i}");
        expected.1 += 1;
        if expected.1 == FIRST_CHUNK << expected.0 {
            expected = (expected.0 + 1, 0);
        }
    }
}

#[test]
fn fifo_through_growth_and_wrap() {
    let q = RingQueue::<u32>::new(2);
    let lane = q.register();
    let (mut next_in, mut next_out) = (0, 0);
    // Several rounds, so indices wrap and the ring grows several times.
    for round in 0..50u32 {
        for _ in 0..round % 11 {
            // SAFETY: this test is the lane's only producer.
            unsafe { q.push(&lane, next_in) };
            next_in += 1;
        }
        for _ in 0..(round % 7).min(q.len() as u32) {
            assert_eq!(take(&q), Some(next_out));
            next_out += 1;
        }
    }
    while let Some(j) = take(&q) {
        assert_eq!(j, next_out);
        next_out += 1;
    }
    assert_eq!((next_out, q.len()), (next_in, 0));
}

#[test]
fn lanes_are_reused_and_the_table_grows() {
    let q = RingQueue::<u32>::new(4);
    let a = q.register();
    // SAFETY: this test is the lane's only producer.
    unsafe { q.push(&a, 1) };
    q.release(&a);
    let c = q.register();
    assert_eq!(a.0, c.0, "a released lane is reused");
    // Jobs of the released producer stay queued, before the new producer's.
    // SAFETY: this test is the lane's only producer.
    unsafe { q.push(&c, 2) };
    assert_eq!(take(&q), Some(1));
    assert_eq!(take(&q), Some(2));
    // Lanes beyond the first chunks: each producer gets its own ring.
    let lanes: Vec<_> = (0..100u32).map(|_| q.register()).collect();
    for (i, lane) in lanes.iter().enumerate() {
        // SAFETY: this test is each lane's only producer.
        unsafe { q.push(lane, i as u32) };
    }
    assert_eq!(q.len(), 100);
    let mut all: Vec<u32> = std::iter::from_fn(|| take(&q)).collect();
    all.sort_unstable();
    assert_eq!(all, (0..100).collect::<Vec<_>>());
}

/// Stealers race the producer while it grows the ring from 2 slots: each job is taken once,
/// and each stealer sees the lane's jobs in order.
#[test]
fn concurrent_stealers_take_each_job_once() {
    // Shorter under miri (an interpreter): the interleavings, not the volume, matter there.
    const JOBS: usize = if cfg!(miri) { 2_000 } else { 200_000 };
    const STEALERS: usize = 4;
    let q = Arc::new(RingQueue::<usize>::new(2));
    let seen: Arc<Vec<AtomicUsize>> = Arc::new((0..JOBS).map(|_| AtomicUsize::new(0)).collect());
    let done = Arc::new(AtomicUsize::new(0));
    let stealers: Vec<_> = (0..STEALERS)
        .map(|_| {
            let (q, seen, done) = (q.clone(), seen.clone(), done.clone());
            std::thread::spawn(move || {
                let mut last = None;
                loop {
                    match q.pop(0).map(|mut b| b.next().unwrap()) {
                        Pop::Taken(j) => {
                            // One producer: each stealer sees its jobs in increasing order.
                            assert!(last.is_none_or(|l| l < j));
                            last = Some(j);
                            seen[j].fetch_add(1, SeqCst);
                            done.fetch_add(1, SeqCst);
                        }
                        Pop::Busy => std::hint::spin_loop(),
                        Pop::Empty if done.load(SeqCst) == JOBS => return,
                        Pop::Empty => std::thread::yield_now(),
                    }
                }
            })
        })
        .collect();
    let lane = q.register();
    for j in 0..JOBS {
        // SAFETY: the main thread is the lane's only producer.
        unsafe { q.push(&lane, j) };
    }
    for s in stealers {
        s.join().unwrap();
    }
    assert!(seen.iter().all(|c| c.load(SeqCst) == 1));
}

#[test]
fn drop_releases_queued_jobs() {
    let counter = Arc::new(());
    let q = RingQueue::<Arc<()>>::new(2);
    let lane = q.register();
    for _ in 0..5 {
        // SAFETY: this test is the lane's only producer.
        unsafe { q.push(&lane, counter.clone()) };
    }
    assert_eq!(Arc::strong_count(&counter), 6);
    drop(q);
    assert_eq!(Arc::strong_count(&counter), 1);
}
