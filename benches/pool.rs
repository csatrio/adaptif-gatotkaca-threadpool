//! Benchmarks of the pool's public API. Each case leans on one part of the synchronisation, so a
//! change to that part shows in its own number:
//!
//! - `round_trip/parked`: spawn one task to a parked worker and await it (wake path, sleeper list,
//!   task slot).
//! - `round_trip/spinning`: the same with a spinning worker, so no park or `futex` wake: the
//!   task's own cost (allocation, slot, queue).
//! - `burst/1_handle`: one handle spawns 1000 tasks, then awaits them all (push, steal, slot).
//! - `burst/4_handles`: four threads, each with its own clone, do the same at once.
//! - `overflow`: one handle spawns 4096 tasks into a ring of 16 at first, so the ring grows (it
//!   spilled into a locked overflow list before the queue went lock-free).
//! - `shared_inject`: five handles, four of them spawning at once. (Before the queue went
//!   lock-free, the pool was built with one ring and these four shared a locked fallback queue;
//!   the name is kept so results compare with that baseline.)
//!
//! Run: `cargo bench --bench pool`. Compare two revisions with `--save-baseline <name>` on one and
//! `--baseline <name>` on the other, on the same machine and toolchain.

use std::{
    hint::black_box,
    sync::Barrier,
    time::{Duration, Instant},
};

use adaptif_gatotkaca_threadpool::DefaultThreadPool;
use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};
use futures::executor::block_on;

/// Tasks per burst.
const BURST: u64 = 1000;

/// A pool of `threads` fixed workers that never time out, with `spin` and ring `capacity`.
fn pool(threads: usize, spin: Duration, capacity: usize) -> DefaultThreadPool {
    DefaultThreadPool::builder()
        .core_threads(threads)
        .max_threads(threads)
        .keep_alive(None)
        .spin(spin)
        .queue_capacity(capacity)
        .build()
        .expect("pool")
}

/// Spawn `n` trivial tasks from `pool`, then await them all.
fn burst(pool: &DefaultThreadPool, n: u64) -> u64 {
    let handles: Vec<_> = (0..n).map(|i| pool.spawn(move || black_box(i))).collect();
    handles.into_iter().map(|h| block_on(h).unwrap()).sum()
}

/// `threads` producer threads, each with its own clone of `pool`, run `iters` bursts of `n`
/// tasks; returns the wall time from their common start to the last one's end.
fn bursts_on_threads(pool: &DefaultThreadPool, threads: usize, iters: u64, n: u64) -> Duration {
    let start = Barrier::new(threads + 1);
    std::thread::scope(|s| {
        let producers: Vec<_> = (0..threads)
            .map(|_| {
                let (pool, start) = (pool.clone(), &start);
                s.spawn(move || {
                    // Register the lane before the clock starts.
                    block_on(pool.spawn(|| ())).unwrap();
                    start.wait();
                    for _ in 0..iters {
                        black_box(burst(&pool, n));
                    }
                })
            })
            .collect();
        start.wait();
        let begin = Instant::now();
        for p in producers {
            p.join().unwrap();
        }
        begin.elapsed()
    })
}

fn round_trip(c: &mut Criterion) {
    let mut g = c.benchmark_group("round_trip");
    g.throughput(Throughput::Elements(1));
    let parked = pool(1, Duration::ZERO, 256);
    g.bench_function("parked", |b| b.iter(|| block_on(parked.spawn(|| black_box(1u64))).unwrap()));
    drop(parked);
    let spinning = pool(1, Duration::from_millis(1), 256);
    g.bench_function("spinning", |b| b.iter(|| block_on(spinning.spawn(|| black_box(1u64))).unwrap()));
    g.finish();
}

fn bursts(c: &mut Criterion) {
    let mut g = c.benchmark_group("burst");
    g.throughput(Throughput::Elements(BURST));
    let p = pool(4, Duration::ZERO, 256);
    g.bench_function("1_handle", |b| b.iter(|| burst(&p, BURST)));
    g.throughput(Throughput::Elements(4 * BURST));
    g.bench_function("4_handles", |b| b.iter_custom(|iters| bursts_on_threads(&p, 4, iters, BURST)));
    g.finish();
}

fn overflow(c: &mut Criterion) {
    let mut g = c.benchmark_group("overflow");
    g.throughput(Throughput::Elements(4096));
    let p = pool(2, Duration::ZERO, 16);
    g.bench_function("ring_16_burst_4096", |b| b.iter_batched(|| (), |()| burst(&p, 4096), BatchSize::PerIteration));
    g.finish();
}

fn shared_inject(c: &mut Criterion) {
    let mut g = c.benchmark_group("shared_inject");
    g.throughput(Throughput::Elements(4 * BURST));
    let p = pool(4, Duration::ZERO, 256);
    // The main thread's clone registers a lane first; the four producers then register theirs.
    block_on(p.spawn(|| ())).unwrap();
    g.bench_function("4_handles_1_ring", |b| b.iter_custom(|iters| bursts_on_threads(&p, 4, iters, BURST)));
    g.finish();
}

criterion_group! {
    name = benches;
    config = Criterion::default().warm_up_time(Duration::from_secs(1)).measurement_time(Duration::from_secs(4)).sample_size(40);
    targets = round_trip, bursts, overflow, shared_inject
}
criterion_main!(benches);
