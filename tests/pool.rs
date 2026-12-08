//! The public surface of the pool, end to end: both queues, mandatory tasks at shutdown, and
//! cancellation of what was queued when the pool shut down.

use std::{
    sync::mpsc,
    time::{Duration, Instant},
};

use adaptif_gatotkaca_threadpool::{BlockingQueue, DefaultThreadPool, JoinHandle};

fn assert_send<T: Send>() {}

#[test]
fn handles_and_pool_are_send() {
    assert_send::<DefaultThreadPool>();
    assert_send::<JoinHandle<u32>>();
}

#[test]
fn every_task_runs_on_both_queues() {
    for queue in [BlockingQueue::Ring, BlockingQueue::Mpmc] {
        let pool = DefaultThreadPool::builder().core_threads(2).max_threads(4).queue(queue).build().unwrap();
        let spawners: Vec<_> = (0..2u64)
            .map(|t| {
                let pool = pool.clone();
                std::thread::spawn(move || {
                    let handles: Vec<_> = (0..5_000u64).map(|i| pool.spawn(move || t * 10_000 + i)).collect();
                    handles.into_iter().map(|h| futures::executor::block_on(h).unwrap()).sum::<u64>()
                })
            })
            .collect();
        let total: u64 = spawners.into_iter().map(|s| s.join().unwrap()).sum();
        let expected: u64 = (0..2u64).map(|t| (0..5_000u64).map(|i| t * 10_000 + i).sum::<u64>()).sum();
        assert_eq!(total, expected, "{queue:?}");
    }
}

/// Six sleeps of 500 ms on six threads overlap: the whole takes about one sleep.
#[test]
fn blocking_tasks_overlap_on_separate_threads() {
    let pool = DefaultThreadPool::new(6);
    let begin = Instant::now();
    let handles: Vec<_> = (0..6).map(|_| pool.spawn(|| std::thread::sleep(Duration::from_millis(500)))).collect();
    for h in handles {
        futures::executor::block_on(h).unwrap();
    }
    let elapsed = begin.elapsed();
    assert!(elapsed >= Duration::from_millis(500), "{elapsed:?}");
    assert!(elapsed < Duration::from_millis(3000), "{elapsed:?}");
}

/// The only worker is held by a gate task. Behind it, one ordinary task and one mandatory task
/// are queued. Shutdown lets the gate finish, runs the mandatory task, and cancels the ordinary
/// one.
#[test]
fn shutdown_cancels_queued_tasks_and_runs_mandatory_ones() {
    let pool = DefaultThreadPool::builder().core_threads(1).max_threads(1).build().unwrap();
    let (release, gate) = mpsc::channel::<()>();
    let (started_tx, started_rx) = mpsc::channel::<()>();
    let held = pool.spawn(move || {
        started_tx.send(()).unwrap();
        gate.recv().is_ok()
    });
    // Shutdown must find the gate running: a gate still queued would be cancelled unrun.
    started_rx.recv().unwrap();
    let ordinary = pool.spawn(|| "ordinary");
    let mandatory = pool.spawn_mandatory(|| "mandatory");

    let releaser = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(50));
        release.send(()).unwrap();
    });
    assert!(pool.shutdown_timeout(Duration::from_secs(5)));
    releaser.join().unwrap();

    assert!(futures::executor::block_on(held).unwrap());
    assert_eq!(futures::executor::block_on(mandatory).unwrap(), "mandatory");
    let err = futures::executor::block_on(ordinary).unwrap_err();
    assert!(err.is_cancelled());
}

/// A task spawned after shutdown began is cancelled, not run.
#[test]
fn spawn_after_shutdown_is_cancelled() {
    let pool = DefaultThreadPool::new(1);
    let late = pool.clone();
    assert!(pool.shutdown_timeout(Duration::from_secs(5)));
    let err = futures::executor::block_on(late.spawn(|| 1)).unwrap_err();
    assert!(err.is_cancelled());
}

/// Threads above `core_threads` grow under load and exit once idle for `keep_alive`; the core stays.
#[test]
fn threads_above_core_exit_after_keep_alive() {
    let pool = DefaultThreadPool::builder().core_threads(1).max_threads(4).keep_alive(Some(Duration::from_millis(50))).build().unwrap();
    let handles: Vec<_> = (0..4).map(|_| pool.spawn(|| std::thread::sleep(Duration::from_millis(200)))).collect();
    std::thread::sleep(Duration::from_millis(100));
    assert!(pool.stats().threads > 1, "{:?}", pool.stats());
    for h in handles {
        futures::executor::block_on(h).unwrap();
    }
    // Idle for well over `keep_alive`: every thread above the core has exited.
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(pool.stats().threads, 1, "{:?}", pool.stats());
}
