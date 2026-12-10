//! Unit tests of `src/blocking/mod.rs`, compiled as its child module, so they reach its private items.
#![cfg(not(loom))]

use std::time::Duration;

use super::{GkTask, GkThreadPool, LANES};
use crate::task::new_task;

fn lanes(pool: &GkThreadPool) -> usize {
    pool.handle.shared().queue().lanes()
}

fn this_threads_lanes() -> usize {
    LANES.with(|l| l.borrow().len())
}

/// Every handle of a pool spawns through the thread's one lane.
#[test]
fn handles_on_a_thread_share_its_lane() {
    let pool = GkThreadPool::new(1);
    let other = pool.clone();
    futures::executor::block_on(pool.spawn(|| ())).unwrap();
    futures::executor::block_on(other.spawn(|| ())).unwrap();
    assert_eq!((lanes(&pool), this_threads_lanes()), (1, 1));
}

/// A thread that exits releases its lane, and the next thread reuses it.
#[test]
fn exited_threads_give_their_lanes_back() {
    let pool = GkThreadPool::new(1);
    for _ in 0..20 {
        // `join`, not a scope: a scope may end before the thread's thread-locals are destroyed.
        let pool = pool.clone();
        std::thread::spawn(move || futures::executor::block_on(pool.spawn(|| ())).unwrap()).join().unwrap();
    }
    assert_eq!(lanes(&pool), 1);
}

/// Dropping the last handle takes this thread's lane on the pool with it.
#[test]
fn last_handle_drop_releases_this_threads_lane() {
    let pool = GkThreadPool::new(1);
    let other = pool.clone();
    futures::executor::block_on(pool.spawn(|| ())).unwrap();
    drop(pool);
    assert_eq!(this_threads_lanes(), 1, "a handle is left");
    drop(other);
    assert_eq!(this_threads_lanes(), 0);
}

/// A lane whose pool lost its last handle on another thread goes when this thread registers
/// a lane on another pool.
#[test]
fn dead_lanes_go_with_the_next_new_lane() {
    let first = GkThreadPool::new(1);
    futures::executor::block_on(first.spawn(|| ())).unwrap();
    std::thread::spawn(move || drop(first)).join().unwrap();
    assert_eq!(this_threads_lanes(), 1);
    let second = GkThreadPool::new(1);
    futures::executor::block_on(second.spawn(|| ())).unwrap();
    assert_eq!(this_threads_lanes(), 1);
    assert!(LANES.with(|l| l.borrow()[0].is_for(&second.handle)));
}

/// A task cancelled by its own spawn (the pool shut down) drops a capture that spawns again
/// on this thread while the push holds the lane table: on the same pool (its lane, borrowed
/// again), and on a pool without a lane here (a one-off lane, the table being in use). No
/// double borrow; the first is cancelled, the second runs.
#[test]
fn spawn_from_a_cancelled_tasks_drop() {
    struct SpawnOnDrop {
        same: GkThreadPool,
        other: GkThreadPool,
        handles: std::sync::mpsc::Sender<crate::JoinHandle<u32>>,
    }
    impl Drop for SpawnOnDrop {
        fn drop(&mut self) {
            self.handles.send(self.same.spawn(|| 1)).unwrap();
            self.handles.send(self.other.spawn(|| 2)).unwrap();
        }
    }
    let pool = GkThreadPool::new(1);
    let other = GkThreadPool::new(1);
    assert!(pool.shutdown_timeout(Duration::from_secs(5)));
    let (handles, rx) = std::sync::mpsc::channel();
    let guard = SpawnOnDrop { same: pool.clone(), other: other.clone(), handles };
    let outer = pool.spawn(move || drop(guard));
    assert!(futures::executor::block_on(outer).unwrap_err().is_cancelled());
    assert!(futures::executor::block_on(rx.recv().unwrap()).unwrap_err().is_cancelled());
    assert_eq!(futures::executor::block_on(rx.recv().unwrap()).unwrap(), 2);
    assert_eq!(this_threads_lanes(), 1, "no lane on `other` from inside the push");
}

#[test]
fn spawn_returns_the_output() {
    let pool = GkThreadPool::new(2);
    assert_eq!(futures::executor::block_on(pool.spawn(|| 2 + 2)).unwrap(), 4);
}

/// A panic does not take its worker: the next task still runs.
#[test]
fn panic_is_a_join_error_and_the_pool_survives() {
    let pool = GkThreadPool::new(1);
    let err = futures::executor::block_on(pool.spawn(|| -> u32 { panic!("boom") })).unwrap_err();
    assert!(err.is_panic());
    assert_eq!(futures::executor::block_on(pool.spawn(|| 5)).unwrap(), 5);
}

/// A task dropped unrun (what the pool does with it at shutdown) resolves cancelled.
#[test]
fn dropped_task_is_cancelled() {
    let (task, handle) = new_task(|| 1);
    drop(GkTask { task: Some(task), mandatory: false });
    assert!(futures::executor::block_on(handle).unwrap_err().is_cancelled());
}

/// The system refuses the spare worker's thread while the only worker takes a task that
/// blocks. The next spawn sees the pool without a spare worker and starts it, so its task
/// does not wait behind the blocked one.
#[test]
fn refused_thread_start_is_retried_by_the_next_spawn() {
    use std::sync::mpsc;

    let pool = GkThreadPool::builder().core_threads(1).max_threads(2).keep_alive(None).build().unwrap();
    pool.handle.shared().refuse_thread_starts(1);
    let (release, gate) = mpsc::channel::<()>();
    let (started_tx, started_rx) = mpsc::channel::<()>();
    let held = pool.spawn(move || {
        started_tx.send(()).unwrap();
        gate.recv().is_ok()
    });
    // The worker tried to start the spare one before it ran the task.
    started_rx.recv().unwrap();
    assert_eq!(pool.stats().threads, 1);

    let (ran_tx, ran_rx) = mpsc::channel::<()>();
    let second = pool.spawn(move || ran_tx.send(()).unwrap());
    ran_rx.recv_timeout(Duration::from_secs(5)).expect("the second task waits behind the blocked one");
    assert_eq!(pool.stats().threads, 2);

    release.send(()).unwrap();
    assert!(futures::executor::block_on(held).unwrap());
    futures::executor::block_on(second).unwrap();
}

/// Several handles spawn in bursts on a pool that grows and, in the pauses, shrinks on a
/// short keep-alive, then the pool shuts down; many rounds. Every task's output arrives, and
/// every thread leaves. (Under miri: fewer and smaller rounds, with its scheduling and weak
/// memory; run it there with several seeds.)
#[test]
fn elastic_pool_stress() {
    let (rounds, bursts, tasks) = if cfg!(miri) { (2, 3, 5u64) } else { (40, 40, 20u64) };
    for round in 0..rounds {
        let pool = GkThreadPool::builder().core_threads(1).max_threads(4).keep_alive(Some(Duration::from_millis(1))).build().unwrap();
        let producers: Vec<_> = (0..3)
            .map(|_| {
                let pool = pool.clone();
                std::thread::spawn(move || {
                    let mut sum = 0;
                    for burst in 0..bursts {
                        let handles: Vec<_> = (0..tasks)
                            .map(|i| {
                                pool.spawn(move || {
                                    if i % 7 == 0 {
                                        std::thread::sleep(Duration::from_micros(200));
                                    }
                                    i
                                })
                            })
                            .collect();
                        sum += handles.into_iter().map(|h| futures::executor::block_on(h).unwrap()).sum::<u64>();
                        // Idle for longer than the keep-alive now and then, so threads leave.
                        if burst % 10 == 0 {
                            std::thread::sleep(Duration::from_millis(3));
                        }
                    }
                    sum
                })
            })
            .collect();
        for p in producers {
            assert_eq!(p.join().unwrap(), bursts * (0..tasks).sum::<u64>(), "round {round}");
        }
        assert!(pool.shutdown_timeout(Duration::from_secs(if cfg!(miri) { 600 } else { 10 })), "round {round}");
        assert_eq!(pool.stats().threads, 0, "round {round}");
    }
}

#[test]
fn every_task_runs() {
    let pool = GkThreadPool::builder().core_threads(2).max_threads(4).build().unwrap();
    let handles: Vec<_> = (0..1_000u32).map(|i| pool.spawn(move || i * 2)).collect();
    let sum: u32 = handles.into_iter().map(|h| futures::executor::block_on(h).unwrap()).sum();
    assert_eq!(sum, (0..1_000u32).map(|i| i * 2).sum::<u32>());
}

#[test]
fn spawned_tasks_overlap() {
    let pool = GkThreadPool::new(6);
    let begin = std::time::Instant::now();
    let handles: Vec<_> = (0..6).map(|_| pool.spawn(|| std::thread::sleep(Duration::from_millis(200)))).collect();
    for h in handles {
        futures::executor::block_on(h).unwrap();
    }
    // Six sleeps of 200 ms on six workers take about one sleep, not six.
    assert!(begin.elapsed() < Duration::from_millis(1000));
}
