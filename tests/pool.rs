//! The public surface of the pool, end to end: many spawners, mandatory tasks at shutdown, and
//! cancellation of what was queued when the pool shut down.
#![cfg(feature = "pool")]

use std::{
    sync::mpsc,
    time::{Duration, Instant},
};

use adaptif_gatotkaca_threadpool::{GkPoolBuilder, GkPoolStats, GkThreadPool, JoinError, JoinHandle};

fn assert_send_sync<T: Send + Sync + std::fmt::Debug>() {}
fn assert_error<T: std::error::Error + Send + Sync + 'static>() {}

/// The auto traits and `Debug` of the public types, which no signature shows: a private field
/// that removes one is a break. `JoinError` converts into `Box<dyn Error + Send + Sync>`.
#[test]
fn public_types_are_send_sync_and_debug() {
    assert_send_sync::<GkThreadPool>();
    assert_send_sync::<GkPoolBuilder>();
    assert_send_sync::<GkPoolStats>();
    assert_send_sync::<JoinHandle<u32>>();
    assert_send_sync::<JoinError>();
    assert_error::<JoinError>();
    fn assert_unpin<T: Unpin>() {}
    assert_unpin::<JoinHandle<u32>>();
    let _: Box<dyn std::error::Error + Send + Sync> =
        Box::new(futures::executor::block_on(GkThreadPool::new(1).spawn(|| -> u32 { panic!("boom") })).unwrap_err());
}

/// Scoped threads spawn through one `&GkThreadPool`, without clones: every task runs once.
#[test]
fn threads_spawn_through_a_shared_reference() {
    let pool = GkThreadPool::builder().core_threads(2).max_threads(4).build().unwrap();
    let total: u64 = std::thread::scope(|s| {
        let spawners: Vec<_> = (0..4u64)
            .map(|t| {
                let pool = &pool;
                s.spawn(move || {
                    let handles: Vec<_> = (0..2_000u64).map(|i| pool.spawn(move || t * 10_000 + i)).collect();
                    handles.into_iter().map(|h| futures::executor::block_on(h).unwrap()).sum::<u64>()
                })
            })
            .collect();
        spawners.into_iter().map(|s| s.join().unwrap()).sum()
    });
    let expected: u64 = (0..4u64).map(|t| (0..2_000u64).map(|i| t * 10_000 + i).sum::<u64>()).sum();
    assert_eq!(total, expected);
}

/// A thread that spawned and is still alive (its lane in its thread-local) does not keep the
/// pool running: dropping the owner elsewhere shuts it down.
#[test]
fn a_live_spawning_thread_does_not_hold_the_shutdown() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    };

    let stopped = Arc::new(AtomicUsize::new(0));
    let pool = {
        let stopped = stopped.clone();
        GkThreadPool::builder()
            .core_threads(2)
            .max_threads(2)
            .on_thread_stop(move || {
                stopped.fetch_add(1, SeqCst);
            })
            .build()
            .unwrap()
    };
    let (dropped_tx, dropped) = mpsc::channel::<()>();
    let (release, gate) = mpsc::channel::<()>();
    let spawner = {
        let pool = pool.clone();
        std::thread::spawn(move || {
            futures::executor::block_on(pool.spawn(|| ())).unwrap();
            drop(pool);
            dropped_tx.send(()).unwrap();
            // Alive, with its lane, until released.
            gate.recv().unwrap();
        })
    };
    // Then `pool`, the owner, is the last handle.
    dropped.recv().unwrap();
    drop(pool);
    let begin = Instant::now();
    while stopped.load(SeqCst) < 2 {
        assert!(begin.elapsed() < Duration::from_secs(5), "the workers did not stop");
        std::thread::sleep(Duration::from_millis(1));
    }
    release.send(()).unwrap();
    spawner.join().unwrap();
}

/// `spawn` from another thread-local's destructor, in both orders of the thread's destructors:
/// with its lane table still there, and with the table destroyed (the spawn then takes a lane for
/// that task alone). The task runs either way. std does not fix the order, so the guard is set
/// before and after the table's first use. The destructor sends through a channel: `block_on`
/// needs a thread-local of its own, which may be gone by then.
#[test]
fn spawn_from_a_thread_local_destructor() {
    struct SpawnOnDrop(Option<(GkThreadPool, mpsc::Sender<u32>)>);
    impl Drop for SpawnOnDrop {
        fn drop(&mut self) {
            if let Some((pool, tx)) = self.0.take() {
                drop(pool.spawn(move || tx.send(7).unwrap()));
            }
        }
    }
    thread_local! {
        static GUARD: std::cell::RefCell<SpawnOnDrop> = const { std::cell::RefCell::new(SpawnOnDrop(None)) };
    }
    for guard_first in [false, true] {
        let pool = GkThreadPool::new(1);
        let (tx, rx) = mpsc::channel();
        let spawner = pool.clone();
        std::thread::spawn(move || {
            let arm = |spawner, tx| GUARD.with(|g| g.borrow_mut().0 = Some((spawner, tx)));
            if guard_first {
                arm(spawner.clone(), tx.clone());
            }
            futures::executor::block_on(spawner.spawn(|| ())).unwrap();
            if !guard_first {
                arm(spawner, tx);
            }
        })
        .join()
        .unwrap();
        assert_eq!(rx.recv_timeout(Duration::from_secs(5)).unwrap(), 7, "guard first: {guard_first}");
    }
}

/// A task spawns on its own pool from the worker thread, and awaits that task there.
#[test]
fn a_task_spawns_on_its_own_pool() {
    let pool = GkThreadPool::builder().core_threads(1).max_threads(2).build().unwrap();
    let inner_pool = pool.clone();
    let outer = pool.spawn(move || futures::executor::block_on(inner_pool.spawn(|| 5)).unwrap() + 1);
    assert_eq!(within_5s(move || futures::executor::block_on(outer).unwrap()), 6);
}

/// Two threads spawn through their own clones of one pool: every task runs once, with its output.
#[test]
fn every_task_runs_across_handles() {
    let pool = GkThreadPool::builder().core_threads(2).max_threads(4).build().unwrap();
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
    assert_eq!(total, expected);
}

/// Six sleeps of 500 ms on six threads overlap: the whole takes about one sleep.
#[test]
fn blocking_tasks_overlap_on_separate_threads() {
    let pool = GkThreadPool::new(6);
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
    let pool = GkThreadPool::builder().core_threads(1).max_threads(1).build().unwrap();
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

/// A mandatory task queued before the shutdown still runs when the same handle spawns again after
/// the shutdown began: the late spawn cancels only itself.
#[test]
fn spawn_after_shutdown_keeps_earlier_mandatory_tasks() {
    let pool = GkThreadPool::builder().core_threads(1).max_threads(1).build().unwrap();
    let (release, gate) = mpsc::channel::<()>();
    let (started_tx, started_rx) = mpsc::channel::<()>();
    let held = pool.spawn(move || {
        started_tx.send(()).unwrap();
        gate.recv().is_ok()
    });
    started_rx.recv().unwrap();
    let mandatory = pool.spawn_mandatory(|| "mandatory");
    // Begins the shutdown without waiting: the only worker is held by the gate.
    assert!(!pool.shutdown_timeout(Duration::ZERO));
    let late = pool.spawn(|| "late");
    release.send(()).unwrap();

    assert!(futures::executor::block_on(held).unwrap());
    assert_eq!(futures::executor::block_on(mandatory).unwrap(), "mandatory");
    assert!(futures::executor::block_on(late).unwrap_err().is_cancelled());
}

/// A task on one pool can shut down another pool and wait for it.
#[test]
fn shutdown_of_another_pool_from_a_worker_waits() {
    let outer = GkThreadPool::new(1);
    let waited = outer.spawn(|| {
        let inner = GkThreadPool::new(1);
        inner.shutdown_timeout(Duration::from_secs(5))
    });
    assert!(futures::executor::block_on(waited).unwrap());
}

/// Run `f` on a helper thread and fail if it takes longer than 5 s (a pool that lost its worker
/// would hang the test instead).
fn within_5s<R: Send + 'static>(f: impl FnOnce() -> R + Send + 'static) -> R {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || tx.send(f()).unwrap());
    rx.recv_timeout(Duration::from_secs(5)).expect("the pool hung")
}

/// `Duration::MAX` reads as "forever" for every duration option, and does not take a worker down.
#[test]
fn duration_max_means_forever() {
    let keep = GkThreadPool::builder().core_threads(1).max_threads(2).keep_alive(Some(Duration::MAX)).build().unwrap();
    let spin = GkThreadPool::builder().core_threads(1).max_threads(2).spin(Duration::MAX).build().unwrap();
    // Let the workers reach their idle path before the first task.
    std::thread::sleep(Duration::from_millis(50));
    let (k, s) = (keep.spawn(|| 1), spin.spawn(|| 2));
    assert_eq!(within_5s(move || (futures::executor::block_on(k).unwrap(), futures::executor::block_on(s).unwrap())), (1, 2));
    assert!(within_5s(move || keep.shutdown_timeout(Duration::MAX)));
}

/// A panic in a thread hook is caught: the worker still serves tasks, and the pool shuts down.
#[test]
fn panicking_thread_hooks_keep_the_worker() {
    let pool = GkThreadPool::builder()
        .core_threads(1)
        .max_threads(1)
        .on_thread_start(|| panic!("start hook"))
        .on_thread_stop(|| panic!("stop hook"))
        .build()
        .unwrap();
    let task = pool.spawn(|| 3);
    assert_eq!(within_5s(move || futures::executor::block_on(task).unwrap()), 3);
    assert!(within_5s(move || pool.shutdown_timeout(Duration::from_secs(5))));
}

/// A hook panics with a payload whose own `Drop` panics: neither panic takes the worker.
#[test]
fn hook_panic_with_a_panicking_payload_keeps_the_worker() {
    struct Bomb;
    impl Drop for Bomb {
        fn drop(&mut self) {
            panic!("the payload's drop");
        }
    }
    let pool = GkThreadPool::builder()
        .core_threads(1)
        .max_threads(1)
        .on_thread_start(|| std::panic::panic_any(Bomb))
        .on_thread_stop(|| std::panic::panic_any(Bomb))
        .build()
        .unwrap();
    let task = pool.spawn(|| 3);
    assert_eq!(within_5s(move || futures::executor::block_on(task).unwrap()), 3);
    assert!(within_5s(move || pool.shutdown_timeout(Duration::from_secs(5))));
}

/// Only the handle from `build` or `new` is the owner: a clone is not, nor is a clone of a clone.
#[test]
fn only_the_built_handle_is_the_owner() {
    let built = GkThreadPool::builder().build().unwrap();
    let new = GkThreadPool::new(1);
    assert!(built.is_my_pool() && new.is_my_pool());
    let clone = built.clone();
    assert!(!clone.is_my_pool() && !clone.clone().is_my_pool());
    assert!(built.is_my_pool(), "cloning does not give the ownership away");
}

/// While the owner is alive, a clone cannot shut the pool down: neither by its `shutdown_timeout`
/// nor by its drop.
#[test]
fn a_clone_cannot_shut_the_pool_down() {
    let owner = GkThreadPool::new(1);
    let clone = owner.clone();
    assert!(!clone.shutdown_timeout(Duration::from_secs(5)));
    assert_eq!(futures::executor::block_on(clone.spawn(|| 1)).unwrap(), 1);
    drop(clone);
    assert_eq!(futures::executor::block_on(owner.spawn(|| 2)).unwrap(), 2);
    assert_eq!(owner.stats().threads, 1);
}

/// The owner's drop shuts the pool down while clones are left: what they spawn is cancelled.
#[test]
fn the_owners_drop_shuts_the_pool_down() {
    let owner = GkThreadPool::new(1);
    let clone = owner.clone();
    drop(owner);
    assert!(futures::executor::block_on(clone.spawn(|| 1)).unwrap_err().is_cancelled());
}

/// `is_shutdown` is false while the pool runs, and every handle sees it once the owner shut the pool
/// down. A clone's `shutdown_timeout` still does nothing then.
#[test]
fn is_shutdown_is_seen_by_every_handle() {
    let owner = GkThreadPool::new(1);
    let clone = owner.clone();
    assert!(!owner.is_shutdown() && !clone.is_shutdown());
    assert!(owner.shutdown_timeout(Duration::from_secs(5)));
    assert!(owner.is_shutdown() && clone.is_shutdown());
    assert!(!clone.shutdown_timeout(Duration::from_secs(5)));
}

/// The owner's drop is a shutdown too, and a clone sees it.
#[test]
fn is_shutdown_after_the_owners_drop() {
    let owner = GkThreadPool::new(1);
    let clone = owner.clone();
    assert!(!clone.is_shutdown());
    drop(owner);
    assert!(clone.is_shutdown());
}

/// Once the last handle is dropped the workers stop by themselves, whichever handle goes last.
#[test]
fn dropping_every_handle_stops_the_threads() {
    for owner_first in [true, false] {
        let (stopped_tx, stopped) = mpsc::channel();
        let owner =
            GkThreadPool::builder().core_threads(2).max_threads(2).on_thread_stop(move || stopped_tx.send(()).unwrap()).build().unwrap();
        let clone = owner.clone();
        let (first, last) = if owner_first { (owner, clone) } else { (clone, owner) };
        drop(first);
        drop(last);
        for _ in 0..2 {
            stopped.recv_timeout(Duration::from_secs(5)).unwrap_or_else(|e| panic!("owner first: {owner_first}: {e}"));
        }
    }
}

/// A task spawned after shutdown began is cancelled, not run.
#[test]
fn spawn_after_shutdown_is_cancelled() {
    let pool = GkThreadPool::new(1);
    let late = pool.clone();
    assert!(pool.shutdown_timeout(Duration::from_secs(5)));
    let err = futures::executor::block_on(late.spawn(|| 1)).unwrap_err();
    assert!(err.is_cancelled());
}

/// Threads above `core_threads` grow under load and exit once idle for `keep_alive`; the core stays.
#[test]
fn threads_above_core_exit_after_keep_alive() {
    let pool = GkThreadPool::builder().core_threads(1).max_threads(4).keep_alive(Some(Duration::from_millis(50))).build().unwrap();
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

/// CPU time of the calling thread so far, in clock ticks (user + system).
#[cfg(target_os = "linux")]
fn thread_cpu_ticks() -> u64 {
    let stat = std::fs::read_to_string("/proc/thread-self/stat").unwrap();
    // The fields after the name (which may hold spaces): the state is field 3, `utime` 14, `stime` 15.
    let fields: Vec<&str> = stat.rsplit_once(')').unwrap().1.split_whitespace().collect();
    fields[11].parse::<u64>().unwrap() + fields[12].parse::<u64>().unwrap()
}

/// With a zero `keep_alive`, an idle worker that may not leave (the core thread) sleeps: it must
/// not come back at once to ask again, for ever.
#[cfg(target_os = "linux")]
#[test]
fn zero_keep_alive_does_not_spin() {
    let (tx, rx) = mpsc::channel();
    let pool = GkThreadPool::builder()
        .core_threads(1)
        .max_threads(1)
        .keep_alive(Some(Duration::ZERO))
        .on_thread_stop(move || tx.send(thread_cpu_ticks()).unwrap())
        .build()
        .unwrap();
    assert_eq!(futures::executor::block_on(pool.spawn(|| 1)).unwrap(), 1);
    std::thread::sleep(Duration::from_millis(500));
    assert!(pool.shutdown_timeout(Duration::from_secs(5)));
    // A spinning worker would have used about 500 ms: 50 ticks at the usual 100 per second.
    let ticks = rx.recv().unwrap();
    assert!(ticks < 20, "the idle worker used {ticks} clock ticks of CPU");
}

/// A thread name the system cannot take is an error from `build`, not a panic.
#[test]
fn thread_name_with_nul_is_an_error() {
    let err = GkThreadPool::builder().thread_name("gk\0blocking").build().unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
}
