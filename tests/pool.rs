//! The public surface of the pool, end to end: many spawners, mandatory tasks at shutdown, and
//! cancellation of what was queued when the pool shut down.

use std::{
    sync::mpsc,
    time::{Duration, Instant},
};

use adaptif_gatotkaca_threadpool::{DefaultThreadPool, JoinHandle};

fn assert_send<T: Send>() {}

#[test]
fn handles_and_pool_are_send() {
    assert_send::<DefaultThreadPool>();
    assert_send::<JoinHandle<u32>>();
}

/// Two threads spawn through their own clones of one pool: every task runs once, with its output.
#[test]
fn every_task_runs_across_handles() {
    let pool = DefaultThreadPool::builder().core_threads(2).max_threads(4).build().unwrap();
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

/// A mandatory task queued before the shutdown still runs when the same handle spawns again after
/// the shutdown began: the late spawn cancels only itself.
#[test]
fn spawn_after_shutdown_keeps_earlier_mandatory_tasks() {
    let pool = DefaultThreadPool::builder().core_threads(1).max_threads(1).build().unwrap();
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
    let outer = DefaultThreadPool::new(1);
    let waited = outer.spawn(|| {
        let inner = DefaultThreadPool::new(1);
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
    let keep = DefaultThreadPool::builder().core_threads(1).max_threads(2).keep_alive(Some(Duration::MAX)).build().unwrap();
    let spin = DefaultThreadPool::builder().core_threads(1).max_threads(2).spin(Duration::MAX).build().unwrap();
    // Let the workers reach their idle path before the first task.
    std::thread::sleep(Duration::from_millis(50));
    let (k, s) = (keep.spawn(|| 1), spin.spawn(|| 2));
    assert_eq!(within_5s(move || (futures::executor::block_on(k).unwrap(), futures::executor::block_on(s).unwrap())), (1, 2));
    assert!(within_5s(move || keep.shutdown_timeout(Duration::MAX)));
}

/// A panic in a thread hook is caught: the worker still serves tasks, and the pool shuts down.
#[test]
fn panicking_thread_hooks_keep_the_worker() {
    let pool = DefaultThreadPool::builder()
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
    let pool = DefaultThreadPool::builder()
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
    let pool = DefaultThreadPool::builder()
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
    let err = DefaultThreadPool::builder().thread_name("gk\0blocking").build().unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
}
