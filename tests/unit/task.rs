//! Unit tests of `src/task.rs`, compiled as its child module, so they reach its private items.
#![cfg(not(loom))]

use std::{
    sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    task::Wake,
};

use super::*;

#[test]
fn output_reaches_the_handle() {
    let (task, handle) = new_task(|| 7);
    task.run();
    assert_eq!(futures::executor::block_on(handle).unwrap(), 7);
}

/// The closure runs once, and its captures are released after it.
#[test]
fn runs_once_and_releases_captures() {
    let runs = Arc::new(AtomicUsize::new(0));
    let counted = runs.clone();
    let (task, handle) = new_task(move || counted.fetch_add(1, SeqCst));
    task.run();
    assert_eq!(futures::executor::block_on(handle).unwrap(), 0);
    assert_eq!((runs.load(SeqCst), Arc::strong_count(&runs)), (1, 1));
}

/// A cancelled task resolves cancelled, and its captures are released.
#[test]
fn cancel_releases_captures() {
    let marker = Arc::new(());
    let held = marker.clone();
    let (task, handle) = new_task(move || drop(held));
    task.cancel();
    let err = futures::executor::block_on(handle).unwrap_err();
    assert!(err.is_cancelled());
    assert!(!err.is_panic());
    assert_eq!(Arc::strong_count(&marker), 1);
}

/// A panic in the `Drop` of the captures still resolves the handle as cancelled.
#[test]
fn panicking_capture_drop_still_cancels() {
    struct Bomb;
    impl Drop for Bomb {
        fn drop(&mut self) {
            panic!("drop bomb");
        }
    }
    let bomb = Bomb;
    let (task, handle) = new_task(move || drop(bomb));
    task.cancel();
    assert!(futures::executor::block_on(handle).unwrap_err().is_cancelled());
}

#[test]
fn panic_becomes_a_join_error() {
    let (task, handle) = new_task(|| -> u32 { panic!("boom") });
    task.run();
    let err = futures::executor::block_on(handle).unwrap_err();
    assert!(err.is_panic());
    assert_eq!(err.into_panic().downcast_ref::<&str>(), Some(&"boom"));
}

/// A detached task (its handle dropped first) still runs, and frees everything.
#[test]
fn detached_task_runs() {
    let ran = Arc::new(AtomicBool::new(false));
    let flag = ran.clone();
    let (task, handle) = new_task(move || flag.store(true, SeqCst));
    drop(handle);
    task.run();
    assert!(ran.load(SeqCst));
}

/// Counts its wakes.
struct CountWake(AtomicUsize);

impl Wake for CountWake {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, SeqCst);
    }
}

/// The handle replaces its waker when polled from another task, and only the last one is
/// woken; a poll with the same waker keeps it.
#[test]
fn the_latest_waker_is_woken() {
    let (task, mut handle) = new_task(|| 3);
    let (a, b) = (Arc::new(CountWake(AtomicUsize::new(0))), Arc::new(CountWake(AtomicUsize::new(0))));
    let (wa, wb) = (Waker::from(a.clone()), Waker::from(b.clone()));
    assert!(Pin::new(&mut handle).poll(&mut Context::from_waker(&wa)).is_pending());
    assert!(Pin::new(&mut handle).poll(&mut Context::from_waker(&wa)).is_pending());
    assert!(Pin::new(&mut handle).poll(&mut Context::from_waker(&wb)).is_pending());
    task.run();
    assert_eq!((a.0.load(SeqCst), b.0.load(SeqCst)), (0, 1));
    let Poll::Ready(out) = Pin::new(&mut handle).poll(&mut Context::from_waker(&wb)) else { panic!("finished") };
    assert_eq!(out.unwrap(), 3);
}

/// A handle that waits is woken by the run on another thread.
#[test]
fn waiting_handle_is_woken_by_the_run() {
    let flag = Arc::new(AtomicBool::new(false));
    let seen = flag.clone();
    let (task, handle) = new_task(move || {
        flag.store(true, SeqCst);
        5
    });
    let worker = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(20));
        task.run();
    });
    assert_eq!(futures::executor::block_on(handle).unwrap(), 5);
    assert!(seen.load(SeqCst));
    worker.join().unwrap();
}

/// Many runs racing their handles' polls on other threads: every output arrives.
#[test]
fn runs_race_polls() {
    let rounds = if cfg!(miri) { 20 } else { 2_000 };
    for i in 0..rounds {
        let (task, handle) = new_task(move || i);
        let worker = std::thread::spawn(move || task.run());
        assert_eq!(futures::executor::block_on(handle).unwrap(), i);
        worker.join().unwrap();
    }
}
