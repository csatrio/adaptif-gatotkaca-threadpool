//! One submitted closure, its output, and the [`JoinHandle`] that awaits it. No mutex.
//!
//! A task is one allocation, an `Arc<Task<F, R>>`, shared by the queue (through [`RunHandle`]) and
//! the handle (through [`Joinable`]). Its fields are plain cells, handed over by one atomic state
//! word with two bits, after tokio's join-waker protocol:
//!
//! - `func`: only the queue's side touches it, through the one [`RunHandle`], which `run` and
//!   `cancel` consume. So the closure runs at most once, and nobody races for it.
//! - `output`: the queue's side writes it once, then sets `COMPLETE` (`AcqRel`); the handle reads
//!   it only after it sees `COMPLETE` (`Acquire`).
//! - `waker`: the handle writes it only while `JOIN_WAKER` is clear, then sets the bit (`AcqRel`).
//!   While the bit is set, both sides only read it: the queue's side wakes it after setting
//!   `COMPLETE`. To replace it, the handle clears the bit with a CAS that fails once `COMPLETE` is
//!   set; a failed CAS means the output is ready.
//!
//! A panic in the closure is caught and reaches the handle as a [`JoinError`].

use std::{
    any::Any,
    fmt,
    future::Future,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    sync::{
        Arc,
        atomic::Ordering::{AcqRel, Acquire},
    },
    task::{Context, Poll, Waker},
};

use crate::blocking::sync::{AtomicUsize, UnsafeCell};

/// Why a [`JoinHandle`] has no output: the task was cancelled, or its closure panicked.
pub struct JoinError {
    repr: Repr,
}

enum Repr {
    Cancelled,
    Panic(Payload),
}

/// A panic payload. It is only ever moved: nothing reads the value through a shared reference.
struct Payload(Box<dyn Any + Send + 'static>);

// SAFETY: `Sync` lets threads share `&Payload`, and nothing can reach the boxed value (which is
// only `Send`) through one: the field is private to this module, and its one use moves the box
// out of an owned `JoinError` (`into_panic`). The `&JoinError` methods (`is_panic`, `Debug`,
// `Display`) look at the variant only. So `JoinError` is `Sync`, as callers' error types need
// (`Box<dyn Error + Send + Sync>`).
unsafe impl Sync for Payload {}

impl JoinError {
    /// Whether the task never ran: the pool dropped it, at shutdown or after it began.
    pub fn is_cancelled(&self) -> bool {
        matches!(self.repr, Repr::Cancelled)
    }

    /// Whether the closure panicked.
    pub fn is_panic(&self) -> bool {
        matches!(self.repr, Repr::Panic(_))
    }

    /// The panic payload, as `std::thread::JoinHandle::join` gives it.
    ///
    /// # Panics
    /// If the task was cancelled rather than panicking.
    pub fn into_panic(self) -> Box<dyn Any + Send + 'static> {
        match self.repr {
            Repr::Panic(Payload(payload)) => payload,
            Repr::Cancelled => panic!("`JoinError` is a cancellation, not a panic"),
        }
    }
}

impl fmt::Debug for JoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.repr {
            Repr::Cancelled => f.write_str("JoinError::Cancelled"),
            Repr::Panic(_) => f.write_str("JoinError::Panic(..)"),
        }
    }
}

impl fmt::Display for JoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.repr {
            Repr::Cancelled => f.write_str("task was cancelled"),
            Repr::Panic(_) => f.write_str("task panicked"),
        }
    }
}

impl std::error::Error for JoinError {}

/// Awaits the output of a task spawned on a [`GkThreadPool`](crate::GkThreadPool).
///
/// Dropping it detaches the task: it still runs (or is cancelled), and its output is discarded.
/// Polling it again after it returned `Ready` panics, as for any future.
pub struct JoinHandle<R> {
    task: Option<Arc<dyn Joinable<R>>>,
}

impl<R> fmt::Debug for JoinHandle<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JoinHandle").field("completed", &self.task.is_none()).finish()
    }
}

impl<R> Future for JoinHandle<R> {
    type Output = Result<R, JoinError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Some(task) = self.task.as_ref() else { panic!("JoinHandle polled after it completed") };
        // SAFETY: `self` is the task's only handle (`new_task` makes one, and it is not `Clone`),
        // and `poll` takes it by `&mut`: one call at a time.
        match unsafe { task.poll_output(cx) } {
            Poll::Ready(output) => {
                self.task = None;
                Poll::Ready(output)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

/// What the handle needs from its task, whatever the closure's type.
trait Joinable<R>: Send + Sync {
    /// The output if the task finished; otherwise registers `cx`'s waker.
    ///
    /// # Safety
    /// Called only by the task's one [`JoinHandle`], one call at a time.
    unsafe fn poll_output(&self, cx: &mut Context<'_>) -> Poll<Result<R, JoinError>>;
}

/// What the queue needs from its task, whatever the closure's type. Called through the one
/// [`RunHandle`], which each method consumes.
trait Runnable: Send + Sync {
    /// Run the closure and store its output (or its panic) for the handle.
    fn run(self: Arc<Self>);

    /// Drop the closure unrun and resolve the task as cancelled.
    fn cancel(self: Arc<Self>);
}

/// The queue's side of a task. Not `Clone`: the closure has one owner, so it runs at most once.
pub(crate) struct RunHandle(Arc<dyn Runnable>);

impl RunHandle {
    /// Run the closure, and store its output (or its panic) for the handle.
    #[inline]
    pub(crate) fn run(self) {
        self.0.run();
    }

    /// Drop the closure unrun; the handle resolves as cancelled.
    #[inline]
    pub(crate) fn cancel(self) {
        self.0.cancel();
    }
}

/// The task finished: `output` is written.
const COMPLETE: usize = 0b01;
/// `waker` holds the handle's waker, and the queue's side may read it.
const JOIN_WAKER: usize = 0b10;

struct Task<F, R> {
    /// `COMPLETE | JOIN_WAKER`.
    state: AtomicUsize,
    /// The closure, until it runs or is cancelled. Only the [`RunHandle`] touches it.
    func: UnsafeCell<Option<F>>,
    /// Written once before `COMPLETE`; taken by the handle after it sees `COMPLETE`.
    output: UnsafeCell<Option<Result<R, JoinError>>>,
    /// The handle's waker; see the module docs for who may access it when.
    waker: UnsafeCell<Option<Waker>>,
}

// SAFETY: the cells are handed over by `state`, as the module docs say: `func` is touched by one
// thread (the one `RunHandle`'s), `output` once by the queue's side and then once by the handle,
// `waker` by the handle alone while `JOIN_WAKER` is clear, and only read by both while it is set.
// What crosses threads is `F` (to a worker) and `R` (to the handle), both `Send`; `Waker` is
// `Send + Sync`.
unsafe impl<F: Send, R: Send> Sync for Task<F, R> {}
// SAFETY: as for `Sync`: owning a `Task` on another thread moves at most an `F`, an `R` and a
// `Waker`, all `Send`.
unsafe impl<F: Send, R: Send> Send for Task<F, R> {}

impl<F, R> Task<F, R> {
    /// Store the output, set `COMPLETE`, and wake the handle if it waits.
    ///
    /// # Safety
    /// Called once, by the queue's side.
    unsafe fn complete(&self, output: Result<R, JoinError>) {
        // SAFETY: the handle reads `output` only after it sees `COMPLETE`, which is set below, and
        // the queue's side writes it once (the caller's contract).
        self.output.with_mut(|o| unsafe { *o = Some(output) });
        // Release: the output before `COMPLETE`. Acquire: the handle's waker, if `JOIN_WAKER`.
        let prev = self.state.fetch_or(COMPLETE, AcqRel);
        if prev & JOIN_WAKER != 0 {
            // SAFETY: `JOIN_WAKER` was set and `COMPLETE` now is: the handle can no longer clear
            // the bit (its CAS fails), so it does not write the waker; both sides only read it.
            self.waker.with(|w| unsafe {
                if let Some(waker) = &*w {
                    waker.wake_by_ref();
                }
            });
        }
    }

    /// The output, once `COMPLETE` was seen with `Acquire`.
    ///
    /// # Safety
    /// Called by the handle, once, after it saw `COMPLETE`.
    unsafe fn take_output(&self) -> Result<R, JoinError> {
        // SAFETY: `COMPLETE` was seen with `Acquire`: the output was written before it, and the
        // queue's side no longer touches it.
        self.output.with_mut(|o| unsafe { (*o).take() }).expect("the output is written before `COMPLETE` is set")
    }
}

impl<F, R> Runnable for Task<F, R>
where
    F: FnOnce() -> R + Send,
    R: Send,
{
    fn run(self: Arc<Self>) {
        // SAFETY: only the one `RunHandle` touches `func`, and it is being consumed.
        let Some(func) = self.func.with_mut(|f| unsafe { (*f).take() }) else { return };
        // The panic is the task's output, so it must not unwind into the worker.
        let output = catch_unwind(AssertUnwindSafe(func)).map_err(|payload| JoinError { repr: Repr::Panic(Payload(payload)) });
        // SAFETY: the queue's side, once (the `RunHandle` is consumed).
        unsafe { self.complete(output) };
    }

    fn cancel(self: Arc<Self>) {
        // SAFETY: only the one `RunHandle` touches `func`, and it is being consumed.
        let func = self.func.with_mut(|f| unsafe { (*f).take() });
        if func.is_some() {
            // The captures drop before the handle sees the cancellation. A panic in their `Drop`
            // must not leave the handle waiting forever.
            let _ = catch_unwind(AssertUnwindSafe(move || drop(func)));
            // SAFETY: the queue's side, once (the `RunHandle` is consumed).
            unsafe { self.complete(Err(JoinError { repr: Repr::Cancelled })) };
        }
    }
}

impl<F, R> Joinable<R> for Task<F, R>
where
    F: Send,
    R: Send,
{
    unsafe fn poll_output(&self, cx: &mut Context<'_>) -> Poll<Result<R, JoinError>> {
        let state = self.state.load(Acquire);
        if state & COMPLETE != 0 {
            // SAFETY: `COMPLETE` seen with `Acquire`; the one handle, once (it stops polling).
            return Poll::Ready(unsafe { self.take_output() });
        }
        if state & JOIN_WAKER != 0 {
            // SAFETY: the bit is set: both sides may only read the waker, and we read.
            let same = self.waker.with(|w| unsafe { (*w).as_ref().is_some_and(|w| w.will_wake(cx.waker())) });
            if same {
                return Poll::Pending;
            }
            // Take the waker back to replace it. Only `COMPLETE` can have changed meanwhile.
            if self.state.compare_exchange(JOIN_WAKER, 0, AcqRel, Acquire).is_err() {
                // SAFETY: the CAS failed, so `COMPLETE` is set, seen with `Acquire`.
                return Poll::Ready(unsafe { self.take_output() });
            }
        }
        // SAFETY: `JOIN_WAKER` is clear and only we set it: the queue's side does not read the
        // waker (it reads it only after seeing the bit in the same read-modify-write that sets
        // `COMPLETE`), so we are its only user.
        self.waker.with_mut(|w| unsafe { *w = Some(cx.waker().clone()) });
        // Release: the waker before the bit.
        match self.state.compare_exchange(0, JOIN_WAKER, AcqRel, Acquire) {
            Ok(_) => Poll::Pending,
            // SAFETY: `COMPLETE` was set meanwhile (the only other change), seen with `Acquire`.
            Err(_) => Poll::Ready(unsafe { self.take_output() }),
        }
    }
}

/// A task for `func`: the queue's side and the handle's side, sharing one allocation.
pub(crate) fn new_task<F, R>(func: F) -> (RunHandle, JoinHandle<R>)
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    let task = Arc::new(Task {
        state: AtomicUsize::new(0),
        func: UnsafeCell::new(Some(func)),
        output: UnsafeCell::new(None),
        waker: UnsafeCell::new(None),
    });
    let runnable: Arc<dyn Runnable> = task.clone();
    let joinable: Arc<dyn Joinable<R>> = task;
    (RunHandle(runnable), JoinHandle { task: Some(joinable) })
}

#[cfg(all(test, not(loom)))]
mod tests {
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
}
