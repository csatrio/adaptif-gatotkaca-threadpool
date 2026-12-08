//! One submitted closure, its output, and the [`JoinHandle`] that awaits it.
//!
//! A task is one allocation, an `Arc<Task<F, R>>`, shared by the queue (through [`Runnable`]) and
//! the handle (through [`Joinable`]). The closure runs at most once: a worker runs it, or the
//! queue drops it unrun and the task resolves as cancelled. A panic in the closure is caught and
//! reaches the handle as a [`JoinError`].

use std::{
    any::Any,
    fmt,
    future::Future,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    task::{Context, Poll, Waker},
};

/// Why a [`JoinHandle`] has no output: the task was cancelled, or its closure panicked.
pub struct JoinError {
    repr: Repr,
}

enum Repr {
    Cancelled,
    Panic(Box<dyn Any + Send + 'static>),
}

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
            Repr::Panic(payload) => payload,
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

/// Awaits the output of a task spawned on a [`DefaultThreadPool`](crate::DefaultThreadPool).
///
/// Dropping it detaches the task: it still runs (or is cancelled), and its output is discarded.
/// Polling it again after it returned `Ready` panics, as for any future.
pub struct JoinHandle<R> {
    task: Option<Arc<dyn Joinable<R>>>,
}

impl<R> Future for JoinHandle<R> {
    type Output = Result<R, JoinError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Some(task) = self.task.as_ref() else { panic!("JoinHandle polled after it completed") };
        match task.poll_output(cx) {
            Poll::Ready(output) => {
                self.task = None;
                Poll::Ready(output)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

/// What the handle needs from its task, whatever the closure's type.
pub(crate) trait Joinable<R>: Send + Sync {
    fn poll_output(&self, cx: &mut Context<'_>) -> Poll<Result<R, JoinError>>;
}

/// What the queue needs from its task, whatever the closure's type.
pub(crate) trait Runnable: Send + Sync {
    /// Run the closure, unless it already started or was cancelled.
    fn run(&self);

    /// Drop the closure unrun and resolve the task as cancelled, unless it already started.
    fn cancel(&self);
}

struct Inner<F, R> {
    /// Until the task starts or is cancelled.
    func: Option<F>,
    /// Set once, when the task finishes.
    output: Option<Result<R, JoinError>>,
    /// The handle's waker, while it waits for `output`.
    waker: Option<Waker>,
}

struct Task<F, R> {
    inner: Mutex<Inner<F, R>>,
}

impl<F, R> Task<F, R> {
    /// Lock, ignoring poison: no critical section here runs user code, so the data stays valid.
    fn lock(&self) -> MutexGuard<'_, Inner<F, R>> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Store the output and wake the handle, if it waits. The waker is called outside the lock.
    fn finish(&self, output: Result<R, JoinError>) {
        let waker = {
            let mut inner = self.lock();
            inner.output = Some(output);
            inner.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

impl<F, R> Runnable for Task<F, R>
where
    F: FnOnce() -> R + Send,
    R: Send,
{
    fn run(&self) {
        let func = self.lock().func.take();
        let Some(func) = func else {
            return;
        };
        // The panic is the task's output, so it must not unwind into the worker.
        let output = catch_unwind(AssertUnwindSafe(func)).map_err(|payload| JoinError { repr: Repr::Panic(payload) });
        self.finish(output);
    }

    fn cancel(&self) {
        let func = self.lock().func.take();
        if let Some(func) = func {
            // Its captures drop before the handle sees the cancellation.
            drop(func);
            self.finish(Err(JoinError { repr: Repr::Cancelled }));
        }
    }
}

impl<F, R> Joinable<R> for Task<F, R>
where
    F: Send,
    R: Send,
{
    fn poll_output(&self, cx: &mut Context<'_>) -> Poll<Result<R, JoinError>> {
        let mut inner = self.lock();
        if let Some(output) = inner.output.take() {
            return Poll::Ready(output);
        }
        // Clone the waker only when the handle moved to another task.
        if !inner.waker.as_ref().is_some_and(|w| w.will_wake(cx.waker())) {
            inner.waker = Some(cx.waker().clone());
        }
        Poll::Pending
    }
}

/// A task for `func`: the queue's side and the handle's side, sharing one allocation.
pub(crate) fn new_task<F, R>(func: F) -> (Arc<dyn Runnable>, JoinHandle<R>)
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    let task = Arc::new(Task { inner: Mutex::new(Inner { func: Some(func), output: None, waker: None }) });
    let runnable: Arc<dyn Runnable> = task.clone();
    let joinable: Arc<dyn Joinable<R>> = task;
    (runnable, JoinHandle { task: Some(joinable) })
}

#[cfg(all(test, not(loom)))]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering::SeqCst};

    use super::*;

    #[test]
    fn output_reaches_the_handle() {
        let (task, handle) = new_task(|| 7);
        task.run();
        assert_eq!(futures::executor::block_on(handle).unwrap(), 7);
    }

    /// The closure runs at most once: a second `run` (or a `cancel` after it) changes nothing.
    #[test]
    fn runs_at_most_once() {
        let runs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = runs.clone();
        let (task, handle) = new_task(move || counted.fetch_add(1, SeqCst));
        task.run();
        task.run();
        task.cancel();
        assert_eq!(futures::executor::block_on(handle).unwrap(), 0);
        assert_eq!(runs.load(SeqCst), 1);
    }

    /// A task dropped unrun resolves cancelled, and its captures are released.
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

    #[test]
    fn panic_becomes_a_join_error() {
        let (task, handle) = new_task(|| -> u32 { panic!("boom") });
        task.run();
        let err = futures::executor::block_on(handle).unwrap_err();
        assert!(err.is_panic());
        assert_eq!(err.into_panic().downcast_ref::<&str>(), Some(&"boom"));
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
}
