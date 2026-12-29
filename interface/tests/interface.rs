//! `BlockingExecutor` through the public API: an engine implements it, and generic code runs
//! over it.

use std::{fmt, future::Future, pin::Pin, task::Poll};

use adaptif_gatotkaca_threadpool_interface::BlockingExecutor;

#[derive(Debug)]
struct Panicked;

impl fmt::Display for Panicked {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("task panicked")
    }
}

impl std::error::Error for Panicked {}

/// Runs the closure at once, on the calling thread: an engine with no threads at all.
struct Inline;

struct Done<R>(Option<Result<R, Panicked>>);

impl<R> Unpin for Done<R> {}

impl<R> Future for Done<R> {
    type Output = Result<R, Panicked>;

    fn poll(mut self: Pin<&mut Self>, _: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        Poll::Ready(self.0.take().expect("polled after completion"))
    }
}

impl BlockingExecutor for Inline {
    type Error = Panicked;
    type Handle<R: Send + 'static> = Done<R>;

    fn spawn<F, R>(&self, func: F) -> Done<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        Done(Some(std::panic::catch_unwind(std::panic::AssertUnwindSafe(func)).map_err(|_| Panicked)))
    }

    fn is_my_pool(&self) -> bool {
        true
    }

    fn is_shutdown(&self) -> bool {
        false
    }
}

async fn double<E: BlockingExecutor>(executor: &E, n: u32) -> Option<u32> {
    executor.spawn(move || n * 2).await.ok()
}

#[test]
fn another_engine_implements_the_interface() {
    assert_eq!(futures::executor::block_on(double(&Inline, 21)), Some(42));
}

#[test]
fn spawn_mandatory_defaults_to_spawn() {
    let out = futures::executor::block_on(Inline.spawn_mandatory(|| "ran"));
    assert_eq!(out.unwrap(), "ran");
}

#[test]
fn a_panic_is_the_engines_error() {
    let out = futures::executor::block_on(Inline.spawn(|| -> u8 { panic!("boom") }));
    assert!(out.is_err());
}

async fn run(executor: impl BlockingExecutor) -> Option<u32> {
    executor.spawn(|| 5).await.ok()
}

#[test]
fn impl_parameter_takes_value_reference_arc_and_box() {
    use std::sync::Arc;
    futures::executor::block_on(async {
        assert_eq!(run(Inline).await, Some(5));
        assert_eq!(run(&Inline).await, Some(5));
        assert_eq!(run(Arc::new(Inline)).await, Some(5));
        assert_eq!(run(Box::new(Inline)).await, Some(5));
    });
}

fn state(executor: impl BlockingExecutor) -> (bool, bool) {
    (executor.is_my_pool(), executor.is_shutdown())
}

#[test]
fn ownership_and_shutdown_through_the_interface() {
    assert_eq!(state(Inline), (true, false));
    assert_eq!(state(&Inline), (true, false));
}
