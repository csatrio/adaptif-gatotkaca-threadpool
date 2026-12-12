//! The interface of a blocking executor, independent of the engine behind it.
//!
//! Code that needs to run blocking closures off the calling thread takes a [`BlockingExecutor`]
//! instead of a pool type. [`GkThreadPool`](crate::GkThreadPool) implements it (feature `pool`,
//! on by default); so can an adapter over another engine, such as tokio's `spawn_blocking`, with
//! its own handle and error types. Build with `default-features = false` to get this interface
//! alone, without the pool.
//!
//! ```
//! use adaptif_gatotkaca_threadpool::BlockingExecutor;
//!
//! async fn checksum<E: BlockingExecutor>(executor: &E, data: Vec<u8>) -> Option<u32> {
//!     let handle = executor.spawn(move || data.iter().map(|&b| u32::from(b)).sum());
//!     handle.await.ok()
//! }
//! ```
//!
//! # Cost
//!
//! None beyond the engine's own. Dispatch is static (generics, no `dyn`), the handle is the
//! engine's own type (no boxing), and every forwarding method is `#[inline]`: calling the pool
//! through the trait compiles to the same code as calling it directly.

use std::{future::Future, sync::Arc};

/// An engine that runs blocking closures on threads of its own and hands back a future for each
/// result.
///
/// The handle and error types belong to the implementation, so an engine keeps its own (tokio's
/// `JoinHandle` and `JoinError`, or this crate's). Generic code sees only that awaiting the handle
/// yields the closure's output or an error.
///
/// The trait says nothing about the order tasks run in, how many threads there are, or what happens
/// to queued tasks at shutdown beyond what [`spawn_mandatory`](Self::spawn_mandatory) documents.
pub trait BlockingExecutor {
    /// Why a task produced no output: it panicked, or it was cancelled before it ran.
    type Error: std::error::Error + Send + Sync + 'static;

    /// The future [`spawn`](Self::spawn) returns. It resolves to the closure's output, or to
    /// [`Error`](Self::Error).
    type Handle<R: Send + 'static>: Future<Output = Result<R, Self::Error>> + Send;

    /// Run `func` on one of the executor's threads. The closure starts without the handle being
    /// polled; dropping the handle does not stop it.
    fn spawn<F, R>(&self, func: F) -> Self::Handle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static;

    /// [`spawn`](Self::spawn) for work that must not be lost when the executor shuts down (an
    /// `fsync`, a final write): an implementation that can, runs it instead of cancelling it.
    ///
    /// The default is [`spawn`](Self::spawn), for an engine with no such guarantee (an adapter
    /// over tokio's `spawn_blocking` keeps tokio's rule: a runtime that shuts down drops queued
    /// blocking tasks). Override it when the engine can promise more.
    #[inline]
    fn spawn_mandatory<F, R>(&self, func: F) -> Self::Handle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        self.spawn(func)
    }

    /// Whether this handle owns the executor, so its drop or shutdown ends it for every other
    /// handle. `false` for a handle that only shares it, such as a clone. An engine whose handles
    /// are all equal (tokio's runtime handle owns nothing) answers `false`.
    #[must_use]
    fn is_my_pool(&self) -> bool;

    /// Whether the executor has begun shutting down, as every handle sees it. Once `true`, it stays
    /// `true`. Work already running may still be finishing, and a task spawned now is cancelled
    /// (or run, if mandatory and the engine promises it).
    #[must_use]
    fn is_shutdown(&self) -> bool;
}

// Forwarding impls: a function taking `impl BlockingExecutor` accepts an executor, a reference to
// one, or one shared in an `Arc` or `Box`.
impl<T: BlockingExecutor + ?Sized> BlockingExecutor for &T {
    type Error = T::Error;
    type Handle<R: Send + 'static> = T::Handle<R>;

    #[inline]
    fn spawn<F, R>(&self, func: F) -> Self::Handle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        (**self).spawn(func)
    }

    #[inline]
    fn spawn_mandatory<F, R>(&self, func: F) -> Self::Handle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        (**self).spawn_mandatory(func)
    }

    #[inline]
    fn is_my_pool(&self) -> bool {
        (**self).is_my_pool()
    }

    #[inline]
    fn is_shutdown(&self) -> bool {
        (**self).is_shutdown()
    }
}

impl<T: BlockingExecutor + ?Sized> BlockingExecutor for Arc<T> {
    type Error = T::Error;
    type Handle<R: Send + 'static> = T::Handle<R>;

    #[inline]
    fn spawn<F, R>(&self, func: F) -> Self::Handle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        (**self).spawn(func)
    }

    #[inline]
    fn spawn_mandatory<F, R>(&self, func: F) -> Self::Handle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        (**self).spawn_mandatory(func)
    }

    #[inline]
    fn is_my_pool(&self) -> bool {
        (**self).is_my_pool()
    }

    #[inline]
    fn is_shutdown(&self) -> bool {
        (**self).is_shutdown()
    }
}

impl<T: BlockingExecutor + ?Sized> BlockingExecutor for Box<T> {
    type Error = T::Error;
    type Handle<R: Send + 'static> = T::Handle<R>;

    #[inline]
    fn spawn<F, R>(&self, func: F) -> Self::Handle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        (**self).spawn(func)
    }

    #[inline]
    fn spawn_mandatory<F, R>(&self, func: F) -> Self::Handle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        (**self).spawn_mandatory(func)
    }

    #[inline]
    fn is_my_pool(&self) -> bool {
        (**self).is_my_pool()
    }

    #[inline]
    fn is_shutdown(&self) -> bool {
        (**self).is_shutdown()
    }
}

#[cfg(feature = "pool")]
impl BlockingExecutor for crate::GkThreadPool {
    type Error = crate::JoinError;
    type Handle<R: Send + 'static> = crate::JoinHandle<R>;

    #[inline]
    fn spawn<F, R>(&self, func: F) -> crate::JoinHandle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        crate::GkThreadPool::spawn(self, func)
    }

    #[inline]
    fn spawn_mandatory<F, R>(&self, func: F) -> crate::JoinHandle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        crate::GkThreadPool::spawn_mandatory(self, func)
    }

    #[inline]
    fn is_my_pool(&self) -> bool {
        crate::GkThreadPool::is_my_pool(self)
    }

    #[inline]
    fn is_shutdown(&self) -> bool {
        crate::GkThreadPool::is_shutdown(self)
    }
}
