//! [`GkThreadPool`] as a [`BlockingExecutor`]: each method forwards to the pool's own.

use adaptif_gatotkaca_threadpool_interface::BlockingExecutor;

use crate::{GkThreadPool, JoinError, JoinHandle};

impl BlockingExecutor for GkThreadPool {
    type Error = JoinError;
    type Handle<R: Send + 'static> = JoinHandle<R>;

    #[inline]
    fn spawn<F, R>(&self, func: F) -> JoinHandle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        GkThreadPool::spawn(self, func)
    }

    #[inline]
    fn spawn_mandatory<F, R>(&self, func: F) -> JoinHandle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        GkThreadPool::spawn_mandatory(self, func)
    }

    #[inline]
    fn is_my_pool(&self) -> bool {
        GkThreadPool::is_my_pool(self)
    }

    #[inline]
    fn is_shutdown(&self) -> bool {
        GkThreadPool::is_shutdown(self)
    }
}
