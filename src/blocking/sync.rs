//! The std primitives of the blocking pool. No mutex.
//!
//! The loom models (`tests/loom/`) build the pool's source files against their own `sync` module,
//! with the same names over loom's types. So the other modules take these items from here, not from
//! `std` directly, and a name added here is added there too.

pub(crate) use std::{
    sync::atomic::{AtomicBool, AtomicPtr, AtomicU32, AtomicU64, AtomicUsize, fence},
    thread,
};

/// Whether time passes. loom has no clock, so its stand-in says no.
pub(crate) const HAS_CLOCK: bool = true;

thread_local! {
    /// On a worker thread, the address of its pool (0 elsewhere).
    static WORKER_POOL: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Mark the calling thread as a worker of the pool at address `pool`.
pub(crate) fn set_worker_pool(pool: usize) {
    WORKER_POOL.with(|w| w.set(pool));
}

/// The address of the pool the calling thread is a worker of, or 0. Compared, never dereferenced.
pub(crate) fn worker_pool() -> usize {
    WORKER_POOL.with(std::cell::Cell::get)
}

/// Paces a wait for another thread (it is in the middle of a two-step operation, or about to
/// publish work): `spin` backs off exponentially, `snooze` does too and then yields the thread.
pub(crate) use crossbeam_utils::Backoff;

/// Whether the thread of `handle` has finished.
#[inline]
pub(crate) fn is_finished(handle: &thread::JoinHandle<()>) -> bool {
    handle.is_finished()
}

/// Parks the thread that created it (`std::thread::park`, a futex on Linux).
pub(crate) struct Parker(thread::Thread);

/// Wakes a [`Parker`]; a wake before the park is kept (one token).
#[derive(Clone)]
pub(crate) struct Unparker(thread::Thread);

/// `std::cell::UnsafeCell` with the `with` / `with_mut` access that loom's cell also has, so
/// the queues read the same against either.
pub(crate) struct UnsafeCell<T>(std::cell::UnsafeCell<T>);

impl<T> UnsafeCell<T> {
    pub(crate) fn new(data: T) -> Self {
        Self(std::cell::UnsafeCell::new(data))
    }

    #[inline]
    pub(crate) fn with<R>(&self, f: impl FnOnce(*const T) -> R) -> R {
        f(self.0.get())
    }

    #[inline]
    pub(crate) fn with_mut<R>(&self, f: impl FnOnce(*mut T) -> R) -> R {
        f(self.0.get())
    }
}

impl Parker {
    pub(crate) fn new() -> Self {
        Self(thread::current())
    }

    pub(crate) fn unparker(&self) -> Unparker {
        Unparker(self.0.clone())
    }

    /// Park for at most `timeout`. May return early.
    pub(crate) fn park(&self, timeout: Option<std::time::Duration>) {
        match timeout {
            Some(d) => thread::park_timeout(d),
            None => thread::park(),
        }
    }
}

impl Unparker {
    #[inline]
    pub(crate) fn unpark(&self) {
        self.0.unpark();
    }
}
