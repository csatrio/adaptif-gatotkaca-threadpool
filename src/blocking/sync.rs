//! std or loom primitives for the blocking pool. The std side has no mutex. Build with `--cfg loom` to run the model tests
//! (`blocking::loom_tests`) against loom's versions.

#[cfg(not(loom))]
mod imp {
    pub(crate) use std::{
        sync::atomic::{AtomicBool, AtomicPtr, AtomicU32, AtomicU64, AtomicUsize, fence},
        thread,
    };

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
}

#[cfg(loom)]
mod imp {
    pub(crate) use loom::{
        cell::UnsafeCell,
        sync::{
            Arc, Mutex,
            atomic::{AtomicBool, AtomicPtr, AtomicU32, AtomicU64, AtomicUsize, fence},
        },
        thread,
    };

    /// `crossbeam_utils::Backoff` for the models: every step yields to loom's scheduler, which
    /// does not run the other thread otherwise.
    pub(crate) struct Backoff;

    impl Backoff {
        pub(crate) fn new() -> Self {
            Self
        }

        pub(crate) fn spin(&self) {
            loom::thread::yield_now();
        }

        pub(crate) fn snooze(&self) {
            loom::thread::yield_now();
        }
    }

    /// loom's `JoinHandle` cannot tell: the models keep every handle until the shutdown.
    pub(crate) fn is_finished(_handle: &thread::JoinHandle<()>) -> bool {
        false
    }

    // The one mutex left, in the loom models only (the shipped `Parker` is `thread::park`): a flag
    // under a mutex and condvar, because loom turns an `unpark` of a thread blocked on a mutex
    // into a spurious mutex wake (and fails), where std just keeps the token.
    struct Inner {
        token: Mutex<bool>,
        cond: loom::sync::Condvar,
    }

    pub(crate) struct Parker(Arc<Inner>);

    #[derive(Clone)]
    pub(crate) struct Unparker(Arc<Inner>);

    impl Parker {
        pub(crate) fn new() -> Self {
            Self(Arc::new(Inner { token: Mutex::new(false), cond: loom::sync::Condvar::new() }))
        }

        pub(crate) fn unparker(&self) -> Unparker {
            Unparker(self.0.clone())
        }

        /// loom has no timed wait here: the model runs without keep-alive.
        pub(crate) fn park(&self, _timeout: Option<std::time::Duration>) {
            let mut token = self.0.token.lock().unwrap();
            while !*token {
                token = self.0.cond.wait(token).unwrap();
            }
            *token = false;
        }
    }

    impl Unparker {
        pub(crate) fn unpark(&self) {
            *self.0.token.lock().unwrap() = true;
            self.0.cond.notify_one();
        }
    }
}

pub(crate) use imp::*;
