//! loom stand-ins for `src/blocking/sync.rs`: the same names, over loom's primitives.

pub(crate) use loom::{
    cell::UnsafeCell,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicPtr, AtomicU32, AtomicU64, AtomicUsize, fence},
    },
    thread,
};

/// loom has no clock: in the models, with a zero `keep_alive`, a worker asks to leave once per park.
pub(crate) const HAS_CLOCK: bool = false;

loom::thread_local! {
    static WORKER_POOL: std::cell::Cell<usize> = std::cell::Cell::new(0);
}

pub(crate) fn set_worker_pool(pool: usize) {
    WORKER_POOL.with(|w| w.set(pool));
}

pub(crate) fn worker_pool() -> usize {
    WORKER_POOL.with(std::cell::Cell::get)
}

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
