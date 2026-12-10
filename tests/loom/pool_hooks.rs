//! What the loom models need from inside the pool: compiled as a child of `src/blocking/pool.rs`.
#![cfg(loom)]

use super::*;

impl<J: Job, Q: JobQueue<J>> Shared<J, Q> {
    /// The models run without keep-alive: the counts of a worker that left the live count on
    /// keep-alive, was claimed meanwhile (module docs, "Shutdown"), takes its live count back and
    /// leaves at the shutdown.
    pub(crate) fn model_late_leaver(&self) {
        self.state.fetch_add(LIVE_ONE + UNPARK_ONE, SeqCst);
        self.exit(false);
    }
}

impl<J: Job, Q: JobQueue<J>> PoolHandle<J, Q> {
    /// One more worker, started idle (as growth starts one).
    pub(crate) fn model_start_worker(&self) {
        assert!(self.shared.reserve_worker(|_| true));
        assert!(Shared::start_reserved(&self.shared).unwrap());
    }
}
