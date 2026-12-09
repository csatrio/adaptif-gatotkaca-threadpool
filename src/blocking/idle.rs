//! The pool's state word, after tokio's idle-worker tracking
//! (`tokio/src/runtime/scheduler/multi_thread/idle.rs`, MIT, Copyright (c) Tokio Contributors),
//! extended with a live-thread count (the pool grows and shrinks) and a shutdown bit.
//!
//! One `AtomicU64`: `searching | unparked << 16 | live << 32 | shutdown << 63`.
//!
//! - `live`: worker threads that exist (or are being started).
//! - `unparked`: live workers not counted as sleeping (running a job, searching, or about to
//!   park). `live - unparked` is the number of workers counted as sleeping (the `pool` module
//!   docs, "Sleepers", say how the sleeping bitmap follows it).
//! - `searching`: workers looking for a job. While one searches, a producer does not wake anyone:
//!   the searcher will find the job, and when the last searcher finds one it wakes the next
//!   worker if more are queued.

/// One searching worker.
pub(crate) const SEARCH_ONE: u64 = 1;
/// One unparked worker.
pub(crate) const UNPARK_ONE: u64 = 1 << 16;
/// One live worker.
pub(crate) const LIVE_ONE: u64 = 1 << 32;
/// The pool is shutting down.
pub(crate) const SHUTDOWN: u64 = 1 << 63;

const FIELD: u64 = 0xffff;

/// Most worker threads a pool can have (each count must fit its 16-bit field).
pub(crate) const MAX_THREADS: usize = 0x7fff;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct State(pub(crate) u64);

impl State {
    #[inline]
    pub(crate) fn searching(self) -> usize {
        (self.0 & FIELD) as usize
    }

    #[inline]
    pub(crate) fn unparked(self) -> usize {
        ((self.0 >> 16) & FIELD) as usize
    }

    #[inline]
    pub(crate) fn live(self) -> usize {
        ((self.0 >> 32) & FIELD) as usize
    }

    /// Workers counted as sleeping. Saturating: `unparked` passes `live` for a moment when a
    /// shutdown's sweep counts a worker that a waker counted too, or one that had just left the
    /// live count on keep-alive (the `pool` module docs, "Sleepers" and "Shutdown").
    #[inline]
    pub(crate) fn sleeping(self) -> usize {
        self.live().saturating_sub(self.unparked())
    }

    #[inline]
    pub(crate) fn is_shutdown(self) -> bool {
        self.0 & SHUTDOWN != 0
    }

    /// A producer that just pushed should wake a sleeper: nobody searches and someone sleeps.
    #[inline]
    pub(crate) fn should_wake(self) -> bool {
        !self.is_shutdown() && self.searching() == 0 && self.unparked() < self.live()
    }

    /// No worker would take a job pushed now: nobody searches, nobody sleeps. Below
    /// `max_threads` the pool always keeps a spare worker, so this means a thread start failed
    /// (the `pool` module docs, "Growth").
    #[inline]
    pub(crate) fn lacks_spare(self) -> bool {
        !self.is_shutdown() && self.searching() == 0 && self.unparked() >= self.live()
    }
}

impl std::fmt::Debug for State {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("State")
            .field("live", &self.live())
            .field("unparked", &self.unparked())
            .field("searching", &self.searching())
            .field("shutdown", &self.is_shutdown())
            .finish()
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;

    #[test]
    fn fields() {
        let s = State(3 * LIVE_ONE + 2 * UNPARK_ONE + SEARCH_ONE);
        assert_eq!((s.live(), s.unparked(), s.searching(), s.sleeping()), (3, 2, 1, 1));
        assert!(!s.should_wake());
        let s = State(s.0 - SEARCH_ONE);
        assert!(s.should_wake());
        assert!(!State(s.0 | SHUTDOWN).should_wake());
        assert!((MAX_THREADS as u64) < FIELD);
        // Every worker runs a job: no spare. A searcher or a sleeper is one.
        let busy = State(2 * LIVE_ONE + 2 * UNPARK_ONE);
        assert!(busy.lacks_spare());
        assert!(!State(busy.0 + SEARCH_ONE).lacks_spare());
        assert!(!State(busy.0 + LIVE_ONE).lacks_spare());
        assert!(!State(busy.0 | SHUTDOWN).lacks_spare());
        // A wake counted twice for a moment at shutdown: no sleeper, and no overflow.
        let s = State(2 * LIVE_ONE + 3 * UNPARK_ONE + SHUTDOWN);
        assert_eq!(s.sleeping(), 0);
    }
}
