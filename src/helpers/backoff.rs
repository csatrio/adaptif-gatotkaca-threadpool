//! Taken from crossbeam-utils (`src/backoff.rs`), <https://github.com/crossbeam-rs/crossbeam>, MIT OR Apache-2.0.
//! Copyright (c) 2019 The Crossbeam Project Developers.

use core::{cell::Cell, fmt, hint};

const YIELD_LIMIT: u32 = 10;

/// Performs exponential backoff in spin loops.
///
/// Backing off in spin loops reduces contention and improves overall performance.
///
/// This primitive executes *YIELD* or *PAUSE* instructions. It never yields the thread to the OS scheduler by itself.
/// Each step of the back off procedure takes roughly twice as long as the previous step.
pub struct Backoff {
    step: Cell<u32>,
}

impl Backoff {
    /// Creates a new `Backoff`.
    #[inline]
    pub fn new() -> Self {
        Self { step: Cell::new(0) }
    }

    /// Backs off in a blocking loop.
    ///
    /// This method should be used when we need to wait for another thread to make progress.
    ///
    /// The processor may yield using the *YIELD* or *PAUSE* instruction. The thread is not given up to the OS scheduler: a
    /// caller that needs that calls `std::thread::yield_now` once [`is_completed`] returns `true`.
    ///
    /// [`is_completed`]: Backoff::is_completed
    #[inline]
    pub fn snooze(&self) {
        for _ in 0..1 << self.step.get() {
            hint::spin_loop();
        }

        if self.step.get() <= YIELD_LIMIT {
            self.step.set(self.step.get() + 1);
        }
    }

    /// Returns `true` if exponential backoff has completed and blocking the thread is advised.
    #[inline]
    pub fn is_completed(&self) -> bool {
        self.step.get() > YIELD_LIMIT
    }
}

impl fmt::Debug for Backoff {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Backoff").field("step", &self.step).field("is_completed", &self.is_completed()).finish()
    }
}

impl Default for Backoff {
    fn default() -> Self {
        Self::new()
    }
}
