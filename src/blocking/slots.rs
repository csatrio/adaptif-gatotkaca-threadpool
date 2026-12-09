//! The pool's worker slots, without locks: a fixed table of `max_threads` [`Slot`]s, and
//! [`Bitmap`]s over it (which slots are in use, which workers sleep and can be claimed). How the
//! pool uses them, and the invariants, are in the `pool` module docs.

use std::sync::atomic::Ordering::{Acquire, Release, SeqCst};

use super::sync::{AtomicBool, AtomicU32, AtomicU64, Backoff, Unparker, UnsafeCell, is_finished, thread};

/// One bit per slot. Every operation is a `SeqCst` read-modify-write: the sleeping bits take part
/// in the pool's handshakes with the state word (see the `pool` module docs).
pub(crate) struct Bitmap {
    words: Box<[AtomicU64]>,
    bits: usize,
}

impl Bitmap {
    pub(crate) fn new(bits: usize) -> Self {
        Self { words: (0..bits.div_ceil(64)).map(|_| AtomicU64::new(0)).collect(), bits }
    }

    /// Set bit `i`.
    #[inline]
    pub(crate) fn set(&self, i: usize) {
        self.words[i / 64].fetch_or(1 << (i % 64), SeqCst);
    }

    /// Clear bit `i`; whether this call cleared it (it was set).
    #[inline]
    pub(crate) fn clear(&self, i: usize) -> bool {
        let bit = 1 << (i % 64);
        self.words[i / 64].fetch_and(!bit, SeqCst) & bit != 0
    }

    /// Clear the lowest set bit, in one pass; its index. `None` if the pass found none (bits set
    /// meanwhile behind it are missed).
    pub(crate) fn take_lowest(&self) -> Option<usize> {
        for (w, word) in self.words.iter().enumerate() {
            let mut v = word.load(SeqCst);
            while v != 0 {
                let bit = 1 << v.trailing_zeros();
                let prev = word.fetch_and(!bit, SeqCst);
                if prev & bit != 0 {
                    return Some(w * 64 + bit.trailing_zeros() as usize);
                }
                // Taken by another thread meanwhile: look again at what is left.
                v = prev & !bit;
            }
        }
        None
    }

    /// Set the lowest clear bit, in one pass; its index. `None` if every bit was set.
    pub(crate) fn claim_clear(&self) -> Option<usize> {
        for (w, word) in self.words.iter().enumerate() {
            // Bits past `self.bits` in the last word stay out of reach.
            let valid = if (w + 1) * 64 <= self.bits { u64::MAX } else { (1u64 << (self.bits % 64)) - 1 };
            let mut v = word.load(SeqCst);
            while v & valid != valid {
                let bit = 1 << (!v & valid).trailing_zeros();
                let prev = word.fetch_or(bit, SeqCst);
                if prev & bit == 0 {
                    return Some(w * 64 + bit.trailing_zeros() as usize);
                }
                v = prev | bit;
            }
        }
        None
    }

    /// Clear every bit of word `w`; the bits that were set.
    #[inline]
    pub(crate) fn take_word(&self, w: usize) -> u64 {
        self.words[w].swap(0, SeqCst)
    }

    /// Words, for [`take_word`](Self::take_word).
    #[inline]
    pub(crate) fn word_count(&self) -> usize {
        self.words.len()
    }
}

/// The handle cell holds no `JoinHandle`, and nobody touches it.
const HANDLE_EMPTY: u32 = 0;
/// A spawner (storing) or a shutdown (joining) owns the handle cell.
const HANDLE_BUSY: u32 = 1;
/// The handle cell holds a `JoinHandle` (the slot's last occupant's, at least).
const HANDLE_READY: u32 = 2;

/// A worker's slot. A worker occupies one from its start until it has left the pool's counts;
/// then the slot is free for the next one, while the thread may still run its stop hook.
pub(crate) struct Slot {
    /// Set by whoever claimed this worker's sleeping bit, after it copied `unparker`.
    pub(crate) notified: AtomicBool,
    /// The occupant's unparker. Written by the occupant when it starts, before its sleeping bit
    /// is ever set; read by a claimer only after it cleared that bit, and before it sets
    /// `notified` (the occupant leaves only after a notification, or after clearing its own bit).
    unparker: UnsafeCell<Option<Unparker>>,
    /// `HANDLE_*`: who owns `handle`.
    handle_state: AtomicU32,
    /// For `shutdown` to join: the `JoinHandle` of the slot's last occupant, and those of earlier
    /// occupants whose threads had not finished when the next one was started.
    handle: UnsafeCell<Vec<thread::JoinHandle<()>>>,
}

// SAFETY: `unparker` is written by the occupant only before its sleeping bit is first set, and read
// (cloned) by a claimer only after the `SeqCst` read-modify-write that cleared that bit, which
// orders the write before it; the occupant cannot leave (and a next occupant cannot write) until
// the claimer sets `notified` after its read. `handle` is touched only by the thread that moved
// `handle_state` to `HANDLE_BUSY` (see `begin_store` and `join`). `Unparker` and `JoinHandle<()>`
// are `Send + Sync`.
unsafe impl Sync for Slot {}

impl Slot {
    pub(crate) fn new() -> Self {
        Self {
            notified: AtomicBool::new(false),
            unparker: UnsafeCell::new(None),
            handle_state: AtomicU32::new(HANDLE_EMPTY),
            handle: UnsafeCell::new(Vec::new()),
        }
    }

    /// The occupant records its unparker, when it starts.
    ///
    /// # Safety
    /// Called by the slot's occupant, before it first sets its sleeping bit.
    pub(crate) unsafe fn set_unparker(&self, unparker: Unparker) {
        // SAFETY: the caller's contract: no claimer reads it before the bit is set (see `Sync`).
        self.unparker.with_mut(|u| unsafe { *u = Some(unparker) });
    }

    /// A copy of the occupant's unparker.
    ///
    /// # Safety
    /// Called by the thread that cleared the occupant's sleeping bit, before it sets `notified`.
    pub(crate) unsafe fn unparker(&self) -> Unparker {
        // SAFETY: the caller's contract (see `Sync`).
        self.unparker.with(|u| unsafe { (*u).clone() }).expect("a worker records its unparker before it sleeps")
    }

    /// The spawner of a new occupant takes the handle cell (dropping the `JoinHandle`s of the
    /// earlier occupants whose threads have finished). `false` if a shutdown is joining it.
    pub(crate) fn begin_store(&self) -> bool {
        let mut s = self.handle_state.load(Acquire);
        loop {
            if s == HANDLE_BUSY {
                return false;
            }
            match self.handle_state.compare_exchange(s, HANDLE_BUSY, Acquire, Acquire) {
                Ok(_) => break,
                Err(actual) => s = actual,
            }
        }
        if s == HANDLE_READY {
            // SAFETY: `HANDLE_BUSY` is ours: nobody else touches the cell.
            self.handle.with_mut(|h| unsafe { (*h).retain(|handle| !is_finished(handle)) });
        }
        true
    }

    /// The spawner gives the cell back, with the new occupant's `JoinHandle` if it started.
    ///
    /// # Safety
    /// After a `begin_store` that returned `true`, by the same thread.
    pub(crate) unsafe fn end_store(&self, handle: Option<thread::JoinHandle<()>>) {
        // SAFETY: `HANDLE_BUSY` is ours (the caller's contract).
        let ready = self.handle.with_mut(|h| unsafe {
            (*h).extend(handle);
            !(*h).is_empty()
        });
        // Release: the handle before the state that hands it over.
        self.handle_state.store(if ready { HANDLE_READY } else { HANDLE_EMPTY }, Release);
    }

    /// Join the threads whose handles are here (shutdown). Waits for a spawner that is storing
    /// one, and for another shutdown that is joining them.
    pub(crate) fn join(&self) {
        let backoff = Backoff::new();
        loop {
            match self.handle_state.load(Acquire) {
                HANDLE_EMPTY => return,
                HANDLE_READY => {
                    if self.handle_state.compare_exchange(HANDLE_READY, HANDLE_BUSY, Acquire, Acquire).is_err() {
                        continue;
                    }
                    // SAFETY: `HANDLE_BUSY` is ours.
                    for handle in self.handle.with_mut(|h| unsafe { std::mem::take(&mut *h) }) {
                        let _ = handle.join();
                    }
                    // After the join: another shutdown waiting here returns once the thread is gone.
                    self.handle_state.store(HANDLE_EMPTY, Release);
                    return;
                }
                _ => backoff.snooze(),
            }
        }
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;

    #[test]
    fn claim_and_take_the_lowest_bits() {
        let used = Bitmap::new(70);
        let claimed: Vec<_> = std::iter::from_fn(|| used.claim_clear()).collect();
        assert_eq!(claimed, (0..70).collect::<Vec<_>>(), "every bit below the size, once, and no more");
        assert!(used.clear(65));
        assert!(!used.clear(65));
        assert_eq!(used.claim_clear(), Some(65));

        let sleeping = Bitmap::new(130);
        for i in [129, 3, 64] {
            sleeping.set(i);
        }
        assert_eq!(sleeping.take_lowest(), Some(3));
        assert_eq!(sleeping.take_lowest(), Some(64));
        assert_eq!(sleeping.take_word(2), 1 << 1);
        assert_eq!(sleeping.take_lowest(), None);
        assert_eq!(sleeping.word_count(), 3);
    }

    /// Threads claiming at once each get a different bit.
    #[test]
    fn concurrent_claims_are_distinct() {
        let used = std::sync::Arc::new(Bitmap::new(256));
        let threads: Vec<_> = (0..4)
            .map(|_| {
                let used = used.clone();
                std::thread::spawn(move || std::iter::from_fn(|| used.claim_clear()).take(64).collect::<Vec<_>>())
            })
            .collect();
        let mut all: Vec<usize> = threads.into_iter().flat_map(|t| t.join().unwrap()).collect();
        all.sort_unstable();
        assert_eq!(all, (0..256).collect::<Vec<_>>());
    }
}
