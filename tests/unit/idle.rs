//! Unit tests of `src/blocking/idle.rs`, compiled as its child module, so they reach its private items.
#![cfg(not(loom))]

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
