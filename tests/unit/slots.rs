//! Unit tests of `src/blocking/slots.rs`, compiled as its child module, so they reach its private items.
#![cfg(not(loom))]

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
