//! Unit tests of `src/gk_arc_64.rs`, compiled as its child module, so they reach its private items.
#![cfg(not(loom))]

use std::{
    collections::HashSet,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
};

use super::*;

gk_arc_struct_64! {
    /// Owns memory, and counts its drops.
    #[derive(Debug, Clone)]
    struct Probe {
        text: String,
        drops: Arc<AtomicUsize>,
    }
}

impl Drop for Probe {
    fn drop(&mut self) {
        // The last owner restored the count before this ran.
        assert_eq!(self.gk_refs.0.load(SeqCst), 1);
        self.drops.fetch_add(1, SeqCst);
    }
}

gk_arc_struct_64! {
    #[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
    struct Pair<A, B> {
        a: A,
        b: B,
    }
}

fn probe() -> (GkArc64<Probe>, Arc<AtomicUsize>) {
    let drops = Arc::new(AtomicUsize::new(0));
    let text = String::from("x");
    (gk_arc_64!(Probe { text, drops: drops.clone() }), drops)
}

#[test]
fn last_owner_drops_the_value_once() {
    let (a, drops) = probe();
    let b = a.clone();
    assert_eq!(GkArc64::strong_count(&a), 2);
    assert!(GkArc64::ptr_eq(&a, &b));
    drop(a);
    assert_eq!(drops.load(SeqCst), 0);
    assert_eq!(b.text, "x");
    assert_eq!(GkArc64::strong_count(&b), 1);
    drop(b);
    assert_eq!(drops.load(SeqCst), 1);
}

#[test]
fn count_is_one_u64_and_the_handle_one_pointer() {
    assert_eq!(size_of::<GkCount64>(), size_of::<u64>());
    assert_eq!(size_of::<GkArc64<Probe>>(), size_of::<usize>());
    assert_eq!(size_of::<Option<GkArc64<Probe>>>(), size_of::<usize>());
}

#[test]
fn get_mut_needs_a_single_owner() {
    let (mut a, _) = probe();
    let b = a.clone();
    assert!(GkArc64::get_mut(&mut a).is_none());
    drop(b);
    GkArc64::get_mut(&mut a).unwrap().text.push('y');
    assert_eq!(a.text, "xy");
}

#[test]
fn make_mut_clones_only_when_shared() {
    let (mut a, drops) = probe();
    let unique = GkArc64::as_ptr(&a);
    GkArc64::make_mut(&mut a).text.push('1');
    assert_eq!(GkArc64::as_ptr(&a), unique);

    let b = a.clone();
    GkArc64::make_mut(&mut a).text.push('2');
    assert!(!GkArc64::ptr_eq(&a, &b));
    assert_eq!((a.text.as_str(), b.text.as_str()), ("x12", "x1"));
    assert_eq!((GkArc64::strong_count(&a), GkArc64::strong_count(&b)), (1, 1));
    drop((a, b));
    assert_eq!(drops.load(SeqCst), 2);
}

#[test]
fn try_unwrap_and_into_inner_need_the_last_owner() {
    let (a, drops) = probe();
    let b = a.clone();
    let a = GkArc64::try_unwrap(a).unwrap_err();
    assert!(GkArc64::into_inner(a).is_none());
    let value = GkArc64::try_unwrap(b).unwrap();
    assert_eq!(drops.load(SeqCst), 0);
    // A value moved out can be shared again, with a count of 1.
    let c = GkArc64::new(value);
    assert_eq!(GkArc64::strong_count(&c), 1);
    drop(GkArc64::into_inner(c).unwrap());
    assert_eq!(drops.load(SeqCst), 1);
}

#[test]
fn raw_pointer_keeps_its_share() {
    let (a, drops) = probe();
    let raw = GkArc64::into_raw(a.clone());
    drop(a);
    assert_eq!(drops.load(SeqCst), 0);
    // SAFETY: `raw` is from `into_raw` and is taken back only here.
    let back = unsafe { GkArc64::from_raw(raw) };
    assert_eq!((back.text.as_str(), GkArc64::strong_count(&back)), ("x", 1));
    drop(back);
    assert_eq!(drops.load(SeqCst), 1);
}

/// Swapping whole values through `&mut` moves their counts too, which are all 1.
#[test]
fn swapped_values_keep_a_correct_count() {
    let (mut a, drops) = probe();
    let (mut b, _) = probe();
    std::mem::swap(GkArc64::get_mut(&mut a).unwrap(), GkArc64::get_mut(&mut b).unwrap());
    let c = a.clone();
    assert_eq!((GkArc64::strong_count(&c), GkArc64::strong_count(&b)), (2, 1));
    drop((a, b, c));
    assert_eq!(drops.load(SeqCst), 1);
}

#[test]
fn comparisons_and_hash_are_the_value_s() {
    let a = gk_arc_64!(Pair::<u32, &str> { a: 1, b: "one" });
    let b = gk_arc_64!(Pair { a: 1, b: "one" });
    let c = gk_arc_64!(Pair { a: 2, b: "two" });
    let _shared = a.clone();
    assert!(!GkArc64::ptr_eq(&a, &b));
    assert_eq!(a, b);
    assert!(a < c);
    assert_eq!(HashSet::from([a, b, c]).len(), 2);
}

#[test]
fn owners_on_several_threads_drop_the_value_once() {
    let (a, drops) = probe();
    let rounds = if cfg!(miri) { 20 } else { 10_000 };
    let threads: Vec<_> = (0..2)
        .map(|_| {
            let a = a.clone();
            std::thread::spawn(move || {
                for _ in 0..rounds {
                    assert_eq!(a.clone().text, "x");
                }
            })
        })
        .collect();
    drop(a);
    for t in threads {
        t.join().unwrap();
    }
    assert_eq!(drops.load(SeqCst), 1);
}

/// The count goes past what a `u32` holds. The owners are faked: 2^32 clones would take too long.
#[test]
fn count_goes_past_u32() {
    let (a, drops) = probe();
    a.gk_refs.0.store(u64::from(u32::MAX), SeqCst);
    let b = a.clone();
    assert_eq!(GkArc64::strong_count(&a), u64::from(u32::MAX) + 1);
    drop(b);
    assert_eq!(GkArc64::strong_count(&a), u64::from(u32::MAX));
    a.gk_refs.0.store(1, SeqCst);
    drop(a);
    assert_eq!(drops.load(SeqCst), 1);
}
