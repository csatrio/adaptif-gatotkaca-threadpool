//! Unit tests of `src/blocking/gk_arc.rs`, compiled as its child module, so they reach its private items.
#![cfg(not(loom))]

use std::{
    collections::HashSet,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
};

use super::*;

gk_arc_struct! {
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

gk_arc_struct! {
    #[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
    struct Pair<A, B> {
        a: A,
        b: B,
    }
}

fn probe() -> (GkArc<Probe>, Arc<AtomicUsize>) {
    let drops = Arc::new(AtomicUsize::new(0));
    let text = String::from("x");
    (gk_arc!(Probe { text, drops: drops.clone() }), drops)
}

#[test]
fn last_owner_drops_the_value_once() {
    let (a, drops) = probe();
    let b = a.clone();
    assert_eq!(GkArc::strong_count(&a), 2);
    assert!(GkArc::ptr_eq(&a, &b));
    drop(a);
    assert_eq!(drops.load(SeqCst), 0);
    assert_eq!(b.text, "x");
    assert_eq!(GkArc::strong_count(&b), 1);
    drop(b);
    assert_eq!(drops.load(SeqCst), 1);
}

#[test]
fn count_is_one_u32_and_the_handle_one_pointer() {
    assert_eq!(size_of::<GkCount>(), size_of::<u32>());
    assert_eq!(size_of::<GkArc<Probe>>(), size_of::<usize>());
    assert_eq!(size_of::<Option<GkArc<Probe>>>(), size_of::<usize>());
}

#[test]
fn get_mut_needs_a_single_owner() {
    let (mut a, _) = probe();
    let b = a.clone();
    assert!(GkArc::get_mut(&mut a).is_none());
    drop(b);
    GkArc::get_mut(&mut a).unwrap().text.push('y');
    assert_eq!(a.text, "xy");
}

#[test]
fn make_mut_clones_only_when_shared() {
    let (mut a, drops) = probe();
    let unique = GkArc::as_ptr(&a);
    GkArc::make_mut(&mut a).text.push('1');
    assert_eq!(GkArc::as_ptr(&a), unique);

    let b = a.clone();
    GkArc::make_mut(&mut a).text.push('2');
    assert!(!GkArc::ptr_eq(&a, &b));
    assert_eq!((a.text.as_str(), b.text.as_str()), ("x12", "x1"));
    assert_eq!((GkArc::strong_count(&a), GkArc::strong_count(&b)), (1, 1));
    drop((a, b));
    assert_eq!(drops.load(SeqCst), 2);
}

#[test]
fn try_unwrap_and_into_inner_need_the_last_owner() {
    let (a, drops) = probe();
    let b = a.clone();
    let a = GkArc::try_unwrap(a).unwrap_err();
    assert!(GkArc::into_inner(a).is_none());
    let value = GkArc::try_unwrap(b).unwrap();
    assert_eq!(drops.load(SeqCst), 0);
    // A value moved out can be shared again, with a count of 1.
    let c = GkArc::new(value);
    assert_eq!(GkArc::strong_count(&c), 1);
    drop(GkArc::into_inner(c).unwrap());
    assert_eq!(drops.load(SeqCst), 1);
}

#[test]
fn raw_pointer_keeps_its_share() {
    let (a, drops) = probe();
    let raw = GkArc::into_raw(a.clone());
    drop(a);
    assert_eq!(drops.load(SeqCst), 0);
    // SAFETY: `raw` is from `into_raw` and is taken back only here.
    let back = unsafe { GkArc::from_raw(raw) };
    assert_eq!((back.text.as_str(), GkArc::strong_count(&back)), ("x", 1));
    drop(back);
    assert_eq!(drops.load(SeqCst), 1);
}

/// Swapping whole values through `&mut` moves their counts too, which are all 1.
#[test]
fn swapped_values_keep_a_correct_count() {
    let (mut a, drops) = probe();
    let (mut b, _) = probe();
    std::mem::swap(GkArc::get_mut(&mut a).unwrap(), GkArc::get_mut(&mut b).unwrap());
    let c = a.clone();
    assert_eq!((GkArc::strong_count(&c), GkArc::strong_count(&b)), (2, 1));
    drop((a, b, c));
    assert_eq!(drops.load(SeqCst), 1);
}

#[test]
fn comparisons_and_hash_are_the_value_s() {
    let a = gk_arc!(Pair::<u32, &str> { a: 1, b: "one" });
    let b = gk_arc!(Pair { a: 1, b: "one" });
    let c = gk_arc!(Pair { a: 2, b: "two" });
    let _shared = a.clone();
    assert!(!GkArc::ptr_eq(&a, &b));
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
