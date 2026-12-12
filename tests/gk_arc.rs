//! `GkArc` through the public API only, as code outside the crate uses it.
#![cfg(feature = "pool")]

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::SeqCst},
};

use adaptif_gatotkaca_threadpool::{GkArc, GkCount, Intrusive, gk_arc, gk_arc_struct};

gk_arc_struct! {
    #[derive(Clone)]
    struct Probe {
        text: String,
        drops: Arc<AtomicUsize>,
    }
}

impl Drop for Probe {
    fn drop(&mut self) {
        self.drops.fetch_add(1, SeqCst);
    }
}

fn probe() -> (GkArc<Probe>, Arc<AtomicUsize>) {
    let drops = Arc::new(AtomicUsize::new(0));
    let text = String::from("x");
    (gk_arc!(Probe { text, drops: drops.clone() }), drops)
}

/// A type written by hand, not with `gk_arc_struct!`.
struct Manual {
    refs: GkCount,
    value: u32,
}

// SAFETY: `gk_count` returns the inline `refs` field, and no code replaces it through `&self`.
unsafe impl Intrusive for Manual {
    fn gk_count(&self) -> &GkCount {
        &self.refs
    }
}

#[test]
fn handles_are_send_and_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<GkArc<Probe>>();
    assert_send_sync::<GkArc<Manual>>();
    assert_send_sync::<GkCount>();
}

#[test]
fn clones_share_one_value_and_the_last_drop_frees_it() {
    let (a, drops) = probe();
    let b = a.clone();
    assert_eq!(GkArc::strong_count(&a), 2);
    assert!(GkArc::ptr_eq(&a, &b));
    drop(a);
    assert_eq!((b.text.as_str(), drops.load(SeqCst)), ("x", 0));
    drop(b);
    assert_eq!(drops.load(SeqCst), 1);
}

#[test]
fn try_unwrap_and_into_inner_need_the_last_owner() {
    let (mut a, drops) = probe();
    let b = a.clone();
    assert!(GkArc::get_mut(&mut a).is_none());
    assert!(GkArc::try_unwrap(a).is_err());
    let value = GkArc::try_unwrap(b).ok().expect("last owner");
    assert_eq!(drops.load(SeqCst), 0);
    drop(value);
    assert_eq!(drops.load(SeqCst), 1);

    let (a, drops) = probe();
    let b = a.clone();
    assert!(GkArc::into_inner(a).is_none());
    drop(GkArc::into_inner(b).expect("last owner"));
    assert_eq!(drops.load(SeqCst), 1);
}

#[test]
fn make_mut_clones_when_shared_and_mutates_in_place_when_unique() {
    let (mut a, drops) = probe();
    let before = GkArc::as_ptr(&a);
    GkArc::make_mut(&mut a).text.push('1');
    assert_eq!(GkArc::as_ptr(&a), before);

    let b = a.clone();
    GkArc::make_mut(&mut a).text.push('2');
    assert!(!GkArc::ptr_eq(&a, &b));
    assert_eq!((a.text.as_str(), b.text.as_str()), ("x12", "x1"));
    drop((a, b));
    assert_eq!(drops.load(SeqCst), 2);
}

#[test]
fn a_hand_written_intrusive_impl_works_with_the_handle() {
    let m = GkArc::new(Manual { refs: GkCount::default(), value: 7 });
    let raw = GkArc::into_raw(m.clone());
    assert_eq!(GkArc::strong_count(&m), 2);
    // SAFETY: `raw` comes from `into_raw` on this allocation, and is taken back here once.
    let back = unsafe { GkArc::from_raw(raw) };
    drop(m);
    assert_eq!((back.value, GkArc::strong_count(&back)), (7, 1));
}

#[test]
fn handles_on_several_threads_drop_the_value_once() {
    let (a, drops) = probe();
    let threads: Vec<_> = (0..4)
        .map(|_| {
            let a = a.clone();
            std::thread::spawn(move || assert_eq!(a.text, "x"))
        })
        .collect();
    drop(a);
    for thread in threads {
        thread.join().unwrap();
    }
    assert_eq!(drops.load(SeqCst), 1);
}
