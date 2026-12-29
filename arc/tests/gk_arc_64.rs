#![cfg(target_has_atomic = "64")]
//! `GkArc64` through the public API only, as code outside the crate uses it.

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::SeqCst},
};

use adaptif_gatotkaca_arc::{GkArc64, GkCount64, Intrusive64, gk_arc_64, gk_arc_struct_64};

gk_arc_struct_64! {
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

fn probe() -> (GkArc64<Probe>, Arc<AtomicUsize>) {
    let drops = Arc::new(AtomicUsize::new(0));
    let text = String::from("x");
    (gk_arc_64!(Probe { text, drops: drops.clone() }), drops)
}

/// A type written by hand, not with `gk_arc_struct_64!`.
struct Manual {
    refs: GkCount64,
    value: u32,
}

// SAFETY: `gk_count` returns the inline `refs` field, and no code replaces it through `&self`.
unsafe impl Intrusive64 for Manual {
    fn gk_count(&self) -> &GkCount64 {
        &self.refs
    }
}

#[test]
fn handles_are_send_and_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<GkArc64<Probe>>();
    assert_send_sync::<GkArc64<Manual>>();
    assert_send_sync::<GkCount64>();
}

#[test]
fn clones_share_one_value_and_the_last_drop_frees_it() {
    let (a, drops) = probe();
    let b = a.clone();
    assert_eq!(GkArc64::strong_count(&a), 2);
    assert!(GkArc64::ptr_eq(&a, &b));
    drop(a);
    assert_eq!((b.text.as_str(), drops.load(SeqCst)), ("x", 0));
    drop(b);
    assert_eq!(drops.load(SeqCst), 1);
}

#[test]
fn try_unwrap_and_into_inner_need_the_last_owner() {
    let (mut a, drops) = probe();
    let b = a.clone();
    assert!(GkArc64::get_mut(&mut a).is_none());
    assert!(GkArc64::try_unwrap(a).is_err());
    let value = GkArc64::try_unwrap(b).ok().expect("last owner");
    assert_eq!(drops.load(SeqCst), 0);
    drop(value);
    assert_eq!(drops.load(SeqCst), 1);

    let (a, drops) = probe();
    let b = a.clone();
    assert!(GkArc64::into_inner(a).is_none());
    drop(GkArc64::into_inner(b).expect("last owner"));
    assert_eq!(drops.load(SeqCst), 1);
}

#[test]
fn make_mut_clones_when_shared_and_mutates_in_place_when_unique() {
    let (mut a, drops) = probe();
    let before = GkArc64::as_ptr(&a);
    GkArc64::make_mut(&mut a).text.push('1');
    assert_eq!(GkArc64::as_ptr(&a), before);

    let b = a.clone();
    GkArc64::make_mut(&mut a).text.push('2');
    assert!(!GkArc64::ptr_eq(&a, &b));
    assert_eq!((a.text.as_str(), b.text.as_str()), ("x12", "x1"));
    drop((a, b));
    assert_eq!(drops.load(SeqCst), 2);
}

#[test]
fn a_hand_written_intrusive_impl_works_with_the_handle() {
    let m = GkArc64::new(Manual { refs: GkCount64::default(), value: 7 });
    let raw = GkArc64::into_raw(m.clone());
    assert_eq!(GkArc64::strong_count(&m), 2);
    // SAFETY: `raw` comes from `into_raw` on this allocation, and is taken back here once.
    let back = unsafe { GkArc64::from_raw(raw) };
    drop(m);
    assert_eq!((back.value, GkArc64::strong_count(&back)), (7, 1));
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
