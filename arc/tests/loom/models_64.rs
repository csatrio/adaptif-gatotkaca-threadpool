//! The models of the 64-bit count.

use loom::{
    cell::UnsafeCell,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    thread,
};

use crate::{
    GkArc64,
    gk_arc_64::{gk_arc_64, gk_arc_struct_64},
};

fn model(f: impl Fn() + Send + Sync + 'static) {
    loom::model(f);
}

gk_arc_struct_64! {
    struct Cells {
        first: UnsafeCell<usize>,
        second: UnsafeCell<usize>,
        drops: Arc<AtomicUsize>,
    }
}

// SAFETY: in the models each cell has one writing thread, and is read only after the `GkArc64`
// count has ordered that write before the read. loom fails the model if that is not so.
unsafe impl Sync for Cells {}

impl Drop for Cells {
    fn drop(&mut self) {
        // SAFETY: loom's pointers are valid inside `with`; `&mut self` excludes other access.
        let sum = self.first.with(|p| unsafe { *p }) + self.second.with(|p| unsafe { *p });
        assert_eq!(sum, 3);
        self.drops.fetch_add(1, SeqCst);
    }
}

/// The last owner sees the other owner's write before it drops the value, which it does once.
#[test]
fn gk_arc_drop_races_drop() {
    model(|| {
        let drops = Arc::new(AtomicUsize::new(0));
        let a = gk_arc_64!(Cells { first: UnsafeCell::new(0), second: UnsafeCell::new(0), drops: drops.clone() });
        let b = a.clone();
        // SAFETY (both writes): this thread is the only one that touches its cell while shared.
        let t1 = thread::spawn(move || a.first.with_mut(|p| unsafe { *p = 1 }));
        let t2 = thread::spawn(move || b.second.with_mut(|p| unsafe { *p = 2 }));
        t1.join().unwrap();
        t2.join().unwrap();
        assert_eq!(drops.load(SeqCst), 1);
    });
}

/// An owner that finds itself unique sees the departed owner's write.
#[test]
fn gk_arc_get_mut_races_drop() {
    model(|| {
        let drops = Arc::new(AtomicUsize::new(0));
        let a = gk_arc_64!(Cells { first: UnsafeCell::new(0), second: UnsafeCell::new(2), drops: drops.clone() });
        let mut b = a.clone();
        // SAFETY: only this thread touches `first` while the value is shared.
        let t1 = thread::spawn(move || a.first.with_mut(|p| unsafe { *p = 1 }));
        let t2 = thread::spawn(move || {
            if let Some(cells) = GkArc64::get_mut(&mut b) {
                // SAFETY: loom's pointer is valid inside `with`, and `cells` is unique.
                assert_eq!(cells.first.with(|p| unsafe { *p }), 1);
            }
        });
        t1.join().unwrap();
        t2.join().unwrap();
        assert_eq!(drops.load(SeqCst), 1);
    });
}

/// Of two owners calling `into_inner`, exactly one gets the value.
#[test]
fn gk_arc_into_inner_races_into_inner() {
    model(|| {
        let drops = Arc::new(AtomicUsize::new(0));
        let a = gk_arc_64!(Cells { first: UnsafeCell::new(1), second: UnsafeCell::new(2), drops: drops.clone() });
        let b = a.clone();
        let t1 = thread::spawn(move || GkArc64::into_inner(a).is_some());
        let t2 = thread::spawn(move || GkArc64::into_inner(b).is_some());
        let got = [t1.join().unwrap(), t2.join().unwrap()];
        assert!(got[0] != got[1], "{got:?}");
        assert_eq!(drops.load(SeqCst), 1);
    });
}
