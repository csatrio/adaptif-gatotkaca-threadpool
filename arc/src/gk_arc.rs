//! [`GkArc`], an intrusive reference-counted pointer: [`Arc`](std::sync::Arc) with one `u32`
//! count that lives inside the value, and no weak pointers.
//!
//! Declare the type with [`gk_arc_struct!`](crate::gk_arc_struct!), which adds the count, and create it with
//! [`gk_arc!`](crate::gk_arc!). Dispatch is static: no trait object is involved. The public example is on
//! [`GkArc`].
//!
//! Invariants:
//! - In a shared allocation the count is the number of owners: live [`GkArc`]s plus pointers from
//!   [`GkArc::into_raw`] not yet taken back.
//! - Every [`GkCount`] a caller can own or borrow mutably reads 1. It starts at 1 (`new` and
//!   `clone` too), and the last owner puts it back to 1 before the value is dropped or moved out.
//!   So moving or swapping whole values through `&mut` never puts a wrong count in a [`GkArc`].
//! - Only this module reads or writes a count: [`GkCount`] has no other operations.

use std::{
    borrow::Borrow,
    cmp::Ordering,
    fmt,
    hash::{Hash, Hasher},
    marker::PhantomData,
    ops::Deref,
    ptr::NonNull,
    sync::atomic::Ordering::{Acquire, Relaxed, Release},
};

use super::sync::AtomicU32;

/// A clone beyond this many owners aborts the process, as `Arc` does. The headroom above it keeps
/// the count from wrapping while other threads are between their increment and the abort.
const MAX_REFS: u32 = i32::MAX as u32;

/// The intrusive count of a [`GkArc`] value, added to a struct by [`gk_arc_struct!`](crate::gk_arc_struct!).
///
/// It takes no part in the value it is in: all counts compare equal and hash to nothing, and a
/// clone is a new count of 1. So the struct around it can derive those traits.
pub struct GkCount(AtomicU32);

impl GkCount {
    /// The count of a value with one owner.
    #[inline]
    pub fn new() -> Self {
        Self(AtomicU32::new(1))
    }
}

impl Default for GkCount {
    /// The same as [`GkCount::new`]: a count of 1.
    fn default() -> Self {
        Self::new()
    }
}

impl Clone for GkCount {
    fn clone(&self) -> Self {
        Self::new()
    }
}

impl fmt::Debug for GkCount {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("GkCount")
    }
}

impl PartialEq for GkCount {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for GkCount {}

impl PartialOrd for GkCount {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for GkCount {
    fn cmp(&self, _: &Self) -> Ordering {
        Ordering::Equal
    }
}

impl Hash for GkCount {
    fn hash<H: Hasher>(&self, _: &mut H) {}
}

/// A type that carries its own reference count. Implemented by [`gk_arc_struct!`](crate::gk_arc_struct!).
///
/// # Safety
/// `gk_count` must return the same [`GkCount`] on every call, one stored inline in `self` as a
/// field that no code replaces through `&self`.
pub unsafe trait Intrusive {
    /// The count inside `self`.
    fn gk_count(&self) -> &GkCount;
}

/// A shared owner of a `T` that counts its owners in itself. One pointer wide, one allocation.
///
/// As with `Arc`, the functions take no `self`, so they do not hide the methods of `T`. Declare
/// the struct with [`gk_arc_struct!`](crate::gk_arc_struct) and create the handle with
/// [`gk_arc!`](crate::gk_arc!). The struct must be declared in the crate that calls `gk_arc!`,
/// because the count field is `pub(crate)`.
///
/// ```
/// use adaptif_gatotkaca_arc::{GkArc, gk_arc, gk_arc_struct};
///
/// gk_arc_struct! {
///     struct Node { id: u32 }
/// }
///
/// let a = gk_arc!(Node { id: 1 });
/// let b = a.clone();
/// assert_eq!(GkArc::strong_count(&b), 2);
/// assert_eq!(b.id, 1);
/// ```
pub struct GkArc<T: Intrusive> {
    ptr: NonNull<T>,
    /// A `GkArc` owns a `T`: it may drop it.
    _owns: PhantomData<T>,
}

// SAFETY: a `GkArc` on another thread gives `&T` there (needs `T: Sync`) and may be the last
// owner, which drops or moves out the `T` there (needs `T: Send`). The count is atomic.
unsafe impl<T: Intrusive + Send + Sync> Send for GkArc<T> {}
// SAFETY: `&GkArc` gives `&T` and, through `clone`, a new `GkArc`: the same two requirements.
unsafe impl<T: Intrusive + Send + Sync> Sync for GkArc<T> {}

impl<T: Intrusive> GkArc<T> {
    /// Move `value` to the heap, with one owner. [`gk_arc!`](crate::gk_arc!) is the short form.
    #[inline]
    pub fn new(value: T) -> Self {
        // `value` is owned, so its count is 1 (module invariants).
        Self { ptr: NonNull::from(Box::leak(Box::new(value))), _owns: PhantomData }
    }

    #[inline]
    fn count(&self) -> &AtomicU32 {
        &self.gk_count().0
    }

    /// Give up one share, and return the allocation if it was the last.
    ///
    /// # Safety
    /// Call it once per handle, and do not use the handle afterwards.
    #[inline]
    unsafe fn release(&mut self) -> Option<Box<T>> {
        // `Release`: what this owner did with the value happens before the last owner frees it.
        if self.count().fetch_sub(1, Release) != 1 {
            return None;
        }
        // SAFETY: the count went to 0, so this was the last owner.
        Some(unsafe { self.take_last() })
    }

    /// The allocation, once the caller has taken the count from 1 to 0.
    ///
    /// # Safety
    /// The caller is the last owner, calls this once, and does not use the handle afterwards.
    #[inline]
    unsafe fn take_last(&mut self) -> Box<T> {
        // See the other owners' writes before the value is dropped or moved: the count's value
        // comes from the read-modify-writes that follow their `Release` decrements, so an
        // `Acquire` load of it synchronizes with each of them. (`fence(Acquire)` would do as
        // well, but ThreadSanitizer does not model fences and then reports this drop as a race;
        // std's `Arc` makes the same choice under the sanitizer.)
        self.count().load(Acquire);
        // Back to 1 before the caller of `drop` or the new owner sees the value (module
        // invariants).
        self.count().store(1, Relaxed);
        // SAFETY: the pointer is from `Box::leak` in `new`, and no other owner is left to use it.
        unsafe { Box::from_raw(self.ptr.as_ptr()) }
    }
}

/// The rest of `Arc`'s functions.
impl<T: Intrusive> GkArc<T> {
    /// Whether both point to the same allocation.
    #[inline]
    pub fn ptr_eq(this: &Self, other: &Self) -> bool {
        this.ptr == other.ptr
    }

    /// The number of owners. Another thread can change it at any time.
    #[inline]
    pub fn strong_count(this: &Self) -> u32 {
        this.count().load(Relaxed)
    }

    /// The address of the value, valid while an owner exists.
    #[inline]
    pub fn as_ptr(this: &Self) -> *const T {
        this.ptr.as_ptr()
    }

    /// Give up the handle but keep its share of the count. Take it back with
    /// [`from_raw`](Self::from_raw), or the value leaks.
    #[inline]
    pub fn into_raw(this: Self) -> *const T {
        Self::as_ptr(&std::mem::ManuallyDrop::new(this))
    }

    /// Take back a share given up by [`into_raw`](Self::into_raw).
    ///
    /// # Safety
    /// `ptr` must come from `into_raw`, and each `into_raw` is taken back at most once.
    #[inline]
    pub unsafe fn from_raw(ptr: *const T) -> Self {
        // SAFETY: the caller got `ptr` from `into_raw`, which returns a non-null pointer.
        let ptr = unsafe { NonNull::new_unchecked(ptr.cast_mut()) };
        Self { ptr, _owns: PhantomData }
    }

    /// `&mut` to the value, if this is its only owner.
    #[inline]
    pub fn get_mut(this: &mut Self) -> Option<&mut T> {
        // `Acquire` pairs with the `Release` decrement of the owners that left.
        if this.count().load(Acquire) != 1 {
            return None;
        }
        // SAFETY: the count is 1, so `this` is the only owner. No other can appear while `this`
        // is borrowed mutably, and the returned borrow keeps it so.
        Some(unsafe { this.ptr.as_mut() })
    }

    /// `&mut` to the value, first cloning it into a new allocation if it has other owners.
    pub fn make_mut(this: &mut Self) -> &mut T
    where
        T: Clone,
    {
        if this.count().load(Acquire) != 1 {
            *this = Self::new(T::clone(this));
        }
        // SAFETY: `this` is the only owner, either found so or just created, and the returned
        // borrow of `this` keeps it so.
        unsafe { this.ptr.as_mut() }
    }

    /// The value, if this is its only owner; otherwise `this` back.
    pub fn try_unwrap(this: Self) -> Result<T, Self> {
        if this.count().compare_exchange(1, 0, Relaxed, Relaxed).is_err() {
            return Err(this);
        }
        // SAFETY: the exchange from 1 made `this` the last owner, and it is forgotten, so its
        // `drop` does not release the share a second time.
        Ok(unsafe { *std::mem::ManuallyDrop::new(this).take_last() })
    }

    /// Give up this share; the value, if it was the last one. Of several threads that call this on
    /// all the owners, exactly one gets the value.
    pub fn into_inner(this: Self) -> Option<T> {
        let mut this = std::mem::ManuallyDrop::new(this);
        // SAFETY: `this` is forgotten, so this is the only release of its share.
        unsafe { this.release() }.map(|value| *value)
    }
}

impl<T: Intrusive> Clone for GkArc<T> {
    #[inline]
    fn clone(&self) -> Self {
        // `Relaxed` is enough: the new owner comes from an existing one, and handing it to
        // another thread synchronizes by itself.
        if self.count().fetch_add(1, Relaxed) > MAX_REFS {
            std::process::abort();
        }
        Self { ptr: self.ptr, _owns: PhantomData }
    }
}

impl<T: Intrusive> Drop for GkArc<T> {
    #[inline]
    fn drop(&mut self) {
        // SAFETY: `drop` runs once per handle, and the handle is gone after it.
        drop(unsafe { self.release() });
    }
}

impl<T: Intrusive> Deref for GkArc<T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &T {
        // SAFETY: the value lives while `self` holds its share, and is mutated only through a
        // unique owner borrowed mutably.
        unsafe { self.ptr.as_ref() }
    }
}

impl<T: Intrusive> AsRef<T> for GkArc<T> {
    fn as_ref(&self) -> &T {
        self
    }
}

impl<T: Intrusive> Borrow<T> for GkArc<T> {
    fn borrow(&self) -> &T {
        self
    }
}

impl<T: Intrusive + fmt::Debug> fmt::Debug for GkArc<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

impl<T: Intrusive + fmt::Display> fmt::Display for GkArc<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&**self, f)
    }
}

impl<T: Intrusive + PartialEq> PartialEq for GkArc<T> {
    fn eq(&self, other: &Self) -> bool {
        **self == **other
    }
}

impl<T: Intrusive + Eq> Eq for GkArc<T> {}

impl<T: Intrusive + PartialOrd> PartialOrd for GkArc<T> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        (**self).partial_cmp(&**other)
    }
}

impl<T: Intrusive + Ord> Ord for GkArc<T> {
    fn cmp(&self, other: &Self) -> Ordering {
        (**self).cmp(&**other)
    }
}

impl<T: Intrusive + Hash> Hash for GkArc<T> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        (**self).hash(state);
    }
}

// A module of their own, so that every user, the tests here too, imports the macros by path.
mod macros {
    /// Declare a struct with named fields that [`GkArc`](crate::GkArc) can hold: it gets a
    /// `gk_refs: GkCount` field and implements [`Intrusive`](crate::Intrusive). Type parameters are
    /// bare names (no bounds or lifetimes).
    #[macro_export]
    macro_rules! gk_arc_struct {
        (
            $(#[$meta:meta])*
            $vis:vis struct $name:ident $(<$($param:ident),+>)? {
                $($(#[$field_meta:meta])* $field_vis:vis $field:ident : $ty:ty),* $(,)?
            }
        ) => {
            $(#[$meta])*
            $vis struct $name $(<$($param),+>)? {
                pub(crate) gk_refs: $crate::GkCount,
                $($(#[$field_meta])* $field_vis $field: $ty,)*
            }

            // SAFETY: `gk_count` returns the inline `gk_refs` field, and `GkCount` has no operation
            // that replaces it through `&self`.
            unsafe impl $(<$($param),+>)? $crate::Intrusive for $name $(<$($param),+>)? {
                #[inline]
                fn gk_count(&self) -> &$crate::GkCount {
                    &self.gk_refs
                }
            }
        };
    }

    /// Create a [`GkArc`](crate::GkArc) of a struct declared with [`gk_arc_struct!`](crate::gk_arc_struct),
    /// written as a struct literal without the count: `gk_arc!(Node { id: 1, name })`.
    #[macro_export]
    macro_rules! gk_arc {
        ($name:ident $(::<$($arg:ty),+>)? { $($field:ident $(: $value:expr)?),* $(,)? }) => {
            $crate::GkArc::new($name $(::<$($arg),+>)? {
                gk_refs: $crate::GkCount::new(),
                $($field $(: $value)?,)*
            })
        };
    }

    #[cfg(test)]
    pub(crate) use {gk_arc, gk_arc_struct};
}

#[cfg(test)]
pub(crate) use macros::{gk_arc, gk_arc_struct};

#[cfg(test)]
#[path = "../tests/unit/gk_arc.rs"]
mod tests;
