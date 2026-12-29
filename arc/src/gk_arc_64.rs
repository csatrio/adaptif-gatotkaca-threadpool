//! [`GkArc64`], an intrusive reference-counted pointer: [`Arc`](std::sync::Arc) with one `u64`
//! count that lives inside the value, and no weak pointers.
//!
//! Declare the type with [`gk_arc_struct_64!`](crate::gk_arc_struct_64!), which adds the count, and create it with
//! [`gk_arc_64!`](crate::gk_arc_64!). It is [`GkArc`](crate::GkArc) with a wider count. Dispatch is static: no trait
//! object is involved. The public example is on
//! [`GkArc64`].
//!
//! Invariants:
//! - In a shared allocation the count is the number of owners: live [`GkArc64`]s plus pointers from
//!   [`GkArc64::into_raw`] not yet taken back.
//! - Every [`GkCount64`] a caller can own or borrow mutably reads 1. It starts at 1 (`new` and
//!   `clone` too), and the last owner puts it back to 1 before the value is dropped or moved out.
//!   So moving or swapping whole values through `&mut` never puts a wrong count in a [`GkArc64`].
//! - Only this module reads or writes a count: [`GkCount64`] has no other operations.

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

use super::sync::AtomicU64;

/// A clone beyond this many owners aborts the process, as `Arc` does. The headroom above it keeps
/// the count from wrapping while other threads are between their increment and the abort.
const MAX_REFS: u64 = i64::MAX as u64;

/// The intrusive count of a [`GkArc64`] value, added to a struct by [`gk_arc_struct_64!`](crate::gk_arc_struct_64!).
///
/// It takes no part in the value it is in: all counts compare equal and hash to nothing, and a
/// clone is a new count of 1. So the struct around it can derive those traits.
pub struct GkCount64(AtomicU64);

impl GkCount64 {
    /// The count of a value with one owner.
    #[inline]
    pub fn new() -> Self {
        Self(AtomicU64::new(1))
    }
}

impl Default for GkCount64 {
    /// The same as [`GkCount64::new`]: a count of 1.
    fn default() -> Self {
        Self::new()
    }
}

impl Clone for GkCount64 {
    fn clone(&self) -> Self {
        Self::new()
    }
}

impl fmt::Debug for GkCount64 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("GkCount64")
    }
}

impl PartialEq for GkCount64 {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for GkCount64 {}

impl PartialOrd for GkCount64 {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for GkCount64 {
    fn cmp(&self, _: &Self) -> Ordering {
        Ordering::Equal
    }
}

impl Hash for GkCount64 {
    fn hash<H: Hasher>(&self, _: &mut H) {}
}

/// A type that carries its own reference count. Implemented by [`gk_arc_struct_64!`](crate::gk_arc_struct_64!).
///
/// # Safety
/// `gk_count` must return the same [`GkCount64`] on every call, one stored inline in `self` as a
/// field that no code replaces through `&self`.
pub unsafe trait Intrusive64 {
    /// The count inside `self`.
    fn gk_count(&self) -> &GkCount64;
}

/// A shared owner of a `T` that counts its owners in itself. One pointer wide, one allocation.
///
/// As with `Arc`, the functions take no `self`, so they do not hide the methods of `T`. Declare
/// the struct with [`gk_arc_struct_64!`](crate::gk_arc_struct_64) and create the handle with
/// [`gk_arc_64!`](crate::gk_arc_64!). The struct must be declared in the crate that calls `gk_arc_64!`,
/// because the count field is `pub(crate)`.
///
/// ```
/// use adaptif_gatotkaca_arc::{GkArc64, gk_arc_64, gk_arc_struct_64};
///
/// gk_arc_struct_64! {
///     struct Node { id: u32 }
/// }
///
/// let a = gk_arc_64!(Node { id: 1 });
/// let b = a.clone();
/// assert_eq!(GkArc64::strong_count(&b), 2);
/// assert_eq!(b.id, 1);
/// ```
pub struct GkArc64<T: Intrusive64> {
    ptr: NonNull<T>,
    /// A `GkArc64` owns a `T`: it may drop it.
    _owns: PhantomData<T>,
}

// SAFETY: a `GkArc64` on another thread gives `&T` there (needs `T: Sync`) and may be the last
// owner, which drops or moves out the `T` there (needs `T: Send`). The count is atomic.
unsafe impl<T: Intrusive64 + Send + Sync> Send for GkArc64<T> {}
// SAFETY: `&GkArc64` gives `&T` and, through `clone`, a new `GkArc64`: the same two requirements.
unsafe impl<T: Intrusive64 + Send + Sync> Sync for GkArc64<T> {}

impl<T: Intrusive64> GkArc64<T> {
    /// Move `value` to the heap, with one owner. [`gk_arc_64!`](crate::gk_arc_64!) is the short form.
    #[inline]
    pub fn new(value: T) -> Self {
        // `value` is owned, so its count is 1 (module invariants).
        Self { ptr: NonNull::from(Box::leak(Box::new(value))), _owns: PhantomData }
    }

    #[inline]
    fn count(&self) -> &AtomicU64 {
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
impl<T: Intrusive64> GkArc64<T> {
    /// Whether both point to the same allocation.
    #[inline]
    pub fn ptr_eq(this: &Self, other: &Self) -> bool {
        this.ptr == other.ptr
    }

    /// The number of owners. Another thread can change it at any time.
    #[inline]
    pub fn strong_count(this: &Self) -> u64 {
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

impl<T: Intrusive64> Clone for GkArc64<T> {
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

impl<T: Intrusive64> Drop for GkArc64<T> {
    #[inline]
    fn drop(&mut self) {
        // SAFETY: `drop` runs once per handle, and the handle is gone after it.
        drop(unsafe { self.release() });
    }
}

impl<T: Intrusive64> Deref for GkArc64<T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &T {
        // SAFETY: the value lives while `self` holds its share, and is mutated only through a
        // unique owner borrowed mutably.
        unsafe { self.ptr.as_ref() }
    }
}

impl<T: Intrusive64> AsRef<T> for GkArc64<T> {
    fn as_ref(&self) -> &T {
        self
    }
}

impl<T: Intrusive64> Borrow<T> for GkArc64<T> {
    fn borrow(&self) -> &T {
        self
    }
}

impl<T: Intrusive64 + fmt::Debug> fmt::Debug for GkArc64<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

impl<T: Intrusive64 + fmt::Display> fmt::Display for GkArc64<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&**self, f)
    }
}

impl<T: Intrusive64 + PartialEq> PartialEq for GkArc64<T> {
    fn eq(&self, other: &Self) -> bool {
        **self == **other
    }
}

impl<T: Intrusive64 + Eq> Eq for GkArc64<T> {}

impl<T: Intrusive64 + PartialOrd> PartialOrd for GkArc64<T> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        (**self).partial_cmp(&**other)
    }
}

impl<T: Intrusive64 + Ord> Ord for GkArc64<T> {
    fn cmp(&self, other: &Self) -> Ordering {
        (**self).cmp(&**other)
    }
}

impl<T: Intrusive64 + Hash> Hash for GkArc64<T> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        (**self).hash(state);
    }
}

// A module of their own, so that every user, the tests here too, imports the macros by path.
mod macros {
    /// Declare a struct with named fields that [`GkArc64`](crate::GkArc64) can hold: it gets a
    /// `gk_refs: GkCount64` field and implements [`Intrusive64`](crate::Intrusive64). Type parameters are
    /// bare names (no bounds or lifetimes).
    #[macro_export]
    macro_rules! gk_arc_struct_64 {
        (
            $(#[$meta:meta])*
            $vis:vis struct $name:ident $(<$($param:ident),+>)? {
                $($(#[$field_meta:meta])* $field_vis:vis $field:ident : $ty:ty),* $(,)?
            }
        ) => {
            $(#[$meta])*
            $vis struct $name $(<$($param),+>)? {
                pub(crate) gk_refs: $crate::GkCount64,
                $($(#[$field_meta])* $field_vis $field: $ty,)*
            }

            // SAFETY: `gk_count` returns the inline `gk_refs` field, and `GkCount64` has no operation
            // that replaces it through `&self`.
            unsafe impl $(<$($param),+>)? $crate::Intrusive64 for $name $(<$($param),+>)? {
                #[inline]
                fn gk_count(&self) -> &$crate::GkCount64 {
                    &self.gk_refs
                }
            }
        };
    }

    /// Create a [`GkArc64`](crate::GkArc64) of a struct declared with [`gk_arc_struct_64!`](crate::gk_arc_struct_64),
    /// written as a struct literal without the count: `gk_arc_64!(Node { id: 1, name })`.
    #[macro_export]
    macro_rules! gk_arc_64 {
        ($name:ident $(::<$($arg:ty),+>)? { $($field:ident $(: $value:expr)?),* $(,)? }) => {
            $crate::GkArc64::new($name $(::<$($arg),+>)? {
                gk_refs: $crate::GkCount64::new(),
                $($field $(: $value)?,)*
            })
        };
    }

    #[cfg(test)]
    pub(crate) use {gk_arc_64, gk_arc_struct_64};
}

#[cfg(test)]
pub(crate) use macros::{gk_arc_64, gk_arc_struct_64};

#[cfg(test)]
#[path = "../tests/unit/gk_arc_64.rs"]
mod tests;
