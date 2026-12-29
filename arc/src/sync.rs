//! The atomics of the counts. The loom models (`tests/loom/`) build the count's source files against their own `sync`
//! module, so those files take them from here, not from `std`.

pub(crate) use std::sync::atomic::AtomicU32;
#[cfg(target_has_atomic = "64")]
pub(crate) use std::sync::atomic::AtomicU64;
