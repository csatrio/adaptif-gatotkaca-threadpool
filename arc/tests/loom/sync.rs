//! loom stand-ins for `src/sync.rs`: the same names, over loom's atomics.

pub(crate) use loom::sync::atomic::{AtomicU32, AtomicU64};
