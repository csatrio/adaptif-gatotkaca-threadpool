//! `src/blocking/`, without the public pool type (`mod.rs` there): the models drive the pool,
//! queue and counter beneath it.

#[path = "../../../src/blocking/gk_arc.rs"]
pub(crate) mod gk_arc;
#[path = "../../../src/blocking/idle.rs"]
mod idle;
mod loom_tests;
#[path = "../../../src/blocking/pool.rs"]
mod pool;
#[path = "../../../src/blocking/queue.rs"]
mod queue;
#[path = "../../../src/blocking/slots.rs"]
mod slots;
pub(crate) mod sync;

/// A worker thread's start or stop hook, as in `src/blocking/mod.rs`.
pub(crate) type Hook = std::sync::Arc<dyn Fn() + Send + Sync>;
