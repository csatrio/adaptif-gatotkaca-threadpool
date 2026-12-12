#![cfg_attr(feature = "pool", doc = include_str!("../README.md"))]
#![cfg_attr(
    not(feature = "pool"),
    doc = "Interface of a blocking executor ([`BlockingExecutor`]). The thread pool is not compiled: enable the `pool` feature for it."
)]

mod interface;
pub use interface::BlockingExecutor;

#[cfg(feature = "pool")]
mod blocking;
#[cfg(feature = "pool")]
mod task;

#[cfg(feature = "pool")]
pub use blocking::{GkArc, GkCount, GkPoolBuilder, GkPoolStats, GkThreadPool, Intrusive};
#[cfg(feature = "pool")]
pub use task::{JoinError, JoinHandle};
