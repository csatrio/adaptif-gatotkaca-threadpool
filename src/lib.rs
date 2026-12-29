#![doc = include_str!("../README.md")]

mod blocking;
mod executor;
mod task;

pub use adaptif_gatotkaca_threadpool_interface::BlockingExecutor;
pub use blocking::{GkArc, GkCount, GkPoolBuilder, GkPoolStats, GkThreadPool, Intrusive};
pub use task::{JoinError, JoinHandle};
