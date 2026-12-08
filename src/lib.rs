#![doc = include_str!("../README.md")]

mod blocking;
mod task;

pub use blocking::{BlockingPoolBuilder, BlockingPoolStats, BlockingQueue, DefaultThreadPool};
pub use task::{JoinError, JoinHandle};
