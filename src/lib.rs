#![doc = include_str!("../README.md")]

mod blocking;
mod executor;
mod helpers;
mod task;

pub use blocking::{GkPoolBuilder, GkPoolStats, GkThreadPool};
pub use task::{JoinError, JoinHandle};
