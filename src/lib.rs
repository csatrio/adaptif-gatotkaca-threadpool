#![doc = include_str!("../README.md")]

mod blocking;
mod task;

pub use blocking::{GkArc, GkCount, GkPoolBuilder, GkPoolStats, GkThreadPool, Intrusive};
pub use task::{JoinError, JoinHandle};
