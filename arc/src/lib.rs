#![doc = include_str!("../README.md")]

mod gk_arc;
#[cfg(target_has_atomic = "64")]
mod gk_arc_64;
mod sync;

pub use gk_arc::{GkArc, GkCount, Intrusive};
#[cfg(target_has_atomic = "64")]
pub use gk_arc_64::{GkArc64, GkCount64, Intrusive64};
