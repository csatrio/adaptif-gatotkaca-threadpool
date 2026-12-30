//! loom models of the pool's lock-free code. Compiled only with `--cfg loom` (see
//! `blocking/loom_tests.rs` for the command); without it this test target is empty.
//!
//! The models check the shipped code: the modules here are the files of `src/`, built against loom
//! stand-ins for `src/blocking/sync.rs`. The library itself has no loom switch, so `--cfg loom`
//! on a dependent's build changes nothing in it.
#![cfg(loom)]
// The sources are built whole; the models call only part of them.
#![allow(dead_code)]

mod blocking;
#[path = "../../src/helpers/mod.rs"]
mod helpers;
#[path = "../../src/task.rs"]
mod task;

// `gk_arc!` and `gk_arc_struct!` name these through `$crate`.
pub(crate) use blocking::gk_arc::{GkArc, GkCount, Intrusive};
