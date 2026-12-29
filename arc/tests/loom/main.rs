//! loom models of the counts. Compiled only with `--cfg loom`; without it this test target is empty.
//!
//! The modules here are the files of `src/`, built against loom stand-ins for `src/sync.rs`.
#![cfg(loom)]
// The sources are built whole; the models call only part of them.
#![allow(dead_code)]

#[path = "../../src/gk_arc.rs"]
mod gk_arc;
#[path = "../../src/gk_arc_64.rs"]
mod gk_arc_64;
mod models;
mod models_64;
mod sync;

// The macros name these through `$crate`.
pub(crate) use gk_arc::{GkArc, GkCount, Intrusive};
pub(crate) use gk_arc_64::{GkArc64, GkCount64, Intrusive64};
