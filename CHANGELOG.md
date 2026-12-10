# Changelog

Every release of `adaptif-gatotkaca-threadpool`. Versions are on [crates.io](https://crates.io/crates/adaptif-gatotkaca-threadpool).

## 0.3.1 - 2026-12-11

### Added

- `GkThreadPool::is_shutdown()`: whether the shutdown has begun, for every handle. It is `true` once the owner has been
  dropped or its `shutdown_timeout` has been called, and stays `true`.

## 0.3.0 - 2026-12-11

**This release changes who can shut a pool down.** A `0.2` requirement does not pick it up. Check the two points under
"Changed" if you clone the pool.

### Changed

- Only the owner, the handle `new` or `build` returned, can shut the pool down while other handles are left.
- Dropping the owner shuts the pool down at once, for every handle: what clones queued or spawn afterwards is cancelled
  (mandatory tasks still run). Before, nothing happened while a clone was left. To keep working through clones, keep the
  owner alive.
- `shutdown_timeout` on a clone does nothing and returns `false`. Before, it shut the pool down. Call it on the owner.

The pool still shuts down by itself when the last handle is dropped.

### Added

- `GkThreadPool::is_my_pool()`: `true` for the owner, `false` for a clone.

### Fixed

- The crate builds when a dependent sets `RUSTFLAGS="--cfg loom"` for its own models. Before, it failed to compile,
  because `loom` is only a dev-dependency here.

### Internal

- The unit tests moved to `tests/unit/`, and the loom models and stand-ins to `tests/loom/`.

## 0.2.0 - 2026-12-10

### Changed

- `GkThreadPool` is `Send + Sync`. Each thread that spawns gets its own queue lane, kept in a thread-local; a clone no
  longer creates a lane. Code that cloned the pool per thread keeps working; it no longer needs to.
- Tasks are FIFO per thread, not per handle: a handle moved between threads queues its tasks in each thread's lane.
- A thread that spawned keeps the pool's memory until it exits or spawns on another new pool. It does not keep the pool
  running.

### Added

- `JoinError` is `Sync`, and `JoinHandle` implements `Debug`.

## 0.1.0 - 2026-12-09

First release: `GkThreadPool`, `GkPoolBuilder`, `GkPoolStats`, `JoinHandle`, `JoinError` and `GkArc`.
