# Changelog

Every release of `adaptif-gatotkaca-threadpool`. Versions are on [crates.io](https://crates.io/crates/adaptif-gatotkaca-threadpool).

## 0.5.1 - 2026-12-30

### Changed

- `crossbeam-utils` is no longer a dependency. Cache-line padding (`CachePadded`) and wait backoff (`Backoff`) are
  internal helpers in `src/helpers/`, taken from crossbeam-utils with its copyright and license notice kept. No public
  API change.

## 0.5.0 - 2026-12-29

**Breaking.** The crate is split in three, and each crate exports only what it defines.

### Changed

- `BlockingExecutor` moved to `adaptif-gatotkaca-threadpool-interface` 0.1.0, which has no dependency.
  `GkThreadPool` still implements it.
- `GkArc` and its family moved to `adaptif-gatotkaca-arc` 0.1.0, which also adds a 64-bit count.

### Removed

- The re-export of `BlockingExecutor`. Depend on `adaptif-gatotkaca-threadpool-interface` and import it from there.
- The re-exports of `GkArc`, `GkCount`, `Intrusive`, `gk_arc!` and `gk_arc_struct!`. Depend on `adaptif-gatotkaca-arc`
  and import them from there.
- The cargo feature `pool`: the pool is always compiled. Remove `features = ["pool"]` from your manifest. If you used
  `default-features = false` to get the trait alone, depend on `adaptif-gatotkaca-threadpool-interface` instead.

## 0.4.0 - 2026-12-12

### Added

- `BlockingExecutor`, in `src/interface.rs`: the interface of a blocking executor (`spawn`, `spawn_mandatory`,
  `is_my_pool`, `is_shutdown`, with the handle and error types chosen by the implementation), so code can run over the
  pool or over another engine such as tokio. `spawn_mandatory` defaults to `spawn`; the other methods are required.
  `GkThreadPool` implements it, and so do `&T`, `Arc<T>` and `Box<T>` for any implementor, so a parameter of type
  `impl BlockingExecutor` takes the pool by value, by reference or shared. Dispatch is static and every forwarder is
  `#[inline]`; the trait is not object-safe (no `dyn BlockingExecutor`).
- Cargo feature `pool`, on by default. With `default-features = false` the crate is the interface alone: no pool code and
  no dependency.

### Changed

- `crossbeam-utils` is now optional, enabled by `pool`. With default features nothing changes. A dependent that sets
  `default-features = false` and uses the pool must now enable `pool`.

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
