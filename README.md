# adaptif-gatotkaca-threadpool

[![crates.io](https://img.shields.io/crates/v/adaptif-gatotkaca-threadpool.svg)](https://crates.io/crates/adaptif-gatotkaca-threadpool)
[![docs.rs](https://docs.rs/adaptif-gatotkaca-threadpool/badge.svg)](https://docs.rs/adaptif-gatotkaca-threadpool)
![MSRV 1.88](https://img.shields.io/badge/MSRV-1.88-blue)
[![license](https://img.shields.io/crates/l/adaptif-gatotkaca-threadpool.svg)](#license)

Developed and maintained by **[PT Adaptif Sinergi Dinamis](https://adaptif.co.id/)**.

**A blocking thread pool for synchronous work, with no async runtime required.**

`GkThreadPool` runs closures on worker threads. Each `spawn` returns a `JoinHandle`: a future for
the closure's output that any executor can await. The pool uses only `std` threads and atomics, plus
`crossbeam-utils` for cache-line padding and backoff.

Each thread that spawns queues its tasks in its own ring. No mutex is taken on any path: spawning, running,
waking, parking, growing and shutting down use atomics only.

## Quick start

```rust
use adaptif_gatotkaca_threadpool::GkThreadPool;

let pool = GkThreadPool::new(4);
let handle = pool.spawn(|| {
    // Blocking work: a file sync, a DNS lookup, a long computation.
    (1..=10u64).product::<u64>()
});

// Any executor can await the handle; here, one from `futures`.
let result = futures::executor::block_on(handle).expect("the task ran");
assert_eq!(result, 3_628_800);
```

## Building a pool

`GkThreadPool::new(n)` gives a fixed pool of `n` threads. `GkThreadPool::builder()` gives
a pool that grows and shrinks:

```rust
use std::time::Duration;

use adaptif_gatotkaca_threadpool::GkThreadPool;

let pool = GkThreadPool::builder()
    .core_threads(2)
    .max_threads(16)
    .keep_alive(Some(Duration::from_secs(5)))
    .build()
    .unwrap();
```

| Option | Default | Meaning |
|---|---|---|
| `core_threads` | 1 | Threads started at once, kept while idle. |
| `max_threads` | 512 | Most threads. Blocking work needs more threads than cores. |
| `keep_alive` | 10 s | Idle time after which a thread beyond `core_threads` exits. `None`: never. |
| `spin` | 0 | How long an idle thread looks for work before it parks. |
| `queue_capacity` | 256 | Initial ring size per spawning thread, rounded up to a power of two (2 to 65536). A full ring doubles. |
| `thread_name` | `gk-blocking` | Thread name prefix; threads are named `<prefix>-<n>`. |
| `stack_size` | std default | Stack size of the threads. |
| `on_thread_start`, `on_thread_stop` | none | Hooks run on each worker thread. A panic in a hook is caught. |

`Duration::MAX` (or any duration too large to represent) for `keep_alive`, `spin` or
`shutdown_timeout` means "no limit".

## Queue

Each thread that spawns on a pool has its own ring, inspired by tokio's work-stealing run queue. A
worker takes one task at a time, so a worker blocked in a long call holds no other task. A thread's
ring is FIFO. A burst beyond the ring's capacity doubles it; a ring keeps the size
of its largest burst until the pool is dropped. A ring released by an exited thread is reused by the
next thread that spawns.

## Handles, spawning and shutdown

- `spawn(f)` queues `f` and returns a `JoinHandle<R>`. `spawn_mandatory(f)` does the same, but the
  task still runs if the pool shuts down while it is queued.
- A `GkThreadPool` is `Send + Sync`. Share it by reference (scoped threads, an `Arc`), or clone
  it: a clone is another handle to the same pool, not a new queue.
- A thread's first `spawn` on a pool gives that thread its own queue lane, kept in a thread-local
  and used by every handle of the pool on that thread. When the thread exits, the lane is
  released; the tasks it queued still run.
- Only the owner shuts the pool down (see "Ownership"): when it is dropped, or with its
  `shutdown_timeout`. Running tasks finish. Queued mandatory tasks run. Other queued tasks are cancelled, and so are tasks
  spawned afterwards (unless a worker still on its way out takes one first). `shutdown_timeout` called from one of the pool's own threads does not wait,
  and returns `false`; called from another pool's thread, it waits.
- A thread's lane does not keep the pool running. It keeps the pool's memory (its queue, and the
  thread hooks with what they captured) until that thread exits, or spawns on a pool it has not
  spawned on before. The thread that drops the last handle frees its own lane at once.

### Ownership

The handle that `new` or `build` returns owns the pool. A clone does not, and `is_my_pool()` tells
them apart. A clone can spawn and read `stats()`, but cannot shut the pool down: while the owner is
alive, dropping a clone does nothing to the pool, and a clone's `shutdown_timeout` does nothing and
returns `false`. Once the last handle is dropped, the pool is always shut down, whatever the order
of the drops. So share a pool by handing out clones. A `&GkThreadPool` or an `Arc` of the owner is still the
owner.

A clone that needs to know whether the pool is shutting down checks two things:

1. `is_my_pool()`: whether this handle owns the pool. Only the owner can shut it down.
2. `is_shutdown()`: whether the shutdown has begun, for every handle. It is `true` once the owner has been dropped or
   its `shutdown_timeout` has been called, and it stays `true`. A clone sees the real state: it is not always `false`.

```rust
use adaptif_gatotkaca_threadpool::GkThreadPool;

let pool = GkThreadPool::new(2);
let shared = pool.clone();
assert!(pool.is_my_pool());
assert!(!shared.is_my_pool());
assert!(!shared.is_shutdown());

drop(shared); // The pool keeps running.
assert!(!pool.is_shutdown());
assert_eq!(futures::executor::block_on(pool.spawn(|| 1)).unwrap(), 1);
```

```rust
use std::time::Duration;

use adaptif_gatotkaca_threadpool::GkThreadPool;

let pool = GkThreadPool::new(1);
let clone = pool.clone();
assert!(pool.shutdown_timeout(Duration::from_secs(5)));
assert!(clone.is_shutdown());
assert!(!clone.shutdown_timeout(Duration::from_secs(5))); // A clone never shuts the pool down.
```

```rust
use std::time::Duration;

use adaptif_gatotkaca_threadpool::GkThreadPool;

let pool = GkThreadPool::new(2);
std::thread::scope(|s| {
    for t in 0..4 {
        let pool = &pool;
        s.spawn(move || {
            let _ = pool.spawn(move || println!("from thread {t}"));
        });
    }
});

assert!(pool.shutdown_timeout(Duration::from_secs(5)));
```

## Results, panics and cancellation

`JoinHandle<R>` is a `Future` with output `Result<R, JoinError>`:

- Output `Ok(value)` when the closure returned.
- `JoinError::is_panic()` when the closure panicked. The panic is caught, and the worker keeps running.
- `JoinError::is_cancelled()` when the task never ran, because the pool shut down first.

Dropping a `JoinHandle` detaches it: the task still runs, and its output is discarded.
`JoinError` implements `std::error::Error + Send + Sync`, so `?` converts it into
`Box<dyn Error + Send + Sync>` and similar error types.

## Shared values: `GkArc`

`GkArc<T>` is an `Arc` that keeps its `u32` owner count inside the value, so a handle is one pointer and
the allocation holds the count. It has no weak pointers. Declare the struct with `gk_arc_struct!`, which adds the
count and implements `Intrusive`, and create a handle with `gk_arc!`:

```rust
use adaptif_gatotkaca_threadpool::{GkArc, gk_arc, gk_arc_struct};

gk_arc_struct! {
    struct Config { name: String }
}

let shared = gk_arc!(Config { name: "pool".to_string() });
let other = shared.clone();
assert_eq!(GkArc::strong_count(&other), 2);
assert_eq!(other.name, "pool");
```

- Declare the struct in the crate that calls `gk_arc!`: the count field is `pub(crate)`.
- `Intrusive` can also be implemented by hand, as an `unsafe` impl that follows its `# Safety` section.
- Dropping the last handle drops the value. `GkArc::try_unwrap`, `into_inner`, `get_mut` and `make_mut` work as
  they do for `Arc`.

## Feature flags

- `pool` (default): the thread pool, `GkThreadPool` and the types around it. Build with `default-features = false` to
  get the `BlockingExecutor` interface alone, with no dependency and no pool code.

## Using another engine

`BlockingExecutor` (in `src/interface.rs`) is the interface of a blocking executor: `spawn` and `spawn_mandatory`,
each returning an engine-defined handle (`type Handle<R>`) that resolves to the output or an engine-defined
`Error`. `GkThreadPool` implements it. An adapter over another engine, such as tokio's `spawn_blocking`, implements
it with its own handle and error types. `spawn_mandatory` defaults to `spawn`; `is_my_pool` and `is_shutdown` are
required. `&T`, `Arc<T>` and `Box<T>` implement it too, so an `impl BlockingExecutor` parameter takes the pool by
value, by reference or shared. The trait is not object-safe: use generics, not `dyn`.

```rust
use adaptif_gatotkaca_threadpool::{BlockingExecutor, GkThreadPool};

async fn double<E: BlockingExecutor>(executor: &E, n: u32) -> Option<u32> {
    executor.spawn(move || n * 2).await.ok()
}

# futures::executor::block_on(async {
let pool = GkThreadPool::new(2);
assert_eq!(double(&pool, 21).await, Some(42));
# });
```

## Limitations

- Tested on Linux x86_64 only.
- The benchmarks (`benches/pool.rs`, run with `cargo bench --bench pool`) measure one machine; no
  numbers are quoted here.

## Changes in 0.3.0

Only the owner (see "Ownership") can shut the pool down while other handles are left: dropping it now does so even with
clones alive, and a clone's `shutdown_timeout` does nothing. Every release is listed in
[CHANGELOG.md](https://github.com/csatrio/adaptif-gatotkaca-threadpool/blob/main/CHANGELOG.md).

## MSRV

The minimum supported Rust version is **1.88** (edition 2024). Raising the MSRV counts as a minor version bump.

## About

`adaptif-gatotkaca-threadpool` is developed and maintained by
[PT Adaptif Sinergi Dinamis](https://adaptif.co.id/).

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or <https://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or <https://opensource.org/licenses/MIT>)

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in this work by you, as defined in the Apache-2.0 license, shall
be dual licensed as above, without any additional terms or conditions.

The wake protocol and the ring queue are inspired by Tokio's multi-thread scheduler, which is under the
MIT license. Tokio's copyright notice is in [NOTICE](./NOTICE).

Copyright © 2026 [PT Adaptif Sinergi Dinamis](https://adaptif.co.id/).
