# adaptif-gatotkaca-threadpool

[![crates.io](https://img.shields.io/crates/v/adaptif-gatotkaca-threadpool.svg)](https://crates.io/crates/adaptif-gatotkaca-threadpool)
[![docs.rs](https://docs.rs/adaptif-gatotkaca-threadpool/badge.svg)](https://docs.rs/adaptif-gatotkaca-threadpool)
![MSRV 1.88](https://img.shields.io/badge/MSRV-1.88-blue)
[![license](https://img.shields.io/crates/l/adaptif-gatotkaca-threadpool.svg)](#license)

Developed and maintained by **[PT Adaptif Sinergi Dinamis](https://adaptif.co.id/)**.

**A blocking thread pool for synchronous work, with no async runtime required.**

`DefaultThreadPool` runs closures on worker threads. Each `spawn` returns a `JoinHandle`: a future for
the closure's output that any executor can await. The pool uses only `std` threads and atomics,
except for its MPMC queue, which is built on `adaptif-gatotkaca-utils`.

Two queues are included: a bounded ring per pool handle (the default), and a Treiber-stack MPMC queue.

## Quick start

```rust
use adaptif_gatotkaca_threadpool::DefaultThreadPool;

let pool = DefaultThreadPool::new(4);
let handle = pool.spawn(|| {
    // Blocking work: a file sync, a DNS lookup, a long computation.
    (1..=10u64).product::<u64>()
});

// Any executor can await the handle; here, one from `futures`.
let result = futures::executor::block_on(handle).expect("the task ran");
assert_eq!(result, 3_628_800);
```

## Building a pool

`DefaultThreadPool::new(n)` gives a fixed pool of `n` threads. `DefaultThreadPool::builder()` gives
a pool that grows and shrinks:

```rust
use std::time::Duration;

use adaptif_gatotkaca_threadpool::{BlockingQueue, DefaultThreadPool};

let pool = DefaultThreadPool::builder()
    .core_threads(2)
    .max_threads(16)
    .keep_alive(Some(Duration::from_secs(5)))
    .queue(BlockingQueue::Mpmc)
    .build()
    .unwrap();
```

| Option | Default | Meaning |
|---|---|---|
| `core_threads` | 1 | Threads started at once, kept while idle. |
| `max_threads` | 512 | Most threads. Blocking work needs more threads than cores. |
| `keep_alive` | 10 s | Idle time after which a thread beyond `core_threads` exits. `None`: never. |
| `spin` | 0 | How long an idle thread looks for work before it parks. |
| `queue` | `Ring` | `Ring` or `Mpmc` (below). |
| `queue_capacity` | 256 | Ring size per handle, rounded up to a power of two (2 to 65536). |
| `max_handles` | 64 | Handles that get their own ring or lane. More share one locked queue. |
| `rescue_after` | 50 µs | `Mpmc` only: how long a shared chain's worker may stall before another takes it over. |
| `thread_name` | `gk-blocking` | Thread name prefix; threads are named `<prefix>-<n>`. |
| `stack_size` | std default | Stack size of the threads. |
| `on_thread_start`, `on_thread_stop` | none | Hooks run on each worker thread. |

## Queues

- **`BlockingQueue::Ring`** (default): one bounded ring per pool handle, adapted from tokio's
  work-stealing run queue. A worker takes one task at a time, so a worker blocked in a long call
  holds no other task. Each handle runs its tasks in FIFO order. A burst beyond the ring's capacity
  spills into a locked overflow list.
- **`BlockingQueue::Mpmc`**: one Treiber stack per handle, from `adaptif-gatotkaca-utils`. A push is
  one compare-and-swap. A worker reaps a whole stack and shares the rest of it. An idle worker takes
  over a chain whose worker has stalled for `rescue_after`. Tasks within a chain run in FIFO order.

## Handles, spawning and shutdown

- `spawn(f)` queues `f` and returns a `JoinHandle<R>`. `spawn_mandatory(f)` does the same, but the
  task still runs if the pool shuts down while it is queued.
- Each clone of a `DefaultThreadPool` is a separate producer with its own queue lane. Clone the pool
  once per thread that spawns often. A pool is `Send` but not `Sync`.
- Shutdown starts when the last clone is dropped, or when `shutdown_timeout` is called. Running
  tasks finish. Queued mandatory tasks run. Other queued tasks are cancelled, and so are tasks
  spawned afterwards.

```rust
use std::time::Duration;

use adaptif_gatotkaca_threadpool::DefaultThreadPool;

let pool = DefaultThreadPool::new(2);
let spawner = pool.clone();
std::thread::spawn(move || {
    let _ = spawner.spawn(|| println!("from another thread"));
})
.join()
.unwrap();

assert!(pool.shutdown_timeout(Duration::from_secs(5)));
```

## Results, panics and cancellation

`JoinHandle<R>` is a `Future` with output `Result<R, JoinError>`:

- Output `Ok(value)` when the closure returned.
- `JoinError::is_panic()` when the closure panicked. The panic is caught, and the worker keeps running.
- `JoinError::is_cancelled()` when the task never ran, because the pool shut down first.

Dropping a `JoinHandle` detaches it: the task still runs, and its output is discarded.

## Feature flags

None. The crate has no Cargo features.

## Limitations

- Tested on Linux x86_64 only.
- The crate has no benchmarks, so its performance is not measured here.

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
