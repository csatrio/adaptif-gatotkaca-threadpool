# adaptif-gatotkaca-threadpool-interface

[![crates.io](https://img.shields.io/crates/v/adaptif-gatotkaca-threadpool-interface.svg)](https://crates.io/crates/adaptif-gatotkaca-threadpool-interface)
[![docs.rs](https://docs.rs/adaptif-gatotkaca-threadpool-interface/badge.svg)](https://docs.rs/adaptif-gatotkaca-threadpool-interface)

Developed and maintained by **[PT Adaptif Sinergi Dinamis](https://adaptif.co.id/)**.

**`BlockingExecutor`: the contract of a blocking thread pool, with no dependencies.**

A library takes `impl BlockingExecutor` and compiles no pool. The application picks the engine:
[`adaptif-gatotkaca-threadpool`](https://crates.io/crates/adaptif-gatotkaca-threadpool) (0.5 or later)
implements the trait for its `GkThreadPool`, and you can implement it for another engine.

```rust
use adaptif_gatotkaca_threadpool_interface::BlockingExecutor;

pub async fn checksum<E: BlockingExecutor>(executor: &E, data: Vec<u8>) -> Option<u32> {
    let handle = executor.spawn(move || data.iter().map(|&b| u32::from(b)).sum());
    handle.await.ok()
}
```

- `spawn` and `spawn_mandatory` return the engine's own handle (`type Handle<R>`), which resolves to the output or
  the engine's `Error`. `spawn_mandatory` defaults to `spawn`.
- `is_my_pool` and `is_shutdown` are required.
- `&T`, `Arc<T>` and `Box<T>` implement the trait too. It is not object-safe: use generics, not `dyn`.

## MSRV

Rust **1.88** (edition 2024).

## License

Licensed under either of the Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE)) or the MIT license
([LICENSE-MIT](LICENSE-MIT)), at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in this work by you,
as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.

Copyright © 2026 [PT Adaptif Sinergi Dinamis](https://adaptif.co.id/).
