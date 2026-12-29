# adaptif-gatotkaca-arc

[![crates.io](https://img.shields.io/crates/v/adaptif-gatotkaca-arc.svg)](https://crates.io/crates/adaptif-gatotkaca-arc)
[![docs.rs](https://docs.rs/adaptif-gatotkaca-arc/badge.svg)](https://docs.rs/adaptif-gatotkaca-arc)

Developed and maintained by **[PT Adaptif Sinergi Dinamis](https://adaptif.co.id/)**.

**An `Arc` that keeps its owner count inside the value: one pointer, one allocation, no weak pointers, no
dependencies.**

| Count | Handle | Declare and create |
|---|---|---|
| `u32` | `GkArc<T>` | `gk_arc_struct!`, `gk_arc!` |
| `u64` | `GkArc64<T>` | `gk_arc_struct_64!`, `gk_arc_64!` |

The 64-bit family exists on targets with 64-bit atomics.

```rust
use adaptif_gatotkaca_arc::{GkArc, gk_arc, gk_arc_struct};

gk_arc_struct! {
    struct Config { name: String }
}

let shared = gk_arc!(Config { name: "pool".to_string() });
let other = shared.clone();
assert_eq!(GkArc::strong_count(&other), 2);
assert_eq!(other.name, "pool");
```

```rust
use adaptif_gatotkaca_arc::{GkArc64, gk_arc_64, gk_arc_struct_64};

gk_arc_struct_64! {
    struct Node { id: u32 }
}

let a = gk_arc_64!(Node { id: 1 });
let b = a.clone();
assert_eq!(GkArc64::strong_count(&b), 2);
assert_eq!(b.id, 1);
```

- Declare the struct in the crate that creates it with the macro: the count field is `pub(crate)`.
- `Intrusive` and `Intrusive64` can also be implemented by hand, as an `unsafe` impl that follows its `# Safety` section.
- Dropping the last handle drops the value. `try_unwrap`, `into_inner`, `get_mut` and `make_mut` work as they do for
  `Arc`.
- A clone past `i32::MAX` owners (`i64::MAX` for the 64-bit count) aborts the process.

## MSRV

Rust **1.88** (edition 2024).

## License

Licensed under either of the Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE)) or the MIT license
([LICENSE-MIT](LICENSE-MIT)), at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in this work by you,
as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.

Copyright © 2026 [PT Adaptif Sinergi Dinamis](https://adaptif.co.id/).
