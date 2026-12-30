# AGENTS.md: adaptif-gatotkaca-threadpool

A Rust workspace of three library crates (no binary): the blocking thread pool of adaptif-gatotkaca, standalone (the root),
its `BlockingExecutor` interface (`interface/`) and the intrusive `GkArc` counters (`arc/`). Each thread that spawns
queues its tasks in its own growing ring, and no mutex is taken anywhere (Rules, item 12). Before you touch it: the
lock-free code (`arc/src/`, `src/task.rs`, `src/blocking/pool.rs`, `queue.rs`, `slots.rs`, `idle.rs`) is checked by loom and
miri, not only by the unit tests, and it must not depend on any async runtime.

Status (2026-12-09): initial set-up of the standalone crate. The MPMC queue and the `adaptif-gatotkaca-utils`
dependency were removed the same day; `crossbeam-utils` replaces the latter.
Prepared for crates.io on the same date: license files and NOTICE, a README in the layout of the
`adaptif-gatotkaca-eventfd` crate, and `rust-version` 1.88. 0.1.0 is on crates.io (published 2026-12-09, from
`3d50452`): breaking changes now need a version bump (Rules, item 1).
On 2026-12-10, user request: `GkThreadPool` became `Send + Sync`, with one queue lane per spawning thread
(thread-local) instead of one per clone; `JoinError` became `Sync` and `JoinHandle` got `Debug`. Prepared as 0.2.0
(the 0.1.0 guarantee "each handle runs its tasks in FIFO order" no longer holds for a handle moved between threads).
0.2.0 is on crates.io (from `1e30329`).
On 2026-12-11, user request: only the handle from `build`/`new` owns the pool (`is_my_pool()`); a clone cannot shut
it down, by drop or by `shutdown_timeout`. The last handle's drop always leaves the pool shut down. Tests and the loom stand-ins moved to `tests/`; `src/` has no `cfg(loom)`,
so a dependent's `--cfg loom` build compiles. Prepared as 0.3.0, user decision: it changes who can shut the pool down.
Not published.
On 2026-12-12, user request: `src/interface.rs` holds the `BlockingExecutor` trait (GAT handle, `Error`), so another
engine such as tokio can stand in for the pool; the pool is behind the default feature `pool`, and without it only the
interface compiles. 0.4.0 is on crates.io.
On 2026-12-29, user request: the interface moved to its own crate, `adaptif-gatotkaca-threadpool-interface` (0.1.0,
`interface/`), so a contract on the pool needs none of its dependencies; the `pool` feature went. Prepared as 0.5.0.
The same day, user request: `GkArc` moved to `adaptif-gatotkaca-arc` (0.1.0, `arc/`), with a 64-bit count added
(`gk_arc_64.rs`). Publish `arc` and `interface` before the pool.
The same day, user decision: breaking changes are fine here; isolate the crates so users download only what they
need. The pool re-exports nothing from the other two.
Released from tag `v0.5.0` (pool 0.5.0, arc 0.1.0, interface 0.1.0); check crates.io for what is published.
On 2026-12-30, user request: `crossbeam-utils` is replaced by the crate's own `src/helpers/` (`Backoff` and
`CachePadded`, taken from crossbeam-utils); the dependency is gone. The crate is a `std`-only library; the parts of
crossbeam's `CachePadded` and `Backoff` it needs are folded into internal code to lighten the dependency chain.
Prepared as 0.5.1, tagged `v0.5.1`.

## Taking a request
For every request, identify:
- **Context:** What the user is working on.
- **Goal:** What needs to be achieved.
- **Constraints:** Scope, technical limitations, and preferences.
- **Acceptance Criteria:** How success will be verified.

Treat these components as an internal task specification, not a mandatory output format.
Do not invent requirements. Ask for clarification when ambiguity materially affects implementation.

## Docs
- `README.md` is the user-facing document and the crate's docs (`src/lib.rs` includes it). Its Rust blocks are
  doctests. Update it when the public API or the behaviour users see changes.
- Design lives in the module doc comments: the wake and shutdown protocol in `src/blocking/pool.rs`, the queue
  invariants in `queue.rs`. Change them in the same change as the code they describe.
- `CHANGELOG.md`: one entry per release.
- No decision log yet. A decision that changes a rule below gets an edit to that rule, with its date.
- Troubleshooting, from the symptom to the place to read first:
  - A task never runs, or a worker sleeps with work queued: `src/blocking/pool.rs` module docs (wake protocol), then
    the loom models.
  - A `JoinHandle` resolves cancelled: README, "Handles, spawning and shutdown".

## Layout
- `Cargo.toml`: workspace, the pool package, dependencies and the lint levels of all the crates (`[workspace.lints]`). Lint levels are set here, not in code.
- `rustfmt.toml`: formatter configuration.
- `interface/`: the crate `adaptif-gatotkaca-threadpool-interface`: `BlockingExecutor` and its impls for `&T`,
  `Arc<T>`, `Box<T>`, all in `src/lib.rs`, with README, changelog and license copies. No dependency, no re-export, and no
  tests of its own (user request, 2026-12-29): they are in the pool's `tests/interface.rs`.
- `arc/`: the crate `adaptif-gatotkaca-arc`: `GkArc` (`src/gk_arc.rs`, `u32` count), `GkArc64`
  (`src/gk_arc_64.rs`, `u64` count) and their macros, with unit, integration and loom tests, README, changelog and
  license copies. No dependency. The two source files are the same code over two widths: change both together. The
  pool shares `Shared` through `GkArc`.
- `src/executor.rs`: `BlockingExecutor` for `GkThreadPool`.
- `src/helpers/`: the crate's own cache-line padding (`CachePadded`) and wait backoff (`Backoff`), taken from
  crossbeam-utils. The loom models build them too (`tests/loom/main.rs`).
- `src/lib.rs`: crate root. Exports the pool's public API and includes `README.md` as the crate docs.
- `src/task.rs`: `JoinHandle`, `JoinError`, and the task: one allocation shared by the queue's `RunHandle` and the
  handle, its cells handed over by an atomic state word (tokio's join-waker protocol).
- `src/blocking/mod.rs`: `GkThreadPool`, `GkPoolBuilder`, `GkPoolStats`, and the queue's
  `GkTask` wrapper. Public API changes start here. A thread's queue lane is a
  `Producer` in the thread-local `LANES`, not part of the handle (module docs). Only the handle from `build` is the
  owner (`is_root`).
- `src/blocking/pool.rs`: workers, the wake, growth and shutdown protocol. It runs over any `JobQueue`.
- `src/blocking/queue.rs`: the `JobQueue` trait and the ring queue (`RingQueue`): a growing ring per producer, in a
  lane table that grows in chunks.
- `src/blocking/slots.rs`: the worker slot table and its bitmaps (slots in use, claimable sleepers), and each slot's
  `JoinHandle` cell.
- `src/blocking/idle.rs`: the packed state word (searching, unparked, live, shutdown).
- `src/blocking/sync.rs`: the std primitives. `tests/loom/blocking/sync.rs` has the same names over loom's types; its
  `Parker` is the one mutex in the repository, and it is not shipped. `Backoff` (crossbeam's, or a loom stand-in that yields) paces every wait for
  another thread: use it, not a bare spin loop.
- `tests/loom/`: loom models, compiled only with `--cfg loom`. They build the files of `src/` by `#[path]` against
  their own `sync` module (the pool's models build `arc/src/gk_arc.rs` too). `pool_hooks.rs` is compiled as a child of `pool.rs`.
- `tests/unit/`: unit tests of private items, each compiled as a child module of the file it tests (`#[path]`).
  No test body or loom code goes in `src/`.
- `tests/pool.rs`, `tests/interface.rs`: integration tests of the public API only.
- `benches/pool.rs`: criterion benchmarks of the public API; each case leans on one part of the synchronisation (its
  doc comment says which).
- `LICENSE-MIT`, `LICENSE-APACHE`, `NOTICE`: the license texts, and Tokio's notice (the wake protocol and ring
  queue are inspired by Tokio). Keep them with every copy of the code.
- New queue: a file in `src/blocking/` that implements `JobQueue`, with its tests in `tests/unit/`.

## Commands
| Task | Command |
|---|---|
| Build | `cargo build` |
| Format (after editing Rust) | `cargo fmt --all` |
| Format check | `cargo fmt --all -- --check` |
| Lint, the gate with the tests | `cargo clippy --all-targets -- -D warnings` |
| Test, the gate with the lint | `cargo test` |
| Docs, broken links fail | `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps` |
| MSRV (Rust 1.88) | `cargo +1.88 test` |
| Package check, no upload | `cargo publish --workspace --dry-run` (add `--allow-dirty` while uncommitted) |
| Loom models: pool, queue, task, idle, sync; gk_arc and gk_arc_64 | `RUSTFLAGS="--cfg loom" LOOM_MAX_PREEMPTIONS=2 CARGO_TARGET_DIR=target/loom cargo test --release --test loom` |
| Miri: the counts | `MIRIFLAGS="-Zmiri-strict-provenance -Zmiri-symbolic-alignment-check" cargo +nightly miri test -p adaptif-gatotkaca-arc --lib` |
| Miri: queue, slots, task, and the pool's unit tests that start a pool | `MIRIFLAGS="-Zmiri-strict-provenance -Zmiri-symbolic-alignment-check" cargo +nightly miri test --lib -- blocking::queue blocking::slots task:: blocking::tests::spawn_returns_the_output blocking::tests::panic_is_a_join_error blocking::tests::dropped_task` |
| Miri, many seeds: the pool under miri's scheduling and weak memory | `MIRIFLAGS="-Zmiri-strict-provenance -Zmiri-symbolic-alignment-check -Zmiri-many-seeds=0..256" cargo +nightly miri test --lib -- elastic_pool_stress blocking::tests::spawn_returns blocking::tests::refused blocking::tests::panic_is` |
| ThreadSanitizer (needs the nightly `rust-src` component) | `TSAN_OPTIONS="symbolize=0 halt_on_error=1" RUSTFLAGS="-Zsanitizer=thread" CARGO_TARGET_DIR=target/tsan cargo +nightly test -Zbuild-std --target x86_64-unknown-linux-gnu --lib --tests` |
| Benchmarks | `cargo bench --bench pool` (`-- --save-baseline <name>` on one revision, `-- --baseline <name>` on the other) |

"Done" means the format check, clippy with `-D warnings`, and `cargo test` pass. A change to the code the loom
models or miri cover also runs those (loom about 2.5 min here, miri about 50 s). Miri needs the nightly `miri` component. The miri
command runs with strict provenance on (Rules, item 5). Report only the runs you did.

The many-seeds miri run and ThreadSanitizer (a few minutes each, not timed) are for a change to
the growth, keep-alive or shutdown code, or to an ordering. ThreadSanitizer does not model fences: it reports a data
race where a `fence` is the only synchronization for plain memory (`GkArc` uses an `Acquire` load for that reason),
and it says nothing about the `SeqCst` fence handshake, which is loom's to check. Keep `symbolize=0`: with it off,
a report waits for minutes on the symbolizer and looks like a hang; resolve the addresses with `llvm-symbolizer`.

## Skills
Skill pages live in the gatotkaca skills library at `~/rust-dev/gatotkaca-skills/`. They are not copied
into this repository: read the page from the library when a change needs its lens. A page is guidance applied in the
session; nothing launches it. Which page for which change (each row lists the general page and its Rust supplement,
both read):
- **Every piece of work**: `general/code-reviewer.md` + `rust/code-reviewer.md`; `general/silent-failure-hunter.md` +
  `rust/silent-failure-hunter.md`; `general/pr-test-analyzer.md` + `rust/pr-test-analyzer.md`;
  `general/code-simplifier.md` + `rust/code-simplifier.md`.
- **A design or plan**: `general/architecture-critic.md`.
- **`unsafe`** (`queue.rs`, `task.rs`, `arc/src/`): `rust/unsafe/unsafe-auditor.md`, and `rust/unsafe/miri-tests.md` for
  its tests.
- **Atomics and the wake protocol** (`pool.rs`, `idle.rs`, `queue.rs`): `general/concurrency/shared-state-reviewer.md` +
  `rust/concurrency/lock-free-reviewer.md`; the loom models: `rust/concurrency/loom-models.md`.
- **Futures, cancellation and shutdown** (`task.rs`, `JoinHandle`): `general/concurrency/async-reviewer.md` +
  `rust/concurrency/async-reviewer.md`.
- **The spawn, push and pop path**: `general/performance/hot-path-reviewer.md` + `rust/performance/hot-path-reviewer.md`;
  the state word and cache padding: `rust/performance/memory-layout-reviewer.md`; a performance claim:
  `general/performance/benchmark-designer.md` + `rust/performance/benchmark-designer.md`.
- **A new or reshaped type**: `general/design/type-design-analyzer.md` + `rust/design/type-design-analyzer.md`.
- **The public surface or a release**: `general/api/public-api-reviewer.md` + `rust/api/public-api-reviewer.md`.
- **`cfg`, the loom switch, `Cargo.toml`, lints**: `general/platform/portability-reviewer.md` +
  `rust/platform/portability-reviewer.md`.
- **A crash, hang or flaky test**: `general/debugging/root-cause-debugger.md` + `rust/debugging/root-cause-debugger.md`.
- **A commit or pull request**: `general/workflow/commit-and-pr.md`.

This file outranks every skill page.

## Tools
- `rg` for contents and `fd` for file names. Both skip `target/`.
- `cargo +nightly miri` for miri only. The nightly toolchain with the `miri` component is installed here.
- `git --no-pager diff --stat` before a whole diff.

## Formatting and lint
- `rustfmt.toml` sets `edition = "2024"`, `max_width = 140` and `use_small_heuristics = "Max"`. Run `cargo fmt --all`
  after an edit. No editor or git hook is set up yet.
- Clippy levels are in `Cargo.toml`. `undocumented_unsafe_blocks` and `missing_safety_doc` are denied. Every `unsafe`
  block and `unsafe impl` needs a `// SAFETY:` comment that states the invariant, in test code too. Do not silence
  a lint in place: change the configuration with a reason, or fix the code.
- `unsafe_op_in_unsafe_fn` is denied: an `unsafe fn` wraps each unsafe operation in its own `unsafe` block.

## Rules
1. **Each crate exports only what it defines** (user decision, 2026-12-29): no crate of this workspace re-exports
   another's items. The pool's public API is five names: `GkThreadPool`, `GkPoolBuilder`, `GkPoolStats`, `JoinHandle`
   and `JoinError`. The interface crate's is `BlockingExecutor` (2026-12-12, user request). The arc crate's is `GkArc`,
   `GkCount`, `Intrusive`, `gk_arc!`, `gk_arc_struct!` (public since 2026-12-09, user request: its `Arc`-like functions
   and the macros, with docs and a test in `arc/tests/gk_arc.rs`) and their 64-bit counterparts. 0.1.0 was published on
   2026-12-09, so a rename or removal is breaking: a version bump and a note in the README. A new public item needs docs
   (`missing_docs`). Reason: standalone libraries, user decision (2026-12-09). `BlockingQueue` was removed on
   2026-12-09, with the MPMC queue. `DefaultThreadPool` was renamed to `GkThreadPool` on 2026-12-09, user request.
   `BlockingPoolBuilder` and `BlockingPoolStats` were renamed to `GkPoolBuilder` and `GkPoolStats` on 2026-12-09, user
   request.
2. **No async runtime dependency.** The library depends on no async runtime crate. `futures`, `loom` and
   `criterion` are dev-dependencies, for the tests, doctests, loom models and benchmarks only. Reason: the crate must
   stand alone, user decision (2026-12-09). The interface crate has no dependency and re-exports nothing (user request,
   2026-12-29); a breaking change to its trait breaks every contract written on it. `loom` moved from a `cfg(loom)` dependency to a dev-dependency on
   2026-12-09, user decision; its `futures` feature (no extra dependency) gives the task models `block_on`.
   `criterion` (only `cargo_bench_support`: its default `rayon` would add threads to the measurements) came on
   2026-12-09, user decision.
3. **Lock-free changes need loom.** A change to the wake protocol (`pool.rs`, `idle.rs`, `slots.rs`), the ring
   (`queue.rs`), the task's state word (`task.rs`) or the fences runs the loom models. A model that fails is a finding, not a flake. Reason: lost wake-ups and stranded
   jobs appear only in some interleavings. At set-up all 7 models passed, including the two `should_panic` ones,
   which show that the models catch the weaker fences. On 2026-12-09, after the mutexes went, there are 16, and 18
   after that day's second correctness pass (a job stranded behind a parking non-searcher, and a `shutdown` waiter
   not woken by a late keep-alive leaver: both models failed before their fixes). 20 since the keep-alive models
   (`keep_alive_leave_races_*`): loom has no clock, so they run with a zero `keep_alive`, under which a worker asks
   to leave once per park (`HAS_CLOCK` in `park`). Every pool model ends with `assert_all_left`: the state word
   after `shutdown` is the shutdown bit alone, so a count taken or given back once too often fails the model. Model
   threads make one attempt and stop on `Busy` rather than retry: two threads spinning on `Busy` make loom explore
   unbounded schedules (it reports "maximum number of branches") without any real livelock.
4. **The `SeqCst` fences and read-modify-writes are load-bearing.** `state_after_publish`, `has_work_after_fence` and
   the state changes in `pool.rs` depend on them. Weakening one needs the loom handshake models to pass, and the
   `fence_handshake_fails_*` models show what a weaker order loses. Reason: the protocol is tokio's, adapted.
5. **Miri runs with strict provenance.** Since 2026-12-09 nothing in the crate round-trips pointers through exposed
   provenance: the MPMC queue and its `adaptif-gatotkaca-utils` Treiber stack were removed. The miri command passes
   under `-Zmiri-strict-provenance`. Keep it passing: a new pointer round-trip must not rely on exposed provenance.
6. **No third-party utility dependency.** The pool depends only on this workspace's `arc` and `interface` crates.
   `CachePadded` for `pool.rs` and `queue.rs`, and `Backoff` (through `sync.rs`) for the waits, live in `src/helpers/`
   (user request, 2026-12-30, replacing `crossbeam-utils`; the files are taken from crossbeam-utils, MIT OR Apache-2.0,
   with their notice kept). Only these two items are used from there. This replaces the `crossbeam-utils` rule
   (2026-12-09) and the former `adaptif-gatotkaca-utils` rule.
7. **Commits only when the user asks, with no `Co-Authored-By` trailer.** Reason: user decision (2026-12-09). The
   skill library's default, a commit at every finished phase, is not adopted here.
8. **No performance claim without its measurement.** A claim in the docs states its numbers and how they were
   measured (`benches/pool.rs`, the machine, the comparison), or it is not made. Reason: the numbers in the original
   MPMC docs came from a benchmark that is not in this repository, so they were removed. The benchmarks were added on
   2026-12-09.
9. **Tested on Linux x86_64 only.** A statement about another platform needs a run on that platform first.
10. **MSRV is 1.88.** The pool code uses let-chains, which need 1.88, and `rust-version` says so. Check it with
    `cargo +1.88 test` (verified 2026-12-09). The MSRV-aware resolver in the lock file keeps the dev-dependencies
    (`loom` pulls in `generator`, which needs 1.95 at its latest) on 1.88-compatible versions. Run `cargo +1.88 update`
    again after a `cargo update` on a newer toolchain, then re-check. Raising the MSRV is a minor version bump, as the
    README says.
11. **License: `MIT OR Apache-2.0`, laid out as the `adaptif-gatotkaca-eventfd` crate.** Reason: the crate is to be
    published, and the user asked for eventfd's layout (2026-12-09). The copyright in `LICENSE-MIT` is PT Adaptif
    Sinergi Dinamis, as in eventfd. Tokio's notice stays in `NOTICE`, because the design is inspired by Tokio.
    Another project's code used here is attributed cleanly, with its copyright and license notice kept (user decision,
    2026-12-30, replacing the 2026-12-09 rule that allowed no attribution to any other project).
12. **No mutex in the shipped code.** No `Mutex`, `RwLock` or lock-like spin loop guards shared data: task, queue,
    sleepers, threads and the shutdown waiter all hand over with atomics (`task.rs`, `queue.rs`, `slots.rs`,
    `pool.rs` module docs). The one mutex is loom's `Parker` stand-in in `tests/loom/blocking/sync.rs`. A short wait
    for another thread's two-step operation (a steal's claim, a ring's growth, a spawner storing a `JoinHandle`, a
    worker being started that waits for a leaving worker's slot) is allowed where the docs name it, paced by `Backoff`. Reason: user decision (2026-12-09), to remove all the mutexes for performance;
    measured with `benches/pool.rs`.
13. **A thread start that fails is retried, and a producer may do it.** Growth counts the new worker in the
    searcher's own state change, so the pool below `max_threads` always has a spare worker; when the system refuses
    the thread, the next push or the next job taken starts it (`State::lacks_spare`, `pool.rs` module docs,
    "Growth"). That push is the one case where a thread starts on a producer's thread. Reason: user decision
    (2026-12-09), to close the case where a queued task waited behind a blocked one.
