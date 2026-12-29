//! The blocking pool: [`GkThreadPool`], its [`GkPoolBuilder`], and the queue it runs on.
//!
//! [`GkThreadPool::spawn`] queues a closure for a worker thread and returns a
//! [`JoinHandle`], a future for its output. Each thread that spawns pushes to its own lane in the
//! queue, so several threads can spawn without sharing a write path.
//!
//! Lanes belong to threads, not to handles: a handle is `Sync` and may move, and two threads must
//! never push to one lane. A thread's first `spawn` on a pool registers a [`Producer`] (a lane
//! and a reference to the pool) in the thread-local [`LANES`]; every handle of that pool on the
//! thread then uses it. A producer is not a handle of the pool: it keeps the pool's memory, not
//! the pool running. It goes, releasing its lane (queued tasks still run), when:
//! - the thread exits (the thread-local's destructor);
//! - the thread drops the pool's last handle;
//! - the thread registers a lane on another pool, and this pool has no handle left.
//!
//! A push runs inside a shared borrow of the table (no reference count on the hot path). It may
//! run user code (a cancelled task's captures drop, its waker wakes) that spawns again on this
//! thread: a shared borrow again, or, for a change of the table, a `try_borrow_mut` that finds it
//! in use and does without (a one-off lane for that task, or no pruning). A producer is dropped
//! only after the mutable borrow ends: its drop may free the pool, and run user code.

use std::{cell::RefCell, fmt, io, sync::Arc, time::Duration};

use crate::task::{JoinHandle, RunHandle, new_task};

/// `GkArc` under the path the pool's modules name. The loom models put the arc crate's source file here instead.
mod gk_arc {
    pub(crate) use adaptif_gatotkaca_arc::{GkArc, gk_arc, gk_arc_struct};
}
mod idle;
mod pool;
mod queue;
mod slots;
pub(crate) mod sync;

use self::{
    pool::{Config, Job, PoolHandle, Producer, Shared},
    queue::{MAX_RING, MIN_RING, RingQueue},
};

/// A worker thread's start or stop hook (see [`GkPoolBuilder::on_thread_start`]).
pub(crate) type Hook = Arc<dyn Fn() + Send + Sync>;

type GkProducer = Producer<GkTask, RingQueue<GkTask>>;
type Lanes = RefCell<Vec<GkProducer>>;

thread_local! {
    /// This thread's producer on each pool it spawns on (module docs).
    static LANES: Lanes = const { RefCell::new(Vec::new()) };
}

/// Take this thread's producers that `remove` selects out of the table, unless a push up the
/// stack uses it. The caller drops them after the borrow ends (module docs).
fn take_producers(lanes: &Lanes, remove: impl FnMut(&mut GkProducer) -> bool) -> Vec<GkProducer> {
    lanes.try_borrow_mut().map(|mut table| table.extract_if(.., remove).collect()).unwrap_or_default()
}

/// One closure on its way to a worker. Dropping it unrun cancels its [`JoinHandle`].
pub(crate) struct GkTask {
    task: Option<RunHandle>,
    /// From [`GkThreadPool::spawn_mandatory`]: run even when still queued at shutdown.
    mandatory: bool,
}

impl GkTask {
    /// Run the closure.
    #[inline]
    pub(crate) fn run(mut self) {
        if let Some(task) = self.task.take() {
            task.run();
        }
    }

    /// Whether the task came from [`GkThreadPool::spawn_mandatory`].
    #[inline]
    pub(crate) fn is_mandatory(&self) -> bool {
        self.mandatory
    }
}

impl Drop for GkTask {
    fn drop(&mut self) {
        // Dropped unrun (by the pool, at shutdown): the handle resolves as cancelled.
        if let Some(task) = self.task.take() {
            task.cancel();
        }
    }
}

impl fmt::Debug for GkTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GkTask").field("mandatory", &self.is_mandatory()).finish_non_exhaustive()
    }
}

impl Job for GkTask {
    #[inline]
    fn run(self) {
        GkTask::run(self);
    }

    #[inline]
    fn is_mandatory(&self) -> bool {
        GkTask::is_mandatory(self)
    }
}

/// A thread pool for blocking work, with worker threads that grow and shrink on demand.
///
/// - **Handles.** A pool is `Send + Sync`: share it by reference (scoped threads, an `Arc`), or
///   clone it (a clone is one more handle, a count increment). Each thread that spawns gets its own
///   queue lane on its first `spawn`, shared by every handle of the pool on that thread, and
///   released when the thread exits; its queued tasks still run.
/// - **Owner.** The handle [`build`](GkPoolBuilder::build) (or [`new`](Self::new)) returns is the
///   pool's owner, and only it can shut the pool down ([`is_my_pool`](Self::is_my_pool)). A clone
///   is not an owner. Ownership goes with the handle value: whoever can reach `&GkThreadPool` of
///   the owner can call `shutdown_timeout` on it, so give others a clone.
/// - **Elastic.** It starts `core_threads` workers and adds one whenever a worker picks up a task
///   while no other worker is idle, up to `max_threads`, so a task always finds a worker to wake.
///   Threads are started by pool threads, not by the spawning thread; only after the system
///   refused a thread does the next `spawn` try to start it. A worker idle for
///   `keep_alive` exits while more than `core_threads` workers exist and another one is idle.
/// - **Wakes** follow tokio's protocol: a spawn costs the caller a `SeqCst` fence and one load of
///   the pool's state (it writes nothing the other handles share) and, only when no worker is
///   looking for work and one sleeps, one `futex` wake.
/// - **Shutdown** begins when the owner is dropped (or with its
///   [`shutdown_timeout`](Self::shutdown_timeout)), for every handle: running tasks finish, queued
///   [`spawn_mandatory`](Self::spawn_mandatory) tasks run, the other queued tasks are cancelled
///   (their handles resolve to a cancelled [`JoinError`](crate::JoinError)), and so are tasks
///   spawned afterwards. Dropping a clone does not shut down a pool whose owner is alive. Once
///   the last handle is dropped, the pool is always shut down. A thread's lane is not a handle and
///   does not keep the pool running; it keeps the pool's memory until that thread exits or spawns
///   on a new pool.
pub struct GkThreadPool {
    handle: PoolHandle<GkTask, RingQueue<GkTask>>,
    /// Whether this handle owns the pool, so may shut it down. Set by `build`, clear on a clone.
    is_root: bool,
}

impl GkThreadPool {
    /// A fixed pool of `num_threads` threads (at least 1), started now. Use
    /// [`builder`](Self::builder) for a pool that grows and shrinks.
    ///
    /// # Panics
    /// If the threads cannot be started.
    pub fn new(num_threads: usize) -> Self {
        Self::builder().core_threads(num_threads).max_threads(num_threads).build().expect("failed to start the blocking pool threads")
    }

    /// Configure a pool.
    pub fn builder() -> GkPoolBuilder {
        GkPoolBuilder::default()
    }

    /// Whether this handle owns the pool: it is the one [`build`](GkPoolBuilder::build) returned,
    /// not a clone. Only the owner shuts the pool down, by being dropped or with
    /// [`shutdown_timeout`](Self::shutdown_timeout).
    #[must_use]
    pub fn is_my_pool(&self) -> bool {
        self.is_root
    }

    /// Whether the pool has begun shutting down, as every handle sees it: the owner was dropped, or
    /// its [`shutdown_timeout`](Self::shutdown_timeout) was called. Once `true`, it stays `true`.
    /// Threads may still be finishing their tasks while it is `true`.
    #[must_use]
    pub fn is_shutdown(&self) -> bool {
        self.handle.shared().is_shutdown()
    }

    /// Queue `func` for a worker thread. Awaiting the returned handle yields `func`'s output, or a
    /// [`JoinError`](crate::JoinError): a panic in `func` (caught), or cancellation (the pool shut
    /// down before the task ran, and the task was not mandatory).
    ///
    /// A running closure is not interrupted by cancellation or [`shutdown_timeout`](Self::shutdown_timeout).
    ///
    /// # Panics
    /// If the calling thread already has 2^30 tasks queued on this pool (its ring cannot grow).
    pub fn spawn<F, R>(&self, func: F) -> JoinHandle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        self.spawn_inner(func, false)
    }

    /// [`spawn`](Self::spawn) for work that must not be lost at shutdown (an `fsync`, a final
    /// write): if the pool shuts down while the task is still queued, it runs instead of being
    /// cancelled. A task spawned after the shutdown began is cancelled, unless a worker still
    /// on its way out takes it first.
    ///
    /// # Panics
    /// As [`spawn`](Self::spawn).
    pub fn spawn_mandatory<F, R>(&self, func: F) -> JoinHandle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        self.spawn_inner(func, true)
    }

    fn spawn_inner<F, R>(&self, func: F, mandatory: bool) -> JoinHandle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        let (task, handle) = new_task(func);
        self.schedule(GkTask { task: Some(task), mandatory });
        handle
    }

    /// Push `job` to this thread's lane on the pool, registered on the thread's first spawn.
    #[inline]
    fn schedule(&self, job: GkTask) {
        let mut job = Some(job);
        let _ = LANES.try_with(|lanes| {
            if !self.push_to_thread_lane(lanes, &mut job) {
                self.add_thread_lane(lanes);
                self.push_to_thread_lane(lanes, &mut job);
            }
        });
        // No lane: the thread's thread-locals are being destroyed, or a push up the stack uses
        // the table. A lane for this task alone.
        if let Some(job) = job {
            self.handle.producer().schedule(job);
        }
    }

    /// Push `job` (taking it) if this thread has a lane on the pool.
    #[inline]
    fn push_to_thread_lane(&self, lanes: &Lanes, job: &mut Option<GkTask>) -> bool {
        let table = lanes.borrow();
        let Some(producer) = table.iter().find(|p| p.is_for(&self.handle)) else { return false };
        if let Some(job) = job.take() {
            producer.schedule(job);
        }
        true
    }

    #[cold]
    #[inline(never)]
    fn add_thread_lane(&self, lanes: &Lanes) {
        // The lanes of pools without a handle: nothing spawns there again.
        let dead = take_producers(lanes, |p| !p.has_handle());
        if let Ok(mut table) = lanes.try_borrow_mut() {
            table.push(self.handle.producer());
        }
        drop(dead);
    }

    /// Counts of threads and queued tasks.
    pub fn stats(&self) -> GkPoolStats {
        let (state, queued) = self.handle.shared().snapshot();
        GkPoolStats { threads: state.live(), idle_threads: state.sleeping(), searching_threads: state.searching(), queued }
    }

    /// Shut the pool down (for every handle) and wait up to `timeout` for its threads to exit.
    /// Running tasks finish, queued mandatory tasks run, the others are cancelled. Returns whether
    /// all threads exited in time; always `false` when called from one of this pool's threads
    /// (which cannot wait for itself). A timeout too large to represent waits as long as it takes.
    ///
    /// Only the owner ([`is_my_pool`](Self::is_my_pool)) can do this. On any other handle the call
    /// does nothing and returns `false`: the pool keeps running.
    ///
    /// The timeout bounds the wait for the workers to finish their tasks. Once they have, the
    /// call also waits, without a limit, for the `on_thread_stop` hooks to return.
    pub fn shutdown_timeout(&self, timeout: Duration) -> bool {
        self.is_root && self.handle.shared().shutdown(Some(timeout))
    }
}

impl Clone for GkThreadPool {
    /// Another handle to the same pool, never its owner (even a clone of the owner). It spawns
    /// through the same lane on the same thread.
    fn clone(&self) -> Self {
        Self { handle: self.handle.clone(), is_root: false }
    }
}

impl Drop for GkThreadPool {
    fn drop(&mut self) {
        // The owner takes the pool with it, without waiting.
        if self.is_root {
            self.handle.shared().begin_shutdown();
        }
        // The last handle: this thread's lane goes now, with the pool's memory it keeps (other
        // threads' lanes go at their exit or next new lane). A stale count only delays it.
        if self.handle.is_last() {
            drop(LANES.try_with(|lanes| take_producers(lanes, |p| p.is_for(&self.handle))));
        }
    }
}

impl fmt::Debug for GkThreadPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GkThreadPool").field("stats", &self.stats()).finish()
    }
}

/// Counts of a [`GkThreadPool`], read without locks (each field is exact, together they are
/// a snapshot of a moving pool).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct GkPoolStats {
    /// Worker threads alive.
    pub threads: usize,
    /// Workers parked, waiting for a task.
    pub idle_threads: usize,
    /// Workers looking for a task.
    pub searching_threads: usize,
    /// Tasks queued, not yet started.
    pub queued: usize,
}

/// Configuration of a [`GkThreadPool`].
#[derive(Clone)]
pub struct GkPoolBuilder {
    core_threads: usize,
    max_threads: usize,
    keep_alive: Option<Duration>,
    spin: Duration,
    queue_capacity: usize,
    thread_name: String,
    stack_size: Option<usize>,
    on_thread_start: Option<Hook>,
    on_thread_stop: Option<Hook>,
}

impl fmt::Debug for GkPoolBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GkPoolBuilder")
            .field("core_threads", &self.core_threads)
            .field("max_threads", &self.max_threads)
            .field("keep_alive", &self.keep_alive)
            .field("spin", &self.spin)
            .field("queue_capacity", &self.queue_capacity)
            .field("thread_name", &self.thread_name)
            .field("stack_size", &self.stack_size)
            .finish_non_exhaustive()
    }
}

impl Default for GkPoolBuilder {
    fn default() -> Self {
        Self {
            core_threads: 1,
            max_threads: 512,
            keep_alive: Some(Duration::from_secs(10)),
            spin: Duration::ZERO,
            queue_capacity: 256,
            thread_name: "gk-blocking".into(),
            stack_size: None,
            on_thread_start: None,
            on_thread_stop: None,
        }
    }
}

impl GkPoolBuilder {
    /// Threads started at once and kept when idle (default 1; at least 1).
    #[must_use]
    pub fn core_threads(mut self, n: usize) -> Self {
        self.core_threads = n;
        self
    }

    /// Most threads (default 512, at most 32767). Blocking work needs more threads than cores:
    /// a thread waiting in `fsync` or DNS uses no CPU.
    #[must_use]
    pub fn max_threads(mut self, n: usize) -> Self {
        self.max_threads = n;
        self
    }

    /// How long a thread beyond `core_threads` stays idle before it exits (default 10 s).
    /// `None`, or a duration too large to represent (`Duration::MAX`): threads never exit. Zero:
    /// a thread exits as soon as it is idle (and another one is).
    #[must_use]
    pub fn keep_alive(mut self, keep_alive: Option<Duration>) -> Self {
        self.keep_alive = keep_alive;
        self
    }

    /// How long an idle thread keeps looking for work before it parks (default 0). A parked
    /// thread costs a `futex` wake (a few µs) to reach; spinning trades CPU for that latency, for
    /// short compute tasks. A duration too large to represent (`Duration::MAX`) spins until work
    /// or the shutdown comes.
    #[must_use]
    pub fn spin(mut self, spin: Duration) -> Self {
        self.spin = spin;
        self
    }

    /// Tasks each spawning thread's ring holds at first (default 256, rounded up to a power of two,
    /// 2..=65536). A full ring doubles; it keeps the size of its largest burst.
    #[must_use]
    pub fn queue_capacity(mut self, n: usize) -> Self {
        self.queue_capacity = n;
        self
    }

    /// Thread name prefix (default `gk-blocking`; threads are named `<prefix>-<n>`). A name with a
    /// NUL byte makes [`build`](Self::build) fail.
    #[must_use]
    pub fn thread_name(mut self, name: impl Into<String>) -> Self {
        self.thread_name = name.into();
        self
    }

    /// Stack size of the threads (default: the std default).
    #[must_use]
    pub fn stack_size(mut self, size: usize) -> Self {
        self.stack_size = Some(size);
        self
    }

    /// Run `f` on each worker thread when it starts, before it takes any task. A panic in `f` is
    /// caught (the panic hook reports it), and the thread goes on to serve tasks.
    #[must_use]
    pub fn on_thread_start<F>(mut self, f: F) -> Self
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.on_thread_start = Some(Arc::new(f));
        self
    }

    /// Run `f` on each worker thread when it exits (keep-alive or shutdown). A panic in `f` is
    /// caught (the panic hook reports it).
    #[must_use]
    pub fn on_thread_stop<F>(mut self, f: F) -> Self
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.on_thread_stop = Some(Arc::new(f));
        self
    }

    /// Start the pool (its `core_threads` threads).
    ///
    /// # Errors
    /// If a thread cannot be started, or the thread name contains a NUL byte.
    pub fn build(self) -> io::Result<GkThreadPool> {
        let max_threads = self.max_threads.clamp(1, idle::MAX_THREADS);
        let config = Config {
            core_threads: self.core_threads.clamp(1, max_threads),
            max_threads,
            keep_alive: self.keep_alive,
            spin: self.spin,
            thread_name: self.thread_name,
            stack_size: self.stack_size,
            on_start: self.on_thread_start,
            on_stop: self.on_thread_stop,
            #[cfg(test)]
            refused_starts: std::sync::atomic::AtomicUsize::new(0),
        };
        let capacity = self.queue_capacity.clamp(MIN_RING, MAX_RING).next_power_of_two();
        let handle = Shared::start(RingQueue::new(capacity), config)?;
        Ok(GkThreadPool { handle, is_root: true })
    }
}

#[cfg(test)]
#[path = "../../tests/unit/blocking.rs"]
mod tests;
