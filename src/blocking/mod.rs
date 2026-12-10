//! The blocking pool: [`GkThreadPool`], its [`GkPoolBuilder`], and the queue it runs on.
//!
//! [`GkThreadPool::spawn`] queues a closure for a worker thread and returns a
//! [`JoinHandle`], a future for its output. Each thread that spawns pushes to its own lane in the
//! queue, so several threads can spawn without sharing a write path.
//!
//! Lanes belong to threads, not to handles: a handle is `Sync` and may move, and two threads must
//! never push to one lane. A thread's first `spawn` on a pool registers a [`Producer`] (a lane
//! and a reference to the pool) in the thread-local [`LANES`]; every handle of that pool on the
//! thread then uses it. A producer is not an owner of the pool: it keeps the pool's memory, not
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

mod gk_arc;
mod idle;
#[cfg(all(test, loom))]
mod loom_tests;
mod pool;
mod queue;
mod slots;
pub(crate) mod sync;

pub use self::gk_arc::{GkArc, GkCount, Intrusive};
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
///   clone it (a clone is one more owner, a count increment). Each thread that spawns gets its own
///   queue lane on its first `spawn`, shared by every handle of the pool on that thread, and
///   released when the thread exits; its queued tasks still run.
/// - **Elastic.** It starts `core_threads` workers and adds one whenever a worker picks up a task
///   while no other worker is idle, up to `max_threads`, so a task always finds a worker to wake.
///   Threads are started by pool threads, not by the spawning thread; only after the system
///   refused a thread does the next `spawn` try to start it. A worker idle for
///   `keep_alive` exits while more than `core_threads` workers exist and another one is idle.
/// - **Wakes** follow tokio's protocol: a spawn costs the caller a `SeqCst` fence and one load of
///   the pool's state (it writes nothing the other handles share) and, only when no worker is
///   looking for work and one sleeps, one `futex` wake.
/// - **Shutdown** begins when the last handle is dropped (or with
///   [`shutdown_timeout`](Self::shutdown_timeout)): running tasks finish, queued
///   [`spawn_mandatory`](Self::spawn_mandatory) tasks run, the other queued tasks are cancelled
///   (their handles resolve to a cancelled [`JoinError`](crate::JoinError)), and so are tasks
///   spawned afterwards. A thread's lane does not keep the pool running; it keeps the pool's
///   memory until that thread exits or spawns on a new pool.
pub struct GkThreadPool {
    handle: PoolHandle<GkTask, RingQueue<GkTask>>,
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
        let dead = take_producers(lanes, |p| !p.has_owner());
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

    /// Shut the pool down (for every clone) and wait up to `timeout` for its threads to exit.
    /// Running tasks finish, queued mandatory tasks run, the others are cancelled. Returns whether
    /// all threads exited in time; always `false` when called from one of this pool's threads
    /// (which cannot wait for itself). A timeout too large to represent waits as long as it takes.
    ///
    /// The timeout bounds the wait for the workers to finish their tasks. Once they have, the
    /// call also waits, without a limit, for the `on_thread_stop` hooks to return.
    pub fn shutdown_timeout(&self, timeout: Duration) -> bool {
        self.handle.shared().shutdown(Some(timeout))
    }
}

impl Clone for GkThreadPool {
    /// Another handle to the same pool. It spawns through the same lane on the same thread.
    fn clone(&self) -> Self {
        Self { handle: self.handle.clone() }
    }
}

impl Drop for GkThreadPool {
    fn drop(&mut self) {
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
            #[cfg(all(test, not(loom)))]
            refused_starts: std::sync::atomic::AtomicUsize::new(0),
        };
        let capacity = self.queue_capacity.clamp(MIN_RING, MAX_RING).next_power_of_two();
        let handle = Shared::start(RingQueue::new(capacity), config)?;
        Ok(GkThreadPool { handle })
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use std::time::Duration;

    use super::{GkTask, GkThreadPool, LANES};
    use crate::task::new_task;

    fn lanes(pool: &GkThreadPool) -> usize {
        pool.handle.shared().queue().lanes()
    }

    fn this_threads_lanes() -> usize {
        LANES.with(|l| l.borrow().len())
    }

    /// Every handle of a pool spawns through the thread's one lane.
    #[test]
    fn handles_on_a_thread_share_its_lane() {
        let pool = GkThreadPool::new(1);
        let other = pool.clone();
        futures::executor::block_on(pool.spawn(|| ())).unwrap();
        futures::executor::block_on(other.spawn(|| ())).unwrap();
        assert_eq!((lanes(&pool), this_threads_lanes()), (1, 1));
    }

    /// A thread that exits releases its lane, and the next thread reuses it.
    #[test]
    fn exited_threads_give_their_lanes_back() {
        let pool = GkThreadPool::new(1);
        for _ in 0..20 {
            // `join`, not a scope: a scope may end before the thread's thread-locals are destroyed.
            let pool = pool.clone();
            std::thread::spawn(move || futures::executor::block_on(pool.spawn(|| ())).unwrap()).join().unwrap();
        }
        assert_eq!(lanes(&pool), 1);
    }

    /// Dropping the last handle takes this thread's lane on the pool with it.
    #[test]
    fn last_handle_drop_releases_this_threads_lane() {
        let pool = GkThreadPool::new(1);
        let other = pool.clone();
        futures::executor::block_on(pool.spawn(|| ())).unwrap();
        drop(pool);
        assert_eq!(this_threads_lanes(), 1, "a handle is left");
        drop(other);
        assert_eq!(this_threads_lanes(), 0);
    }

    /// A lane whose pool lost its last handle on another thread goes when this thread registers
    /// a lane on another pool.
    #[test]
    fn dead_lanes_go_with_the_next_new_lane() {
        let first = GkThreadPool::new(1);
        futures::executor::block_on(first.spawn(|| ())).unwrap();
        std::thread::spawn(move || drop(first)).join().unwrap();
        assert_eq!(this_threads_lanes(), 1);
        let second = GkThreadPool::new(1);
        futures::executor::block_on(second.spawn(|| ())).unwrap();
        assert_eq!(this_threads_lanes(), 1);
        assert!(LANES.with(|l| l.borrow()[0].is_for(&second.handle)));
    }

    /// A task cancelled by its own spawn (the pool shut down) drops a capture that spawns again
    /// on this thread while the push holds the lane table: on the same pool (its lane, borrowed
    /// again), and on a pool without a lane here (a one-off lane, the table being in use). No
    /// double borrow; the first is cancelled, the second runs.
    #[test]
    fn spawn_from_a_cancelled_tasks_drop() {
        struct SpawnOnDrop {
            same: GkThreadPool,
            other: GkThreadPool,
            handles: std::sync::mpsc::Sender<crate::JoinHandle<u32>>,
        }
        impl Drop for SpawnOnDrop {
            fn drop(&mut self) {
                self.handles.send(self.same.spawn(|| 1)).unwrap();
                self.handles.send(self.other.spawn(|| 2)).unwrap();
            }
        }
        let pool = GkThreadPool::new(1);
        let other = GkThreadPool::new(1);
        assert!(pool.shutdown_timeout(Duration::from_secs(5)));
        let (handles, rx) = std::sync::mpsc::channel();
        let guard = SpawnOnDrop { same: pool.clone(), other: other.clone(), handles };
        let outer = pool.spawn(move || drop(guard));
        assert!(futures::executor::block_on(outer).unwrap_err().is_cancelled());
        assert!(futures::executor::block_on(rx.recv().unwrap()).unwrap_err().is_cancelled());
        assert_eq!(futures::executor::block_on(rx.recv().unwrap()).unwrap(), 2);
        assert_eq!(this_threads_lanes(), 1, "no lane on `other` from inside the push");
    }

    #[test]
    fn spawn_returns_the_output() {
        let pool = GkThreadPool::new(2);
        assert_eq!(futures::executor::block_on(pool.spawn(|| 2 + 2)).unwrap(), 4);
    }

    /// A panic does not take its worker: the next task still runs.
    #[test]
    fn panic_is_a_join_error_and_the_pool_survives() {
        let pool = GkThreadPool::new(1);
        let err = futures::executor::block_on(pool.spawn(|| -> u32 { panic!("boom") })).unwrap_err();
        assert!(err.is_panic());
        assert_eq!(futures::executor::block_on(pool.spawn(|| 5)).unwrap(), 5);
    }

    /// A task dropped unrun (what the pool does with it at shutdown) resolves cancelled.
    #[test]
    fn dropped_task_is_cancelled() {
        let (task, handle) = new_task(|| 1);
        drop(GkTask { task: Some(task), mandatory: false });
        assert!(futures::executor::block_on(handle).unwrap_err().is_cancelled());
    }

    /// The system refuses the spare worker's thread while the only worker takes a task that
    /// blocks. The next spawn sees the pool without a spare worker and starts it, so its task
    /// does not wait behind the blocked one.
    #[test]
    fn refused_thread_start_is_retried_by_the_next_spawn() {
        use std::sync::mpsc;

        let pool = GkThreadPool::builder().core_threads(1).max_threads(2).keep_alive(None).build().unwrap();
        pool.handle.shared().refuse_thread_starts(1);
        let (release, gate) = mpsc::channel::<()>();
        let (started_tx, started_rx) = mpsc::channel::<()>();
        let held = pool.spawn(move || {
            started_tx.send(()).unwrap();
            gate.recv().is_ok()
        });
        // The worker tried to start the spare one before it ran the task.
        started_rx.recv().unwrap();
        assert_eq!(pool.stats().threads, 1);

        let (ran_tx, ran_rx) = mpsc::channel::<()>();
        let second = pool.spawn(move || ran_tx.send(()).unwrap());
        ran_rx.recv_timeout(Duration::from_secs(5)).expect("the second task waits behind the blocked one");
        assert_eq!(pool.stats().threads, 2);

        release.send(()).unwrap();
        assert!(futures::executor::block_on(held).unwrap());
        futures::executor::block_on(second).unwrap();
    }

    /// Several handles spawn in bursts on a pool that grows and, in the pauses, shrinks on a
    /// short keep-alive, then the pool shuts down; many rounds. Every task's output arrives, and
    /// every thread leaves. (Under miri: fewer and smaller rounds, with its scheduling and weak
    /// memory; run it there with several seeds.)
    #[test]
    fn elastic_pool_stress() {
        let (rounds, bursts, tasks) = if cfg!(miri) { (2, 3, 5u64) } else { (40, 40, 20u64) };
        for round in 0..rounds {
            let pool = GkThreadPool::builder().core_threads(1).max_threads(4).keep_alive(Some(Duration::from_millis(1))).build().unwrap();
            let producers: Vec<_> = (0..3)
                .map(|_| {
                    let pool = pool.clone();
                    std::thread::spawn(move || {
                        let mut sum = 0;
                        for burst in 0..bursts {
                            let handles: Vec<_> = (0..tasks)
                                .map(|i| {
                                    pool.spawn(move || {
                                        if i % 7 == 0 {
                                            std::thread::sleep(Duration::from_micros(200));
                                        }
                                        i
                                    })
                                })
                                .collect();
                            sum += handles.into_iter().map(|h| futures::executor::block_on(h).unwrap()).sum::<u64>();
                            // Idle for longer than the keep-alive now and then, so threads leave.
                            if burst % 10 == 0 {
                                std::thread::sleep(Duration::from_millis(3));
                            }
                        }
                        sum
                    })
                })
                .collect();
            for p in producers {
                assert_eq!(p.join().unwrap(), bursts * (0..tasks).sum::<u64>(), "round {round}");
            }
            assert!(pool.shutdown_timeout(Duration::from_secs(if cfg!(miri) { 600 } else { 10 })), "round {round}");
            assert_eq!(pool.stats().threads, 0, "round {round}");
        }
    }

    #[test]
    fn every_task_runs() {
        let pool = GkThreadPool::builder().core_threads(2).max_threads(4).build().unwrap();
        let handles: Vec<_> = (0..1_000u32).map(|i| pool.spawn(move || i * 2)).collect();
        let sum: u32 = handles.into_iter().map(|h| futures::executor::block_on(h).unwrap()).sum();
        assert_eq!(sum, (0..1_000u32).map(|i| i * 2).sum::<u32>());
    }

    #[test]
    fn spawned_tasks_overlap() {
        let pool = GkThreadPool::new(6);
        let begin = std::time::Instant::now();
        let handles: Vec<_> = (0..6).map(|_| pool.spawn(|| std::thread::sleep(Duration::from_millis(200)))).collect();
        for h in handles {
            futures::executor::block_on(h).unwrap();
        }
        // Six sleeps of 200 ms on six workers take about one sleep, not six.
        assert!(begin.elapsed() < Duration::from_millis(1000));
    }
}
