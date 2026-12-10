//! loom models of the blocking pool's lock-free parts: the ring's two-step steal, the fence
//! handshake between a producer and a worker leaving the searching count, and the wake protocol
//! (no lost wake-up, no job stranded at shutdown).
//!
//! RUSTFLAGS="--cfg loom" LOOM_MAX_PREEMPTIONS=2 CARGO_TARGET_DIR=target/loom \
//!     cargo test --release --test loom

use std::{
    future::Future,
    sync::atomic::Ordering::{self, Acquire, Relaxed, Release, SeqCst},
};

use super::{
    gk_arc::{GkArc, gk_arc, gk_arc_struct},
    idle::SHUTDOWN,
    pool::{Config, Job, PoolHandle, Shared},
    queue::{JobQueue, Pop, RingQueue},
    sync::{Arc, AtomicU64, AtomicUsize, Parker, Unparker, UnsafeCell, fence, thread},
};

struct TestJob {
    ran: Arc<AtomicUsize>,
    canceled: Arc<AtomicUsize>,
    notify: Option<Unparker>,
    mandatory: bool,
    finished: bool,
}

impl TestJob {
    fn new(ran: &Arc<AtomicUsize>, canceled: &Arc<AtomicUsize>, notify: &Parker, mandatory: bool) -> Self {
        Self { ran: ran.clone(), canceled: canceled.clone(), notify: Some(notify.unparker()), mandatory, finished: false }
    }
}

impl Job for TestJob {
    fn run(mut self) {
        self.ran.fetch_add(1, SeqCst);
        self.finished = true;
        if let Some(t) = self.notify.take() {
            t.unpark();
        }
    }

    fn is_mandatory(&self) -> bool {
        self.mandatory
    }
}

impl Drop for TestJob {
    fn drop(&mut self) {
        if !self.finished {
            self.canceled.fetch_add(1, SeqCst);
            if let Some(t) = self.notify.take() {
                t.unpark();
            }
        }
    }
}

/// A fixed pool of `threads` workers on rings of 2 jobs, no keep-alive, no spin.
fn pool(threads: usize) -> PoolHandle<TestJob, RingQueue<TestJob>> {
    elastic_pool(threads, threads)
}

/// A pool of `core` workers that grows to `max`, on rings of 2 jobs, no keep-alive, no spin.
fn elastic_pool<J: Job>(core: usize, max: usize) -> PoolHandle<J, RingQueue<J>> {
    pool_with(core, max, None)
}

/// A pool of one core worker and one more, both started idle, with a zero keep-alive: loom has
/// no clock, so each worker asks to leave once, as it parks (and may, if the other one sleeps).
fn keep_alive_pool() -> PoolHandle<TestJob, RingQueue<TestJob>> {
    let handle = pool_with(1, 2, Some(std::time::Duration::ZERO));
    handle.model_start_worker();
    handle
}

fn pool_with<J: Job>(core: usize, max: usize, keep_alive: Option<std::time::Duration>) -> PoolHandle<J, RingQueue<J>> {
    let config = Config {
        core_threads: core,
        max_threads: max,
        keep_alive,
        spin: std::time::Duration::ZERO,
        thread_name: "loom-blocking".into(),
        stack_size: None,
        on_start: None,
        on_stop: None,
        refused_starts: Default::default(),
    };
    Shared::start(RingQueue::new(2), config).unwrap()
}

/// After a `shutdown` that returned `true`: no worker is counted in any way, and nothing is
/// queued. A count taken or given back once too often shows here.
fn assert_all_left<J: Job>(handle: &PoolHandle<J, RingQueue<J>>) {
    let (state, queued) = handle.shared().snapshot();
    assert_eq!((state.0, queued), (SHUTDOWN, 0), "{state:?}");
}

fn model(f: impl Fn() + Sync + Send + 'static) {
    let mut builder = loom::model::Builder::new();
    if builder.preemption_bound.is_none() {
        builder.preemption_bound = Some(2);
    }
    builder.check(f);
}

/// Take every job left, once no steal or growth can be in flight (all other threads joined).
fn drain_after_join(q: &RingQueue<usize>) -> Vec<usize> {
    let mut rest = Vec::new();
    loop {
        match q.pop(0).map(|mut b| b.next().unwrap()) {
            Pop::Taken(j) => rest.push(j),
            Pop::Busy => panic!("a lane is busy with no other thread left"),
            Pop::Empty => return rest,
        }
    }
}

/// Two stealers race the producer, whose third push grows the ring (2 slots): every job is
/// taken exactly once, and a stealer sees a lane's jobs in order. A stealer takes jobs until it
/// finds none, or another thread busy (claim or growth in flight) and stops: no retry loop, so
/// loom explores the races, not schedules of spinning threads.
#[test]
fn ring_steal_once() {
    model(|| {
        let q = Arc::new(RingQueue::<usize>::new(2));
        let lane = q.register();
        let stealers: Vec<_> = (0..2)
            .map(|_| {
                let q = q.clone();
                thread::spawn(move || {
                    let mut got = Vec::new();
                    while let Pop::Taken(j) = q.pop(0).map(|mut b| b.next().unwrap()) {
                        got.push(j);
                    }
                    assert!(got.windows(2).all(|w| w[0] < w[1]), "{got:?}");
                    got
                })
            })
            .collect();
        for j in 0..3 {
            unsafe { q.push(&lane, j) };
        }
        let mut all: Vec<usize> = stealers.into_iter().flat_map(|s| s.join().unwrap()).collect();
        all.extend(drain_after_join(&q));
        all.sort_unstable();
        assert_eq!(all, [0, 1, 2]);
    });
}

/// The producer grows a full ring (2 slots, a third push) while a stealer makes one attempt: no
/// job is lost, duplicated or read from a freed slot array, and the lane stays FIFO.
#[test]
fn ring_grow_races_steal() {
    model(|| {
        let q = Arc::new(RingQueue::<usize>::new(2));
        let lane = q.register();
        unsafe { q.push(&lane, 0) };
        unsafe { q.push(&lane, 1) };
        let stealer = {
            let q = q.clone();
            thread::spawn(move || match q.pop(0).map(|mut b| b.next().unwrap()) {
                Pop::Taken(j) => Some(j),
                // The producer is growing the ring.
                Pop::Busy => None,
                Pop::Empty => panic!("two jobs were queued before the stealer started"),
            })
        };
        // Full unless the stealer already took one: this push may grow the ring.
        unsafe { q.push(&lane, 2) };
        let mut all: Vec<usize> = stealer.join().unwrap().into_iter().collect();
        all.extend(drain_after_join(&q));
        assert_eq!(all, [0, 1, 2], "each job once, in the lane's order");
    });
}

/// The pool's handshake reduced to its core (`Shared::state_after_publish` against
/// `Shared::has_work_after_fence`): the last searcher leaves the searching count with a `SeqCst`
/// read-modify-write and fences, a producer publishes a job, fences and loads the count relaxed.
/// Either the producer sees nobody searching (and wakes a worker) or the worker sees the job.
fn handshake(producer_fence: Ordering, worker_fence: Ordering) {
    model(move || {
        let searching = Arc::new(AtomicU64::new(1));
        let job = Arc::new(AtomicUsize::new(0));
        let producer = {
            let (searching, job) = (searching.clone(), job.clone());
            thread::spawn(move || {
                job.store(1, Release);
                fence(producer_fence);
                searching.load(Relaxed) == 0
            })
        };
        searching.fetch_sub(1, SeqCst);
        fence(worker_fence);
        let worker_saw_job = job.load(Acquire) == 1;
        let producer_wakes = producer.join().unwrap();
        assert!(producer_wakes || worker_saw_job, "job left to a searcher that is gone");
    });
}

#[test]
fn fence_handshake() {
    handshake(SeqCst, SeqCst);
}

/// The model catches a weaker producer fence (the job can be stranded).
#[test]
#[should_panic(expected = "job left to a searcher that is gone")]
fn fence_handshake_fails_with_acquire_producer_fence() {
    handshake(Acquire, SeqCst);
}

/// The model catches a worker that relies on its `SeqCst` read-modify-write alone.
#[test]
#[should_panic(expected = "job left to a searcher that is gone")]
fn fence_handshake_fails_with_acquire_worker_fence() {
    handshake(SeqCst, Acquire);
}

/// A job pushed while the only worker is starting, searching or parking gets run.
#[test]
fn no_lost_wakeup() {
    model(|| {
        let (ran, canceled) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let done = Parker::new();
        let handle = pool(1);
        let lane = handle.producer();
        lane.schedule(TestJob::new(&ran, &canceled, &done, false));
        while ran.load(SeqCst) == 0 {
            done.park(None);
        }
        assert!(handle.shared().shutdown(None));
        assert_all_left(&handle);
        assert_eq!((ran.load(SeqCst), canceled.load(SeqCst)), (1, 0));
    });
}

/// Two jobs, two workers: both run (the last searcher hands over to the next worker).
#[test]
fn two_workers_two_jobs() {
    model(|| {
        let (ran, canceled) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let done = Parker::new();
        let handle = pool(2);
        let lane = handle.producer();
        lane.schedule(TestJob::new(&ran, &canceled, &done, false));
        lane.schedule(TestJob::new(&ran, &canceled, &done, false));
        while ran.load(SeqCst) < 2 {
            done.park(None);
        }
        assert!(handle.shared().shutdown(None));
        assert_all_left(&handle);
        assert_eq!(canceled.load(SeqCst), 0);
    });
}

/// The only worker takes a job while nobody sleeps, so it starts a second worker (a slot claimed,
/// its handle stored by the spawner) while the shutdown begins: both jobs run, and `shutdown`
/// joins every thread, the one being started included (loom fails a model that leaves a thread
/// running).
#[test]
fn growth_races_shutdown() {
    model(|| {
        let (ran, canceled) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let done = Parker::new();
        let handle = elastic_pool(1, 2);
        let lane = handle.producer();
        lane.schedule(TestJob::new(&ran, &canceled, &done, true));
        lane.schedule(TestJob::new(&ran, &canceled, &done, true));
        assert!(handle.shared().shutdown(None));
        assert_all_left(&handle);
        // Mandatory jobs queued before the shutdown run.
        assert_eq!((ran.load(SeqCst), canceled.load(SeqCst)), (2, 0));
    });
}

/// A job that first waits for another job's flag (if `after`), then sets its own (if `set`).
struct ChainJob {
    after: Option<(Arc<AtomicUsize>, Parker)>,
    set: Option<(Arc<AtomicUsize>, Unparker)>,
    ran: Arc<AtomicUsize>,
    done: Unparker,
}

impl Job for ChainJob {
    fn run(self) {
        if let Some((flag, parker)) = &self.after {
            while flag.load(SeqCst) == 0 {
                parker.park(None);
            }
        }
        if let Some((flag, waiter)) = &self.set {
            flag.store(1, SeqCst);
            waiter.unpark();
        }
        self.ran.fetch_add(1, SeqCst);
        self.done.unpark();
    }

    fn is_mandatory(&self) -> bool {
        false
    }
}

/// A worker that ran a job and does not become a searcher (the other worker searches) parks
/// while that searcher takes a job that blocks: the job queued behind it must still wake the
/// parking worker. Here the first job waits for the second, so a stranded job is a loom deadlock.
#[test]
fn parking_non_searcher_sees_the_job_left_behind() {
    model(|| {
        let ran = Arc::new(AtomicUsize::new(0));
        let done = Parker::new();
        let handle = elastic_pool::<ChainJob>(2, 2);
        let lane = handle.producer();
        // One worker runs this and is no longer a searcher.
        lane.schedule(ChainJob { after: None, set: None, ran: ran.clone(), done: done.unparker() });
        while ran.load(SeqCst) < 1 {
            done.park(None);
        }
        let flag = Arc::new(AtomicUsize::new(0));
        let blocked = Parker::new();
        let wake_blocked = blocked.unparker();
        lane.schedule(ChainJob { after: Some((flag.clone(), blocked)), set: None, ran: ran.clone(), done: done.unparker() });
        lane.schedule(ChainJob { after: None, set: Some((flag, wake_blocked)), ran: ran.clone(), done: done.unparker() });
        while ran.load(SeqCst) < 3 {
            done.park(None);
        }
        assert!(handle.shared().shutdown(None));
        assert_all_left(&handle);
    });
}

/// A worker that left the live count on keep-alive just as the shutdown began, and was claimed by
/// the sweep, takes its live count back after the last worker left (and woke the thread in
/// `shutdown`), then leaves again: `shutdown` must still be woken (a lost wake-up is a loom
/// deadlock).
#[test]
fn shutdown_waits_for_a_late_leaver() {
    model(|| {
        let handle = pool(1);
        let late = {
            let handle = handle.clone();
            thread::spawn(move || handle.shared().model_late_leaver())
        };
        assert!(handle.shared().shutdown(None));
        late.join().unwrap();
        assert_all_left(&handle);
    });
}

/// A push races a worker leaving on keep-alive: the waker may claim the leaver (which takes its
/// live count back), or wake the other worker, which then starts a new one and may have to wait
/// for the leaver's slot (or give up, if the leaver came back). The job runs, and the counts
/// still add up at the shutdown (a wrong count is a loom deadlock there).
#[test]
fn keep_alive_leave_races_push() {
    model(|| {
        let (ran, canceled) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let done = Parker::new();
        let handle = keep_alive_pool();
        let lane = handle.producer();
        lane.schedule(TestJob::new(&ran, &canceled, &done, false));
        while ran.load(SeqCst) == 0 {
            done.park(None);
        }
        assert!(handle.shared().shutdown(None));
        assert_all_left(&handle);
        assert_eq!((ran.load(SeqCst), canceled.load(SeqCst)), (1, 0));
    });
}

/// The shutdown races a worker leaving on keep-alive: the sweep may claim the leaver after it
/// left the live count, so it comes back and leaves again, perhaps as the last one. `shutdown`
/// returns, with every thread joined (loom fails a model that leaves a thread running).
#[test]
fn keep_alive_leave_races_shutdown() {
    model(|| {
        let handle = keep_alive_pool();
        assert!(handle.shared().shutdown(None));
        assert_all_left(&handle);
    });
}

/// A push racing the shutdown: the job runs (pushed before, mandatory) or is canceled (pushed
/// after), and is never left in the queue.
#[test]
fn shutdown_races_push() {
    model(|| {
        let (ran, canceled) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let handle = pool(1);
        let producer = {
            let (handle, ran, canceled) = (handle.clone(), ran.clone(), canceled.clone());
            thread::spawn(move || {
                // Nobody waits on this one: the outcome is checked after the shutdown.
                let unused = Parker::new();
                handle.producer().schedule(TestJob::new(&ran, &canceled, &unused, true));
            })
        };
        assert!(handle.shared().shutdown(None));
        producer.join().unwrap();
        assert_all_left(&handle);
        // `handle` is alive: a job left queued would not have been dropped yet.
        assert_eq!(ran.load(SeqCst) + canceled.load(SeqCst), 1);
    });
}

/// A mandatory job queued before the shutdown runs, even when its handle pushes again while the
/// shutdown begins; the later job runs or is cancelled, and is never left in the queue.
#[test]
fn shutdown_keeps_earlier_mandatory_job() {
    model(|| {
        let (ran_m, canceled_m) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let (ran_l, canceled_l) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        // Nobody waits on these: the outcome is checked after the shutdown.
        let unused = Parker::new();
        let handle = pool(1);
        let lane = handle.producer();
        lane.schedule(TestJob::new(&ran_m, &canceled_m, &unused, true));
        let shutter = {
            let handle = handle.clone();
            thread::spawn(move || assert!(handle.shared().shutdown(None)))
        };
        lane.schedule(TestJob::new(&ran_l, &canceled_l, &unused, false));
        shutter.join().unwrap();
        assert_all_left(&handle);
        assert_eq!((ran_m.load(SeqCst), canceled_m.load(SeqCst)), (1, 0));
        assert_eq!(ran_l.load(SeqCst) + canceled_l.load(SeqCst), 1);
    });
}

/// A task's run races its handle's wait (`block_on`, which registers a waker and parks): the
/// output arrives, and the waiter is woken (a lost wake-up is a loom deadlock).
#[test]
fn task_run_races_join() {
    model(|| {
        let (task, handle) = crate::task::new_task(|| 7usize);
        let runner = thread::spawn(move || task.run());
        let joiner = thread::spawn(move || loom::future::block_on(handle).unwrap());
        runner.join().unwrap();
        assert_eq!(joiner.join().unwrap(), 7);
    });
}

/// A task's cancellation races its handle's wait: the handle resolves cancelled.
#[test]
fn task_cancel_races_join() {
    model(|| {
        let (task, handle) = crate::task::new_task(|| 7usize);
        let canceller = thread::spawn(move || task.cancel());
        let joiner = thread::spawn(move || loom::future::block_on(handle).unwrap_err().is_cancelled());
        canceller.join().unwrap();
        assert!(joiner.join().unwrap());
    });
}

/// The handle replaces its waker (polled once with a no-op waker, then waited on with another)
/// while the task runs: the second waker is not lost.
#[test]
fn task_waker_swap_races_run() {
    model(|| {
        let (task, mut handle) = crate::task::new_task(|| 7usize);
        let runner = thread::spawn(move || task.run());
        let joiner = thread::spawn(move || {
            let noop = futures::task::noop_waker();
            let first = std::pin::Pin::new(&mut handle).poll(&mut std::task::Context::from_waker(&noop));
            match first {
                std::task::Poll::Ready(out) => out.unwrap(),
                std::task::Poll::Pending => loom::future::block_on(handle).unwrap(),
            }
        });
        runner.join().unwrap();
        assert_eq!(joiner.join().unwrap(), 7);
    });
}

gk_arc_struct! {
    struct Cells {
        first: UnsafeCell<usize>,
        second: UnsafeCell<usize>,
        drops: Arc<AtomicUsize>,
    }
}

// SAFETY: in the models each cell has one writing thread, and is read only after the `GkArc`
// count has ordered that write before the read. loom fails the model if that is not so.
unsafe impl Sync for Cells {}

impl Drop for Cells {
    fn drop(&mut self) {
        // SAFETY: loom's pointers are valid inside `with`; `&mut self` excludes other access.
        let sum = self.first.with(|p| unsafe { *p }) + self.second.with(|p| unsafe { *p });
        assert_eq!(sum, 3);
        self.drops.fetch_add(1, SeqCst);
    }
}

/// The last owner sees the other owner's write before it drops the value, which it does once.
#[test]
fn gk_arc_drop_races_drop() {
    model(|| {
        let drops = Arc::new(AtomicUsize::new(0));
        let a = gk_arc!(Cells { first: UnsafeCell::new(0), second: UnsafeCell::new(0), drops: drops.clone() });
        let b = a.clone();
        // SAFETY (both writes): this thread is the only one that touches its cell while shared.
        let t1 = thread::spawn(move || a.first.with_mut(|p| unsafe { *p = 1 }));
        let t2 = thread::spawn(move || b.second.with_mut(|p| unsafe { *p = 2 }));
        t1.join().unwrap();
        t2.join().unwrap();
        assert_eq!(drops.load(SeqCst), 1);
    });
}

/// An owner that finds itself unique sees the departed owner's write.
#[test]
fn gk_arc_get_mut_races_drop() {
    model(|| {
        let drops = Arc::new(AtomicUsize::new(0));
        let a = gk_arc!(Cells { first: UnsafeCell::new(0), second: UnsafeCell::new(2), drops: drops.clone() });
        let mut b = a.clone();
        // SAFETY: only this thread touches `first` while the value is shared.
        let t1 = thread::spawn(move || a.first.with_mut(|p| unsafe { *p = 1 }));
        let t2 = thread::spawn(move || {
            if let Some(cells) = GkArc::get_mut(&mut b) {
                // SAFETY: loom's pointer is valid inside `with`, and `cells` is unique.
                assert_eq!(cells.first.with(|p| unsafe { *p }), 1);
            }
        });
        t1.join().unwrap();
        t2.join().unwrap();
        assert_eq!(drops.load(SeqCst), 1);
    });
}

/// Of two owners calling `into_inner`, exactly one gets the value.
#[test]
fn gk_arc_into_inner_races_into_inner() {
    model(|| {
        let drops = Arc::new(AtomicUsize::new(0));
        let a = gk_arc!(Cells { first: UnsafeCell::new(1), second: UnsafeCell::new(2), drops: drops.clone() });
        let b = a.clone();
        let t1 = thread::spawn(move || GkArc::into_inner(a).is_some());
        let t2 = thread::spawn(move || GkArc::into_inner(b).is_some());
        let got = [t1.join().unwrap(), t2.join().unwrap()];
        assert!(got[0] != got[1], "{got:?}");
        assert_eq!(drops.load(SeqCst), 1);
    });
}
