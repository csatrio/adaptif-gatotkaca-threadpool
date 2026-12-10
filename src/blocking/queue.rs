//! Job queue of the blocking pool. Lock-free: no mutex on any path.
//!
//! [`JobQueue`] is what the pool needs from a queue: producers (pool handles) each push to
//! their own lane, any worker takes one job from any lane. [`RingQueue`] implements it with one
//! ring per producer, adapted from tokio's work-stealing run queue
//! (`tokio/src/runtime/scheduler/multi_thread/queue.rs`, MIT, Copyright (c) Tokio Contributors):
//!
//! - The producer owns the ring and only pushes: a slot write and a `Release` store of `tail`, no
//!   read-modify-write.
//! - Workers steal **one** job with tokio's two-step claim: a CAS moves the real head past the job
//!   while the steal head stays behind it, the job is read, then the steal head catches up. While
//!   they differ the producer cannot reuse the slot, and other workers see [`Pop::Busy`]. (Taking
//!   a batch, as tokio does, would leave jobs stuck behind a worker that blocks in `fsync`.)
//! - A full ring grows: the producer *freezes* it (it waits until no steal is in flight, then sets
//!   the steal head one past the real head, which stealers already read as [`Pop::Busy`]), moves
//!   the jobs to a slot array twice the size, frees the old one and unfreezes. A stealer reads the
//!   slot array only after its claim, and no claim can be made while the ring is frozen or begin
//!   before the producer's unfreeze is visible, so nobody holds the old array when it is freed. A
//!   ring never shrinks: it keeps the size of its largest burst. A lane is strictly FIFO.
//! - The lane table grows in chunks (the `k`-th holds `FIRST_CHUNK << k` lanes), allocated on
//!   demand and never freed while the queue lives: each producer gets its own ring, and a lane
//!   released by its producer is reused by the next one that registers. Workers scan the table
//!   without memory reclamation.

use std::{
    mem::MaybeUninit,
    ptr,
    sync::atomic::Ordering::{AcqRel, Acquire, Relaxed, Release},
};

use crossbeam_utils::CachePadded;

use super::sync::{AtomicBool, AtomicPtr, AtomicU32, AtomicU64, AtomicUsize, Backoff, UnsafeCell};

/// Result of taking work.
pub(crate) enum Pop<B> {
    Taken(B),
    /// Nothing queued.
    Empty,
    /// Another worker is in the middle of taking a job from a lane, or its producer is growing
    /// it: look again soon, do not park.
    Busy,
}

#[cfg(test)]
impl<B> Pop<B> {
    pub(crate) fn map<C>(self, f: impl FnOnce(B) -> C) -> Pop<C> {
        match self {
            Pop::Taken(b) => Pop::Taken(f(b)),
            Pop::Empty => Pop::Empty,
            Pop::Busy => Pop::Busy,
        }
    }
}

/// The queue the pool runs on. Producers push to their own lane; workers take one job at a time
/// from any lane.
pub(crate) trait JobQueue<J>: Send + Sync + 'static {
    /// A producer's lane. Used by one thread at a time.
    type Lane: Send;

    /// Jobs a worker took; it runs them in order. Dropping it with jobs left must not lose them.
    type Batch<'a>: Iterator<Item = J>
    where
        Self: 'a;

    /// A lane for a new producer.
    fn register(&self) -> Self::Lane;

    /// Push `job` to `lane`. The pool follows every push with a `SeqCst` fence and a load of its
    /// state; the push (a store or read-modify-write, `Release` at least) must be visible to
    /// `has_work`/`pop` on a thread that fences after that one.
    ///
    /// # Safety
    /// Only one thread at a time pushes to (or drains) `lane`.
    unsafe fn push(&self, lane: &Self::Lane, job: J);

    /// The producer is gone. Its queued jobs stay and are still taken.
    fn release(&self, lane: &Self::Lane);

    /// Take work, scanning lanes from the `start`-th.
    fn pop(&self, start: usize) -> Pop<Self::Batch<'_>>;

    /// Whether any lane holds a job a worker would find with `pop` right away.
    fn has_work(&self) -> bool;

    /// Take every job of `lane` (the producer cancelling what it pushed after shutdown).
    ///
    /// # Safety
    /// As for [`push`](Self::push).
    unsafe fn drain_lane<F: FnMut(J)>(&self, lane: &Self::Lane, f: F);

    /// Take every queued job (shutdown).
    fn drain_all<F: FnMut(J)>(&self, f: F);

    /// Jobs queued (approximate while producers and workers run).
    fn len(&self) -> usize;
}

// ===== Ring: one producer, many single-job stealers, grown by the producer =====

/// Limits of a ring's initial capacity (a power of two).
pub(crate) const MIN_RING: usize = 2;
pub(crate) const MAX_RING: usize = 1 << 16;

/// Most jobs a ring holds: its `u32` indices wrap, and `tail - steal` must stay below `2^31`.
const RING_LIMIT: u32 = 1 << 30;

type Slot<J> = UnsafeCell<MaybeUninit<J>>;

/// A slot array of `capacity` slots, as the thin pointer of a `Box<[Slot<J>]>`.
fn alloc_slots<J>(capacity: u32) -> *mut Slot<J> {
    let slots: Box<[Slot<J>]> = (0..capacity).map(|_| UnsafeCell::new(MaybeUninit::uninit())).collect();
    Box::into_raw(slots).cast::<Slot<J>>()
}

/// Free a slot array from [`alloc_slots`]. The jobs left in it are not dropped (`MaybeUninit`).
///
/// # Safety
/// `slots` comes from `alloc_slots(capacity)`, is freed once, and no thread uses it afterwards.
unsafe fn free_slots<J>(slots: *mut Slot<J>, capacity: u32) {
    // SAFETY: the caller's contract: the allocation of a `Box<[Slot<J>]>` of `capacity` slots,
    // rebuilt from its own pointer (the provenance of the whole slice), and freed once.
    drop(unsafe { Box::from_raw(ptr::slice_from_raw_parts_mut(slots, capacity as usize)) });
}

pub(crate) struct Ring<J> {
    /// `(steal << 32) | real`: `real` is the next job to take; `steal` trails it while a worker
    /// copies a job out, and is `real + 1` while the producer grows the ring (frozen). The
    /// producer may only reuse slots before `steal`.
    head: CachePadded<AtomicU64>,
    /// Next slot the producer writes. Only the producer stores it.
    tail: CachePadded<AtomicU32>,
    /// The slot array (`mask + 1` slots). Replaced, with `mask`, only by the producer while the
    /// ring is frozen; a stealer reads both only after its claim (see `steal`).
    slots: AtomicPtr<Slot<J>>,
    /// Capacity - 1 (a power of two, minus one).
    mask: AtomicU32,
    /// A producer owns this lane.
    in_use: AtomicBool,
}

// SAFETY: a job moves between threads only through the ring's protocol: `tail` is published with
// `Release`, and a job is claimed by a CAS on `head`. So `J: Send` is all a job needs.
unsafe impl<J: Send> Send for Ring<J> {}
// SAFETY: concurrent stealers each read only a slot their CAS on `head` claimed, and the one
// producer writes only slots no stealer holds, and replaces the slot array only while frozen (see
// `push` and `grow`).
unsafe impl<J: Send> Sync for Ring<J> {}

#[inline]
fn unpack(head: u64) -> (u32, u32) {
    ((head >> 32) as u32, head as u32)
}

#[inline]
fn pack(steal: u32, real: u32) -> u64 {
    ((steal as u64) << 32) | real as u64
}

impl<J> Ring<J> {
    /// An empty ring of `capacity` slots, owned by a producer (`in_use`).
    pub(crate) fn new(capacity: usize) -> Self {
        assert!(capacity.is_power_of_two() && (MIN_RING..=MAX_RING).contains(&capacity));
        let capacity = capacity as u32;
        Self {
            head: CachePadded::new(AtomicU64::new(0)),
            tail: CachePadded::new(AtomicU32::new(0)),
            slots: AtomicPtr::new(alloc_slots::<J>(capacity)),
            mask: AtomicU32::new(capacity - 1),
            in_use: AtomicBool::new(true),
        }
    }

    /// Push as the producer.
    ///
    /// # Safety
    /// Only one thread at a time pushes.
    pub(crate) unsafe fn push(&self, job: J) {
        // Acquire: a stealer's release of `steal` happens before we write its slot again.
        let (steal, _) = unpack(self.head.load(Acquire));
        // Only this thread stores `tail`, `slots` and `mask`.
        let tail = self.tail.load(Relaxed);
        let mut mask = self.mask.load(Relaxed);
        if tail.wrapping_sub(steal) > mask {
            // SAFETY: we are the only producer (the caller's contract).
            mask = unsafe { self.grow(tail) };
        }
        let slots = self.slots.load(Relaxed);
        // SAFETY: `tail - steal < capacity`, so a stealer that read this slot has released
        // `head`; only the producer writes slots, and `slots` is this producer's current array.
        let slot = unsafe { &*slots.add((tail & mask) as usize) };
        // SAFETY: as above: nobody else accesses the slot until `tail` publishes it.
        slot.with_mut(|p| unsafe { ptr::write(p, MaybeUninit::new(job)) });
        self.tail.store(tail.wrapping_add(1), Release);
    }

    /// The ring is full: move its jobs to a slot array twice the size. Returns the new mask.
    ///
    /// # Safety
    /// Only the producer calls it.
    #[cold]
    unsafe fn grow(&self, tail: u32) -> u32 {
        // Before the freeze: a panic while frozen would leave the stealers at `Busy` for ever.
        // Only the producer stores `mask`.
        let capacity = self.mask.load(Relaxed) + 1;
        assert!(capacity < RING_LIMIT, "more than {RING_LIMIT} tasks queued by one thread on one pool");
        // Freeze. Wait until no stealer is copying a job out (`steal == real`; it takes a slot
        // read and a store), then set `steal` to `real + 1`: stealers read it as `Busy` and touch
        // no slot, and no claim can begin until we unfreeze.
        let backoff = Backoff::new();
        let real = loop {
            let prev = self.head.load(Acquire);
            let (steal, real) = unpack(prev);
            if steal != real {
                backoff.snooze();
                continue;
            }
            // Acquire: the last stealer's read of its slot happens before we move the slots.
            if self.head.compare_exchange_weak(prev, pack(real.wrapping_add(1), real), Acquire, Relaxed).is_ok() {
                break real;
            }
        };
        let old_mask = capacity - 1;
        let old = self.slots.load(Relaxed);
        let new_mask = 2 * capacity - 1;
        let new = alloc_slots::<J>(2 * capacity);
        let mut i = real;
        while i != tail {
            // SAFETY: slots `real..tail` hold published jobs, and the ring is frozen: no stealer
            // reads them. Each job is moved once, from the old array to the new one, which only
            // this thread knows.
            unsafe {
                let job = (*old.add((i & old_mask) as usize)).with(|p| ptr::read(p));
                (*new.add((i & new_mask) as usize)).with_mut(|p| ptr::write(p, job));
            }
            i = i.wrapping_add(1);
        }
        // Relaxed: the unfreeze below publishes them.
        self.slots.store(new, Relaxed);
        self.mask.store(new_mask, Relaxed);
        // SAFETY: from `alloc_slots(capacity)`; no stealer reads it (frozen, and a later claim
        // reads the new array), and its jobs moved out above.
        unsafe { free_slots(old, capacity) };
        // Unfreeze. Release: a claim that reads this value, or a later one, sees the new array.
        self.head.store(pack(real, real), Release);
        new_mask
    }

    /// Take the oldest job.
    pub(crate) fn steal(&self) -> Pop<J> {
        let mut prev = self.head.load(Acquire);
        let real = loop {
            let (steal, real) = unpack(prev);
            if steal != real {
                return Pop::Busy;
            }
            let tail = self.tail.load(Acquire);
            if real == tail {
                return Pop::Empty;
            }
            // Claim the job: `real` moves on, `steal` stays, so the producer keeps off the slot
            // and cannot grow the ring until we release it.
            let next = pack(steal, real.wrapping_add(1));
            match self.head.compare_exchange_weak(prev, next, AcqRel, Acquire) {
                Ok(_) => break real,
                Err(actual) => prev = actual,
            }
        };
        // After the claim: the array that holds `real`. Every value of `head` a claim can read
        // was written after the last unfreeze by a thread that saw it (the producer, or a stealer
        // that claimed then released), so the claim's `Acquire` orders the array's replacement
        // before these loads, and no replacement happens until we release.
        let mask = self.mask.load(Relaxed);
        let slots = self.slots.load(Relaxed);
        // SAFETY: the CAS above claimed `real`, a slot the producer published (`real != tail`
        // was checked) in this array, and `steal` stays behind `real` until this read is done,
        // so the producer neither overwrites the slot nor replaces the array meanwhile.
        let job = unsafe { (*slots.add((real & mask) as usize)).with(|p| ptr::read(p).assume_init()) };
        // Release the slot. Nothing else writes `head` while `steal != real`: other stealers back
        // off and the producer only reads it.
        let next = real.wrapping_add(1);
        self.head.store(pack(next, next), Release);
        Pop::Taken(job)
    }

    pub(crate) fn len(&self) -> usize {
        let (_, real) = unpack(self.head.load(Acquire));
        let tail = self.tail.load(Acquire);
        tail.wrapping_sub(real) as usize
    }
}

impl<J> Drop for Ring<J> {
    fn drop(&mut self) {
        // Exclusive access: no steal or growth is in flight.
        while let Pop::Taken(job) = self.steal() {
            drop(job);
        }
        let capacity = self.mask.load(Relaxed) + 1;
        // SAFETY: the current array, from `alloc_slots(capacity)`; its jobs were taken above,
        // and nothing uses the ring after `drop`.
        unsafe { free_slots(self.slots.load(Relaxed), capacity) };
    }
}

// ===== RingQueue: a growing table of rings =====

/// A producer's lane: a ring of the table, alive as long as the queue.
pub(crate) struct RingLane<J>(*const Ring<J>);

// SAFETY: the pointer is a ring of the table, alive as long as the queue; one thread at a time
// uses a lane.
unsafe impl<J: Send> Send for RingLane<J> {}

impl<J> RingLane<J> {
    /// The lane's ring.
    ///
    /// # Safety
    /// The queue that made the lane is alive (rings live until it drops).
    unsafe fn ring(&self) -> &Ring<J> {
        // SAFETY: the caller's contract; the pointer is from `Box::into_raw` in `register`.
        unsafe { &*self.0 }
    }
}

/// Lanes in the table's first chunk; chunk `k` holds `FIRST_CHUNK << k`.
const FIRST_CHUNK: usize = 8;
/// Chunks: enough for `FIRST_CHUNK * (2^CHUNKS - 1)` lanes.
const CHUNKS: usize = 32;

/// The chunk of lane `i`, and its offset there.
#[inline]
fn locate(i: usize) -> (usize, usize) {
    let x = i / FIRST_CHUNK + 1;
    let k = (usize::BITS - 1 - x.leading_zeros()) as usize;
    (k, i - FIRST_CHUNK * ((1 << k) - 1))
}

type Lane<J> = AtomicPtr<Ring<J>>;

pub(crate) struct RingQueue<J> {
    /// Chunk `k`: `FIRST_CHUNK << k` lanes (null until registered), the thin pointer of a
    /// `Box<[Lane<J>]>`; null until a lane in it is reserved.
    chunks: [AtomicPtr<Lane<J>>; CHUNKS],
    /// Lanes reserved so far. Workers scan below it; a lane being installed is still null.
    reserved: AtomicUsize,
    /// Initial capacity of a new ring.
    capacity: usize,
}

impl<J> RingQueue<J> {
    /// Rings of `capacity` jobs at first, one per producer, allocated as producers register.
    pub(crate) fn new(capacity: usize) -> Self {
        Self { chunks: [(); CHUNKS].map(|()| AtomicPtr::new(ptr::null_mut())), reserved: AtomicUsize::new(0), capacity }
    }

    /// For the tests: lanes made so far (released ones included).
    #[cfg(all(test, not(loom)))]
    pub(crate) fn lanes(&self) -> usize {
        self.reserved.load(Acquire)
    }

    /// Lane `i`'s slot in the table, if its chunk exists.
    #[inline]
    fn lane(&self, i: usize) -> Option<&Lane<J>> {
        let (k, offset) = locate(i);
        let chunk = self.chunks[k].load(Acquire);
        // SAFETY: a non-null chunk is a live `Box<[Lane<J>]>` of `FIRST_CHUNK << k` lanes (freed
        // only when the queue drops), and `offset` is below that.
        (!chunk.is_null()).then(|| unsafe { &*chunk.add(offset) })
    }

    #[inline]
    fn ring(&self, i: usize) -> Option<&Ring<J>> {
        let p = self.lane(i)?.load(Acquire);
        // SAFETY: installed rings live until the queue drops.
        unsafe { p.as_ref() }
    }

    /// Chunk `k`, allocated if no registrant did yet.
    fn chunk(&self, k: usize) -> *mut Lane<J> {
        let current = self.chunks[k].load(Acquire);
        if !current.is_null() {
            return current;
        }
        let lanes: Box<[Lane<J>]> = (0..FIRST_CHUNK << k).map(|_| AtomicPtr::new(ptr::null_mut())).collect();
        let new = Box::into_raw(lanes).cast::<Lane<J>>();
        match self.chunks[k].compare_exchange(ptr::null_mut(), new, AcqRel, Acquire) {
            Ok(_) => new,
            Err(winner) => {
                // SAFETY: ours, from `Box::into_raw` just above, never shared.
                drop(unsafe { Box::from_raw(ptr::slice_from_raw_parts_mut(new, FIRST_CHUNK << k)) });
                winner
            }
        }
    }
}

impl<J: Send + 'static> JobQueue<J> for RingQueue<J> {
    type Lane = RingLane<J>;
    type Batch<'a> = std::iter::Once<J>;

    fn register(&self) -> RingLane<J> {
        // Reuse a released lane first. Acquire: its last producer's writes happen before ours.
        let n = self.reserved.load(Acquire);
        for i in 0..n {
            if let Some(ring) = self.ring(i)
                && ring.in_use.compare_exchange(false, true, Acquire, Relaxed).is_ok()
            {
                return RingLane(ring);
            }
        }
        // A new lane. Workers learn of it through the pool's fence after our first push.
        let i = self.reserved.fetch_add(1, Relaxed);
        let (k, offset) = locate(i);
        assert!(k < CHUNKS, "too many threads spawning on one pool");
        let ring = Box::into_raw(Box::new(Ring::new(self.capacity)));
        // SAFETY: the chunk lives as long as the queue, and lane `i` was reserved by us alone.
        unsafe { (*self.chunk(k).add(offset)).store(ring, Release) };
        RingLane(ring)
    }

    #[inline]
    unsafe fn push(&self, lane: &RingLane<J>, job: J) {
        // SAFETY: the ring lives as long as `self`; the caller is the lane's only producer.
        unsafe { lane.ring().push(job) }
    }

    fn release(&self, lane: &RingLane<J>) {
        // SAFETY: the ring lives as long as `self`.
        // `Release`: the next producer of this ring sees our `tail` and slot array.
        unsafe { lane.ring() }.in_use.store(false, Release);
    }

    fn pop(&self, start: usize) -> Pop<std::iter::Once<J>> {
        let n = self.reserved.load(Acquire);
        let mut busy = false;
        for i in 0..n {
            let Some(ring) = self.ring((start.wrapping_add(i)) % n) else {
                continue;
            };
            match ring.steal() {
                Pop::Taken(job) => return Pop::Taken(std::iter::once(job)),
                Pop::Busy => busy = true,
                Pop::Empty => {}
            }
        }
        if busy { Pop::Busy } else { Pop::Empty }
    }

    fn has_work(&self) -> bool {
        let n = self.reserved.load(Acquire);
        (0..n).any(|i| self.ring(i).is_some_and(|r| r.len() != 0))
    }

    unsafe fn drain_lane<F: FnMut(J)>(&self, lane: &RingLane<J>, mut f: F) {
        // SAFETY: the ring lives as long as `self`.
        let ring = unsafe { lane.ring() };
        let backoff = Backoff::new();
        loop {
            match ring.steal() {
                Pop::Taken(job) => f(job),
                Pop::Busy => backoff.snooze(),
                Pop::Empty => break,
            }
        }
    }

    fn drain_all<F: FnMut(J)>(&self, mut f: F) {
        let backoff = Backoff::new();
        loop {
            match self.pop(0) {
                Pop::Taken(batch) => batch.for_each(&mut f),
                Pop::Busy => backoff.snooze(),
                Pop::Empty => break,
            }
        }
    }

    fn len(&self) -> usize {
        let n = self.reserved.load(Acquire);
        (0..n).filter_map(|i| self.ring(i)).map(Ring::len).sum()
    }
}

impl<J> Drop for RingQueue<J> {
    fn drop(&mut self) {
        for (k, chunk) in self.chunks.iter().enumerate() {
            let chunk = chunk.load(Acquire);
            if chunk.is_null() {
                continue;
            }
            // SAFETY: installed by `chunk` from a `Box<[Lane<J>]>` of `FIRST_CHUNK << k` lanes,
            // freed once, here; `&mut self` excludes every other access.
            let lanes = unsafe { Box::from_raw(ptr::slice_from_raw_parts_mut(chunk, FIRST_CHUNK << k)) };
            for lane in lanes.iter() {
                let ring = lane.load(Acquire);
                if !ring.is_null() {
                    // SAFETY: installed by `register` with `Box::into_raw`, freed once, here.
                    drop(unsafe { Box::from_raw(ring) });
                }
            }
        }
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    };

    use super::*;

    fn take<J: Send + 'static>(q: &RingQueue<J>) -> Option<J> {
        loop {
            match q.pop(0) {
                Pop::Taken(mut j) => return j.next(),
                Pop::Busy => std::hint::spin_loop(),
                Pop::Empty => return None,
            }
        }
    }

    #[test]
    fn locate_covers_the_lanes_in_order() {
        let mut expected = (0, 0);
        for i in 0..10_000 {
            assert_eq!(locate(i), expected, "lane {i}");
            expected.1 += 1;
            if expected.1 == FIRST_CHUNK << expected.0 {
                expected = (expected.0 + 1, 0);
            }
        }
    }

    #[test]
    fn fifo_through_growth_and_wrap() {
        let q = RingQueue::<u32>::new(2);
        let lane = q.register();
        let (mut next_in, mut next_out) = (0, 0);
        // Several rounds, so indices wrap and the ring grows several times.
        for round in 0..50u32 {
            for _ in 0..round % 11 {
                // SAFETY: this test is the lane's only producer.
                unsafe { q.push(&lane, next_in) };
                next_in += 1;
            }
            for _ in 0..(round % 7).min(q.len() as u32) {
                assert_eq!(take(&q), Some(next_out));
                next_out += 1;
            }
        }
        while let Some(j) = take(&q) {
            assert_eq!(j, next_out);
            next_out += 1;
        }
        assert_eq!((next_out, q.len()), (next_in, 0));
    }

    #[test]
    fn lanes_are_reused_and_the_table_grows() {
        let q = RingQueue::<u32>::new(4);
        let a = q.register();
        // SAFETY: this test is the lane's only producer.
        unsafe { q.push(&a, 1) };
        q.release(&a);
        let c = q.register();
        assert_eq!(a.0, c.0, "a released lane is reused");
        // Jobs of the released producer stay queued, before the new producer's.
        // SAFETY: this test is the lane's only producer.
        unsafe { q.push(&c, 2) };
        assert_eq!(take(&q), Some(1));
        assert_eq!(take(&q), Some(2));
        // Lanes beyond the first chunks: each producer gets its own ring.
        let lanes: Vec<_> = (0..100u32).map(|_| q.register()).collect();
        for (i, lane) in lanes.iter().enumerate() {
            // SAFETY: this test is each lane's only producer.
            unsafe { q.push(lane, i as u32) };
        }
        assert_eq!(q.len(), 100);
        let mut all: Vec<u32> = std::iter::from_fn(|| take(&q)).collect();
        all.sort_unstable();
        assert_eq!(all, (0..100).collect::<Vec<_>>());
    }

    /// Stealers race the producer while it grows the ring from 2 slots: each job is taken once,
    /// and each stealer sees the lane's jobs in order.
    #[test]
    fn concurrent_stealers_take_each_job_once() {
        // Shorter under miri (an interpreter): the interleavings, not the volume, matter there.
        const JOBS: usize = if cfg!(miri) { 2_000 } else { 200_000 };
        const STEALERS: usize = 4;
        let q = Arc::new(RingQueue::<usize>::new(2));
        let seen: Arc<Vec<AtomicUsize>> = Arc::new((0..JOBS).map(|_| AtomicUsize::new(0)).collect());
        let done = Arc::new(AtomicUsize::new(0));
        let stealers: Vec<_> = (0..STEALERS)
            .map(|_| {
                let (q, seen, done) = (q.clone(), seen.clone(), done.clone());
                std::thread::spawn(move || {
                    let mut last = None;
                    loop {
                        match q.pop(0).map(|mut b| b.next().unwrap()) {
                            Pop::Taken(j) => {
                                // One producer: each stealer sees its jobs in increasing order.
                                assert!(last.is_none_or(|l| l < j));
                                last = Some(j);
                                seen[j].fetch_add(1, SeqCst);
                                done.fetch_add(1, SeqCst);
                            }
                            Pop::Busy => std::hint::spin_loop(),
                            Pop::Empty if done.load(SeqCst) == JOBS => return,
                            Pop::Empty => std::thread::yield_now(),
                        }
                    }
                })
            })
            .collect();
        let lane = q.register();
        for j in 0..JOBS {
            // SAFETY: the main thread is the lane's only producer.
            unsafe { q.push(&lane, j) };
        }
        for s in stealers {
            s.join().unwrap();
        }
        assert!(seen.iter().all(|c| c.load(SeqCst) == 1));
    }

    #[test]
    fn drop_releases_queued_jobs() {
        let counter = Arc::new(());
        let q = RingQueue::<Arc<()>>::new(2);
        let lane = q.register();
        for _ in 0..5 {
            // SAFETY: this test is the lane's only producer.
            unsafe { q.push(&lane, counter.clone()) };
        }
        assert_eq!(Arc::strong_count(&counter), 6);
        drop(q);
        assert_eq!(Arc::strong_count(&counter), 1);
    }
}
