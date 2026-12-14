// Copyright 2026 Deno Land Inc. Apache-2.0 license.

// Isolate admission and deadlines are in the V8 arm outside the Actor execution
// domain.
#![allow(clippy::disallowed_methods)]

//! The isolate pool: the shell around `cellobjects_logic::isolate`.
//!
//! One multi-threaded tokio runtime owns every socket and timer. Isolates
//! belong to no thread — `v8::Locker` installs the entering thread's
//! per-isolate state, so any worker can take an isolate and run a turn in it.
//! This module owns the isolates and the counters; every choice about which
//! isolate, when to grow, what to shed and what to retire is made by
//! `cellobjects_logic::isolate` and merely performed here.
//!
//! **The gate exists so nothing blocks.** `SharedIsolate::lock()` blocks
//! until its holder releases. Every path here takes the slot's async permit
//! first, so that blocking lock is uncontended by construction. A `lock()`
//! reached without the permit would park a tokio worker on V8, which is the
//! one thing this runtime refuses to do.

use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::RwLock;

use anyhow::Result;
use cellobjects_logic::isolate::HeapId;
use cellobjects_logic::isolate::IsolateId;
use cellobjects_logic::isolate::IsolateLoad;
use cellobjects_logic::isolate::Placement;
use cellobjects_logic::isolate::PoolLimits;
use cellobjects_logic::isolate::PoolLoad;
use cellobjects_logic::isolate::Refusal;

use crate::js;

pub use crate::engine_api::AdmitError;
pub use crate::engine_api::PoolCensus;

/// Heap identity is process-wide because pressure policy compares cells from
/// every script pool and every draining generation. A counter inside `Pool`
/// would reproduce the collision this identity prevents. The core treats the
/// value as opaque, so its allocation order is not a deterministic decision.
static NEXT_HEAP_ID: AtomicU64 = AtomicU64::new(1);

/// Monotonic milliseconds since the first
/// call, for `Slot::started_ms`. A process-wide base of its own rather than
/// `asyncrt::mono_ms`, so building an isolate never depends on the execution
/// domain being installed.
fn floor_ms() -> u64 {
    static BASE: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    BASE.get_or_init(std::time::Instant::now)
        .elapsed()
        .as_millis() as u64
}

/// How long a refresh waits for admission to
/// let go of the pool before it gives up and keeps the old isolate.
const REFRESH_LOCK_WAIT: std::time::Duration = std::time::Duration::from_secs(2);
const REFRESH_LOCK_RETRY: std::time::Duration = std::time::Duration::from_millis(5);
/// A refresh build still running after this is
/// logged (`isolate_refresh_build_slow`); after `REFRESH_BUILD_BOUND` it is
/// stopped and abandoned. A Gateway build takes 0.1-0.7 s.
const REFRESH_BUILD_SLOW: std::time::Duration = std::time::Duration::from_secs(30);
const REFRESH_BUILD_BOUND: std::time::Duration = std::time::Duration::from_secs(120);

/// One refresh build, shared by the reap loop
/// that waits for it and the blocking thread that runs it. Exactly one of
/// them wins the transition out of BUILDING: `replace` to INSTALLING (the
/// result goes in), or the loop to ABANDONED (the result is dropped).
struct RefreshBuild {
    state: std::sync::atomic::AtomicU8,
    watch: Arc<js::BuildWatch>,
}

const REFRESH_BUILDING: u8 = 0;
const REFRESH_INSTALLING: u8 = 1;
const REFRESH_ABANDONED: u8 = 2;

fn next_heap_id() -> HeapId {
    let value = NEXT_HEAP_ID
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
            value.checked_add(1)
        })
        .expect("V8 heap identity space exhausted");
    HeapId::new(value)
}

/// Bound the producer replies that can wait for one Queue's shared commit and
/// durability proof. Four 64-call groups can overlap, and a stopped bucket
/// still cannot retain an unbounded number of promises or copied bodies.
pub(crate) const MAX_QUEUE_PRODUCER_EVENTS_PER_CELL: usize = 256;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
enum TurnLane {
    Stateless,
    Cell(String),
}

#[derive(Default)]
struct TurnSchedule {
    current: Option<TurnLane>,
    ready: std::collections::VecDeque<TurnLane>,
    waiting: std::collections::HashMap<
        TurnLane,
        std::collections::VecDeque<tokio::sync::oneshot::Sender<()>>,
    >,
}

#[derive(Default)]
struct TurnScheduler {
    schedule: Mutex<TurnSchedule>,
}

struct TurnPermit<'a>(&'a TurnScheduler);

impl TurnScheduler {
    async fn acquire(&self, lane: TurnLane) -> TurnPermit<'_> {
        let receive = {
            let mut schedule = self.schedule.lock().expect("turn scheduler poisoned");
            if schedule.current.is_none() {
                schedule.current = Some(lane);
                None
            } else {
                let (send, receive) = tokio::sync::oneshot::channel();
                if !schedule.waiting.contains_key(&lane) && schedule.current.as_ref() != Some(&lane)
                {
                    schedule.ready.push_back(lane.clone());
                }
                schedule.waiting.entry(lane).or_default().push_back(send);
                Some(receive)
            }
        };
        if let Some(receive) = receive {
            // Cancellation leaves a closed sender in this lane. `release`
            // skips it, so a dropped waiter cannot strand the active token.
            let _ = receive.await;
        }
        TurnPermit(self)
    }

    fn release(&self) {
        let mut schedule = self.schedule.lock().expect("turn scheduler poisoned");
        let current = schedule
            .current
            .take()
            .expect("a released turn scheduler has a current lane");
        if schedule
            .waiting
            .get(&current)
            .is_some_and(|waiters| !waiters.is_empty())
        {
            schedule.ready.push_back(current);
        }
        while let Some(lane) = schedule.ready.pop_front() {
            let (send, keep_lane) = {
                let waiters = schedule
                    .waiting
                    .get_mut(&lane)
                    .expect("a ready turn lane has waiters");
                (waiters.pop_front().unwrap(), !waiters.is_empty())
            };
            if !keep_lane {
                schedule.waiting.remove(&lane);
            }
            if send.send(()).is_ok() {
                schedule.current = Some(lane);
                return;
            }
            if keep_lane {
                schedule.ready.push_back(lane);
            }
        }
    }
}

impl Drop for TurnPermit<'_> {
    fn drop(&mut self) {
        self.0.release();
    }
}

pub(crate) struct QueueProducerPermit {
    slot: Arc<Slot>,
    scope: String,
}

impl Drop for QueueProducerPermit {
    fn drop(&mut self) {
        self.slot.release_queue_producer(&self.scope);
    }
}

/// One isolate, and everything the decision core needs to know about it.
pub struct Slot {
    /// The index used only inside this pool's placement snapshot and slot
    /// vector. Distinct pools can use the same value.
    pub id: IsolateId,
    /// This slot, for an op of one of its turns to reach it: a facet of the
    /// script's own class runs in the isolate of the object that holds it.
    me: std::sync::Weak<Slot>,
    /// The identity reported to node-wide Actor and pressure policy.
    heap_id: HeapId,
    /// The async gate, holding the isolate it guards. Locking this is what
    /// makes the V8 `Locker` beneath it uncontended.
    ///
    /// `None` once the isolate has been retired and freed. Retirement only
    /// frees a slot that is drained — no turns, no affiliations — and a
    /// retiring slot is filtered out of every placement decision, so nothing
    /// can arrive afterwards. Entering one would be a bug in this module.
    worker: tokio::sync::Mutex<Option<js::Worker>>,
    turn_scheduler: TurnScheduler,
    queue_producers: Mutex<std::collections::HashMap<String, usize>>,
    turns: AtomicUsize,
    requests: AtomicUsize,
    /// The pool's admission bell, cloned into every slot so an
    /// `Affiliation` drop can ring it without holding the pool.
    freed: Arc<tokio::sync::Notify>,
    /// The pool's reclaim bell, rung when a retiring isolate may have
    /// drained. `None` for a standalone slot: nothing frees or replaces it,
    /// so [`Slot::condemn`] cannot apply to it.
    reclaim: Option<Arc<tokio::sync::Notify>>,
    /// The slot holds a Worker Loader's Worker, so the facets it runs belong
    /// to the root that started them rather than to this isolate.
    loaded_worker: bool,
    /// Cells whose realm lives in this isolate. Not a count of live work: a
    /// cell stays until it is evicted or handed to another node, which is
    /// why `retire` refuses an isolate holding any.
    cells: AtomicUsize,
    // Reservations can adopt out of order; only completed adoptions count
    // toward the collection boundary. Residency drop retires both counts.
    adopted_cells: AtomicUsize,
    retiring: AtomicBool,
    /// [`floor_ms`] when this isolate started
    /// serving, or when a failed refresh last tried to replace it. See
    /// `cellobjects_logic::isolate::refresh`.
    started_ms: AtomicU64,
    /// A request affiliated since the last
    /// reap tick. See [`Pool::settle_idle`].
    active: AtomicBool,
    /// The heap has served work since it was
    /// last settled. See [`Pool::settle_idle`].
    unsettled: AtomicBool,
    /// The heap's physical bytes after its last
    /// settle, or when it was built: `cellobjects_logic::isolate::settle_due`'s
    /// baseline.
    settled_heap: AtomicU64,
    #[cfg(cellobjects_internal_tests)]
    turn_observations: Mutex<Vec<String>>,
}

thread_local! {
    static CURRENT_SLOT: std::cell::RefCell<Option<std::sync::Weak<Slot>>> =
        const { std::cell::RefCell::new(None) };
}

/// The slot whose turn this thread runs, for an op that must reach its own
/// isolate again after the turn.
pub(crate) fn current_slot() -> Option<Arc<Slot>> {
    CURRENT_SLOT.with_borrow(|slot| slot.as_ref().and_then(std::sync::Weak::upgrade))
}

impl Slot {
    fn observe(&self) -> IsolateLoad {
        IsolateLoad {
            turns: self.turns.load(Ordering::Relaxed),
            requests: self.requests.load(Ordering::Relaxed),
            cells: self.cells.load(Ordering::Relaxed),
            retiring: self.retiring.load(Ordering::Relaxed),
            started_ms: self.started_ms.load(Ordering::Relaxed),
        }
    }

    /// Enter the isolate for one turn and run `f` inside it.
    ///
    /// Only the gate is awaited; `f` is synchronous by type, so holding the
    /// isolate across an await is unwritable rather than a rule a comment
    /// asks callers to remember.
    pub async fn turn<T>(&self, f: impl FnOnce(&mut js::Worker) -> T) -> T {
        self.turn_in(TurnLane::Stateless, f).await
    }

    /// Enter one cell turn through a round-robin lane for that cell. A hot
    /// cell can retain its next place, but it cannot take the next place from
    /// another cell that already waits on the same isolate.
    pub async fn turn_cell<T>(&self, scope: &str, f: impl FnOnce(&mut js::Worker) -> T) -> T {
        self.turn_in(TurnLane::Cell(scope.to_string()), f).await
    }

    async fn turn_in<T>(&self, lane: TurnLane, f: impl FnOnce(&mut js::Worker) -> T) -> T {
        struct Counted<'a>(&'a Slot);
        impl Drop for Counted<'_> {
            fn drop(&mut self) {
                self.0.turns.fetch_sub(1, Ordering::Relaxed);
            }
        }
        self.turns.fetch_add(1, Ordering::Relaxed);
        let _turn = Counted(self);
        let _scheduled = self.turn_scheduler.acquire(lane.clone()).await;
        let mut worker = self.worker.lock().await;
        let worker = match worker.as_mut() {
            Some(worker) => worker,
            None => panic!("entered isolate {} after it was freed", self.id),
        };
        #[cfg(cellobjects_internal_tests)]
        self.turn_observations.lock().unwrap().push(match lane {
            TurnLane::Stateless => "stateless".to_string(),
            TurnLane::Cell(scope) => scope,
        });
        let previous = CURRENT_SLOT.replace(Some(self.me.clone()));
        let result = f(worker);
        CURRENT_SLOT.set(previous);
        result
    }

    /// Reserve one event through its complete lifetime, including the reply
    /// gate. Releasing at the gate would let stalled storage retain unbounded
    /// promises and copied bodies. Cell turn fairness is enforced separately.
    pub(crate) fn queue_producer(self: &Arc<Self>, scope: &str) -> Option<QueueProducerPermit> {
        let mut producers = self
            .queue_producers
            .lock()
            .expect("Queue producer admission poisoned");
        let outstanding = producers.entry(scope.to_string()).or_default();
        if *outstanding >= MAX_QUEUE_PRODUCER_EVENTS_PER_CELL {
            return None;
        }
        *outstanding += 1;
        Some(QueueProducerPermit {
            slot: self.clone(),
            scope: scope.to_string(),
        })
    }

    fn release_queue_producer(&self, scope: &str) {
        let mut producers = self
            .queue_producers
            .lock()
            .expect("Queue producer admission poisoned");
        let outstanding = producers
            .get_mut(scope)
            .expect("a Queue producer permit has an admission");
        *outstanding -= 1;
        if *outstanding == 0 {
            producers.remove(scope);
        }
    }

    /// Mark a request as living in this isolate. Held for the request's whole
    /// life, including while it is suspended, because its promise stays in
    /// this heap and every later turn must come back here.
    pub fn affiliate(self: &Arc<Self>) -> Affiliation {
        self.requests.fetch_add(1, Ordering::Relaxed);
        // Seen by `Pool::settle_idle`.
        self.active.store(true, Ordering::Relaxed);
        Affiliation(self.clone())
    }

    /// A slot holding a Worker Loader's Worker.
    pub(crate) fn loaded_worker(worker: js::Worker) -> Arc<Self> {
        Self::outside_pool(worker, true)
    }

    /// A slot holding a Worker outside a placement pool.
    ///
    /// A dynamic Worker owns exactly one isolate, so it needs no
    /// admission, growth, or retirement policy.
    fn outside_pool(worker: js::Worker, loaded_worker: bool) -> Arc<Self> {
        Arc::new_cyclic(|me| Slot {
            me: me.clone(),
            id: 0,
            heap_id: next_heap_id(),
            worker: tokio::sync::Mutex::new(Some(worker)),
            turn_scheduler: TurnScheduler::default(),
            queue_producers: Mutex::new(std::collections::HashMap::new()),
            turns: AtomicUsize::new(0),
            requests: AtomicUsize::new(0),
            freed: Arc::new(tokio::sync::Notify::new()),
            reclaim: None,
            loaded_worker,
            cells: AtomicUsize::new(0),
            adopted_cells: AtomicUsize::new(0),
            retiring: AtomicBool::new(false),
            started_ms: AtomicU64::new(0),
            active: AtomicBool::new(false),
            unsettled: AtomicBool::new(false),
            settled_heap: AtomicU64::new(0),
            #[cfg(cellobjects_internal_tests)]
            turn_observations: Mutex::new(Vec::new()),
        })
    }

    /// Whether this slot holds a Worker Loader's Worker.
    pub(crate) fn is_loaded_worker(&self) -> bool {
        self.loaded_worker
    }

    #[cfg(cellobjects_internal_tests)]
    pub fn for_test(worker: js::Worker) -> Arc<Self> {
        Self::outside_pool(worker, false)
    }

    #[cfg(all(test, cellobjects_internal_tests))]
    pub(crate) fn vacant_for_request_cancellation_test() -> Arc<Self> {
        Arc::new_cyclic(|me| Slot {
            me: me.clone(),
            id: 0,
            heap_id: HeapId::new(0),
            worker: tokio::sync::Mutex::new(None),
            turn_scheduler: TurnScheduler::default(),
            queue_producers: Mutex::new(std::collections::HashMap::new()),
            turns: AtomicUsize::new(0),
            requests: AtomicUsize::new(0),
            freed: Arc::new(tokio::sync::Notify::new()),
            reclaim: None,
            loaded_worker: false,
            cells: AtomicUsize::new(0),
            adopted_cells: AtomicUsize::new(0),
            retiring: AtomicBool::new(false),
            started_ms: AtomicU64::new(0),
            active: AtomicBool::new(false),
            unsettled: AtomicBool::new(false),
            settled_heap: AtomicU64::new(0),
            turn_observations: Mutex::new(Vec::new()),
        })
    }

    #[cfg(cellobjects_internal_tests)]
    #[doc(hidden)]
    pub async fn hold_turn_for_test(&self) -> impl Drop + '_ {
        self.worker.lock().await
    }

    #[cfg(cellobjects_internal_tests)]
    #[doc(hidden)]
    pub fn queued_turns_for_test(&self) -> usize {
        self.turns.load(Ordering::Relaxed)
    }

    #[cfg(cellobjects_internal_tests)]
    #[doc(hidden)]
    pub fn reset_turn_observations_for_test(&self) {
        self.turn_observations.lock().unwrap().clear();
    }

    #[cfg(cellobjects_internal_tests)]
    #[doc(hidden)]
    pub fn turn_observations_for_test(&self) -> Vec<String> {
        self.turn_observations.lock().unwrap().clone()
    }

    /// Give this isolate a cell's realm. Held for as long as the cell lives
    /// here, which is what stops the isolate being retired underneath it.
    fn house(self: &Arc<Self>, max_cells: usize) -> Residency {
        let cells = self.cells.fetch_add(1, Ordering::Relaxed) + 1;
        debug_assert!(cells <= max_cells);
        Residency {
            slot: self.clone(),
            max_cells,
            adopted: false,
        }
    }

    pub fn is_retiring(&self) -> bool {
        self.retiring.load(Ordering::Relaxed)
    }

    /// Retire this isolate because its guest can no longer run in it, and
    /// ask the pool to free it once it drains. Returns whether the slot
    /// belongs to a pool that can do both.
    ///
    /// Placement already skips a retiring slot, so the next request grows a
    /// fresh isolate instead. Leaving the dead isolate to placement is the
    /// failure this prevents: it fails each request in about a millisecond,
    /// so it carries the fewest turns and `place` hands it nearly every
    /// request. [`reap`](Self::reap) does not know it is dead, and on a
    /// four-isolate node it retired the three healthy isolates first, one
    /// per 30 s pass, so one fatal Python error failed that node's traffic
    /// for 94 s.
    ///
    /// The bell, not the 30 s reap, frees the heap: a guest that fails on
    /// every start would otherwise hold one dead heap per failure until the
    /// next tick, and a Python heap is tens of megabytes.
    ///
    /// A cell pool has no task on the bell. A condemned cell isolate still
    /// takes no new cell, and frees when its cells leave, as retirement
    /// always has; Python Workers cannot declare cells.
    pub(crate) fn condemn(&self, reason: &str) -> bool {
        let Some(reclaim) = &self.reclaim else {
            return false;
        };
        if !self.retiring.swap(true, Ordering::Relaxed) {
            tracing::warn!(isolate = %self.heap_id, slot = self.id, reason, "isolate condemned");
        }
        reclaim.notify_one();
        true
    }

    /// The node-wide identity of this slot's currently installed V8 heap.
    pub fn heap_id(&self) -> HeapId {
        self.heap_id
    }

    /// One forced collection of an idle
    /// isolate's heap. Runs on a blocking thread. `try_lock`, as `census`
    /// does: holding the gate is the permit that makes the V8 lock inside
    /// uncontended, and a turn that holds it means the isolate is not idle
    /// after all, so this pass leaves it for the next one. A turn that
    /// arrives meanwhile waits on the gate, asynchronously, for one GC.
    fn settle(&self) {
        let Ok(mut worker) = self.worker.try_lock() else {
            return;
        };
        let Some(worker) = worker.as_mut() else {
            return;
        };
        // `None` once the worker has no isolate: nothing to collect, and
        // `settle_heap` would not find one.
        let Some(before) = worker.heap_bytes() else {
            return;
        };
        self.unsettled.store(false, Ordering::Relaxed);
        let baseline = self.settled_heap.load(Ordering::Relaxed);
        if !cellobjects_logic::isolate::settle_due(baseline, before.physical) {
            tracing::debug!(
                event = "isolate_heap_settle_skipped",
                isolate = %self.heap_id,
                heap = before.physical,
                baseline,
                "idle isolate: heap did not grow enough to be worth a full GC"
            );
            return;
        }
        let started = std::time::Instant::now();
        worker.settle_heap();
        let elapsed_ms = started.elapsed().as_millis() as u64;
        let after = worker
            .heap_bytes()
            .map_or(before.physical, |heap| heap.physical);
        self.settled_heap.store(after, Ordering::Relaxed);
        tracing::info!(
            event = "isolate_heap_settled",
            isolate = %self.heap_id,
            slot = self.id,
            heap_before = before.physical,
            heap_after = after,
            baseline,
            elapsed_ms,
            "idle isolate: collected the heap a burst left behind"
        );
    }

    fn is_reusable(&self) -> bool {
        let load = self.observe();
        if !cellobjects_logic::isolate::may_free(&load) || load.cells != 0 {
            return false;
        }
        self.worker.try_lock().is_ok_and(|worker| worker.is_none())
    }
}

/// A request's claim on the isolate that ran its first turn.
pub struct Affiliation(Arc<Slot>);

impl Affiliation {
    pub fn slot(&self) -> &Arc<Slot> {
        &self.0
    }
}

impl Drop for Affiliation {
    fn drop(&mut self) {
        self.0.requests.fetch_sub(1, Ordering::Relaxed);
        // Exactly one admission waiter per freed slot: `notify_one` hands
        // the capacity to a single parked request, where waking them all
        // would stampede `admit` on every release.
        self.0.freed.notify_one();
        // The last request out of a retiring isolate is what lets it free.
        // Freeing here would drop a V8 isolate inside whatever turn dropped
        // this affiliation, so the pool's maintenance task does it.
        if self.0.is_retiring() {
            if let Some(reclaim) = &self.0.reclaim {
                reclaim.notify_one();
            }
        }
    }
}

/// A cell's claim on the isolate that holds its realm.
///
/// The counterpart of [`Affiliation`], and the difference between them is
/// the whole reason both exist: an affiliation lasts one request, a
/// residency lasts until the cell is evicted or moves node.
pub struct Residency {
    slot: Arc<Slot>,
    max_cells: usize,
    adopted: bool,
}

impl Residency {
    pub fn slot(&self) -> &Arc<Slot> {
        &self.slot
    }

    /// Open a reserved cell's storage and return its residency with its alarm snapshot.
    /// Collection follows the last completed adoption, because reservation
    /// order can differ from the order in which activation futures resume.
    pub(crate) async fn adopt(
        mut self,
        cell: &str,
        storage: js::CellStorage<'_>,
    ) -> Result<(Self, cellobjects_logic::wake::AlarmSnapshot)> {
        anyhow::ensure!(!self.adopted, "cell residency already adopted");
        let slot = self.slot.clone();
        let alarm = slot
            .turn(|worker| -> Result<cellobjects_logic::wake::AlarmSnapshot> {
                let alarm = worker.own_cell(cell, Some(storage))?;
                // There is no await between adoption and accounting. Cancellation
                // before this turn drops only the reservation; afterward the
                // residency owns both counters, including on an error unwind.
                self.adopted = true;
                let adopted = slot.adopted_cells.fetch_add(1, Ordering::Relaxed) + 1;
                debug_assert!(adopted <= self.max_cells);
                if adopted == self.max_cells {
                    worker.settle_heap();
                }
                Ok(alarm)
            })
            .await?;
        Ok((self, alarm))
    }
}

impl Drop for Residency {
    fn drop(&mut self) {
        if self.adopted {
            self.slot.adopted_cells.fetch_sub(1, Ordering::Relaxed);
        }
        self.slot.cells.fetch_sub(1, Ordering::Relaxed);
    }
}

type Build = Box<dyn Fn() -> Result<js::Worker> + Send + Sync>;

pub struct Pool {
    slots: RwLock<Vec<Arc<Slot>>>,
    limits: PoolLimits,
    build: Build,
    freed: Arc<tokio::sync::Notify>,
    /// Rung by a condemnation and by the last request out of a retiring
    /// isolate. See [`Pool::reclaim_bell`].
    reclaim: Arc<tokio::sync::Notify>,
    admission_wait: std::time::Duration,
    /// The whole pool belongs to a superseded generation. An isolate grown
    /// after this is set starts out retiring: a placement that snapshotted
    /// the old generation just before the flip can still land, but nothing
    /// it builds outlives the work it was built for.
    retired: AtomicBool,
    /// Keeps admission and cell placement from racing isolate retirement.
    /// Stateless admission takes a shared guard, while maintenance and cell
    /// placement take the exclusive guard.
    maintenance: RwLock<()>,
    /// A refresh build is running (possibly an
    /// abandoned one that has not returned yet); no second one starts.
    refreshing: Arc<AtomicBool>,
}

impl Pool {
    pub fn new(limits: PoolLimits, admission_wait: std::time::Duration, build: Build) -> Self {
        Pool {
            slots: RwLock::new(Vec::new()),
            limits,
            build,
            freed: Arc::new(tokio::sync::Notify::new()),
            reclaim: Arc::new(tokio::sync::Notify::new()),
            admission_wait,
            retired: AtomicBool::new(false),
            maintenance: RwLock::new(()),
            refreshing: Arc::new(AtomicBool::new(false)),
        }
    }

    fn load(&self) -> PoolLoad {
        let slots = self.slots.read().expect("pool poisoned");
        PoolLoad {
            isolates: slots.iter().map(|s| s.observe()).collect(),
            limits: self.limits,
        }
    }

    pub fn len(&self) -> usize {
        self.slots.read().expect("pool poisoned").len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn get(&self, id: IsolateId) -> Arc<Slot> {
        self.slots.read().expect("pool poisoned")[id].clone()
    }

    /// Build an isolate and admit it to the pool.
    ///
    /// The isolate is constructed before the lock is taken: loading a script
    /// runs JS and can take milliseconds, and holding the pool lock across it
    /// would stall every other placement on the node.
    /// Build an isolate, unless a capped pool reached `cap` while this one
    /// was being built. Cell placement passes no cap because node memory is
    /// bounded before placement and its per-isolate limit must remain exact.
    ///
    /// `cap` is re-checked under the write lock because admission decides
    /// against a snapshot it does not hold. Without the re-check every
    /// request that saw the same pre-growth snapshot grows, so a cap of two
    /// produced sixteen isolates under load — the breach scaled with offered
    /// concurrency, and the configured limit was met only when serialised.
    fn grow(&self, cap: Option<usize>) -> Result<Arc<Slot>> {
        let worker = (self.build)()?;
        let mut slots = self.slots.write().expect("pool poisoned");
        let live = slots.iter().filter(|slot| !slot.is_retiring()).count();
        if cap.is_some_and(|cap| live >= cap) {
            if let Some(slot) = slots.iter().find(|slot| !slot.is_retiring()) {
                return Ok(slot.clone());
            }
        }
        Ok(self.install(&mut slots, worker))
    }

    /// Add a built isolate to the pool. Split out of `grow` so `replace`
    /// can install an isolate it
    /// built outside every lock; the body is upstream's.
    fn install(&self, slots: &mut Vec<Arc<Slot>>, worker: js::Worker) -> Arc<Slot> {
        // A freed slot has no worker, work, affiliations, or cells. Reuse its
        // stable index so placement scans scale with the current pool rather
        // than with every isolate created during the process lifetime.
        let reusable = slots.iter().position(|slot| slot.is_reusable());
        let id = reusable.unwrap_or(slots.len());
        // The settle baseline. The worker is
        // not in any slot yet, so its isolate lock is uncontended.
        let built_heap = worker.heap_bytes().map_or(0, |heap| heap.physical);
        let heap_id = next_heap_id();
        let slot = Arc::new_cyclic(|me| Slot {
            me: me.clone(),
            id,
            heap_id,
            worker: tokio::sync::Mutex::new(Some(worker)),
            turn_scheduler: TurnScheduler::default(),
            queue_producers: Mutex::new(std::collections::HashMap::new()),
            turns: AtomicUsize::new(0),
            requests: AtomicUsize::new(0),
            freed: self.freed.clone(),
            reclaim: Some(self.reclaim.clone()),
            loaded_worker: false,
            cells: AtomicUsize::new(0),
            adopted_cells: AtomicUsize::new(0),
            retiring: AtomicBool::new(self.retired.load(Ordering::Relaxed)),
            started_ms: AtomicU64::new(floor_ms()),
            active: AtomicBool::new(false),
            unsettled: AtomicBool::new(false),
            settled_heap: AtomicU64::new(built_heap),
            #[cfg(cellobjects_internal_tests)]
            turn_observations: Mutex::new(Vec::new()),
        });
        if let Some(id) = reusable {
            slots[id] = slot.clone();
        } else {
            slots.push(slot.clone());
        }
        tracing::info!(isolate = %heap_id, slot = id, total = slots.len(), "isolate started");
        slot
    }

    fn resolve(&self, placement: Placement, cap: Option<usize>) -> Result<Arc<Slot>> {
        match placement {
            Placement::Existing(id) => Ok(self.get(id)),
            Placement::Grow => self.grow(cap),
        }
    }

    /// Build one isolate up front.
    ///
    /// The pool is otherwise lazy, and an idle node holding no isolates is the
    /// point. But the first isolate is built at startup for two reasons that
    /// laziness cannot serve: a node whose script does not load must fail
    /// *then*, not once per request forever after; and compiling the script
    /// inside the first request adds its whole cost to that request's latency,
    /// which a startup probe reads as a node that never came up.
    pub fn warm(&self) -> Result<()> {
        self.grow(Some(self.limits.max_stateless))?;
        Ok(())
    }

    /// Take a stateless request, or refuse it.
    ///
    /// One call against one snapshot: admission and placement are the same
    /// decision, so the node cannot admit a request it then fails to place.
    pub fn admit(&self, shedding: bool) -> Result<Affiliation, AdmitError> {
        // A configured request ceiling must remain exact under concurrent
        // admission, so serialize the check and reservation only in that
        // mode. The default unbounded path keeps concurrent shared access.
        if self.limits.max_requests.is_some() {
            let _maintenance = self.maintenance.write().expect("pool poisoned");
            self.admit_locked(shedding)
        } else {
            let _maintenance = self.maintenance.read().expect("pool poisoned");
            self.admit_locked(shedding)
        }
    }

    fn admit_locked(&self, shedding: bool) -> Result<Affiliation, AdmitError> {
        let placement = cellobjects_logic::isolate::admit(&self.load(), shedding)?;
        self.resolve(placement, Some(self.limits.max_stateless))
            .map(|slot| slot.affiliate())
            .map_err(AdmitError::Build)
    }

    /// [`admit`](Self::admit), except a request that finds the node full
    /// waits — bounded — for a slot instead of being refused at once.
    ///
    /// The wait is the middle gear between "admit" and "refuse". At
    /// overload the parse-and-503 path costs about half a served request,
    /// so a node refusing 200k times a second spends its cores saying no.
    /// A parked waiter costs nothing until an `Affiliation` drop hands it
    /// the slot, and the excess load queues in kernel socket buffers
    /// behind connections nobody is reading. `NodePressured` still
    /// refuses at once: pressure means give resources back, not hold
    /// callers.
    pub async fn admit_or_wait(&self, shedding: bool) -> Result<Affiliation, AdmitError> {
        let deadline_ms =
            crate::asyncrt::mono_ms().saturating_add(self.admission_wait.as_millis() as u64);
        loop {
            // Armed before the check: a slot freed between a failed admit
            // and the park would otherwise be a lost wakeup.
            let freed = self.freed.notified();
            match self.admit(shedding) {
                Err(AdmitError::Refused(Refusal::NodeFull)) => {
                    tokio::pin!(freed);
                    // A freed slot before the deadline: both arms end the
                    // wait, so declaring the order costs nothing and makes
                    // the branch replayable. Priority to the wakeup, because
                    // a slot that freed in the same instant the deadline
                    // expired is a slot the caller can have.
                    crate::asyncrt::select_biased! {
                        "a slot freed in the same instant as the deadline goes to the caller";
                        _ = &mut freed => {},
                        _ = crate::asyncrt::sleep_until(deadline_ms) => {
                            return Err(AdmitError::Refused(Refusal::NodeFull));
                        }
                    }
                }
                other => return other,
            }
        }
    }

    /// Give a cell a home, building an isolate if every one is full.
    ///
    /// The counterpart of [`admit`](Self::admit) and deliberately the same
    /// shape: one call against one snapshot. It cannot refuse — by the time
    /// a cell needs a realm, ownership has already agreed the node serves
    /// it, so `cellobjects_logic::isolate::place_cell` always answers.
    pub fn place_cell(&self) -> Result<Residency> {
        let _maintenance = self.maintenance.write().expect("pool poisoned");
        let placement = cellobjects_logic::isolate::place_cell(&self.load());
        // Cell isolates have no arbitrary total cap. The resident-cell and
        // RSS limits bound node memory before placement. The lock keeps this
        // reservation exact and prevents maintenance from retiring the slot.
        Ok(self.resolve(placement, None)?.house(self.limits.max_cells))
    }

    /// One maintenance pass: give back an isolate the pool no longer needs,
    /// and free whatever has finished draining.
    ///
    /// Without this the pool only grows. A burst takes it to `max_stateless`
    /// and every one of those V8 heaps is held for the life of the process,
    /// which is the whole reason `cellobjects_logic::isolate::retire` exists —
    /// and, until this existed, the reason it was dead code hiding a leak.
    ///
    /// Retire at most one isolate. Stateless pools use this paced maintenance
    /// so a quiet interval does not discard every warm compiled Worker.
    pub fn reap(&self) {
        // Maintenance runs on a Tokio worker. Skip this pass when a blocking
        // cell start is compiling an isolate instead of blocking the worker.
        let Ok(_maintenance) = self.maintenance.try_write() else {
            return;
        };
        self.retire_one();
        self.free_retired();
    }

    /// The bell a maintenance task awaits to call
    /// [`free_drained`](Self::free_drained) between reap ticks.
    pub(crate) fn reclaim_bell(&self) -> Arc<tokio::sync::Notify> {
        self.reclaim.clone()
    }

    /// Free every retiring isolate that has drained, and retire nothing.
    /// Returns `false` when admission or cell placement holds the pool, so
    /// the caller retries rather than let the heap wait for the next reap.
    ///
    /// The guard is the one `reap` takes, for the same race: an admission
    /// that snapshotted this slot before it began retiring can still
    /// affiliate to it, and `may_free` only sees that request once the
    /// admission has released the guard.
    pub(crate) fn free_drained(&self) -> bool {
        let Ok(_maintenance) = self.maintenance.try_write() else {
            return false;
        };
        self.free_retired();
        true
    }

    /// Retire every empty isolate. Cell pools use this after eviction because
    /// an empty cell heap carries no warm request capacity worth preserving.
    pub fn reap_empty(&self) {
        let Ok(_maintenance) = self.maintenance.try_write() else {
            tracing::debug!(
                event = "isolate_reap_skipped",
                "a cell start holds the pool; empty isolates wait for the next pass"
            );
            return;
        };
        while self.retire_one() {}
        self.free_retired();
    }

    /// Retire every isolate, housed or not: the pool belongs to a superseded
    /// application generation and must take no new work. Stateless slots
    /// free as their affiliations drop; a slot hosting cells frees once the
    /// last of them has moved to a newer generation, which `may_free`
    /// enforces by refusing a housed isolate.
    pub fn retire_all(&self) {
        let _maintenance = self.maintenance.write().expect("pool poisoned");
        self.retired.store(true, Ordering::Relaxed);
        for slot in self.slots.read().expect("pool poisoned").iter() {
            if !slot.retiring.swap(true, Ordering::Relaxed) {
                tracing::info!(isolate = %slot.heap_id, slot = slot.id, "isolate retiring");
            }
        }
        self.free_retired();
    }

    /// Whether every isolate this pool ever built has been freed. True for a
    /// pool that never grew, so a generation whose scripts took no traffic
    /// drains at once.
    pub fn is_drained(&self) -> bool {
        self.slots
            .read()
            .expect("pool poisoned")
            .iter()
            .all(|slot| slot.worker.try_lock().is_ok_and(|worker| worker.is_none()))
    }

    fn retire_one(&self) -> bool {
        let Some(id) = cellobjects_logic::isolate::retire(&self.load()) else {
            return false;
        };
        let slot = self.get(id);
        if !slot.retiring.swap(true, Ordering::Relaxed) {
            tracing::info!(isolate = %slot.heap_id, slot = id, "isolate retiring");
        }
        true
    }

    fn free_retired(&self) {
        // A retiring isolate takes no new work, so once its counters reach
        // zero nothing can enter it again and its heap can go. `try_lock`
        // rather than blocking: if a turn holds it, it is not drained and
        // this pass has nothing to do.
        for slot in self.slots.read().expect("pool poisoned").iter() {
            if !cellobjects_logic::isolate::may_free(&slot.observe()) {
                continue;
            }
            let Ok(mut worker) = slot.worker.try_lock() else {
                continue;
            };
            if worker.take().is_some() {
                tracing::info!(isolate = %slot.heap_id, slot = slot.id, "isolate freed");
            }
        }
    }

    /// The stateless pool's floor
    /// maintenance, run by its reap loop after every `reap`. First replace a
    /// floor isolate that has served `refresh_period_ms` (see
    /// `cellobjects_logic::isolate::refresh`), then collect the heap of any live
    /// isolate that served a burst and has since been idle for a whole tick.
    ///
    /// Both build or collect on a blocking thread, so a node with one host
    /// thread keeps serving meanwhile. The caller holds the pool for the
    /// duration (one build at most), which can delay dropping a superseded
    /// generation's pool by that long; `replace` installs nothing into a
    /// retired pool.
    pub(crate) async fn maintain_floor(self: &Arc<Self>, refresh_period_ms: u64) {
        self.refresh(refresh_period_ms).await;
        self.settle_idle().await;
    }

    async fn refresh(self: &Arc<Self>, period_ms: u64) {
        if self.retired.load(Ordering::Relaxed) {
            return;
        }
        let shedding = crate::ownership_store::node_is_shedding();
        let Some(id) =
            cellobjects_logic::isolate::refresh(&self.load(), floor_ms(), period_ms, shedding)
        else {
            return;
        };
        let old = self.get(id);
        // An abandoned build that has not returned yet still holds a thread;
        // never start a second one beside it.
        if self.refreshing.swap(true, Ordering::Relaxed) {
            return;
        }
        let build = Arc::new(RefreshBuild {
            state: std::sync::atomic::AtomicU8::new(REFRESH_BUILDING),
            watch: Arc::new(js::BuildWatch::default()),
        });
        tracing::info!(
            event = "isolate_refresh_build_started",
            isolate = %old.heap_id,
            slot = old.id,
            "building a successor for the floor isolate"
        );
        let mut task = {
            let pool = self.clone();
            let replacing = old.clone();
            let build = build.clone();
            tokio::task::spawn_blocking(move || {
                struct Done(Arc<AtomicBool>);
                impl Drop for Done {
                    fn drop(&mut self) {
                        self.0.store(false, Ordering::Relaxed);
                    }
                }
                let _done = Done(pool.refreshing.clone());
                js::with_build_watch(build.watch.clone(), || pool.replace(&replacing, &build))
            })
        };
        let started = std::time::Instant::now();
        let outcome = match tokio::time::timeout(REFRESH_BUILD_SLOW, &mut task).await {
            Ok(outcome) => Some(outcome),
            Err(_) => {
                tracing::warn!(
                    event = "isolate_refresh_build_slow",
                    isolate = %old.heap_id,
                    elapsed_s = started.elapsed().as_secs(),
                    "a refresh build is still running; the old isolate keeps serving"
                );
                let left = REFRESH_BUILD_BOUND.saturating_sub(started.elapsed());
                match tokio::time::timeout(left, &mut task).await {
                    Ok(outcome) => Some(outcome),
                    // Only a build that has not started installing can be
                    // abandoned; one that has finishes in moments.
                    Err(_) => match build.state.compare_exchange(
                        REFRESH_BUILDING,
                        REFRESH_ABANDONED,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => None,
                        Err(_) => Some(task.await),
                    },
                }
            }
        };
        let error = match outcome {
            Some(Ok(Ok(()))) => return,
            Some(Ok(Err(error))) => error,
            Some(Err(join)) => anyhow::anyhow!("refresh task failed: {join}"),
            None => {
                // Stop its top level if that is what still runs; the task
                // then returns, drops what it built and clears `refreshing`.
                // Until it does, no other refresh starts for this pool.
                let terminated = build.watch.stop();
                old.started_ms.store(floor_ms(), Ordering::Relaxed);
                tracing::warn!(
                    event = "isolate_refresh_build_abandoned",
                    isolate = %old.heap_id,
                    slot = old.id,
                    elapsed_s = started.elapsed().as_secs(),
                    terminated,
                    "the old isolate keeps serving; next try in one refresh period"
                );
                return;
            }
        };
        // Try again one period from now, not at every tick: a build that
        // failed once is likely to fail again, and each try costs a compile.
        old.started_ms.store(floor_ms(), Ordering::Relaxed);
        tracing::warn!(
            event = "isolate_refresh_failed",
            isolate = %old.heap_id,
            slot = old.id,
            error = %error,
            "the old isolate keeps serving; next try in one refresh period"
        );
    }

    /// Build a successor to `old` with no lock held, then install it and
    /// retire `old` in one step under the maintenance guard, so admission
    /// sees either the old isolate or the new one, never neither. Runs on
    /// a blocking thread.
    fn replace(&self, old: &Arc<Slot>, build: &RefreshBuild) -> Result<()> {
        let started = std::time::Instant::now();
        let worker = (self.build)()?;
        let build_ms = started.elapsed().as_millis() as u64;
        if build
            .state
            .compare_exchange(
                REFRESH_BUILDING,
                REFRESH_INSTALLING,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_err()
        {
            drop(worker);
            anyhow::bail!("the refresh build was abandoned after {build_ms} ms");
        }
        // `try_write` in a loop, never `write`: std's RwLock queues new
        // readers behind a waiting writer, and a reader here is admission
        // on a tokio worker.
        let deadline = std::time::Instant::now() + REFRESH_LOCK_WAIT;
        let maintenance = loop {
            if let Ok(guard) = self.maintenance.try_write() {
                break guard;
            }
            if std::time::Instant::now() >= deadline {
                drop(worker);
                anyhow::bail!("admission held the pool for {REFRESH_LOCK_WAIT:?}");
            }
            std::thread::sleep(REFRESH_LOCK_RETRY);
        };
        // A deploy superseded this generation while the build ran: its pool
        // takes no new isolate. The worker drops after the guard.
        if self.retired.load(Ordering::Relaxed) {
            drop(maintenance);
            drop(worker);
            return Ok(());
        }
        let new = {
            let mut slots = self.slots.write().expect("pool poisoned");
            self.install(&mut slots, worker)
        };
        if !old.retiring.swap(true, Ordering::Relaxed) {
            tracing::info!(isolate = %old.heap_id, slot = old.id, "isolate retiring");
        }
        tracing::info!(
            event = "isolate_refreshed",
            old = %old.heap_id,
            new = %new.heap_id,
            age_s = floor_ms().saturating_sub(old.started_ms.load(Ordering::Relaxed)) / 1000,
            build_ms,
            "replaced the floor isolate with one built off the request path"
        );
        self.free_retired();
        Ok(())
    }

    /// Collect, once per idle spell, the heap of each live isolate that
    /// served work and then saw no new request for a whole reap interval.
    ///
    /// The floor keeps the last isolate for the life of the generation, and
    /// V8 does not shrink an idle heap by itself: after a burst it held its
    /// high-water mark indefinitely, where upstream's reap freed the whole
    /// heap within 30 s. cellobjects already forces this collection after setup and
    /// when a cell isolate fills (`settle_isolate_heap`).
    async fn settle_idle(&self) {
        let slots: Vec<Arc<Slot>> = self.slots.read().expect("pool poisoned").clone();
        for slot in slots {
            if slot.is_retiring() || slot.cells.load(Ordering::Relaxed) != 0 {
                continue;
            }
            if slot.active.swap(false, Ordering::Relaxed) {
                slot.unsettled.store(true, Ordering::Relaxed);
                continue;
            }
            if !slot.unsettled.load(Ordering::Relaxed) || slot.turns.load(Ordering::Relaxed) != 0 {
                continue;
            }
            let _ = tokio::task::spawn_blocking(move || slot.settle()).await;
        }
    }

    /// Return the current live-isolate count.
    pub fn live(&self) -> usize {
        self.slots
            .read()
            .expect("pool poisoned")
            .iter()
            .filter(|slot| !slot.is_retiring())
            .count()
    }

    /// What the pool holds right now, for `/state`.
    ///
    /// The count an operator of a hibernation-heavy node needs and could
    /// not get: a dormant cell keeps about 160 KB more than its own records
    /// explain (GCE, 2026-09-03), and the one O(cells) structure
    /// that fits is the isolate. `live_empty` is what `reap_empty` retires
    /// on its next pass and `retiring` is what `may_free` still refuses, so
    /// either staying positive across passes names the leak.
    pub fn census(&self) -> PoolCensus {
        let mut census = PoolCensus::default();
        for slot in self.slots.read().expect("pool poisoned").iter() {
            let load = slot.observe();
            census.cells += load.cells;
            census.requests += load.requests;
            census.turns += load.turns;
            // A heap is gone once its worker was taken. A worker a turn
            // holds right now is installed, so a failed `try_lock` counts
            // as a heap and never as freed; its size is unknown this pass.
            // Holding the guard is the permit a turn holds, which is what
            // makes the V8 lock inside `heap_bytes` uncontended.
            match slot.worker.try_lock() {
                Ok(worker) if worker.is_none() => {
                    census.freed += 1;
                    continue;
                }
                Ok(worker) => {
                    if let Some(heap) = worker.as_ref().and_then(js::Worker::heap_bytes) {
                        census.heap_bytes += heap.physical;
                        census.external_bytes += heap.external;
                    }
                }
                Err(_) => {}
            }
            if load.retiring {
                census.retiring += 1;
            } else {
                census.live += 1;
                if load.cells == 0 {
                    census.live_empty += 1;
                }
            }
        }
        census
    }
}

/// The property the whole design rests on: an isolate and everything hanging
/// off it can be reached from any tokio worker. This is what `v8::Locker` and
/// `Send` Globals buy (denoland/rusty_v8#2044, #2045); without them
/// `js::Worker` would not be `Send` and the pool could not exist.
///
/// A compile-time check rather than a comment, because losing it would show
/// up as a confusing error somewhere far away.
const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Pool>();
    assert_send_sync::<Slot>();
    assert_send_sync::<Affiliation>();
};
