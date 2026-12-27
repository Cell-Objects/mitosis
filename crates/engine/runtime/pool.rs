// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

#![allow(clippy::disallowed_methods)]

use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU32; // SHIELD
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::RwLock;

use anyhow::Result;
use cellobjects_engine_logic::isolate::HeapId; // SHIELD
use cellobjects_engine_logic::isolate::IsolateId; // SHIELD
use cellobjects_engine_logic::isolate::IsolateLoad; // SHIELD
use cellobjects_engine_logic::isolate::Placement; // SHIELD
use cellobjects_engine_logic::isolate::PoolLimits; // SHIELD
use cellobjects_engine_logic::isolate::PoolLoad; // SHIELD
use cellobjects_engine_logic::isolate::Refusal; // SHIELD
use futures_util::FutureExt as _;

use crate::js;

mod turnless; // SHIELD
pub(crate) use turnless::Turnless; // SHIELD

pub use crate::engine_api::AdmitError;
pub use crate::engine_api::PoolCensus;

static NEXT_HEAP_ID: AtomicU64 = AtomicU64::new(1);

fn floor_ms() -> u64 {
    floor_ms_at(std::time::Instant::now()) // SHIELD
} // SHIELD

fn floor_ms_at(now: std::time::Instant) -> u64 { // SHIELD
    floor_us_at(now) / 1000 // SHIELD
} // SHIELD

fn floor_us_at(now: std::time::Instant) -> u64 { // SHIELD
    static BASE: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    now.saturating_duration_since(*BASE.get_or_init(std::time::Instant::now)) // SHIELD
        .as_micros() as u64
}

struct Line {
    stood_us: AtomicU64, // SHIELD
    counted_us: AtomicU64, // SHIELD
    most_us: u64, // SHIELD
} // SHIELD

impl Line { // SHIELD
    fn new(behind_ms: u64) -> Self { // SHIELD
        Self { // SHIELD
            stood_us: AtomicU64::new(0), // SHIELD
            counted_us: AtomicU64::new(floor_us_at(std::time::Instant::now())), // SHIELD
            most_us: behind_ms.saturating_mul(1_250), // SHIELD
        } // SHIELD
    } // SHIELD

    fn inherit(&self) { // SHIELD
        self.stood_us.store(self.most_us / 5 * 3, Ordering::Relaxed); // SHIELD
    } // SHIELD

    fn count(&self, now: std::time::Instant, line: bool) { // SHIELD
        if self.most_us == 0 { // SHIELD
            return; // SHIELD
        } // SHIELD
        let now_us = floor_us_at(now); // SHIELD
        let from_us = self.counted_us.fetch_max(now_us, Ordering::Relaxed); // SHIELD
        let after = |before| Some(self.after(before, now_us, from_us, line)); // SHIELD
        let _ = self // SHIELD
            .stood_us // SHIELD
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, after); // SHIELD
    } // SHIELD

    fn stood_ms(&self, line: bool) -> u64 { // SHIELD
        let before = self.stood_us.load(Ordering::Relaxed); // SHIELD
        let from_us = self.counted_us.load(Ordering::Relaxed); // SHIELD
        let now_us = floor_us_at(std::time::Instant::now()); // SHIELD
        self.after(before, now_us, from_us, line) / 1000 // SHIELD
    } // SHIELD

    fn after(&self, before: u64, now_us: u64, from_us: u64, line: bool) -> u64 { // SHIELD
        let spent = now_us.saturating_sub(from_us); // SHIELD
        cellobjects_engine_logic::isolate::stood(before, spent, line, self.most_us) // SHIELD
    } // SHIELD
} // SHIELD

const INSTALL_LOCK_WAIT: std::time::Duration = std::time::Duration::from_secs(2); // SHIELD
const INSTALL_LOCK_RETRY: std::time::Duration = std::time::Duration::from_millis(5); // SHIELD
const BUILD_SLOW: std::time::Duration = std::time::Duration::from_secs(30); // SHIELD
const BUILD_BOUND: std::time::Duration = std::time::Duration::from_secs(120); // SHIELD
const GROW_RETRY_MS: u64 = 30_000; // SHIELD
const LOOK_AROUND: std::time::Duration = std::time::Duration::from_millis(500); // SHIELD

#[derive(Clone)]
enum Order {
    First,
    Line,
    Refresh(Arc<Slot>), // SHIELD
} // SHIELD

impl Order { // SHIELD
    fn why(&self) -> &'static str { // SHIELD
        match self {
            Order::First => "requests have none", // SHIELD
            Order::Line => "the line stands", // SHIELD
            Order::Refresh(_) => "the floor isolate served its period", // SHIELD
        } // SHIELD
    } // SHIELD

    fn event(&self, [first, line, refresh]: [&'static str; 3]) -> &'static str { // SHIELD
        match self { // SHIELD
            Order::First => first, // SHIELD
            Order::Line => line, // SHIELD
            Order::Refresh(_) => refresh, // SHIELD
        } // SHIELD
    } // SHIELD

    fn old(&self) -> Option<&Arc<Slot>> { // SHIELD
        match self { // SHIELD
            Order::Refresh(old) => Some(old), // SHIELD
            Order::First | Order::Line => None, // SHIELD
        }
    }
}

#[derive(Default)]
struct Building { // SHIELD
    waiting: Vec<Waits>, // SHIELD
} // SHIELD

fn somebody_waits(building: &Option<Building>) -> bool { // SHIELD
    building.as_ref().is_some_and(|building| !building.waiting.is_empty()) // SHIELD
} // SHIELD

struct Waits { // SHIELD
    placed: bool, // SHIELD
    tell: tokio::sync::oneshot::Sender<Built>, // SHIELD
} // SHIELD

enum Built { // SHIELD
    Here(Affiliation), // SHIELD
    AskAgain, // SHIELD
    Failed(Arc<str>),
}

struct BuildEntry { // SHIELD
    pool: Arc<Pool>, // SHIELD
    order: Order, // SHIELD
    open: bool, // SHIELD
} // SHIELD

impl BuildEntry { // SHIELD
    fn close(&mut self) -> Vec<Waits> { // SHIELD
        if !std::mem::replace(&mut self.open, false) { // SHIELD
            return Vec::new();
        }
        self.pool.not_again_soon(&self.order); // SHIELD
        let ended = self.pool.building.lock().expect("pool poisoned").take(); // SHIELD
        ended.map(|building| building.waiting).unwrap_or_default() // SHIELD
    } // SHIELD
} // SHIELD

impl Drop for BuildEntry { // SHIELD
    fn drop(&mut self) {
        drop(self.close()); // SHIELD
    } // SHIELD
} // SHIELD

struct BuildState { // SHIELD
    state: std::sync::atomic::AtomicU8,
    watch: Arc<js::BuildWatch>,
}

const BUILDING: u8 = 0; // SHIELD
const INSTALLING: u8 = 1; // SHIELD
const ABANDONED: u8 = 2; // SHIELD

fn next_heap_id() -> HeapId {
    let value = NEXT_HEAP_ID
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
            value.checked_add(1)
        })
        .expect("V8 heap identity space exhausted");
    HeapId::new(value)
}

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

struct Waiting<'a>(&'a TurnScheduler, tokio::sync::oneshot::Receiver<()>); // SHIELD

impl Drop for Waiting<'_> { // SHIELD
    fn drop(&mut self) {
        self.1.close(); // SHIELD
        if self.1.try_recv().is_ok() { // SHIELD
            self.0.release();
        }
    }
}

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
            let mut waiting = Waiting(self, receive); // SHIELD
            let _ = (&mut waiting.1).await; // SHIELD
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

pub struct Slot {
    pub id: IsolateId,
    me: std::sync::Weak<Slot>,
    pub(crate) heap_id: HeapId, // SHIELD
    worker: tokio::sync::Mutex<Option<js::Worker>>,
    isolate: Mutex<js::IsolateTurns>, // SHIELD
    turn_scheduler: TurnScheduler,
    app_waits: crate::AppWaits, // SHIELD
    trace_occupancy: AtomicBool, // SHIELD
    queue_producers: Mutex<std::collections::HashMap<String, usize>>,
    turns: AtomicUsize,
    requests: AtomicUsize,
    freed: Arc<tokio::sync::Notify>,
    left: tokio::sync::Notify, // SHIELD
    turned: tokio::sync::Notify, // SHIELD
    reclaim: Option<Arc<tokio::sync::Notify>>,
    cells: AtomicUsize,
    adopted_cells: AtomicUsize,
    full_with: AtomicUsize, // SHIELD
    full_at_ms: AtomicU64, // SHIELD
    looks_later: AtomicBool, // SHIELD
    sockets: AtomicUsize, // SHIELD
    retiring: AtomicBool,
    condemned: AtomicBool, // SHIELD
    replaced: Arc<AtomicBool>, // SHIELD
    started_ms: AtomicU64,
    active: AtomicBool,
    unsettled: AtomicBool,
    settled_heap: AtomicU64,
    rebuild: Option<Build>, // SHIELD
    renewal: Mutex<Option<Renewal>>, // SHIELD
    line: Line, // SHIELD
    began_ms: AtomicU64, // SHIELD
    held_us: AtomicU64, // SHIELD
    held_at_reap: AtomicU64, // SHIELD
    busy_permille: AtomicU32, // SHIELD
} // SHIELD

pub(crate) type Renewal = futures_util::future::Shared<futures_util::future::BoxFuture<'static, std::result::Result<(), Arc<str>>>>; // SHIELD

thread_local! {
    static CURRENT_SLOT: std::cell::RefCell<Option<std::sync::Weak<Slot>>> =
        const { std::cell::RefCell::new(None) };
}

pub(crate) fn current_slot() -> Option<Arc<Slot>> {
    CURRENT_SLOT.with_borrow(|slot| slot.as_ref().and_then(std::sync::Weak::upgrade))
}

pub fn trace_turn_scope(scope: &str) -> bool { // SHIELD
    static CELL: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new(); // SHIELD
    CELL.get_or_init(|| std::env::var("CELLOBJECTS_TRACE_TURN_CELL").ok()) // SHIELD
        .as_deref() // SHIELD
        == Some(scope) // SHIELD
        && tracing::enabled!(target: "cotrace::js", tracing::Level::INFO) // SHIELD
} // SHIELD

pub fn trace_worker_turns() -> bool { // SHIELD
    trace_turn_scope("@worker") // SHIELD
}

impl Slot {


    fn observe(&self) -> IsolateLoad {
        let turns = self.turns.load(Ordering::Acquire); // SHIELD
        let cells = self.cells.load(Ordering::Relaxed); // SHIELD
        let full_with = self.full_with.load(Ordering::Relaxed); // SHIELD
        IsolateLoad {
            turns,
            requests: self.requests.load(Ordering::Relaxed),
            cells,
            crowded: full_with > 0 // SHIELD
                && cellobjects_engine_logic::isolate::crowded(cells, full_with, floor_ms().saturating_sub(self.full_at_ms.load(Ordering::Relaxed))), // SHIELD
            retiring: self.retiring.load(Ordering::Relaxed),
            sockets: self.sockets.load(Ordering::Relaxed), // SHIELD
            started_ms: self.started_ms.load(Ordering::Relaxed),
            stood_ms: self.line.stood_ms(turns > 1), // SHIELD
            began_ms: self.began_ms.load(Ordering::Relaxed), // SHIELD
            busy_permille: self.busy_permille.load(Ordering::Relaxed), // SHIELD
        } // SHIELD
    } // SHIELD

    fn measure_busy(&self, interval: std::time::Duration) { // SHIELD
        let held = self.held_us.load(Ordering::Relaxed); // SHIELD
        let before = self.held_at_reap.swap(held, Ordering::Relaxed); // SHIELD
        let interval = (interval.as_micros() as u64).max(1); // SHIELD
        let permille = held.saturating_sub(before).saturating_mul(1000) / interval; // SHIELD
        self.busy_permille // SHIELD
            .store(permille.min(1000) as u32, Ordering::Relaxed); // SHIELD
    }

    pub async fn turn<T>(&self, f: impl FnOnce(&mut js::Worker) -> T) -> T {
        let done = self.turn_in(TurnLane::Stateless, "other", None, None, f); // SHIELD
        done.await.unwrap_or_else(|| self.is_gone()) // SHIELD
    } // SHIELD

    pub(crate) async fn turn_if_there<T>( // SHIELD
        &self,
        f: impl FnOnce(&mut js::Worker) -> T, // SHIELD
    ) -> Option<T> { // SHIELD
        self.turn_in(TurnLane::Stateless, "other", None, None, f) // SHIELD
            .await // SHIELD
    } // SHIELD

    fn is_gone(&self) -> ! { // SHIELD
        panic!("entered isolate {} after it was freed", self.id) // SHIELD
    } // SHIELD

    pub(crate) async fn turn_worker<T>( // SHIELD
        &self, // SHIELD
        caller: Option<js::RequestId>, // SHIELD
        kind: &'static str,
        op: Option<u64>, // SHIELD
        f: impl FnOnce(&mut js::Worker) -> T, // SHIELD
    ) -> T { // SHIELD
        let Some(caller) = caller else { // SHIELD
            return self.turn(f).await; // SHIELD
        }; // SHIELD
        self.trace_occupancy.store(true, Ordering::Relaxed); // SHIELD
        self.turn_in(TurnLane::Stateless, kind, None, Some((caller, op)), f) // SHIELD
            .await // SHIELD
            .unwrap_or_else(|| self.is_gone()) // SHIELD
    } // SHIELD

    pub(crate) async fn turn_continuation<T>( // SHIELD
        &self,
        scope: &str,
        kind: &'static str,
        f: impl FnOnce(&mut js::Worker) -> T, // SHIELD
    ) -> T {
        self.turn_in(TurnLane::Stateless, kind, Some(scope), None, f) // SHIELD
            .await // SHIELD
            .unwrap_or_else(|| self.is_gone()) // SHIELD
    }

    pub async fn turn_cell<T>(&self, scope: &str, f: impl FnOnce(&mut js::Worker) -> T) -> T {
        if trace_turn_scope(scope) { // SHIELD
            self.trace_occupancy.store(true, Ordering::Relaxed); // SHIELD
        } // SHIELD
        self.turn_in(
            TurnLane::Cell(scope.to_string()),
            "cell_entry", // SHIELD
            Some(scope), // SHIELD
            None, // SHIELD
            f, // SHIELD
        ) // SHIELD
        .await // SHIELD
        .unwrap_or_else(|| self.is_gone()) // SHIELD
    } // SHIELD

    pub(crate) async fn end_cut_instance(&self, scope: &str) { // SHIELD
        let lane = TurnLane::Cell(scope.to_string()); // SHIELD
        self.turn_in(lane, "cut", Some(scope), None, |worker| worker.end_cut_instance(scope)) // SHIELD
            .await; // SHIELD
        self.ring_turned(); // SHIELD
    }

    async fn turn_in<T>(
        &self,
        lane: TurnLane,
        kind: &'static str,
        scope: Option<&str>, // SHIELD
        worker_request: Option<(js::RequestId, Option<u64>)>, // SHIELD
        f: impl FnOnce(&mut js::Worker) -> T, // SHIELD
    ) -> Option<T> { // SHIELD
        struct Counted<'a>(&'a Slot);
        impl Drop for Counted<'_> {
            fn drop(&mut self) {
                self.0.turns.fetch_sub(1, Ordering::Relaxed);
            }
        }
        turnless::assert_none_is_polled(); // SHIELD
        let trace = self.trace_occupancy.load(Ordering::Relaxed); // SHIELD
        let asked = std::time::Instant::now(); // SHIELD
        let queued = trace.then_some(asked); // SHIELD
        if self.turns.load(Ordering::Relaxed) < 2 { // SHIELD
            self.line.count(asked, false); // SHIELD
        } // SHIELD
        let outstanding = self.turns.fetch_add(1, Ordering::Release) + 1; // SHIELD
        let _turn = Counted(self);
        let _scheduled = self.turn_scheduler.acquire(lane.clone()).await;
        let scheduled = queued.map(|_| std::time::Instant::now()); // SHIELD
        let mut worker = self.worker.lock().await;
        let locked = queued.map(|_| std::time::Instant::now()); // SHIELD
        let worker = worker.as_mut()?; // SHIELD
        let previous = CURRENT_SLOT.replace(Some(self.me.clone()));
        let sql_probe = trace.then(crate::storage::TurnSqlProbe::start); // SHIELD
        let cpu_start = trace.then(js::platform_thread_cpu_nanos).flatten(); // SHIELD
        let started = std::time::Instant::now();
        self.began_ms // SHIELD
            .store(floor_ms_at(started).max(1), Ordering::Relaxed); // SHIELD
        let result = f(worker);
        self.look_at_memory(worker); // SHIELD
        self.began_ms.store(0, Ordering::Relaxed); // SHIELD
        CURRENT_SLOT.set(previous);
        let ended = std::time::Instant::now(); // SHIELD
        self.line // SHIELD
            .count(ended, self.turns.load(Ordering::Acquire) > 1); // SHIELD
        let held_us = ended.duration_since(started).as_micros() as u64; // SHIELD
        self.held_us.fetch_add(held_us, Ordering::Relaxed); // SHIELD
        if let (Some(queued), Some(scheduled), Some(locked), Some(sql_probe)) = // SHIELD
            (queued, scheduled, locked, sql_probe) // SHIELD
        { // SHIELD
            let cpu_us = cpu_start // SHIELD
                .and_then(|t| js::platform_thread_cpu_nanos()?.checked_sub(t)) // SHIELD
                .map(|ns| ns / 1000); // SHIELD
            let sql = sql_probe.stats(); // SHIELD
            let lane_kind = match lane { // SHIELD
                TurnLane::Stateless => "stateless", // SHIELD
                TurnLane::Cell(_) => "cell", // SHIELD
            }; // SHIELD
            let cell_class = scope // SHIELD
                .and_then(|s| s.split_once(':')) // SHIELD
                .map(|(class, _)| class); // SHIELD
            tracing::info!(target: "cotrace::js", ev = "isolate.turn.completed", // SHIELD
                cpu_us, sql_calls = sql.cursor_start.calls + sql.cursor_next.calls + sql.transaction.calls, // SHIELD
                sql_us = (sql.cursor_start.elapsed + sql.cursor_next.elapsed + sql.transaction.elapsed).as_micros() as u64, // SHIELD
                cursor_start_calls = sql.cursor_start.calls, cursor_start_us = sql.cursor_start.elapsed.as_micros() as u64, // SHIELD
                cursor_next_calls = sql.cursor_next.calls, cursor_next_us = sql.cursor_next.elapsed.as_micros() as u64, // SHIELD
                transaction_calls = sql.transaction.calls, transaction_us = sql.transaction.elapsed.as_micros() as u64, // SHIELD
                caller = worker_request.map(|(caller, _)| caller), native_op = worker_request.and_then(|(_, op)| op), // SHIELD
                heap = %self.heap_id, kind, selected_cell = scope.is_some_and(trace_turn_scope), // SHIELD
                lane = lane_kind, cell_class, outstanding, // SHIELD
                scheduler_us = scheduled.duration_since(queued).as_micros() as u64, // SHIELD
                worker_lock_us = locked.duration_since(scheduled).as_micros() as u64, // SHIELD
                setup_us = started.duration_since(locked).as_micros() as u64, // SHIELD
                wait_us = started.duration_since(queued).as_micros() as u64, held_us); // SHIELD
        } // SHIELD
        Some(result) // SHIELD
    } // SHIELD

    fn look_at_memory(&self, worker: &mut js::Worker) { // SHIELD
        let most = match worker.look_at_memory() { // SHIELD
            js::Memory::Fine => return, // SHIELD
            js::Memory::NotLooked => return self.look_later(), // SHIELD
            js::Memory::Full { most } => most, // SHIELD
        }; // SHIELD
        if self.rebuild.is_none() { // SHIELD
            self.condemn("its memory is full"); // SHIELD
            if most { // SHIELD
                tracing::warn!(isolate = %self.heap_id, slot = self.id, "isolate full, its requests end"); // SHIELD
                worker.give_up(); // SHIELD
            } // SHIELD
            return; // SHIELD
        } // SHIELD
        let cells = self.cells.load(Ordering::Relaxed); // SHIELD
        self.full_at_ms.store(floor_ms(), Ordering::Relaxed); // SHIELD
        self.full_with.store(cells, Ordering::Relaxed); // SHIELD
        tracing::warn!(isolate = %self.heap_id, slot = self.id, cells, "isolate full, everything in it is reset"); // SHIELD
        worker.give_up(); // SHIELD
        self.close_worker_sockets(); // SHIELD
        drop(self.renewal()); // SHIELD
    } // SHIELD

    fn look_later(&self) { // SHIELD
        if self.looks_later.swap(true, Ordering::Relaxed) { // SHIELD
            return;
        }
        let me = self.me.clone(); // SHIELD
        tokio::spawn(async move {
            tokio::time::sleep(js::HEAP_GC_NUDGE_INTERVAL).await; // SHIELD
            let Some(slot) = me.upgrade() else { return }; // SHIELD
            let mut worker = slot.worker.lock().await; // SHIELD
            slot.looks_later.store(false, Ordering::Relaxed); // SHIELD
            if let Some(worker) = worker.as_mut() { // SHIELD
                slot.look_at_memory(worker); // SHIELD
            } // SHIELD
        }); // SHIELD
    } // SHIELD

    pub(crate) fn isolate(&self) -> js::IsolateTurns { // SHIELD
        self.isolate.lock().expect("slot isolate poisoned").clone() // SHIELD
    } // SHIELD

    pub(crate) fn renewal(&self) -> Option<Renewal> { // SHIELD
        let build = self.rebuild.clone()?; // SHIELD
        let me = self.me.upgrade()?; // SHIELD
        let mut renewal = self.renewal.lock().expect("slot renewal poisoned"); // SHIELD
        let renewal = renewal.get_or_insert_with(|| { // SHIELD
            let holds = me.affiliate(); // SHIELD
            let task = tokio::spawn(async move { holds.slot().renew(build).await }); // SHIELD
            async move { task.await.unwrap_or_else(|panicked| Err(panicked.to_string().into())) }.boxed().shared() // SHIELD
        }); // SHIELD
        Some(renewal.clone()) // SHIELD
    } // SHIELD

    fn renewal_is_over(&self) { // SHIELD
        *self.renewal.lock().expect("slot renewal poisoned") = None; // SHIELD
    } // SHIELD

    async fn renew(&self, build: Build) -> std::result::Result<(), Arc<str>> { // SHIELD
        const LOOK: std::time::Duration = std::time::Duration::from_millis(10); // SHIELD
        const AGAIN: std::time::Duration = std::time::Duration::from_secs(1); // SHIELD
        const BUILDS: u32 = 3; // SHIELD
        let began = std::time::Instant::now(); // SHIELD
        let mut builds = 0; // SHIELD
        let mut fresh = loop { // SHIELD
            let build = build.clone();
            let error = match tokio::task::spawn_blocking(move || build()).await { // SHIELD
                Ok(Ok(worker)) => break Some(worker), // SHIELD
                Ok(Err(error)) => error, // SHIELD
                Err(panicked) => panicked.into(), // SHIELD
            }; // SHIELD
            builds += 1; // SHIELD
            tracing::error!(event = "isolate_not_renewed", isolate = %self.heap_id, builds, error = %format!("{error:#}"), "no new isolate, and its objects wait"); // SHIELD
            let leaves = self.cells.load(Ordering::Relaxed) == 0 && (self.is_retiring() || self.is_replaced()); // SHIELD
            if builds == BUILDS || leaves { // SHIELD
                self.renewal_is_over(); // SHIELD
                return Err(format!("{error:#}").into()); // SHIELD
            } // SHIELD
            crate::asyncrt::sleep(AGAIN).await; // SHIELD
        }; // SHIELD
        let heap = fresh.as_ref().and_then(|worker| worker.heap_bytes()); // SHIELD
        let old = loop { // SHIELD
            let left = self.left.notified(); // SHIELD
            let old = self // SHIELD
                .turn(|worker| {
                    if worker.has_events() { // SHIELD
                        return None; // SHIELD
                    } // SHIELD
                    let old = worker.make_way_for(fresh.take()?); // SHIELD
                    *self.isolate.lock().expect("slot isolate poisoned") = worker.turns(); // SHIELD
                    self.settled_heap.store(heap.map_or(0, |heap| heap.physical), Ordering::Relaxed); // SHIELD
                    self.renewal_is_over(); // SHIELD
                    Some(old) // SHIELD
                }) // SHIELD
                .await; // SHIELD
            if let Some(old) = old { // SHIELD
                break old; // SHIELD
            } // SHIELD
            let _ = tokio::time::timeout(LOOK, left).await; // SHIELD
        }; // SHIELD
        tracing::info!(isolate = %self.heap_id, slot = self.id, took_ms = began.elapsed().as_millis() as u64, "isolate renewed"); // SHIELD
        drop(tokio::task::spawn_blocking(move || drop(old))); // SHIELD
        Ok(())
    }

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

    pub fn affiliate(self: &Arc<Self>) -> Affiliation {
        self.request_comes(); // SHIELD
        Affiliation { // SHIELD
            slot: self.clone(),
            moved: false, // SHIELD
        } // SHIELD
    } // SHIELD

    fn request_comes(&self) { // SHIELD
        self.requests.fetch_add(1, Ordering::Relaxed);
        self.active.store(true, Ordering::Relaxed);
    }

    fn request_leaves(&self) { // SHIELD
        self.requests.fetch_sub(1, Ordering::Relaxed); // SHIELD
        self.left.notify_waiters(); // SHIELD
        if self.is_retiring() || self.is_replaced() { // SHIELD
            if let Some(reclaim) = &self.reclaim {
                reclaim.notify_one();
            }
        }
    }

    pub(crate) fn alone(&self) -> bool { // SHIELD
        self.requests.load(Ordering::Relaxed) <= 1 && self.cells.load(Ordering::Relaxed) == 0 // SHIELD
    } // SHIELD

    pub(crate) fn request_left(&self) -> tokio::sync::futures::Notified<'_> { // SHIELD
        self.left.notified() // SHIELD
    } // SHIELD

    pub(crate) fn ring_turned(&self) { // SHIELD
        self.turned.notify_waiters(); // SHIELD
    } // SHIELD

    pub(crate) fn turn_ended(&self) -> tokio::sync::futures::Notified<'_> { // SHIELD
        self.turned.notified() // SHIELD
    }

    pub(crate) fn loaded_worker(worker: js::Worker, build: Build) -> Arc<Self> { // SHIELD
        Self::standalone(worker, Some(build)) // SHIELD
    } // SHIELD


    fn standalone(worker: js::Worker, rebuild: Option<Build>) -> Arc<Self> { // SHIELD
        let app_waits = worker.app_waits(); // SHIELD
        let isolate = Mutex::new(worker.turns()); // SHIELD
        Arc::new_cyclic(|me| Slot {
            me: me.clone(),
            id: 0,
            heap_id: next_heap_id(),
            worker: tokio::sync::Mutex::new(Some(worker)),
            isolate,
            turn_scheduler: TurnScheduler::default(),
            app_waits,
            trace_occupancy: AtomicBool::new(false), // SHIELD
            queue_producers: Mutex::new(std::collections::HashMap::new()),
            turns: AtomicUsize::new(0),
            requests: AtomicUsize::new(0),
            freed: Arc::new(tokio::sync::Notify::new()),
            left: tokio::sync::Notify::new(), // SHIELD
            turned: tokio::sync::Notify::new(), // SHIELD
            reclaim: None,
            cells: AtomicUsize::new(0),
            adopted_cells: AtomicUsize::new(0),
            full_with: AtomicUsize::new(0), // SHIELD
            looks_later: AtomicBool::new(false), // SHIELD
            full_at_ms: AtomicU64::new(0), // SHIELD
            sockets: AtomicUsize::new(0), // SHIELD
            retiring: AtomicBool::new(false),
            condemned: AtomicBool::new(false), // SHIELD
            replaced: Arc::default(), // SHIELD
            started_ms: AtomicU64::new(0),
            active: AtomicBool::new(false),
            unsettled: AtomicBool::new(false),
            settled_heap: AtomicU64::new(0),
            rebuild,
            renewal: Mutex::new(None), // SHIELD
            line: Line::new(0), // SHIELD
            began_ms: AtomicU64::new(0), // SHIELD
            held_us: AtomicU64::new(0), // SHIELD
            held_at_reap: AtomicU64::new(0), // SHIELD
            busy_permille: AtomicU32::new(0), // SHIELD
        }) // SHIELD
    } // SHIELD

    pub(crate) fn app_waits(&self) -> crate::AppWaits { // SHIELD
        self.app_waits // SHIELD
    }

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

    pub(crate) fn is_replaced(&self) -> bool { // SHIELD
        self.replaced.load(Ordering::Relaxed) // SHIELD
    }

    pub(crate) fn condemn(&self, reason: &str) -> bool {
        let Some(reclaim) = &self.reclaim else {
            return false;
        };
        self.condemned.store(true, Ordering::Relaxed); // SHIELD
        if !self.retiring.swap(true, Ordering::Relaxed) {
            tracing::warn!(isolate = %self.heap_id, slot = self.id, reason, "isolate condemned");
        }
        self.close_worker_sockets(); // SHIELD
        reclaim.notify_one();
        true
    }

    fn close_worker_sockets(&self) { // SHIELD
        if self.sockets.load(Ordering::Relaxed) > 0 { // SHIELD
            if let Some(condemned) = CONDEMNED.get() { // SHIELD
                condemned(self.heap_id); // SHIELD
            } // SHIELD
        } // SHIELD
    } // SHIELD

    pub(crate) fn is_condemned(&self) -> bool { // SHIELD
        self.condemned.load(Ordering::Relaxed) // SHIELD
    } // SHIELD

    pub fn hold_worker_socket(self: &Arc<Self>) -> WorkerSocketHold { // SHIELD
        self.sockets.fetch_add(1, Ordering::Relaxed); // SHIELD
        self.freed.notify_one(); // SHIELD
        WorkerSocketHold(self.clone()) // SHIELD
    }

    pub fn heap_id(&self) -> HeapId {
        self.heap_id
    }

    pub(crate) fn collect_for_places(&self) { // SHIELD
        if let Ok(mut worker) = self.worker.try_lock() { // SHIELD
            if let Some(worker) = worker.as_mut() { // SHIELD
                worker.collect_for_places(); // SHIELD
                self.look_at_memory(worker); // SHIELD
            } // SHIELD
        } // SHIELD
    }

    fn settle(&self) {
        let Ok(mut worker) = self.worker.try_lock() else {
            return;
        };
        let Some(worker) = worker.as_mut() else {
            return;
        };
        let Some(before) = worker.heap_bytes() else {
            return;
        };
        self.unsettled.store(false, Ordering::Relaxed);
        let baseline = self.settled_heap.load(Ordering::Relaxed);
        if !cellobjects_engine_logic::isolate::settle_due(baseline, before.physical) { // SHIELD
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
        if !cellobjects_engine_logic::isolate::may_free(&load) || load.cells != 0 { // SHIELD
            return false;
        }
        self.worker.try_lock().is_ok_and(|worker| worker.is_none())
    }
}

pub struct WorkerSocketHold(Arc<Slot>); // SHIELD

impl WorkerSocketHold { // SHIELD
    pub fn isolate_sockets(&self) -> usize { // SHIELD
        self.0.sockets.load(Ordering::Relaxed) // SHIELD
    }

    pub fn heap_id(&self) -> HeapId {
        self.0.heap_id // SHIELD
    } // SHIELD
} // SHIELD

impl Drop for WorkerSocketHold { // SHIELD
    fn drop(&mut self) {
        self.0.sockets.fetch_sub(1, Ordering::Relaxed); // SHIELD
    }
}

static CONDEMNED: std::sync::OnceLock<Box<dyn Fn(HeapId) + Send + Sync>> = // SHIELD
    std::sync::OnceLock::new();

pub fn on_condemned_worker_sockets(hook: Box<dyn Fn(HeapId) + Send + Sync>) { // SHIELD
    let _ = CONDEMNED.set(hook); // SHIELD
} // SHIELD

pub struct Affiliation { // SHIELD
    slot: Arc<Slot>,
    moved: bool,
}

impl Affiliation {
    pub fn slot(&self) -> &Arc<Slot> {
        &self.slot
    }

    fn move_to(&mut self, slot: &Arc<Slot>) { // SHIELD
        slot.request_comes(); // SHIELD
        std::mem::replace(&mut self.slot, slot.clone()).request_leaves(); // SHIELD
        self.moved = true; // SHIELD
    }
}

impl Drop for Affiliation {
    fn drop(&mut self) {
        self.slot.request_leaves(); // SHIELD
        self.slot.freed.notify_one(); // SHIELD
    }
}

pub struct Residency {
    slot: Arc<Slot>,
    max_cells: usize,
    adopted: bool,
}

impl Residency {
    pub fn slot(&self) -> &Arc<Slot> {
        &self.slot
    }

    pub(crate) async fn adopt(
        mut self,
        cell: &str,
        storage: js::CellStorage<'_>,
    ) -> Result<(Self, cellobjects_engine_logic::wake::AlarmSnapshot)> { // SHIELD
        anyhow::ensure!(!self.adopted, "cell residency already adopted");
        let slot = self.slot.clone();
        let alarm = slot
            .turn(
                |worker| -> Result<cellobjects_engine_logic::wake::AlarmSnapshot> { // SHIELD
                    let alarm = worker.own_cell(cell, Some(storage))?;
                    self.adopted = true;
                    let adopted = slot.adopted_cells.fetch_add(1, Ordering::Relaxed) + 1;
                    debug_assert!(adopted <= self.max_cells);
                    if adopted == self.max_cells {
                        worker.settle_heap();
                    }
                    Ok(alarm)
                },
            )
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

pub(crate) type Build = Arc<dyn Fn() -> Result<js::Worker> + Send + Sync>; // SHIELD

pub struct Pool {
    slots: RwLock<Vec<Arc<Slot>>>,
    limits: PoolLimits,
    build: Build,
    renews: bool, // SHIELD
    freed: Arc<tokio::sync::Notify>,
    reclaim: Arc<tokio::sync::Notify>,
    admission_wait: std::time::Duration,
    retired: Arc<AtomicBool>, // SHIELD
    keeps_last: AtomicBool, // SHIELD
    maintenance: RwLock<()>,
    building: Mutex<Option<Building>>, // SHIELD
    grow_after_ms: AtomicU64, // SHIELD
    refusal_told_ms: AtomicU64, // SHIELD
    grown: tokio::sync::Notify, // SHIELD
    needed_ms: AtomicU64, // SHIELD
    reaped_ms: AtomicU64, // SHIELD
}

impl Pool {
    pub fn new(limits: PoolLimits, admission_wait: std::time::Duration, build: Build) -> Self {
        Pool {
            slots: RwLock::new(Vec::new()),
            limits,
            build,
            renews: false, // SHIELD
            freed: Arc::new(tokio::sync::Notify::new()),
            reclaim: Arc::new(tokio::sync::Notify::new()),
            admission_wait,
            retired: Arc::default(), // SHIELD
            keeps_last: AtomicBool::new(false), // SHIELD
            maintenance: RwLock::new(()),
            building: Mutex::new(None), // SHIELD
            grow_after_ms: AtomicU64::new(0), // SHIELD
            refusal_told_ms: AtomicU64::new(0), // SHIELD
            grown: tokio::sync::Notify::new(), // SHIELD
            needed_ms: AtomicU64::new(floor_ms()), // SHIELD
            reaped_ms: AtomicU64::new(floor_ms()), // SHIELD
        } // SHIELD
    } // SHIELD

    pub fn of_cells(limits: PoolLimits, admission_wait: std::time::Duration, build: Build) -> Self { // SHIELD
        Pool { renews: true, ..Self::new(limits, admission_wait, build) } // SHIELD
    }

    fn load(&self) -> PoolLoad {
        let slots = self.slots.read().expect("pool poisoned");
        PoolLoad {
            isolates: slots.iter().map(|s| s.observe()).collect(),
            limits: self.limits,
            now_ms: floor_ms(), // SHIELD
            needed_ms: self.needed_ms.load(Ordering::Relaxed), // SHIELD
        } // SHIELD
    }

    fn get(&self, id: IsolateId) -> Arc<Slot> {
        self.slots.read().expect("pool poisoned")[id].clone()
    }

    fn grow(&self) -> Result<Arc<Slot>> {
        let worker = (self.build)()?;
        let mut slots = self.slots.write().expect("pool poisoned");
        Ok(self.install(&mut slots, worker))
    }

    fn install(&self, slots: &mut Vec<Arc<Slot>>, worker: js::Worker) -> Arc<Slot> {
        let reusable = slots.iter().position(|slot| slot.is_reusable());
        let id = reusable.unwrap_or(slots.len());
        let built_heap = worker.heap_bytes().map_or(0, |heap| heap.physical);
        let heap_id = next_heap_id();
        let app_waits = worker.app_waits(); // SHIELD
        let isolate = Mutex::new(worker.turns()); // SHIELD
        let slot = Arc::new_cyclic(|me| Slot {
            me: me.clone(),
            id,
            heap_id,
            worker: tokio::sync::Mutex::new(Some(worker)),
            isolate,
            turn_scheduler: TurnScheduler::default(),
            app_waits,
            trace_occupancy: AtomicBool::new(false), // SHIELD
            queue_producers: Mutex::new(std::collections::HashMap::new()),
            turns: AtomicUsize::new(0),
            requests: AtomicUsize::new(0),
            freed: self.freed.clone(),
            left: tokio::sync::Notify::new(), // SHIELD
            turned: tokio::sync::Notify::new(), // SHIELD
            reclaim: Some(self.reclaim.clone()),
            cells: AtomicUsize::new(0),
            adopted_cells: AtomicUsize::new(0),
            full_with: AtomicUsize::new(0), // SHIELD
            looks_later: AtomicBool::new(false), // SHIELD
            full_at_ms: AtomicU64::new(0), // SHIELD
            sockets: AtomicUsize::new(0), // SHIELD
            retiring: AtomicBool::new(false),
            condemned: AtomicBool::new(false), // SHIELD
            replaced: self.retired.clone(), // SHIELD
            started_ms: AtomicU64::new(floor_ms()),
            active: AtomicBool::new(false),
            unsettled: AtomicBool::new(false),
            settled_heap: AtomicU64::new(built_heap),
            rebuild: self.renews.then(|| self.build.clone()), // SHIELD
            renewal: Mutex::new(None), // SHIELD
            line: Line::new(self.limits.behind_ms), // SHIELD
            began_ms: AtomicU64::new(0), // SHIELD
            held_us: AtomicU64::new(0), // SHIELD
            held_at_reap: AtomicU64::new(0), // SHIELD
            busy_permille: AtomicU32::new(0), // SHIELD
        });
        if let Some(id) = reusable {
            slots[id] = slot.clone();
        } else {
            slots.push(slot.clone());
        }
        tracing::info!(isolate = %heap_id, slot = id, total = slots.len(), "isolate started");
        slot
    }

    pub fn warm(&self) -> Result<()> {
        self.grow()?; // SHIELD
        Ok(()) // SHIELD
    } // SHIELD

    fn admit(&self, shedding: bool) -> Result<Option<(Affiliation, bool)>, Refusal> { // SHIELD
        let (_shared, _alone); // SHIELD
        if self.limits.max_requests.is_some() {
            _alone = self.maintenance.write().expect("pool poisoned"); // SHIELD
        } else { // SHIELD
            _shared = self.maintenance.read().expect("pool poisoned"); // SHIELD
        } // SHIELD
        let load = self.load(); // SHIELD
        Ok( // SHIELD
            match cellobjects_engine_logic::isolate::admit(&load, shedding)? { // SHIELD
                Placement::Existing(id) => Some(( // SHIELD
                    self.get(id).affiliate(), // SHIELD
                    cellobjects_engine_logic::isolate::grow_due(&load, shedding), // SHIELD
                )), // SHIELD
                Placement::Grow => None, // SHIELD
            }, // SHIELD
        ) // SHIELD
    } // SHIELD

    pub async fn admit_or_wait( // SHIELD
        self: &Arc<Self>,
        shedding: bool,
    ) -> Result<Affiliation, AdmitError> { // SHIELD
        let deadline =
            || crate::asyncrt::mono_ms().saturating_add(self.admission_wait.as_millis() as u64);
        let mut deadline_ms = deadline(); // SHIELD
        loop {
            let freed = self.freed.notified();
            match self.admit(shedding) {
                Ok(Some((affiliation, grow))) => { // SHIELD
                    if grow { // SHIELD
                        self.grow_if_due(shedding); // SHIELD
                    } // SHIELD
                    return Ok(affiliation); // SHIELD
                } // SHIELD
                Ok(None) => match self.first_isolate(false).await { // SHIELD
                    Built::Here(affiliation) => return Ok(affiliation), // SHIELD
                    Built::AskAgain => deadline_ms = deadline(), // SHIELD
                    Built::Failed(error) => { // SHIELD
                        return Err(AdmitError::Build(anyhow::anyhow!("{error}"))); // SHIELD
                    } // SHIELD
                }, // SHIELD
                Err(Refusal::NodeFull) => { // SHIELD
                    tokio::pin!(freed);
                    crate::asyncrt::select_biased! {
                        "a slot freed in the same instant as the deadline goes to the caller";
                        _ = &mut freed => {},
                        _ = crate::asyncrt::sleep_until(deadline_ms) => {
                            return Err(AdmitError::Refused(Refusal::NodeFull));
                        }
                    }
                }
                Err(refused) => return Err(AdmitError::Refused(refused)), // SHIELD
            } // SHIELD
        } // SHIELD
    } // SHIELD

    async fn first_isolate(self: &Arc<Self>, placed: bool) -> Built { // SHIELD
        let (tell, receive) = tokio::sync::oneshot::channel(); // SHIELD
        let waits = Waits { placed, tell }; // SHIELD
        let entry = { // SHIELD
            let mut building = self.building.lock().expect("pool poisoned"); // SHIELD
            match building.as_mut() { // SHIELD
                Some(building) => { // SHIELD
                    building.waiting.push(waits); // SHIELD
                    None // SHIELD
                } // SHIELD
                None => { // SHIELD
                    if self.load().isolates.iter().any(|slot| !slot.retiring) { // SHIELD
                        return Built::AskAgain; // SHIELD
                    } // SHIELD
                    *building = Some(Building { // SHIELD
                        waiting: vec![waits], // SHIELD
                    }); // SHIELD
                    Some(self.entry(Order::First)) // SHIELD
                } // SHIELD
            } // SHIELD
        }; // SHIELD
        if let Some(entry) = entry {
            tokio::spawn(self.clone().build_beside(entry)); // SHIELD
        } // SHIELD
        match tokio::time::timeout(BUILD_BOUND, receive).await { // SHIELD
            Ok(Ok(built)) => built, // SHIELD
            Ok(Err(_)) => Built::Failed("its build ended without an answer".into()), // SHIELD
            Err(_) => Built::Failed(format!("it was not built in {BUILD_BOUND:?}").into()), // SHIELD
        } // SHIELD
    } // SHIELD

    fn grow_if_due(self: &Arc<Self>, shedding: bool) { // SHIELD
        let mut building = self.building.lock().expect("pool poisoned"); // SHIELD
        let load = self.load(); // SHIELD
        if building.is_some() || !cellobjects_engine_logic::isolate::line_stands(&load) { // SHIELD
            return; // SHIELD
        } // SHIELD
        let refused = if load.now_ms < self.grow_after_ms.load(Ordering::Relaxed) { // SHIELD
            Some("the last build failed") // SHIELD
        } else if cellobjects_engine_logic::isolate::grow_due(&load, shedding) { // SHIELD
            None // SHIELD
        } else if shedding { // SHIELD
            Some("the node is short of memory") // SHIELD
        } else { // SHIELD
            Some("it has all it may have") // SHIELD
        }; // SHIELD
        self.tell_of_the_line(&load, refused); // SHIELD
        if refused.is_some() { // SHIELD
            return; // SHIELD
        } // SHIELD
        *building = Some(Building::default()); // SHIELD
        drop(building); // SHIELD
        let entry = self.entry(Order::Line); // SHIELD
        tokio::spawn(self.clone().build_beside(entry)); // SHIELD
    } // SHIELD

    fn tell_of_the_line(&self, load: &PoolLoad, refused: Option<&'static str>) { // SHIELD
        if refused.is_some() { // SHIELD
            let told = self.refusal_told_ms.load(Ordering::Relaxed); // SHIELD
            if load.now_ms < told { // SHIELD
                return; // SHIELD
            } // SHIELD
            self.refusal_told_ms // SHIELD
                .store(load.now_ms + GROW_RETRY_MS, Ordering::Relaxed); // SHIELD
        } // SHIELD
        let all = || load.isolates.iter(); // SHIELD
        let since = |ms: u64| load.now_ms.saturating_sub(ms); // SHIELD
        let waiting: usize = all().map(|l| l.turns.saturating_sub(1)).sum(); // SHIELD
        let stood_ms = all().filter(|l| l.turns > 1).map(|l| l.stood_ms); // SHIELD
        let runs_ms = all().filter(|l| l.began_ms > 0).map(|l| since(l.began_ms)); // SHIELD
        tracing::info!(
            event = "isolate_line_stands", // SHIELD
            isolates = all().filter(|isolate| !isolate.retiring).count(), // SHIELD
            waiting, // SHIELD
            stood_ms = stood_ms.max(), // SHIELD
            longest_turn_runs_ms = runs_ms.max(), // SHIELD
            refused, // SHIELD
            "requests wait, and no isolate begins them" // SHIELD
        ); // SHIELD
    } // SHIELD

    fn entry(self: &Arc<Self>, order: Order) -> BuildEntry { // SHIELD
        BuildEntry { // SHIELD
            pool: self.clone(), // SHIELD
            order, // SHIELD
            open: true, // SHIELD
        } // SHIELD
    } // SHIELD

    pub(crate) async fn better_place(self: &Arc<Self>, place: &mut Affiliation) { // SHIELD
        if place.moved { // SHIELD
            tokio::time::sleep(LOOK_AROUND).await; // SHIELD
        } // SHIELD
        loop { // SHIELD
            let grown = self.grown.notified(); // SHIELD
            tokio::pin!(grown); // SHIELD
            grown.as_mut().enable(); // SHIELD
            { // SHIELD
                let _shared = self.maintenance.read().expect("pool poisoned"); // SHIELD
                let here = place.slot().id; // SHIELD
                if let Some(id) = cellobjects_engine_logic::isolate::move_to(&self.load(), here) { // SHIELD
                    return place.move_to(&self.get(id)); // SHIELD
                } // SHIELD
            } // SHIELD
            self.grow_if_due(crate::host_services::node_is_shedding()); // SHIELD
            let _ = tokio::time::timeout(LOOK_AROUND, grown).await; // SHIELD
        } // SHIELD
    } // SHIELD

    pub(crate) async fn leave_condemned(self: &Arc<Self>, place: &mut Affiliation) -> bool { // SHIELD
        loop { // SHIELD
            { // SHIELD
                let _shared = self.maintenance.read().expect("pool poisoned"); // SHIELD
                if let Placement::Existing(id) = // SHIELD
                    cellobjects_engine_logic::isolate::place(&self.load()) // SHIELD
                { // SHIELD
                    place.move_to(&self.get(id)); // SHIELD
                    return true; // SHIELD
                } // SHIELD
            } // SHIELD
            match self.first_isolate(true).await { // SHIELD
                Built::Here(new) => { // SHIELD
                    *place = new; // SHIELD
                    return true; // SHIELD
                } // SHIELD
                Built::AskAgain => {} // SHIELD
                Built::Failed(_) => return false, // SHIELD
            }
        }
    }

    pub fn place_cell(&self) -> Result<Residency> {
        let _maintenance = self.maintenance.write().expect("pool poisoned");
        let placement = cellobjects_engine_logic::isolate::place_cell(&self.load()); // SHIELD
        let slot = match placement { // SHIELD
            Placement::Existing(id) => self.get(id), // SHIELD
            Placement::Grow => self.grow()?, // SHIELD
        }; // SHIELD
        Ok(slot.house(self.limits.max_cells)) // SHIELD
    }

    pub fn reap(&self) {
        self.reap_as(crate::host_services::node_is_shedding()); // SHIELD
    } // SHIELD

    fn reap_as(&self, shedding: bool) { // SHIELD
        let Ok(_maintenance) = self.maintenance.try_write() else {
            return;
        };
        let now = floor_ms(); // SHIELD
        let interval = now.saturating_sub(self.reaped_ms.swap(now, Ordering::Relaxed)); // SHIELD
        for slot in self.slots.read().expect("pool poisoned").iter() {
            slot.measure_busy(std::time::Duration::from_millis(interval)); // SHIELD
        } // SHIELD
        if cellobjects_engine_logic::isolate::needs_every_isolate(&self.load()) { // SHIELD
            self.needed_ms.store(now, Ordering::Relaxed); // SHIELD
        } // SHIELD
        while self.retire_one(shedding) && shedding {} // SHIELD
        self.free_retired(shedding); // SHIELD
    }

    pub(crate) fn reclaim_bell(&self) -> Arc<tokio::sync::Notify> {
        self.reclaim.clone()
    }

    pub(crate) fn free_drained(&self) -> bool {
        let Ok(_maintenance) = self.maintenance.try_write() else {
            return false;
        };
        self.free_retired(crate::host_services::node_is_shedding()); // SHIELD
        true
    }

    pub fn reap_empty(&self) {
        let Ok(_maintenance) = self.maintenance.try_write() else {
            tracing::debug!(
                event = "isolate_reap_skipped",
                "a cell start holds the pool; empty isolates wait for the next pass"
            );
            return;
        };
        while self.retire_one(false) {} // SHIELD
        self.free_retired(crate::host_services::node_is_shedding()); // SHIELD
    } // SHIELD

    pub fn retire_all(&self, keeps_last: bool) { // SHIELD
        let _maintenance = self.maintenance.write().expect("pool poisoned");
        self.keeps_last.store(keeps_last, Ordering::Relaxed); // SHIELD
        self.retired.store(true, Ordering::Relaxed);
        for slot in self.slots.read().expect("pool poisoned").iter() {
            if !slot.is_retiring() { // SHIELD
                tracing::info!(isolate = %slot.heap_id, slot = slot.id, "isolate retiring");
            }
        }
        self.free_retired(crate::host_services::node_is_shedding()); // SHIELD
    } // SHIELD

    pub(crate) fn is_idle(&self) -> bool { // SHIELD
        let building = self.building.lock().expect("pool poisoned"); // SHIELD
        if somebody_waits(&building) { // SHIELD
            return false;
        }
        let slots = self.slots.read().expect("pool poisoned");
        slots.iter().map(|slot| slot.observe()).all(|load| load.turns == 0 && load.requests == 0 && load.cells == 0) // SHIELD
    } // SHIELD

    pub(crate) fn let_last_go(&self) { // SHIELD
        self.keeps_last.store(false, Ordering::Relaxed); // SHIELD
        self.free_drained(); // SHIELD
    }

    pub fn is_drained(&self) -> bool {
        let building = self.building.lock().expect("pool poisoned"); // SHIELD
        if somebody_waits(&building) { // SHIELD
            return false;
        }
        self.slots
            .read()
            .expect("pool poisoned")
            .iter()
            .all(|slot| slot.worker.try_lock().is_ok_and(|worker| worker.is_none()))
    }

    fn retire_one(&self, shedding: bool) -> bool { // SHIELD
        let Some(id) = cellobjects_engine_logic::isolate::retire(&self.load(), shedding) else { // SHIELD
            return false;
        };
        let slot = self.get(id);
        if !slot.retiring.swap(true, Ordering::Relaxed) {
            tracing::info!(isolate = %slot.heap_id, slot = id, "isolate retiring");
        }
        true
    }

    fn free_retired(&self, shedding: bool) { // SHIELD
        let retired = self.retired.load(Ordering::Relaxed); // SHIELD
        let keeps_last = self.keeps_last.load(Ordering::Relaxed); // SHIELD
        let mut load = self.load(); // SHIELD
        for slot in self.slots.read().expect("pool poisoned").iter() {
            let kept = || cellobjects_engine_logic::isolate::is_kept(&load, slot.id, keeps_last, shedding); // SHIELD
            let goes = slot.is_retiring() || retired && !kept(); // SHIELD
            let now = IsolateLoad { retiring: goes, ..slot.observe() }; // SHIELD
            if !cellobjects_engine_logic::isolate::may_free(&now) { // SHIELD
                continue;
            }
            let Ok(mut worker) = slot.worker.try_lock() else {
                continue;
            };
            slot.retiring.store(true, Ordering::Relaxed); // SHIELD
            load.isolates[slot.id].retiring = true; // SHIELD
            if worker.take().is_some() {
                tracing::info!(isolate = %slot.heap_id, slot = slot.id, "isolate freed");
            }
        }
    }

    pub(crate) async fn maintain_floor(self: &Arc<Self>, refresh_period_ms: u64) {
        self.refresh(refresh_period_ms).await;
        self.settle_idle().await;
    }

    async fn refresh(self: &Arc<Self>, period_ms: u64) {
        if self.retired.load(Ordering::Relaxed) {
            return;
        }
        let shedding = crate::host_services::node_is_shedding(); // SHIELD
        let entry = { // SHIELD
            let mut building = self.building.lock().expect("pool poisoned"); // SHIELD
            if building.is_some() { // SHIELD
                return; // SHIELD
            } // SHIELD
            let due = // SHIELD
                cellobjects_engine_logic::isolate::refresh(&self.load(), period_ms, shedding); // SHIELD
            let Some(id) = due else { // SHIELD
                return; // SHIELD
            }; // SHIELD
            *building = Some(Building::default()); // SHIELD
            self.entry(Order::Refresh(self.get(id))) // SHIELD
        }; // SHIELD
        self.clone().build_beside(entry).await; // SHIELD
    } // SHIELD

    async fn build_beside(self: Arc<Self>, entry: BuildEntry) { // SHIELD
        let order = entry.order.clone(); // SHIELD
        let build = Arc::new(BuildState { // SHIELD
            state: std::sync::atomic::AtomicU8::new(BUILDING), // SHIELD
            watch: Arc::new(js::BuildWatch::default()),
        });
        let old = order.old().map(|old| tracing::field::display(old.heap_id)); // SHIELD
        tracing::info!(
            event = order.event([ // SHIELD
                "isolate_first_build_started", // SHIELD
                "isolate_growth_build_started", // SHIELD
                "isolate_refresh_build_started", // SHIELD
            ]), // SHIELD
            isolate = old, // SHIELD
            why = order.why(), // SHIELD
            "building an isolate beside the requests" // SHIELD
        );
        let mut task = {
            let pool = self.clone();
            let order = order.clone(); // SHIELD
            let build = build.clone();
            tokio::task::spawn_blocking(move || {
                let mut entry = entry; // SHIELD
                let done = js::with_build_watch(build.watch.clone(), || { // SHIELD
                    pool.build_and_install(&order, &build, &mut entry) // SHIELD
                }); // SHIELD
                if let Err(error) = &done { // SHIELD
                    let error: Arc<str> = format!("{error:#}").into(); // SHIELD
                    for waits in entry.close() { // SHIELD
                        let _ = waits.tell.send(Built::Failed(error.clone())); // SHIELD
                    } // SHIELD
                } // SHIELD
                done // SHIELD
            })
        };
        let started = std::time::Instant::now();
        let outcome = match tokio::time::timeout(BUILD_SLOW, &mut task).await { // SHIELD
            Ok(outcome) => Some(outcome),
            Err(_) => {
                tracing::warn!(
                    event = order.event([ // SHIELD
                        "isolate_first_build_slow", // SHIELD
                        "isolate_growth_build_slow", // SHIELD
                        "isolate_refresh_build_slow", // SHIELD
                    ]), // SHIELD
                    isolate = old, // SHIELD
                    elapsed_s = started.elapsed().as_secs(),
                    "a build is still running; the isolates there are keep serving" // SHIELD
                ); // SHIELD
                let left = BUILD_BOUND.saturating_sub(started.elapsed()); // SHIELD
                match tokio::time::timeout(left, &mut task).await {
                    Ok(outcome) => Some(outcome),
                    Err(_) => match build.state.compare_exchange(
                        BUILDING,
                        ABANDONED,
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
            Some(Err(join)) => anyhow::anyhow!("build task failed: {join}"), // SHIELD
            None => { // SHIELD
                self.not_again_soon(&order); // SHIELD
                let terminated = build.watch.stop();
                let waiting = match self.building.lock().expect("pool poisoned").as_mut() { // SHIELD
                    Some(building) => std::mem::take(&mut building.waiting), // SHIELD
                    None => Vec::new(),
                };
                for waits in waiting { // SHIELD
                    let _ = waits.tell.send(Built::Failed( // SHIELD
                        format!("it was not built in {BUILD_BOUND:?}").into(), // SHIELD
                    )); // SHIELD
                } // SHIELD
                tracing::warn!(
                    event = order.event([ // SHIELD
                        "isolate_first_build_abandoned", // SHIELD
                        "isolate_growth_build_abandoned", // SHIELD
                        "isolate_refresh_build_abandoned", // SHIELD
                    ]), // SHIELD
                    isolate = old, // SHIELD
                    elapsed_s = started.elapsed().as_secs(),
                    terminated,
                    "the isolates there are keep serving" // SHIELD
                ); // SHIELD
                return; // SHIELD
            } // SHIELD
        }; // SHIELD
        tracing::warn!(
            event = order.event([ // SHIELD
                "isolate_first_build_failed", // SHIELD
                "isolate_growth_failed", // SHIELD
                "isolate_refresh_failed", // SHIELD
            ]), // SHIELD
            isolate = old, // SHIELD
            error = %error,
            "the isolates there are keep serving" // SHIELD
        ); // SHIELD
    } // SHIELD

    fn not_again_soon(&self, order: &Order) { // SHIELD
        match order { // SHIELD
            Order::First => {} // SHIELD
            Order::Line => self // SHIELD
                .grow_after_ms // SHIELD
                .store(floor_ms() + GROW_RETRY_MS, Ordering::Relaxed), // SHIELD
            Order::Refresh(old) => old.started_ms.store(floor_ms(), Ordering::Relaxed), // SHIELD
        } // SHIELD
    } // SHIELD

    fn build_and_install( // SHIELD
        &self, // SHIELD
        order: &Order, // SHIELD
        build: &BuildState, // SHIELD
        entry: &mut BuildEntry, // SHIELD
    ) -> Result<()> {
        let started = std::time::Instant::now();
        let worker = (self.build)()?;
        let build_ms = started.elapsed().as_millis() as u64;
        if build
            .state
            .compare_exchange(BUILDING, INSTALLING, Ordering::AcqRel, Ordering::Acquire) // SHIELD
            .is_err()
        {
            drop(worker);
            anyhow::bail!("the build was abandoned after {build_ms} ms"); // SHIELD
        }
        let deadline = std::time::Instant::now() + INSTALL_LOCK_WAIT; // SHIELD
        let maintenance = loop {
            if let Ok(guard) = self.maintenance.try_write() {
                break guard;
            }
            if std::time::Instant::now() >= deadline {
                drop(worker);
                anyhow::bail!("admission held the pool for {INSTALL_LOCK_WAIT:?}"); // SHIELD
            } // SHIELD
            std::thread::sleep(INSTALL_LOCK_RETRY); // SHIELD
        }; // SHIELD
        let mut building = self.building.lock().expect("pool poisoned"); // SHIELD
        let waiting = building // SHIELD
            .take() // SHIELD
            .map(|building| building.waiting) // SHIELD
            .unwrap_or_default();
        entry.open = false; // SHIELD
        if self.retired.load(Ordering::Relaxed)
            && waiting.is_empty() // SHIELD
            && !cellobjects_engine_logic::isolate::line_stands(&self.load()) // SHIELD
        { // SHIELD
            drop(building); // SHIELD
            drop(maintenance);
            drop(worker);
            tracing::info!(
                event = order.event([ // SHIELD
                    "isolate_first_build_dropped", // SHIELD
                    "isolate_growth_build_dropped", // SHIELD
                    "isolate_refresh_build_dropped", // SHIELD
                ]), // SHIELD
                build_ms, // SHIELD
                "a deployment superseded this one while an isolate was built" // SHIELD
            );
            return Ok(());
        }
        let new = {
            let mut slots = self.slots.write().expect("pool poisoned");
            self.install(&mut slots, worker)
        };
        if let Order::Line = order { // SHIELD
            new.line.inherit(); // SHIELD
        } // SHIELD
        drop(building); // SHIELD
        let mut held = cellobjects_engine_logic::isolate::requests_held(&self.load()); // SHIELD
        let answered = waiting.len(); // SHIELD
        for Waits { placed, tell } in waiting { // SHIELD
            let full = self.limits.max_requests.is_some_and(|max| held >= max); // SHIELD
            let built = if full && !placed { // SHIELD
                Built::AskAgain // SHIELD
            } else { // SHIELD
                held += usize::from(!placed); // SHIELD
                Built::Here(new.affiliate()) // SHIELD
            }; // SHIELD
            let _ = tell.send(built); // SHIELD
        } // SHIELD
        match order { // SHIELD
            Order::Refresh(old) => { // SHIELD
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
            }
            Order::First | Order::Line => { // SHIELD
                self.needed_ms.store(floor_ms(), Ordering::Relaxed); // SHIELD
                tracing::info!(
                    event = order.event(["isolate_first_built", "isolate_grown", ""]), // SHIELD
                    new = %new.heap_id,
                    answered,
                    build_ms,
                    "added an isolate built off the request path" // SHIELD
                ); // SHIELD
            } // SHIELD
        } // SHIELD
        self.free_retired(crate::host_services::node_is_shedding()); // SHIELD
        drop(maintenance);
        self.grown.notify_waiters(); // SHIELD
        Ok(())
    }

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

    pub fn census(&self) -> PoolCensus {
        let mut census = PoolCensus::default();
        for slot in self.slots.read().expect("pool poisoned").iter() {
            let load = slot.observe();
            census.cells += load.cells;
            census.requests += load.requests;
            census.turns += load.turns;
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
            if load.retiring || self.retired.load(Ordering::Relaxed) { // SHIELD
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

const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Pool>();
    assert_send_sync::<Slot>();
    assert_send_sync::<Affiliation>();
};
