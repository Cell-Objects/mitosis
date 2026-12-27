// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

#![allow(clippy::disallowed_methods)]

use crate::asyncrt;
use crate::generation::{Generation, GenerationId};
use crate::js::{self, CellJob, CellStorage, HttpResponse, Worker, WorkerConfig};

pub use crate::engine_api::admission_wait;
pub use crate::engine_api::AlarmObserver;
pub use crate::engine_api::RuntimeFetch;
pub use crate::engine_api::RuntimeOptions;
use anyhow::{anyhow, Context};
use futures_util::StreamExt as _;
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const REAP_INTERVAL: Duration = Duration::from_secs(30);

const BEHIND_MS: u64 = 2_000; // SHIELD

const KEEP_MS: u64 = 5 * 60_000; // SHIELD

fn stateless_refresh_ms() -> u64 {
    crate::env_vars::stateless_refresh_s()
        .expect("validated stateless refresh period")
        .saturating_mul(1000)
}

const RECLAIM_RETRY: Duration = Duration::from_millis(10);

const CANCELLATION_TICK: Duration = Duration::from_millis(10);
pub const DEFAULT_MAX_CELL_REQUESTS: usize = 64;

#[doc(hidden)]
pub struct RequestCancellationLifetime {
    request_id: js::RequestId,
    finished: Mutex<bool>,
    retirement: tokio::sync::Notify, // SHIELD
    caller_left: std::sync::OnceLock<Instant>, // SHIELD
    body_done: std::sync::OnceLock<Instant>, // SHIELD
    stopping: AtomicBool, // SHIELD
    stopped: tokio::sync::Notify, // SHIELD
    run_ended: AtomicBool, // SHIELD
    begins: tokio::sync::watch::Sender<bool>, // SHIELD
    socket: Mutex<SocketLife>, // SHIELD
    loader: Option<Arc<RequestCancellationLifetime>>, // SHIELD
    loaded: Mutex<Vec<Arc<RequestCancellationLifetime>>>, // SHIELD
} // SHIELD

static LIFETIMES: Mutex<BTreeMap<js::RequestId, std::sync::Weak<RequestCancellationLifetime>>> = // SHIELD
    Mutex::new(BTreeMap::new()); // SHIELD

impl Drop for RequestCancellationLifetime { // SHIELD
    fn drop(&mut self) {
        LIFETIMES.lock().expect("lifetimes poisoned").remove(&self.request_id); // SHIELD
    }
}

#[derive(Clone, Copy)]
enum SocketLife { // SHIELD
    None, // SHIELD
    Open, // SHIELD
    Ended(Instant), // SHIELD
}

impl RequestCancellationLifetime {
    #[doc(hidden)]
    pub fn stateless() -> Arc<Self> {
        Self::from_request_id(js::next_request_id())
    }

    fn from_request_id(request_id: js::RequestId) -> Arc<Self> {
        Self::new(request_id, None) // SHIELD
    } // SHIELD

    pub(crate) fn of_loaded_code(request: Option<js::RequestId>) -> Arc<Self> { // SHIELD
        let loader = request.and_then(Self::named); // SHIELD
        let event = Self::new(js::next_request_id(), loader.clone()); // SHIELD
        if let Some(loader) = loader { // SHIELD
            loader.loaded.lock().expect("loaded events poisoned").push(event.clone()); // SHIELD
            if loader.is_stopping() { // SHIELD
                event.publish_abort_for_shutdown(); // SHIELD
            } // SHIELD
        } // SHIELD
        event // SHIELD
    } // SHIELD

    #[doc(hidden)]
    pub fn named(request_id: js::RequestId) -> Option<Arc<Self>> { // SHIELD
        LIFETIMES.lock().expect("lifetimes poisoned").get(&request_id)?.upgrade() // SHIELD
    }

    #[doc(hidden)]
    pub fn loader(&self) -> Option<js::RequestId> { // SHIELD
        Some(self.loader.as_ref()?.request_id) // SHIELD
    } // SHIELD

    fn new(request_id: js::RequestId, loader: Option<Arc<Self>>) -> Arc<Self> { // SHIELD
        let lifetime = Arc::new(Self { // SHIELD
            request_id,
            finished: Mutex::new(false),
            retirement: tokio::sync::Notify::new(), // SHIELD
            caller_left: std::sync::OnceLock::new(), // SHIELD
            body_done: std::sync::OnceLock::new(), // SHIELD
            stopping: AtomicBool::new(false), // SHIELD
            stopped: tokio::sync::Notify::new(), // SHIELD
            run_ended: AtomicBool::new(false), // SHIELD
            begins: tokio::sync::watch::Sender::new(false), // SHIELD
            socket: Mutex::new(SocketLife::None), // SHIELD
            loader, // SHIELD
            loaded: Mutex::default(), // SHIELD
        }); // SHIELD
        LIFETIMES // SHIELD
            .lock() // SHIELD
            .expect("lifetimes poisoned") // SHIELD
            .insert(request_id, Arc::downgrade(&lifetime)); // SHIELD
        lifetime
    }

    #[doc(hidden)]
    pub fn socket_opened(&self) { // SHIELD
        *self.socket.lock().expect("request socket poisoned") = SocketLife::Open; // SHIELD
    } // SHIELD

    #[doc(hidden)]
    pub fn socket_ended(&self) { // SHIELD
        let mut socket = self.socket.lock().expect("request socket poisoned"); // SHIELD
        if matches!(*socket, SocketLife::Open) { // SHIELD
            *socket = SocketLife::Ended(Instant::now()); // SHIELD
        }
    }

    #[doc(hidden)]
    pub async fn retired(&self) { // SHIELD
        loop { // SHIELD
            let mut retirement = std::pin::pin!(self.retirement.notified()); // SHIELD
            retirement.as_mut().enable(); // SHIELD
            let finished = *self // SHIELD
                .finished
                .lock()
                .expect("request cancellation lifetime poisoned");
            if finished && self.loaded.lock().expect("loaded events poisoned").is_empty() { // SHIELD
                return; // SHIELD
            } // SHIELD
            retirement.await; // SHIELD
        }
    }


    #[doc(hidden)]
    pub fn request_id(&self) -> js::RequestId {
        self.request_id
    }

    #[doc(hidden)]
    pub fn publish_abort(&self) {
        let finished = self
            .finished
            .lock()
            .expect("request cancellation lifetime poisoned");
        if !*finished {
            js::abort_request(self.request_id);
        }
    }

    #[doc(hidden)]
    pub fn publish_disconnect(&self) { // SHIELD
        let finished = self
            .finished
            .lock()
            .expect("request cancellation lifetime poisoned");
        if !*finished {
            let _ = self.caller_left.set(Instant::now()); // SHIELD
            js::signal_disconnect(self.request_id); // SHIELD
        } // SHIELD
    } // SHIELD

    fn caller_left(&self) -> Option<Instant> { // SHIELD
        self.caller_left.get().copied() // SHIELD
    }

    #[doc(hidden)]
    pub fn body_delivered(&self) { // SHIELD
        let _ = self.body_done.set(Instant::now()); // SHIELD
    } // SHIELD

    fn unwaited_since(&self) -> Option<Instant> { // SHIELD
        match *self.socket.lock().expect("request socket poisoned") { // SHIELD
            SocketLife::None => {} // SHIELD
            SocketLife::Open => return None, // SHIELD
            SocketLife::Ended(at) => return Some(at), // SHIELD
        } // SHIELD
        [self.body_done.get().copied(), self.caller_left()] // SHIELD
            .into_iter()
            .flatten()
            .min()
    }

    #[doc(hidden)]
    pub fn publish_abort_for_shutdown(&self) { // SHIELD
        let finished = self
            .finished
            .lock()
            .expect("request cancellation lifetime poisoned");
        if !*finished {
            self.stopping.store(true, Ordering::Release); // SHIELD
            self.stopped.notify_waiters(); // SHIELD
            js::abort_request_for_shutdown(self.request_id); // SHIELD
            js::stop_event_soon(self.request_id); // SHIELD
        } // SHIELD
        drop(finished); // SHIELD
        self.stop_loaded_code(); // SHIELD
    } // SHIELD

    fn stop_loaded_code(&self) { // SHIELD
        let loaded = self.loaded.lock().expect("loaded events poisoned").clone(); // SHIELD
        for event in loaded { // SHIELD
            event.publish_abort_for_shutdown(); // SHIELD
        }
    }

    #[doc(hidden)]
    pub fn run_was_ended(&self) -> bool { // SHIELD
        self.run_ended.load(Ordering::Acquire) // SHIELD
    } // SHIELD

    fn end_run(&self) { // SHIELD
        if !self.run_ended.swap(true, Ordering::AcqRel) { // SHIELD
            self.stop_loaded_code(); // SHIELD
        }
    }

    #[doc(hidden)]
    pub async fn begun(&self) { // SHIELD
        let _ = self.begins.subscribe().wait_for(|begun| *begun).await; // SHIELD
    } // SHIELD

    pub(crate) fn is_stopping(&self) -> bool { // SHIELD
        self.stopping.load(Ordering::Acquire) // SHIELD
    } // SHIELD

    async fn stopping(&self) { // SHIELD
        let mut stopped = std::pin::pin!(self.stopped.notified()); // SHIELD
        stopped.as_mut().enable(); // SHIELD
        if !self.is_stopping() { // SHIELD
            stopped.await; // SHIELD
        }
    }

    pub(crate) fn finish(&self) {
        let mut finished = self
            .finished
            .lock()
            .expect("request cancellation lifetime poisoned");
        js::clear_request_cancellation(self.request_id);
        *finished = true;
        self.retirement.notify_waiters(); // SHIELD
        if let Some(loader) = &self.loader { // SHIELD
            let mut loaded = loader.loaded.lock().expect("loaded events poisoned"); // SHIELD
            loaded.retain(|event| event.request_id != self.request_id); // SHIELD
            loader.retirement.notify_waiters(); // SHIELD
        }
    }

    #[doc(hidden)]
    pub fn drive_job( // SHIELD
        self: Arc<Self>,
        slot: Arc<crate::pool::Slot>,
        mut job: crate::WorkerJob,
    ) -> impl std::future::Future<Output = ()> + Send + 'static {
        match &mut job { // SHIELD
            crate::WorkerJob::Fetch { request_id: id, .. } | crate::WorkerJob::Rpc { host_request: id, .. } => { // SHIELD
                *id = Some(self.request_id); // SHIELD
            } // SHIELD
            crate::WorkerJob::Queue { .. } => {} // SHIELD
        }
        let job = StatelessWorkerJob {
            job,
            cancellation: RequestCancellationGuard::shared(self),
        };
        drive_affiliated(slot.affiliate(), job, None, None)
    }
}

struct StatelessWorkerJob {
    job: crate::WorkerJob,
    cancellation: RequestCancellationGuard,
}

impl StatelessWorkerJob {
    fn fetch(
        entrypoint: Option<crate::WorkerFetchEntrypoint>,
        url: String,
        method: String,
        body: js::RequestBody,
        headers: Vec<(String, String)>,
        cancellation: RequestCancellationGuard,
        reply: tokio::sync::oneshot::Sender<anyhow::Result<HttpResponse>>,
    ) -> Self {
        let request_id = cancellation
            .lifetime()
            .map(|lifetime| lifetime.request_id());
        Self {
            job: crate::WorkerJob::Fetch {
                queued_at: Instant::now(),
                entrypoint,
                invocation_limits: None,
                url,
                method,
                body,
                headers,
                request_id,
                tail_report: None,
                reply,
            },
            cancellation,
        }
    }
}

fn stateless_fetch_job_factory(
    entrypoint: Option<crate::WorkerFetchEntrypoint>,
    url: String,
    method: String,
    body: js::RequestBody,
    headers: Vec<(String, String)>,
    cancellation: Option<Arc<RequestCancellationLifetime>>,
) -> impl FnOnce(tokio::sync::oneshot::Sender<anyhow::Result<HttpResponse>>) -> StatelessWorkerJob {
    let cancellation = RequestCancellationGuard::new(cancellation);
    move |reply| {
        StatelessWorkerJob::fetch(entrypoint, url, method, body, headers, cancellation, reply)
    }
}

struct RequestCancellationGuard(Option<Arc<RequestCancellationLifetime>>);

impl RequestCancellationGuard {
    fn new(lifetime: Option<Arc<RequestCancellationLifetime>>) -> Self {
        Self(lifetime)
    }

    fn shared(lifetime: Arc<RequestCancellationLifetime>) -> Self {
        Self::new(Some(lifetime))
    }

    fn lifetime(&self) -> Option<&Arc<RequestCancellationLifetime>> {
        self.0.as_ref()
    }
}

impl Drop for RequestCancellationGuard {
    fn drop(&mut self) {
        if let Some(lifetime) = &self.0 {
            lifetime.finish();
        }
    }
}

async fn drive_with_request_cancellation(
    driving: impl std::future::Future<Output = ()> + Send + 'static,
    cancellation: RequestCancellationGuard,
) {
    let _request_cancellation = cancellation;
    driving.await;
}

pub fn pool_limits() -> cellobjects_engine_logic::isolate::PoolLimits { // SHIELD
    const GROW_AT: usize = 2;
    const SHRINK_UNDER: usize = 1;
    const MAX_CELLS_PER_ISOLATE: usize = 32;
    let cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4);
    cellobjects_engine_logic::isolate::PoolLimits { // SHIELD
        grow_at: GROW_AT,
        shrink_under: SHRINK_UNDER,
        behind_ms: 0, // SHIELD
        keep_ms: 0, // SHIELD
        min_live: 0,
        max_stateless: env_usize("CELLOBJECTS_MAX_STATELESS_ISOLATES").unwrap_or(cores.max(2)), // SHIELD
        max_requests: env_usize("CELLOBJECTS_MAX_REQUESTS"),
        max_cells: MAX_CELLS_PER_ISOLATE,
    }
}

fn env_usize(name: &str) -> Option<usize> {
    crate::env_vars::positive(name).expect("validated positive runtime limit")
}

#[derive(Clone)]
#[doc(hidden)]
pub struct StatelessRuntime {
    pub node: Arc<str>,
    pub region: Arc<str>,
    pub isolates: Arc<crate::pool::Pool>,
}

#[derive(Clone, Copy)]
#[doc(hidden)]
pub enum StatelessVerb {
    Fetch,
    Rpc,
    Queue,
}

impl StatelessVerb {
    fn task_died(self, error: tokio::task::JoinError) -> anyhow::Error {
        match self {
            Self::Fetch => anyhow!("stateless request task died: {error}"),
            Self::Rpc => anyhow!("stateless RPC task died: {error}"),
            Self::Queue => anyhow!("stateless queue task died: {error}"),
        }
    }

    fn dropped_result(self) -> anyhow::Error {
        match self {
            Self::Fetch => anyhow!("stateless Worker dropped response"),
            Self::Rpc => anyhow!("stateless Worker dropped RPC result"),
            Self::Queue => anyhow!("stateless Worker dropped queue result"),
        }
    }
}

struct CellHandle {
    epoch: u64,
    generation: GenerationId,
    startup_us: u64,
    residency: crate::pool::Residency,
    alarm: cellobjects_engine_logic::wake::AlarmSnapshot, // SHIELD
    requests: Arc<CellRequestAdmission>,
}

struct CellRequestAdmission {
    in_flight: AtomicUsize,
    saturated: AtomicBool,
    limit: usize,
}

impl CellRequestAdmission {
    fn acquire(self: &Arc<Self>) -> Option<CellRequestPermit> {
        let admitted = self
            .in_flight
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                (held < self.limit).then_some(held + 1)
            })
            .is_ok();
        if admitted {
            self.saturated.store(false, Ordering::Release);
        }
        admitted.then(|| CellRequestPermit(self.clone()))
    }
}

struct CellRequestPermit(Arc<CellRequestAdmission>);

impl Drop for CellRequestPermit {
    fn drop(&mut self) {
        let held = self.0.in_flight.fetch_sub(1, Ordering::AcqRel);
        if held == self.0.limit {
            self.0.saturated.store(false, Ordering::Release);
        }
    }
}

struct AdmittedCellRequest {
    affiliation: crate::pool::Affiliation,
    permit: CellRequestPermit,
}

#[doc(hidden)]
pub type AlarmReporter =
    Arc<dyn Fn(String, cellobjects_engine_logic::wake::AlarmSnapshot) + Send + Sync>; // SHIELD

fn alarm_reporter(cells: &Arc<Mutex<CellRegistry>>, observe: &AlarmObserver) -> AlarmReporter {
    let cells_ = cells.clone();
    let observe_ = observe.clone();
    Arc::new(
        move |scope: String, alarm: cellobjects_engine_logic::wake::AlarmSnapshot| { // SHIELD
            let mut registry = cells_.lock().expect("cell registry poisoned");
            let handle = if let Some(handle) = registry.published.get_mut(&scope) {
                Some(handle)
            } else {
                registry.starting.get_mut(&scope)
            };
            if let Some(handle) = handle {
                let older = alarm // SHIELD
                    .source() // SHIELD
                    .zip(handle.alarm.source()) // SHIELD
                    .is_some_and(|(next, held)| next.id < held.id); // SHIELD
                if older { // SHIELD
                    return; // SHIELD
                } // SHIELD
                let changed = !handle.alarm.same_installation(alarm); // SHIELD
                handle.alarm = alarm;
                if changed {
                    observe_(scope, alarm);
                }
            }
        },
    )
}

#[derive(Default)]
struct CellRegistry {
    starting: HashMap<String, CellHandle>,
    published: HashMap<String, CellHandle>,
}

#[path = "runtime_engine.rs"] // SHIELD
mod engine_seam; // SHIELD
pub use engine_seam::EngineCellRun; // SHIELD
pub use engine_seam::EngineCellStorage; // SHIELD

#[derive(Clone)]
pub struct RuntimeManager {
    core: crate::cell_runtime::CellRuntime,
    cells: Arc<Mutex<CellRegistry>>,
    alarm_reporter: AlarmReporter,
    max_cell_requests: usize,
}

impl std::ops::Deref for RuntimeManager {
    type Target = crate::cell_runtime::CellRuntime;
    fn deref(&self) -> &crate::cell_runtime::CellRuntime {
        &self.core
    }
}

pub(crate) fn init_engine() {
    init_v8();
}

pub(crate) fn cell_pool(config: Arc<WorkerConfig>) -> Arc<crate::pool::Pool> {
    Arc::new(crate::pool::Pool::of_cells( // SHIELD
        pool_limits(),
        admission_wait(),
        Arc::new(move || load_cell_isolate(config.clone())), // SHIELD
    ))
}

impl RuntimeManager {
    pub fn start(generation: Generation, options: RuntimeOptions) -> anyhow::Result<Self> {
        let RuntimeOptions {
            data_dir,
            alarm_observer,
            node,
            region,
        } = options;
        let max_cell_requests = crate::env_vars::positive_or(
            "CELLOBJECTS_MAX_CELL_REQUESTS",
            DEFAULT_MAX_CELL_REQUESTS,
        )?;
        let generation = Arc::new(generation);
        let core = crate::cell_runtime::CellRuntime::new(
            generation.clone(),
            data_dir,
            alarm_observer,
            node,
            region,
        )?;
        let cells = Arc::new(Mutex::new(CellRegistry::default()));
        let alarm_reporter = alarm_reporter(&cells, &core.alarm_observer);
        let manager = Self {
            core,
            cells,
            alarm_reporter,
            max_cell_requests,
        };
        manager.watch_generation(&generation);
        Ok(manager)
    }

    pub fn adopt(&self, generation: Generation) -> Arc<Generation> {
        let next = Arc::new(generation);
        self.watch_generation(&next);
        let previous = {
            let mut generations = self.generations.write().expect("generation lock poisoned");
            let previous = std::mem::replace(&mut generations.current, next.clone());
            generations.draining.push(previous.clone());
            previous
        };
        tracing::info!(
            event = "deployment_generation_adopted",
            generation = next.id,
            version = %next.version,
            prefix = %next.prefix,
            previous_generation = previous.id,
            previous_version = %previous.version,
            "application generation adopted"
        );
        previous.retire();
        next
    }

    fn watch_generation(&self, generation: &Arc<Generation>) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let reaping = Arc::downgrade(generation);
        let generations = self.generations.clone();
        handle.spawn(async move {
            let mut tick = tokio::time::interval_at(
                tokio::time::Instant::now() + REAP_INTERVAL,
                REAP_INTERVAL,
            );
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tick.tick().await;
                let Some(generation) = reaping.upgrade() else {
                    return;
                };
                generation.reap_cell_pools();
                if !generation.is_drained() {
                    continue;
                }
                let mut generations = generations.write().expect("generation lock poisoned");
                if let Some(index) = generations
                    .draining
                    .iter()
                    .position(|candidate| Arc::ptr_eq(candidate, &generation))
                {
                    generations.draining.remove(index);
                    tracing::info!(
                        event = "deployment_generation_freed",
                        generation = generation.id,
                        version = %generation.version,
                        "application generation freed"
                    );
                }
            }
        });
    }

    pub async fn swap_out_cell(&self, cell: &str, epoch: u64) -> anyhow::Result<()> {
        let slots: Vec<(Arc<crate::pool::Slot>, GenerationId)> = {
            let cells = self.cells.lock().expect("cell registry poisoned");
            [&cells.starting, &cells.published]
                .into_iter()
                .filter_map(|residents| residents.get(cell))
                .filter(|handle| handle.epoch == epoch)
                .map(|handle| (handle.residency.slot().clone(), handle.generation))
                .collect()
        };
        for (slot, generation) in slots {
            slot.turn(|worker| {
                #[cfg(debug_assertions)]
                if let Some(error) = crate::engine_api::injected_swap_release_failure() {
                    return Err(error);
                }
                worker.own_cell(cell, None)
            })
            .await
            .with_context(|| format!("release {cell} from its isolate for a generation swap"))?;
            crate::js::release_root_facets(cell, crate::js::facet_proofs::Left::ForAWhile).await; // SHIELD
            tracing::info!(
                event = "generation_swap_out",
                scope = %cell,
                epoch,
                generation,
                "cell left its isolate for a generation swap"
            );
        }
        let mut cells = self.cells.lock().expect("cell registry poisoned");
        let CellRegistry {
            starting,
            published,
        } = &mut *cells;
        for residents in [starting, published] {
            if residents
                .get(cell)
                .is_some_and(|handle| handle.epoch == epoch)
            {
                residents.remove(cell);
            }
        }
        Ok(())
    }

    pub fn publish_cell(&self, cell: &str, epoch: u64) -> anyhow::Result<()> {
        let mut cells = self.cells.lock().expect("cell registry poisoned");
        if cells
            .starting
            .get(cell)
            .is_none_or(|handle| handle.epoch != epoch)
        {
            return Err(anyhow!("no started cell runtime for {cell} epoch {epoch}"));
        }
        let handle = cells
            .starting
            .remove(cell)
            .expect("checked started runtime");
        let startup_us = handle.startup_us;
        if let Some(replaced) = cells.published.insert(cell.to_string(), handle) {
            drop(replaced);
            return Err(anyhow!("replaced published cell runtime for {cell}"));
        }
        drop(cells);
        tracing::info!(
            event = "cell_runtime_publication",
            outcome = "published",
            scope = %cell,
            node = %self.node,
            region = %self.region,
            runtime_version = env!("CARGO_PKG_VERSION"),
            epoch,
            isolate_startup_us = startup_us,
            "cell runtime published"
        );
        Ok(())
    }

    pub(crate) fn with_alarm_snapshot<T>(
        &self,
        cell: &str,
        f: impl FnOnce(cellobjects_engine_logic::wake::AlarmSnapshot) -> T, // SHIELD
    ) -> T {
        let cells = self.cells.lock().expect("cell registry poisoned");
        let alarm = cells
            .published
            .get(cell)
            .or_else(|| cells.starting.get(cell))
            .map(|handle| handle.alarm)
            .unwrap_or_else(|| cellobjects_engine_logic::wake::AlarmSnapshot::without_wake(None)); // SHIELD
        f(alarm)
    }

    fn cell_isolate(&self, cell: &str) -> anyhow::Result<crate::pool::Affiliation> {
        self.cells
            .lock()
            .expect("cell registry poisoned")
            .published
            .get(cell)
            .map(|handle| handle.residency.slot().affiliate())
            .ok_or_else(|| anyhow!("cell runtime is not published: {cell}"))
    }

    fn admit_cell_request(&self, cell: &str) -> anyhow::Result<Option<AdmittedCellRequest>> {
        let cells = self.cells.lock().expect("cell registry poisoned");
        let handle = cells
            .published
            .get(cell)
            .ok_or_else(|| anyhow!("cell runtime is not published: {cell}"))?;
        let Some(permit) = handle.requests.acquire() else {
            let in_flight = handle.requests.in_flight.load(Ordering::Acquire);
            if !handle.requests.saturated.swap(true, Ordering::AcqRel) {
                tracing::warn!(
                    event = "cell_overload_refused",
                    scope = %cell,
                    node = %self.node,
                    region = %self.region,
                    in_flight,
                    limit = handle.requests.limit,
                    "refused work for a saturated cell"
                );
            }
            return Ok(None);
        };
        Ok(Some(AdmittedCellRequest {
            affiliation: handle.residency.slot().affiliate(),
            permit,
        }))
    }
}

type PendingOp = std::pin::Pin<
    Box<dyn std::future::Future<Output = (u64, Result<asyncrt::OpOut, String>)> + Send>,
>;

type Ops = futures_util::stream::FuturesUnordered<crate::pool::Turnless<PendingOp>>; // SHIELD

fn adopt(ops: &mut Ops, started: Vec<js::Op>) {
    for (id, future) in started {
        ops.push(crate::pool::Turnless(Box::pin(async move { (id, future.await) }))); // SHIELD
    }
}

fn abort_ops(ops: &mut Ops, entry: &mut js::InFlight) {
    ops.clear();
    entry.abandon();
}

fn drive_affiliated(
    affiliation: crate::pool::Affiliation,
    job: StatelessWorkerJob,
    telemetry: Option<(Arc<str>, Arc<str>)>,
    pool: Option<Arc<crate::pool::Pool>>, // SHIELD
) -> impl std::future::Future<Output = ()> + Send + 'static {
    let limit = Limit::stateless( // SHIELD
        &job.job, // SHIELD
        job.cancellation.lifetime().cloned(), // SHIELD
        affiliation.slot().app_waits(), // SHIELD
    ) // SHIELD
    .in_isolate(affiliation.slot()); // SHIELD
    drive_affiliated_with_limit(affiliation, job, telemetry, limit, pool) // SHIELD
} // SHIELD

fn drive_affiliated_with_limit( // SHIELD
    affiliation: crate::pool::Affiliation,
    job: StatelessWorkerJob,
    telemetry: Option<(Arc<str>, Arc<str>)>,
    limit: Limit, // SHIELD
    pool: Option<Arc<crate::pool::Pool>>, // SHIELD
) -> impl std::future::Future<Output = ()> + Send + 'static {
    let StatelessWorkerJob { job, cancellation } = job;
    let driving = drive_affiliated_inner(affiliation, job, telemetry, limit, pool); // SHIELD
    drive_with_request_cancellation(driving, cancellation)
}

async fn drive_affiliated_inner(
    affiliation: crate::pool::Affiliation,
    job: crate::WorkerJob,
    telemetry: Option<(Arc<str>, Arc<str>)>,
    limit: Limit, // SHIELD
    pool: Option<Arc<crate::pool::Pool>>, // SHIELD
) { // SHIELD
    let mut timing = telemetry.map(|(node, region)| StatelessTiming::start(&job, node, region)); // SHIELD
    drive_worker(
        affiliation,
        pool,
        job,
        limit,
        |slot, entry| { // SHIELD
            if let Some(timing) = &mut timing {
                timing.answered(slot, entry); // SHIELD
            }
        },
        |_| {},
    )
    .await;
}

async fn drive_worker(
    mut affiliation: crate::pool::Affiliation, // SHIELD
    pool: Option<Arc<crate::pool::Pool>>, // SHIELD
    job: crate::WorkerJob,
    mut limit: Limit, // SHIELD
    mut after_turn: impl FnMut(&crate::pool::Slot, &js::InFlight), // SHIELD
    on_finish: impl FnOnce(&js::InFlight),
) {
    let caller = match &job { // SHIELD
        crate::WorkerJob::Fetch { request_id, .. } if crate::pool::trace_worker_turns() => { // SHIELD
            *request_id // SHIELD
        } // SHIELD
        _ => None, // SHIELD
    }; // SHIELD
    let mut ops = Ops::new();

    let came = Instant::now(); // SHIELD
    let mut pending = Some(job);
    let mut anywhere = pool.is_none(); // SHIELD
    let (begun, started) = loop { // SHIELD
        let slot = affiliation.slot().clone();
        let mut renewal = None; // SHIELD
        let turn = slot.turn_worker(caller, "worker_entry", None, |worker| { // SHIELD
            renewal = worker.is_given_up().then(|| slot.renewal()).flatten(); // SHIELD
            (renewal.is_none() && (anywhere || !slot.is_condemned())) // SHIELD
                .then(|| worker.turn_begin(pending.take().expect("the first turn runs once"))) // SHIELD
        }); // SHIELD
        let Some(pool) = &pool else { // SHIELD
            if let Some(begun) = turn.await { // SHIELD
                break begun; // SHIELD
            } // SHIELD
            let renewal = renewal.expect("it begins anywhere else"); // SHIELD
            if let Err(error) = limit.waits_for(came, renewal).await { // SHIELD
                pending.take().expect("it did not begin").fail(error); // SHIELD
                return; // SHIELD
            } // SHIELD
            continue; // SHIELD
        };
        crate::asyncrt::select_biased! {
            "a turn that came is the first turn, whatever else there is"; // SHIELD
            begun = turn => match begun { // SHIELD
                Some(begun) => break begun, // SHIELD
                None => anywhere = !pool.leave_condemned(&mut affiliation).await, // SHIELD
            }, // SHIELD
            _ = pool.better_place(&mut affiliation) => {}, // SHIELD
        } // SHIELD
        limit.moved_to(affiliation.slot()); // SHIELD
    }; // SHIELD
    let slot = affiliation.slot(); // SHIELD
    slot.ring_turned(); // SHIELD
    let Some(mut entry) = begun else {
        drop(started);
        return;
    };
    if entry.keeps_native_ops() {
        adopt(&mut ops, started);
    } else {
        drop(started);
        abort_ops(&mut ops, &mut entry);
    }
    after_turn(slot, &entry); // SHIELD

    while !entry.finished() {
        let woke = wake_with_cross_entry_gate(&mut ops, &mut entry, &mut limit).await; // SHIELD
        let looked = matches!(woke, Wake::Poll); // SHIELD
        let started = match woke { // SHIELD
            Wake::Op(op, result) => {
                slot.turn_worker(caller, "worker_resume", Some(op), |worker| { // SHIELD
                    worker.turn_deliver(&mut entry, op, result)
                })
                .await
            }
            Wake::CrossEntryGateChanged => {
                entry.finish_cross_entry_gates();
                Vec::new()
            }
            Wake::Cancelled { shutdown } => {
                let started = slot
                    .turn_worker(caller, "worker_lifecycle", None, |worker| { // SHIELD
                        if shutdown {
                            worker.turn_cancel_for_shutdown(&mut entry)
                        } else {
                            worker.turn_cancel(&mut entry)
                        }
                    })
                    .await;
                started
            }
            Wake::Expired if entry.awaits_queue_run() => { // SHIELD
                let why = limit.why_expired(entry.started()); // SHIELD
                slot.turn_worker(caller, "worker_lifecycle", None, |worker| { // SHIELD
                    worker.turn_cut_queue(&mut entry, why) // SHIELD
                }) // SHIELD
                .await; // SHIELD
                Vec::new()
            }
            Wake::Idle | Wake::Hung if entry.awaits_queue_run() => { // SHIELD
                let hangs = matches!(woke, Wake::Hung); // SHIELD
                let why = js::WAITS_ON_NOTHING.to_string(); // SHIELD
                slot.turn_worker(caller, "worker_lifecycle", None, |worker| { // SHIELD
                    if !hangs || !entry.io_context().has_handed_ops() { // SHIELD
                        worker.turn_cut_queue(&mut entry, why) // SHIELD
                    } // SHIELD
                }) // SHIELD
                .await; // SHIELD
                Vec::new() // SHIELD
            }
            Wake::Expired => {
                entry.time_out(limit.why_expired(entry.started())); // SHIELD
                Vec::new()
            }
            Wake::Unwaited => { // SHIELD
                let why = limit.why_unwaited(); // SHIELD
                slot.turn_worker(caller, "worker_lifecycle", None, |worker| { // SHIELD
                    worker.turn_cut_background(&mut entry, why) // SHIELD
                }) // SHIELD
                .await; // SHIELD
                Vec::new()
            }
            Wake::Idle => {
                entry.stuck();
                Vec::new()
            }
            Wake::Hung => { // SHIELD
                if slot // SHIELD
                    .turn_worker(caller, "worker_lifecycle", None, |worker| { // SHIELD
                        worker.turn_signal_watched(&entry) // SHIELD
                    }) // SHIELD
                    .await // SHIELD
                { // SHIELD
                    limit.watched = true; // SHIELD
                } else if !entry.io_context().has_handed_ops() { // SHIELD
                    entry.hung(); // SHIELD
                } // SHIELD
                Vec::new()
            }
            Wake::PendingEventIdle => {
                slot.turn_worker(caller, "worker_lifecycle", None, |worker| { // SHIELD
                    worker.turn_cancel_pending_events(&mut entry) // SHIELD
                }) // SHIELD
                .await // SHIELD
            } // SHIELD
            Wake::Signalled => { // SHIELD
                slot.turn_worker(caller, "worker_lifecycle", None, |worker| { // SHIELD
                    worker.turn_signal_disconnect(&mut entry) // SHIELD
                })
                .await
            }
            Wake::Poll => {
                slot.turn_worker(caller, "worker_lifecycle", None, |worker| { // SHIELD
                    worker.turn_poll(&mut entry) // SHIELD
                }) // SHIELD
                .await // SHIELD
            } // SHIELD
            Wake::Cut => { // SHIELD
                slot.turn_worker(caller, "worker_lifecycle", None, |worker| { // SHIELD
                    worker.turn_cut(&mut entry) // SHIELD
                }) // SHIELD
                .await; // SHIELD
                Vec::new() // SHIELD
            } // SHIELD
        }; // SHIELD
        if !looked { // SHIELD
            slot.ring_turned(); // SHIELD
        } // SHIELD
        if entry.keeps_native_ops() {
            adopt(&mut ops, started);
        } else {
            drop(started);
            if entry.takes_operations() { // SHIELD
                slot.turn_worker(caller, "worker_lifecycle", None, |worker| { // SHIELD
                    worker.turn_leave(&mut entry) // SHIELD
                }) // SHIELD
                .await; // SHIELD
                slot.ring_turned(); // SHIELD
            } // SHIELD
            abort_ops(&mut ops, &mut entry);
        }
        after_turn(slot, &entry); // SHIELD
    }

    on_finish(&entry);
    entry.finish_tail_report();
    entry.abandon();
}

fn lower(app: Option<Duration>, engine: Option<Duration>) -> Option<Duration> { // SHIELD
    match (app, engine) { // SHIELD
        (Some(app), Some(engine)) => Some(app.min(engine)), // SHIELD
        (app, engine) => app.or(engine), // SHIELD
    } // SHIELD
} // SHIELD

pub(crate) fn nobody_waits(app: crate::AppWaits) -> Duration { // SHIELD
    let engine = crate::engine_api::nobody_waits(); // SHIELD
    app.nobody_waits.map_or(engine, |app| app.min(engine)) // SHIELD
} // SHIELD

const UNLIMITED_WAIT: Duration = Duration::from_secs(3600); // SHIELD

const ANSWERED_NAP: Duration = Duration::from_secs(10); // SHIELD

const READING_NAP: Duration = Duration::from_secs(1); // SHIELD

pub(crate) struct Limit { // SHIELD
    answer: Option<Duration>, // SHIELD
    nobody_waits: Option<Duration>, // SHIELD
    caller: Option<Arc<RequestCancellationLifetime>>, // SHIELD
    background: bool, // SHIELD
    whole_answer: bool, // SHIELD
    answered: Option<Instant>, // SHIELD
    place: Option<CellRequestPermit>, // SHIELD
    isolate: Option<Arc<crate::pool::Slot>>, // SHIELD
    home: Option<Arc<crate::pool::Slot>>, // SHIELD
    nap: Duration, // SHIELD
    watched: bool, // SHIELD
    visitor: js::Visitor, // SHIELD
} // SHIELD

impl Limit { // SHIELD
    fn fixed(budget: Duration) -> Self { // SHIELD
        Self { // SHIELD
            answer: Some(budget), // SHIELD
            nobody_waits: None, // SHIELD
            caller: None, // SHIELD
            background: false, // SHIELD
            whole_answer: false, // SHIELD
            answered: None, // SHIELD
            place: None, // SHIELD
            isolate: None,
            home: None,
            nap: CANCELLATION_TICK, // SHIELD
            watched: false, // SHIELD
            visitor: js::Visitor::NONE, // SHIELD
        } // SHIELD
    } // SHIELD

    pub(crate) fn caller_waits( // SHIELD
        caller: Option<Arc<RequestCancellationLifetime>>, // SHIELD
        app: crate::AppWaits, // SHIELD
    ) -> Self { // SHIELD
        Self { // SHIELD
            answer: lower(app.caller_waits, crate::engine_api::caller_waits()), // SHIELD
            nobody_waits: Some(nobody_waits(app)), // SHIELD
            caller, // SHIELD
            background: false, // SHIELD
            whole_answer: false, // SHIELD
            answered: None, // SHIELD
            place: None, // SHIELD
            isolate: None,
            home: None,
            nap: CANCELLATION_TICK, // SHIELD
            watched: false, // SHIELD
            visitor: js::Visitor::NONE, // SHIELD
        } // SHIELD
    } // SHIELD

    pub(crate) fn no_caller() -> Self { // SHIELD
        Self::fixed(js::handler_budget()) // SHIELD
    } // SHIELD

    pub(crate) fn alarm_run() -> Self { // SHIELD
        Self { // SHIELD
            answer: None, // SHIELD
            ..Self::fixed(Duration::ZERO) // SHIELD
        } // SHIELD
    } // SHIELD

    fn stateless( // SHIELD
        job: &crate::WorkerJob,
        caller: Option<Arc<RequestCancellationLifetime>>, // SHIELD
        app: crate::AppWaits, // SHIELD
    ) -> Self { // SHIELD
        let mut limit = match job { // SHIELD
            crate::WorkerJob::Fetch { .. } | crate::WorkerJob::Rpc { .. } => { // SHIELD
                Self::caller_waits(caller, app) // SHIELD
            } // SHIELD
            crate::WorkerJob::Queue { .. } => Self::no_caller(), // SHIELD
        }; // SHIELD
        limit.nobody_waits = Some(nobody_waits(app)); // SHIELD
        limit.background = true; // SHIELD
        limit.whole_answer = matches!(job, crate::WorkerJob::Rpc { .. }); // SHIELD
        limit // SHIELD
    } // SHIELD

    fn in_isolate(mut self, isolate: &Arc<crate::pool::Slot>) -> Self { // SHIELD
        self.isolate = Some(isolate.clone()); // SHIELD
        self.home = Some(isolate.clone()); // SHIELD
        self // SHIELD
    } // SHIELD

    fn moved_to(&mut self, isolate: &Arc<crate::pool::Slot>) { // SHIELD
        for held in [&mut self.isolate, &mut self.home].into_iter().flatten() { // SHIELD
            *held = isolate.clone(); // SHIELD
        } // SHIELD
    } // SHIELD

    fn at_home(&mut self, slot: &Arc<crate::pool::Slot>) { // SHIELD
        self.home = Some(slot.clone()); // SHIELD
    } // SHIELD

    fn nobody_else(&self) -> bool { // SHIELD
        self.isolate.as_ref().is_none_or(|isolate| isolate.alone()) // SHIELD
    } // SHIELD

    fn hangs(&self, entry: &js::InFlight) -> bool { // SHIELD
        !self.watched && self.isolate.is_some() && self.nobody_else() && !entry.has_pending_events() // SHIELD
    } // SHIELD

    fn idle_nap(&mut self) -> Duration { // SHIELD
        if self.home.is_none() { // SHIELD
            return CANCELLATION_TICK; // SHIELD
        } // SHIELD
        let nap = self.nap; // SHIELD
        self.nap = (nap * 2).min(Duration::from_secs(1)); // SHIELD
        nap // SHIELD
    } // SHIELD

    async fn turn_ended(&self) { // SHIELD
        match &self.home { // SHIELD
            Some(home) => home.turn_ended().await, // SHIELD
            None => std::future::pending().await,
        }
    }

    async fn isolate_left(&self) { // SHIELD
        match &self.isolate { // SHIELD
            Some(isolate) => isolate.request_left().await, // SHIELD
            None => std::future::pending().await,
        }
    }

    fn moved(&mut self) { // SHIELD
        self.nap = CANCELLATION_TICK; // SHIELD
    } // SHIELD

    fn visitor_left(&self, entry: &js::InFlight) -> bool { // SHIELD
        self.visitor.has_left() && !entry.answered() && !entry.hangup_held_back() // SHIELD
    } // SHIELD

    fn unwaited_at(&self) -> Option<Instant> { // SHIELD
        self.caller.as_ref()?.unwaited_since()?.checked_add(self.nobody_waits?) // SHIELD
    } // SHIELD

    fn deadline(&self, started: Instant) -> Option<Instant> { // SHIELD
        let own = self.answer.and_then(|answer| started.checked_add(answer)); // SHIELD
        match (own, self.unwaited_at()) { // SHIELD
            (Some(own), Some(unwaited)) => Some(own.min(unwaited)), // SHIELD
            (own, unwaited) => own.or(unwaited), // SHIELD
        } // SHIELD
    } // SHIELD

    async fn waits_for(&self, came: Instant, renewal: crate::pool::Renewal) -> anyhow::Result<()> { // SHIELD
        let mut look = tokio::time::interval(CANCELLATION_TICK); // SHIELD
        loop {
            crate::asyncrt::select_biased! {
                "an isolate that is there counts, also when the time is up"; // SHIELD
                renewed = renewal.clone() => return renewed.map_err(|error| anyhow!(error)), // SHIELD
                _ = look.tick() => {} // SHIELD
            } // SHIELD
            if self.deadline(came).is_some_and(|deadline| Instant::now() >= deadline) { // SHIELD
                return Err(anyhow!(self.why_expired(came))); // SHIELD
            } // SHIELD
        } // SHIELD
    } // SHIELD

    fn watches_caller(&self) -> bool { // SHIELD
        self.nobody_waits.is_some() // SHIELD
            && self // SHIELD
                .caller // SHIELD
                .as_ref() // SHIELD
                .is_some_and(|caller| caller.unwaited_since().is_none()) // SHIELD
    } // SHIELD

    fn why_expired(&self, started: Instant) -> String { // SHIELD
        let own = self.answer.and_then(|answer| started.checked_add(answer)); // SHIELD
        match (self.unwaited_at(), self.nobody_waits) { // SHIELD
            (Some(unwaited), Some(rest)) if own.is_none_or(|own| unwaited < own) => { // SHIELD
                js::nobody_waited(rest) // SHIELD
            } // SHIELD
            _ => js::over_budget(self.answer.unwrap_or_default()), // SHIELD
        } // SHIELD
    } // SHIELD

    fn background_left(&mut self, entry: &js::InFlight) -> Option<Duration> { // SHIELD
        let rest = self.nobody_waits.filter(|_| self.background)?; // SHIELD
        let answered = *self.answered.get_or_insert_with(Instant::now); // SHIELD
        if !entry.has_background() { // SHIELD
            return None; // SHIELD
        } // SHIELD
        let since = match &self.caller { // SHIELD
            Some(caller) => { // SHIELD
                if self.whole_answer { // SHIELD
                    caller.body_delivered(); // SHIELD
                } // SHIELD
                caller.unwaited_since()? // SHIELD
            } // SHIELD
            None => answered, // SHIELD
        }; // SHIELD
        Some( // SHIELD
            since // SHIELD
                .checked_add(rest)? // SHIELD
                .saturating_duration_since(Instant::now()), // SHIELD
        ) // SHIELD
    } // SHIELD

    fn background_may_start(&self, entry: &js::InFlight) -> bool { // SHIELD
        self.background && self.nobody_waits.is_some() && entry.has_background() // SHIELD
    } // SHIELD

    fn why_unwaited(&self) -> String { // SHIELD
        js::wait_until_unwaited(self.nobody_waits.unwrap_or_default()) // SHIELD
    } // SHIELD
}

enum Wake {
    Op(u64, Result<asyncrt::OpOut, String>),
    CrossEntryGateChanged,
    Cancelled { shutdown: bool },
    Signalled,
    Expired,
    Hung,
    Unwaited,
    Idle,
    PendingEventIdle,
    Poll,
    Cut,
}

fn take_cancellation_wake(request_id: Option<js::RequestId>) -> Option<Wake> {
    js::take_request_cancellation(request_id).then(|| Wake::Cancelled {
        shutdown: js::take_shutdown_cancellation(request_id),
    })
}

fn take_hangup_wake(entry: &js::InFlight) -> Option<Wake> { // SHIELD
    let request_id = entry.request_id();
    if entry.hangup_held_back() && !js::shutdown_cancellation_pending(request_id) { // SHIELD
        return None; // SHIELD
    } // SHIELD
    take_cancellation_wake(request_id) // SHIELD
        .or_else(|| js::take_disconnect_signal(request_id).then_some(Wake::Signalled)) // SHIELD
}

async fn wake_with_cross_entry_gate(
    ops: &mut Ops,
    entry: &mut js::InFlight,
    limit: &mut Limit, // SHIELD
) -> Wake {
    let wait = entry.prepare_cross_entry_gate_wait();
    let woke = wait // SHIELD
        .wait(wake(ops, entry, limit), |wake| matches!(wake, Wake::Idle)) // SHIELD
        .await; // SHIELD
    match woke { // SHIELD
        js::input_gate_lifecycle::WaitOutcome::StateChanged => Wake::CrossEntryGateChanged,
        js::input_gate_lifecycle::WaitOutcome::Ordinary(Wake::Op(op, Err(why))) // SHIELD
            if js::shutdown_cancellation_pending(entry.request_id()) => // SHIELD
        { // SHIELD
            take_cancellation_wake(entry.request_id()).unwrap_or(Wake::Op(op, Err(why))) // SHIELD
        } // SHIELD
        js::input_gate_lifecycle::WaitOutcome::Ordinary(wake) => wake,
    }
}

async fn wake(ops: &mut Ops, entry: &mut js::InFlight, limit: &mut Limit) -> Wake { // SHIELD
    loop {
        adopt(ops, entry.take_handed_ops());
        if entry.cut_while_it_waited() { // SHIELD
            return Wake::Cut; // SHIELD
        } // SHIELD
        if entry.is_left_over() { // SHIELD
            return Wake::CrossEntryGateChanged; // SHIELD
        } // SHIELD
        let answered = entry.is_answered_elsewhere(); // SHIELD
        if answered && !entry.held_back() { // SHIELD
            return Wake::Poll;
        }
        if limit.visitor_left(entry) { // SHIELD
            return Wake::Cancelled { shutdown: false }; // SHIELD
        } // SHIELD
        if !entry.has_refed_ops() && entry.has_pending_events() && limit.nobody_else() { // SHIELD
            return Wake::PendingEventIdle;
        }
        let Some(left) = entry.remaining(limit.deadline(entry.started())) else { // SHIELD
            limit.place = None; // SHIELD
            let request_id = entry.request_id();
            let unwaited = limit.background_left(entry); // SHIELD
            if unwaited == Some(Duration::ZERO) { // SHIELD
                return Wake::Unwaited; // SHIELD
            } // SHIELD
            let unwaited = if answered { Some(CANCELLATION_TICK) } else { unwaited }; // SHIELD
            let Some(request_id) = request_id else {
                let context = entry.io_context();
                let waiting = async { // SHIELD
                    asyncrt::select_biased! {
                        "an operation result wins a tie with an op another turn hands over";
                        result = ops.next() => Some(result),
                        _ = context.handed_ready() => None,
                    }
                };
                let next = match unwaited { // SHIELD
                    None => waiting.await, // SHIELD
                    Some(left) => match tokio::time::timeout(left, waiting).await { // SHIELD
                        Ok(next) => next, // SHIELD
                        Err(_) => continue,
                    },
                };
                match next {
                    Some(Some((op, result))) => return Wake::Op(op, result),
                    Some(None) => return Wake::Idle,
                    None => continue,
                }
            };
            let news = js::abort_news(); // SHIELD
            if js::cancellation_pending() { // SHIELD
                if let Some(cancelled) = take_cancellation_wake(Some(request_id)) {
                    if matches!(cancelled, Wake::Cancelled { shutdown: true }) {
                        return cancelled;
                    }
                }
            }
            let nap = match unwaited { // SHIELD
                Some(left) => left.min(ANSWERED_NAP), // SHIELD
                None if limit.background_may_start(entry) => READING_NAP, // SHIELD
                None => ANSWERED_NAP, // SHIELD
            }; // SHIELD
            let context = entry.io_context();
            asyncrt::select_biased! {
                "completed waitUntil work wins a tie with a look for what else moves the event"; // SHIELD
                result = ops.next(), if !ops.is_empty() => { // SHIELD
                    return match result { // SHIELD
                        Some((op, result)) => Wake::Op(op, result),
                        None => Wake::Idle,
                    };
                },
                _ = context.handed_ready() => {},
                _ = news => {},
                _ = asyncrt::sleep(nap) => {}, // SHIELD
            }
            continue;
        };
        let only_unrefed = !ops.is_empty() && !entry.has_refed_ops();
        let ticks = answered || entry.cancellable() || only_unrefed || limit.watches_caller() || limit.visitor.has_left(); // SHIELD
        let capped = match left { // SHIELD
            Some(left) if ticks => left.min(CANCELLATION_TICK), // SHIELD
            Some(left) => left, // SHIELD
            None if ticks => CANCELLATION_TICK, // SHIELD
            None => UNLIMITED_WAIT, // SHIELD
        };
        let context = entry.io_context();
        if ops.is_empty() || entry.only_facets_run() { // SHIELD
            if left == Some(Duration::ZERO) { // SHIELD
                return if ops.is_empty() { Wake::Idle } else { Wake::Expired }; // SHIELD
            } // SHIELD
            if limit.hangs(entry) { // SHIELD
                return Wake::Hung; // SHIELD
            } // SHIELD
            let nap = limit.idle_nap(); // SHIELD
            let left_op = async { // SHIELD
                match ops.next().await { // SHIELD
                    Some(done) => done, // SHIELD
                    None => std::future::pending().await,
                }
            };
            asyncrt::select_biased! {
                "an op another turn hands over wins a tie with the cancellation tick";
                _ = context.handed_ready() => {},
                (op, result) = left_op => return Wake::Op(op, result), // SHIELD
                _ = limit.isolate_left() => {}, // SHIELD
                _ = limit.turn_ended() => {}, // SHIELD
                _ = js::request_news() => {}, // SHIELD
                _ = limit.visitor.leaves() => {}, // SHIELD
                _ = tokio::time::sleep(left.map_or(nap, |left| left.min(nap))) => {}, // SHIELD
            }
            if let Some(cancelled) = take_hangup_wake(entry) { // SHIELD
                return cancelled;
            }
            return Wake::Poll;
        }
        limit.moved(); // SHIELD
        let next = tokio::time::timeout(capped, async {
            asyncrt::select_biased! {
                "an operation result wins a tie with an op another turn hands over";
                result = ops.next() => Some(result),
                _ = context.handed_ready() => None,
                _ = limit.visitor.leaves() => None, // SHIELD
            }
        })
        .await;
        match next {
            Ok(Some(Some((op, result)))) => return Wake::Op(op, result),
            Ok(Some(None)) => return Wake::Idle,
            Ok(None) => continue,
            Err(_) => {
                if let Some(cancelled) = take_hangup_wake(entry) { // SHIELD
                    return cancelled;
                }
                if Some(capped) == left { // SHIELD
                    return Wake::Expired;
                }
                if only_unrefed {
                    return Wake::Poll;
                }
                continue;
            }
        }
    }
}

struct StatelessTiming {
    queued_at: Instant,
    request_id: Option<js::RequestId>,
    node: Arc<str>,
    region: Arc<str>,
    admitted: Instant,
    emitted: bool,
}

impl StatelessTiming {
    fn start(job: &crate::WorkerJob, node: Arc<str>, region: Arc<str>) -> Self { // SHIELD
        let (queued_at, request_id) = match job { // SHIELD
            crate::WorkerJob::Fetch {
                queued_at,
                request_id,
                ..
            } => (*queued_at, *request_id),
            crate::WorkerJob::Queue { queued_at, .. } => (*queued_at, None),
            crate::WorkerJob::Rpc { .. } => (Instant::now(), None),
        };
        StatelessTiming {
            queued_at,
            request_id,
            node,
            region,
            admitted: Instant::now(),
            emitted: false,
        }
    }

    fn answered(&mut self, slot: &crate::pool::Slot, entry: &js::InFlight) { // SHIELD
        if self.emitted || !entry.answered() {
            return;
        }
        self.emitted = true;
        self.emit(slot.id); // SHIELD
    } // SHIELD

    fn emit(&self, isolate: usize) { // SHIELD
        let Some(request_id) = self
            .request_id
            .filter(|_| tracing::enabled!(target: "timing", tracing::Level::DEBUG))
        else {
            return;
        };
        tracing::debug!(
            target: "timing",
            event = "worker_fetch_timing",
            outcome = "completed",
            request_id = %js::request_id_string(request_id),
            node = %self.node,
            region = %self.region,
            runtime_version = env!("CARGO_PKG_VERSION"),
            total_us = self.queued_at.elapsed().as_micros() as u64,
            queue_wait_us = self.admitted.duration_since(self.queued_at).as_micros() as u64,
            execution_us = self.admitted.elapsed().as_micros() as u64,
            isolate,
            "stateless Worker fetch completed"
        );
    }
}

pub fn init_v8() {
    js::Engine::init();
}

impl StatelessRuntime {
    #[doc(hidden)]
    pub fn start(
        config: Arc<WorkerConfig>,
        node: Arc<str>,
        region: Arc<str>,
    ) -> anyhow::Result<Self> {
        let starts = Arc::new(AtomicBool::new(true)); // SHIELD
        let build = {
            let config = config.clone();
            let starts = starts.clone(); // SHIELD
            move || { // SHIELD
                let mut worker = Worker::load_config(config.clone())?; // SHIELD
                if starts.load(Ordering::Relaxed) && worker.start_app()? { // SHIELD
                    worker.settle_started_heap()?; // SHIELD
                } // SHIELD
                Ok(worker) // SHIELD
            } // SHIELD
        };
        let mut limits = pool_limits();
        limits.min_live = 1;
        limits.behind_ms = BEHIND_MS; // SHIELD
        limits.keep_ms = KEEP_MS; // SHIELD
        let refresh_ms = stateless_refresh_ms();
        let isolates = Arc::new(crate::pool::Pool::new(
            limits,
            admission_wait(),
            Arc::new(build), // SHIELD
        )); // SHIELD
        let mut warm = isolates.warm(); // SHIELD
        let again = |failure: &&anyhow::Error| config.start_optional() && !failure.is::<js::BuildStopped>(); // SHIELD
        if let Some(failure) = warm.as_ref().err().filter(again) { // SHIELD
            tracing::error!(
                event = "app_load_failed", // SHIELD
                script = %config.script_name, // SHIELD
                error = %format!("{failure:#}"), // SHIELD
                "the application's first isolate is loaded again, without isolateStart" // SHIELD
            ); // SHIELD
            starts.store(false, Ordering::Relaxed); // SHIELD
            warm = isolates.warm(); // SHIELD
            starts.store(true, Ordering::Relaxed); // SHIELD
        } // SHIELD
        warm.context("stateless Worker failed to load")?; // SHIELD
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let reaping = Arc::downgrade(&isolates);
            let reclaim = isolates.reclaim_bell();
            handle.spawn(async move {
                let mut tick = tokio::time::interval_at(
                    tokio::time::Instant::now() + REAP_INTERVAL,
                    REAP_INTERVAL,
                );
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    let reap = crate::asyncrt::select_biased! {
                        "the paced reap also frees, so it wins a tie with the reclaim bell";
                        _ = tick.tick() => true,
                        _ = reclaim.notified() => false,
                    };
                    let Some(mut pool) = reaping.upgrade() else {
                        return;
                    };
                    if reap {
                        pool.reap();
                        pool.maintain_floor(refresh_ms).await;
                        continue;
                    }
                    while !pool.free_drained() {
                        drop(pool);
                        crate::asyncrt::sleep(RECLAIM_RETRY).await;
                        let Some(again) = reaping.upgrade() else {
                            return;
                        };
                        pool = again;
                    }
                }
            });
        }
        Ok(Self {
            isolates,
            node,
            region,
        })
    }

    async fn dispatch_stateless<T: Send + 'static>(
        &self,
        verb: StatelessVerb,
        shedding: bool,
        make_job: impl FnOnce(tokio::sync::oneshot::Sender<anyhow::Result<T>>) -> StatelessWorkerJob,
    ) -> anyhow::Result<T> {
        let affiliation = self.isolates.admit_or_wait(shedding).await?;
        let (reply, receive) = tokio::sync::oneshot::channel();
        let job = make_job(reply);
        let driving = tokio::spawn(drive_affiliated(
            affiliation,
            job,
            Some((self.node.clone(), self.region.clone())),
            Some(self.isolates.clone()), // SHIELD
        ));
        match receive.await {
            Ok(result) => result,
            Err(_) => match driving.await {
                Err(error) => Err(verb.task_died(error)),
                Ok(()) => Err(verb.dropped_result()),
            },
        }
    }

    #[doc(hidden)]
    pub fn fetch_target(
        &self,
        entrypoint: Option<crate::WorkerFetchEntrypoint>,
        url: String,
        method: String,
        body: js::RequestBody,
        headers: Vec<(String, String)>,
        cancellation: Option<Arc<RequestCancellationLifetime>>,
    ) -> impl std::future::Future<Output = anyhow::Result<HttpResponse>> + Send + 'static {
        let runtime = self.clone();
        let make_job =
            stateless_fetch_job_factory(entrypoint, url, method, body, headers, cancellation);
        async move {
            let shedding = crate::host_services::node_is_shedding(); // SHIELD
            runtime
                .dispatch_stateless(StatelessVerb::Fetch, shedding, make_job)
                .await
        }
    }
}

struct CellIsolateStartupTiming {
    started: Instant,
    scope: String,
    node: Arc<str>,
    region: Arc<str>,
    epoch: u64,
    fresh: bool,
}

impl CellIsolateStartupTiming {
    fn emit(&self, outcome: &str, failure_phase: &str) -> u64 {
        let total_us = self.started.elapsed().as_micros() as u64;
        tracing::info!(
            event = "cell_isolate_startup_timing",
            outcome,
            failure_phase,
            scope = %self.scope,
            node = %self.node,
            region = %self.region,
            runtime_version = env!("CARGO_PKG_VERSION"),
            epoch = self.epoch,
            fresh = self.fresh,
            total_us,
            "cell isolate startup completed"
        );
        total_us
    }
}

fn load_cell_isolate(config: Arc<WorkerConfig>) -> anyhow::Result<Worker> {
    #[cfg(debug_assertions)]
    if let Ok(barrier) = std::env::var("CELLOBJECTS_TEST_CELL_STARTUP_BARRIER") {
        while !Path::new(&barrier).exists() {
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    #[cfg(debug_assertions)]
    if std::env::var("CELLOBJECTS_TEST_CELL_STARTUP_FAILURE").as_deref() == Ok("1") {
        return Err(anyhow!("injected cell isolate startup failure"));
    }
    Worker::load_config(config).map_err(|error| error.context("cell isolate load failed"))
}

fn report_alarm_moves(
    report: &Option<AlarmReporter>,
    moves: Vec<(String, cellobjects_engine_logic::wake::AlarmSnapshot)>, // SHIELD
) {
    if let Some(report) = report {
        for (scope, at_ms) in moves {
            report(scope, at_ms);
        }
    }
}

#[doc(hidden)]
pub async fn drive_cell(
    affiliation: crate::pool::Affiliation,
    job: CellJob,
    report: Option<AlarmReporter>,
) {
    let cancellation = job
        .request_id()
        .map(RequestCancellationLifetime::from_request_id);
    let mut limit = Limit::fixed(js::handler_budget()); // SHIELD
    limit.visitor = job.visitor(); // SHIELD
    drive_cell_inner(affiliation, job, report, limit, cancellation).await; // SHIELD
} // SHIELD

fn traced_turn_caller(scope: &str, job: &CellJob) -> Option<js::RequestId> { // SHIELD
    if !crate::pool::trace_turn_scope(scope) { // SHIELD
        return None; // SHIELD
    } // SHIELD
    match job { // SHIELD
        CellJob::Rpc { request_id, .. } | CellJob::Fetch { request_id, .. } => *request_id, // SHIELD
        _ => None,
    }
}

fn trace_cell_turn(caller: Option<js::RequestId>, phase: &'static str, op: u64) { // SHIELD
    if let Some(caller) = caller { // SHIELD
        tracing::info!(target: "cotrace::js", ev = "cell.turn", caller = %caller, phase, op); // SHIELD
    } // SHIELD
} // SHIELD

enum GaveWay { // SHIELD
    Stopping, // SHIELD
    TooLate, // SHIELD
    NoIsolate(Arc<str>), // SHIELD
} // SHIELD

fn gives_way_at(job: &CellJob) -> Option<Instant> { // SHIELD
    let CellJob::Alarm { time: Some(_), .. } = job else { // SHIELD
        return None;
    };
    let deadline = crate::engine_api::operation_deadline_ms().unwrap_or(15_000); // SHIELD
    Instant::now().checked_add(Duration::from_millis(deadline.saturating_mul(2))) // SHIELD
} // SHIELD

async fn give_way(lifetime: Option<&Arc<RequestCancellationLifetime>>, at: Option<Instant>) -> GaveWay { // SHIELD
    let stopping = async { // SHIELD
        match lifetime { // SHIELD
            Some(lifetime) => lifetime.stopping().await, // SHIELD
            None => std::future::pending().await,
        }
    };
    let too_late = async { // SHIELD
        match at { // SHIELD
            Some(at) => tokio::time::sleep_until(at.into()).await, // SHIELD
            None => std::future::pending().await,
        }
    };
    asyncrt::select_biased! {
        "a stop says more than a wait that was too long"; // SHIELD
        _ = stopping => GaveWay::Stopping, // SHIELD
        _ = too_late => GaveWay::TooLate, // SHIELD
    } // SHIELD
} // SHIELD

fn gave_way(lifetime: Option<&Arc<RequestCancellationLifetime>>, at: Option<Instant>) -> Option<GaveWay> { // SHIELD
    if lifetime.is_some_and(|lifetime| lifetime.is_stopping()) { // SHIELD
        return Some(GaveWay::Stopping); // SHIELD
    } // SHIELD
    at.is_some_and(|at| Instant::now() >= at).then_some(GaveWay::TooLate) // SHIELD
} // SHIELD

fn refuse_unbegun(job: CellJob, order: Option<js::CallOrder>, way: GaveWay) { // SHIELD
    let error = match (&job, way) { // SHIELD
        (CellJob::Alarm { .. }, GaveWay::NoIsolate(why)) => { // SHIELD
            anyhow::Error::new(js::AlarmNotAdmitted(why.to_string())) // SHIELD
        } // SHIELD
        (_, GaveWay::NoIsolate(why)) => anyhow!(why), // SHIELD
        (CellJob::Alarm { .. }, GaveWay::Stopping) => { // SHIELD
            anyhow::Error::new(js::AlarmNotAdmitted(js::STOPPING.to_string())) // SHIELD
        } // SHIELD
        (_, GaveWay::TooLate) => { // SHIELD
            tracing::info!(
                event = "alarm_run_gave_way", // SHIELD
                scope = job.scope(), // SHIELD
                "an alarm run that did not begin in time gave way; the node asks again" // SHIELD
            ); // SHIELD
            let why = "the alarm run did not begin within twice the operation deadline of its arrival"; // SHIELD
            anyhow::Error::new(js::AlarmNotAdmitted(why.to_string())) // SHIELD
        } // SHIELD
        (_, GaveWay::Stopping) => anyhow::Error::new(js::NotBegun(order)), // SHIELD
    }; // SHIELD
    job.fail(error); // SHIELD
}


async fn drive_cell_inner(
    affiliation: crate::pool::Affiliation,
    mut job: CellJob,
    report: Option<AlarmReporter>,
    mut limit: Limit, // SHIELD
    request_cancellation: Option<Arc<RequestCancellationLifetime>>,
) {
    let lifetime = request_cancellation.clone(); // SHIELD
    let _request_cancellation = request_cancellation.map(RequestCancellationGuard::shared);
    let gives_way_at = gives_way_at(&job); // SHIELD
    let slot = affiliation.slot().clone();
    let scope = job.scope().to_string();
    let turn_caller = traced_turn_caller(&scope, &job); // SHIELD
    trace_cell_turn(turn_caller, "driver_started", 0); // SHIELD
    let _queue_producer = if job.is_queue_producer() {
        match slot.queue_producer(&scope) {
            Some(permit) => Some(permit),
            None => {
                job.fail(anyhow!(js::CellOverloaded));
                return;
            }
        }
    } else {
        None
    };
    let order = job.take_order(); // SHIELD
    if let Some(place) = &order { // SHIELD
        let way = asyncrt::select_biased! { // SHIELD
            "a call whose turn came goes before it gives way"; // SHIELD
            _ = place.wait() => None, // SHIELD
            way = give_way(lifetime.as_ref(), gives_way_at) => Some(way), // SHIELD
        }; // SHIELD
        if let Some(way) = way { // SHIELD
            refuse_unbegun(job, order, way); // SHIELD
            return; // SHIELD
        } // SHIELD
    } // SHIELD
    let mut ops = Ops::new();
    let mut pending = Some(job);
    let started_event = match pending.as_mut() {
        Some(CellJob::WsMessage { started, .. }) => started.take(),
        _ => None,
    };
    let begun = loop { // SHIELD
        let mut waiting = None;
        let mut way = None; // SHIELD
        let mut full = None; // SHIELD
        trace_cell_turn(turn_caller, "initial_queued", 0); // SHIELD
        let taken = asyncrt::select_biased! { // SHIELD
            "a turn that is taken goes on"; // SHIELD
            taken = slot.turn_cell(&scope, |worker| {
                trace_cell_turn(turn_caller, "initial_acquired", 0); // SHIELD
                if worker.is_given_up() { // SHIELD
                    full = Some(slot.renewal()); // SHIELD
                    return None; // SHIELD
                } // SHIELD
                let job = pending.take().expect("one job per attempt");
                way = gave_way(lifetime.as_ref(), gives_way_at); // SHIELD
                if way.is_some() { // SHIELD
                    pending = Some(job);
                    return None;
                }
                worker.end_cut_instance(job.scope()); // SHIELD
                if let Some(open) = js::cell_gate_wait(job.scope(), job.section()) { // SHIELD
                    trace_cell_turn(turn_caller, "input_gate_closed", 0); // SHIELD
                    waiting = Some(open);
                    pending = Some(job);
                    return None;
                }
                if let Some(lifetime) = &lifetime { // SHIELD
                    lifetime.begins.send_replace(true); // SHIELD
                }
                let (begun, started) = worker.turn_begin_cell(job);
                Some((begun, started, worker.take_alarm_moves()))
            }) => taken,
            gave = give_way(lifetime.as_ref(), gives_way_at) => { // SHIELD
                way = Some(gave); // SHIELD
                None // SHIELD
            } // SHIELD
        }; // SHIELD
        match full { // SHIELD
            Some(Some(renewal)) => { // SHIELD
                way = asyncrt::select_biased! { // SHIELD
                    "a new isolate goes before giving way"; // SHIELD
                    renewed = renewal => renewed.err().map(GaveWay::NoIsolate), // SHIELD
                    gave = give_way(lifetime.as_ref(), gives_way_at) => Some(gave), // SHIELD
                }; // SHIELD
            } // SHIELD
            Some(None) => way = Some(GaveWay::NoIsolate(js::full_isolate(Some(&scope)).to_string().into())), // SHIELD
            None => {} // SHIELD
        } // SHIELD
        if let Some(way) = way { // SHIELD
            break Err(way); // SHIELD
        } // SHIELD
        match taken { // SHIELD
            Some(taken) => break Ok(taken), // SHIELD
            None => match waiting {
                None => {}
                Some(open) => match asyncrt::select_biased! { // SHIELD
                    "an open gate goes before giving way"; // SHIELD
                    opened = open => opened, // SHIELD
                    way = give_way(lifetime.as_ref(), gives_way_at) => break Err(way), // SHIELD
                } { // SHIELD
                    Ok(Ok(())) => {}
                    Ok(Err(failure)) if failure.isolate_full => {} // SHIELD
                    Ok(Err(failure)) => {
                        let stopping = failure.stopping // SHIELD
                            || lifetime.as_ref().is_some_and(|lifetime| lifetime.is_stopping()); // SHIELD
                        if stopping { // SHIELD
                            break Err(GaveWay::Stopping); // SHIELD
                        } // SHIELD
                        if let Some(job) = pending.take() {
                            job.fail(anyhow!(failure.to_string())); // SHIELD
                        } // SHIELD
                        return; // SHIELD
                    } // SHIELD
                    Err(_) => break Err(GaveWay::Stopping), // SHIELD
                }, // SHIELD
            }, // SHIELD
        } // SHIELD
    }; // SHIELD
    let (begun, started, moves) = match begun { // SHIELD
        Ok(begun) => begun, // SHIELD
        Err(way) => { // SHIELD
            if let Some(job) = pending.take() {
                refuse_unbegun(job, order, way); // SHIELD
            } // SHIELD
            return; // SHIELD
        }
    };
    if let Some(started) = started_event {
        let _ = started.send(());
    }
    drop(order);
    report_alarm_moves(&report, moves);
    limit.at_home(&slot); // SHIELD
    slot.ring_turned(); // SHIELD
    let Some(mut entry) = begun else {
        drop(started);
        return;
    };
    let tell_ended = |entry: &js::InFlight| { // SHIELD
        if let (true, Some(lifetime)) = (entry.was_ended(), &lifetime) { // SHIELD
            lifetime.end_run(); // SHIELD
        } // SHIELD
    }; // SHIELD
    tell_ended(&entry); // SHIELD
    if entry.keeps_native_ops() {
        adopt(&mut ops, started);
    } else {
        drop(started);
        abort_ops(&mut ops, &mut entry);
    }
    loop {
        if entry.owes_alarm() {
            let moves = slot // SHIELD
                .turn(|worker| {
                    worker.turn_finish_alarm(&mut entry); // SHIELD
                    worker.take_alarm_moves() // SHIELD
                })
                .await;
            report_alarm_moves(&report, moves);
        }
        let woke = if entry.owes_alarm() { // SHIELD
            adopt(&mut ops, entry.take_handed_ops()); // SHIELD
            asyncrt::select_biased! {
                "an operation result wins a tie with the next try"; // SHIELD
                Some((op, result)) = ops.next() => Wake::Op(op, result), // SHIELD
                _ = asyncrt::sleep(CANCELLATION_TICK) => continue, // SHIELD
            } // SHIELD
        } else if entry.finished() { // SHIELD
            break; // SHIELD
        } else { // SHIELD
            wake_with_cross_entry_gate(&mut ops, &mut entry, &mut limit).await // SHIELD
        }; // SHIELD
        let looked = matches!(woke, Wake::Poll); // SHIELD
        let (started, moves) = match woke { // SHIELD
            Wake::Op(op, _) if entry.facet_event_over(op) => (Vec::new(), Vec::new()), // SHIELD
            Wake::Op(op, result) => {
                trace_cell_turn(turn_caller, "resume_queued", op); // SHIELD
                slot.turn_continuation(&scope, "native_completion", |worker| { // SHIELD
                    trace_cell_turn(turn_caller, "resume_acquired", op); // SHIELD
                    let started = worker.turn_deliver(&mut entry, op, result);
                    (started, worker.take_alarm_moves())
                })
                .await
            }
            Wake::CrossEntryGateChanged => {
                entry.finish_cross_entry_gates();
                (Vec::new(), Vec::new())
            }
            Wake::Cancelled { shutdown } => {
                let cancelled = slot
                    .turn(|worker| {
                        let started = if shutdown {
                            worker.turn_cancel_for_shutdown(&mut entry)
                        } else {
                            worker.turn_cancel(&mut entry)
                        };
                        (started, worker.take_alarm_moves())
                    })
                    .await;
                cancelled
            }
            Wake::Expired => {
                entry.time_out(limit.why_expired(entry.started())); // SHIELD
                slot.turn(|worker| worker.turn_retire_input_gates(&mut entry)) // SHIELD
                    .await; // SHIELD
                (Vec::new(), Vec::new())
            }
            Wake::Unwaited => { // SHIELD
                let why = limit.why_unwaited(); // SHIELD
                slot.turn(|worker| worker.turn_cut_background(&mut entry, why)) // SHIELD
                    .await; // SHIELD
                (Vec::new(), Vec::new())
            }
            Wake::Idle | Wake::Hung => { // SHIELD
                entry.stuck();
                slot.turn(|worker| worker.turn_retire_input_gates(&mut entry)) // SHIELD
                    .await; // SHIELD
                (Vec::new(), Vec::new())
            }
            Wake::PendingEventIdle if entry.held_back() => { // SHIELD
                asyncrt::sleep(CANCELLATION_TICK).await;
                (Vec::new(), Vec::new())
            }
            Wake::PendingEventIdle => {
                slot.turn(|worker| {
                    let started = worker.turn_cancel_pending_events(&mut entry);
                    (started, worker.take_alarm_moves())
                })
                .await
            }
            Wake::Signalled => { // SHIELD
                slot.turn(|worker| {
                    let started = worker.turn_signal_disconnect(&mut entry); // SHIELD
                    (started, worker.take_alarm_moves())
                })
                .await
            }
            Wake::Poll => {
                slot.turn_continuation(&scope, "poll", |worker| { // SHIELD
                    let started = worker.turn_poll(&mut entry);
                    (started, worker.take_alarm_moves())
                })
                .await
            }
            Wake::Cut => { // SHIELD
                slot.turn_continuation(&scope, "cut", |worker| { // SHIELD
                    worker.turn_cut(&mut entry); // SHIELD
                    (Vec::new(), worker.take_alarm_moves()) // SHIELD
                })
                .await
            }
        };
        if !looked {
            slot.ring_turned(); // SHIELD
        } // SHIELD
        tell_ended(&entry); // SHIELD
        if entry.keeps_native_ops() {
            adopt(&mut ops, started);
        } else {
            drop(started);
            abort_ops(&mut ops, &mut entry);
        }
        report_alarm_moves(&report, moves);
    }
    slot.turn(|worker| {
        worker.turn_abandon_input_gates(&mut entry); // SHIELD
        worker.turn_leave_facets(&mut entry); // SHIELD
    }) // SHIELD
    .await; // SHIELD
    entry.abandon();
}
