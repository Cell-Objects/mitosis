// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use std::future::Future;
use std::pin::Pin;
use std::task::Context as TaskContext; // SHIELD
use std::task::Poll;

use super::*;

pub struct EngineCellStorage { // SHIELD
    pub path: String,
    pub replicated_wake: bool,
    pub vfs: Option<String>,
}

pub struct EngineCellOpened { // SHIELD
    pub heap: cellobjects_engine_logic::isolate::HeapId, // SHIELD
    pub generation: GenerationId, // SHIELD
    pub alarm: cellobjects_engine_logic::wake::AlarmSnapshot, // SHIELD
} // SHIELD

pub struct EngineCellRun<T> { // SHIELD
    pub answer: tokio::sync::oneshot::Receiver<anyhow::Result<T>>, // SHIELD
    pub driver: EngineDriver, // SHIELD
} // SHIELD

pub struct EngineAlarmRun { // SHIELD
    pub answer: tokio::sync::oneshot::Receiver< // SHIELD
        anyhow::Result<(cellobjects_engine_logic::wake::AlarmSnapshot, Option<u64>)>, // SHIELD
    >,
    pub drive: tokio::task::JoinHandle<anyhow::Result<Option<u64>>>, // SHIELD
    pub driver: EngineDriver, // SHIELD
} // SHIELD

#[derive(Default)]
struct DriverState { // SHIELD
    polling: bool, // SHIELD
    ended: bool, // SHIELD
}

#[derive(Default)]
struct DriverWatch { // SHIELD
    state: Mutex<DriverState>, // SHIELD
    changed: tokio::sync::Notify, // SHIELD
} // SHIELD

#[derive(Clone)]
pub struct EngineDriver(Arc<DriverWatch>); // SHIELD

impl EngineDriver { // SHIELD
    async fn wait(&self, ready: impl Fn(&DriverState) -> bool) { // SHIELD
        loop { // SHIELD
            let mut changed = std::pin::pin!(self.0.changed.notified()); // SHIELD
            changed.as_mut().enable(); // SHIELD
            if ready(&self.0.state.lock().expect("driver watch poisoned")) { // SHIELD
                return; // SHIELD
            } // SHIELD
            changed.await; // SHIELD
        } // SHIELD
    } // SHIELD

    pub async fn settled(&self) { // SHIELD
        self.wait(|state| !state.polling).await; // SHIELD
    } // SHIELD

    pub async fn retired(&self) { // SHIELD
        self.wait(|state| state.ended).await; // SHIELD
    } // SHIELD
} // SHIELD

struct Watched<F> { // SHIELD
    inner: Pin<Box<F>>, // SHIELD
    watch: Arc<DriverWatch>, // SHIELD
} // SHIELD

impl<F: Future> Future for Watched<F> { // SHIELD
    type Output = F::Output; // SHIELD

    fn poll(mut self: Pin<&mut Self>, context: &mut TaskContext<'_>) -> Poll<F::Output> { // SHIELD
        self.watch // SHIELD
            .state // SHIELD
            .lock() // SHIELD
            .expect("driver watch poisoned") // SHIELD
            .polling = true; // SHIELD
        let polled = self.inner.as_mut().poll(context); // SHIELD
        { // SHIELD
            let mut state = self.watch.state.lock().expect("driver watch poisoned"); // SHIELD
            state.polling = false; // SHIELD
            state.ended = polled.is_ready(); // SHIELD
        } // SHIELD
        self.watch.changed.notify_waiters(); // SHIELD
        polled // SHIELD
    } // SHIELD
} // SHIELD

impl<F> Drop for Watched<F> { // SHIELD
    fn drop(&mut self) {
        if let Ok(mut state) = self.watch.state.lock() { // SHIELD
            state.polling = false; // SHIELD
            state.ended = true;
        }
        self.watch.changed.notify_waiters(); // SHIELD
    } // SHIELD
} // SHIELD

fn watched<F: Future>(driving: F) -> (Watched<F>, EngineDriver) { // SHIELD
    let watch = Arc::new(DriverWatch::default()); // SHIELD
    ( // SHIELD
        Watched { // SHIELD
            inner: Box::pin(driving), // SHIELD
            watch: watch.clone(), // SHIELD
        }, // SHIELD
        EngineDriver(watch), // SHIELD
    ) // SHIELD
} // SHIELD

impl RuntimeManager {
    pub async fn engine_open_cell( // SHIELD
        &self,
        cell: String,
        epoch: u64,
        fresh: bool,
        storage: EngineCellStorage, // SHIELD
    ) -> anyhow::Result<EngineCellOpened> { // SHIELD
        let class = cell
            .split_once(':')
            .map(|(class, _)| class)
            .ok_or_else(|| anyhow!("cell scope has no class: {cell}"))?;
        let generation = self.generation();
        let config = generation
            .cell_config(class)
            .ok_or_else(|| anyhow!("no Worker exports Durable Object class {class}"))?;
        {
            let cells = self.cells.lock().expect("cell registry poisoned");
            if cells.starting.contains_key(&cell) || cells.published.contains_key(&cell) {
                return Err(anyhow!("cell runtime already exists: {cell}"));
            }
        }
        let startup_timing = CellIsolateStartupTiming {
            started: Instant::now(),
            scope: cell.clone(),
            node: self.node.clone(),
            region: self.region.clone(),
            epoch,
            fresh,
        };
        let isolates = generation
            .cell_isolates(&config.script_name)
            .ok_or_else(|| anyhow!("no cell isolates for script {}", config.script_name))?;
        let placed = {
            let isolates = isolates.clone();
            tokio::task::spawn_blocking(move || isolates.place_cell())
                .await
                .context("cell placement panicked")?
        };
        let residency = match placed {
            Ok(residency) => residency,
            Err(error) => {
                startup_timing.emit("error", "worker_load");
                return Err(error);
            }
        };
        let heap = residency.slot().heap_id(); // SHIELD
        let adopted = residency
            .adopt(
                &cell,
                CellStorage {
                    path: &storage.path, // SHIELD
                    epoch, // SHIELD
                    replicated_wake: storage.replicated_wake, // SHIELD
                    vfs: storage.vfs.as_deref(), // SHIELD
                },
            )
            .await;
        let (residency, alarm) = match adopted {
            Ok(adopted) => adopted,
            Err(error) => {
                startup_timing.emit("error", "storage_open");
                return Err(error);
            }
        };
        let startup_us = startup_timing.emit("ready", "");
        let slot = residency.slot().clone(); // SHIELD
        let handle = CellHandle { // SHIELD
            epoch,
            generation: generation.id,
            startup_us,
            residency,
            alarm,
            requests: Arc::new(CellRequestAdmission {
                in_flight: AtomicUsize::new(0),
                saturated: AtomicBool::new(false),
                limit: self.max_cell_requests,
            }),
        };
        let lost = {
            let mut cells = self.cells.lock().expect("cell registry poisoned");
            if cells.starting.contains_key(&cell) || cells.published.contains_key(&cell) {
                Some(handle)
            } else {
                (self.alarm_observer)(cell.clone(), alarm);
                cells.starting.insert(cell.clone(), handle); // SHIELD
                None // SHIELD
            } // SHIELD
        }; // SHIELD
        if let Some(handle) = lost { // SHIELD
            let _ = slot // SHIELD
                .turn_cell(&cell, |worker| worker.own_cell(&cell, None)) // SHIELD
                .await;
            drop(handle);
            return Err(anyhow!("cell runtime already exists: {cell}"));
        }
        Ok(EngineCellOpened { // SHIELD
            heap, // SHIELD
            generation: generation.id,
            alarm,
        })
    }

    pub fn engine_cell(&self, cell: &str) -> Option<(u64, bool)> { // SHIELD
        let cells = self.cells.lock().expect("cell registry poisoned");
        cells
            .published
            .get(cell)
            .map(|handle| (handle.epoch, true)) // SHIELD
            .or_else(|| cells.starting.get(cell).map(|handle| (handle.epoch, false))) // SHIELD
    } // SHIELD

    pub fn engine_alarm(&self, cell: &str) -> cellobjects_engine_logic::wake::AlarmSnapshot { // SHIELD
        self.with_alarm_snapshot(cell, |alarm| alarm) // SHIELD
    } // SHIELD

    pub async fn engine_close_cell(&self, cell: &str, epoch: u64) -> (bool, Option<u64>) { // SHIELD
        let mut stopped = Vec::new();
        {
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
                    stopped.extend(residents.remove(cell)); // SHIELD
                } // SHIELD
            } // SHIELD
        } // SHIELD
        let found = !stopped.is_empty(); // SHIELD
        let mut position = None; // SHIELD
        for handle in stopped {
            let sampled = handle // SHIELD
                .residency
                .slot()
                .turn_cell(cell, |worker| { // SHIELD
                    let position = worker.cell_closing_position(cell); // SHIELD
                    let _ = worker.own_cell(cell, None); // SHIELD
                    position // SHIELD
                }) // SHIELD
                .await; // SHIELD
            position = position.max(sampled); // SHIELD
            drop(handle);
        }
        crate::js::release_root_facets(cell, epoch, crate::js::RootRelease::Stop).await;
        (found, position) // SHIELD
    } // SHIELD

    pub fn engine_fetch_cell( // SHIELD
        &self,
        cell: String,
        name: Option<String>,
        request: RuntimeFetch,
        lifetime: Arc<RequestCancellationLifetime>,
    ) -> anyhow::Result<Option<EngineCellRun<HttpResponse>>> { // SHIELD
        let RuntimeFetch {
            url,
            method,
            body,
            headers,
            request_id: _, // SHIELD
            order, // SHIELD
        } = request; // SHIELD
        let Some(admitted) = self.admit_cell_request(&cell)? else { // SHIELD
            return Ok(None);
        };
        let AdmittedCellRequest {
            affiliation,
            permit,
        } = admitted;
        let (reply, answer) = tokio::sync::oneshot::channel(); // SHIELD
        let job = CellJob::Fetch {
            request_id: Some(lifetime.request_id()), // SHIELD
            scope: cell,
            name,
            url,
            method,
            body,
            headers,
            reply,
            order,
        };
        let app = affiliation.slot().app_waits(); // SHIELD
        let (driving, driver) = watched(drive_cell_inner( // SHIELD
            affiliation,
            job,
            Some(self.alarm_reporter.clone()),
            Limit::caller_waits(Some(lifetime.clone()), app), // SHIELD
            Some(lifetime), // SHIELD
        ));
        tokio::spawn(async move {
            let _permit = permit;
            let _ = driving.await; // SHIELD
        }); // SHIELD
        Ok(Some(EngineCellRun { answer, driver })) // SHIELD
    } // SHIELD

    pub fn engine_rpc_cell( // SHIELD
        &self,
        cell: String,
        name: Option<String>,
        method: String,
        args: js::RpcData,
        lifetime: Arc<RequestCancellationLifetime>,
    ) -> anyhow::Result<EngineCellRun<js::RpcOutcome>> { // SHIELD
        let isolate = self.cell_isolate(&cell)?;
        let (reply, answer) = tokio::sync::oneshot::channel(); // SHIELD
        let job = CellJob::Rpc {
            request_id: Some(lifetime.request_id()), // SHIELD
            scope: cell, // SHIELD
            name, // SHIELD
            method, // SHIELD
            args, // SHIELD
            reply, // SHIELD
        }; // SHIELD
        let app = isolate.slot().app_waits(); // SHIELD
        let (driving, driver) = watched(drive_cell_inner( // SHIELD
            isolate,
            job,
            Some(self.alarm_reporter.clone()),
            Limit::caller_waits(Some(lifetime.clone()), app), // SHIELD
            Some(lifetime), // SHIELD
        ));
        tokio::spawn(async move {
            let _ = driving.await; // SHIELD
        }); // SHIELD
        Ok(EngineCellRun { answer, driver }) // SHIELD
    } // SHIELD

    pub fn engine_fire_alarm( // SHIELD
        &self, // SHIELD
        cell: String,
        scheduled_ms: i64,
        engine_deaths: u32, // SHIELD
        lifetime: Arc<RequestCancellationLifetime>,
    ) -> anyhow::Result<EngineAlarmRun> { // SHIELD
        let isolate = self.cell_isolate(&cell)?;
        let (time, limit) = if js::runtime_supplies(&cell) { // SHIELD
            (None, Limit::no_caller()) // SHIELD
        } else { // SHIELD
            let app = isolate.slot().app_waits(); // SHIELD
            ( // SHIELD
                lower(app.alarm, crate::engine_api::alarm_run()), // SHIELD
                Limit::alarm_run(), // SHIELD
            ) // SHIELD
        }; // SHIELD
        let (reply, answer) = tokio::sync::oneshot::channel(); // SHIELD
        let job = CellJob::Alarm {
            request_id: Some(lifetime.request_id()), // SHIELD
            scope: cell, // SHIELD
            scheduled_ms,
            claim: js::AlarmDispatch::Due,
            engine_deaths, // SHIELD
            time, // SHIELD
            reply, // SHIELD
        }; // SHIELD
        let (driving, driver) = watched(drive_cell_inner( // SHIELD
            isolate,
            job,
            Some(self.alarm_reporter.clone()),
            limit,
            Some(lifetime), // SHIELD
        )); // SHIELD
        let drive = tokio::spawn(driving); // SHIELD
        Ok(EngineAlarmRun { // SHIELD
            answer, // SHIELD
            drive, // SHIELD
            driver, // SHIELD
        }) // SHIELD
    } // SHIELD
} // SHIELD

impl EngineAlarmRun { // SHIELD
    pub async fn outcome( // SHIELD
        self, // SHIELD
        manager: &RuntimeManager, // SHIELD
        cell: &str,
    ) -> anyhow::Result<(
        cellobjects_engine_logic::wake::AlarmSnapshot, // SHIELD
        Option<u64>, // SHIELD
        Option<anyhow::Error>, // SHIELD
    )> { // SHIELD
        let result = self
            .answer
            .await
            .context("cell isolate dropped alarm result")?;
        match result {
            Ok((alarm, wrote)) => {
                let cell = cell.to_string();
                let drive = self.drive; // SHIELD
                tokio::spawn(async move {
                    let failure = match drive.await {
                        Ok(Ok(_)) => return,
                        Ok(Err(error)) => format!("{error:#}"),
                        Err(panic) => panic.to_string(),
                    };
                    tracing::warn!(
                        event = "alarm_leftover_work_failed",
                        scope = %cell,
                        failure = %failure,
                        "work an alarm handler left pending ended in a failure"
                    );
                });
                Ok((alarm, wrote, None)) // SHIELD
            } // SHIELD
            Err(error) if error.is::<js::AlarmUnread>() || error.is::<js::AlarmNotAdmitted>() => { // SHIELD
                let _ = self.drive.await; // SHIELD
                Err(error) // SHIELD
            }
            Err(error) => {
                let final_write = self.drive.await.context("cell alarm drive panicked")??; // SHIELD
                let alarm = manager.engine_alarm(cell); // SHIELD
                let position = final_write.max(js::failed_write_position(&error)); // SHIELD
                Ok((alarm, position, Some(error))) // SHIELD
            } // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

impl StatelessRuntime {
    pub async fn engine_rpc( // SHIELD
        &self,
        entrypoint: String,
        props: Vec<u8>,
        operation: crate::WorkerRpcOperation,
        lifetime: Arc<RequestCancellationLifetime>,
    ) -> anyhow::Result<Vec<u8>> {
        let request = lifetime.request_id(); // SHIELD
        self.dispatch_engine(StatelessVerb::Rpc, lifetime, move |reply| { // SHIELD
            crate::WorkerJob::Rpc {
                entrypoint,
                operation,
                props,
                invocation_limits: None,
                host_request: Some(request), // SHIELD
                reply, // SHIELD
            } // SHIELD
        }) // SHIELD
        .await // SHIELD
    } // SHIELD

    pub async fn engine_queue( // SHIELD
        &self, // SHIELD
        batch: js::QueueBatch,
        lifetime: Arc<RequestCancellationLifetime>,
    ) -> anyhow::Result<js::QueueDispatchResult> {
        let queued_at = Instant::now();
        let request = lifetime.request_id(); // SHIELD
        self.dispatch_engine(StatelessVerb::Queue, lifetime, move |reply| { // SHIELD
            crate::WorkerJob::Queue {
                queued_at,
                batch,
                host_request: Some(request), // SHIELD
                reply, // SHIELD
            } // SHIELD
        }) // SHIELD
        .await // SHIELD
    } // SHIELD

    async fn dispatch_engine<T: Send + 'static>( // SHIELD
        &self,
        verb: StatelessVerb,
        lifetime: Arc<RequestCancellationLifetime>,
        make_job: impl FnOnce(tokio::sync::oneshot::Sender<anyhow::Result<T>>) -> crate::WorkerJob,
    ) -> anyhow::Result<T> {
        let cancellation = RequestCancellationGuard::shared(lifetime); // SHIELD
        let shedding = crate::host_services::node_is_shedding(); // SHIELD
        self.dispatch_stateless(verb, shedding, move |reply| StatelessWorkerJob { // SHIELD
            job: make_job(reply), // SHIELD
            cancellation,
        })
        .await
    }
}

impl RuntimeManager {
    pub fn engine_ws_message( // SHIELD
        &self,
        cell: String,
        ws_id: u64,
        data: js::WsIn,
        started: tokio::sync::oneshot::Sender<()>,
        lifetime: Arc<RequestCancellationLifetime>,
    ) -> anyhow::Result<EngineCellRun<js::WsDispatch>> { // SHIELD
        let isolate = self.cell_isolate(&cell)?;
        let (reply, answer) = tokio::sync::oneshot::channel(); // SHIELD
        let job = CellJob::WsMessage {
            scope: cell,
            ws_id,
            facet_opening: None,
            request_id: Some(lifetime.request_id()), // SHIELD
            data,
            started: Some(started),
            reply,
        };
        Ok(self.engine_ws_event(isolate, job, answer, lifetime)) // SHIELD
    } // SHIELD

    pub fn engine_ws_closed( // SHIELD
        &self,
        cell: String,
        ws_id: u64,
        code: u16,
        reason: String,
        was_clean: bool,
        lifetime: Arc<RequestCancellationLifetime>,
    ) -> anyhow::Result<EngineCellRun<Option<u64>>> { // SHIELD
        let isolate = self.cell_isolate(&cell)?;
        let (reply, answer) = tokio::sync::oneshot::channel(); // SHIELD
        let job = CellJob::WsClosed {
            scope: cell,
            ws_id,
            facet_opening: None,
            request_id: Some(lifetime.request_id()), // SHIELD
            code,
            reason,
            was_clean,
            reply,
        };
        Ok(self.engine_ws_event(isolate, job, answer, lifetime)) // SHIELD
    } // SHIELD

    pub fn engine_ws_open( // SHIELD
        &self,
        cell: String,
        ws_id: u64,
        protocol: String,
        lifetime: Arc<RequestCancellationLifetime>,
    ) -> anyhow::Result<EngineCellRun<Option<u64>>> { // SHIELD
        let isolate = self.cell_isolate(&cell)?;
        let (reply, answer) = tokio::sync::oneshot::channel(); // SHIELD
        let job = CellJob::WsOpen {
            scope: cell,
            ws_id,
            facet_opening: None,
            request_id: Some(lifetime.request_id()), // SHIELD
            protocol, // SHIELD
            reply, // SHIELD
        }; // SHIELD
        Ok(self.engine_ws_event(isolate, job, answer, lifetime)) // SHIELD
    } // SHIELD

    fn engine_ws_event<T>( // SHIELD
        &self, // SHIELD
        isolate: crate::pool::Affiliation,
        job: CellJob,
        answer: tokio::sync::oneshot::Receiver<anyhow::Result<T>>, // SHIELD
        lifetime: Arc<RequestCancellationLifetime>,
    ) -> EngineCellRun<T> { // SHIELD
        let (driving, driver) = watched(drive_cell_inner( // SHIELD
            isolate,
            job,
            Some(self.alarm_reporter.clone()),
            Limit::no_caller(), // SHIELD
            Some(lifetime), // SHIELD
        ));
        tokio::spawn(async move {
            let _ = driving.await; // SHIELD
        }); // SHIELD
        EngineCellRun { answer, driver } // SHIELD
    } // SHIELD
} // SHIELD
