use std::collections::HashMap;
use std::future::Future;
use std::path::Component;
use std::path::Path;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;

use cellobjects::engine_api::answer_positions;
use cellobjects::host_channels::AskedSave;
use cellobjects::js::NotBegun;
use cellobjects::js::RequestBodyGuard;
use cellobjects::js::RequestId;
use cellobjects::js::RpcData;
use cellobjects::runtime::EngineCellStorage;
use cellobjects::runtime::RequestCancellationLifetime;
use cellobjects::runtime::RuntimeFetch;
use cellobjects::runtime::RuntimeManager;
use cellobjects_engine_wire::conn::bounded_error as error;
use cellobjects_engine_wire::conn::Conn;
use cellobjects_engine_wire::conn::EngineSide;
use cellobjects_engine_wire::conn::Owner;
use cellobjects_engine_wire::conn::Responder;
use cellobjects_engine_wire::v1;
use cellobjects_engine_wire::v1::from_engine::Msg as FromMsg;
use cellobjects_engine_wire::v1::to_engine::Msg as ToMsg;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::sync::watch;

use crate::bodies;
use crate::capture;
use crate::egress::Orders;
use crate::generations::EngineSettings;
use crate::generations::Generations;
use crate::serve;

#[derive(Default)]
pub struct Tracker {
    count: Mutex<usize>,
    changed: tokio::sync::Notify,
}

pub struct Working(Arc<Tracker>);

impl Tracker {
    pub fn enter(self: &Arc<Self>) -> Working {
        *self.count.lock().expect("tracker poisoned") += 1;
        Working(self.clone())
    }

    async fn idle(&self) {
        loop {
            let mut changed = std::pin::pin!(self.changed.notified());
            changed.as_mut().enable();
            if *self.count.lock().expect("tracker poisoned") == 0 {
                return;
            }
            changed.await;
        }
    }
}

impl Drop for Working {
    fn drop(&mut self) {
        *self.0.count.lock().expect("tracker poisoned") -= 1;
        self.0.changed.notify_waiters();
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Phase {
    Opening,
    Open,
    Published,
    Releasing,
}

enum Out {
    Event {
        msg: FromMsg,
        req_id: u64,
        upload: Option<bodies::Upload>,
    },
    Reply(Responder<EngineSide>, FromMsg, Option<bodies::Upload>),
}

enum Job {
    Open(Responder<EngineSide>, v1::OpenCell),
    Release(Responder<EngineSide>, v1::ReleaseCell),
}

pub struct Lane {
    runtime: RuntimeManager,
    pub cell: String,
    pub epoch: u64,
    out: mpsc::UnboundedSender<Out>,
    sealed: Mutex<bool>,
    phase: Mutex<Phase>,
    jobs: mpsc::UnboundedSender<Job>,
    tickets: AtomicU64,
    auto_responses: AtomicU64,
    leaving: watch::Sender<bool>,
    pub work: Arc<Tracker>,
}

impl Lane {
    fn new(
        runtime: RuntimeManager,
        owner: &Owner,
    ) -> (
        Arc<Self>,
        mpsc::UnboundedReceiver<Out>,
        mpsc::UnboundedReceiver<Job>,
    ) {
        let (out, queued) = mpsc::unbounded_channel();
        let (jobs, waiting) = mpsc::unbounded_channel();
        let lane = Arc::new(Self {
            runtime,
            cell: owner.cell.clone(),
            epoch: owner.epoch,
            out,
            sealed: Mutex::new(false),
            phase: Mutex::new(Phase::Opening),
            jobs,
            tickets: AtomicU64::new(0),
            auto_responses: AtomicU64::new(0),
            leaving: watch::Sender::new(false),
            work: Arc::default(),
        });
        (lane, queued, waiting)
    }

    pub fn version(&self, sequence: u64) -> v1::Version {
        v1::Version {
            epoch: self.epoch,
            sequence,
        }
    }

    pub fn next_auto_response(&self) -> v1::Version {
        self.version(self.auto_responses.fetch_add(1, Ordering::Relaxed) + 1)
    }

    pub fn event(&self, msg: FromMsg, req_id: u64) {
        self.event_with(msg, req_id, None);
    }

    pub fn event_with(&self, msg: FromMsg, req_id: u64, upload: Option<bodies::Upload>) {
        let sealed = locked(&self.sealed);
        if !*sealed {
            crate::trace::cell_event(&self.cell, self.epoch, req_id, &msg);
            let _ = self.out.send(Out::Event { msg, req_id, upload });
        }
    }

    pub fn reply(&self, responder: Responder<EngineSide>, msg: FromMsg) {
        self.reply_with(responder, msg, None);
    }

    pub fn reply_with(
        &self,
        responder: Responder<EngineSide>,
        msg: FromMsg,
        upload: Option<bodies::Upload>,
    ) {
        crate::trace::cell_reply(&self.cell, self.epoch, responder.op(), &msg);
        let _sealed = self.sealed.lock().expect("lane poisoned");
        let _ = self.out.send(Out::Reply(responder, msg, upload));
    }

    fn finish(&self, responder: Responder<EngineSide>, msg: FromMsg) {
        crate::trace::cell_reply(&self.cell, self.epoch, responder.op(), &msg);
        let mut sealed = self.sealed.lock().expect("lane poisoned");
        *sealed = true;
        let _ = self.out.send(Out::Reply(responder, msg, None));
    }

    pub fn next_ticket(&self) -> u64 {
        self.tickets.fetch_add(1, Ordering::Relaxed) + 1
    }

    pub async fn leaving(&self) {
        let mut leaving = self.leaving.subscribe();
        let _ = leaving.wait_for(|leaving| *leaving).await;
    }

    pub(crate) fn phase(&self) -> Phase {
        *self.phase.lock().expect("lane poisoned")
    }
}



async fn outbox(conn: Conn<EngineSide>, owner: Owner, mut queued: mpsc::UnboundedReceiver<Out>) {
    while let Some(out) = queued.recv().await {
        match out {
            Out::Event { msg, req_id, upload } => {
                let message = v1::FromEngine {
                    cell: owner.cell.clone(),
                    epoch: owner.epoch,
                    req_id,
                    msg: Some(msg),
                    ..Default::default()
                };
                bodies::event(&conn, message, upload).await;
            }
            Out::Reply(responder, msg, upload) => serve::reply_with(responder, msg, upload).await,
        }
    }
}

#[derive(Clone)]
pub struct Caller {
    pub owner: Owner,
    pub run: Arc<RequestCancellationLifetime>,
    pub lane: Option<Arc<Lane>>,
    pub sockets: GivenSockets,
}

impl Caller {
    pub async fn gone(&self, closed: impl Future<Output = ()>) {
        let loaded = self.run.loader().is_some();
        if self.lane.is_some() || loaded {
            closed.await;
            if loaded || self.run.run_was_ended() {
                return;
            }
        }
        std::future::pending().await
    }
}

#[derive(Clone, Default)]
pub struct GivenSockets(Arc<Mutex<Vec<(u64, String)>>>);

impl GivenSockets {
    pub fn give(&self, id: u64, scope: &str) {
        self.0
            .lock()
            .expect("given sockets poisoned")
            .push((id, scope.to_string()));
    }

    pub fn has(&self, id: u64, scope: &str) -> bool {
        self.0
            .lock()
            .expect("given sockets poisoned")
            .iter()
            .any(|(given, of)| *given == id && of == scope)
    }
}

#[derive(Default)]
pub struct Requests {
    running: Mutex<HashMap<RequestId, Caller>>,
}

impl Requests {
    pub fn insert(&self, id: RequestId, caller: Caller) {
        self.running
            .lock()
            .expect("request table poisoned")
            .insert(id, caller);
    }

    pub fn remove(&self, id: RequestId) {
        self.running
            .lock()
            .expect("request table poisoned")
            .remove(&id);
    }

    pub fn get(&self, id: Option<RequestId>) -> Option<Caller> {
        let id = id?;
        let running = self.running.lock().expect("request table poisoned");
        if let Some(caller) = running.get(&id) {
            return Some(caller.clone());
        }
        let run = RequestCancellationLifetime::named(id)?;
        let caller = running.get(&run.loader()?)?.clone();
        Some(Caller { run, ..caller })
    }
}

pub(crate) struct Run {
    cell: String,
    req_id: u64,
    pub(crate) lifetime: Arc<RequestCancellationLifetime>,
    stop: Mutex<Option<oneshot::Sender<()>>>,
    aborted: Mutex<Option<v1::AbortReason>>,
    sockets: GivenSockets,
}

impl Run {
    fn abort(&self, reason: v1::AbortReason, deliver_to_handler: bool) {
        self.aborted
            .lock()
            .expect("run poisoned")
            .get_or_insert(reason);
        match reason {
            v1::AbortReason::Disconnected if !deliver_to_handler => {
                self.lifetime.publish_disconnect();
                if let Some(stop) = self.stop.lock().expect("run poisoned").take() {
                    let _ = stop.send(());
                }
            }
            v1::AbortReason::ShuttingDown => self.lifetime.publish_abort_for_shutdown(),
            _ => self.lifetime.publish_abort(),
        }
    }

    fn aborted_kind(&self) -> Option<v1::ErrorKind> {
        self.aborted
            .lock()
            .expect("run poisoned")
            .map(|reason| match reason {
                v1::AbortReason::ShuttingDown => v1::ErrorKind::ShuttingDown,
                _ => v1::ErrorKind::Cancelled,
            })
    }
}

fn locked<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[derive(Default)]
pub struct Lanes {
    lanes: Mutex<HashMap<String, Arc<Lane>>>,
}

impl Lanes {
    pub(crate) fn get(&self, cell: &str) -> Option<Arc<Lane>> {
        locked(&self.lanes).get(cell).cloned()
    }

    pub fn alarm_moved(&self, cell: &str, alarm: cellobjects_engine_logic::wake::AlarmSnapshot) {
        if let Some(lane) = self.get(cell) {
            let moved = v1::AlarmMoved {
                alarm: Some(alarm_snapshot(alarm)),
            };
            lane.event(FromMsg::AlarmMoved(moved), 0);
        }
    }

    pub fn saved(&self, cell: &str, epoch: u64, position: u64) {
        if let Some(lane) = self.get(cell).filter(|lane| lane.epoch == epoch) {
            let ticket = v1::Ticket {
                id: lane.next_ticket(),
                channel: v1::Channel::Sync as i32,
                positions: Some(v1::GatePositions {
                    write: Some(position),
                    observed: None,
                }),
                sampled_epoch: Some(epoch),
            };
            let report = v1::TurnReport {
                tickets: vec![ticket],
                ..Default::default()
            };
            lane.event(FromMsg::TurnReport(report), 0);
        }
    }
}

impl Lanes {
    pub fn arm_wake(
        &self,
        cell: &str,
        alarm: cellobjects_engine_logic::wake::AlarmSnapshot,
        req_id: u64,
    ) {
        if let Some(lane) = self.get(cell) {
            let arm = v1::ArmWake {
                alarm: Some(alarm_snapshot(alarm)),
            };
            lane.event(FromMsg::ArmWake(arm), req_id);
        }
    }
}

pub fn alarm_snapshot(alarm: cellobjects_engine_logic::wake::AlarmSnapshot) -> v1::AlarmSnapshot {
    v1::AlarmSnapshot {
        at_ms: alarm.at_ms(),
        source: alarm.source().map(|source| v1::AlarmSource {
            position: source.position,
        }),
    }
}

pub(crate) fn positions<T: cellobjects::engine_api::GatedAnswer>(
    result: &anyhow::Result<T>,
) -> Option<v1::GatePositions> {
    answer_positions(result).map(told)
}

pub(crate) fn told((save, observed): (Option<&AskedSave>, Option<u64>)) -> v1::GatePositions {
    v1::GatePositions { write: save.map(AskedSave::told), observed }
}

pub(crate) fn failed(failure: &anyhow::Error) -> v1::Error {
    let kind = if cellobjects::engine_api::exceeded_cpu_limit(failure) {
        v1::ErrorKind::CpuExceeded
    } else if cellobjects::engine_api::exceeded_memory_limit(failure) {
        v1::ErrorKind::MemoryExceeded
    } else {
        v1::ErrorKind::HandlerFailed
    };
    error(kind, &format!("{failure:#}"))
}

pub struct Cells {
    runtime: tokio::runtime::Handle,
    settings: Arc<EngineSettings>,
    generations: Arc<Generations>,
    lanes: Arc<Lanes>,
    requests: Arc<Requests>,
    orders: Arc<Orders>,
    runs: Mutex<HashMap<u64, Arc<Run>>>,
}

type Refused = Box<(Responder<EngineSide>, FromMsg)>;

impl Cells {
    pub fn new(
        runtime: tokio::runtime::Handle,
        settings: Arc<EngineSettings>,
        generations: Arc<Generations>,
        lanes: Arc<Lanes>,
        requests: Arc<Requests>,
        orders: Arc<Orders>,
    ) -> Arc<Self> {
        Arc::new(Self {
            runtime,
            settings,
            generations,
            lanes,
            requests,
            orders,
            runs: Mutex::default(),
        })
    }

    pub fn dispatch(
        self: &Arc<Self>,
        conn: &Conn<EngineSide>,
        owner: &Owner,
        op: u64,
        msg: ToMsg,
        responder: Responder<EngineSide>,
    ) -> Option<(ToMsg, Responder<EngineSide>)> {
        let refused = match msg {
            ToMsg::OpenCell(open) => self.open(conn, owner, responder, open),
            ToMsg::PublishCell(_) => self.publish(owner, responder),
            ToMsg::ReleaseCell(release) => self.release(owner, responder, release),
            ToMsg::FetchCell(fetch) => self.fetch(conn, owner, op, responder, fetch),
            ToMsg::RpcCell(rpc) => self.rpc(conn, owner, op, responder, rpc),
            ToMsg::FireAlarm(fire) => self.fire_alarm(owner, op, responder, fire),
            other => return Some((other, responder)),
        };
        if let Err(refused) = refused {
            let (responder, msg) = *refused;
            self.runtime.spawn(serve::reply(responder, msg));
        }
        None
    }

    pub fn abort(&self, owner: &Owner, abort: &v1::Abort) -> bool {
        let runs = self.runs.lock().expect("runs poisoned");
        let run = match abort.target {
            Some(v1::abort::Target::TargetOp(op)) => runs.get(&op),
            Some(v1::abort::Target::TargetReqId(id)) => runs
                .values()
                .find(|run| run.req_id == id && run.cell == owner.cell),
            None => None,
        };
        let run = run.cloned();
        drop(runs);
        let Some(run) = run else { return false };
        run.abort(abort.reason(), abort.deliver_to_handler);
        true
    }

    pub fn stop_comes(&self, owner: &Owner) {
        if owner.cell.is_empty() {
            cellobjects::js::every_object_stops();
            return;
        }
        let lanes = self.lanes.lanes.lock().expect("lanes poisoned");
        if lanes
            .get(&owner.cell)
            .is_some_and(|lane| lane.epoch == owner.epoch)
        {
            cellobjects::js::object_stops(&owner.cell);
        }
    }

    pub(crate) fn lane(&self, owner: &Owner) -> Result<Arc<Lane>, v1::Error> {
        let Some(lane) = self.lanes.get(&owner.cell) else {
            return Err(error(
                v1::ErrorKind::NotFound,
                &format!("cell {} is not open in this engine", owner.cell),
            ));
        };
        if lane.epoch != owner.epoch {
            return Err(error(
                v1::ErrorKind::StaleEpoch,
                &format!(
                    "cell {} is open at epoch {}, not {}",
                    owner.cell, lane.epoch, owner.epoch
                ),
            ));
        }
        Ok(lane)
    }

    pub(crate) fn published(&self, owner: &Owner) -> Result<(Arc<Lane>, RuntimeManager), v1::Error> {
        let lane = self.lane(owner)?;
        if lane.phase() != Phase::Published {
            return Err(error(
                v1::ErrorKind::NotFound,
                &format!("cell {} is not published", owner.cell),
            ));
        }
        let cells = lane.runtime.clone();
        Ok((lane, cells))
    }

    fn open(
        self: &Arc<Self>,
        conn: &Conn<EngineSide>,
        owner: &Owner,
        responder: Responder<EngineSide>,
        open: v1::OpenCell,
    ) -> Result<(), Refused> {
        let refuse = |error| FromMsg::OpenCellReply(v1::OpenCellReply {
            error: Some(error),
            ..Default::default()
        });
        let checked = self.may_open(owner, &open);
        let cells = match checked {
            Ok(cells) => cells,
            Err(error) => return Err(Box::new((responder, refuse(error)))),
        };
        let (lane, queued, waiting) = Lane::new(cells.clone(), owner);
        self.lanes
            .lanes
            .lock()
            .expect("lanes poisoned")
            .insert(owner.cell.clone(), lane.clone());
        let lane_owner = Owner {
            cell: owner.cell.clone(),
            epoch: owner.epoch,
            req_id: 0,
        };
        self.runtime.spawn(outbox(conn.clone(), lane_owner, queued));
        self.runtime
            .spawn(self.clone().lifecycle(lane.clone(), cells, waiting));
        let _ = lane.jobs.send(Job::Open(responder, open));
        Ok(())
    }

    fn may_open(&self, owner: &Owner, open: &v1::OpenCell) -> Result<RuntimeManager, v1::Error> {
        let invalid = |text: &str| error(v1::ErrorKind::InvalidArgument, text);
        if owner.cell.is_empty() || owner.epoch == 0 {
            return Err(invalid("OpenCell names no cell or no epoch"));
        }
        if let Some(lane) = self.lanes.get(&owner.cell) {
            return Err(invalid(&format!(
                "cell {} is open already, at epoch {}",
                owner.cell, lane.epoch
            )));
        }
        let Some(cells) = self.generations.cells(&open.app) else {
            return Err(invalid("no generation is adopted"));
        };
        let Some(data_dir) = &self.settings.data_dir else {
            return Err(invalid("Init named no data_dir, so no cell can be opened"));
        };
        if !inside(data_dir, Path::new(&open.path)) {
            return Err(invalid(&format!(
                "{} is outside the engine's directory",
                open.path
            )));
        }
        capture::cell_opening(
            &owner.cell,
            owner.epoch,
            open.unreplicated,
            open.vfs.as_deref(),
        )?;
        Ok(cells)
    }

    async fn lifecycle(
        self: Arc<Self>,
        lane: Arc<Lane>,
        cells: RuntimeManager,
        mut jobs: mpsc::UnboundedReceiver<Job>,
    ) {
        let mut here = true;
        while let Some(job) = jobs.recv().await {
            match job {
                Job::Open(responder, open) => {
                    let opened = open_cell(&cells, &lane, open).await;
                    match opened {
                        Ok(reply) => {
                            let mut phase = lane.phase.lock().expect("lane poisoned");
                            if *phase == Phase::Opening {
                                *phase = Phase::Open;
                            }
                            drop(phase);
                            lane.reply(responder, FromMsg::OpenCellReply(reply));
                        }
                        Err(error) => {
                            self.forget(&lane);
                            here = false;
                            let reply = v1::OpenCellReply {
                                error: Some(error),
                                ..Default::default()
                            };
                            lane.finish(responder, FromMsg::OpenCellReply(reply));
                        }
                    }
                }
                Job::Release(responder, _) if !here => {
                    let gone = error(v1::ErrorKind::NotFound, "the cell did not open");
                    let reply = v1::ReleaseCellReply {
                        error: Some(gone),
                        final_position: None,
                    };
                    lane.reply(responder, FromMsg::ReleaseCellReply(reply));
                }
                Job::Release(responder, release) => {
                    let reply = self.release_cell(&cells, &lane, release).await;
                    if reply.error.is_none() {
                        here = false;
                        lane.finish(responder, FromMsg::ReleaseCellReply(reply));
                    } else {
                        lane.reply(responder, FromMsg::ReleaseCellReply(reply));
                    }
                }
            }
            if !here {
                jobs.close();
            }
        }
    }

    fn forget(&self, lane: &Arc<Lane>) {
        let mut lanes = self.lanes.lanes.lock().expect("lanes poisoned");
        if lanes
            .get(&lane.cell)
            .is_some_and(|current| Arc::ptr_eq(current, lane))
        {
            lanes.remove(&lane.cell);
        }
        cellobjects::js::object_is_closed(&lane.cell);
        drop(lanes);
        capture::cell_released(&lane.cell, lane.epoch);
        cellobjects::ws_registry::ws_forget_regular(&lane.cell);
        crate::memory::cell_released();
    }

    async fn release_cell(
        &self,
        cells: &RuntimeManager,
        lane: &Arc<Lane>,
        release: v1::ReleaseCell,
    ) -> v1::ReleaseCellReply {
        if !matches!(release.mode, Some(v1::release_cell::Mode::Swap(_))) {
            cellobjects::js::object_stops(&lane.cell);
        }
        let running: Vec<Arc<Run>> = self
            .runs
            .lock()
            .expect("runs poisoned")
            .values()
            .filter(|run| run.cell == lane.cell)
            .cloned()
            .collect();
        for run in running {
            run.abort(v1::AbortReason::ShuttingDown, true);
        }
        lane.leaving.send_replace(true);
        lane.work.idle().await;
        let mut reply = v1::ReleaseCellReply::default();
        match release.mode {
            Some(v1::release_cell::Mode::Swap(_)) => {
                if let Err(failure) = cells.swap_out_cell(&lane.cell, lane.epoch).await {
                    lane.leaving.send_replace(false);
                    let mut phase = lane.phase.lock().expect("lane poisoned");
                    *phase = match cells.engine_cell(&lane.cell) {
                        Some((_, true)) => Phase::Published,
                        _ => Phase::Open,
                    };
                    reply.error = Some(error(v1::ErrorKind::Internal, &format!("{failure:#}")));
                    return reply;
                }
            }
            Some(v1::release_cell::Mode::Stop(_)) | None => {
                let (_, position) = cells.engine_close_cell(&lane.cell, lane.epoch).await;
                reply.final_position = position;
                if matches!(&release.mode, Some(v1::release_cell::Mode::Stop(stop)) if stop.kind() == v1::StopKind::Discard) {
                    cellobjects::ws_registry::ws_drop_auto_response(&lane.cell);
                }
            }
        }
        self.forget(lane);
        reply
    }

    fn publish(&self, owner: &Owner, responder: Responder<EngineSide>) -> Result<(), Refused> {
        let refuse = |error| FromMsg::PublishCellReply(v1::PublishCellReply { error: Some(error) });
        let lane = match self.lane(owner) {
            Ok(lane) => lane,
            Err(error) => return Err(Box::new((responder, refuse(error)))),
        };
        let mut phase = lane.phase.lock().expect("lane poisoned");
        let published = match *phase {
            Phase::Published => Ok(()),
            Phase::Open => lane.runtime.publish_cell(&owner.cell, owner.epoch)
                .map_err(|failure| error(v1::ErrorKind::Internal, &format!("{failure:#}"))),
            Phase::Opening => Err(error(
                v1::ErrorKind::InvalidArgument,
                "the cell is still opening: publish it after OpenCellReply",
            )),
            Phase::Releasing => Err(error(v1::ErrorKind::NotFound, "the cell is leaving")),
        };
        if published.is_ok() {
            *phase = Phase::Published;
        }
        drop(phase);
        let reply = v1::PublishCellReply {
            error: published.err(),
        };
        lane.reply(responder, FromMsg::PublishCellReply(reply));
        Ok(())
    }

    fn release(
        &self,
        owner: &Owner,
        responder: Responder<EngineSide>,
        release: v1::ReleaseCell,
    ) -> Result<(), Refused> {
        let refuse = |error| {
            FromMsg::ReleaseCellReply(v1::ReleaseCellReply {
                error: Some(error),
                final_position: None,
            })
        };
        let lane = match self.lane(owner) {
            Ok(lane) => lane,
            Err(error) => return Err(Box::new((responder, refuse(error)))),
        };
        {
            let mut phase = lane.phase.lock().expect("lane poisoned");
            if *phase == Phase::Releasing {
                let busy = error(
                    v1::ErrorKind::InvalidArgument,
                    "a release of this cell is under way",
                );
                return Err(Box::new((responder, refuse(busy))));
            }
            *phase = Phase::Releasing;
        }
        if let Err(mpsc::error::SendError(Job::Release(responder, _))) =
            lane.jobs.send(Job::Release(responder, release))
        {
            let gone = error(v1::ErrorKind::NotFound, "the cell is gone");
            return Err(Box::new((responder, refuse(gone))));
        }
        Ok(())
    }

    pub(crate) fn begin(&self, lane: &Arc<Lane>, owner: &Owner, op: u64) -> (Arc<Run>, oneshot::Receiver<()>) {
        let (stop, stopped) = oneshot::channel();
        let run = Arc::new(Run {
            cell: owner.cell.clone(),
            req_id: owner.req_id,
            lifetime: RequestCancellationLifetime::stateless(),
            stop: Mutex::new(Some(stop)),
            aborted: Mutex::new(None),
            sockets: GivenSockets::default(),
        });
        crate::trace::cell_admitted(owner, op, run.lifetime.request_id());
        self.requests.insert(
            run.lifetime.request_id(),
            Caller {
                owner: owner.clone(),
                run: run.lifetime.clone(),
                lane: Some(lane.clone()),
                sockets: run.sockets.clone(),
            },
        );
        self.runs
            .lock()
            .expect("runs poisoned")
            .insert(op, run.clone());
        (run, stopped)
    }

    pub(crate) fn end(&self, op: u64, run: &Run) {
        crate::trace::cell_end(&run.cell, op);
        self.runs.lock().expect("runs poisoned").remove(&op);
        self.requests.remove(run.lifetime.request_id());
    }

    fn fetch(
        self: &Arc<Self>,
        conn: &Conn<EngineSide>,
        owner: &Owner,
        op: u64,
        responder: Responder<EngineSide>,
        fetch: v1::FetchCell,
    ) -> Result<(), Refused> {
        let refuse = |error| {
            FromMsg::FetchCellReply(v1::FetchCellReply {
                error: Some(error),
                ..Default::default()
            })
        };
        let (lane, cells) = match self.published(owner) {
            Ok(found) => found,
            Err(error) => {
                serve::refuse_body(conn, owner, fetch.body.as_ref());
                return Err(Box::new((responder, refuse(error))));
            }
        };
        let body = match serve::claim_waiting(conn, owner, fetch.body) {
            Ok(body) => body,
            Err(error) => return Err(Box::new((responder, refuse(error)))),
        };
        let held = match &body {
            serve::IncomingBody::Stream(stream) => Some(stream.handle()),
            serve::IncomingBody::Whole(_) => None,
        };
        let order = self.orders.take(fetch.order.as_ref(), &owner.cell);
        let working = lane.work.enter();
        let (run, stopped) = self.begin(&lane, owner, op);
        let (this, conn, owner) = (self.clone(), conn.clone(), owner.clone());
        self.runtime.spawn(async move {
            let _working = working;
            let head = fetch.head.unwrap_or_default();
            let started = (|| {
                let body = serve::request_body(body)?;
                let unclaimed = RequestBodyGuard::of(&body);
                let request = RuntimeFetch {
                    url: head.url,
                    method: head.method,
                    body,
                    headers: serve::header_pairs(head.headers),
                    order,
                };
                let started = cells
                    .engine_fetch_cell(
                        owner.cell.clone(),
                        fetch.name,
                        request,
                        run.lifetime.clone(),
                    )
                    .map_err(|failure| error(v1::ErrorKind::NotFound, &format!("{failure:#}")))?
                    .ok_or_else(|| {
                        error(
                            v1::ErrorKind::CellOverloaded,
                            "the cell's request limit is reached",
                        )
                    })?;
                Ok::<_, v1::Error>((started, unclaimed))
            })();
            let (started, unclaimed) = match started {
                Ok(started) => started,
                Err(refusal) => {
                    this.end(op, &run);
                    return lane.reply(responder, refuse(refusal));
                }
            };
            let begins = async {
                if let Some(held) = held {
                    run.lifetime.begun().await;
                    conn.accept(held);
                }
                std::future::pending::<std::convert::Infallible>().await
            };
            let answer = cellobjects::asyncrt::select_biased! {
                "an answer that is ready beats the node giving up on it";
                answer = started.answer => Some(answer.unwrap_or_else(|_| {
                    Err(anyhow::anyhow!("the cell dropped the request"))
                })),
                _ = stopped => None,
                never = begins => match never {},
            };
            let answer = match begun(answer) {
                Ok(answer) => answer,
                Err(never) => {
                    drop(unclaimed);
                    this.orders.give_back(fetch.order.as_ref(), &owner.cell, never.into_order());
                    this.end(op, &run);
                    return lane.reply(responder, refuse(not_begun()));
                }
            };
            if let Some(held) = held {
                conn.accept(held);
            }
            let mut upload = None;
            let reply = match answer {
                None => v1::FetchCellReply {
                    error: Some(error(
                        v1::ErrorKind::Cancelled,
                        "the node stopped waiting for this request",
                    )),
                    ..Default::default()
                },
                Some(answer) => {
                    started.driver.settled().await;
                    let positions = positions(&answer);
                    let answered = match answer {
                        Ok(response)
                            if !crate::websockets::may_answer_with(
                                &owner.cell,
                                response.websocket.as_ref(),
                                &run.sockets,
                            ) =>
                        {
                            Err(error(
                                v1::ErrorKind::Internal,
                                "the cell answered with a WebSocket that it does not hold",
                            ))
                        }
                        Ok(response) => serve::respond(response)
                            .map_err(|failure| error(v1::ErrorKind::Internal, &failure.message)),
                        Err(failure) => Err(failed(&failure)),
                    };
                    let (error, response) = match answered {
                        Ok((response, follows)) => {
                            upload = follows;
                            (None, Some(response))
                        }
                        Err(failure) => (Some(aborted(&run, failure)), None),
                    };
                    v1::FetchCellReply {
                        error,
                        response,
                        positions,
                    }
                }
            };
            lane.reply_with(responder, FromMsg::FetchCellReply(reply), upload);
            started.driver.retired().await;
            lane.event(FromMsg::Retired(v1::Retired {}), owner.req_id);
            this.end(op, &run);
        });
        Ok(())
    }

    fn rpc(
        self: &Arc<Self>,
        conn: &Conn<EngineSide>,
        owner: &Owner,
        op: u64,
        responder: Responder<EngineSide>,
        rpc: v1::RpcCell,
    ) -> Result<(), Refused> {
        let refuse = |error| {
            FromMsg::RpcCellReply(v1::RpcCellReply {
                error: Some(error),
                ..Default::default()
            })
        };
        let refuse_args = |args: Option<v1::RpcData>| {
            if let Some(v1::rpc_data::Kind::V8Stream(handle)) = args.and_then(|args| args.kind) {
                conn.refuse(handle, owner, v1::StreamCode::Refused);
            }
        };
        let (lane, cells) = match self.published(owner) {
            Ok(found) => found,
            Err(error) => {
                refuse_args(rpc.args);
                return Err(Box::new((responder, refuse(error))));
            }
        };
        let args = match rpc.args.and_then(|args| args.kind) {
            Some(v1::rpc_data::Kind::Json(json)) => RpcArgs::Ready(RpcData::Json(json)),
            Some(v1::rpc_data::Kind::V8(bytes)) => RpcArgs::Ready(RpcData::V8(bytes)),
            Some(v1::rpc_data::Kind::V8Stream(handle)) => match conn.claim(handle, owner) {
                Some(stream) => RpcArgs::Stream(stream),
                None => {
                    let missing = error(
                        v1::ErrorKind::InvalidArgument,
                        "the call's arguments are not an open stream of this call",
                    );
                    return Err(Box::new((responder, refuse(missing))));
                }
            },
            None => {
                let missing = error(v1::ErrorKind::InvalidArgument, "the call has no arguments");
                return Err(Box::new((responder, refuse(missing))));
            }
        };
        let order = self.orders.take(rpc.order.as_ref(), &owner.cell);
        let working = lane.work.enter();
        let (run, stopped) = self.begin(&lane, owner, op);
        let (this, owner) = (self.clone(), owner.clone());
        self.runtime.spawn(async move {
            let _working = working;
            let args = match args {
                RpcArgs::Ready(args) => args,
                RpcArgs::Stream(stream) => {
                    let read = tokio::select! {
                        biased;
                        read = bodies::read_rpc_value(stream) => read,
                        () = lane.leaving() => {
                            this.orders.give_back(rpc.order.as_ref(), &owner.cell, order);
                            this.end(op, &run);
                            return lane.reply(responder, refuse(not_begun()));
                        }
                    };
                    match read {
                        Ok(bytes) => RpcData::V8(bytes),
                        Err(failure) => {
                            this.end(op, &run);
                            let lost = error(
                                v1::ErrorKind::InvalidArgument,
                                &format!("the call's arguments: {failure}"),
                            );
                            return lane.reply(responder, refuse(lost));
                        }
                    }
                }
            };
            let started = cells.engine_rpc_cell(
                owner.cell.clone(),
                rpc.name,
                rpc.method,
                args,
                order,
                run.lifetime.clone(),
            );
            let started = match started {
                Ok(started) => started,
                Err(failure) => {
                    this.end(op, &run);
                    let gone = error(v1::ErrorKind::NotFound, &format!("{failure:#}"));
                    return lane.reply(responder, refuse(gone));
                }
            };
            let answer = cellobjects::asyncrt::select_biased! {
                "an answer that is ready beats the node giving up on it";
                answer = started.answer => Some(answer.unwrap_or_else(|_| {
                    Err(anyhow::anyhow!("the cell dropped the call"))
                })),
                _ = stopped => None,
            };
            let answer = match begun(answer) {
                Ok(answer) => answer,
                Err(never) => {
                    this.orders.give_back(rpc.order.as_ref(), &owner.cell, never.into_order());
                    this.end(op, &run);
                    return lane.reply(responder, refuse(not_begun()));
                }
            };
            let mut upload = None;
            let reply = match answer {
                None => v1::RpcCellReply {
                    error: Some(error(
                        v1::ErrorKind::Cancelled,
                        "the node stopped waiting for this call",
                    )),
                    ..Default::default()
                },
                Some(answer) => {
                    started.driver.settled().await;
                    let positions = positions(&answer);
                    let (error, data) = match answer {
                        Ok(outcome) => {
                            let (data, follows) = bodies::rpc_data(outcome.data);
                            upload = follows;
                            (None, Some(data))
                        }
                        Err(failure) => (Some(aborted(&run, failed(&failure))), None),
                    };
                    v1::RpcCellReply {
                        error,
                        data,
                        positions,
                    }
                }
            };
            lane.reply_with(responder, FromMsg::RpcCellReply(reply), upload);
            started.driver.retired().await;
            lane.event(FromMsg::Retired(v1::Retired {}), owner.req_id);
            this.end(op, &run);
        });
        Ok(())
    }

    fn fire_alarm(
        self: &Arc<Self>,
        owner: &Owner,
        op: u64,
        responder: Responder<EngineSide>,
        fire: v1::FireAlarm,
    ) -> Result<(), Refused> {
        let refuse = |error| {
            FromMsg::FireAlarmReply(v1::FireAlarmReply {
                error: Some(error),
                ..Default::default()
            })
        };
        let (lane, cells) = match self.published(owner) {
            Ok(found) => found,
            Err(error) => return Err(Box::new((responder, refuse(error)))),
        };
        let working = lane.work.enter();
        let (run, _stopped) = self.begin(&lane, owner, op);
        let (this, owner) = (self.clone(), owner.clone());
        self.runtime.spawn(async move {
            let _working = working;
            let started =
                cells.engine_fire_alarm(owner.cell.clone(), fire.scheduled_ms, fire.engine_deaths, run.lifetime.clone());
            let started = match started {
                Ok(started) => started,
                Err(failure) => {
                    this.end(op, &run);
                    let gone = error(v1::ErrorKind::NotFound, &format!("{failure:#}"));
                    return lane.reply(responder, refuse(gone));
                }
            };
            let driver = started.driver.clone();
            let reply = match started.outcome(&cells, &owner.cell).await {
                Ok((alarm, write, failure)) => {
                    if let Some(failure) = failure {
                        let failure = format!("{failure:#}");
                        if run.aborted_kind().is_some() {
                            tracing::info!(event = "alarm_handler_stopped", cell = %owner.cell, epoch = owner.epoch, %failure);
                        } else {
                            tracing::warn!(event = "alarm_handler_failed", cell = %owner.cell, epoch = owner.epoch, %failure);
                        }
                    }
                    driver.settled().await;
                    v1::FireAlarmReply {
                        error: None,
                        alarm: Some(alarm_snapshot(alarm)),
                        positions: Some(told((write.as_ref(), None))),
                    }
                }
                Err(failure)
                    if failure.is::<cellobjects::js::AlarmNotAdmitted>()
                        && run.aborted_kind().is_none() =>
                {
                    this.end(op, &run);
                    let refusal = error(v1::ErrorKind::CellOverloaded, &format!("{failure:#}"));
                    return lane.reply(responder, refuse(refusal));
                }
                Err(failure) => v1::FireAlarmReply {
                    error: Some(aborted(&run, failed(&failure))),
                    ..Default::default()
                },
            };
            lane.reply(responder, FromMsg::FireAlarmReply(reply));
            driver.retired().await;
            lane.event(FromMsg::Retired(v1::Retired {}), owner.req_id);
            this.end(op, &run);
        });
        Ok(())
    }
}

fn begun<T>(answer: Option<anyhow::Result<T>>) -> Result<Option<anyhow::Result<T>>, NotBegun> {
    match answer {
        Some(Err(failure)) => failure.downcast().map_or_else(|other| Ok(Some(Err(other))), Err),
        answer => Ok(answer),
    }
}

fn not_begun() -> v1::Error {
    error(
        v1::ErrorKind::NotBegun,
        "the object stopped before the request began",
    )
}

pub(crate) fn aborted(run: &Run, failure: v1::Error) -> v1::Error {
    match run.aborted_kind() {
        Some(kind) => error(kind, &failure.message),
        None => failure,
    }
}

async fn open_cell(
    cells: &RuntimeManager,
    lane: &Lane,
    open: v1::OpenCell,
) -> Result<v1::OpenCellReply, v1::Error> {
    if open.unreplicated {
        if let Some(parent) = Path::new(&open.path).parent() {
            std::fs::create_dir_all(parent).map_err(|failure| {
                error(
                    v1::ErrorKind::Io,
                    &format!("create {}: {failure}", parent.display()),
                )
            })?;
        }
        restored_alarm(lane, &open.path).await?;
    }
    let storage = EngineCellStorage {
        path: open.path,
        replicated_wake: open.replicated_wake,
        vfs: open.vfs,
    };
    let opened = cells
        .engine_open_cell(lane.cell.clone(), lane.epoch, open.fresh, storage)
        .await
        .map_err(|failure| error(v1::ErrorKind::RuntimeFailed, &format!("{failure:#}")))?;
    Ok(v1::OpenCellReply {
        error: None,
        heap_id: opened.heap.to_string().parse().unwrap_or(0),
        generation: opened.generation,
    })
}

async fn restored_alarm(lane: &Lane, path: &str) -> Result<(), v1::Error> {
    let (path, cell) = (path.to_string(), lane.cell.clone());
    let persisted = tokio::task::spawn_blocking(move || {
        cellobjects::storage::persisted_alarm(&path, &cell, None)
    })
    .await
    .map_err(|failure| error(v1::ErrorKind::Internal, &failure.to_string()))?
    .map_err(|failure| error(v1::ErrorKind::Sqlite, &format!("{failure:#}")))?;
    if let Some((at_ms, ..)) = persisted.filter(|(at_ms, ..)| *at_ms >= 0) {
        let alarm = cellobjects_engine_logic::wake::AlarmSnapshot::without_wake(Some(at_ms));
        let moved = v1::AlarmMoved {
            alarm: Some(alarm_snapshot(alarm)),
        };
        lane.event(FromMsg::AlarmMoved(moved), 0);
    }
    Ok(())
}

fn inside(dir: &Path, path: &Path) -> bool {
    path.is_absolute()
        && path
            .components()
            .all(|part| matches!(part, Component::RootDir | Component::Normal(_)))
        && path.starts_with(dir)
        && path != dir
}

enum RpcArgs {
    Ready(RpcData),
    Stream(cellobjects_engine_wire::conn::RecvStream),
}

