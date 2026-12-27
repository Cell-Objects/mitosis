use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::Mutex;

use bytes::Bytes;
use cellobjects::js::RequestBody;
use cellobjects::js::RequestBodyGuard;
use cellobjects::pool::AdmitError;
use cellobjects::runtime::RequestCancellationLifetime;
use cellobjects::runtime::StatelessRuntime;
use cellobjects_engine_logic::isolate::Refusal;
use cellobjects_engine_wire::conn::bounded_error as error;
use cellobjects_engine_wire::conn::Conn;
use cellobjects_engine_wire::conn::EngineSide;
use cellobjects_engine_wire::conn::Envelope;
use cellobjects_engine_wire::conn::Incoming;
use cellobjects_engine_wire::conn::Owner;
use cellobjects_engine_wire::conn::RecvStream;
use cellobjects_engine_wire::conn::Responder;
use cellobjects_engine_wire::v1;
use cellobjects_engine_wire::v1::from_engine::Msg as FromMsg;
use cellobjects_engine_wire::v1::to_engine::Msg as ToMsg;
use cellobjects_engine_wire::PROTOCOL_VERSION;

use crate::bodies;
use crate::bodies::Upload;
use crate::cells::Caller;
use crate::cells::Cells;
use crate::cells::Lanes;
use crate::cells::Requests;
use crate::egress;
use crate::generations::EngineSettings;
use crate::generations::Generation;
use crate::generations::Generations;
use crate::generations::InUse;
use crate::sources;

const SLOW_ALARM_VARIABLE: &str = "CELLOBJECTS_ENGINE_TEST_SLOW_ALARM_MS";

const INLINE_BODY: usize = 64 * 1024;

pub struct Engine {
    runtime: tokio::runtime::Handle,
    settings: Arc<EngineSettings>,
    generations: Arc<Generations>,
    running: Arc<Mutex<HashMap<u64, Running>>>,
    cells: Arc<Cells>,
    sockets: Arc<crate::websockets::Sockets>,
    requests: Arc<Requests>,
    orders: Arc<egress::Orders>,
    channels: Mutex<Option<egress::Channels>>,
}

struct Running {
    req_id: u64,
    cancellation: Arc<RequestCancellationLifetime>,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    aborted: bool,
}

pub async fn reply(responder: Responder<EngineSide>, msg: FromMsg) {
    reply_with(responder, msg, None).await;
}

pub async fn reply_with(responder: Responder<EngineSide>, msg: FromMsg, upload: Option<Upload>) {
    let message = v1::FromEngine {
        msg: Some(msg),
        ..Default::default()
    };
    if let Err(failure) = bodies::reply(responder, message, upload).await {
        tracing::warn!(event = "reply_not_sent", %failure);
    }
}

const CONSOLE_BACKLOG: usize = 1024;

#[derive(Default)]
struct Console {
    lines: VecDeque<v1::ConsoleRecord>,
    of: BTreeMap<String, Count>,
}

#[derive(Default)]
struct Count {
    waiting: usize,
    dropped: u64,
}

impl Console {
    fn push(&mut self, record: v1::ConsoleRecord) {
        if self.lines.len() == CONSOLE_BACKLOG {
            let most = self.of.iter_mut().max_by_key(|(_, count)| count.waiting);
            let (script, count) = most.expect("a full console has lines");
            count.dropped += 1;
            if *script == record.script {
                return;
            }
            let newest = self.lines.iter().rposition(|line| line.script == *script);
            self.lines.remove(newest.expect("it has the most lines"));
            count.waiting -= 1;
        }
        self.of.entry(record.script.clone()).or_default().waiting += 1;
        self.lines.push_back(record);
    }

    fn take(&mut self) -> Vec<v1::ConsoleRecord> {
        let mut records: Vec<_> = self.lines.pop_front().into_iter().collect();
        let script = records.first().map(|line| &line.script).or(self.of.keys().next());
        let Some(script) = script.cloned() else {
            return records;
        };
        let count = self.of.get_mut(&script).expect("every script is counted");
        count.waiting -= records.len();
        let lost = std::mem::take(&mut count.dropped);
        if count.waiting == 0 {
            self.of.remove(&script);
        }
        if lost > 0 {
            let text = format!("{lost} console lines were dropped: the node took them too slowly");
            records.push(v1::ConsoleRecord {
                script,
                ..cellobjects_engine_wire::console_record(v1::ConsoleLevel::Warn, &text, 0)
            });
        }
        records
    }
}

pub fn forward_console(conn: Conn<EngineSide>, runtime: &tokio::runtime::Handle) {
    let console = Arc::new((Mutex::new(Console::default()), tokio::sync::Notify::new()));
    let written = console.clone();
    cellobjects::js::set_console_sink(Box::new(move |line| {
        let level = match line.level {
            "debug" => v1::ConsoleLevel::Debug,
            "warn" => v1::ConsoleLevel::Warn,
            "error" => v1::ConsoleLevel::Error,
            _ => v1::ConsoleLevel::Info,
        };
        let at_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |since| since.as_millis() as i64);
        let record = v1::ConsoleRecord {
            script: line.script.to_string(),
            loaded_worker: line.loaded_worker.to_string(),
            ..cellobjects_engine_wire::console_record(level, line.text, at_ms)
        };
        written.0.lock().unwrap().push(record);
        written.1.notify_one();
    }));
    runtime.spawn(async move {
        loop {
            let records = console.0.lock().unwrap().take();
            if records.is_empty() {
                console.1.notified().await;
            }
            for record in records {
                event(&conn, FromMsg::ConsoleRecord(record), 0).await;
            }
        }
    });
}

async fn worker_retired(
    conn: &Conn<EngineSide>,
    sockets: &crate::websockets::Sockets,
    req_id: u64,
    with_socket: bool,
) {
    if with_socket || sockets.worker_involved(req_id) {
        sockets.worker_retired(req_id);
    } else {
        event(conn, FromMsg::Retired(v1::Retired {}), req_id).await;
    }
}

const CUT_QUEUE_PAUSE_S: u32 = 15;

fn forward_cpu_limit(conn: Conn<EngineSide>, runtime: &tokio::runtime::Handle) {
    let runtime = runtime.clone();
    cellobjects::js::set_cpu_limit_sink(Box::new(move |hit| {
        crate::trace::cpu_limit(&hit);
        let kind = match hit.kind {
            "fetch" => v1::InvocationKind::Fetch,
            "rpc" => v1::InvocationKind::Rpc,
            "alarm" => v1::InvocationKind::Alarm,
            "queue" => v1::InvocationKind::Queue,
            "websocket" => v1::InvocationKind::Websocket,
            _ => v1::InvocationKind::Background,
        };
        let message = FromMsg::CpuLimitHit(v1::CpuLimitHit {
            kind: kind as i32,
            script: hit.script,
            used_ms: hit.used.as_millis() as u64,
            limit_ms: u64::from(hit.limit_ms),
            cell: hit.cell,
            loaded_worker: hit.loaded_worker,
        });
        let conn = conn.clone();
        runtime.spawn(async move { event(&conn, message, 0).await });
    }));
}

async fn event(conn: &Conn<EngineSide>, msg: FromMsg, req_id: u64) {
    let message = v1::FromEngine {
        req_id,
        msg: Some(msg),
        ..Default::default()
    };
    let _ = conn.send(message).await;
}

fn set_fleet_clock(set: &v1::SetFleetClock) -> v1::SetFleetClockReply {
    let anchors = cellobjects::fleet_clock::Anchors {
        earliest_ms: set.earliest_ms,
        earliest_at: set.earliest_at_boottime_ms,
        latest_ms: set.latest_ms,
        latest_at: set.latest_at_boottime_ms,
        drift_bound: set.drift_bound,
    };
    v1::SetFleetClockReply {
        error: cellobjects::fleet_clock::set(anchors)
            .err()
            .map(|refused| error(v1::ErrorKind::InvalidArgument, &refused.to_string())),
    }
}

fn init_reply(error: Option<v1::Error>) -> FromMsg {
    FromMsg::InitReply(v1::InitReply {
        error,
        protocol_version: PROTOCOL_VERSION,
        engine_version: env!("CARGO_PKG_VERSION").to_string(),
        pid: std::process::id(),
    })
}

pub async fn refuse_init(incoming: Incoming<EngineSide>, refusal: Option<v1::Error>) {
    if let (Some(ToMsg::Init(_)), Some(responder)) = (incoming.message.msg, incoming.responder) {
        reply(responder, init_reply(refusal)).await;
    }
}

pub fn refuse_body(conn: &Conn<EngineSide>, owner: &Owner, body: Option<&v1::Body>) {
    if let Some(v1::body::Kind::Stream(handle)) = body.and_then(|body| body.kind.as_ref()) {
        conn.refuse(*handle, owner, v1::StreamCode::Refused);
    }
}

macro_rules! unsupported_reply {
    ($message:expr, $error:expr, $($command:ident => $reply:ident),* $(,)?) => {
        match $message {
            $(ToMsg::$command(_) => Some(FromMsg::$reply(#[allow(clippy::needless_update)] v1::$reply {
                error: Some($error),
                ..Default::default()
            })),)*
            _ => None,
        }
    };
}

impl Engine {
    pub fn new(runtime: tokio::runtime::Handle, settings: EngineSettings) -> Self {
        let settings = Arc::new(settings);
        let lanes = Arc::new(Lanes::default());
        let moved = lanes.clone();
        let sockets_lanes = lanes.clone();
        let late = std::env::var(SLOW_ALARM_VARIABLE)
            .ok()
            .and_then(|millis| millis.parse().ok())
            .map(std::time::Duration::from_millis);
        let generations = Arc::new(Generations::new(
            settings.clone(),
            Arc::new(move |cell, alarm| {
                if let Some(late) = late {
                    std::thread::sleep(late);
                }
                moved.alarm_moved(&cell, alarm)
            }),
        ));
        let saved = lanes.clone();
        cellobjects::host_channels::set_save_reporter(Arc::new(move |cell, epoch, position| {
            saved.saved(cell, epoch, position)
        }));
        let requests = Arc::new(Requests::default());
        let (armed, running) = (lanes.clone(), requests.clone());
        cellobjects::wake_entry::set_arm_callback(Arc::new(move |cell, alarm, request| {
            let req_id = running
                .get(request)
                .filter(|caller| caller.owner.cell == cell)
                .map_or(0, |caller| caller.owner.req_id);
            armed.arm_wake(cell, alarm, req_id);
        }));
        let orders = Arc::new(egress::Orders::default());
        let cells = Cells::new(
            runtime.clone(),
            settings.clone(),
            generations.clone(),
            lanes,
            requests.clone(),
            orders.clone(),
        );
        let stops = cells.clone();
        cellobjects_engine_wire::conn::set_stop_listener(Box::new(move |owner| stops.stop_comes(owner)));
        let sockets = crate::websockets::Sockets::new(
            runtime.clone(),
            cells.clone(),
            sockets_lanes,
            requests.clone(),
        );
        Self {
            runtime,
            settings,
            generations,
            running: Arc::default(),
            cells,
            sockets,
            requests,
            orders,
            channels: Mutex::new(Some(egress::install())),
        }
    }

    pub fn connected(&self, conn: Conn<EngineSide>, calls: Arc<egress::Calls>) {
        if let Some(channels) = self.channels.lock().expect("channel lock poisoned").take() {
            channels.serve(egress::Bridge {
                conn: conn.clone(),
                runtime: self.runtime.clone(),
                requests: self.requests.clone(),
                orders: self.orders.clone(),
                calls,
                sockets: self.sockets.clone(),
                cells: self.cells.clone(),
            });
        }
        self.sockets.connected(conn.clone());
        forward_cpu_limit(conn.clone(), &self.runtime);
        forward_console(conn, &self.runtime);
    }

    pub fn dispatch(&self, incoming: Incoming<EngineSide>) {
        let owner = incoming.message.owner();
        let op = incoming.message.op;
        let conn = incoming.conn;
        match (incoming.message.msg, incoming.responder) {
            (Some(ToMsg::Init(_)), Some(responder)) if op == 1 => {
                self.answer(responder, init_reply(None))
            }
            (Some(ToMsg::LoadGeneration(load)), Some(responder)) => {
                self.load_generation(conn, owner, responder, load)
            }
            (Some(ToMsg::AdoptGeneration(adopt)), Some(responder)) => {
                self.adopt_generation(conn, responder, adopt.generation)
            }
            (Some(ToMsg::FetchWorker(fetch)), Some(responder)) => {
                self.fetch_worker(conn, owner, op, responder, fetch)
            }
            (Some(ToMsg::RpcWorker(rpc)), Some(responder)) => {
                self.rpc_worker(conn, owner, op, responder, rpc)
            }
            (Some(ToMsg::QueueBatch(batch)), Some(responder)) => {
                self.queue_batch(conn, owner, responder, batch)
            }
            (Some(ToMsg::SetShedding(set)), Some(responder)) => {
                let answer = crate::memory::set_shedding(&set);
                self.answer(responder, FromMsg::SetSheddingReply(answer))
            }
            (Some(ToMsg::SetFleetClock(set)), Some(responder)) => {
                let answer = set_fleet_clock(&set);
                self.answer(responder, FromMsg::SetFleetClockReply(answer))
            }
            (Some(ToMsg::Census(_)), Some(responder)) => {
                let generations = self.generations.clone();
                let taken = self.runtime.spawn_blocking(move || generations.census());
                tokio::spawn(crate::memory::census(taken, responder));
            }
            (Some(ToMsg::Trim(_)), Some(responder)) => {
                let generations = self.generations.clone();
                self.runtime
                    .spawn(crate::memory::trim(generations, responder));
            }
            (Some(ToMsg::Abort(abort)), None) => {
                crate::trace::abort(&owner, &abort);
                if !self.cells.abort(&owner, &abort) {
                    self.abort(abort)
                }
            }
            (Some(other), Some(responder)) => {
                let Some((other, responder)) =
                    self.cells.dispatch(&conn, &owner, op, other, responder)
                else {
                    return;
                };
                let Some((other, responder)) =
                    self.sockets.dispatch(&conn, &owner, op, other, responder)
                else {
                    return;
                };
                if let Some((other, responder)) =
                    crate::capture::dispatch(&conn, &owner, other, responder)
                {
                    self.refuse(&conn, &owner, responder, other)
                }
            }
            (other, _) => tracing::warn!(?other, "ignored a message with no meaning here"),
        }
    }

    fn answer(&self, responder: Responder<EngineSide>, msg: FromMsg) {
        self.runtime.spawn(reply(responder, msg));
    }

    fn load_generation(
        &self,
        conn: Conn<EngineSide>,
        owner: Owner,
        responder: Responder<EngineSide>,
        load: v1::LoadGeneration,
    ) {
        let settings = self.settings.clone();
        let generations = self.generations.clone();
        let runtime = self.runtime.clone();
        self.runtime.spawn(async move {
            let loaded = async {
                let load = sources::collect(&conn, &owner, load).await?;
                let alone = generations.cells(&load.app).is_none();
                let built = runtime
                    .spawn_blocking(move || Generation::build(load, &settings, alone))
                    .await
                    .unwrap_or_else(|panic| {
                        Err(error(
                            v1::ErrorKind::Internal,
                            &format!("loading the generation panicked: {panic}"),
                        ))
                    })?;
                generations.insert(built)
            };
            let error = loaded.await.err();
            let loaded = v1::LoadGenerationReply { error };
            reply(responder, FromMsg::LoadGenerationReply(loaded)).await;
        });
    }

    fn adopt_generation(&self, conn: Conn<EngineSide>, responder: Responder<EngineSide>, id: u64) {
        let adopted = {
            let _javascript = self.runtime.enter();
            self.generations.adopt(id)
        };
        let generations = self.generations.clone();
        self.runtime.spawn(async move {
            let (error, previous) = match adopted {
                Ok(previous) => (None, previous),
                Err(error) => (Some(error), None),
            };
            let adopted = v1::AdoptGenerationReply { error };
            reply(responder, FromMsg::AdoptGenerationReply(adopted)).await;
            if let Some(previous) = previous {
                let generation = generations.drained(previous).await;
                let drained = v1::GenerationDrained { generation };
                event(&conn, FromMsg::GenerationDrained(drained), 0).await;
            }
        });
    }

    fn fetch_worker(
        &self,
        conn: Conn<EngineSide>,
        owner: Owner,
        op: u64,
        responder: Responder<EngineSide>,
        fetch: v1::FetchWorker,
    ) {
        let (worker, generation) = match self.worker(&owner, fetch.generation, &fetch.tenant, &fetch.script) {
            Ok(found) => found,
            Err(error) => {
                refuse_body(&conn, &owner, fetch.body.as_ref());
                return self.answer(responder, fetch_reply(Err(error)));
            }
        };
        let body = match claim(&conn, &owner, fetch.body) {
            Ok(body) => body,
            Err(error) => return self.answer(responder, fetch_reply(Err(error))),
        };
        let req_id = owner.req_id;
        let cancellation = RequestCancellationLifetime::stateless();
        let (stop, stopped) = tokio::sync::oneshot::channel();
        self.running.lock().expect("request lock poisoned").insert(
            op,
            Running {
                req_id,
                cancellation: cancellation.clone(),
                stop: Some(stop),
                aborted: false,
            },
        );
        let requests = self.requests.clone();
        let caller = Caller {
            owner: owner.clone(),
            run: cancellation.clone(),
            lane: None,
            sockets: Default::default(),
        };
        if cellobjects::pool::trace_worker_turns() {
            tracing::info!(target: "cotrace::js", ev = "worker.fetch", req_id, op, caller = cancellation.request_id());
        }
        requests.insert(cancellation.request_id(), caller);
        let running = self.running.clone();
        let sockets = self.sockets.clone();
        self.runtime.spawn(async move {
            let entrypoint = fetch.entrypoint.map(|entrypoint| cellobjects::WorkerFetchEntrypoint {
                cf: fetch.cf_json,
                ..called(entrypoint)
            });
            let answer = cellobjects::asyncrt::select_biased! {
                "an answer that is ready beats the node giving up on it";
                answer = run(worker, fetch.head, entrypoint, body, cancellation.clone()) => answer,
                _ = stopped => Err(error(
                    v1::ErrorKind::Cancelled,
                    "the node stopped waiting for this request",
                )),
            };
            let mut socket = None;
            let answer = match answer {
                answer => answer.and_then(|mut response| {
                    if let Some(cellobjects::js::HttpResponseWebSocket::Worker(_)) =
                        &response.websocket
                    {
                        let Some(cellobjects::js::HttpResponseWebSocket::Worker(own)) =
                            response.websocket.take()
                        else {
                            unreachable!("matched above");
                        };
                        if crate::websockets::Sockets::worker_sockets_full(&own) {
                            drop(own);
                            return Err(error(
                                v1::ErrorKind::CapacityExhausted,
                                "this isolate holds as many WebSockets of Workers as it may",
                            ));
                        }
                        cancellation.socket_opened();
                        socket = Some(own);
                    }
                    let lifetime = cancellation.clone();
                    respond_then(response, move || lifetime.body_delivered())
                }),
            };
            let (answer, upload) = match answer {
                Ok((response, upload)) => (Ok(response), upload),
                Err(failure) => (Err(failure), None),
            };
            let answer = match (answer, socket) {
                (Ok(mut response), Some(own)) => {
                    response.websocket = Some(v1::WsUpgrade {
                        kind: Some(v1::ws_upgrade::Kind::WorkerWsId(own.id())),
                    });
                    sockets.worker_socket(own, req_id, op, cancellation.clone());
                    Ok(response)
                }
                (answer, own) => {
                    if own.is_some() {
                        cancellation.socket_ended();
                    }
                    answer
                }
            };
            let aborted = running
                .lock()
                .expect("request lock poisoned")
                .remove(&op)
                .is_some_and(|running| running.aborted);
            let answer = match answer {
                Err(failure) if aborted => Err(error(v1::ErrorKind::Cancelled, &failure.message)),
                answer => {
                    if aborted {
                        sockets.worker_abort(&v1::abort::Target::TargetOp(op));
                    }
                    answer
                }
            };
            let with_socket = matches!(&answer, Ok(response) if response.websocket.as_ref().is_some_and(|upgrade| matches!(upgrade.kind, Some(v1::ws_upgrade::Kind::WorkerWsId(_)))));
            if answer.is_err() {
                cancellation.body_delivered();
            }
            let admitted = !matches!(&answer, Err(failure) if cellobjects_engine_wire::not_admitted(failure.kind()));
            reply_with(responder, fetch_reply(answer), upload).await;
            if admitted {
                cancellation.retired().await;
                worker_retired(&conn, &sockets, req_id, with_socket).await;
            }
            requests.remove(cancellation.request_id());
            drop(generation);
        });
    }

    fn rpc_worker(
        &self,
        conn: Conn<EngineSide>,
        owner: Owner,
        op: u64,
        responder: Responder<EngineSide>,
        rpc: v1::RpcWorker,
    ) {
        let reply_with = |answer: Result<Vec<u8>, v1::Error>| {
            let (error, result) = match answer {
                Ok(result) => (None, result.into()),
                Err(error) => (Some(error), Bytes::new()),
            };
            FromMsg::RpcWorkerReply(v1::RpcWorkerReply { error, result })
        };
        let (worker, generation) = match self.worker(&owner, rpc.generation, &rpc.tenant, &rpc.script) {
            Ok(found) => found,
            Err(error) => return self.answer(responder, reply_with(Err(error))),
        };
        let entrypoint = called(rpc.entrypoint.unwrap_or_default());
        let operation = match rpc.operation.and_then(|operation| {
            Some(match operation.kind? {
                v1::rpc_operation::Kind::Get(_) => cellobjects::WorkerRpcOperation::Get {
                    path: operation.path,
                },
                v1::rpc_operation::Kind::CallArgs(args) => cellobjects::WorkerRpcOperation::Call {
                    path: operation.path,
                    args: args.to_vec(),
                },
            })
        }) {
            Some(operation) => operation,
            None => {
                let missing = error(v1::ErrorKind::InvalidArgument, "the call names no operation");
                return self.answer(responder, reply_with(Err(missing)));
            }
        };
        let lifetime = RequestCancellationLifetime::stateless();
        let requests = self.requests.clone();
        requests.insert(
            lifetime.request_id(),
            Caller {
                owner: owner.clone(),
                run: lifetime.clone(),
                lane: None,
                sockets: Default::default(),
            },
        );
        self.running.lock().expect("request lock poisoned").insert(
            op,
            Running {
                req_id: owner.req_id,
                cancellation: lifetime.clone(),
                stop: None,
                aborted: false,
            },
        );
        let running = self.running.clone();
        let sockets = self.sockets.clone();
        self.runtime.spawn(async move {
            let answer = worker
                .engine_rpc(
                    entrypoint,
                    operation,
                    lifetime.clone(),
                )
                .await
                .map_err(|failure| classify(&failure));
            running.lock().expect("request lock poisoned").remove(&op);
            let admitted = !matches!(&answer, Err(failure) if cellobjects_engine_wire::not_admitted(failure.kind()));
            reply(responder, reply_with(answer)).await;
            if admitted {
                lifetime.retired().await;
                worker_retired(&conn, &sockets, owner.req_id, false).await;
            }
            requests.remove(lifetime.request_id());
            drop(generation);
        });
    }

    fn queue_batch(
        &self,
        conn: Conn<EngineSide>,
        owner: Owner,
        responder: Responder<EngineSide>,
        queued: v1::QueueBatch,
    ) {
        let reply_with = |answer: Result<v1::QueueDispatchResult, v1::Error>| {
            let (error, result) = match answer {
                Ok(result) => (None, Some(result)),
                Err(error) => (Some(error), None),
            };
            FromMsg::QueueBatchReply(v1::QueueBatchReply { error, result })
        };
        let (worker, generation) = match self.worker(&owner, queued.generation, &queued.tenant, &queued.script) {
            Ok(found) => found,
            Err(error) => return self.answer(responder, reply_with(Err(error))),
        };
        let batch = queued.batch.unwrap_or_default();
        let metrics = batch.metrics.unwrap_or_default();
        let configured = generation.retry_delay(&queued.script, &batch.queue);
        let cut_pause = configured.unwrap_or(0).max(CUT_QUEUE_PAUSE_S);
        let batch = cellobjects::js::QueueBatch {
            queue: batch.queue,
            messages: batch
                .messages
                .into_iter()
                .map(|message| cellobjects::engine_api::QueueMessage {
                    content_type: match message.content_type() {
                        v1::QueueContentType::Text => cellobjects::js::QueueContentType::Text,
                        v1::QueueContentType::Json => cellobjects::js::QueueContentType::Json,
                        v1::QueueContentType::V8 => cellobjects::js::QueueContentType::V8,
                        _ => cellobjects::js::QueueContentType::Bytes,
                    },
                    id: message.id,
                    timestamp_ms: message.timestamp_ms,
                    body: message.body.to_vec(),
                    attempts: message.attempts.min(u32::from(u16::MAX)) as u16,
                })
                .collect(),
            metrics: cellobjects::engine_api::QueueMetrics {
                backlog_count: metrics.backlog_count,
                backlog_bytes: metrics.backlog_bytes,
                oldest_message_timestamp_ms: metrics.oldest_message_timestamp_ms,
            },
        };
        let lifetime = RequestCancellationLifetime::stateless();
        let requests = self.requests.clone();
        requests.insert(
            lifetime.request_id(),
            Caller {
                owner: owner.clone(),
                run: lifetime.clone(),
                lane: None,
                sockets: Default::default(),
            },
        );
        let (queue, script) = (batch.queue.clone(), queued.script);
        let sockets = self.sockets.clone();
        self.runtime.spawn(async move {
            let answer = worker
                .engine_queue(batch, lifetime.clone())
                .await
                .inspect(|result| {
                    if result.outcome == cellobjects::engine_api::QueueOutcome::Cut {
                        tracing::warn!(
                            event = "queue_run_cut",
                            %queue,
                            %script,
                            error = result.error.as_deref().unwrap_or_default(),
                            acknowledged = result.explicit_acks.len(),
                            ack_all = result.ack_all,
                            "a queue handler was cut; what it did not acknowledge is tried again"
                        );
                    }
                })
                .map(|result| {
                    let pause = result.outcome == cellobjects::engine_api::QueueOutcome::Cut
                        && !result.ack_all
                        && !result.retry_batch.retry;
                    v1::QueueDispatchResult {
                        exception: result.outcome != cellobjects::engine_api::QueueOutcome::Ok,
                        exception_message: result.error,
                        ack_all: result.ack_all,
                        retry_all: result.retry_batch.retry || pause,
                        retry_all_delay_seconds: if pause {
                            Some(i32::try_from(cut_pause).unwrap_or(i32::MAX))
                        } else {
                            result.retry_batch.delay_seconds
                        },
                        explicit_acks: result.explicit_acks,
                        retry_messages: result
                            .retry_messages
                            .into_iter()
                            .map(|retry| v1::QueueRetryMessage {
                                msg_id: retry.msg_id,
                                delay_seconds: retry.delay_seconds,
                            })
                            .collect(),
                    }
                })
                .map_err(|failure| classify(&failure));
            let admitted = !matches!(&answer, Err(failure) if cellobjects_engine_wire::not_admitted(failure.kind()));
            reply(responder, reply_with(answer)).await;
            if admitted {
                lifetime.retired().await;
                worker_retired(&conn, &sockets, owner.req_id, false).await;
            }
            requests.remove(lifetime.request_id());
            drop(generation);
        });
    }

    fn worker(
        &self,
        owner: &Owner,
        generation: u64,
        tenant: &str,
        script: &str,
    ) -> Result<(StatelessRuntime, InUse), v1::Error> {
        if !owner.cell.is_empty() {
            return Err(error(
                v1::ErrorKind::Unsupported,
                "a Worker call pinned to a cell is not served yet",
            ));
        }
        let generation = self.generations.get(generation)?;
        match generation.worker(tenant, script).cloned() {
            Some(worker) => Ok((worker, generation)),
            None => Err(error(
                v1::ErrorKind::NotFound,
                &format!("script {script} is not in the generation"),
            )),
        }
    }

    fn abort(&self, abort: v1::Abort) {
        let mut running = self.running.lock().expect("request lock poisoned");
        let target = match abort.target {
            Some(v1::abort::Target::TargetOp(op)) => running.get_mut(&op),
            Some(v1::abort::Target::TargetReqId(id)) => {
                running.values_mut().find(|running| running.req_id == id)
            }
            None => None,
        };
        let Some(target) = target else {
            drop(running);
            if let Some(target) = &abort.target {
                self.sockets.worker_abort(target);
            }
            return;
        };
        target.aborted = true;
        let left = abort.reason() == v1::AbortReason::Disconnected && !abort.deliver_to_handler;
        let stop = if left { target.stop.take() } else { None };
        let cancellation = target.cancellation.clone();
        drop(running);
        if left {
            cancellation.publish_disconnect();
            if let Some(stop) = stop {
                let _ = stop.send(());
            }
        } else {
            cancellation.publish_abort();
        }
    }

    fn refuse(
        &self,
        conn: &Conn<EngineSide>,
        owner: &Owner,
        responder: Responder<EngineSide>,
        message: ToMsg,
    ) {
        if let ToMsg::FetchCell(fetch) = &message {
            refuse_body(conn, owner, fetch.body.as_ref());
        }
        let refusal = error(
            v1::ErrorKind::Unsupported,
            "this engine does not serve this command yet",
        );
        let refused = unsupported_reply!(message, refusal,
            Capture => CaptureReply,
            OpenCapture => OpenCaptureReply,
            CloseCapture => CloseCaptureReply,
            OpenCell => OpenCellReply,
            PublishCell => PublishCellReply,
            ReleaseCell => ReleaseCellReply,
            Checkpoint => CheckpointReply,
            Compare => CompareReply,
            RegisterPaged => RegisterPagedReply,
            FetchCell => FetchCellReply,
            RpcCell => RpcCellReply,
            FireAlarm => FireAlarmReply,
            WsOpen => WsOpenReply,
            WsIn => WsInReply,
            WsClosed => WsClosedReply,
            WsAdopt => WsAdoptReply,
        );
        if let Some(refused) = refused {
            self.answer(responder, refused);
        }
    }
}

pub enum IncomingBody {
    Whole(Bytes),
    Stream(RecvStream),
}

pub fn claim(
    conn: &Conn<EngineSide>,
    owner: &Owner,
    body: Option<v1::Body>,
) -> Result<IncomingBody, v1::Error> {
    claimed(body, |handle| conn.claim(handle, owner))
}

pub fn claim_waiting(
    conn: &Conn<EngineSide>,
    owner: &Owner,
    body: Option<v1::Body>,
) -> Result<IncomingBody, v1::Error> {
    claimed(body, |handle| conn.claim_waiting(handle, owner))
}

fn claimed(
    body: Option<v1::Body>,
    claim: impl FnOnce(u64) -> Option<RecvStream>,
) -> Result<IncomingBody, v1::Error> {
    match body.and_then(|body| body.kind) {
        None => Ok(IncomingBody::Whole(Bytes::new())),
        Some(v1::body::Kind::Inline(bytes)) => Ok(IncomingBody::Whole(bytes)),
        Some(v1::body::Kind::Stream(handle)) => claim(handle)
            .map(IncomingBody::Stream)
            .ok_or_else(|| {
                error(
                    v1::ErrorKind::InvalidArgument,
                    "the request body is not an open stream of this request",
                )
            }),
    }
}

fn called(entrypoint: v1::Entrypoint) -> cellobjects::WorkerFetchEntrypoint {
    let props = if entrypoint.props_json.is_empty() {
        cellobjects::Props::from(entrypoint.props.to_vec())
    } else {
        cellobjects::Props::Json(entrypoint.props_json)
    };
    cellobjects::WorkerFetchEntrypoint {
        name: entrypoint.name,
        props,
        cf: String::new(),
    }
}

async fn run(
    worker: StatelessRuntime,
    head: Option<v1::HttpRequestHead>,
    entrypoint: Option<cellobjects::WorkerFetchEntrypoint>,
    body: IncomingBody,
    cancellation: Arc<RequestCancellationLifetime>,
) -> Result<cellobjects::js::HttpResponse, v1::Error> {
    let body = request_body(body)?;
    let _unclaimed = RequestBodyGuard::of(&body);
    let head = head.unwrap_or_default();
    let headers = header_pairs(head.headers);
    worker
        .fetch_target(
            entrypoint,
            head.url,
            head.method,
            body,
            headers,
            Some(cancellation),
        )
        .await
        .map_err(|failure| classify(&failure))
}

pub fn request_body(body: IncomingBody) -> Result<RequestBody, v1::Error> {
    match body {
        IncomingBody::Whole(bytes) => Ok(RequestBody::Bytes(bytes)),
        IncomingBody::Stream(stream) => {
            cellobjects::js::register_body_stream(bodies::incoming(stream))
                .map(RequestBody::Stream)
                .map_err(|message| error(v1::ErrorKind::CapacityExhausted, &message))
        }
    }
}

pub fn header_pairs(headers: Vec<v1::Header>) -> Vec<(String, String)> {
    headers
        .into_iter()
        .map(|header| (header.name, header_text(&header.value)))
        .collect()
}

fn header_text(value: &[u8]) -> String {
    String::from_utf8_lossy(value).into_owned()
}

fn classify(failure: &anyhow::Error) -> v1::Error {
    let kind = if cellobjects::engine_api::exceeded_cpu_limit(failure) {
        v1::ErrorKind::CpuExceeded
    } else if cellobjects::engine_api::exceeded_memory_limit(failure) {
        v1::ErrorKind::MemoryExceeded
    } else {
        match failure.downcast_ref::<AdmitError>() {
            Some(AdmitError::Refused(Refusal::NodeFull)) => v1::ErrorKind::NodeFull,
            Some(AdmitError::Refused(Refusal::NodePressured)) => v1::ErrorKind::NodePressured,
            Some(AdmitError::Build(_)) => v1::ErrorKind::BuildFailed,
            None => v1::ErrorKind::HandlerFailed,
        }
    };
    error(kind, &format!("{failure:#}"))
}

pub fn respond(
    response: cellobjects::js::HttpResponse,
) -> Result<(v1::HttpResponse, Option<Upload>), v1::Error> {
    respond_then(response, || {})
}

pub fn respond_then(
    response: cellobjects::js::HttpResponse,
    done: impl FnOnce() + Send + 'static,
) -> Result<(v1::HttpResponse, Option<Upload>), v1::Error> {
    let websocket = match &response.websocket {
        None => None,
        Some(cellobjects::js::HttpResponseWebSocket::Cell(target)) => Some(crate::websockets::upgrade(target)),
        Some(cellobjects::js::HttpResponseWebSocket::Worker(_)) => {
            return Err(error(
                v1::ErrorKind::Internal,
                "this engine cannot hand over a stateless Worker's WebSocket yet",
            ))
        }
    };
    let (body, upload) = match response.stream {
        None if response.body.len() <= INLINE_BODY => {
            done();
            (Some(v1::body::Kind::Inline(response.body.into())), None)
        }
        stream => {
            let stream = stream.unwrap_or_else(|| {
                let body = response.body;
                Box::pin(futures_util::stream::once(async move { Ok(body) }))
            });
            (None, Some(Upload::Chunks(bodies::watched(stream, done), None)))
        }
    };
    let mut answer = http_response(response.status, response.headers, body);
    answer.websocket = websocket;
    Ok((answer, upload))
}

fn http_response(
    status: u16,
    headers: Vec<(String, String)>,
    body: Option<v1::body::Kind>,
) -> v1::HttpResponse {
    v1::HttpResponse {
        head: Some(v1::HttpResponseHead {
            status: u32::from(status),
            headers: headers
                .into_iter()
                .map(|(name, value)| v1::Header {
                    name,
                    value: value.into_bytes().into(),
                })
                .collect(),
        }),
        body: Some(v1::Body { kind: body }),
        websocket: None,
    }
}

fn fetch_reply(answer: Result<v1::HttpResponse, v1::Error>) -> FromMsg {
    let (error, response) = match answer {
        Ok(response) => (None, Some(response)),
        Err(error) => (Some(error), None),
    };
    FromMsg::FetchWorkerReply(v1::FetchWorkerReply { error, response })
}

