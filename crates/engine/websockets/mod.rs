mod worker;

use std::sync::Arc;
use std::sync::OnceLock;

use bytes::Bytes;
use cellobjects::js::WsIn;
use cellobjects::runtime::EngineCellRun;
use cellobjects::ws_registry;
use cellobjects::ws_registry::WsHostEvent;
use cellobjects::ws_registry::WsOut;
use cellobjects_engine_logic::Channel;
use cellobjects_engine_wire::conn::bounded_error as error;
use cellobjects_engine_wire::conn::Conn;
use cellobjects_engine_wire::conn::EngineSide;
use cellobjects_engine_wire::conn::Owner;
use cellobjects_engine_wire::conn::RecvStream;
use cellobjects_engine_wire::conn::Responder;
use cellobjects_engine_wire::v1;
use cellobjects_engine_wire::v1::from_engine::Msg as FromMsg;
use cellobjects_engine_wire::v1::to_engine::Msg as ToMsg;
use tokio::sync::oneshot;

use crate::cells;
use crate::cells::Cells;
use crate::cells::Lane;
use crate::cells::Lanes;
use crate::cells::Phase;
use crate::cells::Requests;
use crate::serve;

const INLINE_FRAME: usize = 1 << 20;
const OUT_BATCH: usize = 4 << 20;
const MAX_LARGE: u64 = 64 << 20;
const STREAM_CHUNK: usize = 64 << 10;

static FIRST_ID: OnceLock<u64> = OnceLock::new();

pub fn configure(init: &v1::Init) {
    let first = init.first_ws_id.max(1);
    let _ = FIRST_ID.set(first);
    ws_registry::ws_set_first_id(first);
}

fn first_id() -> u64 {
    FIRST_ID.get().copied().unwrap_or(1)
}

pub struct Sockets {
    runtime: tokio::runtime::Handle,
    cells: Arc<Cells>,
    lanes: Arc<Lanes>,
    requests: Arc<Requests>,
    conn: OnceLock<Conn<EngineSide>>,
    workers: Arc<worker::Workers>,
}

type Refused = Box<(Responder<EngineSide>, FromMsg)>;

impl Sockets {
    pub fn new(
        runtime: tokio::runtime::Handle,
        cells: Arc<Cells>,
        lanes: Arc<Lanes>,
        requests: Arc<Requests>,
    ) -> Arc<Self> {
        let sockets = Arc::new(Self {
            runtime,
            cells,
            lanes,
            requests,
            conn: OnceLock::new(),
            workers: Arc::default(),
        });
        let told = Arc::downgrade(&sockets);
        ws_registry::set_ws_host(Arc::new(move |event| {
            if let Some(sockets) = told.upgrade() {
                sockets.told(event);
            }
        }));
        worker::install(&sockets);
        sockets
    }

    pub fn connected(&self, conn: Conn<EngineSide>) {
        self.workers.connected(&self.runtime, conn.clone());
        let _ = self.conn.set(conn);
    }

    pub fn dispatch(
        self: &Arc<Self>,
        conn: &Conn<EngineSide>,
        owner: &Owner,
        op: u64,
        msg: ToMsg,
        responder: Responder<EngineSide>,
    ) -> Option<(ToMsg, Responder<EngineSide>)> {
        if let ToMsg::WsNote(note) = msg {
            self.note(responder, note);
            return None;
        }
        if owner.cell.is_empty() {
            let refused = match msg {
                ToMsg::WsIn(message) => self.worker_message(conn, owner, responder, message),
                ToMsg::WsClosed(closed) => self.worker_closed(responder, closed),
                other => return Some((other, responder)),
            };
            if let Err(refused) = refused {
                let (responder, msg) = *refused;
                self.runtime.spawn(serve::reply(responder, msg));
            }
            return None;
        }
        let refused = match msg {
            ToMsg::WsIn(message) => self.message(conn, owner, op, responder, message),
            ToMsg::WsClosed(closed) => self.closed(owner, op, responder, closed),
            ToMsg::WsOpen(open) => self.open(owner, op, responder, open),
            ToMsg::WsAdopt(adopt) => self.adopt(owner, responder, adopt),
            other => return Some((other, responder)),
        };
        if let Err(refused) = refused {
            let (responder, msg) = *refused;
            self.runtime.spawn(serve::reply(responder, msg));
        }
        None
    }

    fn lane_of(
        &self,
        cell: &str,
        request: Option<cellobjects::js::RequestId>,
    ) -> Option<(Arc<Lane>, u64)> {
        if let Some(caller) = self.requests.get(request) {
            if let Some(lane) = caller.lane.filter(|_| caller.owner.cell == cell) {
                return Some((lane, caller.owner.req_id));
            }
        }
        self.lanes.get(cell).map(|lane| (lane, 0))
    }

    fn told(&self, event: WsHostEvent) {
        match event {
            WsHostEvent::State {
                cell,
                request,
                id,
                tags,
                attachment,
                hibernatable,
                sequence,
            } => {
                let Some((lane, req_id)) = self.lane_of(&cell, request) else {
                    return;
                };
                let state = v1::WsState {
                    ws_id: id,
                    tags,
                    attachment: attachment.map(Bytes::from),
                    hibernatable,
                    version: Some(lane.version(sequence)),
                };
                lane.event(FromMsg::WsState(state), req_id);
            }
            WsHostEvent::AutoResponse {
                cell,
                request,
                pair,
            } => {
                let Some((lane, req_id)) = self.lane_of(&cell, request) else {
                    return;
                };
                let (request, response) = match pair {
                    Some((request, response)) => (Some(request), Some(response)),
                    None => (None, None),
                };
                let pair = v1::WsAutoResponse {
                    request,
                    response,
                    version: Some(lane.next_auto_response()),
                };
                lane.event(FromMsg::WsAutoResponse(pair), req_id);
            }
            WsHostEvent::Frames {
                cell,
                request,
                frames,
                ticket: _,
            } if cell.is_empty() => self.worker_frames(request, frames),
            WsHostEvent::Frames {
                cell,
                request,
                frames,
                ticket,
            } => {
                let Some((lane, req_id)) = self.lane_of(&cell, request) else {
                    tracing::warn!(
                        target: "cellobjects_engine::ws",
                        event = "ws_frames_dropped",
                        cell = %cell,
                        frames = frames.len(),
                        "dropped WebSocket frames of a cell that is not open here"
                    );
                    return;
                };
                let ticket = match (ticket, req_id) {
                    (None, 0) => Some(cellobjects::engine_api::GateTicket {
                        channel: Channel::WsHibernatable,
                        position: None,
                        observed: None,
                        epoch: None,
                    }),
                    (ticket, _) => ticket,
                };
                self.send_frames(&lane, req_id, frames, ticket);
            }
        }
    }

    fn send_frames(
        &self,
        lane: &Arc<Lane>,
        req_id: u64,
        frames: Vec<(u64, WsOut)>,
        ticket: Option<cellobjects::engine_api::GateTicket>,
    ) {
        let owner = Owner {
            cell: lane.cell.clone(),
            epoch: lane.epoch,
            req_id,
        };
        let mut batch = Vec::new();
        let mut size = 0;
        let flush = |batch: &mut Vec<v1::WsFrame>| {
            if batch.is_empty() {
                return;
            }
            let ticket = ticket.map(|ticket| v1::Ticket {
                id: lane.next_ticket(),
                channel: channel(ticket.channel) as i32,
                positions: Some(v1::GatePositions {
                    write: ticket.position,
                    observed: ticket.observed,
                }),
                sampled_epoch: ticket.epoch,
            });
            let out = v1::WsOut {
                frames: std::mem::take(batch),
                ticket,
                facet: None,
            };
            lane.event(FromMsg::WsOut(out), req_id);
        };
        for (id, out) in frames {
            let (kind, length) = match out {
                WsOut::Text(text) if text.len() > INLINE_FRAME => {
                    (self.large(&owner, Bytes::from(text), true), 0)
                }
                WsOut::Binary(bytes) if bytes.len() > INLINE_FRAME => {
                    (self.large(&owner, Bytes::from(bytes), false), 0)
                }
                WsOut::Text(text) => {
                    let length = text.len();
                    (v1::ws_frame::Kind::Text(text), length)
                }
                WsOut::Binary(bytes) => {
                    let length = bytes.len();
                    (v1::ws_frame::Kind::Binary(bytes.into()), length)
                }
                WsOut::Close(code, reason) => {
                    let length = reason.len();
                    let close = v1::WsClose {
                        code: u32::from(code),
                        reason,
                    };
                    (v1::ws_frame::Kind::Close(close), length)
                }
            };
            if size + length > OUT_BATCH {
                flush(&mut batch);
                size = 0;
            }
            size += length + 64;
            batch.push(v1::WsFrame {
                ws_id: id,
                kind: Some(kind),
                send_seq: None,
            });
        }
        flush(&mut batch);
    }

    fn large(&self, owner: &Owner, data: Bytes, text: bool) -> v1::ws_frame::Kind {
        let opened = self.conn.get().map(|conn| {
            conn.open_stream(owner.clone(), Some(data.len() as u64))
                .map_err(|failure| failure.to_string())
        });
        match opened {
            Some(Ok(mut out)) => {
                let handle = out.handle();
                self.runtime.spawn(async move {
                    for chunk in data.chunks(STREAM_CHUNK) {
                        if out.write(data.slice_ref(chunk)).await.is_err() {
                            return;
                        }
                    }
                    let _ = out.end();
                });
                v1::ws_frame::Kind::Large(v1::WsStream {
                    stream: handle,
                    text,
                })
            }
            failed => {
                let reason = match failed {
                    Some(Err(failure)) => failure,
                    _ => "the engine is not connected".to_string(),
                };
                tracing::warn!(target: "cellobjects_engine::ws", event = "ws_large_frame_refused", %reason);
                let mut reason =
                    format!("cellobjects-engine could not send this message: {reason}");
                reason.truncate(reason.floor_char_boundary(123));
                v1::ws_frame::Kind::Close(v1::WsClose { code: 1011, reason })
            }
        }
    }

    fn socket_of(
        owner: &Owner,
        ws_id: u64,
        facet: bool,
    ) -> Result<ws_registry::WsRecord, v1::Error> {
        if facet {
            return Err(error(
                v1::ErrorKind::Unsupported,
                "this engine does not serve the WebSockets of facets",
            ));
        }
        match ws_registry::ws_record(ws_id) {
            Some(record) if record.scope == owner.cell && !record.facet => Ok(record),
            _ => Err(error(
                v1::ErrorKind::NotFound,
                &format!("cell {} holds no WebSocket {ws_id} here", owner.cell),
            )),
        }
    }

    fn message(
        self: &Arc<Self>,
        conn: &Conn<EngineSide>,
        owner: &Owner,
        op: u64,
        responder: Responder<EngineSide>,
        message: v1::WsIn,
    ) -> Result<(), Refused> {
        let refuse = |error| {
            FromMsg::WsInReply(v1::WsInReply {
                error: Some(error),
                positions: None,
            })
        };
        let large = match &message.data {
            Some(v1::ws_in::Data::Large(large)) => Some(*large),
            _ => None,
        };
        let give_up = |large: &Option<v1::WsStream>| {
            if let Some(large) = large {
                conn.refuse(large.stream, owner, v1::StreamCode::Refused);
            }
        };
        let checked = Self::socket_of(owner, message.ws_id, message.facet.is_some())
            .and_then(|_| self.cells.published(owner));
        let (lane, runtime) = match checked {
            Ok(found) => found,
            Err(error) => {
                give_up(&large);
                return Err(Box::new((responder, refuse(error))));
            }
        };
        let data = match message.data {
            Some(v1::ws_in::Data::Text(text)) => Incoming::Ready(WsIn::Text(text)),
            Some(v1::ws_in::Data::Binary(bytes)) => Incoming::Ready(WsIn::Binary(bytes.to_vec())),
            Some(v1::ws_in::Data::Large(large)) => match conn.claim(large.stream, owner) {
                Some(stream) => Incoming::Stream(stream, large.text),
                None => {
                    let missing = error(
                        v1::ErrorKind::InvalidArgument,
                        "the message is not an open stream of this request",
                    );
                    return Err(Box::new((responder, refuse(missing))));
                }
            },
            None => {
                let missing = error(v1::ErrorKind::InvalidArgument, "the message has no data");
                return Err(Box::new((responder, refuse(missing))));
            }
        };
        if let Some(at) = message.auto_response_at_ms {
            ws_registry::ws_stamp_auto_response(message.ws_id, at);
        }
        let working = lane.work.enter();
        let (run, stopped) = self.cells.begin(&lane, owner, op);
        let (cells, owner, ws_id) = (self.cells.clone(), owner.clone(), message.ws_id);
        self.runtime.spawn(async move {
            let _working = working;
            let data = match data.read().await {
                Ok(data) => data,
                Err(failure) => {
                    cells.end(op, &run);
                    return lane.reply(responder, refuse(failure));
                }
            };
            let (started, starting) = oneshot::channel();
            let started_run = runtime.engine_ws_message(
                owner.cell.clone(),
                ws_id,
                data,
                started,
                run.lifetime.clone(),
            );
            let started_run = match started_run {
                Ok(started_run) => started_run,
                Err(failure) => {
                    cells.end(op, &run);
                    let gone = error(v1::ErrorKind::NotFound, &format!("{failure:#}"));
                    return lane.reply(responder, refuse(gone));
                }
            };
            let EngineCellRun { answer, driver } = started_run;
            let begun = || lane.event(FromMsg::WsInStarted(v1::WsInStarted {}), owner.req_id);
            let (mut answer, mut stopped, mut starting) = (answer, stopped, starting);
            let mut waiting = true;
            let answer = loop {
                tokio::select! {
                    biased;
                    started = &mut starting, if waiting => {
                        waiting = false;
                        if started.is_ok() {
                            begun();
                        }
                    }
                    answered = &mut answer => break Some(dropped(answered)),
                    _ = &mut stopped => break None,
                }
            };
            if answer.is_some() {
                driver.settled().await;
            }
            if waiting && starting.try_recv().is_ok() {
                begun();
            }
            let reply = match answer {
                None => v1::WsInReply {
                    error: Some(cancelled()),
                    positions: None,
                },
                Some(answer) => {
                    let positions = cells::positions(&answer);
                    match answer {
                        Ok(_) => v1::WsInReply {
                            error: None,
                            positions,
                        },
                        Err(failure) => v1::WsInReply {
                            error: Some(cells::aborted(&run, cells::failed(&failure))),
                            positions,
                        },
                    }
                }
            };
            lane.reply(responder, FromMsg::WsInReply(reply));
            driver.retired().await;
            lane.event(FromMsg::Retired(v1::Retired {}), owner.req_id);
            cells.end(op, &run);
        });
        Ok(())
    }

    fn closed(
        self: &Arc<Self>,
        owner: &Owner,
        op: u64,
        responder: Responder<EngineSide>,
        closed: v1::WsClosed,
    ) -> Result<(), Refused> {
        let refuse = |error| {
            FromMsg::WsClosedReply(v1::WsClosedReply {
                error: Some(error),
                positions: None,
            })
        };
        let socket = Self::socket_of(owner, closed.ws_id, closed.facet.is_some());
        let checked = socket
            .as_ref()
            .map_err(Clone::clone)
            .and_then(|_| self.cells.published(owner));
        let (lane, runtime) = match checked {
            Ok(found) => found,
            Err(error) => {
                if socket.is_ok() {
                    ws_registry::ws_unregister(closed.ws_id);
                }
                return Err(Box::new((responder, refuse(error))));
            }
        };
        if let Some(at) = closed.auto_response_at_ms {
            ws_registry::ws_stamp_auto_response(closed.ws_id, at);
        }
        let code = u16::try_from(closed.code).unwrap_or(1011);
        let working = lane.work.enter();
        let (run, stopped) = self.cells.begin(&lane, owner, op);
        let (cells, owner, ws_id) = (self.cells.clone(), owner.clone(), closed.ws_id);
        self.runtime.spawn(async move {
            let _working = working;
            let started = runtime.engine_ws_closed(
                owner.cell.clone(),
                ws_id,
                code,
                closed.reason,
                closed.was_clean,
                run.lifetime.clone(),
            );
            let started = match started {
                Ok(started) => started,
                Err(failure) => {
                    cells.end(op, &run);
                    let gone = error(v1::ErrorKind::NotFound, &format!("{failure:#}"));
                    return lane.reply(responder, refuse(gone));
                }
            };
            let EngineCellRun { answer, driver } = started;
            let answer = until_answered(answer, stopped).await;
            if answer.is_some() {
                driver.settled().await;
            }
            let (error, positions) = acknowledged(&run, answer);
            lane.reply(
                responder,
                FromMsg::WsClosedReply(v1::WsClosedReply { error, positions }),
            );
            ws_registry::ws_unregister(ws_id);
            driver.retired().await;
            lane.event(FromMsg::Retired(v1::Retired {}), owner.req_id);
            cells.end(op, &run);
        });
        Ok(())
    }

    fn open(
        self: &Arc<Self>,
        owner: &Owner,
        op: u64,
        responder: Responder<EngineSide>,
        open: v1::WsOpen,
    ) -> Result<(), Refused> {
        let refuse = |error| {
            FromMsg::WsOpenReply(v1::WsOpenReply {
                error: Some(error),
                positions: None,
            })
        };
        let checked = Self::socket_of(owner, open.ws_id, open.facet.is_some())
            .and_then(|_| self.cells.published(owner));
        let (lane, runtime) = match checked {
            Ok(found) => found,
            Err(error) => return Err(Box::new((responder, refuse(error)))),
        };
        let working = lane.work.enter();
        let (run, stopped) = self.cells.begin(&lane, owner, op);
        let (cells, owner, ws_id) = (self.cells.clone(), owner.clone(), open.ws_id);
        self.runtime.spawn(async move {
            let _working = working;
            let started = runtime.engine_ws_open(
                owner.cell.clone(),
                ws_id,
                open.protocol,
                run.lifetime.clone(),
            );
            let started = match started {
                Ok(started) => started,
                Err(failure) => {
                    cells.end(op, &run);
                    let gone = error(v1::ErrorKind::NotFound, &format!("{failure:#}"));
                    return lane.reply(responder, refuse(gone));
                }
            };
            let EngineCellRun { answer, driver } = started;
            let answer = until_answered(answer, stopped).await;
            if answer.is_some() {
                driver.settled().await;
            }
            let (error, positions) = acknowledged(&run, answer);
            lane.reply(
                responder,
                FromMsg::WsOpenReply(v1::WsOpenReply { error, positions }),
            );
            driver.retired().await;
            lane.event(FromMsg::Retired(v1::Retired {}), owner.req_id);
            cells.end(op, &run);
        });
        Ok(())
    }

    fn note(&self, responder: Responder<EngineSide>, note: v1::WsNote) {
        let mut held = ws_registry::ws_record(note.ws_id).is_some();
        if let Some(at) = note.auto_response_at_ms {
            held = ws_registry::ws_note_auto_response(note.ws_id, at, note.version);
        }
        if note.forget && held {
            ws_registry::ws_unregister(note.ws_id);
        }
        let error = (!held).then(|| {
            error(
                v1::ErrorKind::NotFound,
                &format!("this engine holds no WebSocket {}", note.ws_id),
            )
        });
        let reply = FromMsg::WsNoteReply(v1::WsNoteReply { error });
        self.runtime.spawn(serve::reply(responder, reply));
    }

    fn adopt(
        &self,
        owner: &Owner,
        responder: Responder<EngineSide>,
        adopt: v1::WsAdopt,
    ) -> Result<(), Refused> {
        let refuse = |error| FromMsg::WsAdoptReply(v1::WsAdoptReply { error: Some(error) });
        let invalid = |text: &str| error(v1::ErrorKind::InvalidArgument, text);
        let lane = match self.cells.lane(owner) {
            Ok(lane) if matches!(lane.phase(), Phase::Open | Phase::Published) => lane,
            Ok(_) => {
                let closed = invalid(&format!("cell {} is not open", owner.cell));
                return Err(Box::new((responder, refuse(closed))));
            }
            Err(failure) => {
                let closed = invalid(&failure.message);
                return Err(Box::new((responder, refuse(closed))));
            }
        };
        let (first, next) = (first_id(), ws_registry::ws_peek_next_id());
        let mut sockets = Vec::with_capacity(adopt.sockets.len());
        for socket in adopt.sockets {
            let id = socket.ws_id;
            let refusal = if id == 0 {
                Some(invalid("a socket without an id"))
            } else if (first..next).contains(&id) {
                Some(invalid(&format!(
                    "WebSocket {id} is one this engine gave out"
                )))
            } else if socket.facet.is_some() {
                Some(error(
                    v1::ErrorKind::Unsupported,
                    "this engine does not adopt the WebSockets of facets",
                ))
            } else if ws_registry::ws_record(id).is_some_and(|record| record.scope != owner.cell) {
                Some(invalid(&format!("WebSocket {id} belongs to another cell")))
            } else {
                None
            };
            if let Some(refusal) = refusal {
                return Err(Box::new((responder, refuse(refusal))));
            }
            sockets.push(ws_registry::AdoptedWebSocket {
                id,
                tags: socket.tags,
                attachment: socket.attachment.map(|attachment| attachment.to_vec()),
                auto_response_at_ms: socket.auto_response_at_ms,
                close_sent: socket.close_sent,
            });
        }
        let pair = adopt
            .auto_response
            .and_then(|pair| Some((pair.request?, pair.response?)));
        ws_registry::ws_adopt(&owner.cell, sockets, pair);
        lane.reply(
            responder,
            FromMsg::WsAdoptReply(v1::WsAdoptReply { error: None }),
        );
        Ok(())
    }
}

pub fn may_answer_with(
    cell: &str,
    socket: Option<&cellobjects::js::HttpResponseWebSocket>,
    given: &crate::cells::GivenSockets,
) -> bool {
    let Some(cellobjects::js::HttpResponseWebSocket::Cell(target)) = socket else {
        return true;
    };
    if given.has(target.id, &target.scope) {
        return true;
    }
    target.scope == cell
        && ws_registry::ws_record(target.id)
            .is_some_and(|record| record.scope == cell && !record.facet)
}

pub fn upgrade(target: &cellobjects::js::WsTarget) -> v1::WsUpgrade {
    let (_, hibernatable) = ws_registry::ws_core_registration(target);
    v1::WsUpgrade {
        kind: Some(v1::ws_upgrade::Kind::Cell(v1::WsTarget {
            id: target.id,
            scope: target.scope.clone(),
            tunnel: target.tunnel,
            hibernatable,
        })),
    }
}

enum Incoming {
    Ready(WsIn),
    Stream(RecvStream, bool),
}

impl Incoming {
    async fn read(self) -> Result<WsIn, v1::Error> {
        let (mut stream, text) = match self {
            Incoming::Ready(data) => return Ok(data),
            Incoming::Stream(stream, text) => (stream, text),
        };
        let too_large = |length: u64| {
            error(
                v1::ErrorKind::InvalidArgument,
                &format!("a WebSocket message of {length} bytes is over the limit"),
            )
        };
        let length = stream.length().unwrap_or(0);
        if length > MAX_LARGE {
            stream.cancel(v1::StreamCode::Limit);
            return Err(too_large(length));
        }
        let mut bytes = Vec::with_capacity(length as usize);
        loop {
            match stream.next().await {
                Ok(Some(chunk)) => {
                    if bytes.len() as u64 + chunk.data.len() as u64 > MAX_LARGE {
                        stream.cancel(v1::StreamCode::Limit);
                        return Err(too_large(bytes.len() as u64 + chunk.data.len() as u64));
                    }
                    bytes.extend_from_slice(&chunk.data);
                }
                Ok(None) => break,
                Err(failure) => {
                    return Err(error(
                        v1::ErrorKind::InvalidArgument,
                        &format!("the WebSocket message stream failed: {failure}"),
                    ))
                }
            }
        }
        if text {
            String::from_utf8(bytes).map(WsIn::Text).map_err(|_| {
                error(
                    v1::ErrorKind::InvalidArgument,
                    "a text WebSocket message is not UTF-8",
                )
            })
        } else {
            Ok(WsIn::Binary(bytes))
        }
    }
}

async fn until_answered<T>(
    answer: oneshot::Receiver<anyhow::Result<T>>,
    stopped: oneshot::Receiver<()>,
) -> Option<anyhow::Result<T>> {
    tokio::select! {
        biased;
        answered = answer => Some(dropped(answered)),
        _ = stopped => None,
    }
}

fn dropped<T>(answered: Result<anyhow::Result<T>, oneshot::error::RecvError>) -> anyhow::Result<T> {
    answered.unwrap_or_else(|_| Err(anyhow::anyhow!("the cell dropped the WebSocket event")))
}

fn acknowledged(
    run: &cells::Run,
    answer: Option<anyhow::Result<Option<u64>>>,
) -> (Option<v1::Error>, Option<v1::GatePositions>) {
    let Some(answer) = answer else {
        return (Some(cancelled()), None);
    };
    match answer {
        Ok(write) => (
            None,
            Some(v1::GatePositions {
                write,
                observed: None,
            }),
        ),
        Err(failure) => {
            let positions =
                cellobjects::engine_api::failure_ticket(&failure).map(|ticket| v1::GatePositions {
                    write: ticket.position,
                    observed: ticket.observed,
                });
            (
                Some(cells::aborted(run, cells::failed(&failure))),
                positions,
            )
        }
    }
}

fn cancelled() -> v1::Error {
    error(
        v1::ErrorKind::Cancelled,
        "the node stopped waiting for this WebSocket event",
    )
}

fn channel(channel: Channel) -> v1::Channel {
    match channel {
        Channel::Response => v1::Channel::Response,
        Channel::Fetch => v1::Channel::Fetch,
        Channel::WsHibernatable => v1::Channel::WsHibernatable,
        Channel::WsSelf => v1::Channel::WsSelf,
        Channel::Service => v1::Channel::Service,
        Channel::CellRpc => v1::Channel::CellRpc,
        Channel::R2 => v1::Channel::R2,
        Channel::Tcp => v1::Channel::Tcp,
        Channel::Queue => v1::Channel::Queue,
        Channel::Sync => v1::Channel::Sync,
    }
}
