use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;

use bytes::Bytes;
use cellobjects::runtime::RequestCancellationLifetime;
use cellobjects::ws_registry;
use cellobjects::ws_registry::WorkerWebSocket;
use cellobjects::ws_registry::WsOut;
use cellobjects::ws_registry::WsPull;
use cellobjects::ws_registry::WsPullSender;
use cellobjects::ws_registry::WsTakenKind;
use cellobjects_engine_logic::isolate::HeapId;
use cellobjects_engine_wire::conn::bounded_error as error;
use cellobjects_engine_wire::conn::Conn;
use cellobjects_engine_wire::conn::EngineSide;
use cellobjects_engine_wire::conn::Owner;
use cellobjects_engine_wire::conn::Responder;
use cellobjects_engine_wire::v1;
use cellobjects_engine_wire::v1::from_engine::Msg as FromMsg;

use super::Incoming;
use super::Refused;
use super::Sockets;
use super::INLINE_FRAME;
use super::OUT_BATCH;
use crate::serve;

const CONDEMNED: &str = "the isolate of this Worker was replaced";
const ABORTED: &str = "the Worker's request was aborted";

fn max_worker_sockets() -> usize {
    static MAX: OnceLock<usize> = OnceLock::new();
    *MAX.get_or_init(|| {
        std::env::var("CELLOBJECTS_TEST_MAX_WORKER_SOCKETS")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(32_768)
    })
}

#[derive(Default)]
pub(super) struct Workers {
    open: Mutex<Open>,
    framed: Mutex<std::collections::HashSet<u64>>,
    outbox: OnceLock<std::sync::Mutex<std::sync::mpsc::Sender<(FromMsg, u64)>>>,
}

#[derive(Default)]
struct Open {
    sockets: HashMap<u64, WorkerSocket>,
    requests: HashMap<u64, Vec<u64>>,
}

impl Open {
    fn insert(&mut self, id: u64, socket: WorkerSocket) {
        self.requests.entry(socket.req_id).or_default().push(id);
        if let Some(old) = self.sockets.insert(id, socket) {
            self.unindex(id, old.req_id);
        }
    }

    fn remove(&mut self, id: u64) -> Option<WorkerSocket> {
        let socket = self.sockets.remove(&id)?;
        self.unindex(id, socket.req_id);
        Some(socket)
    }

    fn take_request(&mut self, req_id: u64) -> Vec<WorkerSocket> {
        let ids = self.requests.remove(&req_id).unwrap_or_default();
        ids.into_iter()
            .filter_map(|id| self.sockets.remove(&id))
            .collect()
    }

    fn unindex(&mut self, id: u64, req_id: u64) {
        if let Some(ids) = self.requests.get_mut(&req_id) {
            ids.retain(|other| *other != id);
            if ids.is_empty() {
                self.requests.remove(&req_id);
            }
        }
    }
}

struct WorkerSocket {
    socket: Inbound,
    req_id: u64,
    op: u64,
    lifetime: Option<Arc<RequestCancellationLifetime>>,
    closing: Option<(u16, String)>,
    ended: bool,
}

enum Inbound {
    Own(WorkerWebSocket),
    Bound(WsPullSender),
}

impl Inbound {
    fn push(&self, frame: WsPull) -> bool {
        match self {
            Inbound::Own(socket) => socket.push(frame),
            Inbound::Bound(pull) => pull.send(frame),
        }
    }

    fn heap_id(&self) -> Option<HeapId> {
        match self {
            Inbound::Own(socket) => socket.heap_id(),
            Inbound::Bound(_) => None,
        }
    }
}

impl Workers {
    pub(super) fn connected(&self, runtime: &tokio::runtime::Handle, conn: Conn<EngineSide>) {
        let (sender, queued) = std::sync::mpsc::channel::<(FromMsg, u64)>();
        if self.outbox.set(std::sync::Mutex::new(sender)).is_ok() {
            let runtime = runtime.clone();
            let started = std::thread::Builder::new()
                .name("ws-worker-outbox".to_string())
                .spawn(move || {
                    while let Ok((msg, req_id)) = queued.recv() {
                        let message = v1::FromEngine {
                            req_id,
                            msg: Some(msg),
                            ..Default::default()
                        };
                        let _ = runtime.block_on(conn.send(message));
                    }
                });
            if let Err(failure) = started {
                tracing::error!(target: "cellobjects_engine::ws", %failure, "no thread for the Workers' socket events");
            }
        }
    }

    fn event(&self, msg: FromMsg, req_id: u64) {
        if let Some(outbox) = self.outbox.get() {
            let _ = outbox.lock().expect("outbox poisoned").send((msg, req_id));
        }
    }
}

pub(super) fn install(sockets: &Arc<Sockets>) {
    let taken = Arc::downgrade(sockets);
    ws_registry::on_ws_taken(Box::new(move |id, kind| {
        if let Some(sockets) = taken.upgrade() {
            sockets.worker_taken(id, kind);
        }
    }));
    let condemned = Arc::downgrade(sockets);
    cellobjects::pool::on_condemned_worker_sockets(Box::new(move |heap| {
        if let Some(sockets) = condemned.upgrade() {
            sockets.worker_isolate_condemned(heap);
        }
    }));
}

fn not_found(ws_id: u64) -> v1::Error {
    error(
        v1::ErrorKind::NotFound,
        &format!("no open WebSocket {ws_id} of a Worker here"),
    )
}

impl Sockets {
    pub fn worker_socket(
        &self,
        socket: WorkerWebSocket,
        req_id: u64,
        op: u64,
        lifetime: Arc<RequestCancellationLifetime>,
    ) {
        let id = socket.id();
        let entry = WorkerSocket {
            socket: Inbound::Own(socket),
            req_id,
            op,
            lifetime: Some(lifetime),
            closing: None,
            ended: false,
        };
        self.workers
            .open
            .lock()
            .expect("workers poisoned")
            .insert(id, entry);
    }

    pub fn worker_sockets_full(socket: &WorkerWebSocket) -> bool {
        socket.isolate_sockets() > max_worker_sockets()
    }

    pub fn worker_abort(&self, target: &v1::abort::Target) -> bool {
        let mut open = self.workers.open.lock().expect("workers poisoned");
        let ids: Vec<u64> = match target {
            v1::abort::Target::TargetReqId(req_id) => {
                open.requests.get(req_id).cloned().unwrap_or_default()
            }
            v1::abort::Target::TargetOp(op) => open
                .sockets
                .iter()
                .filter(|(_, socket)| socket.op == *op)
                .map(|(id, _)| *id)
                .collect(),
        };
        for id in &ids {
            if let Some(socket) = open.sockets.get_mut(id) {
                self.workers.close(*id, socket, ABORTED);
            }
        }
        !ids.is_empty()
    }

    pub fn worker_retired(&self, req_id: u64) {
        let gone: Vec<WorkerSocket> = {
            let mut open = self.workers.open.lock().expect("workers poisoned");
            open.take_request(req_id)
        };
        for socket in &gone {
            if let Some(lifetime) = &socket.lifetime {
                lifetime.socket_ended();
            }
        }
        drop(gone);
        self.workers
            .framed
            .lock()
            .expect("workers poisoned")
            .remove(&req_id);
        self.workers.event(FromMsg::Retired(v1::Retired {}), req_id);
    }

    pub fn worker_involved(&self, req_id: u64) -> bool {
        self.workers
            .framed
            .lock()
            .expect("workers poisoned")
            .contains(&req_id)
            || self
                .workers
                .open
                .lock()
                .expect("workers poisoned")
                .requests
                .contains_key(&req_id)
    }

    pub fn caller_end(&self, id: u64, pull: WsPullSender, req_id: u64, op: u64) {
        let entry = WorkerSocket {
            socket: Inbound::Bound(pull),
            req_id,
            op,
            lifetime: None,
            closing: None,
            ended: false,
        };
        self.workers
            .open
            .lock()
            .expect("workers poisoned")
            .insert(id, entry);
    }

    pub fn caller_end_refused(&self, id: u64) {
        let gone = self
            .workers
            .open
            .lock()
            .expect("workers poisoned")
            .remove(id);
        drop(gone);
    }

    pub(super) fn worker_message(
        &self,
        conn: &Conn<EngineSide>,
        owner: &Owner,
        responder: Responder<EngineSide>,
        message: v1::WsIn,
    ) -> Result<(), Refused> {
        let refuse = |error| {
            FromMsg::WsInReply(v1::WsInReply {
                error: Some(error),
                positions: None,
            })
        };
        let ws_id = message.ws_id;
        let known = self
            .workers
            .open
            .lock()
            .expect("workers poisoned")
            .sockets
            .contains_key(&ws_id);
        let large = match &message.data {
            Some(v1::ws_in::Data::Large(large)) => Some(*large),
            _ => None,
        };
        if !known || message.facet.is_some() {
            if let Some(large) = large {
                conn.refuse(large.stream, owner, v1::StreamCode::Refused);
            }
            return Err(Box::new((responder, refuse(not_found(ws_id)))));
        }
        let data = match message.data {
            Some(v1::ws_in::Data::Text(text)) => Incoming::Ready(cellobjects::js::WsIn::Text(text)),
            Some(v1::ws_in::Data::Binary(bytes)) => {
                Incoming::Ready(cellobjects::js::WsIn::Binary(bytes.to_vec()))
            }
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
        let workers = self.workers.clone();
        self.runtime.spawn(async move {
            let error = match data.read().await {
                Err(failure) => Some(failure),
                Ok(data) => (!workers.push(ws_id, data.into())).then(|| not_found(ws_id)),
            };
            let reply = v1::WsInReply {
                error,
                positions: None,
            };
            serve::reply(responder, FromMsg::WsInReply(reply)).await;
        });
        Ok(())
    }

    pub(super) fn worker_closed(
        &self,
        responder: Responder<EngineSide>,
        closed: v1::WsClosed,
    ) -> Result<(), Refused> {
        let code = u16::try_from(closed.code).unwrap_or(1011);
        let close = WsPull::Close(code, closed.reason, closed.was_clean);
        let known = {
            let open = self.workers.open.lock().expect("workers poisoned");
            open.sockets.get(&closed.ws_id).map(|socket| {
                let _ = socket.socket.push(close);
            })
        };
        let error = known.is_none().then(|| not_found(closed.ws_id));
        let reply = FromMsg::WsClosedReply(v1::WsClosedReply {
            error,
            positions: None,
        });
        self.runtime.spawn(serve::reply(responder, reply));
        Ok(())
    }

    pub(super) fn worker_frames(
        &self,
        request: Option<cellobjects::js::RequestId>,
        frames: Vec<(u64, WsOut)>,
    ) {
        let req_id = match self
            .requests
            .get(request)
            .filter(|caller| caller.owner.cell.is_empty())
        {
            Some(caller) => Some(caller.owner.req_id),
            None => frames.first().and_then(|(id, _)| {
                let open = self.workers.open.lock().expect("workers poisoned");
                open.sockets.get(id).map(|socket| socket.req_id)
            }),
        };
        let Some(req_id) = req_id else {
            tracing::warn!(
                target: "cellobjects_engine::ws",
                event = "ws_frames_dropped",
                frames = frames.len(),
                "dropped WebSocket frames of a Worker whose request is not running"
            );
            return;
        };
        self.workers
            .framed
            .lock()
            .expect("workers poisoned")
            .insert(req_id);
        let owner = Owner {
            cell: String::new(),
            epoch: 0,
            req_id,
        };
        let mut batch = Vec::new();
        let mut size = 0;
        let flush = |batch: &mut Vec<v1::WsFrame>| {
            if batch.is_empty() {
                return;
            }
            let out = v1::WsOut {
                frames: std::mem::take(batch),
                ticket: None,
                facet: None,
            };
            self.workers.event(FromMsg::WsOut(out), owner.req_id);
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

    fn worker_taken(&self, id: u64, kind: WsTakenKind) {
        let mut open = self.workers.open.lock().expect("workers poisoned");
        let Some(socket) = open.sockets.get_mut(&id) else {
            return;
        };
        match kind {
            WsTakenKind::Message => {
                let taken = v1::WsTaken {
                    ws_id: id,
                    messages: 1,
                };
                self.workers.event(FromMsg::WsTaken(taken), 0);
            }
            WsTakenKind::Close => {
                if let Some(lifetime) = &socket.lifetime {
                    lifetime.socket_ended();
                }
                if let Inbound::Own(own) = &mut socket.socket {
                    own.ended();
                }
                socket.ended = true;
                if let Some((code, reason)) = socket.closing.take() {
                    let req_id = socket.req_id;
                    self.workers.close_frame(id, req_id, code, reason);
                }
            }
        }
    }

    fn worker_isolate_condemned(&self, heap: HeapId) {
        let mut open = self.workers.open.lock().expect("workers poisoned");
        for (id, socket) in open.sockets.iter_mut() {
            if socket.socket.heap_id() == Some(heap) {
                self.workers.close(*id, socket, CONDEMNED);
            }
        }
    }
}

impl Workers {
    fn push(&self, ws_id: u64, frame: WsPull) -> bool {
        let open = self.open.lock().expect("workers poisoned");
        open.sockets
            .get(&ws_id)
            .is_some_and(|socket| socket.socket.push(frame))
    }

    fn close(&self, id: u64, socket: &mut WorkerSocket, reason: &str) {
        if socket.closing.is_some() || socket.ended {
            return;
        }
        let close = WsPull::Close(1011, reason.to_string(), false);
        if socket.socket.push(close) {
            socket.closing = Some((1011, reason.to_string()));
        } else {
            self.close_frame(id, socket.req_id, 1011, reason.to_string());
        }
    }

    fn close_frame(&self, id: u64, req_id: u64, code: u16, reason: String) {
        let close = v1::WsFrame {
            ws_id: id,
            kind: Some(v1::ws_frame::Kind::Close(v1::WsClose {
                code: u32::from(code),
                reason,
            })),
            send_seq: None,
        };
        let out = v1::WsOut {
            frames: vec![close],
            ticket: None,
            facet: None,
        };
        self.event(FromMsg::WsOut(out), req_id);
    }
}
