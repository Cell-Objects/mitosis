// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use crate::asyncrt;
use crate::engine_api::WsTarget;
use anyhow::Result;
use std::collections::HashMap;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;

pub struct OutboundWsReq {
    pub caller: Option<crate::engine_api::RequestId>, // SHIELD
    pub scope: String,
    pub id: u64,
    pub url: String,
    pub protocols: Vec<String>,
    pub pull: Option<WsPullSender>,
    pub headers: Vec<(String, String)>,
    pub want_response: bool,
    pub target: Option<WsTarget>,
    pub facet: Option<FacetSocket>,
    pub reply: tokio::sync::oneshot::Sender<Result<OutboundWsOpen>>,
}

pub struct DeclinedUpgrade {
    pub response: crate::engine_api::HttpResponse, // SHIELD
}

pub struct OutboundWsOpen {
    pub protocol: Option<String>,
    pub declined: Option<DeclinedUpgrade>,
}

pub enum WsOut {
    Text(String),
    Binary(Vec<u8>),
    Close(u16, String),
}

pub struct WsBatch(WsBatchState);

enum WsBatchState {
    Frames(Vec<(u64, WsOut)>),
    Captured(CapturedWsBatch),
}

struct CapturedWsBatch {
    registry: Arc<std::sync::Mutex<WsRegistry>>,
    state: Arc<WsFlushState>,
    flush: Option<WsFlushGuard>,
    tails: HashMap<u64, u64>,
    frames: usize,
}

impl Default for WsBatch {
    fn default() -> Self {
        Self(WsBatchState::Frames(Vec::new()))
    }
}

impl WsBatch {
    pub fn len(&self) -> usize {
        match &self.0 {
            WsBatchState::Frames(frames) => frames.len(),
            WsBatchState::Captured(batch) => batch.frames,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) fn capture(&mut self, id: u64, out: WsOut) {
        if let WsBatchState::Frames(frames) = &self.0 {
            assert!(frames.is_empty(), "capture starts with an empty batch");
            self.0 = WsBatchState::Captured(CapturedWsBatch {
                registry: ws_registry(),
                state: ws_flush_state(),
                flush: None,
                tails: HashMap::new(),
                frames: 0,
            });
        }
        let WsBatchState::Captured(batch) = &mut self.0 else {
            unreachable!("capture installs its ordered batch");
        };
        batch
            .state
            .capture(&mut batch.flush, &mut batch.tails, id, out);
        batch.frames += 1;
    }

    pub(crate) fn release(self, verdict: Result<(), String>) {
        match self.0 {
            WsBatchState::Captured(mut batch) => {
                if let Some(flush) = batch.flush.take() {
                    flush.release(&batch.registry, verdict);
                }
            }
            WsBatchState::Frames(frames) if verdict.is_ok() && !frames.is_empty() => {
                let flushing = ws_flush_state().emit_or_defer(&ws_registry(), frames, false);
                debug_assert!(flushing.is_none(), "a released batch opens no flush");
            }
            WsBatchState::Frames(_) => {}
        }
    }

    pub(crate) fn discard(self) {
        if let WsBatchState::Captured(mut batch) = self.0 {
            if let Some(flush) = batch.flush.take() {
                flush.discard(&batch.registry);
            }
        }
    }

    pub(crate) fn capture_for_host(&mut self, id: u64, out: WsOut) { // SHIELD
        match &mut self.0 { // SHIELD
            WsBatchState::Frames(frames) => frames.push((id, out)), // SHIELD
            WsBatchState::Captured(_) => self.capture(id, out), // SHIELD
        } // SHIELD
    } // SHIELD

    pub(crate) fn holds_for_host(&self, id: u64) -> bool { // SHIELD
        matches!(&self.0, WsBatchState::Frames(frames) if frames.iter().any(|(socket, _)| *socket == id)) // SHIELD
    } // SHIELD

    pub(crate) fn into_host_frames(self) -> Vec<(u64, WsOut)> { // SHIELD
        match self.0 {
            WsBatchState::Frames(frames) => frames, // SHIELD
            WsBatchState::Captured(_) => Vec::new(), // SHIELD
        }
    }
}

impl From<Vec<(u64, WsOut)>> for WsBatch {
    fn from(frames: Vec<(u64, WsOut)>) -> Self {
        Self(WsBatchState::Frames(frames))
    }
}

impl Drop for CapturedWsBatch {
    fn drop(&mut self) {
        if let Some(flush) = self.flush.take() {
            flush.release(&self.registry, Err("WebSocket batch abandoned".into()));
        }
    }
}

pub struct WsDispatch {
    pub frames: WsBatch,
    pub write_position: Option<crate::host_channels::AskedSave>, // SHIELD
    pub observed_position: Option<u64>,
}

pub enum WsPull {
    Open(String),
    Text(String),
    Binary(Vec<u8>),
    Close(u16, String, bool),
}

const WS_PULL_TAG_TEXT: u8 = 0;
const WS_PULL_TAG_BINARY: u8 = 1;
const WS_PULL_TAG_OPEN: u8 = 2;
const WS_PULL_TAG_CLOSE: u8 = 3;

impl WsPull {
    pub(crate) fn encode(self) -> Vec<u8> {
        let (tag, mut body) = match self {
            WsPull::Text(text) => (WS_PULL_TAG_TEXT, text.into_bytes()),
            WsPull::Binary(bytes) => (WS_PULL_TAG_BINARY, bytes),
            WsPull::Open(protocol) => (WS_PULL_TAG_OPEN, protocol.into_bytes()),
            WsPull::Close(code, reason, was_clean) => (
                WS_PULL_TAG_CLOSE,
                serde_json::json!({
                    "code": code,
                    "reason": reason,
                    "wasClean": was_clean,
                })
                .to_string()
                .into_bytes(),
            ),
        };
        let mut framed = Vec::with_capacity(body.len() + 1);
        framed.push(tag);
        framed.append(&mut body);
        framed
    }
}

struct WsPullCharge {
    _permit: Option<tokio::sync::OwnedSemaphorePermit>,
}

struct QueuedWsPull {
    frame: WsPull,
    _charge: WsPullCharge,
}

struct WsPullSendState {
    tx: tokio::sync::mpsc::UnboundedSender<QueuedWsPull>,
    terminal_sent: bool,
}

#[derive(Clone)]
pub struct WsPullSender {
    state: Arc<std::sync::Mutex<WsPullSendState>>,
}

pub struct WsPullReceiver {
    rx: tokio::sync::mpsc::UnboundedReceiver<QueuedWsPull>,
}

pub fn ws_pull_channel() -> (WsPullSender, WsPullReceiver) {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    (
        WsPullSender {
            state: Arc::new(std::sync::Mutex::new(WsPullSendState {
                tx,
                terminal_sent: false,
            })),
        },
        WsPullReceiver { rx }, // SHIELD
    ) // SHIELD
} // SHIELD

impl WsPull {} // SHIELD

impl WsPullSender {
    pub fn send(&self, frame: WsPull) -> bool { // SHIELD
        let mut state = self.state.lock().unwrap();
        if state.terminal_sent {
            return false;
        }
        if matches!(frame, WsPull::Close(..)) { // SHIELD
            state.terminal_sent = true;
        }
        state
            .tx
            .send(QueuedWsPull {
                frame,
                _charge: WsPullCharge { _permit: None }, // SHIELD
            }) // SHIELD
            .is_ok() // SHIELD
    } // SHIELD
} // SHIELD

pub enum WsTakenKind { // SHIELD
    Message, // SHIELD
    Close, // SHIELD
} // SHIELD

type WsTakenHook = Box<dyn Fn(u64, WsTakenKind) + Send + Sync>; // SHIELD

static WS_TAKEN: std::sync::OnceLock<WsTakenHook> = std::sync::OnceLock::new(); // SHIELD

pub fn on_ws_taken(hook: WsTakenHook) { // SHIELD
    let _ = WS_TAKEN.set(hook); // SHIELD
} // SHIELD

pub(crate) fn ws_taken(id: u64, kind: WsTakenKind) { // SHIELD
    if let Some(hook) = WS_TAKEN.get() { // SHIELD
        hook(id, kind); // SHIELD
    }
}

impl WsPullReceiver {
    pub(crate) async fn recv(&mut self) -> Option<WsPull> {
        let queued = self.rx.recv().await?;
        let QueuedWsPull { frame, _charge } = queued;
        if matches!(&frame, WsPull::Close(..)) {
            self.rx.close();
        }
        drop(_charge);
        Some(frame)
    }
}

type WsPullQueue = Arc<tokio::sync::Mutex<WsPullReceiver>>;
type WsPullRegistry = std::sync::Mutex<HashMap<u64, WsPullQueue>>;

pub(crate) fn ws_pull() -> Arc<WsPullRegistry> {
    asyncrt::services().websockets().pull.clone()
}

pub fn ws_pull_register(id: u64, rx: WsPullReceiver) {
    ws_pull()
        .lock()
        .unwrap()
        .insert(id, Arc::new(tokio::sync::Mutex::new(rx)));
}

pub fn ws_pull_unregister(id: u64) {
    ws_pull().lock().unwrap().remove(&id);
}

pub struct WorkerWebSocket {
    pub(crate) id: u64,
    pub(crate) inbound: WsPullSender,
    pub(crate) hold: Option<crate::pool::WorkerSocketHold>, // SHIELD
}

impl WorkerWebSocket {
    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn push(&self, frame: WsPull) -> bool { // SHIELD
        self.inbound.send(frame) // SHIELD
    } // SHIELD

    pub fn isolate_sockets(&self) -> usize { // SHIELD
        self.hold // SHIELD
            .as_ref() // SHIELD
            .map_or(0, crate::pool::WorkerSocketHold::isolate_sockets) // SHIELD
    } // SHIELD

    pub fn heap_id(&self) -> Option<cellobjects_engine_logic::isolate::HeapId> { // SHIELD
        self.hold // SHIELD
            .as_ref() // SHIELD
            .map(crate::pool::WorkerSocketHold::heap_id) // SHIELD
    } // SHIELD

    pub fn ended(&mut self) { // SHIELD
        self.hold = None; // SHIELD
    }
}

impl Drop for WorkerWebSocket {
    fn drop(&mut self) {
        ws_pull_unregister(self.id);
        ws_unregister(self.id);
    }
}

pub enum WsIn {
    Text(String),
    Binary(Vec<u8>),
}

impl From<WsIn> for WsPull {
    fn from(frame: WsIn) -> Self {
        match frame {
            WsIn::Text(text) => Self::Text(text),
            WsIn::Binary(bytes) => Self::Binary(bytes),
        }
    }
}

#[doc(hidden)]
pub struct WsMeta {
    pub scope: String,
    pub instance: u64, // SHIELD
    pub hibernatable: bool,
    pub tags: Vec<String>,
    pub attachment: Option<Vec<u8>>,
    pub pending: Vec<WsOut>,
    pub auto_response_at: Option<f64>,
    pub facet: Option<FacetSocket>,
    pub close_sent: bool, // SHIELD
    pub ended: bool, // SHIELD
    pub state_sequence: u64, // SHIELD
    pub note_version: u64, // SHIELD
}

#[derive(Clone, Debug)]
pub struct FacetSocket {
    pub root: String,
    pub stream: String,
    pub epoch: u64,
    pub opening: u64,
}
#[derive(Default)]
#[doc(hidden)]
pub struct WsRegistry {
    pub(crate) outputs: HashMap<u64, tokio::sync::mpsc::UnboundedSender<WsOut>>,
    pub metadata: HashMap<u64, WsMeta>,
    pub(crate) worker_handoffs: HashMap<u64, WsPullSender>,
}
impl WsRegistry {
    fn unregister(&mut self, id: u64) -> Option<WsMeta> {
        self.outputs.remove(&id);
        self.metadata.remove(&id)
    }

    #[doc(hidden)]
    pub fn emit(&mut self, id: u64, out: WsOut) {
        if let Some(tx) = self.outputs.get(&id) {
            tracing::debug!(ws_id = id, "queued outbound WebSocket frame");
            let _ = tx.send(out);
        } else if let Some(meta) = self.metadata.get_mut(&id) {
            tracing::debug!(ws_id = id, "buffered pre-upgrade WebSocket frame");
            meta.pending.push(out);
        } else {
            tracing::warn!(ws_id = id, "dropped a frame for a closed WebSocket");
        }
    }
}
pub(crate) struct WebSocketService {
    registry: Arc<std::sync::Mutex<WsRegistry>>,
    regular_counts: Arc<std::sync::Mutex<HashMap<String, usize>>>,
    next_id: AtomicU64,
    auto_responses: Arc<std::sync::Mutex<HashMap<String, (String, String)>>>,
    pull: Arc<WsPullRegistry>,
    flush: Arc<WsFlushState>,
}

impl Default for WebSocketService {
    fn default() -> Self {
        Self {
            registry: Arc::new(std::sync::Mutex::new(WsRegistry::default())),
            regular_counts: Arc::new(std::sync::Mutex::new(HashMap::new())),
            next_id: AtomicU64::new(1),
            auto_responses: Arc::new(std::sync::Mutex::new(HashMap::new())),
            pull: Arc::new(std::sync::Mutex::new(HashMap::new())),
            flush: Arc::new(WsFlushState::default()),
        }
    }
}

pub(crate) fn ws_registry() -> Arc<std::sync::Mutex<WsRegistry>> {
    asyncrt::services().websockets().registry.clone()
}

fn regular_ws_counts() -> Arc<std::sync::Mutex<HashMap<String, usize>>> {
    asyncrt::services().websockets().regular_counts.clone()
}
pub(crate) fn increment_regular_ws(scope: &str) {
    *regular_ws_counts()
        .lock()
        .unwrap()
        .entry(scope.to_string())
        .or_default() += 1;
}
pub(crate) fn decrement_regular_ws(scope: &str) {
    let counts = regular_ws_counts();
    let mut counts = counts.lock().unwrap();
    let Some(count) = counts.get_mut(scope) else {
        return;
    };
    *count = count.saturating_sub(1);
    if *count == 0 {
        counts.remove(scope);
    }
}
pub(crate) fn ws_auto_responses() -> Arc<std::sync::Mutex<HashMap<String, (String, String)>>> {
    asyncrt::services().websockets().auto_responses.clone()
}

pub(crate) fn ws_attach_facet(id: u64, scope: &str, facet: FacetSocket) {
    if let Some(meta) = ws_registry().lock().unwrap().metadata.get_mut(&id) {
        if meta.scope == scope {
            meta.facet = Some(facet);
        }
    }
}

pub fn ws_core_registration(target: &WsTarget) -> (String, bool) {
    let registry = ws_registry();
    let registry = registry.lock().unwrap();
    match registry.metadata.get(&target.id) {
        Some(WsMeta {
            facet: Some(facet), ..
        }) => (facet.root.clone(), false),
        meta => (
            target.scope.clone(),
            meta.is_some_and(|meta| meta.hibernatable),
        ),
    }
}

pub(crate) fn ws_release_unanswered(id: u64, scope: &str) {
    let accepted = ws_registry()
        .lock()
        .unwrap()
        .metadata
        .get(&id)
        .is_some_and(|meta| meta.scope == scope);
    if accepted {
        ws_unregister(id);
    }
}

pub fn ws_next_id() -> u64 {
    ws_next_ids(1).start // SHIELD
} // SHIELD

pub(crate) fn ws_next_ids(count: u64) -> std::ops::Range<u64> { // SHIELD
    let start = asyncrt::services() // SHIELD
        .websockets()
        .next_id
        .fetch_add(count, Ordering::Relaxed); // SHIELD
    start..start + count // SHIELD
}

pub fn ws_register_outbound(id: u64, scope: &str, instance: u64, facet: Option<FacetSocket>) { // SHIELD
    let inserted = {
        let registry = ws_registry();
        let mut registry = registry.lock().unwrap();
        if let std::collections::hash_map::Entry::Vacant(entry) = registry.metadata.entry(id) {
            entry.insert(WsMeta {
                scope: scope.to_string(),
                instance,
                hibernatable: false,
                tags: Vec::new(),
                attachment: None,
                pending: Vec::new(),
                auto_response_at: None,
                facet,
                close_sent: false, // SHIELD
                ended: false, // SHIELD
                state_sequence: 0, // SHIELD
                note_version: 0, // SHIELD
            });
            true
        } else {
            false
        }
    };
    if inserted {
        increment_regular_ws(scope);
    }
}
pub fn ws_unregister(id: u64) {
    ws_dial_opened(id); // SHIELD
    let meta = ws_registry().lock().unwrap().unregister(id);
    if let Some(meta) = meta.filter(|meta| !meta.hibernatable) {
        decrement_regular_ws(&meta.scope);
    }
}

pub(crate) fn ws_channel(id: u64) -> cellobjects_engine_logic::Channel { // SHIELD
    let registry = ws_registry();
    let registry = registry.lock().unwrap();
    if registry
        .metadata
        .get(&id)
        .is_some_and(|meta| meta.hibernatable)
    {
        cellobjects_engine_logic::Channel::WsHibernatable // SHIELD
    } else { // SHIELD
        cellobjects_engine_logic::Channel::WsSelf // SHIELD
    }
}

struct WsSegment {
    token: u64,
    frames: Vec<WsOut>,
    settled: Option<Result<(), String>>,
}

#[derive(Default)]
pub(crate) struct WsFlushState {
    deferred: std::sync::Mutex<HashMap<u64, std::collections::VecDeque<WsSegment>>>,
    flushes: std::sync::Mutex<HashMap<u64, usize>>,
    next_token: AtomicU64,
    done: tokio::sync::Notify,
}

impl WsFlushState {
    pub(crate) fn emit_or_defer(
        self: &Arc<Self>,
        registry: &std::sync::Mutex<WsRegistry>,
        frames: impl IntoIterator<Item = (u64, WsOut)>,
        gated: bool,
    ) -> Option<WsFlushGuard> {
        let mut deferred = self.deferred.lock().unwrap();
        let mut direct = Vec::new();
        let mut mine = std::collections::HashSet::new();
        let mut segments = Vec::new();
        for (id, out) in frames {
            if mine.contains(&id) {
                deferred
                    .get_mut(&id)
                    .and_then(std::collections::VecDeque::back_mut)
                    .expect("a socket this batch queued still holds its segment")
                    .frames
                    .push(out);
                continue;
            }
            let token = self.next_token.fetch_add(1, Ordering::Relaxed);
            match deferred.entry(id) {
                std::collections::hash_map::Entry::Vacant(_) if !gated => direct.push((id, out)),
                entry => {
                    entry.or_default().push_back(WsSegment {
                        token,
                        frames: vec![out],
                        settled: (!gated).then_some(Ok(())),
                    });
                    mine.insert(id);
                    if gated {
                        segments.push((id, token));
                    }
                }
            }
        }
        let flushing = (!segments.is_empty()).then(|| {
            let mut flushes = self.flushes.lock().unwrap();
            for (id, _) in &segments {
                *flushes.entry(*id).or_default() += 1;
            }
            drop(flushes);
            WsFlushGuard {
                state: self.clone(),
                segments,
            }
        });
        emit_frames(registry, direct);
        flushing
    }

    fn capture(
        self: &Arc<Self>,
        flush: &mut Option<WsFlushGuard>,
        tails: &mut HashMap<u64, u64>,
        id: u64,
        out: WsOut,
    ) {
        let mut deferred = self.deferred.lock().unwrap();
        let queue = deferred.entry(id).or_default();
        let own_tail = tails
            .get(&id)
            .and_then(|token| queue.back_mut().filter(|segment| segment.token == *token));
        if let Some(segment) = own_tail {
            segment.frames.push(out);
            return;
        }
        let token = self.next_token.fetch_add(1, Ordering::Relaxed);
        queue.push_back(WsSegment {
            token,
            frames: vec![out],
            settled: None,
        });
        *self.flushes.lock().unwrap().entry(id).or_default() += 1;
        tails.insert(id, token);
        flush
            .get_or_insert_with(|| WsFlushGuard {
                state: self.clone(),
                segments: Vec::new(),
            })
            .segments
            .push((id, token));
    }
}

pub(crate) fn ws_flush_state() -> Arc<WsFlushState> {
    asyncrt::services().websockets().flush.clone()
}

pub(crate) struct WsFlushGuard {
    state: Arc<WsFlushState>,
    segments: Vec<(u64, u64)>,
}

impl WsFlushGuard {
    fn discard(self, registry: &std::sync::Mutex<WsRegistry>) {
        {
            let mut deferred = self.state.deferred.lock().unwrap();
            for (id, token) in &self.segments {
                if let Some(segment) = deferred
                    .get_mut(id)
                    .and_then(|queue| queue.iter_mut().find(|segment| segment.token == *token))
                {
                    segment.frames.clear();
                }
            }
        }
        self.release(registry, Ok(()));
    }

    pub(crate) fn release(self, registry: &std::sync::Mutex<WsRegistry>, held: Result<(), String>) {
        let mut deferred = self.state.deferred.lock().unwrap();
        let mut sending = Vec::new();
        for (id, token) in &self.segments {
            if let Some(segment) = deferred
                .get_mut(id)
                .and_then(|queue| queue.iter_mut().find(|segment| segment.token == *token))
            {
                segment.settled = Some(held.clone());
            }
            drain_settled(&mut deferred, *id, &mut sending);
        }
        emit_frames(registry, sending);
    }
}

fn drain_settled(
    deferred: &mut HashMap<u64, std::collections::VecDeque<WsSegment>>,
    id: u64,
    sending: &mut Vec<(u64, WsOut)>,
) {
    let Some(queue) = deferred.get_mut(&id) else {
        return;
    };
    let mut refused = false;
    while let Some(segment) = queue.front() {
        match &segment.settled {
            None => break,
            Some(Err(_)) => {
                refused = true;
                break;
            }
            Some(Ok(())) => {
                let segment = queue.pop_front().expect("the front segment is present");
                sending.extend(segment.frames.into_iter().map(|frame| (id, frame)));
            }
        }
    }
    if refused {
        deferred.remove(&id);
        sending.push((
            id,
            WsOut::Close(
                1011,
                "cellobjects could not prove the write behind this message durable".to_string(),
            ),
        ));
    } else if queue.is_empty() {
        deferred.remove(&id);
    }
}

impl Drop for WsFlushGuard {
    fn drop(&mut self) {
        {
            let mut flushes = self.state.flushes.lock().unwrap();
            for (id, _) in &self.segments {
                let Some(count) = flushes.get_mut(id) else {
                    continue;
                };
                *count -= 1;
                if *count == 0 {
                    flushes.remove(id);
                }
            }
        }
        self.state.done.notify_waiters();
    }
}

fn emit_frames(
    registry: &std::sync::Mutex<WsRegistry>,
    frames: impl IntoIterator<Item = (u64, WsOut)>,
) {
    let mut frames = frames.into_iter().peekable();
    if frames.peek().is_none() {
        return;
    }
    let mut registry = registry.lock().unwrap();
    for (id, out) in frames {
        registry.emit(id, out);
    }
}

pub(crate) fn ws_close_facet(scope: &str, reason: &str) {
    ws_auto_responses().lock().unwrap().remove(scope);
    let registry = ws_registry();
    let mut registry = registry.lock().unwrap();
    let ids: Vec<u64> = registry
        .metadata
        .iter()
        .filter(|(_, meta)| meta.scope == scope && meta.facet.is_some())
        .map(|(id, _)| *id)
        .collect();
    for id in ids {
        registry.emit(id, WsOut::Close(1001, reason.to_string()));
    }
}

pub enum WsHostEvent { // SHIELD
    Frames { // SHIELD
        cell: String,
        request: Option<crate::engine_api::RequestId>, // SHIELD
        frames: Vec<(u64, WsOut)>, // SHIELD
        ticket: Option<crate::engine_api::GateTicket>, // SHIELD
    }, // SHIELD
    State { // SHIELD
        cell: String,
        request: Option<crate::engine_api::RequestId>, // SHIELD
        id: u64, // SHIELD
        tags: Vec<String>, // SHIELD
        attachment: Option<Vec<u8>>, // SHIELD
        hibernatable: bool, // SHIELD
        sequence: u64, // SHIELD
    }, // SHIELD
    AutoResponse { // SHIELD
        cell: String,
        request: Option<crate::engine_api::RequestId>, // SHIELD
        pair: Option<(String, String)>, // SHIELD
    },
}

pub type WsHostCallback = Arc<dyn Fn(WsHostEvent) + Send + Sync>; // SHIELD

static WS_HOST: std::sync::OnceLock<WsHostCallback> = std::sync::OnceLock::new(); // SHIELD

pub fn set_ws_host(callback: WsHostCallback) { // SHIELD
    let _ = WS_HOST.set(callback); // SHIELD
} // SHIELD

pub(crate) fn ws_host() -> Option<&'static WsHostCallback> { // SHIELD
    WS_HOST.get() // SHIELD
} // SHIELD

pub const WS_MAX_TAGS: usize = 10; // SHIELD
pub const WS_MAX_TAG_BYTES: usize = 256; // SHIELD
pub const WS_MAX_ATTACHMENT_BYTES: usize = 16 * 1024; // SHIELD

#[derive(Clone, Debug)]
pub struct WsRecord { // SHIELD
    pub scope: String,
    pub hibernatable: bool,
    pub tags: Vec<String>,
    pub attachment: Option<Vec<u8>>,
    pub auto_response_at_ms: Option<i64>, // SHIELD
    pub facet: bool, // SHIELD
} // SHIELD

pub fn ws_record(id: u64) -> Option<WsRecord> { // SHIELD
    let registry = ws_registry();
    let registry = registry.lock().unwrap();
    registry.metadata.get(&id).map(|meta| WsRecord { // SHIELD
        scope: meta.scope.clone(), // SHIELD
        hibernatable: meta.hibernatable, // SHIELD
        tags: meta.tags.clone(), // SHIELD
        attachment: meta.attachment.clone(), // SHIELD
        auto_response_at_ms: meta.auto_response_at.map(|ms| ms as i64), // SHIELD
        facet: meta.facet.is_some(), // SHIELD
    }) // SHIELD
} // SHIELD

pub(crate) fn ws_is_held(id: u64) -> bool { // SHIELD
    ws_registry().lock().unwrap().metadata.contains_key(&id) // SHIELD
} // SHIELD

pub fn ws_set_first_id(first: u64) { // SHIELD
    asyncrt::services()
        .websockets()
        .next_id
        .fetch_max(first.max(1), Ordering::Relaxed); // SHIELD
} // SHIELD

pub fn ws_peek_next_id() -> u64 { // SHIELD
    asyncrt::services()
        .websockets()
        .next_id
        .load(Ordering::Relaxed)
}

pub fn ws_stamp_auto_response(id: u64, at_ms: i64) -> bool { // SHIELD
    let registry = ws_registry();
    let mut registry = registry.lock().unwrap();
    let Some(meta) = registry.metadata.get_mut(&id) else { // SHIELD
        return false;
    };
    let at = at_ms as f64; // SHIELD
    if meta.auto_response_at.is_none_or(|stamped| stamped < at) { // SHIELD
        meta.auto_response_at = Some(at); // SHIELD
    } // SHIELD
    true // SHIELD
} // SHIELD

pub fn ws_note_auto_response(id: u64, at_ms: i64, version: u64) -> bool { // SHIELD
    if version == 0 { // SHIELD
        return ws_stamp_auto_response(id, at_ms); // SHIELD
    } // SHIELD
    let registry = ws_registry();
    let mut registry = registry.lock().unwrap();
    let Some(meta) = registry.metadata.get_mut(&id) else { // SHIELD
        return false;
    };
    if version > meta.note_version { // SHIELD
        meta.note_version = version; // SHIELD
        meta.auto_response_at = Some(at_ms as f64); // SHIELD
    } // SHIELD
    true // SHIELD
} // SHIELD

pub fn ws_drop_auto_response(cell: &str) { // SHIELD
    ws_auto_responses().lock().unwrap().remove(cell);
}

pub struct AdoptedWebSocket { // SHIELD
    pub id: u64, // SHIELD
    pub tags: Vec<String>,
    pub attachment: Option<Vec<u8>>,
    pub auto_response_at_ms: Option<i64>, // SHIELD
    pub close_sent: bool, // SHIELD
} // SHIELD

pub fn ws_adopt(cell: &str, sockets: Vec<AdoptedWebSocket>, pair: Option<(String, String)>) { // SHIELD
    let services = asyncrt::services();
    let websockets = services.websockets(); // SHIELD
    { // SHIELD
        let mut registry = websockets.registry.lock().unwrap(); // SHIELD
        for socket in sockets { // SHIELD
            websockets // SHIELD
                .next_id // SHIELD
                .fetch_max(socket.id.saturating_add(1), Ordering::Relaxed); // SHIELD
            let replaced = registry.metadata.insert( // SHIELD
                socket.id, // SHIELD
                WsMeta { // SHIELD
                    scope: cell.to_string(), // SHIELD
                    instance: 0, // SHIELD
                    hibernatable: true,
                    tags: socket.tags, // SHIELD
                    attachment: socket.attachment, // SHIELD
                    pending: Vec::new(),
                    auto_response_at: socket.auto_response_at_ms.map(|ms| ms as f64), // SHIELD
                    facet: None, // SHIELD
                    close_sent: socket.close_sent, // SHIELD
                    ended: false, // SHIELD
                    state_sequence: 0, // SHIELD
                    note_version: 0, // SHIELD
                }, // SHIELD
            ); // SHIELD
            if let Some(replaced) = replaced.filter(|meta| !meta.hibernatable) { // SHIELD
                decrement_regular_ws(&replaced.scope); // SHIELD
            } // SHIELD
        } // SHIELD
    } // SHIELD
    let mut pairs = websockets.auto_responses.lock().unwrap(); // SHIELD
    match pair { // SHIELD
        Some(pair) => { // SHIELD
            pairs.insert(cell.to_string(), pair); // SHIELD
        } // SHIELD
        None => { // SHIELD
            pairs.remove(cell); // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

pub fn ws_forget_regular(cell: &str) { // SHIELD
    for id in sockets_of(|meta| !meta.hibernatable && meta.scope == cell) { // SHIELD
        ws_unregister(id);
    }
}

pub fn ws_answered(id: u64) { // SHIELD
    if let Some(meta) = ws_registry().lock().unwrap().metadata.get_mut(&id).filter(|meta| meta.hibernatable) { // SHIELD
        meta.instance = 0; // SHIELD
    } // SHIELD
} // SHIELD

pub(crate) fn ws_end_with(cell: &str, instance: u64, reason: &str) { // SHIELD
    let ids = sockets_of(|meta| meta.instance == instance); // SHIELD
    if ids.is_empty() { // SHIELD
        return; // SHIELD
    } // SHIELD
    tracing::warn!(event = "sockets_ended_with_their_object", %cell, sockets = ids.len(), %reason); // SHIELD
    let words = "the Durable Object was reset"; // SHIELD
    let closes = ids.iter().map(|id| (*id, WsOut::Close(1011, words.to_string()))).collect(); // SHIELD
    ws_host_frames(None, closes, None); // SHIELD
    for id in ids { // SHIELD
        ws_unregister(id);
    }
}

fn sockets_of(of: impl Fn(&WsMeta) -> bool) -> Vec<u64> { // SHIELD
    let registry = ws_registry();
    let registry = registry.lock().unwrap();
    let sockets = registry.metadata.iter().filter(|(_, meta)| of(meta)); // SHIELD
    sockets.map(|(id, _)| *id).collect() // SHIELD
} // SHIELD

pub(crate) fn ws_host_state(request: Option<crate::engine_api::RequestId>, id: u64) { // SHIELD
    let Some(host) = ws_host() else { return }; // SHIELD
    let state = { // SHIELD
        let registry = ws_registry();
        let mut registry = registry.lock().unwrap();
        let Some(meta) = registry.metadata.get_mut(&id) else { // SHIELD
            return;
        };
        meta.state_sequence += 1; // SHIELD
        WsHostEvent::State { // SHIELD
            cell: meta.scope.clone(), // SHIELD
            request, // SHIELD
            id, // SHIELD
            tags: meta.tags.clone(), // SHIELD
            attachment: meta.attachment.clone(), // SHIELD
            hibernatable: meta.hibernatable, // SHIELD
            sequence: meta.state_sequence, // SHIELD
        } // SHIELD
    }; // SHIELD
    host(state); // SHIELD
} // SHIELD

type BindingFrames = Vec<( // SHIELD
    Option<crate::engine_api::RequestId>, // SHIELD
    Option<crate::engine_api::GateTicket>, // SHIELD
    WsOut, // SHIELD
)>; // SHIELD

fn ws_binding() -> &'static std::sync::Mutex<HashMap<u64, (String, BindingFrames)>> { // SHIELD
    static BINDING: std::sync::OnceLock<std::sync::Mutex<HashMap<u64, (String, BindingFrames)>>> = // SHIELD
        std::sync::OnceLock::new();
    BINDING.get_or_init(Default::default) // SHIELD
} // SHIELD

static BINDING_COUNT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0); // SHIELD

pub(crate) fn ws_bind_started(id: u64, scope: &str) { // SHIELD
    let mut binding = ws_binding().lock().unwrap(); // SHIELD
    if binding // SHIELD
        .insert(id, (scope.to_string(), BindingFrames::new())) // SHIELD
        .is_none() // SHIELD
    { // SHIELD
        BINDING_COUNT.fetch_add(1, Ordering::SeqCst); // SHIELD
    } // SHIELD
} // SHIELD

fn ws_dialing() -> &'static std::sync::Mutex<std::collections::HashSet<u64>> { // SHIELD
    static DIALING: std::sync::OnceLock<std::sync::Mutex<std::collections::HashSet<u64>>> = // SHIELD
        std::sync::OnceLock::new();
    DIALING.get_or_init(Default::default) // SHIELD
} // SHIELD

pub(crate) fn ws_dial_started(id: u64) { // SHIELD
    ws_dialing().lock().unwrap().insert(id); // SHIELD
} // SHIELD

pub(crate) fn ws_dial_opened(id: u64) { // SHIELD
    ws_dialing().lock().unwrap().remove(&id); // SHIELD
}

pub(crate) fn ws_dial_unanswered(id: u64) -> bool { // SHIELD
    ws_dialing().lock().unwrap().contains(&id) // SHIELD
} // SHIELD

pub(crate) fn ws_mark_ended(id: u64) { // SHIELD
    if let Some(meta) = ws_registry().lock().unwrap().metadata.get_mut(&id) {
        meta.ended = true; // SHIELD
    } // SHIELD
} // SHIELD

pub(crate) fn ws_bind_answered(id: u64, bound: bool) { // SHIELD
    let mut binding = ws_binding().lock().unwrap(); // SHIELD
    let Some((cell, held)) = binding.remove(&id) else { // SHIELD
        return;
    };
    if let Some(host) = ws_host().filter(|_| bound) { // SHIELD
        let mut runs: Vec<( // SHIELD
            Option<crate::engine_api::RequestId>, // SHIELD
            Option<crate::engine_api::GateTicket>, // SHIELD
            Vec<(u64, WsOut)>, // SHIELD
        )> = Vec::new();
        for (request, ticket, out) in held { // SHIELD
            match runs.last_mut() { // SHIELD
                Some((r, t, run)) if *r == request && *t == ticket => run.push((id, out)), // SHIELD
                _ => runs.push((request, ticket, vec![(id, out)])), // SHIELD
            } // SHIELD
        } // SHIELD
        for (request, ticket, frames) in runs { // SHIELD
            host(WsHostEvent::Frames { // SHIELD
                cell: cell.clone(),
                request,
                frames,
                ticket,
            });
        }
    }
    BINDING_COUNT.fetch_sub(1, Ordering::SeqCst); // SHIELD
    drop(binding); // SHIELD
} // SHIELD

pub(crate) fn ws_host_frames( // SHIELD
    request: Option<crate::engine_api::RequestId>, // SHIELD
    frames: Vec<(u64, WsOut)>, // SHIELD
    ticket: Option<crate::engine_api::GateTicket>, // SHIELD
) { // SHIELD
    let frames: Vec<(u64, WsOut)> = if BINDING_COUNT.load(Ordering::SeqCst) == 0 { // SHIELD
        frames // SHIELD
    } else { // SHIELD
        let mut binding = ws_binding().lock().unwrap(); // SHIELD
        frames // SHIELD
            .into_iter()
            .filter_map(|(id, out)| match binding.get_mut(&id) { // SHIELD
                Some((_, held)) => { // SHIELD
                    held.push((request, ticket.clone(), out)); // SHIELD
                    None // SHIELD
                } // SHIELD
                None => Some((id, out)), // SHIELD
            }) // SHIELD
            .collect() // SHIELD
    }; // SHIELD
    if !frames.is_empty() { // SHIELD
        ws_host_frames_now(request, frames, ticket); // SHIELD
    } // SHIELD
} // SHIELD

fn ws_host_frames_now( // SHIELD
    request: Option<crate::engine_api::RequestId>, // SHIELD
    frames: Vec<(u64, WsOut)>, // SHIELD
    ticket: Option<crate::engine_api::GateTicket>, // SHIELD
) { // SHIELD
    let Some(host) = ws_host() else { return }; // SHIELD
    let mut runs: Vec<(String, Vec<(u64, WsOut)>)> = Vec::new(); // SHIELD
    {
        let registry = ws_registry();
        let registry = registry.lock().unwrap();
        for (id, out) in frames {
            let Some(meta) = registry.metadata.get(&id) else { // SHIELD
                tracing::warn!(ws_id = id, "dropped a frame for a closed WebSocket");
                continue;
            };
            match runs.last_mut() { // SHIELD
                Some((cell, run)) if *cell == meta.scope => run.push((id, out)), // SHIELD
                _ => runs.push((meta.scope.clone(), vec![(id, out)])), // SHIELD
            } // SHIELD
        } // SHIELD
    } // SHIELD
    for (cell, frames) in runs { // SHIELD
        host(WsHostEvent::Frames { // SHIELD
            cell, // SHIELD
            request, // SHIELD
            frames, // SHIELD
            ticket: ticket.clone(), // SHIELD
        }); // SHIELD
    } // SHIELD
} // SHIELD
