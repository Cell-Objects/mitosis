// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

use crate::asyncrt;
use crate::holder::Application; // SHIELD
use crate::holder::Handle; // SHIELD
use crate::holder::Holder; // SHIELD
use crate::holder::IsolateId; // SHIELD
use crate::storage;
use anyhow::{anyhow, Context as _, Result};
use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, Weak}; // SHIELD
use std::time::{Duration, Instant};
use v8::{ValueDeserializerHelper, ValueSerializerHelper};

pub(crate) mod from_js; // SHIELD
pub(crate) mod input_gate_lifecycle;
mod json_cut; // SHIELD
pub(crate) mod facet_proofs; // SHIELD
mod facet_runs; // SHIELD
mod sections; // SHIELD
mod shared_classes; // SHIELD
pub(crate) mod turn_watch; // SHIELD
pub(crate) use turn_watch::platform_thread_cpu_nanos; // SHIELD
pub use turn_watch::every_object_stops; // SHIELD
pub use turn_watch::object_is_closed; // SHIELD
pub use turn_watch::object_stops; // SHIELD
pub use turn_watch::Instance; // SHIELD
pub use turn_watch::IsolateTurns; // SHIELD
pub(crate) use sections::transaction_runs; // SHIELD
pub(crate) use turn_watch::STOPPING; // SHIELD

#[doc(hidden)]
pub fn turn_is_cut() -> bool { // SHIELD
    turn_watch::is_cut() // SHIELD
} // SHIELD
use input_gate_lifecycle::{CrossEntryGateClaim, CrossEntryGateClaims};
use loader::{ // SHIELD
    loaded_worker_slot, loaded_worker_state, loader_props_bytes, take_loader_owner, Grants, // SHIELD
    LoaderOwner, LoaderState, // SHIELD
}; // SHIELD

pub(crate) use crate::engine_api::decode_durable_object_id;
pub(crate) use crate::engine_api::durable_object_id_for_name;
pub(crate) use crate::engine_api::durable_object_id_hex;
pub(crate) use crate::engine_api::durable_object_id_hmac;
pub(crate) use crate::engine_api::durable_object_id_key;
pub(crate) use crate::engine_api::fail_in_turn_error;
pub use crate::engine_api::failed_write_position;
pub use crate::engine_api::handler_budget;
pub(crate) use crate::engine_api::namespace_key_for; // SHIELD
pub use crate::engine_api::next_do_request_id;
pub use crate::engine_api::next_request_id;
pub use crate::engine_api::parse_request_id;
pub use crate::engine_api::request_id_string;
pub use crate::engine_api::CellOverloaded;
pub use crate::engine_api::Compat;
pub use crate::engine_api::GatedAnswer;
pub use crate::engine_api::HttpChunkStream;
pub use crate::engine_api::HttpResponse;
pub use crate::engine_api::HttpResponseWebSocket;
pub use crate::engine_api::ModuleSource;
pub use crate::engine_api::QueueBatch;
pub use crate::engine_api::QueueBinding;
pub use crate::engine_api::QueueContentType;
pub use crate::engine_api::QueueDispatchResult;
pub use crate::engine_api::QueueOutcome;
pub use crate::engine_api::QueueRetryBatch;
pub use crate::engine_api::QueueRetryMessage;
pub use crate::engine_api::RequestBody;
pub use crate::engine_api::RequestId;
pub use crate::engine_api::RpcData;
pub use crate::engine_api::RpcOutcome;
pub use crate::engine_api::WorkerConfigOptions;
pub use crate::engine_api::WorkflowBinding;
pub use crate::engine_api::WsTarget;
pub(crate) use crate::engine_api::BARE_NODE_BUILTINS;
use crate::host_channels::ask_facets; // SHIELD
pub(crate) use crate::host_channels::outbound_ws_tx;
use crate::host_channels::AskedSave; // SHIELD
pub use crate::host_channels::AssetCallReq;
pub use crate::host_channels::FacetReq;
pub use crate::host_channels::QueueDispatchReq;
pub use crate::host_channels::RpcCallReq;
pub use crate::host_channels::ServiceTarget; // SHIELD
pub use crate::host_channels::SvcCallReq;
pub use crate::host_channels::SvcRpcReq;
pub use crate::host_channels::Withdrawal; // SHIELD
pub(crate) use crate::host_channels::ASSET_CALL_TX;
pub(crate) use crate::host_channels::FACET_TX;
pub(crate) use crate::host_channels::GATE_TX;
use crate::host_channels::NO_FACETS; // SHIELD
pub(crate) use crate::host_channels::QUEUE_DISPATCH_TX;
pub(crate) use crate::host_channels::RPC_CALL_TX;
pub(crate) use crate::host_channels::SVC_CALL_TX;
pub(crate) use crate::host_channels::SVC_RPC_TX;
pub(crate) use crate::http_streams::encode_http_response;
pub(crate) use crate::http_streams::http_stream_read;
pub(crate) use crate::http_streams::http_stream_service;
pub(crate) use crate::http_streams::prepare_http_stream_tee;
pub use crate::http_streams::register_body_stream;
pub(crate) use crate::http_streams::response_stream_close;
pub(crate) use crate::http_streams::response_stream_write;
pub(crate) use crate::http_streams::retain_first_http_cleanup_panic;
pub(crate) use crate::http_streams::AnswerBodies; // SHIELD
pub(crate) use crate::http_streams::BodyEnd; // SHIELD
pub(crate) use crate::http_streams::BodyRef; // SHIELD
pub(crate) use crate::http_streams::HttpStreamActivityError;
pub(crate) use crate::http_streams::HttpStreamClaim;
pub(crate) use crate::http_streams::HttpStreamHold; // SHIELD
pub(crate) use crate::http_streams::HttpStreamService;
pub(crate) use crate::http_streams::HttpStreamSource;
pub(crate) use crate::http_streams::HttpTransferredStream;
pub(crate) use crate::http_streams::ReadLately; // SHIELD
pub(crate) use crate::http_streams::RequestAnswers; // SHIELD
pub use crate::http_streams::RequestBodyGuard;
pub(crate) use crate::http_streams::ResponseStreamWriter;
pub(crate) use crate::http_streams::HTTP_STREAM_DONE;
pub(crate) use crate::http_streams::HTTP_STREAM_REGISTRATION_CLOSED;

macro_rules! exc {
    ($tc:expr) => {
        $tc.exception()
            .map(|e| e.to_rust_string_lossy(&*$tc))
            .unwrap_or_else(|| "<none>".into())
    };
}

pub struct DoCallReq {
    pub caller: Option<RequestId>, // SHIELD
    pub cancel: Option<tokio::sync::oneshot::Receiver<Withdrawal>>, // SHIELD
    pub deliver_abort_to_handler: bool,
    pub scope: String,
    pub name: Option<String>,
    pub url: String,
    pub method: String,
    pub body: RequestBody,
    pub body_guard: RequestBodyGuard,
    pub headers: Vec<(String, String)>,
    pub reply: tokio::sync::oneshot::Sender<Result<HttpResponse>>,
    pub order: Option<CallOrder>,
}
static DO_CALL_TX: OnceLock<tokio::sync::mpsc::UnboundedSender<DoCallReq>> = OnceLock::new();

pub struct CallOrder {
    calls: Arc<Mutex<CallsMade>>, // SHIELD
    cell: String,
    seq: u64,
    wake: Arc<tokio::sync::Notify>, // SHIELD
}

#[derive(Default)]
#[doc(hidden)]
pub struct CallsMade { // SHIELD
    last_seq: u64, // SHIELD
    to: HashMap<String, BTreeMap<u64, CallMade>>, // SHIELD
} // SHIELD

impl CallsMade { // SHIELD
    fn of_object(id: u64) -> Self { // SHIELD
        Self { last_seq: id << 32, to: HashMap::new() } // SHIELD
    } // SHIELD
} // SHIELD

struct CallMade { // SHIELD
    way: Way, // SHIELD
    wake: Arc<tokio::sync::Notify>, // SHIELD
}

#[derive(Clone, Copy, PartialEq)]
pub enum Way {
    Made,
    Left,
    Here,
}

const COMES_WITHIN: Duration = Duration::from_secs(5); // SHIELD

impl CallOrder {
    fn before(&self) -> Option<Way> { // SHIELD
        let calls = self.calls.lock().unwrap(); // SHIELD
        let to = calls.to.get(&self.cell)?; // SHIELD
        to.get(&self.seq)?; // SHIELD
        let (_, before) = to.range(..self.seq).next_back()?; // SHIELD
        Some(before.way) // SHIELD
    } // SHIELD

    pub async fn wait_to_leave(&self) { // SHIELD
        while self.before() == Some(Way::Made) { // SHIELD
            self.wake.notified().await; // SHIELD
        }
    }

    pub async fn wait(&self) { // SHIELD
        let turn = async { // SHIELD
            while self.before().is_some() { // SHIELD
                self.wake.notified().await; // SHIELD
            } // SHIELD
        }; // SHIELD
        let mut turn = std::pin::pin!(turn); // SHIELD
        loop { // SHIELD
            asyncrt::select_biased! {
                "a call whose turn came goes before the others are given up"; // SHIELD
                () = turn.as_mut() => return, // SHIELD
                () = asyncrt::sleep(COMES_WITHIN) => self.give_up_the_absent(), // SHIELD
            } // SHIELD
        } // SHIELD
    } // SHIELD

    fn give_up_the_absent(&self) { // SHIELD
        let mut calls = self.calls.lock().unwrap(); // SHIELD
        let Some(to) = calls.to.get_mut(&self.cell) else { return }; // SHIELD
        let made = to.len(); // SHIELD
        to.retain(|seq, call| *seq >= self.seq || call.way != Way::Left); // SHIELD
        let given_up = made - to.len(); // SHIELD
        if given_up == 0 { // SHIELD
            return; // SHIELD
        } // SHIELD
        tracing::warn!(
            event = "call_order_given_up", // SHIELD
            cell = %self.cell, // SHIELD
            seq = self.seq, // SHIELD
            given_up, // SHIELD
            "calls that were made earlier have not come, and later ones go before them" // SHIELD
        ); // SHIELD
        for (_, call) in to.range(..=self.seq) { // SHIELD
            call.wake.notify_one(); // SHIELD
        } // SHIELD
    } // SHIELD

    pub fn is(&self, way: Way) { // SHIELD
        let mut calls = self.calls.lock().unwrap(); // SHIELD
        let Some(to) = calls.to.get_mut(&self.cell) else { return }; // SHIELD
        let Some(call) = to.get_mut(&self.seq) else { return }; // SHIELD
        if std::mem::replace(&mut call.way, way) == Way::Made { // SHIELD
            wake_next(to, self.seq); // SHIELD
        } // SHIELD
    } // SHIELD

    pub fn seq(&self) -> u64 { // SHIELD
        self.seq // SHIELD
    }
}

impl Drop for CallOrder {
    fn drop(&mut self) {
        let mut calls = self.calls.lock().unwrap(); // SHIELD
        let Some(to) = calls.to.get_mut(&self.cell) else { return }; // SHIELD
        to.remove(&self.seq); // SHIELD
        wake_next(to, self.seq); // SHIELD
        if to.is_empty() { // SHIELD
            calls.to.remove(&self.cell); // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

fn wake_next(to: &BTreeMap<u64, CallMade>, seq: u64) { // SHIELD
    if let Some((_, next)) = to.range(seq + 1..).next() { // SHIELD
        next.wake.notify_one(); // SHIELD
    }
}

#[doc(hidden)]
pub fn enter_call_order(caller: &IoContext, cell: &str) -> CallOrder { // SHIELD
    let calls = caller.calls_made.clone(); // SHIELD
    let wake = Arc::new(tokio::sync::Notify::new()); // SHIELD
    let mut made = calls.lock().unwrap(); // SHIELD
    made.last_seq += 1; // SHIELD
    let seq = made.last_seq; // SHIELD
    let call = CallMade { way: Way::Made, wake: wake.clone() }; // SHIELD
    made.to.entry(cell.to_string()).or_default().insert(seq, call); // SHIELD
    drop(made); // SHIELD
    CallOrder { calls, cell: cell.to_string(), seq, wake } // SHIELD
}

pub fn set_do_call_tx(tx: tokio::sync::mpsc::UnboundedSender<DoCallReq>) {
    let _ = DO_CALL_TX.set(tx);
}

pub(crate) fn observe_alarm(
    cell: &str,
    at_ms: Option<i64>,
) -> cellobjects_engine_logic::wake::AlarmSnapshot { // SHIELD
    storage::alarm_snapshot(cell).unwrap_or_else(|error| {
        tracing::warn!(%cell, %error, "alarm observation has no committed wake source");
        cellobjects_engine_logic::wake::AlarmSnapshot::without_wake(at_ms) // SHIELD
    })
}

fn announce_deferred_alarm(scope: &str) -> Result<()> { // SHIELD
    let Some((alarm, requests)) = storage::take_deferred_alarm(scope)? else { // SHIELD
        return Ok(());
    };
    for request in requests {
        crate::wake_entry::arm_through_host(scope, alarm, request); // SHIELD
    } // SHIELD
    Ok(()) // SHIELD
} // SHIELD

fn announce_arm(cell: &str, at_ms: i64, context: Option<Arc<IoContext>>) { // SHIELD
    let request = context.as_ref().and_then(|context| context.host_request()); // SHIELD
    crate::wake_entry::arm_through_host(cell, observe_alarm(cell, Some(at_ms)), request); // SHIELD
} // SHIELD

type CancelId = Handle<RequestId>; // SHIELD
type CallCancels = std::sync::Mutex<HashMap<CancelId, tokio::sync::oneshot::Sender<Withdrawal>>>; // SHIELD

static DO_CALL_CANCELS: OnceLock<CallCancels> = OnceLock::new(); // SHIELD
fn do_call_cancels() -> &'static CallCancels { // SHIELD
    DO_CALL_CANCELS.get_or_init(|| std::sync::Mutex::new(HashMap::new()))
}

fn cancellable_call( // SHIELD
    scope: &mut v8::PinScope,
) -> (
    RequestId,
    tokio::sync::oneshot::Receiver<Withdrawal>, // SHIELD
    DoCallCancelGuard, // SHIELD
) { // SHIELD
    let request = next_do_request_id(); // SHIELD
    let id = CancelId::new(isolate_holder(scope), request); // SHIELD
    let (cancel, cancelled) = tokio::sync::oneshot::channel(); // SHIELD
    do_call_cancels().lock().unwrap().insert(id, cancel); // SHIELD
    (request, cancelled, DoCallCancelGuard(Some(id))) // SHIELD
} // SHIELD

type SignalId = (Application, RequestId); // SHIELD

struct RpcSignal { // SHIELD
    source: Holder, // SHIELD
    state: RpcSignalState, // SHIELD
} // SHIELD

enum RpcSignalState {
    Live(LiveSignal), // SHIELD
    Aborted(SignalAbort), // SHIELD
} // SHIELD

#[derive(Default)]
struct LiveSignal { // SHIELD
    subscribers: HashMap<RequestId, tokio::sync::oneshot::Sender<Option<SignalAbort>>>, // SHIELD
    aborting: bool, // SHIELD
    released: bool, // SHIELD
} // SHIELD

#[derive(Clone)]
struct SignalAbort { // SHIELD
    reason: Vec<u8>, // SHIELD
    by: Option<(String, Option<storage::RootSaves>)>, // SHIELD
} // SHIELD

type SignalHearer = Option<(String, Arc<storage::Heard>)>; // SHIELD

impl SignalAbort { // SHIELD
    fn tell(self, hearer: &SignalHearer) -> Vec<u8> { // SHIELD
        if let (Some((room, saves)), Some((its_room, heard))) = (self.by, hearer) { // SHIELD
            if room == *its_room { // SHIELD
                let Some(saves) = saves else { return Vec::new() }; // SHIELD
                heard.hear(saves); // SHIELD
            } // SHIELD
        } // SHIELD
        self.reason // SHIELD
    } // SHIELD
} // SHIELD

fn signal_hearer(scope: &mut v8::PinScope, args: &v8::FunctionCallbackArguments) -> SignalHearer { // SHIELD
    let owner = storage::place_of(&args.get(1).to_rust_string_lossy(scope))?; // SHIELD
    Some((owner.root_scope, owner.heard?)) // SHIELD
} // SHIELD

fn settle_signal(signal: &SignalId, abort: Option<SignalAbort>) { // SHIELD
    let live = { // SHIELD
        let mut signals = rpc_signals().lock().unwrap();
        let Some(state) = signals.get_mut(signal).map(|signal| &mut signal.state) else { // SHIELD
            return; // SHIELD
        }; // SHIELD
        let RpcSignalState::Live(live) = state else { // SHIELD
            return; // SHIELD
        }; // SHIELD
        let live = std::mem::take(live); // SHIELD
        match &abort { // SHIELD
            _ if live.released => drop(signals.remove(signal)), // SHIELD
            Some(abort) => *state = RpcSignalState::Aborted(abort.clone()), // SHIELD
            None => { // SHIELD
                let subscribers = live.subscribers; // SHIELD
                *state = RpcSignalState::Live(LiveSignal { subscribers, ..Default::default() }); // SHIELD
                return; // SHIELD
            } // SHIELD
        } // SHIELD
        live // SHIELD
    }; // SHIELD
    for subscriber in live.subscribers.into_values() { // SHIELD
        let _ = subscriber.send(abort.clone()); // SHIELD
    } // SHIELD
}

static RPC_SIGNALS: OnceLock<std::sync::Mutex<HashMap<SignalId, RpcSignal>>> = OnceLock::new(); // SHIELD

fn rpc_signals() -> &'static std::sync::Mutex<HashMap<SignalId, RpcSignal>> { // SHIELD
    RPC_SIGNALS.get_or_init(|| std::sync::Mutex::new(HashMap::new()))
}

fn own_live_signal<'a>( // SHIELD
    signals: &'a mut HashMap<SignalId, RpcSignal>, // SHIELD
    signal: &SignalId, // SHIELD
    source: &Holder, // SHIELD
) -> Option<&'a mut LiveSignal> { // SHIELD
    match signals.get_mut(signal).filter(|signal| signal.source == *source) { // SHIELD
        Some(RpcSignal { state: RpcSignalState::Live(live), .. }) => Some(live), // SHIELD
        _ => None, // SHIELD
    } // SHIELD
} // SHIELD

fn rpc_signal(scope: &mut v8::PinScope, id: v8::Local<v8::Value>) -> Option<SignalId> { // SHIELD
    let id = parse_request_id(&id.to_rust_string_lossy(scope))?; // SHIELD
    Some((application(scope), id)) // SHIELD
} // SHIELD

struct RpcSignalSubscriptionGuard {
    signal: SignalId, // SHIELD
    subscription: RequestId,
}

impl Drop for RpcSignalSubscriptionGuard {
    fn drop(&mut self) {
        unsubscribe_rpc_signal(&self.signal, self.subscription); // SHIELD
    } // SHIELD
} // SHIELD

fn unsubscribe_rpc_signal(signal: &SignalId, subscription: RequestId) { // SHIELD
    let mut signals = rpc_signals().lock().unwrap();
    if let Some(RpcSignalState::Live(live)) = signals.get_mut(signal).map(|signal| &mut signal.state) { // SHIELD
        live.subscribers.remove(&subscription); // SHIELD
    }
}

fn attach_cancel_id(
    scope: &mut v8::PinScope,
    promise: v8::Local<v8::Value>,
    request_id: RequestId,
) {
    let Some(object) = promise.to_object(scope) else {
        return;
    };
    let key = v8::String::new(scope, "__cellobjectsCancelId").unwrap();
    let value = v8::String::new(scope, &request_id_string(request_id)).unwrap();
    object.set(scope, key.into(), value.into());
}

struct DoCallCancelGuard(Option<CancelId>); // SHIELD

impl DoCallCancelGuard {
    fn disarm(&mut self) {
        if let Some(request) = self.0.take() {
            do_call_cancels().lock().unwrap().remove(&request);
        }
    }

    fn keep_for_body(&mut self) -> Option<DoCallAbortKept> { // SHIELD
        self.0.take().map(DoCallAbortKept) // SHIELD
    } // SHIELD
} // SHIELD

struct DoCallAbortKept(CancelId); // SHIELD

impl Drop for DoCallAbortKept { // SHIELD
    fn drop(&mut self) {
        do_call_cancels().lock().unwrap().remove(&self.0);
    }
}

impl Drop for DoCallCancelGuard {
    fn drop(&mut self) {
        let Some(request) = self.0.take() else {
            return;
        };
        if let Some(cancel) = do_call_cancels().lock().unwrap().remove(&request) {
            let _ = cancel.send(Withdrawal::CallerGone); // SHIELD
        }
    }
}

static NEXT_TIMER_ID: AtomicU64 = AtomicU64::new(1);
type TimerCancels = std::sync::Mutex<HashMap<Handle, tokio::sync::oneshot::Sender<()>>>; // SHIELD
static TIMER_CANCELS: OnceLock<TimerCancels> = OnceLock::new(); // SHIELD
fn timer_cancels() -> &'static TimerCancels { // SHIELD
    TIMER_CANCELS.get_or_init(|| std::sync::Mutex::new(HashMap::new()))
}

struct TimerEntry(Handle); // SHIELD

impl Drop for TimerEntry { // SHIELD
    fn drop(&mut self) {
        timer_cancels().lock().unwrap().remove(&self.0); // SHIELD
    } // SHIELD
} // SHIELD

pub enum AlarmDispatch {
    Due,
}

type AlarmReply = tokio::sync::oneshot::Sender< // SHIELD
    Result<(cellobjects_engine_logic::wake::AlarmSnapshot, Option<AskedSave>)>, // SHIELD
>; // SHIELD

pub enum CellJob {
    Fetch {
        request_id: Option<RequestId>,
        scope: String,
        name: Option<String>,
        url: String,
        method: String,
        body: RequestBody,
        headers: Vec<(String, String)>,
        reply: tokio::sync::oneshot::Sender<Result<HttpResponse>>,
        order: Option<CallOrder>,
        facet: Option<FacetCall>, // SHIELD
    },
    Rpc {
        request_id: Option<RequestId>,
        facet: Option<FacetCall>, // SHIELD
        order: Option<CallOrder>,
        scope: String,
        name: Option<String>,
        method: String,
        args: RpcData,
        reply: tokio::sync::oneshot::Sender<Result<RpcOutcome>>,
    },
    Stub {
        scope: String,
        call: String, // SHIELD
        section: Option<cellobjects_engine_logic::gate::EventId>, // SHIELD
        calling: Calling, // SHIELD
        facet: Option<Arc<facet_runs::Run>>, // SHIELD
        order: Option<CallOrder>,
        reply: tokio::sync::oneshot::Sender<Result<RpcOutcome>>,
    },
    WsOpen {
        scope: String,
        ws_id: u64,
        facet_opening: Option<u64>,
        request_id: Option<RequestId>,
        protocol: String,
        reply: tokio::sync::oneshot::Sender<Result<Option<AskedSave>>>, // SHIELD
    },
    WsMessage {
        scope: String,
        ws_id: u64,
        facet_opening: Option<u64>,
        request_id: Option<RequestId>,
        data: WsIn,
        started: Option<tokio::sync::oneshot::Sender<()>>,
        reply: tokio::sync::oneshot::Sender<Result<WsDispatch>>,
    },
    WsClosed {
        scope: String,
        ws_id: u64,
        facet_opening: Option<u64>,
        request_id: Option<RequestId>,
        code: u16,
        reason: String,
        was_clean: bool,
        reply: tokio::sync::oneshot::Sender<Result<Option<AskedSave>>>, // SHIELD
    },
    Alarm {
        request_id: Option<RequestId>,
        scope: String,
        scheduled_ms: i64,
        claim: AlarmDispatch,
        engine_deaths: u32, // SHIELD
        time: Option<Duration>, // SHIELD
        reply: AlarmReply, // SHIELD
    },
}

impl CellJob {
    pub fn scope(&self) -> &str {
        match self {
            CellJob::Fetch { scope, .. }
            | CellJob::Rpc { scope, .. }
            | CellJob::Stub { scope, .. } // SHIELD
            | CellJob::WsOpen { scope, .. }
            | CellJob::WsMessage { scope, .. }
            | CellJob::WsClosed { scope, .. }
            | CellJob::Alarm { scope, .. } => scope,
        }
    }

    pub(crate) fn request_id(&self) -> Option<RequestId> {
        match self {
            CellJob::Fetch { request_id, .. } => *request_id,
            _ => None,
        }
    }

    pub(crate) fn is_queue_producer(&self) -> bool {
        matches!(self, CellJob::Rpc { scope, method, .. }
            if is_queue(scope) && method == "__queueSend") // SHIELD
    } // SHIELD

    fn facet(&self) -> Option<&Arc<facet_runs::Run>> { // SHIELD
        match self { // SHIELD
            CellJob::Fetch { facet, .. } | CellJob::Rpc { facet, .. } => { // SHIELD
                facet.as_ref().map(|call| &call.run) // SHIELD
            } // SHIELD
            CellJob::Stub { facet, .. } => facet.as_ref(), // SHIELD
            _ => None,
        }
    }

    pub(crate) fn visitor(&self) -> Visitor { // SHIELD
        let calling = match self { // SHIELD
            CellJob::Fetch { facet, .. } | CellJob::Rpc { facet, .. } => facet.as_ref().map(|call| &call.calling), // SHIELD
            CellJob::Stub { calling, .. } => Some(calling), // SHIELD
            _ => None, // SHIELD
        }; // SHIELD
        Visitor(calling.map(|calling| calling.open.clone()).unwrap_or_default()) // SHIELD
    } // SHIELD

    pub(crate) fn section(&self) -> Option<cellobjects_engine_logic::gate::EventId> { // SHIELD
        match self { // SHIELD
            CellJob::Stub { section, .. } => *section, // SHIELD
            _ => None, // SHIELD
        } // SHIELD
    }

    pub fn take_order(&mut self) -> Option<CallOrder> {
        match self {
            CellJob::Fetch { order, .. }
            | CellJob::Rpc { order, .. } // SHIELD
            | CellJob::Stub { order, .. } => order.take(), // SHIELD
            _ => None,
        }
    }

    pub fn fail(self, error: anyhow::Error) {
        match self {
            CellJob::Fetch { reply, .. } => drop(reply.send(Err(error))),
            CellJob::Rpc { reply, .. } | CellJob::Stub { reply, .. } => drop(reply.send(Err(error))), // SHIELD
            CellJob::WsOpen { reply, .. } => drop(reply.send(Err(error))),
            CellJob::WsMessage { reply, .. } => drop(reply.send(Err(error))),
            CellJob::WsClosed { reply, .. } => drop(reply.send(Err(error))),
            CellJob::Alarm { reply, .. } => drop(reply.send(Err(error))),
        }
    }
}

#[doc(hidden)]
pub mod websocket;
use crate::host_channels::GateRefusal;
use crate::reserved::RuntimeClass; // SHIELD
pub(crate) use websocket::WebSocketService;
pub use websocket::*;
use websocket::{
    ws_capture_begin, ws_capture_discard, ws_capture_flush_touched, ws_capture_release, ws_capture_set_promise, // SHIELD
    ws_capture_take, ws_close_request_sockets,
};

enum EgressGate {
    NoCell,
    Wrote(AskedSave, cellobjects_engine_logic::Channel, RaisedBy), // SHIELD
    ReadOnly( // SHIELD
        String, // SHIELD
        cellobjects_engine_logic::Channel, // SHIELD
        Option<u64>,
        Option<u64>, // SHIELD
        RaisedBy, // SHIELD
    ), // SHIELD
    Unpersisted(String),
    AfterWrites(String, tokio::sync::oneshot::Receiver<EgressGate>), // SHIELD
    Facet(Box<EgressGate>, String, u64, turn_watch::EventEnd), // SHIELD
} // SHIELD

struct RaisedBy { // SHIELD
    request: Option<RequestId>, // SHIELD
    end: turn_watch::EventEnd, // SHIELD
}

impl EgressGate {
    fn is_gated(&self) -> bool {
        !matches!(self, EgressGate::NoCell)
    }

    fn cell_scope(&self) -> Option<&str> {
        match self {
            EgressGate::NoCell | EgressGate::Unpersisted(_) => None,
            EgressGate::Wrote(save, ..) => Some(save.cell()), // SHIELD
            EgressGate::ReadOnly(cell, ..) // SHIELD
            | EgressGate::AfterWrites(cell, ..) => Some(cell), // SHIELD
            EgressGate::Facet(root, ..) => root.cell_scope(),
        }
    }
}

fn event_context(scope: &mut v8::PinScope) -> Arc<IoContext> {
    current_reaction_io_context(scope).unwrap_or_else(current_context)
}

fn holder(scope: &mut v8::PinScope) -> Holder { // SHIELD
    let isolate = Holder::isolate(actor_runtime_state(scope).isolate); // SHIELD
    let holder = event_context(scope).holder; // SHIELD
    if holder.shares_isolate(isolate) { // SHIELD
        holder // SHIELD
    } else { // SHIELD
        isolate // SHIELD
    } // SHIELD
} // SHIELD

fn handle(scope: &mut v8::PinScope, number: v8::Local<v8::Value>) -> Handle { // SHIELD
    let number = number.integer_value(scope).unwrap_or(0).max(0) as u64; // SHIELD
    Handle::new(holder(scope), number) // SHIELD
} // SHIELD

fn isolate_handle(scope: &mut v8::PinScope, number: v8::Local<v8::Value>) -> Handle { // SHIELD
    let number = number.integer_value(scope).unwrap_or(0).max(0) as u64; // SHIELD
    Handle::new(isolate_holder(scope), number) // SHIELD
} // SHIELD

fn isolate_holder(scope: &mut v8::PinScope) -> Holder { // SHIELD
    Holder::isolate(actor_runtime_state(scope).isolate) // SHIELD
} // SHIELD

fn running_instance(scope: &mut v8::PinScope) -> Option<Arc<Instance>> { // SHIELD
    let instance = event_context(scope).instance.clone()?; // SHIELD
    (instance.cut().is_none() && !instance.ended()).then_some(instance) // SHIELD
} // SHIELD

fn own_cell(scope: &mut v8::PinScope, named: v8::Local<v8::Value>) -> Option<String> { // SHIELD
    let named = named.to_rust_string_lossy(scope); // SHIELD
    running_instance(scope).is_some_and(|own| own.scope == named).then_some(named) // SHIELD
} // SHIELD

fn application(scope: &mut v8::PinScope) -> Application { // SHIELD
    actor_runtime_state(scope).application.clone() // SHIELD
} // SHIELD

fn body_named( // SHIELD
    scope: &mut v8::PinScope,
    number: v8::Local<v8::Value>, // SHIELD
    end: BodyEnd, // SHIELD
) -> Result<BodyRef, String> { // SHIELD
    let number = number.integer_value(scope).unwrap_or(0).max(0) as u64; // SHIELD
    http_stream_service().named(number, holder(scope), end) // SHIELD
} // SHIELD

fn answer_bodies(scope: &mut v8::PinScope) -> AnswerBodies { // SHIELD
    let context = event_context(scope);
    let request = context.instance.is_none().then(|| context.answers.clone()); // SHIELD
    AnswerBodies::of(http_stream_service(), holder(scope), request) // SHIELD
} // SHIELD

fn hand_on(scope: &mut v8::PinScope, body: BodyRef) -> Result<RequestBodyGuard, String> { // SHIELD
    let claim = event_context(scope).take_body_claim(body); // SHIELD
    http_stream_service()
        .hand_on(body, claim) // SHIELD
        .map(RequestBodyGuard::transferred) // SHIELD
}

#[derive(Clone)]
struct EgressFrame {
    storage: String,
    before: u64,
    root: Option<storage::RootGate>,
    end: turn_watch::EventEnd, // SHIELD
}

fn current_cell_event(context: &IoContext) -> Option<EgressFrame> {
    context.egress.lock().unwrap().last().cloned()
}

fn egress_gate_request(
    context: &IoContext,
    channel: cellobjects_engine_logic::Channel, // SHIELD
) -> EgressGate {
    let (gate, mut sampled) = tokio::sync::oneshot::channel(); // SHIELD
    with_egress_gate(context, channel, move |sample| { // SHIELD
        let _ = gate.send(sample); // SHIELD
    }); // SHIELD
    if let Ok(sample) = sampled.try_recv() { // SHIELD
        return sample;
    }
    let frame = current_cell_event(context).expect("only an object has writes to wait for"); // SHIELD
    let cell = frame.root.map_or(frame.storage, |root| root.cell); // SHIELD
    EgressGate::AfterWrites(cell, sampled) // SHIELD
} // SHIELD

fn with_egress_gate( // SHIELD
    context: &IoContext,
    channel: cellobjects_engine_logic::Channel, // SHIELD
    send: impl FnOnce(EgressGate) + Send + 'static, // SHIELD
) { // SHIELD
    let Some(frame) = current_cell_event(context) else {
        return send(EgressGate::NoCell); // SHIELD
    }; // SHIELD
    let request = context.host_request(); // SHIELD
    if !storage::has_writes_to_commit(&frame.storage) { // SHIELD
        return send(sample_egress_gate(frame, channel, request)); // SHIELD
    } // SHIELD
    let cell = frame.storage.clone(); // SHIELD
    let after = move || send(sample_egress_gate(frame, channel, request)); // SHIELD
    storage::after_writes(&cell, Box::new(after)); // SHIELD
} // SHIELD

fn sample_egress_gate( // SHIELD
    frame: EgressFrame, // SHIELD
    channel: cellobjects_engine_logic::Channel, // SHIELD
    request: Option<RequestId>, // SHIELD
) -> EgressGate {
    let (cell, before) = (frame.storage, frame.before);
    let by = RaisedBy { request, end: frame.end }; // SHIELD
    let sample = match storage::write_position(&cell) {
        Ok(sample) => sample,
        Err(error) => return EgressGate::Unpersisted(error.to_string()),
    };
    if let Some(root) = frame.root {
        return facet_egress_gate(&cell, root, channel, by); // SHIELD
    }
    let epoch = storage::activation_epoch(&cell);
    match sample.filter(|position| *position > before) {
        Some(position) => EgressGate::Wrote(storage::ask_proof(&cell, position), channel, by), // SHIELD
        None => {
            let observed = storage::observed_position(&cell, sample);
            EgressGate::ReadOnly(cell, channel, observed, epoch, by) // SHIELD
        }
    }
}


fn facet_egress_gate(
    facet: &str,
    root: storage::RootGate,
    channel: cellobjects_engine_logic::Channel, // SHIELD
    by: RaisedBy, // SHIELD
) -> EgressGate {
    if let Some(error) = storage::sql_critical_error(facet) {
        return EgressGate::Unpersisted(error);
    }
    let end = by.end.clone(); // SHIELD
    let gate = EgressGate::ReadOnly(
        root.cell,
        channel,
        root.heard.saves().observed, // SHIELD
        Some(root.epoch),
        by,
    );
    EgressGate::Facet(Box::new(gate), root.stream, root.epoch, end) // SHIELD
}

async fn egress_gate_verdict(gate: EgressGate) -> std::result::Result<(), GateRefusal> {
    let gate = match gate {
        EgressGate::AfterWrites(_, sampled) => sampled.await.map_err(|_| GateRefusal::Dropped)?, // SHIELD
        gate => gate, // SHIELD
    }; // SHIELD
    let EgressGate::Facet(root, stream, epoch, end) = gate else { // SHIELD
        return ask_egress_gate(gate).verdict().await; // SHIELD
    }; // SHIELD
    let room = root.cell_scope().expect("a facet's gate is its room's").to_string(); // SHIELD
    let own = facet_proofs::prove(&room, epoch, &stream, facet_proofs::Upto::Above).await; // SHIELD
    own.inspect_err(|why| end_refused(&end, &room, why))?; // SHIELD
    ask_egress_gate(*root).verdict().await // SHIELD
} // SHIELD

fn end_refused(end: &turn_watch::EventEnd, room: &str, why: &GateRefusal) { // SHIELD
    if is_unproven(why) || turn_watch::is_named_to_stop(room) { // SHIELD
        end.end_refused(); // SHIELD
    } // SHIELD
} // SHIELD

fn is_unproven(why: &GateRefusal) -> bool { // SHIELD
    match why { // SHIELD
        GateRefusal::Unproven(verdict) => *verdict != cellobjects_engine_logic::RequestError::RuntimeFailed, // SHIELD
        GateRefusal::Unpersisted(_) => true, // SHIELD
        GateRefusal::NoChannel | GateRefusal::Dropped => false, // SHIELD
    } // SHIELD
} // SHIELD

fn ask_egress_gate(gate: EgressGate) -> crate::host_channels::Held { // SHIELD
    use crate::host_channels::Held; // SHIELD
    let (cell, channel, save, observed, epoch, by) = match gate { // SHIELD
        EgressGate::NoCell => return Held::open(), // SHIELD
        EgressGate::Unpersisted(error) => { // SHIELD
            return Held::refused(GateRefusal::Unpersisted(error)); // SHIELD
        } // SHIELD
        EgressGate::Facet(..) | EgressGate::AfterWrites(..) => { // SHIELD
            let error = "nothing waited for its proof".to_string(); // SHIELD
            return Held::refused(GateRefusal::Unpersisted(error)); // SHIELD
        } // SHIELD
        EgressGate::Wrote(save, channel, by) => { // SHIELD
            (save.cell().to_string(), channel, Some(save.clone()), None, Some(save.epoch()), by) // SHIELD
        }
        EgressGate::ReadOnly(cell, channel, observed, epoch, by) => { // SHIELD
            (cell, channel, None, observed, epoch, by) // SHIELD
        } // SHIELD
    }; // SHIELD
    let ticket = crate::engine_api::GateTicket { // SHIELD
        channel, // SHIELD
        save, // SHIELD
        observed, // SHIELD
        epoch, // SHIELD
    }; // SHIELD
    let room = cell.clone(); // SHIELD
    let request = by.request; // SHIELD
    let first = move |why| { // SHIELD
        let why = GateRefusal::Unproven(why); // SHIELD
        end_refused(&by.end, &room, &why); // SHIELD
        if let Some(request) = by.request.filter(|_| is_unproven(&why)) { // SHIELD
            end_refused_object(request); // SHIELD
        } // SHIELD
    }; // SHIELD
    crate::host_channels::ask_gate(GATE_TX.get(), cell, request, ticket, Some(Box::new(first))) // SHIELD
}

async fn await_egress_gate(gate: EgressGate) -> std::result::Result<(), String> {
    egress_gate_verdict(gate).await.map_err(GateRefusal::words) // SHIELD
}

async fn gated_channel_send<T>(
    gate: EgressGate,
    channel: &'static OnceLock<tokio::sync::mpsc::UnboundedSender<T>>,
    request: T,
    missing: &'static str,
) -> std::result::Result<(), String> {
    crate::host_channels::send_after_gate(
        await_egress_gate(gate),
        || channel.get(),
        request,
        missing,
    )
    .await
}

static CELL_GATES: OnceLock<Mutex<HashMap<String, CellGate>>> = OnceLock::new();
static NEXT_GATE_EVENT: AtomicU64 = AtomicU64::new(1);
static NEXT_IO_CONTEXT_ID: AtomicU64 = AtomicU64::new(0);

fn allocate_io_context_id() -> u64 {
    NEXT_IO_CONTEXT_ID
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
            current.checked_add(1)
        })
        .unwrap_or_else(|_| panic!("the process exhausted its IoContext ids"))
        + 1
}

#[derive(Default)]
struct CellGate {
    gate: cellobjects_engine_logic::gate::InputGate, // SHIELD
    holders: HashMap<cellobjects_engine_logic::gate::EventId, GateHolder>, // SHIELD
    queued: HashMap<u64, u32>,
}

#[derive(Clone, Copy)]
struct Asked { // SHIELD
    kind: cellobjects_engine_logic::gate::Kind, // SHIELD
    by: Option<cellobjects_engine_logic::gate::EventId>, // SHIELD
    instance: u64, // SHIELD
} // SHIELD

struct GateHolder { // SHIELD
    owner: Option<u64>,
    instance: u64, // SHIELD
    _origin: Option<CrossEntryGateClaim>, // SHIELD
}

static GATE_ENGAGEMENTS: AtomicUsize = AtomicUsize::new(0);

fn cell_gates() -> &'static Mutex<HashMap<String, CellGate>> {
    CELL_GATES.get_or_init(|| Mutex::new(HashMap::new()))
}

impl CellGate {
    fn take(
        &mut self,
        event: cellobjects_engine_logic::gate::EventId, // SHIELD
        asked: Asked, // SHIELD
        owner: Option<u64>,
        origin: &mut Option<CrossEntryGateClaim>,
    ) -> bool {
        let Asked { kind, by, instance } = asked; // SHIELD
        let started = // SHIELD
            self.gate.start(event) || (!self.gate.waits(event) && self.gate.ask(event, kind, by)); // SHIELD
        if started { // SHIELD
            if owner.is_some() { // SHIELD
                GATE_ENGAGEMENTS.fetch_add(1, Ordering::Relaxed);
            }
            let _origin = origin.take(); // SHIELD
            self.holders.insert( // SHIELD
                event, // SHIELD
                GateHolder { // SHIELD
                    owner, // SHIELD
                    instance, // SHIELD
                    _origin, // SHIELD
                }, // SHIELD
            ); // SHIELD
        } // SHIELD
        started // SHIELD
    } // SHIELD

    fn end(&mut self, event: cellobjects_engine_logic::gate::EventId) -> Vec<GateHolder> { // SHIELD
        let ended = self.gate.end(event); // SHIELD
        let holders: Vec<GateHolder> = ended // SHIELD
            .iter() // SHIELD
            .filter_map(|section| self.holders.remove(section)) // SHIELD
            .collect(); // SHIELD
        let owned = holders.iter().filter(|holder| holder.owner.is_some()); // SHIELD
        GATE_ENGAGEMENTS.fetch_sub(owned.count(), Ordering::Relaxed); // SHIELD
        holders // SHIELD
    }

    fn is_unused(&self) -> bool {
        self.gate.is_unused() && self.queued.is_empty() // SHIELD
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum GateEngagement {
    Holds,
    Queued,
    None,
}

fn gate_engagement(cell: Option<&str>, context: &Arc<IoContext>) -> GateEngagement {
    if GATE_ENGAGEMENTS.load(Ordering::Relaxed) == 0 {
        return GateEngagement::None;
    }
    let Some(id) = context.continuation_id() else {
        return GateEngagement::None;
    };
    fn of(gate: &CellGate, id: u64) -> GateEngagement {
        if gate.holders.values().any(|holder| holder.owner == Some(id)) { // SHIELD
            GateEngagement::Holds
        } else if gate.queued.contains_key(&id) {
            GateEngagement::Queued
        } else {
            GateEngagement::None
        }
    }
    let gates = cell_gates().lock().unwrap();
    if let Some(gate) = cell.and_then(|cell| gates.get(cell)) {
        let engagement = of(gate, id);
        if engagement != GateEngagement::None {
            return engagement;
        }
    }
    let mut engagement = GateEngagement::None;
    for gate in gates.values() {
        match of(gate, id) {
            GateEngagement::Holds => return GateEngagement::Holds,
            GateEngagement::Queued => engagement = GateEngagement::Queued,
            GateEngagement::None => {}
        }
    }
    engagement
}

#[derive(Clone, Debug)]
pub struct GateFailure { // SHIELD
    why: String, // SHIELD
    pub(crate) stopping: bool, // SHIELD
    pub(crate) isolate_full: bool, // SHIELD
} // SHIELD

impl std::fmt::Display for GateFailure { // SHIELD
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.why) // SHIELD
    } // SHIELD
} // SHIELD

type GateOutcome = Result<(), GateFailure>; // SHIELD
type GateWake = tokio::sync::oneshot::Sender<GateOutcome>; // SHIELD

static GATE_WAITERS: OnceLock<Mutex<HashMap<String, Vec<GateWake>>>> = OnceLock::new();

fn gate_waiters() -> &'static Mutex<HashMap<String, Vec<GateWake>>> {
    GATE_WAITERS.get_or_init(|| Mutex::new(HashMap::new()))
}

pub fn cell_gate_wait(
    cell: &str,
    section: Option<cellobjects_engine_logic::gate::EventId>, // SHIELD
) -> Option<tokio::sync::oneshot::Receiver<Result<(), GateFailure>>> { // SHIELD
    let gates = cell_gates().lock().unwrap();
    if gates.get(cell).is_none_or(|gate| gate.gate.enters(section)) { // SHIELD
        return None;
    }
    let (wake, waiter) = tokio::sync::oneshot::channel();
    gate_waiters()
        .lock()
        .unwrap()
        .entry(cell.to_string())
        .or_default()
        .push(wake);
    drop(gates);
    Some(waiter)
}

enum CellGateAcquisition {
    Acquired,
    Waiting {
        gate: tokio::sync::oneshot::Receiver<GateOutcome>, // SHIELD
        retirement: tokio::sync::watch::Receiver<bool>,
    },
    Retired,
}

fn acquire_cell_gate(
    context: &IoContext,
    cell: &str,
    event: cellobjects_engine_logic::gate::EventId, // SHIELD
    asked: Asked, // SHIELD
    owner: Option<u64>,
    origin: &mut Option<CrossEntryGateClaim>,
) -> CellGateAcquisition {
    let mut claims = context.input_gates.lock().unwrap();
    if claims.retired {
        return CellGateAcquisition::Retired;
    }
    let mut gates = cell_gates().lock().unwrap();
    if gates
        .entry(cell.to_string())
        .or_default()
        .take(event, asked, owner, origin) // SHIELD
    {
        let previous = claims.held.insert(event, cell.to_string());
        assert!(previous.is_none(), "an input-gate event id was reused");
        tracing::info!(target: "cotrace::cell", ev = "cell.section.start", cell, section = event, kind = ?asked.kind, by = ?asked.by, ?owner); // SHIELD
        return CellGateAcquisition::Acquired;
    }
    let (wake, waiter) = tokio::sync::oneshot::channel();
    gate_waiters()
        .lock()
        .unwrap()
        .entry(cell.to_string())
        .or_default()
        .push(wake);
    let retirement = claims.retirement.subscribe();
    drop(gates);
    CellGateAcquisition::Waiting {
        gate: waiter,
        retirement,
    }
}

fn wake_gate_waiters(cell: &str, outcome: GateOutcome) { // SHIELD
    let waiters = gate_waiters().lock().unwrap().remove(cell);
    for wake in waiters.into_iter().flatten() {
        let _ = wake.send(outcome.clone());
    }
}

const ABANDONED_INPUT_GATE: &str = "the cell's critical section ended without releasing";
const RETIRED_INPUT_GATE: &str = "the cell event ended before it could acquire an input gate";
const ENDED_INSTANCE_BLOCK: &str = "the Durable Object was reset; this event's storage is closed"; // SHIELD

fn release_cell_gate(
    cell: &str,
    event: cellobjects_engine_logic::gate::EventId, // SHIELD
    outcome: GateOutcome, // SHIELD
) { // SHIELD
    let failed = outcome.as_ref().err().map(GateFailure::to_string); // SHIELD
    let holders = { // SHIELD
        let mut gates = cell_gates().lock().unwrap();
        let Some(gate) = gates.get_mut(cell) else {
            return;
        };
        let holders = gate.end(event); // SHIELD
        if holders.is_empty() { // SHIELD
            return;
        }
        if gate.is_unused() {
            gates.remove(cell);
        }
        holders
    };
    tracing::info!(target: "cotrace::cell", ev = "cell.section.end", cell, section = event, ?failed); // SHIELD
    drop(holders); // SHIELD
    wake_gate_waiters(cell, outcome);
}

fn abandon_context_input_gates(
    context: &IoContext,
) -> Vec<(String, cellobjects_engine_logic::gate::EventId)> { // SHIELD
    let claims = context.retire_input_gates();
    for (cell, event) in &claims {
        let holders = { // SHIELD
            let mut gates = cell_gates().lock().unwrap();
            let holders = gates // SHIELD
                .get_mut(cell)
                .map_or_else(Vec::new, |gate| gate.end(*event)); // SHIELD
            if gates.get(cell).is_some_and(CellGate::is_unused) { // SHIELD
                gates.remove(cell);
            }
            holders
        };
        let abandoned = !holders.is_empty(); // SHIELD
        drop(holders); // SHIELD
        if abandoned {
            tracing::info!(target: "cotrace::cell", ev = "cell.section.end", cell, section = event, failed = ABANDONED_INPUT_GATE); // SHIELD
            let of_cell = context.instance.as_ref().filter(|instance| instance.scope == *cell); // SHIELD
            let failure = GateFailure { // SHIELD
                why: ABANDONED_INPUT_GATE.to_string(), // SHIELD
                stopping: of_cell.is_some_and(|instance| instance.is_stopping()), // SHIELD
                isolate_full: false, // SHIELD
            }; // SHIELD
            wake_gate_waiters(cell, Err(failure)); // SHIELD
        }
    }
    claims
}

type PromiseMap = HashMap<u64, v8::Global<v8::PromiseResolver>>;

static CANCELLED_REQUESTS: OnceLock<Mutex<HashSet<RequestId>>> = OnceLock::new();

fn cancelled_requests() -> &'static Mutex<HashSet<RequestId>> {
    CANCELLED_REQUESTS.get_or_init(|| Mutex::new(HashSet::new()))
}

fn promise_store(scope: &mut v8::PinScope, id: u64, r: v8::Global<v8::PromiseResolver>) {
    actor_runtime_state(scope)
        .promises
        .lock()
        .unwrap()
        .insert(id, r);
}

fn resolve_res(tc: &mut v8::PinScope, id: u64, res: Result<asyncrt::OpOut, String>) {
    let g = match actor_runtime_state(tc).promises.lock().unwrap().remove(&id) {
        Some(g) => g,
        None => return,
    };
    let r = v8::Local::new(tc, g);
    match res {
        Ok(asyncrt::OpOut::Str(v)) => match v8::String::new(tc, &v) { // SHIELD
            Some(s) => { // SHIELD
                r.resolve(tc, s.into());
            }
            None => {
                let error = v8_strings::too_long(tc); // SHIELD
                r.reject(tc, error); // SHIELD
            } // SHIELD
        }, // SHIELD
        Ok(asyncrt::OpOut::Bytes(b)) => {
            let v = bytes_value(tc, b);
            r.resolve(tc, v);
        }
        Ok(asyncrt::OpOut::Heard(heard)) => { // SHIELD
            let s = v8::String::empty(tc); // SHIELD
            r.resolve(tc, s.into());
            drop(heard); // SHIELD
        }
        Err(e) => {
            let s = v8_strings::words(tc, &e); // SHIELD
            let ex = v8::Exception::error(tc, s);
            r.reject(tc, ex);
        }
    }
}

fn bytes_value<'s>(scope: &mut v8::PinScope<'s, '_>, bytes: Vec<u8>) -> v8::Local<'s, v8::Value> {
    let len = bytes.len();
    let buffer = array_buffer(scope, bytes); // SHIELD
    v8::Uint8Array::new(scope, buffer, 0, len).unwrap().into()
}

fn array_buffer<'s>(scope: &mut v8::PinScope<'s, '_>, bytes: Vec<u8>) -> v8::Local<'s, v8::ArrayBuffer> { // SHIELD
    let store = v8::ArrayBuffer::new_backing_store_from_vec(bytes).make_shared();
    let buffer = v8::ArrayBuffer::with_backing_store(scope, &store);
    end_code_of_too_many_bytes(scope); // SHIELD
    buffer // SHIELD
}

static PENDING_ABORTS: OnceLock<std::sync::Mutex<std::collections::HashSet<RequestId>>> =
    OnceLock::new();
static SHUTDOWN_ABORTS: OnceLock<std::sync::Mutex<std::collections::HashSet<RequestId>>> =
    OnceLock::new();
static PENDING_ABORT_COUNT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

fn pending_aborts() -> &'static std::sync::Mutex<std::collections::HashSet<RequestId>> {
    PENDING_ABORTS.get_or_init(Default::default)
}

fn shutdown_aborts() -> &'static std::sync::Mutex<std::collections::HashSet<RequestId>> {
    SHUTDOWN_ABORTS.get_or_init(Default::default)
}

fn event_ends() -> &'static std::sync::Mutex<std::collections::HashMap<RequestId, turn_watch::EventEnd>> { // SHIELD
    static EVENT_ENDS: OnceLock<std::sync::Mutex<std::collections::HashMap<RequestId, turn_watch::EventEnd>>> = // SHIELD
        OnceLock::new();
    EVENT_ENDS.get_or_init(Default::default) // SHIELD
} // SHIELD

fn ends_with(request_id: RequestId, end: turn_watch::EventEnd) { // SHIELD
    event_ends().lock().unwrap().insert(request_id, end.clone()); // SHIELD
    if shutdown_cancellation_pending(Some(request_id)) { // SHIELD
        end.stop_soon(); // SHIELD
    } // SHIELD
} // SHIELD

pub(crate) fn stop_event_soon(request_id: RequestId) { // SHIELD
    let end = event_ends().lock().unwrap().get(&request_id).cloned(); // SHIELD
    if let Some(end) = end {
        end.stop_soon(); // SHIELD
    } // SHIELD
} // SHIELD

fn end_refused_object(request_id: RequestId) { // SHIELD
    let end = event_ends().lock().unwrap().get(&request_id).cloned(); // SHIELD
    if let Some(end) = end {
        end.end_refused(); // SHIELD
    } // SHIELD
} // SHIELD

static DISCONNECT_SIGNALS: OnceLock<Mutex<HashSet<RequestId>>> = OnceLock::new(); // SHIELD
static DISCONNECT_SIGNAL_COUNT: AtomicUsize = AtomicUsize::new(0); // SHIELD

static REQUEST_NEWS: tokio::sync::Notify = tokio::sync::Notify::const_new(); // SHIELD

pub(crate) fn request_news() -> tokio::sync::futures::Notified<'static> { // SHIELD
    REQUEST_NEWS.notified() // SHIELD
} // SHIELD

static ABORT_NEWS: tokio::sync::Notify = tokio::sync::Notify::const_new(); // SHIELD

pub(crate) fn abort_news() -> tokio::sync::futures::Notified<'static> { // SHIELD
    ABORT_NEWS.notified() // SHIELD
} // SHIELD

fn disconnect_signals() -> &'static Mutex<HashSet<RequestId>> { // SHIELD
    DISCONNECT_SIGNALS.get_or_init(Default::default) // SHIELD
} // SHIELD

pub fn signal_disconnect(request_id: RequestId) { // SHIELD
    if disconnect_signals().lock().unwrap().insert(request_id) { // SHIELD
        DISCONNECT_SIGNAL_COUNT.fetch_add(1, Ordering::Relaxed); // SHIELD
    }
    REQUEST_NEWS.notify_waiters(); // SHIELD
} // SHIELD

fn hangup_pending(request_id: RequestId) -> bool { // SHIELD
    (DISCONNECT_SIGNAL_COUNT.load(Ordering::Relaxed) > 0 // SHIELD
        && disconnect_signals().lock().unwrap().contains(&request_id)) // SHIELD
        || (PENDING_ABORT_COUNT.load(Ordering::Relaxed) > 0 // SHIELD
            && pending_aborts().lock().unwrap().contains(&request_id)) // SHIELD
} // SHIELD

pub(crate) fn take_disconnect_signal(request_id: Option<RequestId>) -> bool { // SHIELD
    let Some(request_id) = request_id else {
        return false;
    };
    if DISCONNECT_SIGNAL_COUNT.load(Ordering::Relaxed) == 0 { // SHIELD
        return false;
    }
    if disconnect_signals().lock().unwrap().remove(&request_id) { // SHIELD
        DISCONNECT_SIGNAL_COUNT.fetch_sub(1, Ordering::Relaxed); // SHIELD
        return true;
    }
    false
}

pub fn abort_request(request_id: RequestId) {
    if pending_aborts().lock().unwrap().insert(request_id) {
        PENDING_ABORT_COUNT.fetch_add(1, Ordering::Relaxed);
    }
    REQUEST_NEWS.notify_waiters(); // SHIELD
    ABORT_NEWS.notify_waiters(); // SHIELD
}

pub fn abort_request_for_shutdown(request_id: RequestId) {
    shutdown_aborts().lock().unwrap().insert(request_id);
    abort_request(request_id);
}

pub(crate) fn clear_request_cancellation(request_id: RequestId) {
    event_ends().lock().unwrap().remove(&request_id); // SHIELD
    shutdown_aborts().lock().unwrap().remove(&request_id);
    clear_callers_cancellation(request_id); // SHIELD
} // SHIELD

fn clear_callers_cancellation(request_id: RequestId) { // SHIELD
    if shutdown_cancellation_pending(Some(request_id)) { // SHIELD
        return; // SHIELD
    } // SHIELD
    let _ = take_pending_abort(request_id);
    let _ = take_disconnect_signal(Some(request_id)); // SHIELD
    cancelled_requests().lock().unwrap().remove(&request_id);
}

pub(crate) fn shutdown_cancellation_pending(request_id: Option<RequestId>) -> bool { // SHIELD
    request_id.is_some_and(|request_id| shutdown_aborts().lock().unwrap().contains(&request_id)) // SHIELD
}

pub fn take_shutdown_cancellation(request_id: Option<RequestId>) -> bool {
    request_id.is_some_and(|request_id| shutdown_aborts().lock().unwrap().remove(&request_id))
}

fn take_pending_abort(request_id: RequestId) -> bool {
    if PENDING_ABORT_COUNT.load(Ordering::Relaxed) == 0 {
        return false;
    }
    if pending_aborts().lock().unwrap().remove(&request_id) {
        PENDING_ABORT_COUNT.fetch_sub(1, Ordering::Relaxed);
        return true;
    }
    false
}

pub(crate) fn cancellation_pending() -> bool { // SHIELD
    PENDING_ABORT_COUNT.load(Ordering::Relaxed) != 0 // SHIELD
}

pub fn take_request_cancellation(request_id: Option<RequestId>) -> bool {
    request_id.is_some_and(|request_id| {
        cancelled_requests().lock().unwrap().remove(&request_id) || take_pending_abort(request_id)
    })
}

fn resolved_promise<'s>(
    tc: &mut v8::PinScope<'s, '_>,
    value: v8::Local<'s, v8::Value>,
) -> Result<v8::Local<'s, v8::Promise>> {
    let resolver =
        v8::PromiseResolver::new(tc).ok_or_else(|| anyhow!("could not create event promise"))?;
    resolver.resolve(tc, value);
    Ok(resolver.get_promise(tc))
}

fn abort_incoming_request(tc: &mut v8::PinScope, request_id: RequestId) -> Result<bool> {
    let function = event_hook(tc, |hooks| &hooks.abort_incoming_request)?;
    let request_id = v8::String::new(tc, &request_id_string(request_id)).unwrap();
    let recv = v8::undefined(tc).into();
    let result = function
        .call(tc, recv, &[request_id.into()])
        .ok_or_else(|| anyhow!("__abortIncomingRequest threw"))?;
    Ok(result.boolean_value(tc))
}

fn request_signal_watched(tc: &mut v8::PinScope, request_id: RequestId) -> Result<bool> { // SHIELD
    let function = event_hook(tc, |hooks| &hooks.request_signal_watched)?; // SHIELD
    let request_id = v8::String::new(tc, &request_id_string(request_id)).unwrap();
    let recv = v8::undefined(tc).into();
    let result = function
        .call(tc, recv, &[request_id.into()])
        .ok_or_else(|| anyhow!("__requestSignalWatched threw"))?; // SHIELD
    Ok(result.boolean_value(tc))
}

fn reject_reason(tc: &mut v8::PinScope, p: v8::Local<v8::Promise>) -> String {
    let r = p.result(tc);
    let msg = r.to_rust_string_lossy(tc);
    let stk = r
        .to_object(tc)
        .and_then(|o| {
            let k = v8::String::new(tc, "stack")?;
            o.get(tc, k.into())
        })
        .map(|s| s.to_rust_string_lossy(tc))
        .unwrap_or_default();
    let tail = stk
        .lines()
        .skip(1)
        .take(3)
        .map(|l| l.trim())
        .collect::<Vec<_>>()
        .join(" <- ");
    if tail.is_empty() {
        msg
    } else {
        format!("{msg} [{tail}]")
    }
}

pub struct Engine;
impl Engine {
    pub fn init() {
        static INIT: std::sync::Once = std::sync::Once::new();
        INIT.call_once(|| {
            let platform = if cfg!(test) { // SHIELD
                v8::new_unprotected_default_platform(0, false) // SHIELD
            } else { // SHIELD
                v8::new_default_platform(0, false) // SHIELD
            }; // SHIELD
            v8::V8::initialize_platform(platform.make_shared()); // SHIELD
            let pages = array_buffers::limit().div_ceil(64 << 10); // SHIELD
            v8::V8::set_flags_from_string(&format!("--wasm-max-mem-pages={pages}")); // SHIELD
            v8::V8::initialize();
        });
    }
}

const ENTRY_MODULE_NAME: &str = "worker.js";

#[derive(Clone)]
pub struct QueueConsumerRegistration {
    pub script: String,
    pub config: crate::engine_api::QueueConsumerConfig, // SHIELD
}

type ResourceLimits = crate::WorkerInvocationLimits;

fn effective_resource_limits(
    configured: Option<ResourceLimits>,
    invocation: Option<ResourceLimits>,
) -> Option<ResourceLimits> {
    let lower = |configured: Option<u32>, invocation: Option<u32>| match (configured, invocation) {
        (Some(configured), Some(invocation)) => Some(configured.min(invocation)),
        (configured, invocation) => configured.or(invocation),
    };
    let limits = ResourceLimits {
        cpu_ms: lower(
            configured.and_then(|limits| limits.cpu_ms),
            invocation.and_then(|limits| limits.cpu_ms),
        ),
        sub_requests: lower(
            configured.and_then(|limits| limits.sub_requests),
            invocation.and_then(|limits| limits.sub_requests),
        ),
    };
    (limits.cpu_ms.is_some() || limits.sub_requests.is_some()).then_some(limits)
}

#[derive(Clone, Debug)]
pub struct ServiceBinding { // SHIELD
    pub name: String,
    pub script: String,
    pub entrypoint: Option<String>, // SHIELD
    pub props_json: String, // SHIELD
}

pub struct WorkerConfig {
    src: String,
    main_module_name: String,
    pub script_name: String,
    tenant: String, // SHIELD
    application: Application, // SHIELD
    grants: Option<Arc<Grants>>, // SHIELD
    do_classes: Vec<String>,
    bindings: Vec<(String, String)>,
    r2_bindings: Vec<(String, String)>,
    d1_bindings: Vec<(String, String)>,
    kv_bindings: Vec<(String, String)>,
    queue_bindings: Vec<QueueBinding>,
    pub(crate) queue_consumers: Vec<QueueConsumerRegistration>,
    declares_queue_consumer: bool,
    workflow_bindings: Vec<WorkflowBinding>,
    vars: Vec<(String, String)>,
    node: String,
    modules: Vec<(String, ModuleSource)>,
    compat: Compat,
    services: Vec<ServiceBinding>, // SHIELD
    asset_binding: Option<String>,
    loader_bindings: Vec<String>,
    d1_openers: Vec<String>, // SHIELD
    egress: EgressPolicy,
    loader_env: Option<Vec<u8>>, // SHIELD
    resource_limits: Option<ResourceLimits>,
    app_waits: crate::AppWaits, // SHIELD
    tail_reporting: bool,
    pub crons: Vec<String>,
    pub generation: crate::generation::GenerationId,
    imports: modules::ExternalImports, // SHIELD
    main_bytecode: modules::SharedCompilation, // SHIELD
    module_bytecode: Vec<modules::SharedCompilation>, // SHIELD
    start_optional: bool, // SHIELD
}

fn es_module_sources(modules: &[(String, ModuleSource)]) -> impl Iterator<Item = (&str, &str)> {
    modules.iter().filter_map(|(name, source)| match source {
        ModuleSource::EsModule(source) => Some((name.as_str(), source.as_str())),
        _ => None,
    })
}

#[derive(Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct TailLog {
    timestamp: i64,
    level: String,
    message: Vec<String>,
}

const TAIL_LOG_LIMIT_BYTES: usize = 256 * 1024;

#[derive(Default)]
struct TailLogCapture {
    records: Vec<TailLog>,
    serialized_bytes: usize,
    full: bool,
}

#[derive(Default)]
struct JsonByteCounter(usize);

impl std::io::Write for JsonByteCounter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 = self.0.saturating_add(bytes.len());
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn serialized_json_bytes(value: &impl serde::Serialize) -> usize {
    let mut counter = JsonByteCounter::default();
    serde_json::to_writer(&mut counter, value).expect("TailLog serialization is infallible");
    counter.0
}

impl WorkerConfig {
    pub fn new(options: WorkerConfigOptions) -> Self {
        let WorkerConfigOptions {
            src,
            script_name,
            tenant,
            do_classes,
            bindings,
            r2_bindings,
            d1_bindings,
            kv_bindings,
            queue_bindings,
            queue_consumers,
            workflow_bindings,
            vars,
            node,
            modules,
            compat,
        } = options;
        let mut imports = modules::scan_external_imports(&src); // SHIELD
        let mut module_bytecode = Vec::new(); // SHIELD
        for (_name, source) in es_module_sources(&modules) { // SHIELD
            for (spec, names) in modules::scan_external_imports(source) { // SHIELD
                imports.entry(spec).or_default().extend(names); // SHIELD
            } // SHIELD
            module_bytecode.push(Default::default()); // SHIELD
        } // SHIELD
        let declares_queue_consumer = !queue_consumers.is_empty();
        let queue_consumers = queue_consumers
            .into_iter()
            .map(|config| QueueConsumerRegistration {
                script: script_name.clone(),
                config,
            })
            .collect();
        Self {
            src,
            main_module_name: ENTRY_MODULE_NAME.to_string(),
            script_name,
            application: Application::from(tenant.as_str()), // SHIELD
            tenant, // SHIELD
            grants: None, // SHIELD
            do_classes,
            bindings,
            r2_bindings,
            d1_bindings,
            kv_bindings,
            queue_bindings,
            queue_consumers,
            declares_queue_consumer,
            workflow_bindings,
            vars,
            node,
            modules,
            compat,
            services: Vec::new(),
            asset_binding: None,
            loader_bindings: Vec::new(),
            d1_openers: Vec::new(), // SHIELD
            egress: EgressPolicy::Channel, // SHIELD
            loader_env: None,
            resource_limits: None,
            app_waits: crate::AppWaits::default(), // SHIELD
            tail_reporting: false,
            crons: Vec::new(),
            generation: 0,
            imports,
            main_bytecode: Default::default(), // SHIELD
            module_bytecode, // SHIELD
            start_optional: false, // SHIELD
        } // SHIELD
    } // SHIELD

    pub fn with_start_optional(mut self, optional: bool) -> Self { // SHIELD
        self.start_optional = optional; // SHIELD
        self // SHIELD
    } // SHIELD

    pub(crate) fn start_optional(&self) -> bool { // SHIELD
        self.start_optional // SHIELD
    }

    pub fn with_generation(mut self, generation: crate::generation::GenerationId) -> Self {
        self.generation = generation;
        self
    }

    fn into_dynamic_worker(mut self, loader: Application, grants: Grants) -> Self { // SHIELD
        self.grants = Some(Arc::new(grants)); // SHIELD
        self.application = loader; // SHIELD
        self
    }

    fn with_main_module_name(mut self, name: String) -> Self {
        self.main_module_name = name;
        self
    }

    fn with_tail_reporting(mut self, enabled: bool) -> Self {
        self.tail_reporting = enabled;
        self
    }
    pub fn with_crons(mut self, crons: Vec<String>) -> Self {
        self.crons = crons;
        self
    }

    pub fn with_loaders(mut self, bindings: Vec<String>) -> Self {
        self.loader_bindings = bindings;
        self
    }

    pub fn with_d1_openers(mut self, bindings: Vec<String>) -> Self { // SHIELD
        self.d1_openers = bindings; // SHIELD
        self
    }

    fn with_egress(mut self, egress: EgressPolicy) -> Self {
        self.egress = egress;
        self
    }

    fn with_resource_limits(mut self, limits: Option<ResourceLimits>) -> Self {
        self.resource_limits = limits;
        self
    }

    pub fn for_engine( // SHIELD
        self, // SHIELD
        limits: crate::WorkerInvocationLimits, // SHIELD
        waits: crate::AppWaits, // SHIELD
    ) -> Self { // SHIELD
        self.with_egress(EgressPolicy::Channel) // SHIELD
            .with_resource_limits(Some(limits)) // SHIELD
            .with_app_waits(waits) // SHIELD
    } // SHIELD

    fn with_app_waits(mut self, waits: crate::AppWaits) -> Self { // SHIELD
        self.app_waits = waits; // SHIELD
        self
    }

    fn with_loader_env(mut self, env: Option<Vec<u8>>) -> Self { // SHIELD
        self.loader_env = env;
        self
    }

    pub fn with_services(mut self, services: Vec<ServiceBinding>) -> Self { // SHIELD
        self.services = services;
        self
    }

    pub fn with_asset_binding(mut self, binding: Option<String>) -> Self {
        self.asset_binding = binding;
        self
    }
}

#[doc(hidden)]
pub struct CellStorage<'a> {
    pub path: &'a str,
    pub epoch: u64,
    pub replicated_wake: bool,
    pub vfs: Option<&'a str>,
}

pub struct Worker {
    inner: Option<WorkerIsolate>,
}

pub struct WorkerIsolate {
    isolate: v8::SharedIsolate,
    runtime_state: Arc<ActorRuntimeState>,
    realm: Realm,
    heap: Arc<HeapLimitState>, // SHIELD
    compat: Compat,
    loader_owner: LoaderOwner,
    cells: storage::Cells,
}

struct Realm {
    context: v8::Global<v8::Context>,
    fetch: v8::Global<v8::Function>,
}

struct Held {
    _cells: storage::Installed, // SHIELD
    _context: CurrentGuard, // SHIELD
} // SHIELD

impl Held { // SHIELD
    fn new(cells: &storage::Cells) -> Self { // SHIELD
        Self { _cells: cells.install(), _context: CurrentGuard::none() } // SHIELD
    } // SHIELD
} // SHIELD

impl WorkerIsolate {
    fn lock(&self) -> (v8::Locker<'_>, Held) { // SHIELD
        (self.isolate.lock(), Held::new(&self.cells)) // SHIELD
    }

    fn realm<'s>(&self, hs: &mut v8::PinScope<'s, '_, ()>) -> Entered<'s> {
        Entered {
            context: v8::Local::new(hs, &self.realm.context),
            fetch: v8::Local::new(hs, &self.realm.fetch),
        }
    }
}

struct Entered<'s> {
    context: v8::Local<'s, v8::Context>,
    fetch: v8::Local<'s, v8::Function>,
}

impl std::ops::Deref for Worker {
    type Target = WorkerIsolate;

    fn deref(&self) -> &Self::Target {
        self.inner.as_ref().expect("Worker isolate unavailable")
    }
}

impl std::ops::DerefMut for Worker {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.inner.as_mut().expect("Worker isolate unavailable")
    }
}

const DEFAULT_V8_HEAP_LIMIT_BYTES: usize = 128 * 1024 * 1024;

const MOST_LIMITS: usize = 8; // SHIELD

const LARGEST_GROWTH: usize = 1792 * 1024 * 1024; // SHIELD

static ROOMS: Mutex<Rooms> = Mutex::new(Rooms { promised: 0, asked: 0, served: 0 }); // SHIELD

struct Rooms { // SHIELD
    promised: usize, // SHIELD
    asked: u64, // SHIELD
    served: u64, // SHIELD
} // SHIELD

impl Rooms { // SHIELD
    fn a_moment_later(rooms: MutexGuard<'static, Rooms>) -> MutexGuard<'static, Rooms> { // SHIELD
        drop(rooms); // SHIELD
        tokio::task::block_in_place(|| std::thread::sleep(Duration::from_millis(20))); // SHIELD
        ROOMS.lock().unwrap() // SHIELD
    } // SHIELD
} // SHIELD

const LONGEST_WAIT_FOR_ROOM: Duration = Duration::from_secs(60); // SHIELD

const FULL_SHARE: f64 = 0.9; // SHIELD

pub(crate) const HEAP_GC_NUDGE_INTERVAL: Duration = Duration::from_secs(1); // SHIELD

pub(crate) enum Memory { // SHIELD
    Fine, // SHIELD
    NotLooked, // SHIELD
    Full { most: bool }, // SHIELD
} // SHIELD

pub(crate) fn full_isolate(cell: Option<&str>) -> anyhow::Error { // SHIELD
    turn_watch::Cut::FullIsolate.error(cell) // SHIELD
} // SHIELD

struct HeapLimitState {
    excessively_exceeded: AtomicBool,
    room: AtomicUsize, // SHIELD
    in_advance: AtomicBool, // SHIELD
    isolate: ThisIsolate, // SHIELD
    limit: usize,
    bytes: Arc<array_buffers::Bytes>, // SHIELD
    first: Mutex<Holds>, // SHIELD
    last_gc_nudge: Mutex<Option<Instant>>,
    runtime: Arc<ActorRuntimeState>, // SHIELD
    loading: AtomicBool, // SHIELD
} // SHIELD

struct ThisIsolate(v8::UnsafeRawIsolatePtr); // SHIELD

unsafe impl Send for ThisIsolate {} // SHIELD
unsafe impl Sync for ThisIsolate {} // SHIELD

impl Drop for HeapLimitState { // SHIELD
    fn drop(&mut self) {
        self.give_room_back(); // SHIELD
    } // SHIELD
} // SHIELD

impl HeapLimitState {
    fn to_blame_at(&self, now: Holds) -> Holds { // SHIELD
        let first = *self.first.lock().unwrap(); // SHIELD
        let at = |now: usize, first: usize, limit: usize| { // SHIELD
            let fits = ((limit as f64 * FULL_SHARE) as usize).saturating_sub(first); // SHIELD
            now + fits.min(limit / 2) // SHIELD
        }; // SHIELD
        Holds { heap: at(now.heap, first.heap, self.limit), bytes: at(now.bytes, first.bytes, self.bytes.limit) } // SHIELD
    } // SHIELD

    fn take_room(&self, in_advance: bool) { // SHIELD
        let most = LARGEST_GROWTH.max(self.limit.saturating_mul(MOST_LIMITS - 1)); // SHIELD
        let mut rooms = ROOMS.lock().unwrap(); // SHIELD
        let me = rooms.asked; // SHIELD
        rooms.asked += 1; // SHIELD
        while rooms.served != me { // SHIELD
            rooms = Rooms::a_moment_later(rooms); // SHIELD
        } // SHIELD
        let began = Instant::now(); // SHIELD
        let room = loop { // SHIELD
            let left = crate::memory::left_bytes().map_or(usize::MAX, |left| left / 4 * 3); // SHIELD
            let room = left.saturating_sub(rooms.promised).min(most); // SHIELD
            let least = self.limit.saturating_mul(2); // SHIELD
            if room == most || rooms.promised == 0 { // SHIELD
                break room.max(least); // SHIELD
            } // SHIELD
            if began.elapsed() > LONGEST_WAIT_FOR_ROOM { // SHIELD
                break if in_advance { 0 } else { room.max(least) }; // SHIELD
            } // SHIELD
            rooms = Rooms::a_moment_later(rooms); // SHIELD
        }; // SHIELD
        rooms.served += 1; // SHIELD
        rooms.promised += room; // SHIELD
        self.room.store(room, Ordering::Relaxed); // SHIELD
        self.in_advance.store(in_advance && room != 0, Ordering::Relaxed); // SHIELD
    } // SHIELD

    fn give_room_back(&self) { // SHIELD
        self.in_advance.store(false, Ordering::Relaxed); // SHIELD
        let room = self.room.swap(0, Ordering::Relaxed); // SHIELD
        if room != 0 { // SHIELD
            ROOMS.lock().unwrap().promised -= room; // SHIELD
        } // SHIELD
    } // SHIELD

    fn take_room_in_advance(&self) { // SHIELD
        if self.room.load(Ordering::Relaxed) == 0 { // SHIELD
            self.take_room(true); // SHIELD
        } // SHIELD
    } // SHIELD

    fn end_advance(&self) { // SHIELD
        if self.in_advance.load(Ordering::Relaxed) { // SHIELD
            self.give_room_back(); // SHIELD
        } // SHIELD
    } // SHIELD

    fn due_for_gc_nudge(&self) -> bool {
        let Ok(mut last) = self.last_gc_nudge.lock() else {
            return false;
        };
        let now = Instant::now();
        if last.is_some_and(|at| now.duration_since(at) < HEAP_GC_NUDGE_INTERVAL) {
            return false;
        }
        *last = Some(now);
        true
    }
}

#[derive(Clone, Debug, PartialEq)]
struct OutboundBroker {
    generation: crate::generation::GenerationId,
    target: ServiceTarget, // SHIELD
}

#[derive(Clone, Default, PartialEq)]
enum EgressPolicy {
    Deny,
    #[default]
    Channel,
    Broker(OutboundBroker),
}

#[derive(Default)]
struct ActorRuntimeState {
    isolate: IsolateId, // SHIELD
    application: Application, // SHIELD
    grants: Option<Arc<Grants>>, // SHIELD
    socket_ids: websocket::SocketIds, // SHIELD
    promises: std::sync::Mutex<PromiseMap>,
    termination: std::sync::Mutex<Option<ExecutionTermination>>,
    turns: turn_watch::Turns, // SHIELD
    io_contexts: std::sync::Mutex<HashMap<u64, Weak<IoContext>>>,
    held_origins: Mutex<HeldOrigins>, // SHIELD
    ws_capture_touched: Mutex<Vec<Weak<IoContext>>>,
    tcp: tcp::Sockets, // SHIELD
    egress: EgressPolicy,
    resource_limits: Option<ResourceLimits>,
    app_waits: crate::AppWaits, // SHIELD
    tail_reporting: bool,
    script_name: String,
    event_hooks: OnceLock<EventHooks>,
    internals: OnceLock<v8::Global<v8::Object>>,
}

impl ActorRuntimeState {
    fn whose_code(&self) -> (&str, &str) { // SHIELD
        match &self.grants { // SHIELD
            Some(grants) => (&grants.script, &grants.name), // SHIELD
            None => (&self.script_name, ""), // SHIELD
        } // SHIELD
    } // SHIELD
}

struct EventHooks {
    begin_event: v8::Global<v8::Function>,
    end_event: v8::Global<v8::Function>,
    advance_io_time: v8::Global<v8::Function>,
    abort_incoming_request: v8::Global<v8::Function>,
    request_signal_watched: v8::Global<v8::Function>, // SHIELD
}

fn event_hook<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    pick: fn(&EventHooks) -> &v8::Global<v8::Function>,
) -> Result<v8::Local<'s, v8::Function>> {
    let state = actor_runtime_state(scope);
    let hooks = state
        .event_hooks
        .get()
        .ok_or_else(|| anyhow!("event hooks are not installed"))?;
    Ok(v8::Local::new(scope, pick(hooks)))
}

fn advance_io_time(scope: &mut v8::PinScope) -> i64 {
    let timestamp_ms = unix_now_ms();
    let hook = event_hook(scope, |hooks| &hooks.advance_io_time)
        .expect("the isolate clock hook is installed");
    let timestamp = v8::Number::new(scope, timestamp_ms as f64);
    let recv = v8::undefined(scope).into();
    hook.call(scope, recv, &[timestamp.into()])
        .expect("the isolate clock hook cannot throw");
    timestamp_ms
}

impl ActorRuntimeState {
    fn io_context(&self, id: u64) -> Option<Arc<IoContext>> {
        let mut contexts = self.io_contexts.lock().unwrap();
        let context = contexts.get(&id)?.upgrade();
        if context.is_none() {
            contexts.remove(&id);
        }
        context
    }
}

fn termination_error(message: String) -> anyhow::Error { // SHIELD
    if message.starts_with("Worker exceeded CPU limit of ") { // SHIELD
        return anyhow::Error::new(crate::engine_api::CpuLimitExceeded(message)); // SHIELD
    } // SHIELD
    if message == turn_watch::WORKER_MEMORY { // SHIELD
        return anyhow::Error::new(crate::engine_api::MemoryLimitExceeded(message)); // SHIELD
    } // SHIELD
    anyhow!(message) // SHIELD
}

struct ExecutionTermination {
    error: String,
    actor_scope: Option<String>,
    context_id: Option<u64>,
}

fn finish_terminated_actor_event(scope: &mut v8::PinScope, context: &IoContext) {
    finish_retired_input_gate_context(scope, context);
}

fn finish_retired_input_gate_context(scope: &mut v8::PinScope, context: &IoContext) {
    context.force_retire_cross_entry_gates();
    let _ = abandon_context_input_gates(context);
    let context_id = context.continuation_id().unwrap_or_default();
    retire_input_gate_js_context(scope, context_id);
}

fn retire_input_gate_js_context(scope: &mut v8::PinScope, context_id: u64) {
    let context_id = v8::String::new(scope, &context_id.to_string()).unwrap();
    let _ = call_whole(scope, "__retireInputGateContext", &[context_id.into()]); // SHIELD
    if scope.get_microtasks_policy() == v8::MicrotasksPolicy::Auto && !turn_watch::is_cut() { // SHIELD
        scope.perform_microtask_checkpoint(); // SHIELD
    } // SHIELD
} // SHIELD

fn call_whole<'s>( // SHIELD
    tc: &mut v8::PinScope<'s, '_>,
    name: &str,
    args: &[v8::Local<'s, v8::Value>], // SHIELD
) -> Option<v8::Local<'s, v8::Value>> {
    let function = internal_function(tc, name).ok()?; // SHIELD
    let receiver = v8::undefined(tc).into();
    let state = actor_runtime_state(tc);
    let policy = tc.get_microtasks_policy(); // SHIELD
    tc.set_microtasks_policy(v8::MicrotasksPolicy::Explicit); // SHIELD
    let answer = turn_watch::cut_waits(tc, &state, |tc| function.call(tc, receiver, args)); // SHIELD
    tc.set_microtasks_policy(policy); // SHIELD
    answer // SHIELD
} // SHIELD

const NO_FETCH_HANDLER: &str = "() => {
    const error = new Error('Handler does not export a fetch() function.');
    error.stack = String(error);
    throw error;
}"; // SHIELD for lines 2114-2118

const EXPORTS_A_HANDLER: &str = "(exports) => Object.values(exports).some((value) => \
    typeof value === 'function' || ['fetch', 'queue', 'scheduled'].some((name) => \
    typeof value[name] === 'function'))"; // SHIELD for lines 2120-2122

fn compile_fn<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    src: &str,
) -> Result<v8::Local<'s, v8::Function>> {
    let value = run_internal_snippet(scope, &format!("return {src};"))
        .ok_or_else(|| anyhow!("compile shim: {src}"))?;
    value
        .try_into()
        .map_err(|_| anyhow!("shim is not a function: {src}"))
}

fn handler_of<'s>( // SHIELD
    scope: &mut v8::PinScope<'s, '_>,
    default: v8::Local<'s, v8::Object>, // SHIELD
    handler: v8::Local<'s, v8::Value>, // SHIELD
) -> Result<v8::Local<'s, v8::Function>> {
    let bind = internal_function(scope, "__bindHandler")?; // SHIELD
    let undefined = v8::undefined(scope).into();
    bind.call(scope, undefined, &[handler, default.into()]) // SHIELD
        .and_then(|bound| bound.try_into().ok()) // SHIELD
        .ok_or_else(|| anyhow!("a handler of the default export cannot be bound")) // SHIELD
}

fn cell_registry_has(scope: &mut v8::PinScope, registry: &str, name: &str) -> Result<bool> {
    let cell = cell_state(scope)?;
    let registry_key = v8::String::new(scope, registry).unwrap();
    let registry_obj = cell
        .get(scope, registry_key.into())
        .and_then(|value| value.to_object(scope))
        .ok_or_else(|| anyhow!("missing __cell.{registry} registry"))?;
    let name_key = v8::String::new(scope, name).unwrap();
    Ok(registry_obj
        .has_own_property(scope, name_key.into())
        .unwrap_or(false))
}

fn take_execution_termination_in_context(
    scope: &mut v8::PinScope,
    context: Option<&IoContext>,
) -> Option<anyhow::Error> {
    let state = scope.get_slot::<Arc<ActorRuntimeState>>().cloned();
    let termination = state
        .as_ref()
        .and_then(|state| state.termination.lock().ok()?.take());
    let is_terminating = scope.is_execution_terminating();
    if termination.is_some() || is_terminating {
        scope.cancel_terminate_execution();
    }
    if let Some(termination) = termination {
        if termination.actor_scope.is_some() {
            if let Some(context_id) = termination.context_id {
                if let Some(context) = state
                    .as_ref()
                    .and_then(|state| state.io_context(context_id))
                {
                    finish_terminated_actor_event(scope, &context);
                }
            } else if let Some(context) = context {
                finish_terminated_actor_event(scope, context);
            } else {
                finish_terminated_actor_event(scope, &current_context());
            }
            if let Some(state) = state.as_ref().filter(|state| turn_watch::cut(state).is_some()) { // SHIELD
                take_cut(scope, state); // SHIELD
                watch_what_follows(scope, |_| ()); // SHIELD
                turn_watch::charge_others(state); // SHIELD
            } // SHIELD
        } // SHIELD
        return Some(termination_error(termination.error)); // SHIELD
    }
    is_terminating.then(|| anyhow!("JavaScript execution was terminated"))
}

fn take_execution_termination(scope: &mut v8::PinScope) -> Option<anyhow::Error> {
    take_execution_termination_in_context(scope, None)
}

extern "C" fn near_heap_limit(
    data: *mut std::ffi::c_void,
    current_heap_limit: usize,
    _initial_heap_limit: usize,
) -> usize {
    let state = unsafe { &*(data as *const HeapLimitState) };
    let in_advance = state.in_advance.swap(false, Ordering::Relaxed); // SHIELD
    let has_room = !in_advance && state.room.load(Ordering::Relaxed) != 0; // SHIELD
    let mut isolate = state.isolate.0; // SHIELD
    let isolate = unsafe { v8::Isolate::ref_from_raw_isolate_ptr_mut_unchecked(&mut isolate) }; // SHIELD
    if !state.bytes.was_refused() { // SHIELD
        let raised = state.excessively_exceeded.swap(true, Ordering::Relaxed); // SHIELD
        turn_watch::fills_the_isolate(&state.runtime); // SHIELD
        if has_room { // SHIELD
            turn_watch::end_engine_for_memory(&state.runtime, state.limit, current_heap_limit); // SHIELD
        } // SHIELD
        if raised { // SHIELD
            end_code_of_a_full_heap(state, Holds::of(isolate, state)); // SHIELD
        } // SHIELD
    } else if has_room { // SHIELD
        return current_heap_limit + 1; // SHIELD
    } // SHIELD
    isolate.thread_safe_handle().request_interrupt(look_at_room, data); // SHIELD
    if !in_advance { // SHIELD
        state.take_room(false); // SHIELD
    } // SHIELD
    let most = state.limit.saturating_add(state.room.load(Ordering::Relaxed)); // SHIELD
    most.max(current_heap_limit.saturating_add(state.limit)) // SHIELD
} // SHIELD

unsafe extern "C" fn look_at_room(mut isolate: v8::UnsafeRawIsolatePtr, data: *mut std::ffi::c_void) { // SHIELD
    let (state, isolate) = unsafe { // SHIELD
        (&*(data as *const HeapLimitState), v8::Isolate::ref_from_raw_isolate_ptr_mut_unchecked(&mut isolate)) // SHIELD
    }; // SHIELD
    if state.room.load(Ordering::Relaxed) == 0 || state.in_advance.load(Ordering::Relaxed) { // SHIELD
        return;
    }
    isolate.low_memory_notification();
    let holds = Holds::of(isolate, state); // SHIELD
    if holds.heap > state.limit * 2 { // SHIELD
        end_code_of_a_full_heap(state, holds); // SHIELD
    } // SHIELD
    if holds.heap > state.limit && !state.excessively_exceeded.swap(true, Ordering::Relaxed) { // SHIELD
        turn_watch::fills_the_isolate(&state.runtime); // SHIELD
    } // SHIELD
    let times = if state.excessively_exceeded.load(Ordering::Relaxed) { 2 } else { 1 }; // SHIELD
    set_limit(isolate, state, state.limit * times); // SHIELD
} // SHIELD

fn end_code_of_a_full_heap(state: &HeapLimitState, holds: Holds) { // SHIELD
    if let Ok(mut last) = state.last_gc_nudge.lock() { // SHIELD
        *last = None; // SHIELD
    } // SHIELD
    turn_watch::out_of_memory(&state.runtime, state.loading.load(Ordering::Relaxed), holds); // SHIELD
} // SHIELD

fn set_limit(isolate: &mut v8::Isolate, state: &HeapLimitState, limit: usize) { // SHIELD
    state.give_room_back(); // SHIELD
    let data = std::ptr::from_ref(state) as *mut std::ffi::c_void; // SHIELD
    isolate.remove_near_heap_limit_callback(near_heap_limit, limit); // SHIELD
    isolate.add_near_heap_limit_callback(near_heap_limit, data); // SHIELD
}

#[derive(Clone, Copy, Default)]
struct Holds { // SHIELD
    heap: usize, // SHIELD
    bytes: usize,
}

impl Holds {
    fn of(isolate: &mut v8::Isolate, state: &HeapLimitState) -> Self { // SHIELD
        Self { heap: isolate.get_heap_statistics().used_heap_size(), bytes: bytes_held(isolate, state) } // SHIELD
    } // SHIELD
} // SHIELD

fn bytes_held(isolate: &mut v8::Isolate, state: &HeapLimitState) -> usize { // SHIELD
    let counted = isolate.adjust_amount_of_external_allocated_memory(0).max(0) as usize; // SHIELD
    counted.max(state.bytes.used.load(Ordering::Relaxed)) // SHIELD
} // SHIELD

fn share_of_bytes(isolate: &mut v8::Isolate, state: &HeapLimitState) -> f64 { // SHIELD
    bytes_held(isolate, state) as f64 / state.bytes.limit as f64 // SHIELD
} // SHIELD

fn memory_share(isolate: &mut v8::Isolate, state: &HeapLimitState) -> f64 { // SHIELD
    let heap = isolate.get_heap_statistics().used_heap_size() as f64 / state.limit as f64; // SHIELD
    heap.max(share_of_bytes(isolate, state)) // SHIELD
} // SHIELD

fn look_at_bytes(scope: &mut v8::PinScope) { // SHIELD
    let Some(state) = scope.get_slot::<Arc<HeapLimitState>>().cloned() else { return }; // SHIELD
    let full = share_of_bytes(scope, &state) >= FULL_SHARE; // SHIELD
    if full && !state.excessively_exceeded.swap(true, Ordering::Relaxed) { // SHIELD
        turn_watch::fills_the_isolate(&state.runtime); // SHIELD
    } // SHIELD
} // SHIELD

fn end_code_of_too_many_bytes(scope: &mut v8::PinScope) { // SHIELD
    let Some(state) = scope.get_slot::<Arc<HeapLimitState>>().cloned() else { return }; // SHIELD
    if share_of_bytes(scope, &state) > 2.0 { // SHIELD
        scope.low_memory_notification(); // SHIELD
        if share_of_bytes(scope, &state) > 2.0 { // SHIELD
            end_code_of_a_full_heap(&state, Holds::of(scope, &state)); // SHIELD
        } // SHIELD
    } // SHIELD
}

fn v8_heap_limit_bytes() -> usize {
    crate::env_vars::positive::<usize>("CELLOBJECTS_V8_HEAP_LIMIT_MB")
        .expect("validated CELLOBJECTS_V8_HEAP_LIMIT_MB")
        .map(|megabytes| {
            megabytes
                .checked_mul(1024 * 1024)
                .expect("validated CELLOBJECTS_V8_HEAP_LIMIT_MB range")
        })
        .unwrap_or(DEFAULT_V8_HEAP_LIMIT_BYTES)
}

impl Drop for WorkerIsolate {
    fn drop(&mut self) {
        let loaded_children = take_loader_owner(&self.loader_owner);
        let limit = self.heap.limit; // SHIELD
        {
            let (mut locker, _cells) = self.lock();
            locker.remove_near_heap_limit_callback(near_heap_limit, limit);
        }
        drop(loaded_children);
    }
}

pub enum Answer {
    Fetch(tokio::sync::oneshot::Sender<Result<HttpResponse>>),
    Rpc(tokio::sync::oneshot::Sender<Result<Vec<u8>>>),
    Queue(
        tokio::sync::oneshot::Sender<Result<QueueDispatchResult>>,
        v8::Global<v8::Object>, // SHIELD
    ),
    CellRpc(tokio::sync::oneshot::Sender<Result<RpcOutcome>>),
    WsMessage(tokio::sync::oneshot::Sender<Result<WsDispatch>>),
    Ack(tokio::sync::oneshot::Sender<Result<Option<AskedSave>>>), // SHIELD
    Alarm(AlarmReply), // SHIELD
}

struct TailReportState {
    reply: tokio::sync::oneshot::Sender<String>,
    script_name: String,
    event_timestamp: i64,
    url: String,
    method: String,
    headers: serde_json::Map<String, serde_json::Value>,
    response_status: Option<u16>,
    failure: Option<TailException>,
}

#[derive(serde::Serialize)]
struct TailException {
    timestamp: i64,
    name: &'static str,
    message: String,
}

impl TailException {
    fn new(message: String) -> Self {
        Self {
            timestamp: crate::telemetry::now_unix_us() / 1_000,
            name: "Error",
            message,
        }
    }
}

fn tail_request_headers(
    headers: &[(String, String)],
) -> serde_json::Map<String, serde_json::Value> {
    let mut normalized = serde_json::Map::new();
    for (name, value) in headers {
        match normalized.entry(name.to_ascii_lowercase()) {
            serde_json::map::Entry::Vacant(entry) => {
                entry.insert(serde_json::Value::String(value.clone()));
            }
            serde_json::map::Entry::Occupied(mut entry) => {
                let serde_json::Value::String(joined) = entry.get_mut() else {
                    unreachable!("tail request headers contain only strings");
                };
                joined.push_str(", ");
                joined.push_str(value);
            }
        }
    }
    normalized
}

impl TailReportState {
    fn record_failure(&mut self, message: String) {
        self.failure = Some(TailException::new(message));
    }

    fn finish(self, context: &IoContext) {
        let outcome = if self.failure.is_some() {
            "exception"
        } else {
            "ok"
        };
        let exceptions: Vec<_> = self.failure.into_iter().collect();
        let event = serde_json::json!([{
            "scriptName": self.script_name,
            "event": {
                "request": {
                    "cf": {},
                    "headers": self.headers,
                    "method": self.method,
                    "url": self.url,
                },
                "response": self.response_status.map(|status| serde_json::json!({
                    "status": status,
                })),
            },
            "eventTimestamp": self.event_timestamp,
            "logs": context.take_tail_logs(),
            "exceptions": exceptions,
            "outcome": outcome,
        }]);
        let _ = self.reply.send(event.to_string());
    }
}

impl Answer {
    fn fail(self, error: anyhow::Error) {
        match self {
            Answer::Fetch(reply) => drop(reply.send(Err(error))),
            Answer::Rpc(reply) => drop(reply.send(Err(error))), // SHIELD
            Answer::Queue(reply, _) => drop(reply.send(Err(error))), // SHIELD
            Answer::CellRpc(reply) => drop(reply.send(Err(error))), // SHIELD
            Answer::WsMessage(reply) => drop(reply.send(Err(error))), // SHIELD
            Answer::Ack(reply) => drop(reply.send(Err(error))), // SHIELD
            Answer::Alarm(reply) => drop(reply.send(Err(error))),
        }
    }
}

pub struct InFlight {
    promise: v8::Global<v8::Promise>,
    context: Arc<IoContext>,
    scope: Option<String>,
    writes_before: Option<u64>,
    request_id: Option<RequestId>,
    active_request_id: Option<RequestId>,
    reply: Option<Answer>,
    background: Option<v8::Global<v8::Promise>>,
    completed_cell_event: bool,
    ops: std::collections::HashSet<u64>,
    io_context_ops: std::collections::HashMap<u64, asyncrt::OpLifetime>, // SHIELD
    unrefed_ops: std::collections::HashSet<u64>,
    facet_events: std::collections::HashSet<u64>, // SHIELD
    alarm: Option<Arc<AlarmClaim>>, // SHIELD
    failed_alarm: Option<(AlarmReply, anyhow::Error)>, // SHIELD
    alarm_time: Option<turn_watch::Armed>, // SHIELD
    ended: bool, // SHIELD
    started: Instant,
    tail_report: Option<TailReportState>,
    runtime_state: turn_watch::Held, // SHIELD
}

impl InFlight {
    fn answer_settled<'s>(
        &mut self,
        tc: &mut v8::PinScope<'s, '_>,
        value: v8::Local<'s, v8::Value>,
    ) {
        let Some(reply) = self.reply.take() else {
            return;
        };
        self.alarm_time = None; // SHIELD
        if let Some(error) = self.scope.as_deref().and_then(storage::sql_critical_error) {
            let _ = end_event_context(tc);
            self.context.seal_wait_until();
            self.fail_reply(reply, anyhow!(error)); // SHIELD
            return;
        }
        self.completed_cell_event = self.scope.is_some();
        let background = match reply { // SHIELD
            Answer::Fetch(reply) => {
                let read = self.gate_positions().and_then(|positions| {
                    match read_response(tc, self.context.holder, value) { // SHIELD
                        Ok(mut response) => {
                            (response.write_position, response.observed_position) = positions; // SHIELD
                            Ok(response)
                        }
                        Err(error) => Err(fail_in_turn_error(error, positions)), // SHIELD
                    } // SHIELD
                });
                if let Some(report) = &mut self.tail_report {
                    match &read {
                        Ok(response) => report.response_status = Some(response.status),
                        Err(error) => report.record_failure(format!("{error:#}")),
                    }
                }
                send_and_end(tc, reply, read)
            }
            Answer::Rpc(reply) => {
                let read =
                    view_bytes(value).ok_or_else(|| anyhow!("entrypoint RPC answered non-bytes"));
                if read.as_ref().is_ok_and(|answer| answer.first() == Some(&0)) { // SHIELD
                    self.context.breaks_off(); // SHIELD
                } // SHIELD
                send_and_end(tc, reply, read) // SHIELD
            }
            Answer::Queue(reply, _) => { // SHIELD
                let read = read_queue_result(tc, value);
                if read.as_ref().is_ok_and(|read| read.outcome == QueueOutcome::Exception) { // SHIELD
                    self.context.breaks_off(); // SHIELD
                } // SHIELD
                send_and_end(tc, reply, read) // SHIELD
            }
            Answer::CellRpc(reply) => {
                let outcome = self
                    .gate_positions()
                    .map(|(write_position, observed_position)| RpcOutcome {
                        data: rpc_data_ret(tc, value),
                        write_position,
                        observed_position,
                    });
                send_and_end(tc, reply, outcome) // SHIELD
            }
            Answer::WsMessage(reply) => {
                let frames = ws_capture_take();
                let dispatch = match self.gate_positions() {
                    Ok((write_position, observed_position)) => Ok(WsDispatch {
                        frames,
                        write_position,
                        observed_position,
                    }),
                    Err(error) => {
                        frames.discard();
                        Err(error)
                    }
                };
                send_and_end(tc, reply, dispatch)
            }
            Answer::Ack(reply) => send_and_end(tc, reply, self.write_delta()),
            Answer::Alarm(reply) => {
                self.settle_alarm(true, false);
                let write = self.write_delta(); // SHIELD
                let alarm = match self.scope.as_deref() { // SHIELD
                    Some(cell) => storage::alarm_snapshot(cell).context(AlarmUnread), // SHIELD
                    None => Ok(cellobjects_engine_logic::wake::AlarmSnapshot::without_wake( // SHIELD
                        None, // SHIELD
                    )), // SHIELD
                }; // SHIELD
                send_and_end(tc, reply, write.and_then(|write| Ok((alarm?, write)))) // SHIELD
            } // SHIELD
        }; // SHIELD
        self.background = background;
    }

    fn write_delta(&self) -> Result<Option<AskedSave>> { // SHIELD
        self.gate_positions().map(|(write, _)| write)
    }

    fn gate_positions(&self) -> Result<(Option<AskedSave>, Option<u64>)> { // SHIELD
        match self.scope.as_deref() {
            Some(scope) => { // SHIELD
                announce_deferred_alarm(scope)?; // SHIELD
                gate_positions(scope, self.writes_before) // SHIELD
            } // SHIELD
            None => Ok((None, None)),
        }
    }

    fn fail(&mut self, error: anyhow::Error) {
        self.alarm_time = None; // SHIELD
        self.context.breaks_off(); // SHIELD
        if let Some(report) = &mut self.tail_report {
            report.record_failure(format!("{error:#}"));
        }
        if let Some(reply) = self.reply.take() {
            if matches!(&reply, Answer::WsMessage(_)) {
                ws_capture_discard(&self.context);
            }
            self.fail_reply(reply, error); // SHIELD
        } // SHIELD
    } // SHIELD

    fn fail_reply(&mut self, reply: Answer, error: anyhow::Error) { // SHIELD
        match reply { // SHIELD
            Answer::Alarm(reply) if self.alarm.is_some() => { // SHIELD
                self.failed_alarm = Some((reply, error)); // SHIELD
            } // SHIELD
            reply => reply.fail(error), // SHIELD
        }
    }

    fn fail_in_turn(&mut self, error: anyhow::Error) {
        if self.reply.is_none() { // SHIELD
            let _ = self.scope.as_deref().map(announce_deferred_alarm); // SHIELD
            return self.fail(error); // SHIELD
        } // SHIELD
        let error = match self.gate_positions() {
            Ok(positions) => fail_in_turn_error(error, positions),
            Err(sample) => sample,
        };
        self.fail(error);
    }

    fn fail_cancelled(&mut self, error: anyhow::Error) {
        if self.reply.is_none() { // SHIELD
            return self.fail_in_turn(error); // SHIELD
        } // SHIELD
        let error = match self.write_delta() {
            Ok(write_position) => fail_in_turn_error(error, (write_position, None)),
            Err(sample) => sample,
        };
        self.fail(error);
    }

    fn alarm_ran_out(&mut self) { // SHIELD
        if let Some(claim) = &self.alarm { // SHIELD
            claim.ran_out.store(true, Ordering::Release); // SHIELD
        }
    }

    fn kind(&self) -> &'static str {
        match &self.reply { // SHIELD
            Some(Answer::Fetch(_)) => "fetch", // SHIELD
            Some(Answer::Rpc(_) | Answer::CellRpc(_)) => "rpc", // SHIELD
            Some(Answer::Queue(..)) => "queue", // SHIELD
            Some(Answer::Alarm(_)) => "alarm", // SHIELD
            Some(Answer::WsMessage(_) | Answer::Ack(_)) => "websocket", // SHIELD
            None => "background", // SHIELD
        } // SHIELD
    } // SHIELD

    pub(crate) fn cut_while_it_waited(&self) -> bool { // SHIELD
        (self.reply.is_some() || self.background.is_some() || !self.ops.is_empty()) // SHIELD
            && self.cut_from_outside().is_some() // SHIELD
    } // SHIELD

    fn cut_from_outside(&self) -> Option<turn_watch::Cut> { // SHIELD
        let instance = self.context.instance.as_ref(); // SHIELD
        instance // SHIELD
            .and_then(|instance| instance.cut().cloned()) // SHIELD
            .or_else(|| turn_watch::is_given_up(&self.runtime_state).then_some(turn_watch::Cut::FullIsolate)) // SHIELD
    } // SHIELD

    pub(crate) fn is_answered_elsewhere(&self) -> bool { // SHIELD
        (self.reply.is_some() || self.background.is_some()) // SHIELD
            && self.context.answered_elsewhere.load(Ordering::Acquire) // SHIELD
    }

    fn settle_alarm(&mut self, ok: bool, counts_against_limit: bool) {
        if let (Some(scope), Some(claim)) = (self.scope.as_deref(), self.alarm.take()) { // SHIELD
            claim.settle(scope, ok, counts_against_limit); // SHIELD
        }
    }

    pub fn owes_alarm(&self) -> bool {
        self.failed_alarm.is_some() // SHIELD
    }

    pub fn finished(&self) -> bool {
        self.retired()
            && !self.has_refed_ops()
            && !self
                .context
                .is_kept_or_closes(|lifetime| lifetime != asyncrt::OpLifetime::Unrefed) // SHIELD
    }

    pub(crate) fn has_refed_ops(&self) -> bool {
        self.ops != self.unrefed_ops
    }

    fn retired(&self) -> bool {
        self.reply.is_none()
            && self.background.is_none()
            && !self.holds_gate()
            && self.context.retire_without_cross_entry_gate()
    }

    pub(crate) fn finish_tail_report(&mut self) {
        if let Some(report) = self.tail_report.take() {
            report.finish(&self.context);
        }
    }

    pub fn remaining(&self, deadline: Option<Instant>) -> Option<Option<Duration>> { // SHIELD
        self.reply
            .is_some()
            .then(|| deadline.map(|deadline| deadline.saturating_duration_since(Instant::now()))) // SHIELD
    } // SHIELD

    pub(crate) fn started(&self) -> Instant { // SHIELD
        self.started // SHIELD
    } // SHIELD

    pub(crate) fn was_ended(&self) -> bool { // SHIELD
        self.ended // SHIELD
    } // SHIELD

    pub fn time_out(&mut self, why: String) { // SHIELD
        self.ended = true; // SHIELD
        for event in self.facet_events.drain() { // SHIELD
            self.ops.remove(&event); // SHIELD
        } // SHIELD
        self.alarm_ran_out(); // SHIELD
        self.fail(anyhow!(why)); // SHIELD
    } // SHIELD

    pub(crate) fn has_background(&self) -> bool { // SHIELD
        self.background.is_some()
    }

    fn cut_background(&mut self, why: String) { // SHIELD
        tracing::warn!(
            event = "wait_until_cut", // SHIELD
            failure = %why, // SHIELD
            "waitUntil work ran past its limit after the answer and was cut" // SHIELD
        ); // SHIELD
        self.retire_background_for_shutdown(); // SHIELD
    } // SHIELD

    pub(crate) fn awaits_queue_run(&self) -> bool { // SHIELD
        matches!(&self.reply, Some(Answer::Queue(..))) // SHIELD
    } // SHIELD

    fn answer_cut_queue(&mut self, scope: &mut v8::PinScope, why: String) { // SHIELD
        let Some(Answer::Queue(reply, settlement)) = self // SHIELD
            .reply // SHIELD
            .take_if(|reply| matches!(reply, Answer::Queue(..))) // SHIELD
        else { // SHIELD
            return; // SHIELD
        }; // SHIELD
        self.context.breaks_off(); // SHIELD
        let settlement = v8::Local::new(scope, &settlement); // SHIELD
        let answer = cut_queue_result(scope, settlement, why); // SHIELD
        drop(reply.send(answer)); // SHIELD
    }

    pub fn stuck(&mut self) {
        self.ended = true; // SHIELD
        self.alarm_ran_out(); // SHIELD
        self.fail(anyhow!(WAITS_ON_NOTHING)); // SHIELD
        self.background = None;
        self.context.seal_wait_until();
    }

    pub fn hung(&mut self) { // SHIELD
        self.fail(anyhow!(HUNG)); // SHIELD
        self.background = None;
        self.context.seal_wait_until();
    }

    pub(crate) fn has_pending_events(&self) -> bool {
        self.context.has_pending_events()
    }

    pub fn answered(&self) -> bool {
        self.reply.is_none()
    }

    pub(crate) fn keeps_native_ops(&self) -> bool {
        self.reply.is_some()
            || self.completed_cell_event
            || !self.facet_events.is_empty() // SHIELD
            || self.keeps_native_ops_after_disconnect()
            || self.serves_a_connection_or_closes() // SHIELD
    } // SHIELD

    fn serves_a_connection_or_closes(&self) -> bool { // SHIELD
        use asyncrt::OpLifetime::{Invocation, IoContext}; // SHIELD
        !self.io_context_ops.is_empty()
            || self.wrote_last() // SHIELD
            || self // SHIELD
                .context // SHIELD
                .is_kept_or_closes(|lifetime| matches!(lifetime, IoContext | Invocation)) // SHIELD
    } // SHIELD

    fn wrote_last(&self) -> bool { // SHIELD
        let stays = |instance: &Arc<Instance>| !instance.is_stopping(); // SHIELD
        self.context.instance.as_ref().is_some_and(stays) // SHIELD
            && self.runtime_state.tcp.wrote_last(self.context.continuation_id()) // SHIELD
    } // SHIELD

    pub(crate) fn is_left_over(&self) -> bool { // SHIELD
        !self.ops.is_empty() && !self.owes_alarm() && !self.keeps_native_ops() // SHIELD
    }

    fn keeps_native_ops_after_disconnect(&self) -> bool {
        self.background.is_some()
            || self.engages_gate()
            || self.context.has_cross_entry_gate_claim()
    }

    pub(crate) fn finish_cross_entry_gates(&self) {
        if self.retired() {
            self.context.close_sockets();
        }
    }

    fn engages_gate(&self) -> bool {
        gate_engagement(self.scope.as_deref(), &self.context) != GateEngagement::None
    }

    fn holds_gate(&self) -> bool {
        gate_engagement(self.scope.as_deref(), &self.context) == GateEngagement::Holds
    }

    pub(crate) fn held_back(&self) -> bool { // SHIELD
        sections::holds_back(self) // SHIELD
    } // SHIELD

    pub(crate) fn hangup_held_back(&self) -> bool { // SHIELD
        sections::holds_back_hangup(self) // SHIELD
    }

    pub fn cancellable(&self) -> bool {
        self.reply.is_some() && self.request_id.is_some()
    }

    pub fn request_id(&self) -> Option<RequestId> {
        self.request_id
    }

    pub fn abandon(&mut self) {
        self.context.seal_wait_until();
        self.context.fail_open_bodies(); // SHIELD
        self.io_context_ops.clear();
        self.unrefed_ops.clear();
        self.facet_events.clear(); // SHIELD
        let handed = self.context.close_handed_ops();
        if self.ops.is_empty() && handed.is_empty() {
            return;
        }
        let mut promises = self.runtime_state.promises.lock().unwrap();
        for id in self.ops.drain() {
            promises.remove(&id);
        }
        for (id, _, _) in handed {
            promises.remove(&id);
        }
    }

    pub(crate) fn io_context(&self) -> &Arc<IoContext> {
        &self.context
    }

    fn hand_op(
        &mut self,
        owner: u64,
        id: u64,
        future: asyncrt::OpFuture,
        lifetime: asyncrt::OpLifetime,
    ) {
        hand_to_owner(&self.runtime_state, owner, id, future, lifetime); // SHIELD
    } // SHIELD

    pub(crate) fn takes_operations(&self) -> bool { // SHIELD
        self.scope.is_none() && self.context.accepts_handed_ops() // SHIELD
    }

    pub(crate) fn take_handed_ops(&mut self) -> Vec<Op> {
        if !self.context.has_handed_ops() {
            return Vec::new();
        }
        let handed = self.context.take_handed_ops();
        let mut ops = Vec::with_capacity(handed.len());
        for (id, future, lifetime) in handed {
            self.own_op(id, lifetime); // SHIELD
            ops.push((id, future));
        }
        ops
    }

    fn own_op(&mut self, id: u64, lifetime: asyncrt::OpLifetime) { // SHIELD
        self.ops.insert(id);
        let _ = match lifetime { // SHIELD
            asyncrt::OpLifetime::Handler => true, // SHIELD
            asyncrt::OpLifetime::IoContext | asyncrt::OpLifetime::Invocation => { // SHIELD
                self.io_context_ops.insert(id, lifetime).is_none() // SHIELD
            } // SHIELD
            asyncrt::OpLifetime::Unrefed => self.unrefed_ops.insert(id), // SHIELD
            asyncrt::OpLifetime::FacetEvent => self.facet_events.insert(id), // SHIELD
        }; // SHIELD
    } // SHIELD

    pub(crate) fn only_facets_run(&self) -> bool { // SHIELD
        !self.facet_events.is_empty() // SHIELD
            && self.ops.len() == self.facet_events.len() + self.unrefed_ops.len() // SHIELD
    } // SHIELD

    pub(crate) fn facet_event_over(&mut self, op: u64) -> bool { // SHIELD
        self.facet_events.remove(&op) && self.ops.remove(&op) // SHIELD
    }

    fn retire_background_for_shutdown(&mut self) {
        self.background = None;
        self.context.breaks_off(); // SHIELD
        self.context.seal_wait_until();
        self.context.close_sockets();
    }
}

fn cped_rider<'s>(scope: &mut v8::PinScope<'s, '_>, index: u32) -> v8::Local<'s, v8::Value> {
    let data = scope.get_continuation_preserved_embedder_data();
    let record = match v8::Local::<v8::Array>::try_from(data) {
        Ok(record) if record.length() == 3 || record.length() == 2 => record,
        _ => {
            return if index == 0 {
                data
            } else {
                v8::undefined(scope).into()
            };
        }
    };
    if index >= record.length() {
        return v8::undefined(scope).into();
    }
    let undefined = v8::undefined(scope).into();
    record.get_index(scope, index).unwrap_or(undefined)
}

fn cped_frame<'s>(scope: &mut v8::PinScope<'s, '_>) -> v8::Local<'s, v8::Value> {
    cped_rider(scope, 0)
}

fn cped_trace<'s>(scope: &mut v8::PinScope<'s, '_>) -> v8::Local<'s, v8::Value> {
    cped_rider(scope, 1)
}

fn cped_io_context<'s>(scope: &mut v8::PinScope<'s, '_>) -> v8::Local<'s, v8::Value> {
    cped_rider(scope, 2)
}

fn set_cped(
    scope: &mut v8::PinScope,
    frame: v8::Local<v8::Value>,
    trace: v8::Local<v8::Value>,
    io_context: v8::Local<v8::Value>,
) {
    if frame.is_undefined() && trace.is_undefined() && io_context.is_undefined() {
        let undefined = v8::undefined(scope).into();
        scope.set_continuation_preserved_embedder_data(undefined);
        return;
    }
    let record = v8::Array::new(scope, 3);
    record.set_index(scope, 0, frame);
    record.set_index(scope, 1, trace);
    record.set_index(scope, 2, io_context);
    scope.set_continuation_preserved_embedder_data(record.into());
}

fn install_io_context<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    context: &IoContext,
) -> Option<v8::Local<'s, v8::Value>> {
    let (id, _) = context.continuation.as_ref()?;
    let previous = scope.get_continuation_preserved_embedder_data();
    let frame = cped_frame(scope);
    let trace = cped_trace(scope);
    let token: v8::Local<v8::Value> = v8::BigInt::new_from_u64(scope, *id).into();
    set_cped(scope, frame, trace, token);
    Some(previous)
}

fn restore_io_context(scope: &mut v8::PinScope, previous: Option<v8::Local<v8::Value>>) {
    if let Some(previous) = previous {
        scope.set_continuation_preserved_embedder_data(previous);
    }
}

fn lend_io_context<'s>(scope: &mut v8::PinScope<'s, '_>) -> v8::Local<'s, v8::Value> { // SHIELD
    let previous = scope.get_continuation_preserved_embedder_data();
    let number = cped_io_context(scope); // SHIELD
    if number.is_big_int() { // SHIELD
        let lent = v8::Boolean::new(scope, true).into(); // SHIELD
        let number = v8::Array::new_with_elements(scope, &[number, number, lent]); // SHIELD
        let frame = cped_frame(scope);
        let trace = cped_trace(scope);
        set_cped(scope, frame, trace, number.into()); // SHIELD
    } // SHIELD
    previous // SHIELD
} // SHIELD

fn has_lent_number(scope: &mut v8::PinScope) -> bool { // SHIELD
    v8::Local::<v8::Array>::try_from(cped_io_context(scope)) // SHIELD
        .ok() // SHIELD
        .and_then(|number| number.get_index(scope, 2)) // SHIELD
        .is_some_and(|lent| lent.is_true()) // SHIELD
}

fn current_reaction_io_context(scope: &mut v8::PinScope) -> Option<Arc<IoContext>> {
    let id = reaction_continuation_id(scope)?;
    actor_runtime_state(scope).io_context(id)
}

fn reaction_continuation_id(scope: &mut v8::PinScope) -> Option<u64> {
    continuation_context_id(scope, 0)
}

fn continuation_context_id(scope: &mut v8::PinScope, index: u32) -> Option<u64> {
    let token = cped_io_context(scope);
    let token = if let Ok(pair) = v8::Local::<v8::Array>::try_from(token) {
        pair.get_index(scope, index)?
    } else {
        token
    };
    let token = v8::Local::<v8::BigInt>::try_from(token).ok()?;
    let (id, lossless) = token.u64_value();
    lossless.then_some(id)
}

fn operation_continuation_id(scope: &mut v8::PinScope) -> Option<u64> {
    continuation_context_id(scope, 1)
}

const REQUEST_IS_OVER: &str = // SHIELD
    "The operation was not started: the request that started this is over."; // SHIELD

fn operation_driver(scope: &mut v8::PinScope) -> Result<Option<u64>, &'static str> { // SHIELD
    let Some(driver) = operation_continuation_id(scope) else { // SHIELD
        return Ok(None);
    };
    let running = current_context(); // SHIELD
    if running.instance.is_some() || running.continuation_id().is_none_or(|id| id == driver) { // SHIELD
        return Ok(Some(driver)); // SHIELD
    } // SHIELD
    let maker = reaction_continuation_id(scope); // SHIELD
    let state = actor_runtime_state(scope);
    let lives = |id: &u64| state.io_context(*id).is_some_and(|context| context.accepts_handed_ops()); // SHIELD
    [Some(driver), maker].into_iter().flatten().find(lives).map(Some).ok_or(REQUEST_IS_OVER) // SHIELD
} // SHIELD

fn attribute_operations(scope: &mut v8::PinScope, before: usize) { // SHIELD
    match operation_driver(scope) { // SHIELD
        Ok(None) => {}
        Ok(Some(driver)) => asyncrt::attribute_spawns(before, driver), // SHIELD
        Err(why) => { // SHIELD
            let state = actor_runtime_state(scope);
            let told = turn_watch::tells_again(&state, reaction_continuation_id(scope)); // SHIELD
            for (id, _not_begun) in asyncrt::take_unowned(before) { // SHIELD
                if told { // SHIELD
                    resolve_res(scope, id, Err(why.to_string())); // SHIELD
                } else { // SHIELD
                    state.promises.lock().unwrap().remove(&id); // SHIELD
                }
            }
        }
    }
}

fn op_with_input_gate_context(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let Ok(callback) = v8::Local::<v8::Function>::try_from(args.get(0)) else {
        return;
    };
    let previous = scope.get_continuation_preserved_embedder_data();
    let token = cped_io_context(scope);
    if !token.is_array() {
        if let Some(origin) = reaction_continuation_id(scope) {
            let driver = current_context().continuation_id().unwrap_or(origin);
            let origin = v8::BigInt::new_from_u64(scope, origin);
            let driver = v8::BigInt::new_from_u64(scope, driver);
            let pair = v8::Array::new_with_elements(scope, &[origin.into(), driver.into()]);
            let frame = cped_frame(scope);
            let trace = cped_trace(scope);
            set_cped(scope, frame, trace, pair.into());
        }
    }
    let receiver = v8::undefined(scope).into();
    let result = callback.call(scope, receiver, &[]);
    scope.set_continuation_preserved_embedder_data(previous);
    if let Some(result) = result {
        rv.set(result);
    }
}

fn op_with_origin_context( // SHIELD
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let Ok(callback) = v8::Local::<v8::Function>::try_from(args.get(1)) else {
        return;
    };
    let origin = args // SHIELD
        .get(0)
        .to_rust_string_lossy(scope)
        .parse::<u64>()
        .ok()
        .filter(|origin| actor_runtime_state(scope).io_context(*origin).is_some()); // SHIELD
    let previous = scope.get_continuation_preserved_embedder_data();
    let own_driver = args.get(2).is_true(); // SHIELD
    if let Some(origin) = origin { // SHIELD
        actor_runtime_state(scope)
            .held_origins // SHIELD
            .lock() // SHIELD
            .unwrap() // SHIELD
            .touch(origin); // SHIELD
        let driver = if own_driver { // SHIELD
            origin // SHIELD
        } else { // SHIELD
            operation_continuation_id(scope) // SHIELD
                .or_else(|| current_context().continuation_id()) // SHIELD
                .unwrap_or(origin) // SHIELD
        }; // SHIELD
        let origin = v8::BigInt::new_from_u64(scope, origin);
        let driver = v8::BigInt::new_from_u64(scope, driver);
        let pair = v8::Array::new_with_elements(scope, &[origin.into(), driver.into()]);
        let frame = cped_frame(scope);
        let trace = cped_trace(scope);
        set_cped(scope, frame, trace, pair.into());
    }
    let receiver = v8::undefined(scope).into();
    let result = callback.call(scope, receiver, &[]);
    scope.set_continuation_preserved_embedder_data(previous);
    if let Some(result) = result {
        rv.set(result);
    }
}

fn origin_arg(scope: &mut v8::PinScope, value: v8::Local<v8::Value>) -> Option<u64> { // SHIELD
    value.to_rust_string_lossy(scope).parse::<u64>().ok() // SHIELD
} // SHIELD

pub(super) const MAX_HELD_ORIGINS: usize = 1024; // SHIELD

#[derive(Default)]
pub(super) struct HeldOrigins { // SHIELD
    contexts: HashMap<u64, HeldContext>, // SHIELD
    holds: HashMap<u64, u64>, // SHIELD
    next: u64, // SHIELD
    let_go: u64, // SHIELD
} // SHIELD

struct HeldContext { // SHIELD
    context: Arc<IoContext>,
    holds: HashSet<u64>, // SHIELD
    used: u64, // SHIELD
} // SHIELD

impl HeldOrigins { // SHIELD
    pub(super) fn hold( // SHIELD
        &mut self, // SHIELD
        origin: u64, // SHIELD
        context: Arc<IoContext>,
        bound: usize, // SHIELD
    ) -> (u64, Option<Arc<IoContext>>) { // SHIELD
        self.next += 1; // SHIELD
        let hold = self.next; // SHIELD
        let used = self.next; // SHIELD
        let held = self.contexts.entry(origin).or_insert_with(|| HeldContext { // SHIELD
            context, // SHIELD
            holds: HashSet::new(), // SHIELD
            used, // SHIELD
        }); // SHIELD
        held.holds.insert(hold); // SHIELD
        held.used = used; // SHIELD
        self.holds.insert(hold, origin); // SHIELD
        let mut let_go = None; // SHIELD
        if self.contexts.len() > bound { // SHIELD
            let oldest = self
                .contexts
                .iter()
                .min_by_key(|(_, held)| held.used) // SHIELD
                .map(|(id, _)| *id);
            if let Some(held) = oldest.and_then(|id| self.contexts.remove(&id)) { // SHIELD
                for hold in &held.holds { // SHIELD
                    self.holds.remove(hold); // SHIELD
                } // SHIELD
                self.let_go += 1; // SHIELD
                let_go = Some(held.context); // SHIELD
            } // SHIELD
        } // SHIELD
        (hold, let_go) // SHIELD
    } // SHIELD

    pub(super) fn release(&mut self, hold: u64) -> Option<Arc<IoContext>> { // SHIELD
        let origin = self.holds.remove(&hold)?; // SHIELD
        let held = self.contexts.get_mut(&origin)?; // SHIELD
        held.holds.remove(&hold); // SHIELD
        if !held.holds.is_empty() { // SHIELD
            return None; // SHIELD
        } // SHIELD
        self.contexts.remove(&origin).map(|held| held.context) // SHIELD
    } // SHIELD

    fn touch(&mut self, origin: u64) { // SHIELD
        self.next += 1; // SHIELD
        if let Some(held) = self.contexts.get_mut(&origin) { // SHIELD
            held.used = self.next; // SHIELD
        } // SHIELD
    } // SHIELD

} // SHIELD

fn op_hold_origin( // SHIELD
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let Some(origin) = origin_arg(scope, args.get(0)) else { // SHIELD
        return rv.set(v8::Number::new(scope, 0.0).into()); // SHIELD
    };
    let state = actor_runtime_state(scope);
    let context = state.io_context(origin).filter(|context| context.instance.is_some()); // SHIELD
    let Some(context) = context else {
        return rv.set(v8::Number::new(scope, 0.0).into()); // SHIELD
    }; // SHIELD
    let (hold, let_go) = { // SHIELD
        let mut held = state.held_origins.lock().unwrap(); // SHIELD
        let first = held.let_go == 0; // SHIELD
        let (hold, let_go) = held.hold(origin, context, MAX_HELD_ORIGINS); // SHIELD
        if let_go.is_some() && first { // SHIELD
            tracing::warn!(
                event = "rpc_stub_contexts_over_bound", // SHIELD
                bound = MAX_HELD_ORIGINS, // SHIELD
                "RPC stubs hold the contexts of more events than the bound; the one made or used longest ago is let go, and a call on its stubs runs as its caller's code" // SHIELD
            ); // SHIELD
        } // SHIELD
        (hold, let_go) // SHIELD
    }; // SHIELD
    drop(let_go); // SHIELD
    rv.set(v8::Number::new(scope, hold as f64).into()); // SHIELD
} // SHIELD

fn op_facet_caller( // SHIELD
    scope: &mut v8::PinScope,
    _args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let caller = event_context(scope); // SHIELD
    let event = caller.continuation_id().filter(|_| caller.accepts_handed_ops()); // SHIELD
    caller.calls_facets.store(true, Ordering::Release); // SHIELD
    let event = event.map(|id| id.to_string()).unwrap_or_default(); // SHIELD
    rv.set(v8::String::new(scope, &event).unwrap().into());
}

fn op_origin_lives( // SHIELD
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let lives = origin_arg(scope, args.get(0)) // SHIELD
        .is_some_and(|origin| actor_runtime_state(scope).io_context(origin).is_some()); // SHIELD
    rv.set_bool(lives); // SHIELD
} // SHIELD

fn op_release_origin( // SHIELD
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let hold = args.get(0).integer_value(scope).unwrap_or(0).max(0) as u64; // SHIELD
    if hold == 0 { // SHIELD
        return; // SHIELD
    } // SHIELD
    let state = actor_runtime_state(scope);
    let released = state.held_origins.lock().unwrap().release(hold); // SHIELD
    drop(released); // SHIELD
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HeapBytes {
    pub physical: u64,
    pub external: u64,
}

impl Worker {
    pub fn heap_bytes(&self) -> Option<HeapBytes> {
        let inner = self.inner.as_ref()?;
        let (mut locker, _cells) = inner.lock();
        let statistics = locker.get_heap_statistics();
        Some(HeapBytes {
            physical: statistics.total_physical_size() as u64,
            external: statistics.external_memory() as u64,
        })
    }

    pub fn turn_begin(&mut self, job: crate::WorkerJob) -> (Option<InFlight>, Vec<Op>) {
        let Some(inner) = self.inner.as_mut() else {
            return (None, Vec::new());
        };
        let (mut locker, _cells) = inner.lock();
        v8::scope!(let hs, &mut *locker);
        let realm = inner.realm(hs);
        let context = realm.context;
        let cs = &mut v8::ContextScope::new(hs, context);
        let tc = std::pin::pin!(v8::TryCatch::new(cs));
        let tc = &mut tc.init();

        advance_io_time(tc);
        let before = tc.get_continuation_preserved_embedder_data(); // SHIELD
        let turn = turn_watch::enter(&inner.runtime_state); // SHIELD
        let begun = begin(tc, realm.fetch, job);
        let out = match begun {
            Begun::Running(mut entry) => {
                let ops = finish_turn(tc, &mut entry);
                tell_of_its_answer(tc, &entry); // SHIELD
                (Some(*entry), ops)
            }
            Begun::Nothing => (None, Vec::new()),
        };
        turn.end(tc); // SHIELD
        restore_io_context(tc, Some(before)); // SHIELD
        out
    }

    pub fn turn_cancel(&mut self, entry: &mut InFlight) -> Vec<Op> {
        self.cancel_turn(entry, Hangup::Cancel) // SHIELD
    } // SHIELD

    pub fn turn_signal_disconnect(&mut self, entry: &mut InFlight) -> Vec<Op> { // SHIELD
        self.cancel_turn(entry, Hangup::Signal) // SHIELD
    }

    pub fn turn_cancel_for_shutdown(&mut self, entry: &mut InFlight) -> Vec<Op> {
        self.cancel_turn(entry, Hangup::Shutdown) // SHIELD
    }

    fn cancel_turn(&mut self, entry: &mut InFlight, how: Hangup) -> Vec<Op> { // SHIELD
        let Some(inner) = self.inner.as_mut() else {
            return Vec::new();
        };
        if sections::holds_back_hangup(entry) { // SHIELD
            match (how, entry.request_id) { // SHIELD
                (Hangup::Shutdown, _) => {} // SHIELD
                (_, None) => return Vec::new(), // SHIELD
                (Hangup::Cancel, Some(id)) => { // SHIELD
                    abort_request(id); // SHIELD
                    return Vec::new();
                }
                (Hangup::Signal, Some(id)) => { // SHIELD
                    signal_disconnect(id); // SHIELD
                    return Vec::new();
                }
            }
        }
        let (mut locker, _cells) = inner.lock();
        v8::scope!(let hs, &mut *locker);
        let realm = inner.realm(hs);
        let context = realm.context;
        let cs = &mut v8::ContextScope::new(hs, context);
        let tc = std::pin::pin!(v8::TryCatch::new(cs));
        let tc = &mut tc.init();

        advance_io_time(tc);
        let previous_io_context = install_io_context(tc, &entry.context);
        let turn = turn_watch::enter(&inner.runtime_state); // SHIELD
        turn_watch::charge(&inner.runtime_state, &entry.context); // SHIELD
        match how { // SHIELD
            Hangup::Cancel => cancel(tc, entry, false), // SHIELD
            Hangup::Shutdown => cancel(tc, entry, true), // SHIELD
            Hangup::Signal => signal(tc, entry), // SHIELD
        } // SHIELD
        let ops = finish_turn(tc, entry);
        turn.end(tc); // SHIELD
        restore_io_context(tc, previous_io_context);
        ops
    }

    pub(crate) fn turn_signal_watched(&mut self, entry: &InFlight) -> bool { // SHIELD
        let Some(request_id) = entry.active_request_id.or(entry.request_id) else { // SHIELD
            return false;
        };
        let Some(inner) = self.inner.as_mut() else {
            return false;
        };
        let (mut locker, _cells) = inner.lock();
        v8::scope!(let hs, &mut *locker);
        let realm = inner.realm(hs);
        let context = realm.context;
        let cs = &mut v8::ContextScope::new(hs, context);
        let tc = std::pin::pin!(v8::TryCatch::new(cs));
        let tc = &mut tc.init();
        request_signal_watched(tc, request_id).unwrap_or(true) // SHIELD
    } // SHIELD

    pub(crate) fn turn_cut_queue(&mut self, entry: &mut InFlight, why: String) { // SHIELD
        let Some(inner) = self.inner.as_mut() else {
            entry.fail(anyhow!(why)); // SHIELD
            return;
        };
        let (mut locker, _cells) = inner.lock();
        v8::scope!(let hs, &mut *locker);
        let realm = inner.realm(hs);
        let context = realm.context;
        let cs = &mut v8::ContextScope::new(hs, context);
        entry.answer_cut_queue(cs, why); // SHIELD
    } // SHIELD

    pub(crate) fn turn_cut_background(&mut self, entry: &mut InFlight, why: String) { // SHIELD
        let Some(inner) = self.inner.as_mut() else {
            entry.cut_background(why); // SHIELD
            return; // SHIELD
        };
        let (_locker, _cells) = inner.lock();
        entry.cut_background(why); // SHIELD
    } // SHIELD

    pub(crate) fn turn_leave(&mut self, entry: &mut InFlight) { // SHIELD
        let Some(inner) = self.inner.as_mut() else {
            return;
        };
        let (mut locker, _cells) = inner.lock();
        v8::scope!(let hs, &mut *locker);
        let realm = inner.realm(hs);
        let context = realm.context;
        let cs = &mut v8::ContextScope::new(hs, context);
        let tc = std::pin::pin!(v8::TryCatch::new(cs));
        leave_operations(&mut tc.init(), entry); // SHIELD
    }

    pub(crate) fn turn_retire_input_gates(&mut self, entry: &mut InFlight) { // SHIELD
        entry.context.force_retire_cross_entry_gates();
        let _ = abandon_context_input_gates(&entry.context);
        self.turn_retire_input_gate_context(entry);
    }

    pub(crate) fn turn_abandon_input_gates(&mut self, entry: &mut InFlight) { // SHIELD
        let abandoned = abandon_context_input_gates(&entry.context);
        if abandoned.is_empty() {
            return;
        }
        self.turn_retire_input_gate_context(entry);
    }

    pub(crate) fn turn_leave_facets(&mut self, entry: &mut InFlight) { // SHIELD
        if !entry.context.calls_facets.load(Ordering::Acquire) { // SHIELD
            return; // SHIELD
        } // SHIELD
        entry.abandon();
        let event = entry.context.continuation_id().unwrap_or_default(); // SHIELD
        let (mut locker, _cells) = self.lock();
        v8::scope!(let hs, &mut *locker);
        let realm = self.realm(hs);
        let context = realm.context;
        let cs = &mut v8::ContextScope::new(hs, context);
        let tc = std::pin::pin!(v8::TryCatch::new(cs));
        let tc = &mut tc.init();
        let policy = tc.get_microtasks_policy(); // SHIELD
        tc.set_microtasks_policy(v8::MicrotasksPolicy::Explicit); // SHIELD
        let mut disposes = false; // SHIELD
        if let Ok(ended) = internal_function(tc, "__facetCallerEnded") { // SHIELD
            let event = v8::String::new(tc, &event.to_string()).unwrap().into();
            let receiver = v8::undefined(tc).into();
            disposes = ended.call(tc, receiver, &[event]).is_some_and(|disposes| disposes.is_true()); // SHIELD
        } // SHIELD
        tc.set_microtasks_policy(policy); // SHIELD
        if disposes { // SHIELD
            run_what_follows(tc, &self.runtime_state, entry); // SHIELD
        } // SHIELD
    } // SHIELD

    fn turn_retire_input_gate_context(&mut self, entry: &mut InFlight) { // SHIELD
        let Some(inner) = self.inner.as_mut() else {
            return;
        };
        let (mut locker, _cells) = inner.lock();
        v8::scope!(let hs, &mut *locker);
        let realm = inner.realm(hs);
        let context = realm.context;
        let cs = &mut v8::ContextScope::new(hs, context);
        let tc = std::pin::pin!(v8::TryCatch::new(cs));
        let tc = &mut tc.init();
        let context_id = entry.context.continuation_id().unwrap_or_default();
        let policy = tc.get_microtasks_policy(); // SHIELD
        tc.set_microtasks_policy(v8::MicrotasksPolicy::Explicit); // SHIELD
        retire_input_gate_js_context(tc, context_id); // SHIELD
        tc.set_microtasks_policy(policy); // SHIELD
        run_what_follows(tc, &inner.runtime_state, entry); // SHIELD
    } // SHIELD

    pub(crate) fn end_cut_instance(&mut self, scope: &str) { // SHIELD
        let Some(inner) = self.inner.as_mut() else {
            return;
        };
        let open = turn_watch::open_instance(&inner.runtime_state, scope); // SHIELD
        if !open.is_some_and(|open| open.cut().is_some()) { // SHIELD
            return; // SHIELD
        } // SHIELD
        let (mut locker, _cells) = inner.lock();
        v8::scope!(let hs, &mut *locker);
        let realm = inner.realm(hs);
        let context = realm.context;
        let cs = &mut v8::ContextScope::new(hs, context);
        let tc = std::pin::pin!(v8::TryCatch::new(cs));
        end_cut_instance(&mut tc.init(), scope); // SHIELD
    }

    pub fn turn_deliver(
        &mut self,
        entry: &mut InFlight,
        op: u64,
        res: Result<asyncrt::OpOut, String>,
    ) -> Vec<Op> {
        let Some(inner) = self.inner.as_mut() else {
            return Vec::new();
        };
        let (_section, res) = match sections::deliver(entry, op, res) { // SHIELD
            sections::Delivery::Now(section, res) => (section, res), // SHIELD
            sections::Delivery::Held(op) => return vec![op], // SHIELD
        };
        let (mut locker, _cells) = inner.lock();
        v8::scope!(let hs, &mut *locker);
        let realm = inner.realm(hs);
        let context = realm.context;
        let cs = &mut v8::ContextScope::new(hs, context);
        let tc = std::pin::pin!(v8::TryCatch::new(cs));
        let tc = &mut tc.init();

        advance_io_time(tc);
        let previous_io_context = install_io_context(tc, &entry.context);
        let turn = turn_watch::enter(&inner.runtime_state); // SHIELD
        let brings = entry.io_context_ops.get(&op); // SHIELD
        if entry.scope.is_some() && brings == Some(&asyncrt::OpLifetime::Invocation) { // SHIELD
            entry.context.allowance.restart(); // SHIELD
        } // SHIELD
        turn_watch::charge(&inner.runtime_state, &entry.context); // SHIELD
        if let Some(failure) = entry.context.take_reset() { // SHIELD
            fail_reset_event(tc, entry, failure); // SHIELD
            turn.end(tc); // SHIELD
            restore_io_context(tc, previous_io_context);
            return Vec::new();
        }
        deliver(tc, entry, op, res);
        if !sections::holds_back_hangup(entry) { // SHIELD
            sections::outside(|| { // SHIELD
                signalled(tc, entry); // SHIELD
                cancelled(tc, entry);
                tc.perform_microtask_checkpoint();
            });
        }
        let ops = finish_turn(tc, entry);
        turn.end(tc); // SHIELD
        restore_io_context(tc, previous_io_context);
        ops
    }
}

fn finish_turn(tc: &mut v8::PinScope, entry: &mut InFlight) -> Vec<Op> {
    if let Some(cut) = turn_watch::cut(&entry.runtime_state) { // SHIELD
        return end_cut_turn(tc, entry, &cut); // SHIELD
    } // SHIELD
    if let Some(ops) = finish_reset_turn(tc, entry) { // SHIELD
        return ops; // SHIELD
    } // SHIELD
    settle(tc, entry);
    tc.perform_microtask_checkpoint();
    let number = lend_io_context(tc); // SHIELD
    run_foreground_tasks(tc); // SHIELD
    tc.set_continuation_preserved_embedder_data(number); // SHIELD
    tc.perform_microtask_checkpoint();
    if let Some(cut) = turn_watch::cut(&entry.runtime_state) { // SHIELD
        return end_cut_turn(tc, entry, &cut); // SHIELD
    } // SHIELD
    if let Some(ops) = finish_reset_turn(tc, entry) { // SHIELD
        return ops; // SHIELD
    }
    if let Some(error) = take_execution_termination_in_context(tc, Some(&entry.context)) {
        if entry.awaits_queue_run() { // SHIELD
            entry.answer_cut_queue(tc, format!("{error:#}")); // SHIELD
        } // SHIELD
        entry.fail_in_turn(error);
        entry.background = None;
        leave_operations(tc, entry); // SHIELD
        ws_capture_flush_touched(tc, &entry.runtime_state);
        return Vec::new();
    }
    settle(tc, entry);
    debug_assert!(
        !tc.has_pending_background_tasks(), // SHIELD
        "V8 works by itself on what an application waits for: js/webassembly.js" // SHIELD
    ); // SHIELD
    if let Some(ops) = finish_reset_turn(tc, entry) { // SHIELD
        return ops; // SHIELD
    } // SHIELD
    if let Some(Err(error)) = entry.scope.as_deref().map(announce_deferred_alarm) { // SHIELD
        tracing::debug!(event = "alarm_version_deferred", scope = ?entry.scope, %error); // SHIELD
    } // SHIELD
    look_at_bytes(tc); // SHIELD
    if let Some(cut) = turn_watch::finish(&entry.runtime_state) { // SHIELD
        return end_cut_turn(tc, entry, &cut); // SHIELD
    } // SHIELD
    ws_capture_flush_touched(tc, &entry.runtime_state);
    let ops = adopt(entry);
    if entry.retired() {
        entry.context.close_sockets();
        if entry.scope.is_none() && !entry.keeps_native_ops() { // SHIELD
            leave_operations(tc, entry); // SHIELD
        } // SHIELD
    } // SHIELD
    ops // SHIELD
} // SHIELD

fn run_foreground_tasks(tc: &mut v8::PinScope) { // SHIELD
    const TASKS_PER_TURN: usize = 16; // SHIELD
    let platform = v8::V8::get_current_platform(); // SHIELD
    for _ in 0..TASKS_PER_TURN { // SHIELD
        if !v8::Platform::pump_message_loop(&platform, tc, false) { // SHIELD
            break; // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

fn run_finalizers(tc: &mut v8::PinScope, state: &Arc<ActorRuntimeState>) { // SHIELD
    let turn = turn_watch::enter(state); // SHIELD
    turn_watch::charge_others(state); // SHIELD
    let platform = v8::V8::get_current_platform(); // SHIELD
    while !turn_watch::is_cut() && v8::Platform::pump_message_loop(&platform, tc, false) {} // SHIELD
    checkpoint_for_others(tc, state); // SHIELD
    if turn_watch::finish(state).is_some() { // SHIELD
        take_cut(tc, state); // SHIELD
        after_cut(tc, |_| {}); // SHIELD
    } // SHIELD
    turn.end(tc); // SHIELD
} // SHIELD

fn end_cut_turn( // SHIELD
    tc: &mut v8::PinScope,
    entry: &mut InFlight,
    cut: &turn_watch::Cut, // SHIELD
) -> Vec<Op> { // SHIELD
    let state = entry.runtime_state.clone(); // SHIELD
    look_at_bytes(tc); // SHIELD
    report_cut(&state, &entry.context, entry.kind(), cut); // SHIELD
    take_cut(tc, &state); // SHIELD
    end_cut_event(tc, entry, cut); // SHIELD
    Vec::new() // SHIELD
} // SHIELD

fn finish_reset_turn(tc: &mut v8::PinScope, entry: &mut InFlight) -> Option<Vec<Op>> { // SHIELD
    let cut = entry.context.instance.as_ref()?.cut()?.clone(); // SHIELD
    tc.perform_microtask_checkpoint();
    let promise = v8::Local::new(tc, &entry.promise);
    if promise.state() == v8::PromiseState::Rejected { // SHIELD
        settle(tc, entry);
    }
    Some(end_cut_turn(tc, entry, &cut)) // SHIELD
} // SHIELD

fn take_cut(tc: &mut v8::PinScope, state: &ActorRuntimeState) { // SHIELD
    turn_watch::leave(state); // SHIELD
    *state.termination.lock().expect("termination lock poisoned") = None; // SHIELD
    tc.cancel_terminate_execution(); // SHIELD
} // SHIELD

fn run_what_follows(tc: &mut v8::PinScope, state: &Arc<ActorRuntimeState>, entry: &mut InFlight) { // SHIELD
    let turn = turn_watch::enter(state); // SHIELD
    let instance = entry.context.instance.as_ref(); // SHIELD
    let last = !entry.context.allowance.is_limited() && instance.is_none_or(|instance| instance.cut().is_none()); // SHIELD
    if last { // SHIELD
        turn_watch::charge_others(state); // SHIELD
    } else { // SHIELD
        turn_watch::charge(state, &entry.context); // SHIELD
    } // SHIELD
    checkpoint_for_others(tc, state); // SHIELD
    match turn_watch::finish(&entry.runtime_state) { // SHIELD
        Some(_) if last => { // SHIELD
            take_cut(tc, state); // SHIELD
            after_cut(tc, |_| {}); // SHIELD
        } // SHIELD
        Some(cut) => { // SHIELD
            end_cut_turn(tc, entry, &cut); // SHIELD
        } // SHIELD
        None => {} // SHIELD
    } // SHIELD
    turn.end(tc); // SHIELD
} // SHIELD

fn after_cut(tc: &mut v8::PinScope, work: impl FnOnce(&mut v8::PinScope)) { // SHIELD
    let policy = tc.get_microtasks_policy(); // SHIELD
    tc.set_microtasks_policy(v8::MicrotasksPolicy::Explicit); // SHIELD
    work(tc); // SHIELD
    tc.terminate_execution();
    tc.perform_microtask_checkpoint();
    tc.cancel_terminate_execution(); // SHIELD
    tc.set_microtasks_policy(policy); // SHIELD
} // SHIELD

fn end_instance( // SHIELD
    tc: &mut v8::PinScope,
    state: &Arc<ActorRuntimeState>, // SHIELD
    instance: &Arc<Instance>, // SHIELD
    cut: &turn_watch::Cut, // SHIELD
) { // SHIELD
    turn_watch::cut_instance(state, instance, cut); // SHIELD
    if !instance.begin_end(state) { // SHIELD
        return; // SHIELD
    } // SHIELD
    let cut = instance.cut().cloned().unwrap_or_else(|| cut.clone()); // SHIELD
    let scope = &instance.scope; // SHIELD
    tracing::info!(target: "cotrace::cell", ev = "cell.instance.end", cell = %scope, instance = instance.id(), reason = %cut.message(Some(scope))); // SHIELD
    if let Some(own) = storage::place_of(scope) { // SHIELD
        end_facets(tc, state, &own, None, &cut); // SHIELD
    }
    if let Err(error) = storage::rollback_left_open(scope) { // SHIELD
        tracing::error!(event = "cut_not_rolled_back", %scope, error = %format!("{error:#}")); // SHIELD
    } // SHIELD
    let failure = GateFailure { // SHIELD
        why: cut.message(Some(scope)), // SHIELD
        stopping: instance.is_stopping(), // SHIELD
        isolate_full: turn_watch::is_given_up(state), // SHIELD
    }; // SHIELD
    end_instance_sections(scope, instance.id(), failure); // SHIELD
    if !turn_watch::runs(state, instance) { // SHIELD
        settle_ended_alarm(state, instance); // SHIELD
    } // SHIELD
    turn_watch::forget(state, instance); // SHIELD
    state.tcp.end_of_object(instance.id(), &cut.message(Some(scope))); // SHIELD
    crate::ws_registry::ws_end_with(scope, instance.id(), &cut.message(Some(scope))); // SHIELD
    let (reason, mark) = match &cut { // SHIELD
        turn_watch::Cut::Reset { reason, mark, .. } => (reason.to_string(), mark.to_string()), // SHIELD
        other => (other.message(Some(scope)), String::new()), // SHIELD
    }; // SHIELD
    let args = [ // SHIELD
        v8::String::new(tc, scope).unwrap().into(),
        v8::Number::new(tc, instance.id() as f64).into(), // SHIELD
        v8_strings::words(tc, &reason).into(), // SHIELD
        v8::String::new(tc, &mark).unwrap().into(), // SHIELD
    ];
    let _ = call_whole(tc, "__endInstance", &args); // SHIELD
} // SHIELD

fn settle_ended_alarm(state: &ActorRuntimeState, instance: &Instance) { // SHIELD
    let run = instance.alarm.lock().expect("alarm lock poisoned").take(); // SHIELD
    if let (Some(run), Some(cut)) = (run, instance.cut()) { // SHIELD
        let held = turn_watch::held(state); // SHIELD
        let grew = held.heap >= run.to_blame_at.heap || held.bytes >= run.to_blame_at.bytes; // SHIELD
        let blameless = matches!(cut, turn_watch::Cut::Memory) && !grew; // SHIELD
        run.settle(&instance.scope, false, cut.counts(&instance.scope) && !blameless); // SHIELD
    } // SHIELD
} // SHIELD

fn end_instance_sections(cell: &str, id: u64, failure: GateFailure) { // SHIELD
    let holders = { // SHIELD
        let mut gates = cell_gates().lock().unwrap();
        let Some(gate) = gates.get_mut(cell) else {
            return;
        };
        let mut sections: Vec<_> = gate // SHIELD
            .holders // SHIELD
            .iter() // SHIELD
            .filter(|(_, holder)| holder.instance == id) // SHIELD
            .map(|(section, _)| *section) // SHIELD
            .collect(); // SHIELD
        sections.sort_unstable(); // SHIELD
        let mut holders = Vec::new(); // SHIELD
        for section in sections { // SHIELD
            holders.extend(gate.end(section)); // SHIELD
        }
        if gate.is_unused() {
            gates.remove(cell);
        }
        holders
    };
    if holders.is_empty() { // SHIELD
        return; // SHIELD
    } // SHIELD
    tracing::info!(target: "cotrace::cell", ev = "cell.section.end", cell, sections = holders.len(), failed = %failure); // SHIELD
    drop(holders); // SHIELD
    wake_gate_waiters(cell, Err(failure)); // SHIELD
} // SHIELD

fn run_waiting_jobs(tc: &mut v8::PinScope) { // SHIELD
    if let Ok(function) = internal_function(tc, "__runWaitingJobs") { // SHIELD
        let receiver = v8::undefined(tc).into();
        let _ = function.call(tc, receiver, &[]); // SHIELD
    } // SHIELD
} // SHIELD

fn end_cut_event(tc: &mut v8::PinScope, entry: &mut InFlight, cut: &turn_watch::Cut) { // SHIELD
    entry.ended = true; // SHIELD
    after_cut(tc, |tc| { // SHIELD
        if let Some(instance) = entry.context.instance.clone() { // SHIELD
            watch_what_follows(tc, |tc| { // SHIELD
                end_instance(tc, &entry.runtime_state.clone(), &instance, cut); // SHIELD
                run_waiting_jobs(tc); // SHIELD
            }); // SHIELD
            settle_ended_alarm(&entry.runtime_state, &instance); // SHIELD
        } else { // SHIELD
            watch_what_follows(tc, run_waiting_jobs); // SHIELD
        } // SHIELD
        entry.alarm = None; // SHIELD
        let error = cut.error(entry.scope.as_deref()); // SHIELD
        if entry.awaits_queue_run() { // SHIELD
            entry.answer_cut_queue(tc, format!("{error:#}")); // SHIELD
        } else if entry.reply.is_some() || !matches!(cut, turn_watch::Cut::RunOver) { // SHIELD
            entry.fail_in_turn(error);
        }
        if let Some(id) = entry.active_request_id.or(entry.request_id) {
            finish_incoming_request(tc, id);
        }
        entry.background = None;
        entry.completed_cell_event = false; // SHIELD
        fail_left_operations(tc, entry, &cut.message(entry.scope.as_deref())); // SHIELD
        ws_capture_discard(&entry.context); // SHIELD
        entry.abandon();
        finish_retired_input_gate_context(tc, &entry.context);
        ws_capture_flush_touched(tc, &entry.runtime_state);
        if entry.retired() {
            entry.context.close_sockets();
        }
    });
}

fn hand_to_owner( // SHIELD
    state: &ActorRuntimeState, // SHIELD
    owner: u64,
    id: u64,
    future: asyncrt::OpFuture,
    lifetime: asyncrt::OpLifetime,
) {
    let taken = state.io_context(owner).is_some_and(|context| { // SHIELD
        sections::assign(id, lifetime, context.cell().as_deref()); // SHIELD
        context.hand_op(id, future, lifetime).is_ok() // SHIELD
    }); // SHIELD
    if !taken { // SHIELD
        state.promises.lock().unwrap().remove(&id); // SHIELD
    }
}

const NO_EVENT_FOR_OPERATION: &str = // SHIELD
    "The operation was not started: the Durable Object that this code waited for has ended, and no request runs it."; // SHIELD

fn checkpoint_for_others(tc: &mut v8::PinScope, state: &ActorRuntimeState) { // SHIELD
    loop { // SHIELD
        tc.perform_microtask_checkpoint();
        let mut unowned = Vec::new(); // SHIELD
        for (id, future, lifetime, owner) in asyncrt::drain_spawns() { // SHIELD
            match owner { // SHIELD
                Some(owner) => hand_to_owner(state, owner, id, future, lifetime), // SHIELD
                None => unowned.push(id), // SHIELD
            } // SHIELD
        } // SHIELD
        let cut = turn_watch::cut(state).is_some(); // SHIELD
        if cut { // SHIELD
            let mut promises = state.promises.lock().unwrap(); // SHIELD
            for id in &unowned { // SHIELD
                promises.remove(id); // SHIELD
            } // SHIELD
        } // SHIELD
        if cut || unowned.is_empty() { // SHIELD
            return; // SHIELD
        } // SHIELD
        for id in unowned { // SHIELD
            resolve_res(tc, id, Err(NO_EVENT_FOR_OPERATION.to_string())); // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

fn watch_what_follows<T>( // SHIELD
    tc: &mut v8::PinScope,
    work: impl FnOnce(&mut v8::PinScope) -> T, // SHIELD
) -> T { // SHIELD
    let state = actor_runtime_state(tc);
    let policy = tc.get_microtasks_policy(); // SHIELD
    tc.set_microtasks_policy(v8::MicrotasksPolicy::Explicit); // SHIELD
    let done = work(tc); // SHIELD
    tc.set_microtasks_policy(policy); // SHIELD
    let context = IoContext::with_resource_limits(state.isolate, state.resource_limits); // SHIELD
    let turn = turn_watch::LastTurn::enter(&state, None); // SHIELD
    checkpoint_for_others(tc, &state); // SHIELD
    if let Some(cut) = turn_watch::finish(&state) { // SHIELD
        report_cut(&state, &context, "background", &cut); // SHIELD
        take_cut(tc, &state); // SHIELD
        after_cut(tc, |_| {}); // SHIELD
    } // SHIELD
    drop(turn); // SHIELD
    done // SHIELD
} // SHIELD

fn end_cut_instance(tc: &mut v8::PinScope, scope: &str) { // SHIELD
    let state = actor_runtime_state(tc);
    let Some(instance) = turn_watch::open_instance(&state, scope) else { // SHIELD
        return; // SHIELD
    }; // SHIELD
    let Some(cut) = instance.cut().cloned() else { // SHIELD
        return;
    };
    watch_what_follows(tc, |tc| { // SHIELD
        end_instance(tc, &state, &instance, &cut); // SHIELD
    }); // SHIELD
} // SHIELD

fn cut_start( // SHIELD
    tc: &mut v8::PinScope,
    context: &Arc<IoContext>, // SHIELD
    kind: &'static str,
) -> Option<anyhow::Error> {
    let state = actor_runtime_state(tc);
    let cut = turn_watch::cut(&state)?; // SHIELD
    report_cut(&state, context, kind, &cut); // SHIELD
    take_cut(tc, &state); // SHIELD
    after_cut(tc, |_| {}); // SHIELD
    Some(cut.error(None)) // SHIELD
}

#[derive(Clone, Debug)]
pub struct CpuLimitHit { // SHIELD
    pub cell: String,
    pub script: String,
    pub loaded_worker: String, // SHIELD
    pub kind: &'static str, // SHIELD
    pub used: Duration, // SHIELD
    pub limit_ms: u32, // SHIELD
    pub request: Option<RequestId>,
}

type CpuLimitSink = Box<dyn Fn(CpuLimitHit) + Send + Sync>; // SHIELD
static CPU_LIMIT_SINK: OnceLock<CpuLimitSink> = OnceLock::new(); // SHIELD

#[doc(hidden)]
pub fn set_cpu_limit_sink(sink: CpuLimitSink) { // SHIELD
    let _ = CPU_LIMIT_SINK.set(sink); // SHIELD
} // SHIELD

fn report_cut( // SHIELD
    state: &ActorRuntimeState, // SHIELD
    context: &IoContext,
    kind: &'static str,
    cut: &turn_watch::Cut, // SHIELD
) { // SHIELD
    if matches!(cut, turn_watch::Cut::Memory) { // SHIELD
        let cell = context.instance.as_ref().map(|instance| instance.scope.as_str()); // SHIELD
        let (script, loaded_worker) = state.whose_code(); // SHIELD
        let loaded_worker = Some(loaded_worker).filter(|name| !name.is_empty()); // SHIELD
        tracing::warn!(event = "memory_limit_exceeded", cell = cell.unwrap_or_default(), script, loaded_worker, kind, "an isolate went past its memory limit"); // SHIELD
        return; // SHIELD
    } // SHIELD
    let turn_watch::Cut::Limit(limit_ms) = cut else { // SHIELD
        return; // SHIELD
    }; // SHIELD
    let (script, loaded_worker) = state.whose_code(); // SHIELD
    let hit = CpuLimitHit { // SHIELD
        cell: context // SHIELD
            .instance // SHIELD
            .as_ref() // SHIELD
            .map(|instance| instance.scope.clone()) // SHIELD
            .unwrap_or_default(),
        script: script.to_string(), // SHIELD
        loaded_worker: loaded_worker.to_string(), // SHIELD
        kind, // SHIELD
        used: context.allowance.used(), // SHIELD
        limit_ms: *limit_ms, // SHIELD
        request: context.host_request(), // SHIELD
    }; // SHIELD
    match CPU_LIMIT_SINK.get() { // SHIELD
        Some(sink) => sink(hit), // SHIELD
        None => { // SHIELD
            let used_ms = hit.used.as_millis() as u64; // SHIELD
            tracing::warn!(event = "cpu_limit_exceeded", cell = %hit.cell, script = %hit.script, loaded_worker = %hit.loaded_worker, kind, used_ms, limit_ms, "an invocation used up its CPU limit"); // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

fn fail_reset_event(tc: &mut v8::PinScope, entry: &mut InFlight, failure: String) { // SHIELD
    entry.ended = true; // SHIELD
    let guard = CurrentGuard::enter(entry.context.clone());
    let _ = end_event_context(tc);
    drop(guard);
    entry.fail_in_turn(anyhow!(failure)); // SHIELD
    entry.background = None;
    entry.abandon();
    ws_capture_flush_touched(tc, &entry.runtime_state);
}

pub type Op = (u64, asyncrt::OpFuture);

fn adopt(entry: &mut InFlight) -> Vec<Op> {
    let spawns = asyncrt::drain_spawns();
    let mine = entry.context.continuation_id();
    let mut ops = Vec::with_capacity(spawns.len());
    for (id, future, lifetime, owner) in spawns {
        if let Some(owner) = owner.filter(|owner| Some(*owner) != mine) {
            entry.hand_op(owner, id, future, lifetime);
            continue;
        }
        sections::assign(id, lifetime, entry.scope.as_deref()); // SHIELD
        entry.own_op(id, lifetime); // SHIELD
        ops.push((id, future));
    }
    ops
}

enum Begun {
    Running(Box<InFlight>),
    Nothing,
}

fn begin<'s>(
    tc: &mut v8::PinScope<'s, '_>,
    fetch: v8::Local<'s, v8::Function>,
    job: crate::WorkerJob,
) -> Begun {
    let job = match job {
        crate::WorkerJob::Rpc {
            entrypoint,
            operation,
            props,
            invocation_limits,
            host_request, // SHIELD
            reply,
        } => {
            return begin_entrypoint_rpc(
                tc,
                &entrypoint,
                operation,
                props,
                invocation_limits,
                host_request, // SHIELD
                reply,
            );
        }
        crate::WorkerJob::Queue {
            batch,
            host_request, // SHIELD
            reply,
            ..
        } => {
            return begin_queue(tc, batch, host_request, reply); // SHIELD
        }
        job => job,
    };
    let crate::WorkerJob::Fetch {
        entrypoint,
        invocation_limits,
        url,
        method,
        body,
        headers,
        request_id,
        tail_report,
        reply,
        ..
    } = job
    else {
        return Begun::Nothing;
    };
    let runtime_state = actor_runtime_state(tc);
    let tail_reporting = tail_report.is_some();
    debug_assert!(
        !tail_reporting || runtime_state.tail_reporting,
        "a tail report reached a Worker that was loaded without tails",
    );
    let context = IoContext::with_options(
        runtime_state.isolate, // SHIELD
        effective_resource_limits(runtime_state.resource_limits, invocation_limits),
        tail_reporting,
    )
    .with_token(&runtime_state); // SHIELD
    if let Some(stream_id) = body.stream_id() {
        context.own_body_stream(stream_id);
    }
    context.set_host_request(request_id); // SHIELD
    if let (true, Some(request_id)) = (runtime_state.grants.is_some(), request_id) { // SHIELD
        ends_with(request_id, turn_watch::EventEnd::of_loaded_code(&runtime_state, &context)); // SHIELD
    }
    let guard = CurrentGuard::enter(context.clone());
    install_io_context(tc, &context); // SHIELD
    turn_watch::charge(&runtime_state, &context); // SHIELD
    let target = match entrypoint {
        Some(entrypoint) if entrypoint.name != "default" => FetchTarget::Entrypoint(entrypoint), // SHIELD
        called => FetchTarget::Default(fetch, called), // SHIELD
    };
    let started = start_fetch(tc, target, &url, &method, body, &headers, request_id);
    let tail_headers = tail_request_headers(&headers);
    let mut tail_report = tail_report.map(|reply| TailReportState {
        reply,
        script_name: runtime_state.script_name.clone(),
        event_timestamp: unix_now_ms(),
        url,
        method,
        headers: tail_headers,
        response_status: None,
        failure: None,
    });
    let promise = started.and_then(|(ret, active)| match ret.try_cast::<v8::Promise>() { // SHIELD
        Ok(promise) => Ok((promise, active)),
        Err(_) => resolved_promise(tc, ret).map(|promise| (promise, active)),
    });
    let promise = promise.or_else(|error| Ok((stopped_at_once(tc).ok_or(error)?, None))); // SHIELD
    match promise {
        Ok((promise, active_request_id)) => {
            run_its_microtasks(tc); // SHIELD
            let entry = InFlight {
                runtime_state: turn_watch::Held::by_an_event(runtime_state), // SHIELD
                promise: v8::Global::new(tc, promise),
                context,
                scope: None,
                writes_before: None,
                request_id,
                active_request_id,
                reply: Some(Answer::Fetch(reply)),
                background: None,
                completed_cell_event: false,
                ops: std::collections::HashSet::new(),
                io_context_ops: std::collections::HashMap::new(),
                unrefed_ops: std::collections::HashSet::new(),
                facet_events: std::collections::HashSet::new(), // SHIELD
                alarm: None,
                failed_alarm: None, // SHIELD
                alarm_time: None, // SHIELD
                ended: false, // SHIELD
                started: Instant::now(),
                tail_report,
            };
            drop(guard);
            Begun::Running(Box::new(entry))
        }
        Err(error) => {
            if let Some(mut report) = tail_report.take() {
                report.record_failure(format!("{error:#}"));
                report.finish(&context);
            }
            drop(guard);
            let _ = reply.send(Err(error));
            Begun::Nothing
        }
    }
}

fn begin_entrypoint_rpc(
    tc: &mut v8::PinScope,
    entrypoint: &str,
    operation: crate::WorkerRpcOperation,
    props: crate::Props, // SHIELD
    invocation_limits: Option<ResourceLimits>,
    host_request: Option<RequestId>, // SHIELD
    reply: tokio::sync::oneshot::Sender<Result<Vec<u8>>>,
) -> Begun {
    let runtime_state = actor_runtime_state(tc);
    let context = IoContext::with_resource_limits( // SHIELD
        runtime_state.isolate, // SHIELD
        effective_resource_limits(runtime_state.resource_limits, invocation_limits),
    )
    .with_token(&runtime_state); // SHIELD
    context.set_host_request(host_request); // SHIELD
    let loaded = runtime_state.grants.is_some(); // SHIELD
    if let (true, Some(request_id)) = (loaded, host_request) { // SHIELD
        ends_with(request_id, turn_watch::EventEnd::of_loaded_code(&runtime_state, &context)); // SHIELD
    }
    let guard = CurrentGuard::enter(context.clone());
    install_io_context(tc, &context); // SHIELD
    turn_watch::charge(&runtime_state, &context); // SHIELD
    let started = (|| {
        let f = internal_function(tc, "__dispatchEntrypointRpc")?;
        let entrypoint = v8::String::new(tc, entrypoint).unwrap();
        let (path, args) = match operation {
            crate::WorkerRpcOperation::Get { path } => (path, v8::null(tc).into()),
            crate::WorkerRpcOperation::Call { path, args } => (path, bytes_value(tc, args)),
        };
        let path = path
            .iter()
            .map(|part| v8::String::new(tc, part).unwrap().into())
            .collect::<Vec<v8::Local<v8::Value>>>();
        let path = v8::Array::new_with_elements(tc, &path);
        let local = v8::Boolean::new(tc, false);
        let props = props_value(tc, props); // SHIELD
        let recv = v8::undefined(tc).into();
        begin_event_context(tc)?;
        let ret = f
            .call(
                tc,
                recv,
                &[entrypoint.into(), path.into(), args, local.into(), props],
            )
            .ok_or_else(|| anyhow!("entrypoint RPC threw"))?;
        match ret.try_cast::<v8::Promise>() {
            Ok(promise) => Ok(promise),
            Err(_) => resolved_promise(tc, ret),
        }
    })();
    let started = started.or_else(|error| stopped_at_once(tc).ok_or(error)); // SHIELD
    let event_started = Instant::now();
    match started {
        Ok(promise) => {
            run_its_microtasks(tc); // SHIELD
            let entry = InFlight {
                runtime_state: turn_watch::Held::by_an_event(actor_runtime_state(tc)), // SHIELD
                promise: v8::Global::new(tc, promise),
                context,
                scope: None,
                writes_before: None,
                request_id: host_request.filter(|_| loaded), // SHIELD
                active_request_id: None,
                reply: Some(Answer::Rpc(reply)),
                background: None,
                completed_cell_event: false,
                ops: std::collections::HashSet::new(),
                io_context_ops: std::collections::HashMap::new(),
                unrefed_ops: std::collections::HashSet::new(),
                facet_events: std::collections::HashSet::new(), // SHIELD
                alarm: None,
                failed_alarm: None, // SHIELD
                alarm_time: None, // SHIELD
                ended: false, // SHIELD
                started: event_started,
                tail_report: None,
            };
            drop(guard);
            Begun::Running(Box::new(entry))
        }
        Err(error) => {
            let _ = end_event_context(tc);
            drop(guard);
            let _ = reply.send(Err(error));
            Begun::Nothing
        }
    }
}

fn queue_property<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    object: v8::Local<'s, v8::Object>,
    name: &str,
) -> Result<v8::Local<'s, v8::Value>> {
    let key = v8::String::new(scope, name).unwrap();
    object
        .get(scope, key.into())
        .ok_or_else(|| anyhow!("queue result has no {name}"))
}

fn queue_bool<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    object: v8::Local<'s, v8::Object>,
    name: &str,
) -> Result<bool> {
    let value = queue_property(scope, object, name)?;
    anyhow::ensure!(value.is_boolean(), "queue result {name} is not a boolean");
    Ok(value.boolean_value(scope))
}

fn queue_delay<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    object: v8::Local<'s, v8::Object>,
) -> Result<Option<i32>> {
    let value = queue_property(scope, object, "delaySeconds")?;
    if value.is_undefined() {
        return Ok(None);
    }
    value
        .int32_value(scope)
        .map(Some)
        .ok_or_else(|| anyhow!("queue retry delaySeconds is not a 32-bit integer"))
}

fn queue_string_array<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    object: v8::Local<'s, v8::Object>,
    name: &str,
) -> Result<Vec<String>> {
    let value = queue_property(scope, object, name)?;
    let array: v8::Local<v8::Array> = value
        .try_into()
        .map_err(|_| anyhow!("queue result {name} is not an array"))?;
    (0..array.length())
        .map(|index| {
            let value = array
                .get_index(scope, index)
                .ok_or_else(|| anyhow!("queue result {name}[{index}] is missing"))?;
            anyhow::ensure!(
                value.is_string(),
                "queue result {name}[{index}] is not a string"
            );
            Ok(value.to_rust_string_lossy(scope))
        })
        .collect()
}

fn read_queue_result<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    value: v8::Local<'s, v8::Value>,
) -> Result<QueueDispatchResult> {
    let object: v8::Local<v8::Object> = value
        .try_into()
        .map_err(|_| anyhow!("queue handler answered a non-object"))?;
    let outcome = queue_property(scope, object, "outcome")?;
    anyhow::ensure!(outcome.is_string(), "queue result outcome is not a string");
    let outcome = match outcome.to_rust_string_lossy(scope).as_str() {
        "ok" => QueueOutcome::Ok,
        "exception" => QueueOutcome::Exception,
        outcome => return Err(anyhow!("unknown queue result outcome {outcome}")),
    };
    let error = queue_property(scope, object, "error")?;
    let error = if error.is_undefined() {
        None
    } else {
        anyhow::ensure!(error.is_string(), "queue result error is not a string");
        Some(error.to_rust_string_lossy(scope))
    };
    let retry_batch: v8::Local<v8::Object> = queue_property(scope, object, "retryBatch")?
        .try_into()
        .map_err(|_| anyhow!("queue result retryBatch is not an object"))?;
    let retries = queue_property(scope, object, "retryMessages")?;
    let retries: v8::Local<v8::Array> = retries
        .try_into()
        .map_err(|_| anyhow!("queue result retryMessages is not an array"))?;
    let mut retry_messages = Vec::with_capacity(retries.length() as usize);
    for index in 0..retries.length() {
        let retry: v8::Local<v8::Object> = retries
            .get_index(scope, index)
            .ok_or_else(|| anyhow!("queue result retryMessages[{index}] is missing"))?
            .try_into()
            .map_err(|_| anyhow!("queue result retryMessages[{index}] is not an object"))?;
        let msg_id = queue_property(scope, retry, "msgId")?;
        anyhow::ensure!(
            msg_id.is_string(),
            "queue result retryMessages[{index}].msgId is not a string"
        );
        retry_messages.push(QueueRetryMessage {
            msg_id: msg_id.to_rust_string_lossy(scope),
            delay_seconds: queue_delay(scope, retry)?,
        });
    }
    Ok(QueueDispatchResult {
        outcome,
        error,
        ack_all: queue_bool(scope, object, "ackAll")?,
        retry_batch: QueueRetryBatch {
            retry: queue_bool(scope, retry_batch, "retry")?,
            delay_seconds: queue_delay(scope, retry_batch)?,
        },
        explicit_acks: queue_string_array(scope, object, "explicitAcks")?,
        retry_messages,
    })
}

fn set_queue_property<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    object: v8::Local<'s, v8::Object>,
    name: &str,
    value: v8::Local<'s, v8::Value>,
) -> Result<()> {
    let key = v8::String::new(scope, name).unwrap();
    anyhow::ensure!(
        object.create_data_property(scope, key.into(), value) == Some(true),
        "could not construct queue batch field {name}"
    );
    Ok(())
}

fn queue_batch_value<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    batch: QueueBatch,
) -> Result<v8::Local<'s, v8::Value>> {
    let QueueBatch {
        queue,
        messages,
        metrics,
    } = batch;
    let mut message_values = Vec::with_capacity(messages.len());
    for message in messages {
        let object = v8::Object::new(scope);
        let id = v8::String::new(scope, &message.id).unwrap();
        set_queue_property(scope, object, "id", id.into())?;
        let timestamp = v8::Number::new(scope, message.timestamp_ms as f64);
        set_queue_property(scope, object, "timestamp", timestamp.into())?;
        let body = bytes_value(scope, message.body);
        set_queue_property(scope, object, "body", body)?;
        let content_type = v8::String::new(scope, message.content_type.as_str()).unwrap();
        set_queue_property(scope, object, "contentType", content_type.into())?;
        let attempts = v8::Integer::new_from_unsigned(scope, u32::from(message.attempts));
        set_queue_property(scope, object, "attempts", attempts.into())?;
        message_values.push(object.into());
    }

    let metrics_value = v8::Object::new(scope);
    let count = v8::Number::new(scope, metrics.backlog_count);
    set_queue_property(scope, metrics_value, "backlogCount", count.into())?;
    let bytes = v8::Number::new(scope, metrics.backlog_bytes);
    set_queue_property(scope, metrics_value, "backlogBytes", bytes.into())?;
    let oldest = match metrics.oldest_message_timestamp_ms {
        Some(timestamp) => v8::Number::new(scope, timestamp as f64).into(),
        None => v8::undefined(scope).into(),
    };
    set_queue_property(scope, metrics_value, "oldestMessageTimestamp", oldest)?;

    let value = v8::Object::new(scope);
    let queue = v8::String::new(scope, &queue).unwrap();
    set_queue_property(scope, value, "queue", queue.into())?;
    let messages = v8::Array::new_with_elements(scope, &message_values);
    set_queue_property(scope, value, "messages", messages.into())?;
    set_queue_property(scope, value, "metrics", metrics_value.into())?;
    Ok(value.into())
}

pub(crate) fn over_budget(budget: Duration) -> String { // SHIELD
    format!("handler exceeded {} budget", whole_seconds_or_ms(budget)) // SHIELD
} // SHIELD

pub(crate) fn nobody_waited(nobody_waits: Duration) -> String { // SHIELD
    format!( // SHIELD
        "handler ran {} after its caller left; nobody waited any more", // SHIELD
        whole_seconds_or_ms(nobody_waits) // SHIELD
    ) // SHIELD
} // SHIELD

pub(crate) fn wait_until_unwaited(nobody_waits: Duration) -> String { // SHIELD
    format!( // SHIELD
        "waitUntil work ran {} after the answer; nobody waited any more", // SHIELD
        whole_seconds_or_ms(nobody_waits) // SHIELD
    ) // SHIELD
} // SHIELD

fn unanswered(at_most: Duration) -> String { // SHIELD
    format!( // SHIELD
        "the RPC stub has not answered {} after a call by code whose own event is over; nothing waits for it any more", // SHIELD
        whole_seconds_or_ms(at_most) // SHIELD
    ) // SHIELD
} // SHIELD

fn whole_seconds_or_ms(duration: Duration) -> String { // SHIELD
    if duration.subsec_millis() == 0 { // SHIELD
        format!("{}s", duration.as_secs()) // SHIELD
    } else { // SHIELD
        format!("{}ms", duration.as_millis()) // SHIELD
    } // SHIELD
} // SHIELD

pub(crate) const WAITS_ON_NOTHING: &str = "handler is waiting on nothing"; // SHIELD

pub(crate) const HUNG: &str = "The Workers runtime canceled this request because it detected that your Worker's code had hung and would never generate a response. Refer to: https://developers.cloudflare.com/workers/observability/errors/"; // SHIELD

fn queue_settlement<'s>(scope: &mut v8::PinScope<'s, '_>) -> Result<v8::Local<'s, v8::Object>> { // SHIELD
    let undefined = v8::undefined(scope).into();
    let no = v8::Boolean::new(scope, false).into(); // SHIELD
    let retry_batch = v8::Object::new(scope); // SHIELD
    set_queue_property(scope, retry_batch, "retry", no)?; // SHIELD
    set_queue_property(scope, retry_batch, "delaySeconds", undefined)?; // SHIELD
    let settlement = v8::Object::new(scope); // SHIELD
    let outcome = v8::String::new(scope, "ok").unwrap().into(); // SHIELD
    set_queue_property(scope, settlement, "outcome", outcome)?; // SHIELD
    set_queue_property(scope, settlement, "error", undefined)?; // SHIELD
    set_queue_property(scope, settlement, "ackAll", no)?; // SHIELD
    set_queue_property(scope, settlement, "retryBatch", retry_batch.into())?; // SHIELD
    for name in ["explicitAcks", "retryMessages"] { // SHIELD
        let none = v8::Array::new(scope, 0).into(); // SHIELD
        set_queue_property(scope, settlement, name, none)?; // SHIELD
    } // SHIELD
    set_queue_property(scope, settlement, "closed", no)?; // SHIELD
    Ok(settlement) // SHIELD
} // SHIELD

fn cut_queue_result<'s>( // SHIELD
    scope: &mut v8::PinScope<'s, '_>,
    settlement: v8::Local<'s, v8::Object>, // SHIELD
    why: String, // SHIELD
) -> Result<QueueDispatchResult> {
    let closed = v8::Boolean::new(scope, true).into(); // SHIELD
    set_queue_property(scope, settlement, "closed", closed)?; // SHIELD
    let settled = read_queue_result(scope, settlement.into())?; // SHIELD
    Ok(QueueDispatchResult {
        outcome: QueueOutcome::Cut, // SHIELD
        error: Some(why), // SHIELD
        ..settled // SHIELD
    }) // SHIELD
}

fn begin_queue(
    tc: &mut v8::PinScope,
    batch: QueueBatch,
    host_request: Option<RequestId>, // SHIELD
    reply: tokio::sync::oneshot::Sender<Result<QueueDispatchResult>>,
) -> Begun {
    let runtime_state = actor_runtime_state(tc);
    let context =
        IoContext::with_resource_limits(runtime_state.isolate, runtime_state.resource_limits) // SHIELD
            .with_token(&runtime_state); // SHIELD
    context.set_host_request(host_request); // SHIELD
    let guard = CurrentGuard::enter(context.clone());
    install_io_context(tc, &context); // SHIELD
    turn_watch::charge(&runtime_state, &context); // SHIELD
    let settlement = queue_settlement(tc); // SHIELD
    let started = (|| {
        let dispatch = internal_function(tc, "__dispatchEntrypointQueue")?;
        let batch = queue_batch_value(tc, batch)?;
        let settlement = *settlement.as_ref().map_err(|error| anyhow!("{error:#}"))?; // SHIELD
        let entrypoint = v8::String::new(tc, "default").unwrap();
        let recv = v8::undefined(tc).into();
        begin_event_context(tc)?;
        let ret = dispatch
            .call(tc, recv, &[entrypoint.into(), batch, settlement.into()]) // SHIELD
            .ok_or_else(|| anyhow!("queue dispatch threw"))?;
        match ret.try_cast::<v8::Promise>() {
            Ok(promise) => Ok(promise),
            Err(_) => resolved_promise(tc, ret),
        }
    })();
    let started = started.or_else(|error| stopped_at_once(tc).ok_or(error)); // SHIELD
    match started.and_then(|promise| Ok((promise, settlement?))) { // SHIELD
        Ok((promise, settlement)) => { // SHIELD
            run_its_microtasks(tc); // SHIELD
            let entry = InFlight {
                runtime_state: turn_watch::Held::by_an_event(actor_runtime_state(tc)), // SHIELD
                promise: v8::Global::new(tc, promise),
                context,
                scope: None,
                writes_before: None,
                request_id: None,
                active_request_id: None,
                reply: Some(Answer::Queue(reply, v8::Global::new(tc, settlement))), // SHIELD
                background: None,
                completed_cell_event: false,
                ops: std::collections::HashSet::new(),
                io_context_ops: std::collections::HashMap::new(),
                unrefed_ops: std::collections::HashSet::new(),
                facet_events: std::collections::HashSet::new(), // SHIELD
                alarm: None,
                failed_alarm: None, // SHIELD
                alarm_time: None, // SHIELD
                ended: false, // SHIELD
                started: Instant::now(),
                tail_report: None,
            };
            drop(guard);
            Begun::Running(Box::new(entry))
        }
        Err(error) => {
            let _ = end_event_context(tc);
            let _ = take_execution_termination(tc); // SHIELD
            drop(guard);
            let _ = reply.send(Err(error));
            Begun::Nothing
        }
    }
}

fn rpc_data_value<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    data: RpcData,
) -> Result<v8::Local<'s, v8::Value>> {
    Ok(match data { // SHIELD
        RpcData::Json(json) => v8::String::new(scope, &json)
            .ok_or_else(|| anyhow!("the arguments are longer than a string can be"))? // SHIELD
            .into(),
        RpcData::V8(bytes) => bytes_value(scope, bytes.into()),
    })
}

fn rpc_data_ret(scope: &mut v8::PinScope, ret: v8::Local<v8::Value>) -> RpcData {
    match view_bytes(ret) {
        Some(bytes) => RpcData::V8(bytes.into()),
        None => RpcData::Json(ret.to_rust_string_lossy(scope)),
    }
}

pub(crate) fn unix_now_ms() -> i64 { // SHIELD
    crate::fleet_clock::now_ms() // SHIELD
}

fn send_and_end<T>(
    tc: &mut v8::PinScope,
    reply: tokio::sync::oneshot::Sender<Result<T>>,
    value: Result<T>,
) -> Option<v8::Global<v8::Promise>>
where
    T: Send + 'static,
{
    if value.is_err() { // SHIELD
        current_context().breaks_off(); // SHIELD
    }
    let background = end_event_context(tc).ok().flatten();
    drop(reply.send(value));
    background.map(|promise| v8::Global::new(tc, promise))
}

fn gate_positions(scope: &str, writes_before: Option<u64>) -> Result<(Option<AskedSave>, Option<u64>)> { // SHIELD
    let sample = storage::write_position(scope)?;
    Ok(match write_delta(writes_before, sample) { // SHIELD
        Some(position) => (Some(storage::ask_proof(scope, position)), None), // SHIELD
        None => (None, storage::observed_position(scope, sample)), // SHIELD
    }) // SHIELD
}

pub(crate) fn write_delta(before: Option<u64>, after: Option<u64>) -> Option<u64> {
    match (before, after) {
        (Some(before), Some(after)) if after > before => Some(after),
        _ => None,
    }
}

pub(crate) fn runtime_supplies(scope: &str) -> bool { // SHIELD
    RuntimeClass::of(scope).is_some() // SHIELD
} // SHIELD

pub(crate) fn is_workflow(scope: &str) -> bool { // SHIELD
    RuntimeClass::of(scope) == Some(RuntimeClass::Workflow) // SHIELD
} // SHIELD

fn is_queue(scope: &str) -> bool { // SHIELD
    RuntimeClass::of(scope) == Some(RuntimeClass::Queue) // SHIELD
} // SHIELD

fn is_cron(scope: &str) -> bool { // SHIELD
    RuntimeClass::of(scope) == Some(RuntimeClass::Cron) // SHIELD
} // SHIELD

fn cell_cpu_limit_ms(scope: &str, declared: Option<ResourceLimits>) -> Option<u32> { // SHIELD
    let declared = declared.and_then(|limits| limits.cpu_ms); // SHIELD
    if !RuntimeClass::of(scope).is_some_and(RuntimeClass::is_shared) { // SHIELD
        return declared; // SHIELD
    } // SHIELD
    let default = crate::engine_api::default_cpu_limit_ms()?; // SHIELD
    Some(declared.map_or(default, |declared| declared.max(default))) // SHIELD
} // SHIELD

#[derive(Debug)]
pub struct AlarmNotAdmitted(pub String); // SHIELD

impl std::fmt::Display for AlarmNotAdmitted { // SHIELD
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for AlarmNotAdmitted {} // SHIELD

pub struct NotBegun(pub(crate) Option<CallOrder>); // SHIELD

impl NotBegun { // SHIELD
    pub fn into_order(self) -> Option<CallOrder> { // SHIELD
        self.0
    }
}

impl std::fmt::Debug for NotBegun { // SHIELD
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NotBegun") // SHIELD
    }
}

impl std::fmt::Display for NotBegun { // SHIELD
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(STOPPING) // SHIELD
    }
}

impl std::error::Error for NotBegun {} // SHIELD

#[derive(Debug)]
pub struct AlarmUnread; // SHIELD

impl std::fmt::Display for AlarmUnread { // SHIELD
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the alarm could not be read") // SHIELD
    } // SHIELD
} // SHIELD

struct AlarmClaim {
    fired_ms: i64, // SHIELD
    ran_out: AtomicBool, // SHIELD
    to_blame_at: Holds, // SHIELD
    settled: AtomicBool, // SHIELD
    refused: AtomicBool, // SHIELD
} // SHIELD

impl AlarmClaim { // SHIELD
    fn settle(&self, scope: &str, ok: bool, counts_against_limit: bool) { // SHIELD
        if self.settled.swap(true, Ordering::AcqRel) { // SHIELD
            return; // SHIELD
        } // SHIELD
        let now_ms = if is_cron(scope) { // SHIELD
            self.fired_ms // SHIELD
        } else { // SHIELD
            unix_now_ms() // SHIELD
        }; // SHIELD
        let failed = counts_against_limit || self.ran_out.load(Ordering::Acquire); // SHIELD
        let counts = failed && !runtime_supplies(scope); // SHIELD
        turn_watch::uninterrupted(|| { // SHIELD
            if ok {
                storage::finish_alarm_handler(scope, true, now_ms);
            } else {
                storage::finish_alarm_handler_with_retry_policy(
                    scope,
                    false,
                    now_ms,
                    counts,
                );
            }
        });
    }
}

fn start_cell_event<'s>(
    tc: &mut v8::PinScope<'s, '_>,
    scope: &str,
    answer: Answer,
    request_id: Option<RequestId>,
    calling: Option<Calling>, // SHIELD
    body_stream_id: Option<BodyRef>, // SHIELD
    capture_frames: bool,
    call: impl FnOnce(&mut v8::PinScope<'s, '_>) -> Result<v8::Local<'s, v8::Value>>,
) -> Begun {
    let runtime_state = actor_runtime_state(tc);
    let instance = turn_watch::instance(&runtime_state, scope, || { // SHIELD
        cell_cpu_limit_ms(scope, runtime_state.resource_limits) // SHIELD
    }); // SHIELD
    instance.allowance.restart(); // SHIELD
    let context = IoContext::tracked(&runtime_state, &instance); // SHIELD
    if let Some(stream_id) = body_stream_id {
        context.own_body_stream(stream_id);
    }
    context.set_host_request(request_id); // SHIELD
    if let Some(calling) = calling { // SHIELD
        context.run_for_caller(calling); // SHIELD
    } // SHIELD
    if let Some(request_id) = request_id {
        ends_with(request_id, turn_watch::EventEnd::of(&runtime_state, &instance)); // SHIELD
    }
    let guard = CurrentGuard::enter(context.clone());
    let previous_io_context = install_io_context(tc, &context);
    turn_watch::charge(&runtime_state, &context); // SHIELD
    let writes_before = storage::event_start_position(scope);
    context.egress.lock().unwrap().push(EgressFrame {
        storage: scope.to_string(),
        before: writes_before.unwrap_or(0),
        root: storage::embedded_root_gate(scope),
        end: turn_watch::EventEnd::of(&runtime_state, &instance), // SHIELD
    });
    if capture_frames {
        ws_capture_begin();
    }
    let event_started = Instant::now();
    let started = (|| {
        begin_event_context(tc)?;
        let ret = call(tc)?;
        match ret.try_cast::<v8::Promise>() {
            Ok(promise) => Ok(promise),
            Err(_) => resolved_promise(tc, ret),
        }
    })();
    let started = match started { // SHIELD
        Err(_) if turn_watch::cut(&runtime_state).is_some() => { // SHIELD
            tc.cancel_terminate_execution(); // SHIELD
            let undefined = v8::undefined(tc).into();
            resolved_promise(tc, undefined) // SHIELD
        } // SHIELD
        started => started, // SHIELD
    }; // SHIELD
    match started {
        Ok(promise) => {
            tc.perform_microtask_checkpoint();
            if capture_frames {
                ws_capture_set_promise(&context, v8::Global::new(tc, promise));
            }
            let entry = InFlight {
                runtime_state: turn_watch::Held::by_an_event(runtime_state.clone()), // SHIELD
                promise: v8::Global::new(tc, promise),
                context,
                scope: Some(scope.to_string()),
                writes_before,
                request_id,
                active_request_id: None,
                reply: Some(answer),
                background: None,
                completed_cell_event: false,
                ops: std::collections::HashSet::new(),
                io_context_ops: std::collections::HashMap::new(),
                unrefed_ops: std::collections::HashSet::new(),
                facet_events: std::collections::HashSet::new(), // SHIELD
                alarm: None,
                failed_alarm: None, // SHIELD
                alarm_time: None, // SHIELD
                ended: false, // SHIELD
                started: event_started,
                tail_report: None,
            };
            restore_io_context(tc, previous_io_context);
            drop(guard);
            Begun::Running(Box::new(entry))
        }
        Err(error) => {
            let error = take_execution_termination(tc).unwrap_or(error); // SHIELD
            let error = match gate_positions(scope, writes_before) {
                Ok(positions) => fail_in_turn_error(error, positions),
                Err(sample) => sample,
            };
            let background = end_event_context(tc)
                .ok()
                .flatten()
                .map(|promise| v8::Global::new(tc, promise));
            if matches!(&answer, Answer::WsMessage(_)) {
                ws_capture_discard(&context);
            }
            answer.fail(error);
            let begun = if background.is_none() { // SHIELD
                Begun::Nothing
            } else {
                let undefined = v8::undefined(tc).into();
                let promise = resolved_promise(tc, undefined)
                    .expect("a finishing cell event can create a resolved promise");
                Begun::Running(Box::new(InFlight {
                    runtime_state: turn_watch::Held::by_an_event(runtime_state), // SHIELD
                    promise: v8::Global::new(tc, promise),
                    context,
                    scope: Some(scope.to_string()),
                    writes_before,
                    request_id,
                    active_request_id: None,
                    reply: None,
                    background,
                    completed_cell_event: false,
                    ops: std::collections::HashSet::new(),
                    io_context_ops: std::collections::HashMap::new(),
                    unrefed_ops: std::collections::HashSet::new(),
                    facet_events: std::collections::HashSet::new(), // SHIELD
                    alarm: None,
                    failed_alarm: None, // SHIELD
                    alarm_time: None, // SHIELD
                    ended: false, // SHIELD
                    started: event_started,
                    tail_report: None,
                }))
            };
            restore_io_context(tc, previous_io_context);
            drop(guard);
            begun
        }
    }
}

fn socket_refusal(scope: &str, ws_id: u64, facet_opening: Option<u64>) -> Option<anyhow::Error> { // SHIELD
    if facet_opening.is_some_and(|opening| storage::facet_opening(scope) != Some(opening)) { // SHIELD
        return Some(anyhow!("the Durable Object facet that holds this WebSocket is no longer running")); // SHIELD
    } // SHIELD
    (!crate::ws_registry::ws_is_held(ws_id)).then(|| anyhow!("the Durable Object holds this WebSocket no more")) // SHIELD
}

fn begin_cell(tc: &mut v8::PinScope, job: CellJob, event_time: i64) -> Begun {
    end_cut_instance(tc, job.scope()); // SHIELD
    if let Some(cut) = job.facet().and_then(|run| run.ended()) { // SHIELD
        job.fail(cut.error(None)); // SHIELD
        return Begun::Nothing;
    }
    match job {
        CellJob::Fetch {
            request_id,
            scope,
            name,
            url,
            method,
            body,
            headers,
            reply,
            order: _,
            facet,
        } => {
            if let Err(error) = register_actor_name(tc, &scope, name.as_deref()) {
                let _ = reply.send(Err(error));
                return Begun::Nothing;
            }
            let body_stream_id = body.stream_id();
            start_cell_event(
                tc,
                &scope,
                Answer::Fetch(reply),
                request_id,
                facet.map(|call| call.calling), // SHIELD
                body_stream_id,
                false,
                |tc| {
                    let f = internal_function(tc, "__dispatchTo")?;
                    let (body_value, stream_id) = match body {
                        RequestBody::Bytes(bytes) => {
                            (bytes_value(tc, bytes.into()), v8::null(tc).into())
                        }
                        RequestBody::Stream(body) => ( // SHIELD
                            v8::undefined(tc).into(),
                            v8::Number::new(tc, body.number() as f64).into(), // SHIELD
                        ),
                    };
                    let arguments = [
                        v8::String::new(tc, &scope).unwrap().into(),
                        v8::String::new(tc, &url).unwrap().into(),
                        v8::String::new(tc, &method).unwrap().into(),
                        body_value,
                        v8::String::new(tc, &serde_json::to_string(&headers)?)
                            .unwrap()
                            .into(),
                        match request_id {
                            Some(id) => v8::String::new(tc, &request_id_string(id)).unwrap().into(),
                            None => v8::null(tc).into(),
                        },
                        stream_id,
                    ];
                    let recv = v8::undefined(tc).into();
                    f.call(tc, recv, &arguments)
                        .ok_or_else(|| anyhow!("dispatchTo threw"))
                },
            )
        }
        CellJob::Rpc {
            request_id,
            facet,
            order: _,
            scope,
            name,
            method,
            args,
            reply,
        } => {
            if let Err(error) = register_actor_name(tc, &scope, name.as_deref()) {
                let _ = reply.send(Err(error));
                return Begun::Nothing;
            }
            start_cell_event(
                tc,
                &scope,
                Answer::CellRpc(reply),
                request_id,
                facet.map(|call| call.calling), // SHIELD
                None,
                false,
                |tc| {
                    let f = internal_function(tc, "__dispatchRpc")?;
                    let arguments = [
                        v8::String::new(tc, &scope).unwrap().into(),
                        v8::String::new(tc, &method).unwrap().into(),
                        rpc_data_value(tc, args)?, // SHIELD
                    ];
                    let recv = v8::undefined(tc).into();
                    f.call(tc, recv, &arguments)
                        .ok_or_else(|| anyhow!("dispatchRpc threw"))
                },
            )
        }
        CellJob::Stub { scope, call, calling, reply, .. } => { // SHIELD
            if turn_watch::open_instance(&actor_runtime_state(tc), &scope).is_none() { // SHIELD
                return Begun::Nothing;
            }
            start_cell_event(tc, &scope, Answer::CellRpc(reply), None, Some(calling), None, false, |tc| { // SHIELD
                let f = internal_function(tc, "__dispatchStub")?; // SHIELD
                let arguments = [
                    v8::String::new(tc, &scope).unwrap().into(),
                    v8::String::new(tc, &call).unwrap().into(), // SHIELD
                ];
                let recv = v8::undefined(tc).into();
                f.call(tc, recv, &arguments).ok_or_else(|| anyhow!("dispatchStub threw")) // SHIELD
            }) // SHIELD
        }
        CellJob::WsOpen {
            scope,
            ws_id,
            facet_opening,
            request_id,
            protocol,
            reply,
        } => {
            if let Some(refusal) = socket_refusal(&scope, ws_id, facet_opening) { // SHIELD
                let _ = reply.send(Err(refusal));
                return Begun::Nothing;
            }
            start_cell_event(tc, &scope, Answer::Ack(reply), request_id, None, None, false, |tc| { // SHIELD
                let f = internal_function(tc, "__wsOpen")?;
                let arguments = [
                    v8::String::new(tc, &scope).unwrap().into(),
                    v8::Number::new(tc, ws_id as f64).into(),
                    v8::String::new(tc, &protocol).unwrap().into(),
                ];
                let recv = v8::undefined(tc).into();
                f.call(tc, recv, &arguments)
                    .ok_or_else(|| anyhow!("wsOpen threw"))
            })
        }
        CellJob::WsMessage {
            scope,
            ws_id,
            facet_opening,
            request_id,
            data,
            reply,
            ..
        } => {
            if let Some(refusal) = socket_refusal(&scope, ws_id, facet_opening) { // SHIELD
                let _ = reply.send(Err(refusal));
                return Begun::Nothing;
            }
            start_cell_event(
                tc,
                &scope,
                Answer::WsMessage(reply),
                request_id,
                None,
                None,
                true,
                |tc| {
                    let (name, data) = match data {
                        WsIn::Text(text) => {
                            let text = v8::String::new(tc, &text) // SHIELD
                                .ok_or_else(|| anyhow!("the message is longer than a string can be"))?; // SHIELD
                            ("__wsMessage", text.into()) // SHIELD
                        }
                        WsIn::Binary(bytes) => ("__wsBinary", bytes_value(tc, bytes)),
                    };
                    let f = internal_function(tc, name)?;
                    let arguments = [
                        v8::String::new(tc, &scope).unwrap().into(),
                        v8::Number::new(tc, ws_id as f64).into(),
                        data,
                    ];
                    let recv = v8::undefined(tc).into();
                    f.call(tc, recv, &arguments)
                        .ok_or_else(|| anyhow!("WebSocket message dispatch threw"))
                },
            )
        }
        CellJob::WsClosed {
            scope,
            ws_id,
            facet_opening,
            request_id,
            code,
            reason,
            was_clean,
            reply,
        } => {
            if socket_refusal(&scope, ws_id, facet_opening).is_some() { // SHIELD
                let _ = reply.send(Ok(None));
                return Begun::Nothing;
            }
            start_cell_event(tc, &scope, Answer::Ack(reply), request_id, None, None, false, |tc| { // SHIELD
                let f = internal_function(tc, "__wsClosed")?;
                let arguments = [
                    v8::String::new(tc, &scope).unwrap().into(),
                    v8::Number::new(tc, ws_id as f64).into(),
                    v8::Number::new(tc, f64::from(code)).into(),
                    v8::String::new(tc, &reason).unwrap().into(),
                    v8::Boolean::new(tc, was_clean).into(),
                ];
                let recv = v8::undefined(tc).into();
                f.call(tc, recv, &arguments)
                    .ok_or_else(|| anyhow!("wsClosed threw"))
            })
        }
        CellJob::Alarm {
            request_id,
            scope,
            scheduled_ms,
            claim,
            engine_deaths, // SHIELD
            time, // SHIELD
            reply,
        } => begin_alarm(
            tc,
            &scope,
            scheduled_ms,
            claim,
            engine_deaths, // SHIELD
            time, // SHIELD
            request_id, // SHIELD
            reply, // SHIELD
            event_time, // SHIELD
        ),
    }
}

fn begin_alarm(
    tc: &mut v8::PinScope,
    scope: &str,
    scheduled_ms: i64,
    claim: AlarmDispatch,
    engine_deaths: u32, // SHIELD
    time: Option<Duration>, // SHIELD
    request_id: Option<RequestId>,
    reply: AlarmReply, // SHIELD
    event_time: i64,
) -> Begun {
    if event_time < scheduled_ms {
        let _ = reply.send(Err(anyhow!("alarm dispatched before its deadline")));
        return Begun::Nothing;
    }
    let running = turn_watch::open_instance(&actor_runtime_state(tc), scope) // SHIELD
        .and_then(|open| open.alarm.lock().expect("alarm lock poisoned").clone()) // SHIELD
        .filter(|run| !run.settled.load(Ordering::Acquire)); // SHIELD
    if let Some(run) = running { // SHIELD
        if !run.refused.swap(true, Ordering::AcqRel) { // SHIELD
            tracing::info!(
                event = "alarm_run_refused", // SHIELD
                %scope, // SHIELD
                running_ms = event_time - run.fired_ms, // SHIELD
                "an alarm's run was refused while its previous one is not settled" // SHIELD
            ); // SHIELD
        } // SHIELD
        let refusal = AlarmNotAdmitted("the alarm's previous run is not settled".to_string()); // SHIELD
        let _ = reply.send(Err(anyhow::Error::new(refusal))); // SHIELD
        return Begun::Nothing;
    }
    let due_by = match claim {
        AlarmDispatch::Due => event_time,
    };
    let extra = if runtime_supplies(scope) { // SHIELD
        0 // SHIELD
    } else { // SHIELD
        i64::from(engine_deaths.saturating_sub(1)) // SHIELD
    }; // SHIELD
    if extra > 0 && storage::due_alarm_entry(scope, due_by).is_ok_and(|due| due.is_some()) { // SHIELD
        match storage::engine_deaths_give_up(scope, extra, unix_now_ms()) { // SHIELD
            Err(error) => {
                let _ = reply.send(Err(error.context(AlarmUnread))); // SHIELD
                return Begun::Nothing;
            }
            Ok(true) => {
                tracing::warn!(event = "alarm_given_up_after_engine_deaths", %scope, engine_deaths); // SHIELD
                let written = storage::write_position(scope); // SHIELD
                let alarm = storage::alarm_snapshot(scope).context(AlarmUnread); // SHIELD
                let asked = |position| storage::ask_proof(scope, position); // SHIELD
                let _ = reply.send(written.and_then(|written| Ok((alarm?, written.map(asked))))); // SHIELD
                return Begun::Nothing;
            }
            Ok(false) => {}
        }
    }
    let due = match storage::due_alarm_entry(scope, due_by) { // SHIELD
        Ok(due) => due, // SHIELD
        Err(error) => {
            let _ = reply.send(Err(error.context(AlarmUnread))); // SHIELD
            return Begun::Nothing;
        }
    };
    let Some((scheduled_at, retry)) = due else { // SHIELD
        let _ = reply.send( // SHIELD
            storage::alarm_snapshot(scope) // SHIELD
                .map(|alarm| (alarm, None)) // SHIELD
                .context(AlarmUnread), // SHIELD
        ); // SHIELD
        return Begun::Nothing;
    };
    let retry = retry + extra; // SHIELD
    if let Err(error) = storage::begin_alarm_handler(scope, scheduled_at, extra) { // SHIELD
        let _ = reply.send(Err(error.context(AlarmUnread))); // SHIELD
        return Begun::Nothing;
    }
    if retry > 0 {
        tc.low_memory_notification(); // SHIELD
    } // SHIELD
    let memory = tc.get_slot::<Arc<HeapLimitState>>().cloned(); // SHIELD
    let to_blame_at = memory.map_or_else(Holds::default, |state| state.to_blame_at(Holds::of(tc, &state))); // SHIELD
    fire_alarm_handler(
        tc,
        scope,
        scheduled_at,
        retry,
        Some(Arc::new(AlarmClaim { // SHIELD
            fired_ms: event_time, // SHIELD
            ran_out: AtomicBool::new(false), // SHIELD
            to_blame_at, // SHIELD
            settled: AtomicBool::new(false), // SHIELD
            refused: AtomicBool::new(false), // SHIELD
        })), // SHIELD
        time, // SHIELD
        request_id, // SHIELD
        reply, // SHIELD
    )
}

#[allow(clippy::too_many_arguments)]
fn fire_alarm_handler(
    tc: &mut v8::PinScope,
    scope: &str,
    scheduled_at: i64,
    retry: i64,
    claim: Option<Arc<AlarmClaim>>, // SHIELD
    time: Option<Duration>, // SHIELD
    request_id: Option<RequestId>,
    reply: AlarmReply, // SHIELD
) -> Begun { // SHIELD
    let alarm_time = time.map(|time| { // SHIELD
        let runtime_state = actor_runtime_state(tc);
        let instance = turn_watch::instance(&runtime_state, scope, || { // SHIELD
            cell_cpu_limit_ms(scope, runtime_state.resource_limits) // SHIELD
        }); // SHIELD
        turn_watch::arm_alarm_time(&runtime_state, &instance, time) // SHIELD
    }); // SHIELD
    let begun = start_cell_event(
        tc,
        scope,
        Answer::Alarm(reply),
        request_id,
        None,
        None,
        false,
        |tc| {
            let f = internal_function(tc, "__fireAlarm")?;
            let arguments = [
                v8::String::new(tc, scope).unwrap().into(),
                v8::Number::new(tc, scheduled_at as f64).into(),
                v8::Number::new(tc, retry as f64).into(),
            ];
            let recv = v8::undefined(tc).into();
            f.call(tc, recv, &arguments)
                .ok_or_else(|| anyhow!("alarm threw"))
        },
    );
    match begun {
        Begun::Running(mut entry) => {
            if let Some(instance) = &entry.context.instance { // SHIELD
                instance.alarm.lock().expect("alarm lock poisoned").clone_from(&claim); // SHIELD
            } // SHIELD
            entry.alarm = claim;
            entry.alarm_time = alarm_time; // SHIELD
            Begun::Running(entry)
        }
        begun => {
            if claim.is_some() { // SHIELD
                storage::finish_alarm_handler_with_retry_policy(
                    scope,
                    false,
                    unix_now_ms(), // SHIELD
                    false, // SHIELD
                );
            }
            begun
        }
    }
}

fn deliver(
    tc: &mut v8::PinScope,
    entry: &mut InFlight,
    op: u64,
    res: Result<asyncrt::OpOut, String>,
) {
    entry.ops.remove(&op);
    entry.io_context_ops.remove(&op);
    entry.unrefed_ops.remove(&op);
    let guard = CurrentGuard::enter(entry.context.clone());
    resolve_res(tc, op, res);
    tc.perform_microtask_checkpoint();
    drop(guard);
}

#[derive(Clone, Copy)]
enum Hangup {
    Cancel,
    Shutdown,
    Signal,
}

fn cancelled(tc: &mut v8::PinScope, entry: &mut InFlight) {
    if entry.reply.is_none() || !take_request_cancellation(entry.request_id) {
        return;
    }
    let shutdown = take_shutdown_cancellation(entry.request_id);
    cancel(tc, entry, shutdown);
}

fn signalled(tc: &mut v8::PinScope, entry: &mut InFlight) { // SHIELD
    if entry.reply.is_none() || !take_disconnect_signal(entry.request_id) { // SHIELD
        return; // SHIELD
    } // SHIELD
    signal(tc, entry); // SHIELD
} // SHIELD

fn signal(tc: &mut v8::PinScope, entry: &mut InFlight) { // SHIELD
    let guard = CurrentGuard::enter(entry.context.clone());
    if let Some(id) = entry.active_request_id.or(entry.request_id) {
        let _ = abort_incoming_request(tc, id);
    }
    tc.perform_microtask_checkpoint();
    drop(guard);
}

fn cancel(tc: &mut v8::PinScope, entry: &mut InFlight, shutdown: bool) {
    if let (true, Some(instance)) = (shutdown, &entry.context.instance) { // SHIELD
        instance.told_to_stop(); // SHIELD
    } // SHIELD
    if shutdown && entry.scope.as_deref().is_some_and(is_queue) { // SHIELD
        return signal(tc, entry); // SHIELD
    } // SHIELD
    let guard = CurrentGuard::enter(entry.context.clone());
    if let Some(id) = entry.active_request_id.or(entry.request_id) {
        let _ = abort_incoming_request(tc, id);
    }
    if let Some(id) = entry.active_request_id {
        finish_incoming_request(tc, id);
    }
    let background = end_event_context(tc).ok().flatten();
    entry.background = background.map(|promise| v8::Global::new(tc, promise));
    tell_of_its_work(tc, entry); // SHIELD
    if shutdown {
        finish_retired_input_gate_context(tc, &entry.context);
    }
    drop(guard);
    entry.fail_cancelled(anyhow!("The client has disconnected"));
    if shutdown {
        entry.ended = true; // SHIELD
        entry.retire_background_for_shutdown();
    }
    let keeps = entry.keeps_native_ops_after_disconnect() // SHIELD
        || entry.context.instance.is_some() && entry.serves_a_connection_or_closes(); // SHIELD
    if shutdown || !keeps { // SHIELD
        let state = entry.runtime_state.clone(); // SHIELD
        if turn_watch::finish(&state).is_some() { // SHIELD
            return; // SHIELD
        } // SHIELD
        if others_are_told(entry, shutdown) { // SHIELD
            let why = if entry.scope.is_some() { // SHIELD
                "The operation was ended: the Durable Object that started it is stopping" // SHIELD
            } else { // SHIELD
                ITS_REQUEST_IS_OVER // SHIELD
            }; // SHIELD
            fail_left_operations(tc, entry, why); // SHIELD
        } // SHIELD
        entry.abandon();
        turn_watch::charge(&state, &entry.context); // SHIELD
    } // SHIELD
} // SHIELD

fn others_are_told(entry: &InFlight, shutdown: bool) -> bool { // SHIELD
    match entry.scope { // SHIELD
        Some(_) => shutdown, // SHIELD
        None => true, // SHIELD
    } // SHIELD
} // SHIELD

const ITS_REQUEST_IS_OVER: &str = "The operation was ended: the request that started it is over"; // SHIELD

fn leave_operations(tc: &mut v8::PinScope, entry: &mut InFlight) { // SHIELD
    drop(adopt(entry)); // SHIELD
    if entry.scope.is_none() && (!entry.ops.is_empty() || entry.context.has_handed_ops()) { // SHIELD
        fail_left_operations(tc, entry, ITS_REQUEST_IS_OVER); // SHIELD
        ws_capture_flush_touched(tc, &entry.runtime_state);
    }
    entry.abandon();
}

const LAST_ROUNDS: usize = 10; // SHIELD

fn fail_left_operations(tc: &mut v8::PinScope, entry: &mut InFlight, why: &str) { // SHIELD
    entry.context.end_connections(); // SHIELD
    let state = entry.runtime_state.clone(); // SHIELD
    let guard = CurrentGuard::enter(entry.context.clone());
    let last_turn = turn_watch::LastTurn::enter(&state, Some(&entry.context)); // SHIELD
    for round in 0.. { // SHIELD
        for (id, future, lifetime, owner) in asyncrt::drain_spawns() { // SHIELD
            let neighbour = owner.filter(|owner| { // SHIELD
                let context = state.io_context(*owner); // SHIELD
                context.is_some_and(|context| !turn_watch::is_ending(&state, &context)) // SHIELD
            }); // SHIELD
            match neighbour { // SHIELD
                Some(neighbour) => entry.hand_op(neighbour, id, future, lifetime), // SHIELD
                None => _ = entry.ops.insert(id), // SHIELD
            } // SHIELD
        } // SHIELD
        drop(entry.take_handed_ops()); // SHIELD
        if entry.ops.is_empty() || round == LAST_ROUNDS { // SHIELD
            break; // SHIELD
        } // SHIELD
        let go_on = |tc: &mut v8::PinScope| { // SHIELD
            if turn_watch::cut(&state).is_none() { // SHIELD
                let _ = take_execution_termination(tc); // SHIELD
            } // SHIELD
        }; // SHIELD
        for op in std::mem::take(&mut entry.ops) { // SHIELD
            resolve_res(tc, op, Err(why.to_string())); // SHIELD
            go_on(tc); // SHIELD
        } // SHIELD
        tc.perform_microtask_checkpoint();
        go_on(tc);
    }
    drop(last_turn); // SHIELD
    drop(guard);
}

fn tell_of_its_answer(tc: &mut v8::PinScope, entry: &InFlight) { // SHIELD
    if entry.reply.is_some() {
        ring_when_settled(tc, entry, &entry.promise); // SHIELD
    } // SHIELD
} // SHIELD

fn tell_of_its_work(tc: &mut v8::PinScope, entry: &InFlight) { // SHIELD
    if let Some(background) = &entry.background {
        ring_when_settled(tc, entry, background); // SHIELD
    } // SHIELD
} // SHIELD

fn ring_when_settled(tc: &mut v8::PinScope, entry: &InFlight, promise: &v8::Global<v8::Promise>) { // SHIELD
    let promise = v8::Local::new(tc, promise); // SHIELD
    if promise.state() != v8::PromiseState::Pending { // SHIELD
        return; // SHIELD
    } // SHIELD
    let Some(id) = entry.context.continuation_id() else { // SHIELD
        return;
    };
    let id = v8::BigInt::new_from_u64(tc, id).into(); // SHIELD
    if let Some(tell) = v8::Function::builder(answer_is_there).data(id).build(tc) { // SHIELD
        promise.then2(tc, tell, tell); // SHIELD
    } // SHIELD
} // SHIELD

fn answer_is_there( // SHIELD
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let id = v8::Local::<v8::BigInt>::try_from(args.data()).map(|id| id.u64_value().0); // SHIELD
    let Some(id) = id.ok().filter(|id| current_context().continuation_id() != Some(*id)) else { // SHIELD
        return;
    };
    if let Some(context) = actor_runtime_state(scope).io_context(id) { // SHIELD
        context.answered_elsewhere.store(true, Ordering::Release); // SHIELD
        context.handed_wake.notify_one(); // SHIELD
    }
}

fn settle(tc: &mut v8::PinScope, entry: &mut InFlight) {
    let alarm = matches!(entry.reply, Some(Answer::Alarm(_))); // SHIELD
    let answering = entry.reply.is_some(); // SHIELD
    if entry.reply.is_some() {
        let promise = v8::Local::new(tc, &entry.promise);
        match promise.state() {
            v8::PromiseState::Pending => {}
            v8::PromiseState::Fulfilled => {
                let guard = CurrentGuard::enter(entry.context.clone());
                let value = promise.result(tc);
                entry.answer_settled(tc, value);
                if let Some(request_id) = entry.active_request_id {
                    finish_incoming_request(tc, request_id);
                }
                drop(guard);
            }
            v8::PromiseState::Rejected => {
                let guard = CurrentGuard::enter(entry.context.clone());
                let reason = reject_reason(tc, promise);
                entry.settle_alarm(false, true);
                let made = |cell: &str| cell_registry_has(tc, "instances", cell).unwrap_or(false); // SHIELD
                let leaves = entry.scope.as_deref().is_none_or(made); // SHIELD
                entry.completed_cell_event = leaves && entry.scope.is_some(); // SHIELD
                let background = end_event_context(tc).ok().flatten().filter(|_| leaves); // SHIELD
                entry.background = background.map(|promise| v8::Global::new(tc, promise));
                if let Some(request_id) = entry.active_request_id {
                    finish_incoming_request(tc, request_id);
                }
                drop(guard);
                if leaves && matches!(entry.reply, Some(Answer::WsMessage(_))) { // SHIELD
                    ws_capture_release(&entry.context); // SHIELD
                } // SHIELD
                entry.fail_in_turn(anyhow!("rejected: {reason}"));
            }
        }
    }
    if alarm && entry.reply.is_none() { // SHIELD
        end_workflow_run(entry); // SHIELD
    } // SHIELD
    let mut new_work = answering && entry.reply.is_none(); // SHIELD
    if let Some(background) = &entry.background {
        let promise = v8::Local::new(tc, background);
        if !matches!(promise.state(), v8::PromiseState::Pending) {
            let late = entry.context.take_late_wait_until();
            entry.background =
                wait_until_aggregate(tc, &late).map(|promise| v8::Global::new(tc, promise));
            if !late.is_empty() && entry.background.is_none() {
                entry.context.seal_wait_until();
            }
            new_work = true; // SHIELD
        } // SHIELD
    } // SHIELD
    if new_work { // SHIELD
        tell_of_its_work(tc, entry); // SHIELD
    } // SHIELD
} // SHIELD

fn end_workflow_run(entry: &InFlight) { // SHIELD
    let Some(instance) = &entry.context.instance else { // SHIELD
        return; // SHIELD
    }; // SHIELD
    if is_workflow(&instance.scope) { // SHIELD
        turn_watch::cut_instance(&entry.runtime_state, instance, &turn_watch::Cut::RunOver); // SHIELD
    }
}

fn wait_until_aggregate<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    promises: &[v8::Global<v8::Promise>],
) -> Option<v8::Local<'s, v8::Promise>> {
    if promises.is_empty() {
        return None;
    }
    let values = promises
        .iter()
        .map(|promise| v8::Local::new(scope, promise).into())
        .collect::<Vec<v8::Local<v8::Value>>>();
    let array = v8::Array::new_with_elements(scope, &values);
    all_settled(scope, array.into())?.try_cast().ok()
}

fn props_value<'s>( // SHIELD
    scope: &mut v8::PinScope<'s, '_>,
    props: crate::Props, // SHIELD
) -> v8::Local<'s, v8::Value> {
    match props {
        crate::Props::None => v8::undefined(scope).into(), // SHIELD
        crate::Props::Cloned(bytes) => bytes_value(scope, bytes), // SHIELD
        crate::Props::Json(text) => v8::String::new(scope, &text).unwrap().into(), // SHIELD
    } // SHIELD
} // SHIELD

fn cf_value<'s>(scope: &mut v8::PinScope<'s, '_>, cf: Option<&str>) -> v8::Local<'s, v8::Value> { // SHIELD
    match cf { // SHIELD
        None => v8::undefined(scope).into(),
        Some(json) => v8::String::new(scope, json).unwrap().into(), // SHIELD
    } // SHIELD
}

enum FetchTarget<'s> {
    Default(v8::Local<'s, v8::Function>, Option<crate::WorkerFetchEntrypoint>), // SHIELD
    Entrypoint(crate::WorkerFetchEntrypoint),
}

fn start_fetch<'s>(
    tc: &mut v8::PinScope<'s, '_>,
    target: FetchTarget<'s>,
    url: &str,
    method: &str,
    body: RequestBody,
    headers: &[(String, String)],
    request_id: Option<RequestId>,
) -> Result<(v8::Local<'s, v8::Value>, Option<RequestId>)> { // SHIELD
    let cf = match &target { // SHIELD
        FetchTarget::Entrypoint(called) | FetchTarget::Default(_, Some(called)) => Some(&*called.cf), // SHIELD
        FetchTarget::Default(_, None) => None, // SHIELD
    }; // SHIELD
    let req = match request_id {
        Some(_) => make_incoming_request(tc, url, method, body, headers, cf), // SHIELD
        None => make_request(tc, url, method, body, headers, cf), // SHIELD
    }?; // SHIELD
    let ret = match target {
        FetchTarget::Entrypoint(entrypoint) => {
            let dispatch = internal_function(tc, "__dispatchEntrypointFetch")?;
            let name = v8::String::new(tc, &entrypoint.name).unwrap();
            let props = props_value(tc, entrypoint.props); // SHIELD
            begin_event_context(tc)?;
            call_handler(tc, dispatch, &[name.into(), req, props]) // SHIELD
        }
        FetchTarget::Default(fetch, called) => { // SHIELD
            let env = harness_env(tc)?;
            let execution_ctx = match called.map(|called| called.props).unwrap_or_default() { // SHIELD
                crate::Props::None => Ok(begin_event_context(tc)?), // SHIELD
                props => { // SHIELD
                    let begin = internal_function(tc, "__beginEventWithProps")?; // SHIELD
                    let props = props_value(tc, props); // SHIELD
                    let begun = called_function(tc, begin, &[props]); // SHIELD
                    if begun.is_err() { // SHIELD
                        begin_event_context(tc)?;
                    }
                    begun
                }
            };
            match execution_ctx { // SHIELD
                Ok(execution_ctx) => call_handler(tc, fetch, &[req, env, execution_ctx]), // SHIELD
                Err(thrown) => what_it_threw(tc, thrown), // SHIELD
            } // SHIELD
        } // SHIELD
    }; // SHIELD
    let ret = match ret { // SHIELD
        Ok(ret) => ret, // SHIELD
        Err(error) => {
            let _ = end_event_context(tc);
            return Err(error);
        }
    };
    let active_request_id = match request_id {
        Some(request_id)
            if ret
                .try_cast::<v8::Promise>()
                .is_ok_and(|promise| promise.state() == v8::PromiseState::Pending) =>
        {
            if let Err(error) = register_incoming_request(tc, request_id, req) {
                clear_request_cancellation(request_id);
                let _ = end_event_context(tc);
                return Err(error);
            }
            Some(request_id)
        }
        Some(request_id) => {
            clear_callers_cancellation(request_id); // SHIELD
            None
        }
        None => None,
    };
    Ok((ret, active_request_id)) // SHIELD
} // SHIELD

fn call_handler<'s>( // SHIELD
    tc: &mut v8::PinScope<'s, '_>,
    handler: v8::Local<'s, v8::Function>, // SHIELD
    arguments: &[v8::Local<'s, v8::Value>], // SHIELD
) -> Result<v8::Local<'s, v8::Value>> {
    called_function(tc, handler, arguments).or_else(|thrown| what_it_threw(tc, thrown)) // SHIELD
} // SHIELD

fn called_function<'s>( // SHIELD
    scope: &mut v8::PinScope<'s, '_>,
    function: v8::Local<'s, v8::Function>, // SHIELD
    arguments: &[v8::Local<'s, v8::Value>], // SHIELD
) -> std::result::Result<v8::Local<'s, v8::Value>, Option<v8::Local<'s, v8::Value>>> {
    let tc = std::pin::pin!(v8::TryCatch::new(scope));
    let tc = &mut tc.init();
    let nothing = v8::undefined(tc).into(); // SHIELD
    let answer = function.call(tc, nothing, arguments); // SHIELD
    answer.ok_or_else(|| tc.exception().filter(|_| !tc.has_terminated())) // SHIELD
} // SHIELD

fn what_it_threw<'s>( // SHIELD
    tc: &mut v8::PinScope<'s, '_>,
    thrown: Option<v8::Local<'s, v8::Value>>, // SHIELD
) -> Result<v8::Local<'s, v8::Value>> {
    let thrown = thrown.ok_or_else(|| anyhow!("V8 stopped the handler"))?; // SHIELD
    let resolver = v8::PromiseResolver::new(tc).ok_or_else(|| anyhow!("could not create event promise"))?;
    resolver.reject(tc, thrown); // SHIELD
    Ok(resolver.get_promise(tc).into()) // SHIELD
} // SHIELD

fn was_stopped(tc: &mut v8::PinScope) -> bool { // SHIELD
    let state = actor_runtime_state(tc);
    let exits = state.termination.lock().expect("termination lock poisoned").is_some(); // SHIELD
    exits || turn_watch::cut(&state).is_some() // SHIELD
} // SHIELD

fn stopped_at_once<'s>(tc: &mut v8::PinScope<'s, '_>) -> Option<v8::Local<'s, v8::Promise>> { // SHIELD
    if !was_stopped(tc) { // SHIELD
        return None; // SHIELD
    } // SHIELD
    tc.cancel_terminate_execution(); // SHIELD
    Some(v8::PromiseResolver::new(tc)?.get_promise(tc)) // SHIELD
} // SHIELD

fn run_its_microtasks(tc: &mut v8::PinScope) { // SHIELD
    if !was_stopped(tc) { // SHIELD
        tc.perform_microtask_checkpoint();
    }
}

#[derive(Default)]
pub struct BuildWatch { // SHIELD
    state: Mutex<(Option<v8::IsolateHandle>, bool)>,
}

impl BuildWatch {
    fn arm(&self, handle: v8::IsolateHandle) -> bool {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if state.1 {
            return false;
        }
        state.0 = Some(handle);
        true
    }

    fn disarm(&self) -> bool {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let ran = state.0.take().is_some(); // SHIELD
        ran && state.1 // SHIELD
    } // SHIELD

    pub fn stop(self: &Arc<Self>) -> bool { // SHIELD
        const AGAIN: std::time::Duration = std::time::Duration::from_millis(10); // SHIELD
        let running = self.terminate(); // SHIELD
        if running { // SHIELD
            let watch = self.clone(); // SHIELD
            let _ = std::thread::Builder::new().spawn(move || { // SHIELD
                while watch.terminate() { // SHIELD
                    std::thread::sleep(AGAIN); // SHIELD
                } // SHIELD
            }); // SHIELD
        } // SHIELD
        running // SHIELD
    } // SHIELD

    fn terminate(&self) -> bool { // SHIELD
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        state.1 = true;
        state
            .0
            .as_ref()
            .is_some_and(|handle| handle.terminate_execution())
    }
}

thread_local! {
    static BUILD_WATCH: RefCell<Option<Arc<BuildWatch>>> = const { RefCell::new(None) };
}

pub fn with_build_watch<T>(watch: Arc<BuildWatch>, build: impl FnOnce() -> T) -> T {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            BUILD_WATCH.set(None);
        }
    }
    BUILD_WATCH.set(Some(watch));
    let _reset = Reset;
    build()
}

#[derive(Debug)]
pub(crate) struct BuildStopped(&'static str); // SHIELD

impl std::fmt::Display for BuildStopped { // SHIELD
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { // SHIELD
        write!(out, "refresh build stopped {} its top level ran", self.0) // SHIELD
    }
}

impl std::error::Error for BuildStopped {} // SHIELD

const BUILD_BOUND_VARIABLE: &str = "CELLOBJECTS_ENGINE_TEST_BUILD_BOUND_MS"; // SHIELD

pub fn within_build_bound<T>(bound: std::time::Duration, build: impl FnOnce() -> T) -> T { // SHIELD
    let bound = std::env::var(BUILD_BOUND_VARIABLE) // SHIELD
        .ok() // SHIELD
        .and_then(|millis| millis.parse().ok()) // SHIELD
        .map_or(bound, std::time::Duration::from_millis); // SHIELD
    let watch = Arc::new(BuildWatch::default()); // SHIELD
    let timer = { // SHIELD
        let watch = watch.clone(); // SHIELD
        tokio::spawn(async move {
            tokio::time::sleep(bound).await; // SHIELD
            watch.stop(); // SHIELD
        }) // SHIELD
    }; // SHIELD
    let built = with_build_watch(watch, build); // SHIELD
    timer.abort(); // SHIELD
    built // SHIELD
} // SHIELD

#[cfg(debug_assertions)]
fn inject_test_load(scope: &mut v8::PinScope) { // SHIELD
    static FILE: std::sync::LazyLock<Option<String>> = // SHIELD
        std::sync::LazyLock::new(|| std::env::var("CELLOBJECTS_TEST_LOAD").ok()); // SHIELD
    let Some(word) = FILE.as_ref().and_then(|file| std::fs::read_to_string(file).ok()) else { // SHIELD
        return; // SHIELD
    }; // SHIELD
    let name = v8::String::new(scope, "cellobjectsTestLoad").unwrap(); // SHIELD
    let word = v8::String::new(scope, &word).unwrap(); // SHIELD
    let global = scope.get_current_context().global(scope);
    global.set(scope, name.into(), word.into()); // SHIELD
}

fn settle_isolate_heap(isolate: &mut v8::Isolate) {
    isolate.low_memory_notification();
}

fn settle_first_heap(isolate: &mut v8::Isolate, state: &HeapLimitState, keeps: &str) -> Result<()> { // SHIELD
    state.end_advance(); // SHIELD
    settle_isolate_heap(isolate); // SHIELD
    if memory_share(isolate, state) >= FULL_SHARE { // SHIELD
        return Err(anyhow!("{} {keeps} too much.", turn_watch::WORKER_MEMORY)); // SHIELD
    } // SHIELD
    *state.first.lock().unwrap() = Holds::of(isolate, state); // SHIELD
    Ok(()) // SHIELD
} // SHIELD

impl Worker { // SHIELD
    pub fn load_config(config: Arc<WorkerConfig>) -> Result<Worker> {
        let runtime_state = Arc::new(ActorRuntimeState {
            application: config.application.clone(), // SHIELD
            grants: config.grants.clone(), // SHIELD
            promises: std::sync::Mutex::new(PromiseMap::new()),
            egress: config.egress.clone(),
            resource_limits: config.resource_limits,
            app_waits: config.app_waits, // SHIELD
            tail_reporting: config.tail_reporting,
            script_name: config.script_name.clone(), // SHIELD
            ..Default::default()
        });
        let watch = BUILD_WATCH.with_borrow(Clone::clone);
        let loaded = Self::load_with(config, runtime_state.clone(), watch.as_deref()); // SHIELD
        let stopped = watch.is_some_and(|watch| watch.disarm()); // SHIELD
        drop(asyncrt::drain_spawns()); // SHIELD
        if stopped { // SHIELD
            return Err(BuildStopped("while").into()); // SHIELD
        } // SHIELD
        loaded.map_err(|error| { // SHIELD
            let ended = runtime_state.termination.lock().ok().and_then(|mut ended| ended.take()); // SHIELD
            ended.map_or(error, |ended| termination_error(ended.error)) // SHIELD
        }) // SHIELD
    } // SHIELD

    fn load_with(config: Arc<WorkerConfig>, runtime_state: Arc<ActorRuntimeState>, watch: Option<&BuildWatch>) -> Result<Worker> { // SHIELD
        let src = config.src.as_str();
        let script_name = config.script_name.as_str();
        let do_classes = config.do_classes.as_slice();
        let node = config.node.as_str();
        let compat = config.compat;
        let bytes = array_buffers::Bytes::new(); // SHIELD
        let params = v8::CreateParams::default()
            .heap_limits(0, v8_heap_limit_bytes())
            .array_buffer_allocator(bytes.allocator().make_shared()); // SHIELD
        let mut isolate = v8::Isolate::new(params);
        isolate.set_host_import_module_dynamically_callback(host_import_module_dynamically);
        turn_watch::register(&runtime_state, isolate.thread_safe_handle()); // SHIELD
        let heap_limit_state = Arc::new(HeapLimitState {
            excessively_exceeded: AtomicBool::new(false),
            room: AtomicUsize::new(0), // SHIELD
            in_advance: AtomicBool::new(false), // SHIELD
            isolate: ThisIsolate(unsafe { isolate.as_raw_isolate_ptr() }), // SHIELD
            limit: isolate.get_heap_statistics().heap_size_limit(), // SHIELD
            bytes, // SHIELD
            first: Mutex::default(), // SHIELD
            last_gc_nudge: Mutex::new(None),
            runtime: runtime_state.clone(), // SHIELD
            loading: AtomicBool::new(true), // SHIELD
        }); // SHIELD
        isolate.set_allow_atomics_wait(false); // SHIELD
        let loader_owner = LoaderOwner::fresh(script_name, config.generation);
        let heap_limit_state_ptr =
            Arc::as_ptr(&heap_limit_state) as *mut HeapLimitState as *mut std::ffi::c_void;
        isolate.set_slot(heap_limit_state.clone()); // SHIELD
        isolate.set_slot(runtime_state.clone());
        isolate.set_slot(Arc::new(ModuleRegistry::default()));
        isolate.set_slot(loader_owner.clone());
        isolate.set_slot(crate::generation::GenerationTag(config.generation));
        isolate.set_slot(Arc::new(BundleFs {
            config: config.clone(),
            tree: OnceLock::new(),
        }));
        isolate.add_near_heap_limit_callback(near_heap_limit, heap_limit_state_ptr);
        let cells = storage::Cells::default().of_isolate(IsolateTurns(Arc::downgrade(&runtime_state))); // SHIELD
        let held = Held::new(&cells); // SHIELD
        let (context, fetch) = {
            v8::scope!(let hs, &mut isolate);
            let context = v8::Context::new(hs, Default::default());
            let cs = &mut v8::ContextScope::new(hs, context);
            let tc = std::pin::pin!(v8::TryCatch::new(cs));
            let scope = &mut tc.init();
            if config.grants.is_some() { // SHIELD
                loader::forbid_new_code(scope, context); // SHIELD
            } // SHIELD

            let arguments = install_ops(scope);
            install_prelude(scope, &arguments)?;
            install_harness(scope, &arguments)?;
            install_lazy_globals(scope)?;
            inject_compatibility_flags(scope, compat)?;
            inject_storage_compatibility(scope, compat)?;
            #[cfg(debug_assertions)]
            inject_test_load(scope); // SHIELD

            let compiled = config // SHIELD
                .main_bytecode // SHIELD
                .compile(scope, &config.main_module_name, src); // SHIELD
            let module = match compiled { // SHIELD
                Some(m) => m,
                None => return Err(anyhow!("compile: {}", exc!(scope))),
            };
            register_stubs(scope, &config);
            register_value_modules(scope, &config.modules)?; // SHIELD
            register_loader_modules(scope, &config, module);
            module
                .instantiate_module(scope, resolve_external)
                .ok_or_else(|| anyhow!("instantiate: {}", exc!(scope)))?;
            if watch.is_some_and(|watch| !watch.arm(scope.thread_safe_handle())) { // SHIELD
                return Err(BuildStopped("before").into()); // SHIELD
            } // SHIELD
            let ev = match tcp::at_top_level(|| module.evaluate(scope)) { // SHIELD
                Some(value) => value,
                None => {
                    if let Some(error) = take_execution_termination(scope) {
                        return Err(error);
                    }
                    return Err(anyhow!("evaluate: {}", exc!(scope)));
                }
            };
            if let Some(error) = take_execution_termination(scope) {
                return Err(error);
            }
            if let Ok(p) = ev.try_cast::<v8::Promise>() {
                if p.state() == v8::PromiseState::Pending { // SHIELD
                    return Err(anyhow!(
                        "Top-level await in module is unsettled. The top level of a module \
                         may not wait for the network, storage or a timer." // SHIELD for lines 5881-5882
                    )); // SHIELD
                } // SHIELD
                if p.state() == v8::PromiseState::Rejected {
                    let r = p.result(scope);
                    let stk = r
                        .to_object(scope)
                        .and_then(|o| {
                            let k = v8::String::new(scope, "stack")?;
                            o.get(scope, k.into())
                        })
                        .map(|s| s.to_rust_string_lossy(scope))
                        .unwrap_or_default();
                    return Err(anyhow!(
                        "top-level rejected: {}\n{}",
                        r.to_rust_string_lossy(scope),
                        stk
                    ));
                }
            }

            let ns = module
                .get_module_namespace()
                .to_object(scope)
                .ok_or_else(|| anyhow!("ns"))?;
            let names = ns
                .get_own_property_names(scope, Default::default())
                .ok_or_else(|| anyhow!("ns names"))?;
            for index in 0..names.length() {
                let name = names.get_index(scope, index).ok_or_else(|| anyhow!("export {index}"))?; // SHIELD
                let value = ns.get(scope, name).ok_or_else(|| anyhow!("export {index}"))?; // SHIELD
                if !value.is_object() {
                    return Err(anyhow!(
                        "Uncaught TypeError: Incorrect type for map entry '{}': the \
                         provided value is not of type 'function or ExportedHandler'.",
                        name.to_rust_string_lossy(scope)
                    ));
                }
            }

            for cn in do_classes {
                if RuntimeClass::named(cn).is_some() { // SHIELD
                    continue;
                }
                let key = v8::String::new(scope, cn).unwrap();
                let cls = ns
                    .get(scope, key.into())
                    .ok_or_else(|| anyhow!("DO class {cn} not exported"))?;
                register_class(scope, cn, cls)?;
            }
            inject_namespace_keys(scope, &config.tenant, script_name, do_classes)?; // SHIELD
            inject_crons(scope, &config.crons)?;
            inject_workflows(scope, script_name, &config.workflow_bindings)?;
            inject_containers(scope)?;
            inject_kv_limits(scope)?;
            inject_queue_config(scope, &config)?;
            populate_cf_exports(scope, ns, do_classes)?;
            register_entrypoints(scope, ns)?;
            validate_workflow_classes(scope, ns, &config.workflow_bindings)?;
            build_env(scope, &config)?;
            inject_routing(scope, node)?;

            let dk = v8::String::new(scope, "default").unwrap();
            let default_value = ns
                .get(scope, dk.into())
                .ok_or_else(|| anyhow!("no default export"))?;
            let default = if default_value.is_object() {
                default_value.to_object(scope).expect("an object")
            } else {
                v8::Object::new(scope)
            };
            let fk = v8::String::new(scope, "fetch").unwrap();
            let fetch_value = default
                .get(scope, fk.into())
                .ok_or_else(|| anyhow!("no fetch"))?;
            let default_is_entrypoint =
                default.is_function() && cell_registry_has(scope, "entrypoints", "default")?;
            let class_fetch = default_is_entrypoint
                && default
                    .get(scope, v8::String::new(scope, "prototype").unwrap().into())
                    .and_then(|prototype| prototype.to_object(scope))
                    .and_then(|prototype| prototype.get(scope, fk.into()))
                    .is_some_and(|handler| handler.is_function());
            let qk = v8::String::new(scope, "queue").unwrap();
            let own_queue = default
                .get(scope, qk.into())
                .is_some_and(|handler| handler.is_function());
            let class_queue = default_is_entrypoint
                && default
                    .get(scope, v8::String::new(scope, "prototype").unwrap().into())
                    .and_then(|prototype| prototype.to_object(scope))
                    .and_then(|prototype| prototype.get(scope, qk.into()))
                    .is_some_and(|handler| handler.is_function());
            let has_queue_handler = own_queue || class_queue;
            anyhow::ensure!(
                !config.declares_queue_consumer || has_queue_handler,
                "queue consumer has no queue handler"
            );
            let f: v8::Local<v8::Function> = if fetch_value.is_function() {
                handler_of(scope, default, fetch_value)? // SHIELD
            } else if default_is_entrypoint && class_fetch {
                compile_fn(
                    scope,
                    "(req, env, ctx) => __cellobjects.__dispatchDefaultFetch(req, env, ctx)", // SHIELD
                )?
            } else if default.is_function() && cell_registry_has(scope, "doExports", "default")? {
                return Err(anyhow!(
                    "the default export is a Durable Object class; export a fetch \
                     handler or a WorkerEntrypoint class as the default"
                ));
            } else if default_is_entrypoint {
                compile_fn(
                    scope,
                    "(req, env, ctx) => __cellobjects.__dispatchDefaultFetch(req, env, ctx)", // SHIELD
                )? // SHIELD
            } else { // SHIELD
                let exports_a_handler = compile_fn(scope, EXPORTS_A_HANDLER)?; // SHIELD
                let recv = v8::undefined(scope).into();
                anyhow::ensure!(
                    config.grants.is_some() // SHIELD
                        || exports_a_handler // SHIELD
                            .call(scope, recv, &[ns.into()]) // SHIELD
                            .is_some_and(|answer| answer.is_true()), // SHIELD
                    "it exports nothing that can be called: no handler, no entrypoint, no class" // SHIELD
                ); // SHIELD
                compile_fn(scope, NO_FETCH_HANDLER)?
            };

            {
                if let Ok(cell) = cell_state(scope) {
                    let key = v8::String::new(scope, "selfFetch").unwrap();
                    cell.set(scope, key.into(), f.into());
                    let sk = v8::String::new(scope, "scheduled").unwrap();
                    let key_ = v8::String::new(scope, "selfScheduled").unwrap();
                    let own = default
                        .get(scope, sk.into())
                        .filter(|handler| handler.is_function());
                    if let Some(handler) = own {
                        let handler = handler_of(scope, default, handler)?; // SHIELD
                        cell.set(scope, key_.into(), handler.into()); // SHIELD
                    } else if default_is_entrypoint {
                        let pk = v8::String::new(scope, "prototype").unwrap();
                        let proto_scheduled = default
                            .get(scope, pk.into())
                            .and_then(|proto| proto.to_object(scope))
                            .and_then(|proto| proto.get(scope, sk.into()));
                        if proto_scheduled.is_some_and(|handler| handler.is_function()) {
                            let shim = compile_fn(
                                scope,
                                "(ctrl, env, ctx) => __cellobjects.__dispatchDefaultScheduled(ctrl, env, ctx)", // SHIELD
                            )?;
                            cell.set(scope, key_.into(), shim.into());
                        }
                    }
                }
            }
            heap_limit_state.loading.store(false, Ordering::Relaxed); // SHIELD
            if let Some(error) = take_execution_termination(scope) {
                return Err(error);
            }
            (v8::Global::new(scope, context), v8::Global::new(scope, f))
        };
        drop(held);
        settle_first_heap(&mut isolate, &heap_limit_state, "The first lines of the application keep")?; // SHIELD
        Ok(Worker {
            inner: Some(WorkerIsolate {
                isolate: unsafe { isolate.try_into_shared() }
                    .unwrap_or_else(|error| panic!("cell isolate cannot be shared: {error}")),
                runtime_state,
                realm: Realm { context, fetch },
                heap: heap_limit_state, // SHIELD
                compat, // SHIELD
                loader_owner,
                cells,
            }),
        })
    }

    pub fn own_cell(
        &mut self,
        cell: &str,
        storage: Option<CellStorage<'_>>,
    ) -> Result<cellobjects_engine_logic::wake::AlarmSnapshot> { // SHIELD
        let compat = self.inner.as_ref().expect("live worker isolate").compat;
        let (mut locker, _cells) = self.lock();
        v8::scope!(let hs, &mut *locker);
        let realm = self.realm(hs);
        let context = realm.context;
        let cs = &mut v8::ContextScope::new(hs, context);
        let tc = std::pin::pin!(v8::TryCatch::new(cs));
        let tc = &mut tc.init();
        let was_open = storage::is_open(cell); // SHIELD
        let adopted = watch_what_follows(tc, |tc| adopt_cell(tc, cell, storage, compat)) // SHIELD
            .and_then(|_| storage::alarm_snapshot(cell)); // SHIELD
        if !was_open && adopted.is_err() { // SHIELD
            storage::close(cell);
        }
        adopted
    }

    pub(crate) fn look_at_memory(&mut self) -> Memory { // SHIELD
        let Some(inner) = self.inner.as_ref() else { // SHIELD
            return Memory::Fine; // SHIELD
        }; // SHIELD
        let state = &inner.heap; // SHIELD
        state.end_advance(); // SHIELD
        if !state.excessively_exceeded.load(Ordering::Relaxed) && state.room.load(Ordering::Relaxed) == 0 { // SHIELD
            return Memory::Fine; // SHIELD
        } // SHIELD
        if self.is_given_up() { // SHIELD
            state.give_room_back(); // SHIELD
            return Memory::Fine; // SHIELD
        } // SHIELD
        let (mut locker, _cells) = inner.lock();
        let collected = memory_share(&mut locker, state) >= FULL_SHARE; // SHIELD
        if collected { // SHIELD
            let looks = state.due_for_gc_nudge(); // SHIELD
            if looks { // SHIELD
                locker.low_memory_notification();
                if share_of_bytes(&mut locker, state) >= FULL_SHARE { // SHIELD
                    v8::scope!(let hs, &mut *locker);
                    let context = inner.realm(hs).context; // SHIELD
                    let cs = &mut v8::ContextScope::new(hs, context);
                    let tc = std::pin::pin!(v8::TryCatch::new(cs));
                    run_finalizers(&mut tc.init(), &inner.runtime_state); // SHIELD
                } // SHIELD
            } // SHIELD
            let share = memory_share(&mut locker, state); // SHIELD
            if !looks || share >= FULL_SHARE { // SHIELD
                set_limit(&mut locker, state, state.limit * 2); // SHIELD
                return if looks { Memory::Full { most: share >= (MOST_LIMITS / 2) as f64 } } else { Memory::NotLooked }; // SHIELD
            } // SHIELD
        } // SHIELD
        set_limit(&mut locker, state, state.limit); // SHIELD
        if state.excessively_exceeded.swap(false, Ordering::Relaxed) { // SHIELD
            tracing::info!(
                event = "isolate_heap_recovered",
                limit_bytes = state.limit,
                collected,
                "isolate heap fell back under its limit, so it serves again"
            );
        }
        Memory::Fine // SHIELD
    } // SHIELD

    pub(crate) fn give_up(&self) { // SHIELD
        if let Some(inner) = self.inner.as_ref() { // SHIELD
            let (mut locker, _cells) = inner.lock();
            let holds = Holds::of(&mut locker, &inner.heap); // SHIELD
            drop(locker); // SHIELD
            turn_watch::give_up(&inner.runtime_state, holds); // SHIELD
        } // SHIELD
    } // SHIELD

    pub(crate) fn is_given_up(&self) -> bool { // SHIELD
        self.inner.as_ref().is_some_and(|inner| turn_watch::is_given_up(&inner.runtime_state)) // SHIELD
    } // SHIELD

    pub(crate) fn has_events(&self) -> bool { // SHIELD
        self.inner.as_ref().is_some_and(|inner| turn_watch::has_events(&inner.runtime_state)) // SHIELD
    } // SHIELD

    pub(crate) fn make_way_for(&mut self, mut fresh: Worker) -> Worker { // SHIELD
        let handed = self.in_realm(|tc| { // SHIELD
            for scope in turn_watch::open_scopes(&actor_runtime_state(tc)) { // SHIELD
                end_cut_instance(tc, &scope); // SHIELD
            } // SHIELD
            storage::hand_over() // SHIELD
        }); // SHIELD
        fresh.in_realm(|tc| { // SHIELD
            for cell in storage::take_over(handed) { // SHIELD
                if let Err(error) = take_over_cell(tc, &cell) { // SHIELD
                    tracing::error!(event = "cell_not_adopted", scope = %cell, error = %format!("{error:#}"), "a cell lost its name in a new isolate"); // SHIELD
                } // SHIELD
            } // SHIELD
        }); // SHIELD
        std::mem::replace(self, fresh) // SHIELD
    } // SHIELD

    fn in_realm<T>(&mut self, work: impl FnOnce(&mut v8::PinScope) -> T) -> T { // SHIELD
        let (mut locker, _cells) = self.lock();
        v8::scope!(let hs, &mut *locker);
        let realm = self.realm(hs);
        let context = realm.context;
        let cs = &mut v8::ContextScope::new(hs, context);
        let tc = std::pin::pin!(v8::TryCatch::new(cs));
        work(&mut tc.init()) // SHIELD
    } // SHIELD

    pub fn turns(&self) -> IsolateTurns { // SHIELD
        let inner = self.inner.as_ref().expect("live worker isolate"); // SHIELD
        IsolateTurns(Arc::downgrade(&inner.runtime_state)) // SHIELD
    } // SHIELD

    pub fn app_waits(&self) -> crate::AppWaits { // SHIELD
        self.inner // SHIELD
            .as_ref() // SHIELD
            .map(|inner| inner.runtime_state.app_waits) // SHIELD
            .unwrap_or_default()
    }


    pub fn cell_closing_position(&mut self, cell: &str) -> Option<u64> { // SHIELD
        let (_locker, _cells) = self.lock();
        storage::closing_position(cell) // SHIELD
    } // SHIELD

    pub(crate) fn collect_for_places(&mut self) { // SHIELD
        let Some(inner) = self.inner.as_mut() else {
            return;
        };
        let (mut locker, _cells) = inner.lock();
        v8::scope!(let hs, &mut *locker);
        let realm = inner.realm(hs);
        let context = realm.context;
        let cs = &mut v8::ContextScope::new(hs, context);
        let tc = std::pin::pin!(v8::TryCatch::new(cs));
        let tc = &mut tc.init();
        if loader::collect_for_places(tc) { // SHIELD
            run_finalizers(tc, &inner.runtime_state); // SHIELD
        } // SHIELD
    }

    pub(crate) fn settle_heap(&mut self) {
        let (mut locker, _cells) = self.lock();
        settle_isolate_heap(&mut locker);
    }

    pub(crate) fn settle_started_heap(&mut self) -> Result<()> { // SHIELD
        let inner = self.inner.as_ref().expect("live worker isolate");
        let (mut locker, _cells) = inner.lock();
        settle_first_heap(&mut locker, &inner.heap, "isolateStart keeps") // SHIELD
    }

    fn own_embedded_cell(
        &mut self,
        cell: &str,
        parent: &storage::StorageIdentity,
        startup: EmbeddedStartup,
    ) -> Result<u64> {
        let compat = self.inner.as_ref().expect("live worker isolate").compat;
        let (mut locker, _cells) = self.lock();
        v8::scope!(let hs, &mut *locker);
        let realm = self.realm(hs);
        let context = realm.context;
        let cs = &mut v8::ContextScope::new(hs, context);
        let tc = std::pin::pin!(v8::TryCatch::new(cs));
        let tc = &mut tc.init();
        if let Err(error) = adopt_embedded_cell(tc, cell, parent, startup, compat) { // SHIELD
            storage::close(cell);
            return Err(error);
        }
        storage::facet_opening(cell).context("the facet opened without an embedded backing")
    }

    fn close_facet(&mut self, scope: &str) -> Result<()> { // SHIELD
        let released = self.own_cell(scope, None); // SHIELD
        if released.is_err() { // SHIELD
            let (_locker, _cells) = self.lock();
            storage::close(scope); // SHIELD
        } // SHIELD
        released.map(drop) // SHIELD
    } // SHIELD

    fn end_facet(&mut self, scope: &str, cut: &turn_watch::Cut) { // SHIELD
        let (mut locker, _cells) = self.lock();
        v8::scope!(let hs, &mut *locker);
        let realm = self.realm(hs);
        let context = realm.context;
        let cs = &mut v8::ContextScope::new(hs, context);
        let tc = std::pin::pin!(v8::TryCatch::new(cs));
        let tc = &mut tc.init();
        let state = actor_runtime_state(tc);
        watch_what_follows(tc, |tc| end_facet(tc, &state, scope, cut)); // SHIELD
    } // SHIELD

    pub fn take_alarm_moves( // SHIELD
        &mut self, // SHIELD
    ) -> Vec<(String, cellobjects_engine_logic::wake::AlarmSnapshot)> { // SHIELD
        let Some(inner) = self.inner.as_mut() else {
            return Vec::new();
        };
        let (_locker, _cells) = inner.lock();
        storage::take_alarm_moves()
    }

    pub fn turn_begin_cell(&mut self, job: CellJob) -> (Option<InFlight>, Vec<Op>) {
        let Some(inner) = self.inner.as_mut() else {
            return (None, Vec::new());
        };
        let (mut locker, _cells) = inner.lock();
        v8::scope!(let hs, &mut *locker);
        let realm = inner.realm(hs);
        let context = realm.context;
        let cs = &mut v8::ContextScope::new(hs, context);
        let tc = std::pin::pin!(v8::TryCatch::new(cs));
        let tc = &mut tc.init();

        let event_time = advance_io_time(tc);
        let turn = turn_watch::enter(&inner.runtime_state); // SHIELD
        let _section = sections::enter(job.scope(), job.section()); // SHIELD
        let begun = begin_cell(tc, job, event_time);
        let out = match begun {
            Begun::Running(mut entry) => {
                let previous_io_context = install_io_context(tc, &entry.context);
                let ops = finish_turn(tc, &mut entry);
                tell_of_its_answer(tc, &entry); // SHIELD
                restore_io_context(tc, previous_io_context);
                (Some(*entry), ops)
            }
            Begun::Nothing => (None, Vec::new()),
        };
        turn.end(tc); // SHIELD
        out
    }

    pub fn turn_poll(&mut self, entry: &mut InFlight) -> Vec<Op> {
        if sections::holds_back(entry) { // SHIELD
            return Vec::new();
        }
        entry.context.answered_elsewhere.store(false, Ordering::Release); // SHIELD
        let Some(inner) = self.inner.as_mut() else {
            return Vec::new();
        };
        let (mut locker, _cells) = inner.lock();
        v8::scope!(let hs, &mut *locker);
        let realm = inner.realm(hs);
        let context = realm.context;
        let cs = &mut v8::ContextScope::new(hs, context);
        let tc = std::pin::pin!(v8::TryCatch::new(cs));
        let tc = &mut tc.init();

        let previous_io_context = install_io_context(tc, &entry.context);
        let turn = turn_watch::enter(&inner.runtime_state); // SHIELD
        turn_watch::charge(&inner.runtime_state, &entry.context); // SHIELD
        let ops = finish_turn(tc, entry);
        turn.end(tc); // SHIELD
        restore_io_context(tc, previous_io_context);
        ops
    }

    pub(crate) fn turn_cut(&mut self, entry: &mut InFlight) { // SHIELD
        let Some(inner) = self.inner.as_mut() else {
            return;
        };
        let Some(cut) = entry.cut_from_outside() else { // SHIELD
            return;
        };
        let (mut locker, _cells) = inner.lock();
        v8::scope!(let hs, &mut *locker);
        let realm = inner.realm(hs);
        let context = realm.context;
        let cs = &mut v8::ContextScope::new(hs, context);
        let tc = std::pin::pin!(v8::TryCatch::new(cs));
        let tc = &mut tc.init();
        end_cut_event(tc, entry, &cut); // SHIELD
    }

    pub(crate) fn turn_cancel_pending_events(&mut self, entry: &mut InFlight) -> Vec<Op> {
        let Some(inner) = self.inner.as_mut() else {
            return Vec::new();
        };
        if sections::holds_back(entry) { // SHIELD
            return Vec::new();
        }
        if entry.context.has_handed_ops() { // SHIELD
            return Vec::new();
        }
        let (mut locker, _cells) = inner.lock();
        v8::scope!(let hs, &mut *locker);
        let realm = inner.realm(hs);
        let context = realm.context;
        let cs = &mut v8::ContextScope::new(hs, context);
        let tc = std::pin::pin!(v8::TryCatch::new(cs));
        let tc = &mut tc.init();

        let previous_io_context = install_io_context(tc, &entry.context);
        let turn = turn_watch::enter(&inner.runtime_state); // SHIELD
        turn_watch::charge(&inner.runtime_state, &entry.context); // SHIELD
        let ids = entry.context.take_pending_events();
        let ids = ids
            .iter()
            .map(|id| v8::Number::new(tc, *id as f64).into())
            .collect::<Vec<v8::Local<v8::Value>>>();
        let ids = v8::Array::new_with_elements(tc, &ids); // SHIELD
        if call_whole(tc, "__cancelPendingEvents", &[ids.into()]).is_none() { // SHIELD
            entry.fail_in_turn(anyhow!("pending-event cancellation threw"));
        }
        let ops = finish_turn(tc, entry);
        turn.end(tc); // SHIELD
        restore_io_context(tc, previous_io_context);
        ops
    }

    pub fn turn_finish_alarm(&mut self, entry: &mut InFlight) {
        debug_assert!(
            self.inner.is_some(),
            "the final alarm turn runs on a live worker"
        );
        let Some(inner) = self.inner.as_mut() else {
            return;
        };
        if sections::holds_back(entry) { // SHIELD
            return; // SHIELD
        } // SHIELD
        let (_locker, _cells) = inner.lock();
        entry.settle_alarm(false, false);
        if let Some((reply, error)) = entry.failed_alarm.take() { // SHIELD
            let _ = reply.send(Err(match entry.write_delta() { // SHIELD
                Ok(write) => fail_in_turn_error(error, (write, None)), // SHIELD
                Err(sample) => sample.context(AlarmUnread), // SHIELD
            })); // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

fn trace_stack_positions(scope: &mut v8::PinScope) -> String { // SHIELD
    let mut frames = Vec::new(); // SHIELD
    if let Some(stack) = v8::StackTrace::current_stack_trace(scope, 24) { // SHIELD
        for index in 0..stack.get_frame_count() { // SHIELD
            if let Some(frame) = stack.get_frame(scope, index) { // SHIELD
                frames.push(format!( // SHIELD
                    "{}:{}:{}", // SHIELD
                    frame.get_script_id(), // SHIELD
                    frame.get_line_number(), // SHIELD
                    frame.get_column() // SHIELD
                )); // SHIELD
            } // SHIELD
        } // SHIELD
    } // SHIELD
    frames.join(" ") // SHIELD
} // SHIELD

fn traced_native_caller(scope: &mut v8::PinScope) -> Option<u128> { // SHIELD
    static ENABLED: OnceLock<bool> = OnceLock::new(); // SHIELD
    if !*ENABLED.get_or_init(|| std::env::var("CELLOBJECTS_TRACE_NATIVE_OPS").as_deref() == Ok("1")) // SHIELD
    { // SHIELD
        return None; // SHIELD
    } // SHIELD
    let context = event_context(scope);
    let frames = context.egress.lock().unwrap(); // SHIELD
    let selected = match frames.last() { // SHIELD
        Some(frame) => crate::pool::trace_turn_scope(&frame.storage), // SHIELD
        None => crate::pool::trace_worker_turns(), // SHIELD
    }; // SHIELD
    drop(frames); // SHIELD
    if selected { // SHIELD
        context.host_request() // SHIELD
    } else { // SHIELD
        None // SHIELD
    }
}

macro_rules! ops {
    ($names:ident, $install:ident, $($name:literal => $does:ident $op:path),* $(,)?) => { // SHIELD
        const $names: &[&str] = &[$($name),*];
        fn $install<'s>(
            scope: &mut v8::PinScope<'s, '_>,
            functions: &mut Vec<v8::Local<'s, v8::Function>>,
        ) {
            $({
                fn attributed<'s>(
                    scope: &mut v8::PinScope<'s, '_>,
                    args: v8::FunctionCallbackArguments<'s>,
                    rv: v8::ReturnValue<'s, v8::Value>,
                ) {
                    const CLOSES: bool = Does::$does.closes_with_instance(); // SHIELD
                    if CLOSES && refused(scope, $name, &args) { // SHIELD
                        return;
                    }
                    let before = asyncrt::spawn_count();
                    $op(scope, args, rv);
                    if asyncrt::spawn_count() != before {
                        if let Some(caller) = traced_native_caller(scope) { // SHIELD
                            asyncrt::trace_host_spawns(before, caller, $name); // SHIELD
                        } // SHIELD
                        attribute_operations(scope, before); // SHIELD
                    }
                }
                functions.push(v8::Function::new(scope, attributed).unwrap());
            })*
        }
    };
}

#[derive(Clone, Copy)]
enum Does {
    Stores,
    Sends,
    Enters,
    Starts,
    Reads,
    Calculates,
    Ends,
    Counts,
    Unserved,
}

impl Does {
    const fn closes_with_instance(self) -> bool { // SHIELD
        matches!(self, Self::Stores | Self::Sends | Self::Enters) // SHIELD
    } // SHIELD
} // SHIELD

fn refused(scope: &mut v8::PinScope, name: &str, args: &v8::FunctionCallbackArguments) -> bool { // SHIELD
    let state = actor_runtime_state(scope);
    let acts_for = || match current_reaction_io_context(scope) { // SHIELD
        Some(context) => context.instance.clone(), // SHIELD
        None => turn_watch::open_instance(&state, &args.get(0).to_rust_string_lossy(scope)) // SHIELD
            .or_else(|| current_context().instance.clone()), // SHIELD
    }; // SHIELD
    let Some(why) = turn_watch::refusal(&state, acts_for) else { // SHIELD
        return false;
    };
    if name == "__storage_transaction_control" && args.get(1).to_rust_string_lossy(scope).starts_with("rollback") { // SHIELD
        return false;
    }
    if why == STOPPING { // SHIELD
        loader_throw(scope, why); // SHIELD
    } else { // SHIELD
        let operation = name.trim_start_matches("__").replace("__", "."); // SHIELD
        storage_ops::throw_storage_error(scope, &operation, why); // SHIELD
    } // SHIELD
    true // SHIELD
}

pub(super) struct InternalArguments<'s> {
    names: Vec<v8::Local<'s, v8::String>>,
    values: Vec<v8::Local<'s, v8::Value>>,
}

fn op_names() -> impl Iterator<Item = &'static str> {
    let test = std::iter::empty();
    OP_NAMES.iter().copied().chain(test)
}

impl<'s> InternalArguments<'s> {
    fn new(
        scope: &mut v8::PinScope<'s, '_>,
        internals: v8::Local<'s, v8::Object>,
        ops: impl FnMut(
            &mut v8::PinScope<'s, '_>,
            v8::Local<'s, v8::String>,
        ) -> v8::Local<'s, v8::Value>,
    ) -> Self {
        let mut ops = ops;
        let mut names = vec![v8_strings::key(scope, &v8_strings::INTERNALS)];
        let mut values = vec![internals.into()];
        for name in op_names() {
            let key = v8::String::new(scope, name).unwrap();
            values.push(ops(scope, key));
            names.push(key);
        }
        Self { names, values }
    }
}

fn install_ops<'s>(scope: &mut v8::PinScope<'s, '_>) -> InternalArguments<'s> {
    let internals = v8::Object::new(scope);
    let mut functions = Vec::new();
    install_op_functions(scope, &mut functions);
    loader::withhold_functions(scope, &mut functions); // SHIELD
    let mut functions = functions.into_iter();
    let arguments = InternalArguments::new(scope, internals, |scope, key| {
        let function = functions.next().expect("one function per op name");
        internals.define_own_property(
            scope,
            key.into(),
            function.into(),
            v8::PropertyAttribute::READ_ONLY | v8::PropertyAttribute::DONT_DELETE,
        );
        function.into()
    });
    actor_runtime_state(scope)
        .internals
        .set(v8::Global::new(scope, internals))
        .unwrap_or_else(|_| panic!("internals were already installed"));
    arguments
}

pub(super) fn internal_arguments<'s>(scope: &mut v8::PinScope<'s, '_>) -> InternalArguments<'s> {
    let internals = internals(scope);
    InternalArguments::new(scope, internals, |scope, key| {
        internals.get(scope, key.into()).unwrap()
    })
}

pub(super) fn internals<'s>(scope: &mut v8::PinScope<'s, '_>) -> v8::Local<'s, v8::Object> {
    let state = actor_runtime_state(scope);
    let internals = state
        .internals
        .get()
        .expect("internals are installed before any script runs");
    v8::Local::new(scope, internals)
}

pub(super) fn internal_value<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    name: &str,
) -> Option<v8::Local<'s, v8::Value>> {
    let internals = internals(scope);
    let key = v8::String::new(scope, name).unwrap();
    internals
        .get(scope, key.into())
        .filter(|value| !value.is_undefined())
}

pub(super) fn internal_function<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    name: &str,
) -> Result<v8::Local<'s, v8::Function>> {
    internal_value(scope, name)
        .ok_or_else(|| anyhow!("no {name}"))?
        .try_into()
        .map_err(|_| anyhow!("{name} is not a function"))
}

pub(super) fn internal_object<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    name: &str,
) -> Result<v8::Local<'s, v8::Object>> {
    internal_value(scope, name)
        .and_then(|value| value.to_object(scope))
        .ok_or_else(|| anyhow!("missing {name} runtime state"))
}

pub(super) fn cell_state<'s>(
    scope: &mut v8::PinScope<'s, '_>,
) -> Result<v8::Local<'s, v8::Object>> {
    let internals = internals(scope);
    let key = v8_strings::key(scope, &v8_strings::CELL);
    internals
        .get(scope, key.into())
        .and_then(|value| value.to_object(scope))
        .ok_or_else(|| anyhow!("missing __cell runtime state"))
}

pub(super) fn run_internal_snippet<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    source: &str,
) -> Option<v8::Local<'s, v8::Value>> {
    let code = v8::String::new(scope, source)?;
    let arguments = InternalArguments {
        names: vec![v8_strings::key(scope, &v8_strings::INTERNALS)],
        values: vec![internals(scope).into()],
    };
    bootstrap::run_internal_script(scope, None, code, &arguments).ok()
}

ops! { OP_NAMES, install_op_functions,
        "__json_cut" => Calculates op_json_cut, // SHIELD
        "__json_plain_names" => Calculates op_json_plain_names, // SHIELD
        "__json_piece" => Calculates op_json_piece, // SHIELD
        "__ws_send" => Sends websocket::op_ws_send, // SHIELD
        "__ws_send_binary" => Sends websocket::op_ws_send_binary, // SHIELD
        "__ws_close" => Sends websocket::op_ws_close, // SHIELD
        "__ws_ended" => Ends websocket::op_ws_ended, // SHIELD
        "__ws_alloc" => Counts websocket::op_ws_alloc, // SHIELD
        "__ws_prepare_worker_handoff" => Counts websocket::op_ws_prepare_worker_handoff, // SHIELD
        "__ws_accept" => Sends websocket::op_ws_accept, // SHIELD
        "__ws_accept_regular" => Sends websocket::op_ws_accept_regular, // SHIELD
        "__ws_list" => Reads websocket::op_ws_list, // SHIELD
        "__ws_attachment_set" => Sends websocket::op_ws_attachment_set, // SHIELD
        "__ws_auto_response_set" => Sends websocket::op_ws_auto_response_set, // SHIELD
        "__ws_auto_response_get" => Reads websocket::op_ws_auto_response_get, // SHIELD
        "__ws_auto_response_ts" => Reads websocket::op_ws_auto_response_ts, // SHIELD
        "__ws_connect" => Starts websocket::op_ws_connect, // SHIELD
        "__ws_dial_scope" => Reads websocket::op_ws_dial_scope, // SHIELD
        "__ws_check_owner" => Reads websocket::op_ws_check_owner, // SHIELD
        "__ws_request_context" => Reads websocket::op_ws_request_context, // SHIELD
        "__ws_bind_target" => Sends websocket::op_ws_bind_target, // SHIELD
        "__ws_next" => Starts websocket::op_ws_next, // SHIELD
        "__ws_upgrade" => Starts websocket::op_ws_upgrade, // SHIELD
        "__hr_create" => Calculates html_rewriter::op_hr_create, // SHIELD
        "__hr_write" => Calculates html_rewriter::op_hr_write, // SHIELD
        "__hr_end" => Calculates html_rewriter::op_hr_end, // SHIELD
        "__hr_cmd" => Calculates html_rewriter::op_hr_cmd, // SHIELD
        "__hr_event" => Starts html_rewriter::op_hr_event, // SHIELD
        "__hr_take" => Calculates html_rewriter::op_hr_take, // SHIELD
        "__hr_free" => Calculates html_rewriter::op_hr_free, // SHIELD
        "__tcp_connect" => Sends tcp::op_tcp_connect, // SHIELD
        "__tcp_read" => Starts tcp::op_tcp_read, // SHIELD
        "__tcp_write" => Sends tcp::op_tcp_write, // SHIELD
        "__tcp_end" => Sends tcp::op_tcp_end, // SHIELD
        "__tcp_starttls" => Sends tcp::op_tcp_starttls, // SHIELD
        "__tcp_closed" => Starts tcp::op_tcp_closed, // SHIELD
        "__tcp_cancel" => Ends tcp::op_tcp_cancel, // SHIELD
        "__tcp_abort" => Ends tcp::op_tcp_abort, // SHIELD
        "__tcp_refusal" => Reads tcp::op_tcp_refusal, // SHIELD
        "__tcp_let_go" => Ends tcp::op_tcp_let_go, // SHIELD
        "__container_running" => Reads container::op_container_running, // SHIELD
        "__container_address" => Reads container::op_container_address, // SHIELD
        "__container_start" => Unserved container::op_container_no_container, // SHIELD
        "__container_monitor" => Unserved container::op_container_no_container, // SHIELD
        "__container_destroy" => Unserved container::op_container_no_container, // SHIELD
        "__container_signal" => Unserved container::op_container_no_container, // SHIELD
        "__container_inactivity" => Unserved container::op_container_no_container, // SHIELD
        "__container_exec" => Unserved container::op_container_no_container, // SHIELD
        "__container_exec_read" => Unserved container::op_container_process_closed, // SHIELD
        "__container_exec_write" => Unserved container::op_container_process_closed, // SHIELD
        "__container_exec_close" => Unserved container::op_container_process_closed, // SHIELD
        "__container_exec_wait" => Unserved container::op_container_process_closed, // SHIELD
        "__container_exec_kill" => Unserved container::op_container_process_closed, // SHIELD
        "__container_exec_drop" => Unserved container::op_container_exec_drop, // SHIELD
        "__storage_get" => Stores storage_ops::op_storage_get, // SHIELD
        "__storage_get_many" => Stores storage_ops::op_storage_get_many, // SHIELD
        "__sql_ingest" => Stores storage_ops::op_sql_ingest, // SHIELD
        "__sql_cursor_start" => Stores storage_ops::op_sql_cursor_start, // SHIELD
        "__sql_cursor_next" => Stores storage_ops::op_sql_cursor_next, // SHIELD
        "__sql_cursor_close" => Ends storage_ops::op_sql_cursor_close, // SHIELD
        "__sql_database_size" => Stores storage_ops::op_sql_database_size, // SHIELD
        "__d1_run" => Stores storage_ops::op_d1_run, // SHIELD
        "__storage_transaction_control" => Stores storage_ops::op_storage_transaction_control, // SHIELD
        "__transaction_sync" => Counts storage_ops::op_transaction_sync, // SHIELD
        "__log" => Calculates op_log, // SHIELD
        "__storage_put" => Stores storage_ops::op_storage_put, // SHIELD
        "__storage_queue_put" => Stores storage_ops::op_storage_queue_put, // SHIELD
        "__storage_queue_put_many" => Stores storage_ops::op_storage_queue_put_many, // SHIELD
        "__storage_put_serialized" => Stores storage_ops::op_storage_put_serialized, // SHIELD
        "__storage_flush_pending_puts" => Stores storage_ops::op_storage_flush_pending_puts, // SHIELD
        "__storage_sync" => Stores storage_ops::op_storage_sync, // SHIELD
        "__storage_cancel_pending_puts" => Ends storage_ops::op_storage_cancel_pending_puts, // SHIELD
        "__actor_abort" => Ends op_actor_abort, // SHIELD
        "__instance_reset" => Ends op_instance_reset, // SHIELD
        "__instance_open" => Counts op_instance_open, // SHIELD
        "__invocation_begin" => Counts op_invocation_begin, // SHIELD
        "__invocation_failed" => Counts op_invocation_failed, // SHIELD
        "__wf_run" => Reads workflows::op_wf_run, // SHIELD
        "__wf_trace" => Calculates workflows::op_wf_trace, // SHIELD
        "__cron_plan" => Calculates op_cron_plan, // SHIELD
        "__kv_blob" => Starts op_kv_blob, // SHIELD
        "__process_exit" => Ends op_process_exit, // SHIELD
        "__storage_delete" => Stores storage_ops::op_storage_delete, // SHIELD
        "__storage_queue_delete" => Stores storage_ops::op_storage_queue_delete, // SHIELD
        "__storage_list" => Stores storage_ops::op_storage_list, // SHIELD
        "__storage_sync_list_start" => Stores storage_ops::op_storage_sync_list_start, // SHIELD
        "__storage_sync_list_next" => Stores storage_ops::op_storage_sync_list_next, // SHIELD
        "__storage_delete_all" => Stores storage_ops::op_storage_delete_all, // SHIELD
        "$$urlParse" => Calculates op_url_parse, // SHIELD
        "$$urlPatternParse" => Calculates op_urlpattern_parse, // SHIELD
        "$$urlPatternMatchInput" => Calculates op_urlpattern_match_input, // SHIELD
        "$$atob" => Calculates op_atob, // SHIELD
        "$$btoa" => Calculates op_btoa, // SHIELD
        "$$textDecoderLabel" => Calculates op_text_decoder_label, // SHIELD
        "$$textDecoderNew" => Calculates op_text_decoder_new, // SHIELD
        "$$textDecoderDecode" => Calculates op_text_decoder_decode, // SHIELD
        "$$textDecoderDecodeOnce" => Calculates op_text_decoder_decode_once, // SHIELD
        "$$textDecoderFree" => Calculates op_text_decoder_free, // SHIELD
        "__alarm_set" => Stores op_alarm_set, // SHIELD
        "__queue_alarm_set_wait" => Stores op_queue_alarm_set_wait, // SHIELD
        "__host_request_token" => Reads op_host_request_token, // SHIELD
        "__alarm_get" => Stores op_alarm_get, // SHIELD
        "__alarm_delete" => Stores op_alarm_delete, // SHIELD
        "__loader_load" => Starts loader::op_loader_load, // SHIELD
        "__loader_fetch" => Starts loader::op_loader_fetch, // SHIELD
        "__loader_rpc" => Starts loader::op_loader_rpc, // SHIELD
        "__loader_drop" => Ends loader::op_loader_drop, // SHIELD
        "__facet_fetch" => Stores op_facet_fetch, // SHIELD
        "__facet_rpc" => Stores op_facet_rpc, // SHIELD
        "__stub_event" => Enters op_stub_event, // SHIELD
        "__facet_caller" => Reads op_facet_caller, // SHIELD
        "__running_object" => Reads op_running_object, // SHIELD
        "__facet_abort" => Ends op_facet_abort, // SHIELD
        "__facet_delete" => Stores op_facet_delete, // SHIELD
        "__do_call" => Starts op_do_call, // SHIELD
        "__svc_call" => Starts op_svc_call, // SHIELD
        "__svc_call_cancellable" => Starts op_svc_call_cancellable, // SHIELD
        "__svc_rpc" => Starts op_svc_rpc, // SHIELD
        "__queue_dispatch" => Sends op_queue_dispatch, // SHIELD
        "__queue_policy" => Calculates op_queue_policy, // SHIELD
        "__do_call_cancellable" => Starts op_do_call_cancellable, // SHIELD
        "__do_call_cancel" => Ends op_do_call_cancel, // SHIELD
        "__rpc_signal_new" => Calculates op_rpc_signal_new, // SHIELD
        "__rpc_signal_abort" => Ends op_rpc_signal_abort, // SHIELD
        "__rpc_signal_release" => Ends op_rpc_signal_release, // SHIELD
        "__rpc_signal_poll" => Reads op_rpc_signal_poll, // SHIELD
        "__rpc_signal_wait" => Starts op_rpc_signal_wait, // SHIELD
        "__rpc_signal_unsubscribe" => Ends op_rpc_signal_unsubscribe, // SHIELD
        "__do_id" => Calculates op_do_id, // SHIELD
        "__rpc_call" => Starts op_rpc_call, // SHIELD
        "__sc_encode" => Calculates storage_ops::op_sc_encode, // SHIELD
        "__sc_decode" => Calculates storage_ops::op_sc_decode, // SHIELD
        "__structured_clone" => Calculates storage_ops::op_structured_clone, // SHIELD
        "__op_fetch" => Starts op_fetch, // SHIELD
        "__r2_head" => Starts r2_ops::op_r2_head, // SHIELD
        "__r2_get" => Starts r2_ops::op_r2_get, // SHIELD
        "__r2_put" => Starts r2_ops::op_r2_put, // SHIELD
        "__r2_put_begin" => Starts r2_ops::op_r2_put_begin, // SHIELD
        "__r2_put_chunk" => Starts r2_ops::op_r2_put_chunk, // SHIELD
        "__r2_put_end" => Starts r2_ops::op_r2_put_end, // SHIELD
        "__r2_delete" => Starts r2_ops::op_r2_delete, // SHIELD
        "__r2_list" => Starts r2_ops::op_r2_list, // SHIELD
        "__r2_mp_begin" => Starts r2_ops::op_r2_mp_begin, // SHIELD
        "__r2_mp_resume" => Starts r2_ops::op_r2_mp_resume, // SHIELD
        "__r2_mp_part" => Starts r2_ops::op_r2_mp_part, // SHIELD
        "__r2_mp_complete" => Starts r2_ops::op_r2_mp_complete, // SHIELD
        "__r2_mp_abort" => Starts r2_ops::op_r2_mp_abort, // SHIELD
        "__r2_remote_open" => Starts r2_ops::op_r2_remote_open, // SHIELD
        "__asset_fetch" => Starts op_asset_fetch, // SHIELD
        "__http_stream_read" => Starts op_http_stream_read, // SHIELD
        "__http_stream_cancel" => Ends op_http_stream_cancel, // SHIELD
        "__http_stream_tee" => Starts op_http_stream_tee, // SHIELD
        "__response_stream_create" => Starts op_response_stream_create, // SHIELD
        "__response_stream_write" => Starts op_response_stream_write, // SHIELD
        "__response_stream_closed" => Starts op_response_stream_closed, // SHIELD
        "__response_stream_close" => Starts op_response_stream_close, // SHIELD
        "__request_stream_create" => Starts op_request_stream_create, // SHIELD
        "__request_stream_write" => Starts op_request_stream_write, // SHIELD
        "__op_timer" => Starts op_timer, // SHIELD
        "__op_timer_unrefed" => Starts op_timer_unrefed, // SHIELD
        "__isolate_condemn" => Ends op_isolate_condemn, // SHIELD
        "__timer_alloc" => Counts op_timer_alloc, // SHIELD
        "__io_context_id" => Counts op_io_context_id, // SHIELD
        "__with_input_gate_context" => Counts op_with_input_gate_context, // SHIELD
        "__with_origin_context" => Counts op_with_origin_context, // SHIELD
        "__origin_lives" => Counts op_origin_lives, // SHIELD
        "__hold_origin" => Counts op_hold_origin, // SHIELD
        "__release_origin" => Counts op_release_origin, // SHIELD
        "__gate_acquire" => Enters op_gate_acquire, // SHIELD
        "__gate_wait" => Starts op_gate_wait, // SHIELD
        "__gate_waits_for_others" => Counts op_gate_waits_for_others, // SHIELD
        "__gate_outermost" => Counts op_gate_outermost, // SHIELD
        "__gate_release" => Counts op_gate_release, // SHIELD
        "__gate_stands" => Counts op_gate_stands, // SHIELD
        "__gate_section" => Counts op_gate_section, // SHIELD
        "__hangup_held" => Counts op_hangup_held, // SHIELD
        "__timer_cancel" => Ends op_timer_cancel, // SHIELD
        "__crypto_operation" => Calculates crypto::op_crypto_operation, // SHIELD
        "$$randomValues" => Calculates crypto::op_webcrypto_random, // SHIELD
        "$$digest" => Calculates crypto::op_webcrypto_digest, // SHIELD
        "$$hmacSign" => Calculates crypto::op_webcrypto_hmac_sign, // SHIELD
        "$$hmacVerify" => Calculates crypto::op_webcrypto_hmac_verify, // SHIELD
        "$$aesEncrypt" => Calculates crypto::op_webcrypto_aes_encrypt, // SHIELD
        "$$aesDecrypt" => Calculates crypto::op_webcrypto_aes_decrypt, // SHIELD
        "$$pbkdf2" => Calculates crypto::op_node_pbkdf2, // SHIELD
        "$$hkdf" => Calculates crypto::op_node_hkdf, // SHIELD
        "$$timingSafeEqual" => Calculates crypto::op_timing_safe_equal, // SHIELD
        "__event_begin" => Counts op_event_begin, // SHIELD
        "__event_end" => Counts op_event_end, // SHIELD
        "__charge_subrequest" => Enters op_charge_subrequest, // SHIELD
        "__pending_event_begin" => Counts op_pending_event_begin, // SHIELD
        "__pending_event_end" => Counts op_pending_event_end, // SHIELD
        "__vfs_mkdir" => Calculates op_vfs_mkdir, // SHIELD
        "__vfs_read_file" => Calculates op_vfs_read_file, // SHIELD
        "__vfs_stat" => Calculates op_vfs_stat, // SHIELD
        "__wait_until" => Counts op_wait_until, // SHIELD
        "__wait_until_active" => Counts op_wait_until_active, // SHIELD
        "__wait_until_take" => Counts op_wait_until_take, // SHIELD
        "__event_depth" => Counts op_event_depth, // SHIELD
        "__als_get" => Calculates op_als_get, // SHIELD
        "__als_set" => Calculates op_als_set, // SHIELD
        "__util_type_flags" => Calculates op_util_type_flags, // SHIELD
        "__util_constructor_name" => Calculates op_util_constructor_name, // SHIELD
        "__util_proxy_details" => Calculates op_util_proxy_details, // SHIELD
        "__util_promise_details" => Calculates op_util_promise_details, // SHIELD
        "__util_preview_entries" => Calculates op_util_preview_entries, // SHIELD
        "__builtin_module" => Calculates op_builtin_module, // SHIELD
        "__zlib" => Calculates zlib::op_zlib, // SHIELD
        "__zlib_stream_new" => Calculates zlib::op_zlib_stream_new, // SHIELD
        "__zlib_stream_push" => Calculates zlib::op_zlib_stream_push, // SHIELD
        "__zlib_stream_end" => Calculates zlib::op_zlib_stream_end, // SHIELD
        "__zlib_stream_drop" => Calculates zlib::op_zlib_stream_drop, // SHIELD
}

fn op_kv_blob(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let request = args.get(0).to_rust_string_lossy(scope);
    let value = view_bytes(args.get(1));
    let event = event_context(scope); // SHIELD
    let caller = event.host_request(); // SHIELD
    let gate = egress_gate_request(&event, cellobjects_engine_logic::Channel::Service); // SHIELD
    let authority = gate
        .cell_scope()
        .and_then(|cell| storage::activation_epoch(cell).map(|epoch| (cell.to_string(), epoch)));
    let id = asyncrt::enqueue(async move {
        let (cell, activation_epoch) =
            authority.ok_or_else(|| "KV blob I/O requires active cell storage".to_string())?;
        await_egress_gate(gate).await?;
        if let Some(host) = crate::host_channels::KV_BLOB_TX.get() { // SHIELD
            let (reply, answer) = tokio::sync::oneshot::channel(); // SHIELD
            let mode = from_js::text::<serde_json::Value>(&request) // SHIELD
                .map_err(|error| format!("the KV blob request is not JSON: {error}"))?; // SHIELD
            let mode = mode["mode"].as_str().unwrap_or("").to_string(); // SHIELD
            let request = crate::host_channels::KvBlobReq { // SHIELD
                caller, // SHIELD
                mode, // SHIELD
                cell, // SHIELD
                epoch: activation_epoch, // SHIELD
                request, // SHIELD
                value, // SHIELD
                reply, // SHIELD
            }; // SHIELD
            host.send(request) // SHIELD
                .map_err(|_| "the KV blob channel is closed".to_string())?; // SHIELD
            return match answer.await { // SHIELD
                Ok(Ok(crate::host_channels::KvBlobAnswer::Bytes(bytes))) => { // SHIELD
                    Ok(asyncrt::OpOut::Bytes(bytes))
                }
                Ok(Ok(crate::host_channels::KvBlobAnswer::Json(json))) => { // SHIELD
                    Ok(asyncrt::OpOut::Str(json)) // SHIELD
                }
                Ok(Err(error)) => Err(error),
                Err(_) => Err("the host dropped the KV blob request".to_string()), // SHIELD
            }; // SHIELD
        } // SHIELD
        Err("the KV blob channel is closed".to_string()) // SHIELD
    });
    rv.set(promise_for(scope, id));
}

fn promise_for<'s>(scope: &mut v8::PinScope<'s, '_>, id: u64) -> v8::Local<'s, v8::Value> {
    let resolver = v8::PromiseResolver::new(scope).unwrap();
    let promise = resolver.get_promise(scope);
    promise_store(scope, id, v8::Global::new(scope, resolver));
    promise.into()
}

fn rejected_promise<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    message: &str,
) -> v8::Local<'s, v8::Value> {
    let resolver = v8::PromiseResolver::new(scope).unwrap();
    let promise = resolver.get_promise(scope);
    let message = v8_strings::words(scope, message); // SHIELD
    let exception = v8::Exception::error(scope, message);
    resolver.reject(scope, exception);
    promise.into()
}

fn op_queue_dispatch(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let script = args.get(0).to_rust_string_lossy(scope);
    let queue = args.get(1).to_rust_string_lossy(scope);
    let envelope = args.get(2).to_rust_string_lossy(scope);
    let context = event_context(scope);
    let Some(frame) = current_cell_event(&context) else {
        return loader_throw(scope, "Queue dispatch requires a cell event"); // SHIELD
    }; // SHIELD
    let (handed, taken) = tokio::sync::oneshot::channel(); // SHIELD
    let request = match crate::queue_policy::dispatch_request(
        current_generation(scope),
        frame.storage, // SHIELD
        script,
        queue,
        &envelope,
    ) {
        Ok(request) => QueueDispatchReq { // SHIELD
            caller: context.host_request(), // SHIELD
            handed: Some(handed), // SHIELD
            ..request // SHIELD
        }, // SHIELD
        Err(error) => return loader_throw(scope, &format!("{error:#}")),
    };
    if !QUEUE_DISPATCH_TX.get().is_some_and(|tx| tx.send(request).is_ok()) { // SHIELD
        return loader_throw(scope, "no Queue dispatch channel"); // SHIELD
    } // SHIELD
    let id = asyncrt::enqueue(async move {
        let refusal = match taken.await { // SHIELD
            Ok(Err(why)) if why.is_empty() => "refused".to_string(), // SHIELD
            Ok(Err(why)) => why, // SHIELD
            Ok(Ok(())) | Err(_) => String::new(), // SHIELD
        }; // SHIELD
        Ok(asyncrt::OpOut::Str(refusal)) // SHIELD
    });
    rv.set(promise_for(scope, id));
}

fn op_queue_policy(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    let request: serde_json::Value =
        match from_js::value(scope, args.get(0)) { // SHIELD
            Ok(request) => request,
            Err(error) => {
                return loader_throw(scope, &format!("invalid Queue policy input: {error}"))
            }
        };
    match crate::queue_policy::run(&request) {
        Ok(value) => v8_strings::answer(scope, rv, &value.to_string()), // SHIELD
        Err(error) => loader_throw(scope, &error.to_string()),
    }
}

fn current_generation(scope: &mut v8::PinScope) -> crate::generation::GenerationId {
    scope
        .get_slot::<crate::generation::GenerationTag>()
        .map(|tag| tag.0)
        .unwrap_or(0)
}

fn service_target( // SHIELD
    scope: &mut v8::PinScope,
    binding: v8::Local<v8::Value>, // SHIELD
    export: v8::Local<v8::Value>, // SHIELD
    props: v8::Local<v8::Value>, // SHIELD
) -> ServiceTarget { // SHIELD
    if binding.is_string() { // SHIELD
        return ServiceTarget::Binding(binding.to_rust_string_lossy(scope)); // SHIELD
    } // SHIELD
    ServiceTarget::OwnExport { // SHIELD
        name: export.to_rust_string_lossy(scope), // SHIELD
        props: view_bytes(props).unwrap_or_default(), // SHIELD
    } // SHIELD
}

fn op_svc_rpc(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    if let Err(error) = charge_subrequest(scope) { // SHIELD
        return loader_throw(scope, &error);
    }
    let target = match loader::target(scope, args.get(0), args.get(1), args.get(4)) { // SHIELD
        Ok(target) => target, // SHIELD
        Err(error) => return loader_throw(scope, &error),
    };
    let path = match from_js::value(scope, args.get(2)) { // SHIELD
        Ok(path) => path,
        Err(error) => return loader_throw(scope, &format!("service RPC path is invalid: {error}")),
    };
    let call_args = args.get(3);
    let operation = if call_args.is_null() {
        crate::WorkerRpcOperation::Get { path }
    } else {
        crate::WorkerRpcOperation::Call {
            path,
            args: view_bytes(call_args).unwrap_or_default(),
        }
    };
    let (tx, rx) = tokio::sync::oneshot::channel();
    let event = event_context(scope); // SHIELD
    let gate = egress_gate_request(&event, cellobjects_engine_logic::Channel::Service); // SHIELD
    let request = SvcRpcReq {
        caller: event.host_request(), // SHIELD
        generation: current_generation(scope),
        target,
        operation,
        reply: tx,
    };
    let id = asyncrt::enqueue(async move {
        gated_channel_send(gate, &SVC_RPC_TX, request, "no service binding channel").await?;
        match rx.await {
            Ok(Ok(result)) => Ok(result),
            Ok(Err(error)) => Err(format!("{error}")),
            Err(error) => Err(format!("service dropped: {error}")),
        }
    });
    rv.set(promise_for(scope, id));
}

fn op_svc_call(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    op_svc_call_impl(scope, args, &mut rv, false);
}

fn op_svc_call_cancellable(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    op_svc_call_impl(scope, args, &mut rv, true);
}

fn op_svc_call_impl(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: &mut v8::ReturnValue<v8::Value>,
    cancellable: bool,
) {
    if let Err(error) = charge_subrequest(scope) { // SHIELD
        return loader_throw(scope, &error);
    }
    let target = match loader::target(scope, args.get(0), args.get(6), args.get(7)) { // SHIELD
        Ok(target) => target, // SHIELD
        Err(error) => return loader_throw(scope, &error),
    };
    let url = args.get(1).to_rust_string_lossy(scope);
    let method = args.get(2).to_rust_string_lossy(scope);
    let stream_arg = args.get(5);
    let body = if stream_arg.is_number() {
        match body_named(scope, stream_arg, BodyEnd::Read) { // SHIELD
            Ok(body) => RequestBody::Stream(body), // SHIELD
            Err(error) => return loader_throw(scope, &format!("service binding: {error}")), // SHIELD
        } // SHIELD
    } else {
        let Some(bytes) = view_bytes(args.get(3)) else {
            return loader_throw(
                scope,
                "service binding: the request body is not a typed array",
            );
        };
        RequestBody::Bytes(bytes.into())
    };
    let headers: Vec<(String, String)> =
        match from_js::value(scope, args.get(4)) { // SHIELD
            Ok(headers) => headers,
            Err(error) => {
                return loader_throw(
                    scope,
                    &format!(
                        "service binding: the request headers are not a name/value list: {error}"
                    ),
                )
            }
        };
    let body_guard = match body.stream_id() {
        Some(stream_id) => match hand_on(scope, stream_id) { // SHIELD
            Ok(guard) => guard,
            Err(error) => return loader_throw(scope, &format!("service binding: {error}")), // SHIELD
        },
        None => RequestBodyGuard::of(&body),
    };
    let (tx, rx) = tokio::sync::oneshot::channel();
    let (request_id, cancel, cancel_guard) = if cancellable {
        let (request_id, cancelled, guard) = cancellable_call(scope); // SHIELD
        (Some(request_id), Some(cancelled), Some(guard)) // SHIELD
    } else {
        (None, None, None)
    };
    let event = event_context(scope); // SHIELD
    let gate = egress_gate_request(&event, cellobjects_engine_logic::Channel::Service); // SHIELD
    let request = SvcCallReq {
        caller: event.host_request(), // SHIELD
        cancel, // SHIELD
        generation: current_generation(scope),
        target,
        url,
        method,
        body,
        body_guard,
        headers,
        cf: args.get(8).to_rust_string_lossy(scope), // SHIELD
        reply: tx, // SHIELD
    }; // SHIELD
    let answers = answer_bodies(scope); // SHIELD
    let id = asyncrt::enqueue(async move {
        let mut cancel_guard = cancel_guard;
        gated_channel_send(gate, &SVC_CALL_TX, request, "no service binding channel").await?;
        let result = match rx.await {
            Ok(Ok(response)) => encode_http_response(response, true, &answers), // SHIELD
            Ok(Err(error)) => Err(format!("{error}")),
            Err(error) => Err(format!("service dropped: {error}")),
        };
        if let Some(cancel_guard) = cancel_guard.as_mut() {
            cancel_guard.disarm();
        }
        result
    });
    let promise = promise_for(scope, id);
    if let Some(request_id) = request_id {
        attach_cancel_id(scope, promise, request_id);
    }
    rv.set(promise);
}

fn loader_throw(scope: &mut v8::PinScope, message: &str) {
    let message = v8_strings::words(scope, message); // SHIELD
    let exception = v8::Exception::error(scope, message);
    scope.throw_exception(exception);
}

fn facet_scope(class_name: &str, place: &str) -> String { // SHIELD
    use sha2::Digest as _;
    let digest: [u8; 32] = sha2::Sha256::digest(place).into(); // SHIELD
    format!("{class_name}:{}", durable_object_id_hex(&digest))
}

fn running_object(scope: &mut v8::PinScope) -> Option<String> { // SHIELD
    let event = match reaction_continuation_id(scope) { // SHIELD
        Some(id) => actor_runtime_state(scope).io_context(id)?, // SHIELD
        None => current_context(), // SHIELD
    }; // SHIELD
    event.cell() // SHIELD
} // SHIELD

fn running_or_named(scope: &mut v8::PinScope, named: v8::Local<v8::Value>) -> Option<String> { // SHIELD
    running_object(scope).or_else(|| Some(named.to_rust_string_lossy(scope))) // SHIELD
} // SHIELD

fn op_running_object( // SHIELD
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let object = match args.length() { // SHIELD
        0 => running_object(scope), // SHIELD
        _ => running_or_named(scope, args.get(0)), // SHIELD
    };
    rv.set(v8::String::new(scope, &object.unwrap_or_default()).unwrap().into()); // SHIELD
}

fn open_event(scope: &mut v8::PinScope, id: Option<u64>) -> Option<Arc<IoContext>> { // SHIELD
    let turn = current_context(); // SHIELD
    let event = actor_runtime_state(scope).io_context(id?)?; // SHIELD
    (event.accepts_handed_ops() || turn.continuation_id() == id).then_some(event) // SHIELD
} // SHIELD

fn calling_event(scope: &mut v8::PinScope) -> (Arc<IoContext>, Option<Duration>) { // SHIELD
    let (own, driver) = (reaction_continuation_id(scope), operation_continuation_id(scope)); // SHIELD
    if let Some(event) = open_event(scope, own).or_else(|| open_event(scope, driver)) { // SHIELD
        return (event, None); // SHIELD
    } // SHIELD
    let app = crate::pool::current_slot().map(|slot| slot.app_waits()).unwrap_or_default(); // SHIELD
    (current_context(), Some(LATE_CALL.min(crate::runtime::nobody_waits(app)))) // SHIELD
} // SHIELD

const LATE_CALL: Duration = Duration::from_secs(30); // SHIELD

fn facet_parent( // SHIELD
    scope: &mut v8::PinScope,
    named: v8::Local<v8::Value>, // SHIELD
    running: Option<String>, // SHIELD
) -> Result<String, &'static str> { // SHIELD
    let named = named.to_rust_string_lossy(scope); // SHIELD
    running.filter(|running| *running == named).ok_or(NO_PARENT) // SHIELD
} // SHIELD

const NO_PARENT: &str = "facets are available only inside a Durable Object event"; // SHIELD

fn facet_name(scope: &mut v8::PinScope, value: v8::Local<v8::Value>) -> Vec<u8> { // SHIELD
    let Ok(name) = v8::Local::<v8::String>::try_from(value) else { // SHIELD
        return Vec::new();
    };
    let mut units = vec![0; name.length()]; // SHIELD
    name.write_v2(scope, 0, &mut units, v8::WriteFlags::empty()); // SHIELD
    crate::facet_table::name_of(&units) // SHIELD
} // SHIELD

fn facet_of( // SHIELD
    parent_scope: &str, // SHIELD
    name: &[u8], // SHIELD
) -> anyhow::Result<(String, storage::StorageIdentity)> { // SHIELD
    anyhow::ensure!(FACET_TX.get().is_some(), "open the facet database: {NO_FACETS}"); // SHIELD
    anyhow::ensure!(
        storage::activation_epoch(parent_scope).is_some(), // SHIELD
        NO_PARENT // SHIELD
    ); // SHIELD
    let number = crate::facet_table::find_or_create(parent_scope, name)?; // SHIELD
    let parent = storage::storage_identity(parent_scope)?.expect("the parent's database is open"); // SHIELD
    Ok((number, parent)) // SHIELD
} // SHIELD

async fn open_facet( // SHIELD
    parent: &storage::StorageIdentity,
    number: &str, // SHIELD
) -> Result<storage::OpenFile, String> { // SHIELD
    ask_facets(|reply| FacetReq::Open { // SHIELD
        room: parent.root_scope.clone(), // SHIELD
        epoch: parent.epoch,
        parent: parent.place.clone(), // SHIELD
        number: number.to_string(), // SHIELD
        reply, // SHIELD
    }) // SHIELD
    .await // SHIELD
    .and_then(|facet| storage::OpenFile::of_facet(facet, format!("{}/facets/{number}", parent.place))) // SHIELD
    .map_err(|error| format!("open the facet database: {error:#}"))
}

struct CalledFacet { // SHIELD
    run: Arc<facet_runs::Run>, // SHIELD
    heard: Option<Arc<storage::Heard>>, // SHIELD
    opening: u64,
}

impl CalledFacet { // SHIELD
    fn attach_websocket(&self, response: &HttpResponse) {
        if let Some(HttpResponseWebSocket::Cell(target)) = &response.websocket {
            ws_attach_facet(
                target.id,
                &self.run.scope, // SHIELD
                FacetSocket {
                    root: self.run.root.clone(), // SHIELD
                    stream: self.run.place.clone(), // SHIELD
                    epoch: self.run.epoch, // SHIELD
                    opening: self.opening,
                },
            );
        }
    }

    async fn gate_response(&self, socket: Option<u64>) -> Result<(), String> {
        let gated = self.gate_reply().await;
        if let (Err(_), Some(id)) = (&gated, socket) {
            ws_release_unanswered(id, &self.run.scope); // SHIELD
        }
        gated
    }

    async fn gate_reply(&self) -> Result<(), String> {
        self.run.prove_answer(facet_proofs::Upto::Itself).await?; // SHIELD
        if let Some(heard) = &self.heard { // SHIELD
            heard.hear(self.run.heard.saves()); // SHIELD
        } // SHIELD
        Ok(()) // SHIELD
    }
}

const OWN_SCRIPT_LOADER: u64 = 0;

enum FacetHost {
    Loaded(tokio::sync::watch::Receiver<LoaderState>),
    Own(crate::pool::Affiliation), // SHIELD
} // SHIELD

impl FacetHost {
    fn of(scope: &mut v8::PinScope, loader: u64) -> Result<Self, String> { // SHIELD
        if loader == OWN_SCRIPT_LOADER {
            return crate::pool::current_slot()
                .map(|slot| Self::Own(slot.affiliate())) // SHIELD
                .ok_or_else(|| "facet: no isolate runs this turn".to_string());
        }
        loaded_worker_state(scope, loader) // SHIELD
            .map(Self::Loaded) // SHIELD
            .ok_or_else(|| "worker loader: unknown worker".to_string())
    }

    async fn slot(self) -> Result<crate::pool::Affiliation, String> { // SHIELD
        match self {
            Self::Loaded(loaded) => Ok(loaded_worker_slot(loaded).await?.affiliate()), // SHIELD
            Self::Own(claimed) => Ok(claimed), // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

fn end_facets( // SHIELD
    tc: &mut v8::PinScope,
    state: &Arc<ActorRuntimeState>, // SHIELD
    parent: &storage::StorageIdentity,
    numbers: Option<&HashSet<&str>>, // SHIELD
    cut: &turn_watch::Cut, // SHIELD
) { // SHIELD
    let own = crate::pool::current_slot(); // SHIELD
    for run in facet_runs::end_below(&parent.place, numbers, cut) { // SHIELD
        let beside = own.as_ref().zip(run.slot()).is_some_and(|(own, its)| Arc::ptr_eq(own, &its)); // SHIELD
        if beside { // SHIELD
            end_facet(tc, state, &run.scope, cut); // SHIELD
        } // SHIELD
        run.close(cut.clone(), beside); // SHIELD
    } // SHIELD
} // SHIELD

fn end_facet( // SHIELD
    tc: &mut v8::PinScope,
    state: &Arc<ActorRuntimeState>, // SHIELD
    scope: &str, // SHIELD
    cut: &turn_watch::Cut, // SHIELD
) { // SHIELD
    storage::end_facet_opening(scope); // SHIELD
    if let Some(instance) = turn_watch::open_instance(state, scope) { // SHIELD
        end_instance(tc, state, &instance, cut); // SHIELD
    } // SHIELD
} // SHIELD

fn release_facets(tc: &mut v8::PinScope, state: &Arc<ActorRuntimeState>, parent: &str) { // SHIELD
    if let Some(parent) = storage::place_of(parent) { // SHIELD
        end_facets(tc, state, &parent, None, &released()); // SHIELD
    } // SHIELD
} // SHIELD

fn released() -> turn_watch::Cut { // SHIELD
    turn_watch::Cut::Stop("The parent Durable Object was released.".into()) // SHIELD
}

pub(crate) async fn release_root_facets(root: &str, how: facet_proofs::Left) { // SHIELD
    for run in facet_runs::end_below(root, None, &released()) { // SHIELD
        run.close(released(), false); // SHIELD
    } // SHIELD
    facet_runs::closed_below(root, None).await; // SHIELD
    facet_proofs::leave(root, how); // SHIELD
} // SHIELD

fn forget_facets(parent: storage::StorageIdentity, numbers: Vec<String>) { // SHIELD
    asyncrt::spawn(async move {
        let deleted = numbers.iter().map(String::as_str).collect(); // SHIELD
        facet_runs::closed_below(&parent.place, Some(&deleted)).await; // SHIELD
        facet_proofs::forget(&parent.place, &deleted); // SHIELD
        drop(deleted); // SHIELD
        let told = ask_facets(|reply| FacetReq::Delete { // SHIELD
            room: parent.root_scope, // SHIELD
            epoch: parent.epoch,
            parent: parent.place.clone(), // SHIELD
            numbers, // SHIELD
            reply, // SHIELD
        }); // SHIELD
        if let Err(error) = told.await { // SHIELD
            tracing::debug!(parent = %parent.place, %error, "the node did not take a delete"); // SHIELD
        } // SHIELD
    }); // SHIELD
} // SHIELD

struct FacetStart {
    host: FacetHost, // SHIELD
    number: String, // SHIELD
    parent: storage::StorageIdentity,
    made_with: Arc<MadeWith>, // SHIELD
} // SHIELD

impl FacetStart { // SHIELD
    async fn open(self, run: Arc<facet_runs::Run>) -> Result<(), String> { // SHIELD
        let slot = self.host.slot().await?; // SHIELD
        let file = open_facet(&self.parent, &self.number).await?; // SHIELD
        let startup = EmbeddedStartup { // SHIELD
            number: self.number, // SHIELD
            heard: run.heard.clone(), // SHIELD
            file, // SHIELD
            made_with: self.made_with.clone(), // SHIELD
        }; // SHIELD
        slot.slot() // SHIELD
            .turn(|worker| {
                if run.ended().is_none() { // SHIELD
                    let opening = worker.own_embedded_cell(&run.scope, &self.parent, startup)?; // SHIELD
                    run.is_opened(facet_runs::Open { // SHIELD
                        slot: slot.slot().clone(), // SHIELD
                        opening, // SHIELD
                        made_with: self.made_with, // SHIELD
                    }); // SHIELD
                } // SHIELD
                anyhow::Ok(())
            })
            .await
            .map_err(|error| format!("worker loader facet: {error}"))
    }
}

fn take_over_cell(tc: &mut v8::PinScope, cell: &str) -> Result<()> { // SHIELD
    finish_cell_adoption(tc, cell, true)?; // SHIELD
    let facet = storage::facet_opening(cell).zip(storage::place_of(cell)); // SHIELD
    match facet.and_then(|(opening, facet)| facet_runs::made_with(&facet.place, opening)) { // SHIELD
        Some(made_with) => configure_facet(tc, cell, &made_with), // SHIELD
        None => Ok(()),
    }
}

pub fn facet_is_open(place: &str, epoch: u64) -> bool { // SHIELD
    facet_runs::is_open(place, epoch) // SHIELD
} // SHIELD

#[derive(Clone)]
pub struct Calling { // SHIELD
    request: Option<RequestId>, // SHIELD
    sections: Vec<(String, cellobjects_engine_logic::gate::EventId)>, // SHIELD
    open: Vec<EventOpen>, // SHIELD
} // SHIELD

type EventOpen = Arc<tokio::sync::watch::Sender<()>>; // SHIELD

pub(crate) struct Visitor(Vec<EventOpen>); // SHIELD

impl Visitor { // SHIELD
    pub(crate) const NONE: Self = Self(Vec::new()); // SHIELD

    pub(crate) fn has_left(&self) -> bool { // SHIELD
        !self.0.is_empty() && self.0.iter().all(|open| open.is_closed()) // SHIELD
    } // SHIELD

    pub(crate) async fn leaves(&self) { // SHIELD
        if self.0.is_empty() || self.has_left() { // SHIELD
            return std::future::pending().await; // SHIELD
        } // SHIELD
        for open in &self.0 { // SHIELD
            open.closed().await; // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

struct Called { // SHIELD
    sections: Vec<(String, cellobjects_engine_logic::gate::EventId)>, // SHIELD
    open: Vec<Weak<tokio::sync::watch::Sender<()>>>, // SHIELD
} // SHIELD

impl Calling { // SHIELD
    fn of( // SHIELD
        caller: &Arc<IoContext>, // SHIELD
        section: Option<cellobjects_engine_logic::gate::EventId>, // SHIELD
        at_most: Option<Duration>, // SHIELD
    ) -> Self { // SHIELD
        let called = caller.called.get(); // SHIELD
        let mut sections = called.map(|called| called.sections.clone()).unwrap_or_default(); // SHIELD
        sections.extend(caller.cell().zip(section)); // SHIELD
        let above = called.into_iter().filter(|_| at_most.is_none()).flat_map(|called| &called.open); // SHIELD
        let mut open: Vec<_> = above.filter_map(Weak::upgrade).filter(|open| !open.is_closed()).collect(); // SHIELD
        open.push(Arc::new(asyncrt::enqueue_facet_event(caller.continuation_id(), at_most))); // SHIELD
        Self { request: caller.host_request(), sections, open } // SHIELD
    } // SHIELD
} // SHIELD

pub struct FacetCall { // SHIELD
    calling: Calling, // SHIELD
    run: Arc<facet_runs::Run>, // SHIELD
} // SHIELD

struct FacetCaller { // SHIELD
    call: FacetCall, // SHIELD
    heard: Option<Arc<storage::Heard>>, // SHIELD
    order: CallOrder, // SHIELD
} // SHIELD

impl FacetCaller { // SHIELD
    fn of( // SHIELD
        scope: &mut v8::PinScope,
        args: &v8::FunctionCallbackArguments,
    ) -> Result<Self, String> { // SHIELD
        let loader = args.get(0).integer_value(scope).unwrap_or(0).max(0) as u64;
        let class_name = args.get(1).to_rust_string_lossy(scope);
        let running = running_object(scope); // SHIELD
        let parent_scope = facet_parent(scope, args.get(2), running)?; // SHIELD
        let name = facet_name(scope, args.get(3)); // SHIELD
        let id_sc = view_bytes(args.get(4)).ok_or("facet identity is not a typed array")?; // SHIELD
        let props_sc = loader_props_bytes(args.get(5))?; // SHIELD
        let section = entered_section(scope, args.get(6)); // SHIELD
        let (number, parent) = // SHIELD
            facet_of(&parent_scope, &name).map_err(|error| error.to_string())?; // SHIELD
        let host = FacetHost::of(scope, loader)?; // SHIELD
        let run = facet_runs::join( // SHIELD
            &parent, // SHIELD
            storage::facet_opening(&parent_scope), // SHIELD
            &number, // SHIELD
            |place| facet_scope(&class_name, place), // SHIELD
            |run| { // SHIELD
                let start = FacetStart { // SHIELD
                    host, // SHIELD
                    number: number.clone(), // SHIELD
                    parent: parent.clone(), // SHIELD
                    made_with: Arc::new(MadeWith { id_sc, props_sc }), // SHIELD
                }; // SHIELD
                start.open(run) // SHIELD
            }, // SHIELD
        )?; // SHIELD
        let caller = event_context(scope); // SHIELD
        Ok(Self { // SHIELD
            call: FacetCall { // SHIELD
                calling: Calling::of(&caller, section, None), // SHIELD
                run: run.clone(), // SHIELD
            }, // SHIELD
            heard: parent.heard, // SHIELD
            order: enter_call_order(&caller, &run.scope), // SHIELD
        }) // SHIELD
    } // SHIELD

    async fn drive( // SHIELD
        self, // SHIELD
        job: impl FnOnce(FacetCall, CallOrder) -> CellJob, // SHIELD
    ) -> Result<(CalledFacet, tokio::task::JoinHandle<()>), String> { // SHIELD
        let Self { call, heard, order } = self; // SHIELD
        let run = call.run.clone(); // SHIELD
        let callers = call.calling.open.clone(); // SHIELD
        let (working, open) = run.opened().await?; // SHIELD
        let slot = open.slot.affiliate(); // SHIELD
        let job = job(call, order); // SHIELD
        let driving = tokio::spawn(async move { // SHIELD
            crate::runtime::drive_cell(slot, job, None).await; // SHIELD
            drop((working, callers)); // SHIELD
        }); // SHIELD
        Ok((CalledFacet { run, heard, opening: open.opening }, driving)) // SHIELD
    } // SHIELD
}

fn op_facet_rpc(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let method = args.get(7).to_rust_string_lossy(scope);
    let call_args = view_bytes(args.get(8)).unwrap_or_default();
    let caller = match FacetCaller::of(scope, &args) { // SHIELD
        Ok(caller) => caller, // SHIELD
        Err(error) => return loader_throw(scope, &error),
    };
    let async_id = asyncrt::enqueue_on_own_task(async move { // SHIELD
        let (reply, receive) = tokio::sync::oneshot::channel();
        let job = |call: FacetCall, order| CellJob::Rpc { // SHIELD
            request_id: None,
            scope: call.run.scope.clone(), // SHIELD
            facet: Some(call), // SHIELD
            order: Some(order), // SHIELD
            name: None,
            method,
            args: RpcData::V8(call_args.into()),
            reply,
        };
        let (facet, driving) = caller.drive(job).await?; // SHIELD
        let replied = receive.await;
        if replied.is_ok() {
            facet.gate_reply().await?;
        }
        match replied {
            Ok(Ok(outcome)) => match outcome.data {
                RpcData::V8(bytes) => Ok(Vec::<u8>::from(bytes)),
                RpcData::Json(_) => Err("facet RPC answered JSON".to_string()),
            },
            Ok(Err(error)) => Err(format!("{error}")),
            Err(_) => match driving.await {
                Err(error) => Err(format!("facet RPC task died: {error}")),
                Ok(()) => Err("facet dropped RPC result".to_string()),
            },
        }
    });
    rv.set(promise_for(scope, async_id));
}

fn op_facet_fetch(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let url = args.get(7).to_rust_string_lossy(scope);
    let method = args.get(8).to_rust_string_lossy(scope);
    let stream_arg = args.get(11);
    let body = if stream_arg.is_number() {
        match body_named(scope, stream_arg, BodyEnd::Read) { // SHIELD
            Ok(body) => RequestBody::Stream(body), // SHIELD
            Err(error) => return loader_throw(scope, &format!("facet: {error}")), // SHIELD
        } // SHIELD
    } else {
        let Some(bytes) = view_bytes(args.get(9)) else {
            return loader_throw(scope, "facet: the request body is not a typed array");
        };
        RequestBody::Bytes(bytes.into())
    };
    let headers: Vec<(String, String)> =
        match from_js::value(scope, args.get(10)) { // SHIELD
            Ok(headers) => headers,
            Err(error) => return loader_throw(scope, &format!("facet headers: {error}")),
        };
    let mut body_guard = match body.stream_id() {
        Some(stream_id) => match hand_on(scope, stream_id) { // SHIELD
            Ok(guard) => guard,
            Err(error) => return loader_throw(scope, &format!("facet: {error}")), // SHIELD
        },
        None => RequestBodyGuard::of(&body),
    };
    let caller = match FacetCaller::of(scope, &args) { // SHIELD
        Ok(caller) => caller, // SHIELD
        Err(error) => return loader_throw(scope, &error),
    };
    let answers = answer_bodies(scope); // SHIELD
    let async_id = asyncrt::enqueue_on_own_task(async move { // SHIELD
        let (reply, receive) = tokio::sync::oneshot::channel();
        let job = |call: FacetCall, order| CellJob::Fetch { // SHIELD
            request_id: None,
            scope: call.run.scope.clone(), // SHIELD
            name: None,
            url,
            method,
            body,
            headers,
            reply,
            order: Some(order), // SHIELD
            facet: Some(call), // SHIELD
        }; // SHIELD
        let (facet, driving) = caller.drive(job).await?; // SHIELD
        let replied = receive.await;
        if let Ok(Err(_)) = &replied {
            facet.gate_reply().await?;
        }
        match replied {
            Ok(Ok(response)) => {
                body_guard.disarm();
                let socket = match &response.websocket {
                    Some(HttpResponseWebSocket::Cell(target)) => Some(target.id),
                    _ => None,
                };
                facet.gate_response(socket).await?;
                facet.attach_websocket(&response);
                encode_http_response(response, true, &answers) // SHIELD
            }
            Ok(Err(error)) => Err(format!("{error}")),
            Err(_) => match driving.await {
                Err(error) => Err(format!("facet fetch task died: {error}")),
                Ok(()) => Err("facet dropped fetch response".to_string()),
            },
        }
    });
    rv.set(promise_for(scope, async_id));
}

fn facet_tells( // SHIELD
    cell: &str, // SHIELD
    position: fn(&str) -> anyhow::Result<Option<u64>>, // SHIELD
) -> anyhow::Result<Option<impl std::future::Future<Output = Result<(), GateRefusal>> + Send + 'static>> { // SHIELD
    let Some(facet) = storage::place_of(cell).filter(|it| !it.facet_path.is_empty()) else { // SHIELD
        return Ok(None);
    };
    position(cell)?; // SHIELD
    let proof = once_committed(cell, move |cell| { // SHIELD
        let _ = position(cell); // SHIELD
        facet_proofs::prove(&facet.root_scope, facet.epoch, &facet.place, facet_proofs::Upto::Above) // SHIELD
    }); // SHIELD
    Ok(Some(async move { proof.await.map_err(|_| GateRefusal::Dropped)?.await })) // SHIELD
} // SHIELD

fn once_committed<T: Send + 'static>( // SHIELD
    cell: &str, // SHIELD
    say: impl FnOnce(&str) -> T + Send + 'static, // SHIELD
) -> tokio::sync::oneshot::Receiver<T> { // SHIELD
    let (tell, said) = tokio::sync::oneshot::channel(); // SHIELD
    let own = cell.to_string(); // SHIELD
    let then = move || drop(tell.send(say(&own))); // SHIELD
    if storage::has_writes_to_commit(cell) { // SHIELD
        storage::after_writes(cell, Box::new(then)); // SHIELD
    } else { // SHIELD
        then(); // SHIELD
    } // SHIELD
    said // SHIELD
} // SHIELD

fn op_stub_event( // SHIELD
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let call = args.get(1).to_rust_string_lossy(scope); // SHIELD
    let made_in = entered_section(scope, args.get(2)); // SHIELD
    let section = entered_section(scope, args.get(3)); // SHIELD
    let (caller, at_most) = calling_event(scope); // SHIELD
    let (Some(slot), Some(own)) = (crate::pool::current_slot(), storage::place_of(&cell)) else { // SHIELD
        return loader_throw(scope, "the Durable Object of this RPC stub is not open"); // SHIELD
    }; // SHIELD
    let calling_cell = running_or_named(scope, args.get(5)).filter(|cell| !cell.is_empty()); // SHIELD
    let telling = calling_cell.as_deref().map(storage::place_of); // SHIELD
    if let Some(None) = telling { // SHIELD
        return loader_throw(scope, "the Durable Object whose code calls this RPC stub has ended"); // SHIELD
    } // SHIELD
    let of_the_room = |it: &storage::StorageIdentity| it.root_scope == own.root_scope; // SHIELD
    let beside = telling.flatten().filter(of_the_room); // SHIELD
    let teller = calling_cell.as_deref().filter(|_| beside.is_some()); // SHIELD
    let state = actor_runtime_state(scope);
    let saved = teller.and_then(|teller| turn_watch::open_instance(&state, teller)); // SHIELD
    let teller_ends = saved.map(|it| turn_watch::EventEnd::of(&state, &it)).unwrap_or_default(); // SHIELD
    let told = match teller.map(|teller| facet_tells(teller, storage::write_position)).transpose() { // SHIELD
        Ok(told) => told.flatten(), // SHIELD
        Err(error) => return loader_throw(scope, &error.to_string()),
    };
    let facet = match storage::facet_opening(&cell) { // SHIELD
        None => None, // SHIELD
        Some(opening) => { // SHIELD
            let Some((run, working)) = facet_runs::at_work(&own.place, opening) else { // SHIELD
                return loader_throw(scope, "the parent Durable Object stopped"); // SHIELD
            }; // SHIELD
            match storage::storage_identity(&own.root_scope) { // SHIELD
                Ok(room) => { // SHIELD
                    if let Some(caller) = room.as_ref().or(beside.as_ref()) { // SHIELD
                        run.heard.hear(caller.root_saves); // SHIELD
                    } // SHIELD
                }
                Err(error) => return loader_throw(scope, &error.to_string()),
            }
            Some((run, working)) // SHIELD
        } // SHIELD
    }; // SHIELD
    let mut stays = None; // SHIELD
    let goes_with = caller.cell().as_deref().and_then(storage::place_of); // SHIELD
    let calling = if goes_with.as_ref().is_some_and(of_the_room) { // SHIELD
        Calling::of(&caller, section, at_most) // SHIELD
    } else { // SHIELD
        let maker = origin_arg(scope, args.get(4)).and_then(|id| actor_runtime_state(scope).io_context(id)); // SHIELD
        let request = maker.and_then(|maker| maker.host_request()); // SHIELD
        let (visitor, waits) = tokio::sync::watch::channel(()); // SHIELD
        stays = Some(waits); // SHIELD
        Calling { request, sections: Vec::new(), open: vec![Arc::new(visitor)] } // SHIELD
    }; // SHIELD
    let section = sections::entered(&cell, &calling.sections, made_in); // SHIELD
    let order = enter_call_order(&caller, &format!("{cell} by a stub {section:?}")); // SHIELD
    let (facet, working) = facet.unzip(); // SHIELD
    let called = facet.clone(); // SHIELD
    let heard = beside.and_then(|beside| beside.heard); // SHIELD
    let callers = calling.open.clone(); // SHIELD
    let (reply, receive) = tokio::sync::oneshot::channel();
    let job = CellJob::Stub { // SHIELD
        scope: cell, // SHIELD
        call, // SHIELD
        section, // SHIELD
        calling, // SHIELD
        facet, // SHIELD
        order: Some(order), // SHIELD
        reply, // SHIELD
    }; // SHIELD
    let slot = slot.affiliate(); // SHIELD
    tokio::spawn(async move {
        let told = match told { // SHIELD
            Some(told) => told.await.inspect_err(|why| end_refused(&teller_ends, &own.root_scope, why)), // SHIELD
            None => Ok(()),
        };
        match told {
            Ok(()) => drop(crate::runtime::drive_cell(slot, job, None).await), // SHIELD
            Err(refusal) => job.fail(anyhow!("facet call: {refusal}")), // SHIELD
        } // SHIELD
        drop((working, callers)); // SHIELD
    }); // SHIELD
    let before = asyncrt::spawn_count();
    let answer = async move { // SHIELD
        let _stays = stays; // SHIELD
        let replied = receive.await;
        if let (Ok(_), Some(facet)) = (&replied, &called) { // SHIELD
            facet.prove_answer(facet_proofs::Upto::Above).await?; // SHIELD
        } // SHIELD
        if let (Some(heard), Ok(reply)) = (heard, &replied) { // SHIELD
            heard.hear(match called { // SHIELD
                Some(facet) => facet.heard.saves(), // SHIELD
                None => { // SHIELD
                    let positions = crate::engine_api::answer_positions(reply); // SHIELD
                    let saves = positions.and_then(|(save, observed)| save.map(AskedSave::position).max(observed)); // SHIELD
                    storage::RootSaves { position: saves.unwrap_or(0), observed: saves } // SHIELD
                } // SHIELD
            }); // SHIELD
        }
        match replied {
            Ok(Ok(outcome)) => match outcome.data {
                RpcData::V8(bytes) => Ok(Vec::<u8>::from(bytes)),
                RpcData::Json(_) => Err("the RPC stub answered JSON".to_string()), // SHIELD
            },
            Ok(Err(error)) => Err(format!("{error}")),
            Err(_) => Err("the Durable Object of this RPC stub has ended".to_string()), // SHIELD
        } // SHIELD
    }; // SHIELD
    let async_id = match at_most { // SHIELD
        None => asyncrt::enqueue_on_own_task(answer), // SHIELD
        Some(at_most) => asyncrt::enqueue_on_own_task_at_most(at_most, unanswered(at_most), answer), // SHIELD
    }; // SHIELD
    let driver = operation_continuation_id(scope); // SHIELD
    if let (None, Some(event)) = (open_event(scope, driver), caller.continuation_id()) { // SHIELD
        asyncrt::attribute_spawns(before, event); // SHIELD
    } // SHIELD
    rv.set(promise_for(scope, async_id));
}

fn op_facet_abort(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let running = running_or_named(scope, args.get(0)); // SHIELD
    let parent_scope = match facet_parent(scope, args.get(0), running) { // SHIELD
        Ok(parent) => parent, // SHIELD
        Err(error) => return loader_throw(scope, error), // SHIELD
    }; // SHIELD
    let name = facet_name(scope, args.get(1)); // SHIELD
    let number = match crate::facet_table::find(&parent_scope, &name) { // SHIELD
        Ok(number) => number, // SHIELD
        Err(error) => return loader_throw(scope, &error.to_string()),
    };
    if let (Some(number), Some(parent)) = (number, storage::place_of(&parent_scope)) { // SHIELD
        let reason = args.get(2).to_rust_string_lossy(scope);
        end_facets_for(scope, &parent, &[number], &reason); // SHIELD
    } // SHIELD
} // SHIELD

fn end_facets_for( // SHIELD
    scope: &mut v8::PinScope,
    parent: &storage::StorageIdentity,
    numbers: &[String], // SHIELD
    reason: &str,
) {
    let cut = turn_watch::Cut::Reset { // SHIELD
        reason: reason.into(), // SHIELD
        mark: "".into(), // SHIELD
        own: true, // SHIELD
    }; // SHIELD
    let state = actor_runtime_state(scope);
    let numbers = numbers.iter().map(String::as_str).collect(); // SHIELD
    end_facets(scope, &state, parent, Some(&numbers), &cut); // SHIELD
} // SHIELD

fn end_deleted_facets( // SHIELD
    scope: &mut v8::PinScope,
    parent: storage::StorageIdentity,
    numbers: Vec<String>, // SHIELD
) { // SHIELD
    end_facets_for(scope, &parent, &numbers, "Facet was deleted."); // SHIELD
    forget_facets(parent, numbers); // SHIELD
}

fn op_facet_delete(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let running = running_or_named(scope, args.get(0)); // SHIELD
    let parent_scope = match facet_parent(scope, args.get(0), running) { // SHIELD
        Ok(parent) => parent, // SHIELD
        Err(error) => return loader_throw(scope, error), // SHIELD
    }; // SHIELD
    let name = facet_name(scope, args.get(1)); // SHIELD
    if FACET_TX.get().is_none() { // SHIELD
        return loader_throw(scope, &format!("delete facet storage: {NO_FACETS}")); // SHIELD
    } // SHIELD
    let Some(parent) = storage::place_of(&parent_scope) else { // SHIELD
        return loader_throw(scope, NO_PARENT); // SHIELD
    }; // SHIELD
    match crate::facet_table::delete(&parent_scope, &name) { // SHIELD
        Ok(Some(number)) => end_deleted_facets(scope, parent, vec![number]), // SHIELD
        Ok(None) => {}
        Err(error) => loader_throw(scope, &error.to_string()),
    }
}

impl Worker {
    pub(crate) fn begin_sweep(&mut self, scope: &str, parent: &storage::StorageIdentity) -> bool { // SHIELD
        let (_locker, _cells) = self.lock();
        crate::facet_table::begin_sweep(scope, parent) // SHIELD
    } // SHIELD

    pub(crate) fn sweep_facets( // SHIELD
        &mut self, // SHIELD
        scope: &str, // SHIELD
        parent: storage::StorageIdentity,
        stored: Vec<String>, // SHIELD
    ) { // SHIELD
        let (_locker, _cells) = self.lock();
        match crate::facet_table::dead(scope, &parent, stored) { // SHIELD
            Ok(dead) => { // SHIELD
                let Some(first) = dead.first() else { // SHIELD
                    return;
                };
                tracing::info!(parent = %parent.place, count = dead.len(), %first, "facets without a line are deleted"); // SHIELD
                forget_facets(parent, dead); // SHIELD
            }
            Err(error) => {
                tracing::warn!(parent = %parent.place, %error, "no sweep of an object's facets"); // SHIELD
            } // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

fn all_facets_deleted(scope: &mut v8::PinScope, parent_scope: &str, numbers: Vec<String>) { // SHIELD
    if let Some(parent) = storage::place_of(parent_scope) { // SHIELD
        end_deleted_facets(scope, parent, numbers); // SHIELD
    } // SHIELD
    let tc = std::pin::pin!(v8::TryCatch::new(scope));
    let tc = &mut tc.init();
    let parent = v8::String::new(tc, parent_scope).unwrap().into(); // SHIELD
    let _ = call_whole(tc, "__allFacetsDeleted", &[parent]); // SHIELD
    if tc.has_terminated() { // SHIELD
        tc.rethrow(); // SHIELD
    }
}

fn op_do_call(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    op_do_call_impl(scope, args, &mut rv, false);
}

fn op_do_call_cancellable(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    op_do_call_impl(scope, args, &mut rv, true);
}

fn op_do_call_impl(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: &mut v8::ReturnValue<v8::Value>,
    cancellable: bool,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let name_value = args.get(1);
    let name = (!name_value.is_null_or_undefined()).then(|| name_value.to_rust_string_lossy(scope));
    let url = args.get(2).to_rust_string_lossy(scope);
    let method = args.get(3).to_rust_string_lossy(scope);
    let stream_arg = args.get(6);
    let body = if stream_arg.is_number() {
        match body_named(scope, stream_arg, BodyEnd::Read) { // SHIELD
            Ok(body) => RequestBody::Stream(body), // SHIELD
            Err(error) => return loader_throw(scope, &format!("durable object: {error}")), // SHIELD
        } // SHIELD
    } else {
        let Some(bytes) = view_bytes(args.get(4)) else {
            return loader_throw(
                scope,
                "durable object: the request body is not a typed array",
            );
        };
        RequestBody::Bytes(bytes.into())
    };
    let headers: Vec<(String, String)> =
        match from_js::value(scope, args.get(5)) { // SHIELD
            Ok(headers) => headers,
            Err(error) => {
                return loader_throw(
                    scope,
                    &format!(
                        "durable object: the request headers are not a name/value list: {error}"
                    ),
                )
            }
        };
    let body_guard = match body.stream_id() {
        Some(stream_id) => match hand_on(scope, stream_id) { // SHIELD
            Ok(guard) => guard,
            Err(error) => return loader_throw(scope, &format!("durable object: {error}")), // SHIELD
        },
        None => RequestBodyGuard::of(&body),
    };
    let (tx, rx) = tokio::sync::oneshot::channel();
    let event = event_context(scope); // SHIELD
    let order = Some(enter_call_order(&event, &cell)); // SHIELD
    let (request_id, cancel, mut cancel_guard) = cancellable_call(scope); // SHIELD
    let gate = egress_gate_request(&event, cellobjects_engine_logic::Channel::CellRpc); // SHIELD
    let request = DoCallReq {
        caller: event.host_request(), // SHIELD
        cancel: Some(cancel),
        deliver_abort_to_handler: cancellable,
        scope: cell,
        name,
        url,
        method,
        body,
        body_guard,
        headers,
        reply: tx,
        order,
    };
    let answers = answer_bodies(scope); // SHIELD
    let id = asyncrt::enqueue(async move {
        gated_channel_send(gate, &DO_CALL_TX, request, "no proxy channel").await?;
        let result = match rx.await {
            Ok(Ok(mut response)) => { // SHIELD
                if cancellable {
                    if let Some(body) = response.stream.take() { // SHIELD
                        let kept = cancel_guard.keep_for_body(); // SHIELD
                        response.stream = Some(Box::pin(futures_util::StreamExt::map( // SHIELD
                            body, // SHIELD
                            move |chunk| { // SHIELD
                                let _kept = &kept; // SHIELD
                                chunk // SHIELD
                            }, // SHIELD
                        ))); // SHIELD
                    } // SHIELD
                } // SHIELD
                encode_http_response(response, true, &answers) // SHIELD
            } // SHIELD
            Ok(Err(e)) => Err(format!("{e}")),
            Err(e) => Err(format!("proxy dropped: {e}")),
        };
        cancel_guard.disarm();
        result
    });
    let p = promise_for(scope, id);
    if cancellable {
        attach_cancel_id(scope, p, request_id);
    }
    rv.set(p);
}

fn op_do_call_cancel(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let request_id = args.get(0).to_rust_string_lossy(scope);
    let Some(request_id) = parse_request_id(&request_id) else {
        return;
    };
    let id = CancelId::new(isolate_holder(scope), request_id); // SHIELD
    if let Some(cancel) = do_call_cancels().lock().unwrap().remove(&id) {
        let _ = cancel.send(Withdrawal::Aborted); // SHIELD
    } // SHIELD
} // SHIELD

fn random_signal_number() -> RequestId { // SHIELD
    let mut number = [0; 16]; // SHIELD
    getrandom::fill(&mut number).expect("OS random source unavailable"); // SHIELD
    RequestId::from_ne_bytes(number) // SHIELD
}

fn op_rpc_signal_new(
    scope: &mut v8::PinScope,
    _args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let signal = random_signal_number(); // SHIELD
    let made = RpcSignal { // SHIELD
        source: isolate_holder(scope), // SHIELD
        state: RpcSignalState::Live(LiveSignal::default()), // SHIELD
    }; // SHIELD
    let id = (application(scope), signal); // SHIELD
    rpc_signals().lock().unwrap().insert(id, made); // SHIELD
    let signal = v8::String::new(scope, &request_id_string(signal)).unwrap();
    rv.set(signal.into());
}

fn op_rpc_signal_abort(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let Some(signal) = rpc_signal(scope, args.get(0)) else { // SHIELD
        return;
    };
    let source = isolate_holder(scope); // SHIELD
    let reason = view_bytes(args.get(1)).unwrap_or_default();
    if own_live_signal(&mut rpc_signals().lock().unwrap(), &signal, &source).is_none() { // SHIELD
        return; // SHIELD
    } // SHIELD
    let cell = running_or_named(scope, args.get(2)).filter(|cell| !cell.is_empty()); // SHIELD
    let cell = cell.or_else(|| event_context(scope).cell()); // SHIELD
    let told = match cell.as_deref().map(|cell| facet_tells(cell, storage::position_so_far)).transpose() { // SHIELD
        Ok(told) => told.flatten(), // SHIELD
        Err(error) => return loader_throw(scope, &error.to_string()),
    };
    let by = cell.map(|cell| { // SHIELD
        once_committed(&cell, |cell| { // SHIELD
            let saves = storage::position_so_far(cell).ok().and_then(|sample| storage::identity(cell, sample)); // SHIELD
            Some((storage::place_of(cell)?.root_scope, saves.map(|teller| teller.root_saves))) // SHIELD
        }) // SHIELD
    }); // SHIELD
    let mut abort = Box::pin(async move { // SHIELD
        if let Some(told) = told { // SHIELD
            told.await.ok()?; // SHIELD
        } // SHIELD
        let by = match by { // SHIELD
            Some(by) => by.await.ok()?, // SHIELD
            None => None, // SHIELD
        }; // SHIELD
        Some(SignalAbort { reason, by }) // SHIELD
    }); // SHIELD
    if let Some(abort) = futures_util::FutureExt::now_or_never(&mut abort) { // SHIELD
        return settle_signal(&signal, abort); // SHIELD
    } // SHIELD
    if let Some(live) = own_live_signal(&mut rpc_signals().lock().unwrap(), &signal, &source) { // SHIELD
        live.aborting = true; // SHIELD
    } // SHIELD
    asyncrt::op_handle().spawn(async move { settle_signal(&signal, abort.await) }); // SHIELD
}

fn op_rpc_signal_release(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let Some(signal) = rpc_signal(scope, args.get(0)) else { // SHIELD
        return;
    };
    let source = isolate_holder(scope); // SHIELD
    let released = { // SHIELD
        let mut signals = rpc_signals().lock().unwrap();
        if let Some(live) = own_live_signal(&mut signals, &signal, &source).filter(|live| live.aborting) { // SHIELD
            live.released = true; // SHIELD
            return; // SHIELD
        } // SHIELD
        let its_own = signals // SHIELD
            .get(&signal) // SHIELD
            .is_some_and(|signal| signal.source == source); // SHIELD
        its_own.then(|| signals.remove(&signal)).flatten() // SHIELD
    }; // SHIELD
    if let Some(RpcSignalState::Live(live)) = released.map(|signal| signal.state) { // SHIELD
        for subscriber in live.subscribers.into_values() { // SHIELD
            let _ = subscriber.send(None);
        }
    }
}

fn op_rpc_signal_unsubscribe(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let Some(signal) = rpc_signal(scope, args.get(0)) else { // SHIELD
        return;
    };
    let Some(subscription) = parse_request_id(&args.get(1).to_rust_string_lossy(scope)) else {
        return;
    };
    unsubscribe_rpc_signal(&signal, subscription); // SHIELD
}

fn op_rpc_signal_poll(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let Some(signal) = rpc_signal(scope, args.get(0)) else { // SHIELD
        return;
    };
    let abort = match rpc_signals().lock().unwrap().get(&signal).map(|signal| &signal.state) { // SHIELD
        Some(RpcSignalState::Aborted(abort)) => Some(abort.clone()), // SHIELD
        Some(RpcSignalState::Live(_)) => return, // SHIELD
        None => None, // SHIELD
    }; // SHIELD
    match abort { // SHIELD
        Some(abort) => { // SHIELD
            let reason = abort.tell(&signal_hearer(scope, &args)); // SHIELD
            if !reason.is_empty() { // SHIELD
                rv.set(bytes_value(scope, reason)); // SHIELD
            } // SHIELD
        }
        None => rv.set(v8::null(scope).into()),
    }
}

fn op_rpc_signal_wait(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let Some(signal) = rpc_signal(scope, args.get(0)) else { // SHIELD
        return loader_throw(scope, "invalid RPC AbortSignal id");
    };
    let hearer = signal_hearer(scope, &args); // SHIELD
    let subscription = random_signal_number(); // SHIELD
    let (tx, rx) = tokio::sync::oneshot::channel();
    let immediate = {
        let mut signals = rpc_signals().lock().unwrap();
        match signals.get_mut(&signal).map(|signal| &mut signal.state) { // SHIELD
            Some(RpcSignalState::Live(live)) => { // SHIELD
                live.subscribers.insert(subscription, tx); // SHIELD
                None
            }
            Some(RpcSignalState::Aborted(abort)) => Some(Some(abort.clone())), // SHIELD
            None => Some(None),
        }
    };
    let guard = RpcSignalSubscriptionGuard { signal, subscription }; // SHIELD
    let id = asyncrt::enqueue_unrefed(async move {
        let _guard = guard;
        let abort = match immediate { // SHIELD
            Some(abort) => abort, // SHIELD
            None => rx.await.unwrap_or(None),
        };
        Ok(abort.map(|abort| abort.tell(&hearer)).unwrap_or_default()) // SHIELD
    });
    let promise = promise_for(scope, id);
    if let Some(object) = promise.to_object(scope) {
        let key = v8::String::new(scope, "__cellobjectsRpcSignalSubscription").unwrap();
        let value = v8::String::new(scope, &request_id_string(subscription)).unwrap();
        object.set(scope, key.into(), value.into());
    }
    rv.set(promise);
}

fn op_rpc_call(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let name_value = args.get(1);
    let name = (!name_value.is_null_or_undefined()).then(|| name_value.to_rust_string_lossy(scope));
    let method = args.get(2).to_rust_string_lossy(scope);
    let args = RpcData::V8(view_bytes(args.get(3)).unwrap_or_default().into());
    let (tx, rx) = tokio::sync::oneshot::channel();
    let event = event_context(scope); // SHIELD
    let gate = egress_gate_request(&event, cellobjects_engine_logic::Channel::CellRpc); // SHIELD
    let request = RpcCallReq {
        order: enter_call_order(&event, &cell), // SHIELD
        caller: event.host_request(), // SHIELD
        scope: cell,
        name,
        method,
        args,
        reply: tx,
    };
    let id = asyncrt::enqueue(async move {
        gated_channel_send(gate, &RPC_CALL_TX, request, "no RPC channel").await?;
        match rx.await {
            Ok(Ok(RpcData::V8(bytes))) => Ok(Vec::<u8>::from(bytes)),
            Ok(Ok(RpcData::Json(_))) => Err("RPC answered JSON to a structured-clone call".into()),
            Ok(Err(e)) => Err(format!("{e}")),
            Err(e) => Err(format!("RPC proxy dropped: {e}")),
        }
    });
    let p = promise_for(scope, id);
    rv.set(p);
}

fn op_fetch(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    if let Some(refusal) = tcp::refused_at_top_level() { // SHIELD
        return loader_throw(scope, refusal); // SHIELD
    } // SHIELD
    if let Err(error) = charge_subrequest(scope) { // SHIELD
        return loader_throw(scope, &error);
    }
    let egress = actor_runtime_state(scope).egress.clone();
    if egress == EgressPolicy::Deny {
        return loader_throw(
            scope,
            "This worker is not permitted to access the internet via global \
             functions like fetch(). It must use capabilities (such as \
             bindings in 'env') to talk to the outside world.",
        );
    }
    let method = args.get(0).to_rust_string_lossy(scope);
    let url = args.get(1).to_rust_string_lossy(scope);
    let body_arg = args.get(2);
    let stream_arg = args.get(5);
    let body: Option<RequestBody> = if body_arg.is_undefined() || body_arg.is_null() {
        None
    } else if stream_arg.is_number() {
        match body_named(scope, stream_arg, BodyEnd::Read) { // SHIELD
            Ok(body) => Some(RequestBody::Stream(body)), // SHIELD
            Err(error) => return loader_throw(scope, &format!("fetch: {error}")), // SHIELD
        } // SHIELD
    } else {
        match view_bytes(body_arg) {
            Some(bytes) => Some(RequestBody::Bytes(bytes.into())),
            None => return loader_throw(scope, "fetch: the request body is not a typed array"),
        }
    };
    let headers: Vec<(String, String)> = match from_js::value(scope, args.get(3)) { // SHIELD
        Ok(headers) => headers,
        Err(error) => {
            return loader_throw(
                scope,
                &format!("fetch: the request headers are not a name/value list: {error}"),
            )
        }
    };
    let redirect = args.get(4).to_rust_string_lossy(scope);
    let cancellable = args.get(6).boolean_value(scope);
    let length_arg = args.get(7); // SHIELD
    let body_length = (matches!(body, Some(RequestBody::Stream(_))) && length_arg.is_number()) // SHIELD
        .then(|| length_arg.number_value(scope)) // SHIELD
        .flatten() // SHIELD
        .filter(|length| (0.0..=9_007_199_254_740_991.0).contains(length) && length.fract() == 0.0) // SHIELD
        .map(|length| length as u64); // SHIELD
    let body_guard = match body.as_ref().and_then(RequestBody::stream_id) { // SHIELD
        Some(stream_id) => match hand_on(scope, stream_id) { // SHIELD
            Ok(guard) => guard,
            Err(error) => return loader_throw(scope, &format!("fetch: {error}")), // SHIELD
        },
        None => RequestBodyGuard(None),
    };
    match redirect.as_str() {
        "follow" | "manual" | "error" => {}
        other => return loader_throw(scope, &format!("fetch: unknown redirect mode {other}")),
    }
    if egress == EgressPolicy::Channel { // SHIELD
        let (request_id, cancel, cancel_guard) = if cancellable {
            let (request_id, cancelled, guard) = cancellable_call(scope); // SHIELD
            (Some(request_id), Some(cancelled), Some(guard)) // SHIELD
        } else {
            (None, None, None)
        };
        let (tx, rx) = tokio::sync::oneshot::channel();
        let event = event_context(scope); // SHIELD
        let gate = egress_gate_request(&event, cellobjects_engine_logic::Channel::Fetch); // SHIELD
        let counted = event.clone(); // SHIELD
        let request = crate::host_channels::FetchReq { // SHIELD
            redirects_left: event.subrequests_left(), // SHIELD
            subrequest_limit: event.subrequest_limit, // SHIELD
            redirected: Box::new(move |redirects| { // SHIELD
                counted // SHIELD
                    .subrequests // SHIELD
                    .fetch_add(redirects as usize, Ordering::Relaxed); // SHIELD
            }), // SHIELD
            caller: event.host_request(), // SHIELD
            cancel, // SHIELD
            url, // SHIELD
            method, // SHIELD
            headers, // SHIELD
            body, // SHIELD
            body_length, // SHIELD
            body_guard, // SHIELD
            redirect, // SHIELD
            reply: tx, // SHIELD
        }; // SHIELD
        let answers = answer_bodies(scope); // SHIELD
        let id = asyncrt::enqueue(async move {
            let mut cancel_guard = cancel_guard;
            gated_channel_send(
                gate,
                &crate::host_channels::FETCH_TX, // SHIELD
                request, // SHIELD
                "no fetch channel", // SHIELD
            )
            .await?;
            let result = match rx.await {
                Ok(Ok(response)) => encode_http_response(response, true, &answers), // SHIELD
                Ok(Err(error)) => Err(format!("{error}")),
                Err(error) => Err(format!("fetch: the host dropped the request: {error}")), // SHIELD
            };
            if let Some(cancel_guard) = cancel_guard.as_mut() {
                cancel_guard.disarm();
            }
            result
        });
        let promise = promise_for(scope, id);
        if let Some(request_id) = request_id {
            attach_cancel_id(scope, promise, request_id);
        }
        rv.set(promise);
        return;
    }
    match &egress { // SHIELD
        EgressPolicy::Deny | EgressPolicy::Channel | EgressPolicy::Broker(_) => {} // SHIELD
    }
    if let EgressPolicy::Broker(broker) = egress {
        let (request_id, cancel, cancel_guard) = if cancellable {
            let (request_id, cancelled, guard) = cancellable_call(scope); // SHIELD
            (Some(request_id), Some(cancelled), Some(guard)) // SHIELD
        } else {
            (None, None, None)
        };
        let (tx, rx) = tokio::sync::oneshot::channel();
        let event = event_context(scope); // SHIELD
        let gate = egress_gate_request(&event, cellobjects_engine_logic::Channel::Fetch); // SHIELD
        let request = SvcCallReq {
            caller: event.host_request(), // SHIELD
            cancel, // SHIELD
            generation: broker.generation,
            target: broker.target, // SHIELD
            url,
            method,
            body: body.unwrap_or_else(|| RequestBody::Bytes(Vec::new().into())),
            body_guard,
            headers,
            cf: args.get(8).to_rust_string_lossy(scope), // SHIELD
            reply: tx, // SHIELD
        }; // SHIELD
        let answers = answer_bodies(scope); // SHIELD
        let id = asyncrt::enqueue(async move {
            let mut cancel_guard = cancel_guard;
            gated_channel_send(gate, &SVC_CALL_TX, request, "no service binding channel").await?;
            let result = match rx.await {
                Ok(Ok(response)) => encode_http_response(response, true, &answers), // SHIELD
                Ok(Err(error)) => Err(format!("{error}")),
                Err(error) => Err(format!("globalOutbound Fetcher dropped: {error}")),
            };
            if let Some(cancel_guard) = cancel_guard.as_mut() {
                cancel_guard.disarm();
            }
            result
        });
        let promise = promise_for(scope, id);
        if let Some(request_id) = request_id {
            attach_cancel_id(scope, promise, request_id);
        }
        rv.set(promise);
        return;
    }
}

fn op_asset_fetch(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let method = args.get(0).to_rust_string_lossy(scope);
    let url = args.get(1).to_rust_string_lossy(scope);
    let headers: Vec<(String, String)> =
        match from_js::value(scope, args.get(2)) { // SHIELD
            Ok(headers) => headers,
            Err(error) => {
                return loader_throw(
                    scope,
                    &format!("assets: the request headers are not a name/value list: {error}"),
                )
            }
        };
    let generation = current_generation(scope);
    let caller = event_context(scope).host_request(); // SHIELD
    let (tx, rx) = tokio::sync::oneshot::channel();
    let answers = answer_bodies(scope); // SHIELD
    let id = asyncrt::enqueue(async move {
        let sent = ASSET_CALL_TX.get().is_some_and(|sender| {
            sender
                .send(AssetCallReq {
                    caller,
                    generation,
                    url,
                    method,
                    headers,
                    reply: tx,
                })
                .is_ok()
        });
        if !sent {
            return Err("no asset resolver channel".to_string());
        }
        match rx.await {
            Ok(Ok(response)) => encode_http_response(response, false, &answers), // SHIELD
            Ok(Err(error)) => Err(format!("asset fetch: {error}")),
            Err(error) => Err(format!("asset resolver dropped: {error}")),
        }
    });
    rv.set(promise_for(scope, id));
}

fn tee_http_stream(
    service: &Arc<HttpStreamService>,
    source: HttpTransferredStream,
) -> Result<(BodyRef, BodyRef), &'static str> { // SHIELD
    let (ids, pump) = prepare_http_stream_tee(service, source)?;
    asyncrt::op_handle().spawn(pump);
    Ok(ids)
}

fn op_http_stream_read(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let read = body_named(scope, args.get(0), BodyEnd::Read).map(|body| { // SHIELD
        event_context(scope).reads_body(body); // SHIELD
        http_stream_read(http_stream_service(), body) // SHIELD
    }); // SHIELD
    let id = asyncrt::enqueue(async move {
        match read?.await? { // SHIELD
            Some(bytes) => Ok(asyncrt::OpOut::Bytes(bytes)),
            None => Ok(asyncrt::OpOut::Str(HTTP_STREAM_DONE.into())),
        }
    });
    rv.set(promise_for(scope, id));
}

fn op_http_stream_tee(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    let service = http_stream_service();
    let taken = body_named(scope, args.get(0), BodyEnd::Read) // SHIELD
        .and_then(|body| Ok((body, service.checkout_transfer(body, None)?))); // SHIELD
    let (stream_id, source) = match taken { // SHIELD
        Ok(taken) => taken, // SHIELD
        Err(why) => { // SHIELD
            let message = v8_strings::words(scope, &why); // SHIELD
            let exception = v8::Exception::type_error(scope, message);
            scope.throw_exception(exception);
            return;
        }
    };
    let ids = match tee_http_stream(&service, source) {
        Ok(ids) => ids,
        Err(error) => {
            let message = v8::String::new(scope, error).unwrap();
            let exception = v8::Exception::type_error(scope, message);
            scope.throw_exception(exception);
            return;
        }
    };
    event_context(scope).replace_body_stream(stream_id, &service, ids); // SHIELD
    let json = serde_json::to_string(&(ids.0.number(), ids.1.number())).unwrap(); // SHIELD
    v8_strings::answer(scope, rv, &json); // SHIELD
}

fn op_http_stream_cancel(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    if let Ok(body) = body_named(scope, args.get(0), BodyEnd::GiveUp) { // SHIELD
        http_stream_service().cancel_source(body); // SHIELD
    } // SHIELD
}

fn op_response_stream_create(
    scope: &mut v8::PinScope,
    _args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let (writer, receiver) = tokio::sync::mpsc::channel(1);
    let (finished, _) = tokio::sync::watch::channel(false);
    let holder = holder(scope); // SHIELD
    let Some(stream_id) = http_stream_service().register_response_pair(
        receiver,
        ResponseStreamWriter::new(writer, finished), // SHIELD
        holder, // SHIELD
    ) else {
        let message = v8::String::new(scope, HTTP_STREAM_REGISTRATION_CLOSED).unwrap();
        let exception = v8::Exception::type_error(scope, message);
        scope.throw_exception(exception);
        return;
    };
    current_context()
        .produced
        .lock()
        .unwrap()
        .push(stream_id); // SHIELD
    rv.set(v8::Number::new(scope, stream_id.number() as f64).into()); // SHIELD
}

const BODY_ABANDONED: &str = "the Worker's request ended before it finished the body"; // SHIELD

fn fail_open_bodies(stream_ids: Vec<BodyRef>) { // SHIELD
    let service = http_stream_service();
    for stream_id in stream_ids { // SHIELD
        let Some((writer, _)) = service.writer_close_watch(stream_id) else { // SHIELD
            continue; // SHIELD
        }; // SHIELD
        if let Err(tokio::sync::mpsc::error::TrySendError::Full(failure)) = // SHIELD
            writer.try_send(Err(BODY_ABANDONED.to_string())) // SHIELD
        { // SHIELD
            drop(asyncrt::spawn(async move { // SHIELD
                let _ = writer.send(failure).await; // SHIELD
            })); // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

async fn write_body( // SHIELD
    service: Arc<HttpStreamService>,
    body: Result<BodyRef, String>, // SHIELD
    bytes: Option<Vec<u8>>,
) -> Result<(), String> {
    let body = body.map_err(|_| HttpStreamActivityError::Gone.write_message())?; // SHIELD
    response_stream_write(service, body, bytes).await // SHIELD
}

fn op_response_stream_write(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let body = body_named(scope, args.get(0), BodyEnd::Write); // SHIELD
    let bytes = args
        .get(1)
        .try_cast::<v8::ArrayBufferView>()
        .ok()
        .map(|view| {
            let mut bytes = vec![0; view.byte_length()];
            view.copy_contents(&mut bytes);
            bytes
        });
    let context = event_context(scope);
    let gate = egress_gate_request(&context, cellobjects_engine_logic::Channel::Response); // SHIELD
    let service = http_stream_service();
    let held = context.holds_what_it_passes_on(&service); // SHIELD
    let id = asyncrt::enqueue(async move {
        let _held = held; // SHIELD
        if let Err(error) = await_egress_gate(gate).await { // SHIELD
            if let Ok(body) = body { // SHIELD
                let _ = response_stream_close(service, body, error.clone()).await; // SHIELD
            }
            return Err(error);
        }
        write_body(service, body, bytes).await?; // SHIELD
        Ok(String::new())
    });
    rv.set(promise_for(scope, id));
}

fn op_response_stream_closed(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let (writer, mut finished) = body_named(scope, args.get(0), BodyEnd::Write) // SHIELD
        .ok() // SHIELD
        .and_then(|body| http_stream_service().writer_close_watch(body)) // SHIELD
        .map(|(writer, finished)| (Some(writer), Some(finished)))
        .unwrap_or((None, None));
    let id = asyncrt::enqueue(async move {
        let cancelled = match (writer, finished.as_mut()) {
            (Some(writer), Some(finished)) => crate::asyncrt::select_biased! {
                "stream completion wins a tie so a completed response is not reported as cancelled";
                result = finished.changed() => result.is_err(),
                _ = writer.closed() => true,
            },
            _ => false,
        };
        Ok(String::from(if cancelled {
            "cancelled"
        } else {
            "finished"
        }))
    });
    rv.set(promise_for(scope, id));
}

fn op_response_stream_close(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let body = body_named(scope, args.get(0), BodyEnd::Write); // SHIELD
    let error = args.get(1).to_rust_string_lossy(scope);
    let context = event_context(scope);
    let gate = egress_gate_request(&context, cellobjects_engine_logic::Channel::Response); // SHIELD
    let service = http_stream_service();
    let held = context.holds_what_it_passes_on(&service); // SHIELD
    let id = asyncrt::enqueue(async move {
        let _held = held; // SHIELD
        let Ok(body) = body else { return Ok(String::new()) }; // SHIELD
        let error = await_egress_gate(gate).await.err().unwrap_or(error); // SHIELD
        response_stream_close(service, body, error).await?; // SHIELD
        Ok(String::new())
    });
    rv.set(promise_for(scope, id));
}

fn op_request_stream_create( // SHIELD
    scope: &mut v8::PinScope,
    _args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let (writer, receiver) = tokio::sync::mpsc::channel(1);
    let (finished, _) = tokio::sync::watch::channel(false);
    let holder = holder(scope); // SHIELD
    let Some(stream_id) = http_stream_service().register_response_pair(
        receiver,
        ResponseStreamWriter::new(writer, finished), // SHIELD
        holder, // SHIELD
    ) else {
        let message = v8::String::new(scope, HTTP_STREAM_REGISTRATION_CLOSED).unwrap();
        let exception = v8::Exception::type_error(scope, message);
        scope.throw_exception(exception);
        return;
    };
    let context = event_context(scope);
    context.own_body_stream(stream_id);
    context.produced.lock().unwrap().push(stream_id); // SHIELD
    rv.set(v8::Number::new(scope, stream_id.number() as f64).into()); // SHIELD
}

fn op_request_stream_write( // SHIELD
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let body = body_named(scope, args.get(0), BodyEnd::Write); // SHIELD
    let bytes = args
        .get(1)
        .try_cast::<v8::ArrayBufferView>()
        .ok()
        .map(|view| {
            let mut bytes = vec![0; view.byte_length()];
            view.copy_contents(&mut bytes);
            bytes
        });
    let context = event_context(scope);
    let gate = egress_gate_request(&context, cellobjects_engine_logic::Channel::Fetch); // SHIELD
    let service = http_stream_service();
    let held = context.holds_what_it_passes_on(&service); // SHIELD
    let id = asyncrt::enqueue(async move {
        let _held = held; // SHIELD
        if let Err(error) = await_egress_gate(gate).await { // SHIELD
            if let Ok(body) = body { // SHIELD
                let _ = response_stream_close(service, body, error.clone()).await; // SHIELD
            }
            return Err(error);
        }
        write_body(service, body, bytes).await?; // SHIELD
        Ok(String::new())
    });
    rv.set(promise_for(scope, id));
}

fn op_timer_unrefed( // SHIELD
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let ms = args.get(0).number_value(scope).unwrap_or(0.0).max(0.0) as u64; // SHIELD
    let id = asyncrt::enqueue_unrefed(async move {
        tokio::time::sleep(std::time::Duration::from_millis(ms)).await; // SHIELD
        Ok(String::new())
    });
    rv.set(promise_for(scope, id));
}

fn op_timer(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    if turn_watch::refuses_timer(&actor_runtime_state(scope), || event_context(scope)) { // SHIELD
        return loader_throw(scope, STOPPING); // SHIELD
    } // SHIELD
    if let Err(why) = operation_driver(scope) { // SHIELD
        if turn_watch::tells_again(&actor_runtime_state(scope), reaction_continuation_id(scope)) { // SHIELD
            return loader_throw(scope, why); // SHIELD
        } // SHIELD
    } // SHIELD
    let timer_id = args.get(0).integer_value(scope).unwrap_or(0).max(0) as u64;
    let ms = args.get(1).number_value(scope).unwrap_or(0.0).max(0.0) as u64;
    let traced = if ms == 0 && tracing::enabled!(target: "cotrace::js", tracing::Level::INFO) { // SHIELD
        event_context(scope).host_request() // SHIELD
    } else { // SHIELD
        None // SHIELD
    }; // SHIELD
    let positive = if ms > 0 { // SHIELD
        traced_native_caller(scope) // SHIELD
    } else { // SHIELD
        None // SHIELD
    }; // SHIELD
    let (cancel_tx, mut cancel_rx) = tokio::sync::oneshot::channel();
    let timer = isolate_handle(scope, args.get(0)); // SHIELD
    timer_cancels().lock().unwrap().insert(timer, cancel_tx); // SHIELD
    let entry = TimerEntry(timer); // SHIELD
    let lifetime = match args.get(2).is_true() { // SHIELD
        true => asyncrt::OpLifetime::IoContext, // SHIELD
        false => asyncrt::OpLifetime::Handler, // SHIELD
    }; // SHIELD
    let id = asyncrt::enqueue_timer(timer, lifetime, async move { // SHIELD
        let _entry = entry; // SHIELD
        if let Some(caller) = traced { // SHIELD
            tracing::info!(target: "cotrace::js", ev = "timer.zero.polled", caller = %caller, timer_id); // SHIELD
        } // SHIELD
        if let Some(caller) = positive { // SHIELD
            tracing::info!(target: "cotrace::js", ev = "timer.positive.polled", %caller, timer_id); // SHIELD
        } // SHIELD
        crate::asyncrt::select! {
            _ = tokio::time::sleep(std::time::Duration::from_millis(ms)) => {
                if let Some(caller) = positive { // SHIELD
                    tracing::info!(target: "cotrace::js", ev = "timer.positive.completed", %caller, timer_id, outcome = "elapsed"); // SHIELD
                } // SHIELD
                if let Some(caller) = traced { // SHIELD
                    tracing::info!(target: "cotrace::js", ev = "timer.zero.elapsed", caller = %caller, timer_id); // SHIELD
                } // SHIELD
            } // SHIELD
            _ = &mut cancel_rx => { // SHIELD
                if let Some(caller) = positive { // SHIELD
                    tracing::info!(target: "cotrace::js", ev = "timer.positive.completed", %caller, timer_id, outcome = "cancelled"); // SHIELD
                } // SHIELD
            } // SHIELD
        }
        Ok(String::new())
    });
    if let Some(caller) = traced { // SHIELD
        tracing::info!(target: "cotrace::js", ev = "timer.zero.scheduled", caller = %caller, timer_id, op = id); // SHIELD
    } // SHIELD
    if let Some(caller) = positive { // SHIELD
        let frames = trace_stack_positions(scope); // SHIELD
        tracing::info!(target: "cotrace::js", ev = "timer.positive.scheduled", %caller, timer_id, op = id, delay_ms = ms, %frames); // SHIELD
    } // SHIELD
    let p = promise_for(scope, id);
    rv.set(p);
}

fn op_io_context_id(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    let driver = args.get(0).boolean_value(scope);
    let id = if driver {
        operation_continuation_id(scope).filter(|id| {
            actor_runtime_state(scope)
                .io_context(*id)
                .is_some_and(|context| context.accepts_handed_ops())
        })
    } else {
        current_reaction_io_context(scope).and_then(|context| context.continuation_id())
    };
    let id = id.map(|id| id.to_string()).unwrap_or_default();
    v8_strings::answer(scope, rv, &id); // SHIELD
}

fn return_gate_acquisition(
    scope: &mut v8::PinScope,
    mut rv: v8::ReturnValue<v8::Value>,
    event: cellobjects_engine_logic::gate::EventId, // SHIELD
    owner: Option<u64>,
    inside: bool, // SHIELD
    promise: v8::Local<v8::Value>,
) {
    let event = v8::String::new(scope, &event.to_string()).unwrap();
    let owner =
        v8::String::new(scope, &owner.map(|id| id.to_string()).unwrap_or_default()).unwrap();
    let inside = v8::Boolean::new(scope, inside); // SHIELD
    let values = [event.into(), owner.into(), promise, inside.into()]; // SHIELD
    rv.set(v8::Array::new_with_elements(scope, &values).into());
}

fn op_gate_acquire(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    let event = NEXT_GATE_EVENT.fetch_add(1, Ordering::Relaxed);
    let Some(cell) = loader::named_object(scope, args.get(0)) else { // SHIELD
        let promise = rejected_promise(scope, ENDED_INSTANCE_BLOCK); // SHIELD
        return_gate_acquisition(scope, rv, event, None, false, promise); // SHIELD
        return; // SHIELD
    }; // SHIELD
    let asked = Asked { // SHIELD
        kind: if args.get(1).is_true() { // SHIELD
            cellobjects_engine_logic::gate::Kind::Transaction // SHIELD
        } else { // SHIELD
            cellobjects_engine_logic::gate::Kind::Block // SHIELD
        }, // SHIELD
        by: sections::by(&cell, entered_section(scope, args.get(2))), // SHIELD
        instance: args.get(3).integer_value(scope).unwrap_or(0).max(0) as u64, // SHIELD
    }; // SHIELD
    let open = turn_watch::open_instance(&actor_runtime_state(scope), &cell); // SHIELD
    if open.is_none_or(|open| open.id() != asked.instance) { // SHIELD
        let promise = rejected_promise(scope, ENDED_INSTANCE_BLOCK); // SHIELD
        return_gate_acquisition(scope, rv, event, None, false, promise); // SHIELD
        return; // SHIELD
    } // SHIELD
    let inside = asked.kind == cellobjects_engine_logic::gate::Kind::Transaction // SHIELD
        && sections::nests(&cell, asked.by); // SHIELD
    let contexts = current_reaction_io_context(scope).zip(
        operation_continuation_id(scope).and_then(|id| actor_runtime_state(scope).io_context(id)),
    );
    let Some((context, owner_context)) = contexts else {
        let promise = rejected_promise(scope, RETIRED_INPUT_GATE);
        return_gate_acquisition(scope, rv, event, None, false, promise); // SHIELD
        return;
    };
    let owner = owner_context.continuation_id();
    struct Queued {
        cell: String,
        event: cellobjects_engine_logic::gate::EventId, // SHIELD
        owner: Option<u64>,
    }
    impl Queued {
        fn new(
            cell: String,
            event: cellobjects_engine_logic::gate::EventId, // SHIELD
            owner: Option<u64>,
        ) -> Self {
            if let Some(owner) = owner {
                *cell_gates()
                    .lock()
                    .unwrap()
                    .entry(cell.clone())
                    .or_default()
                    .queued
                    .entry(owner)
                    .or_default() += 1;
                GATE_ENGAGEMENTS.fetch_add(1, Ordering::Relaxed);
            }
            Self { cell, event, owner } // SHIELD
        }
    }
    impl Drop for Queued {
        fn drop(&mut self) {
            let mut gates = cell_gates().lock().unwrap();
            let mut withdrawn = false; // SHIELD
            let remove = if let Some(gate) = gates.get_mut(&self.cell) {
                withdrawn = gate.gate.withdraw(self.event); // SHIELD
                if let Some(owner) = self.owner { // SHIELD
                    if let Some(count) = gate.queued.get_mut(&owner) {
                        *count -= 1;
                        if *count == 0 {
                            gate.queued.remove(&owner);
                        }
                    }
                }
                gate.is_unused()
            } else {
                false
            };
            if remove {
                gates.remove(&self.cell);
            }
            drop(gates);
            if self.owner.is_some() { // SHIELD
                GATE_ENGAGEMENTS.fetch_sub(1, Ordering::Relaxed);
            }
            if withdrawn { // SHIELD
                wake_gate_waiters(&self.cell, Ok(())); // SHIELD
            } // SHIELD
        }
    }
    let mut origin = if Arc::ptr_eq(&context, &owner_context) {
        None
    } else {
        let Some(claim) = context.claim_cross_entry_gate() else {
            let promise = rejected_promise(scope, RETIRED_INPUT_GATE);
            return_gate_acquisition(scope, rv, event, None, false, promise); // SHIELD
            return;
        };
        Some(claim)
    };
    let id = match acquire_cell_gate(&owner_context, &cell, event, asked, owner, &mut origin) { // SHIELD
        CellGateAcquisition::Acquired => {
            wake_gate_waiters(&cell, Ok(())); // SHIELD
            asyncrt::enqueue_io_context(async move { Ok(String::new()) })
        }
        CellGateAcquisition::Waiting {
            mut gate,
            mut retirement,
        } => {
            let queued = Queued::new(cell.clone(), event, owner); // SHIELD
            let context = Arc::downgrade(&owner_context);
            let cell = cell.clone(); // SHIELD
            asyncrt::enqueue_io_context(async move {
                let _queued = queued;
                loop {
                    let outcome = crate::asyncrt::select_biased! {
                        "a settled gate failure remains visible when its event retires at the same instant";
                        outcome = &mut gate => Some(outcome),
                        retired = retirement.wait_for(|retired| *retired) => {
                            let _ = retired;
                            None
                        }
                    };
                    let Some(outcome) = outcome else {
                        return Err(RETIRED_INPUT_GATE.to_string());
                    };
                    match outcome {
                        Ok(Ok(())) => {}
                        Ok(Err(failure)) => return Err(failure.why), // SHIELD
                        Err(_) => {
                            return Err("cell stopped while waiting for its input gate".to_string())
                        }
                    }
                    let Some(context) = context.upgrade() else {
                        return Err(RETIRED_INPUT_GATE.to_string());
                    };
                    match acquire_cell_gate(&context, &cell, event, asked, owner, &mut origin) { // SHIELD
                        CellGateAcquisition::Acquired => {
                            wake_gate_waiters(&cell, Ok(())); // SHIELD
                            return Ok(String::new());
                        }
                        CellGateAcquisition::Waiting {
                            gate: next_gate,
                            retirement: next_retirement,
                        } => {
                            gate = next_gate;
                            retirement = next_retirement;
                        }
                        CellGateAcquisition::Retired => return Err(RETIRED_INPUT_GATE.to_string()),
                    }
                }
            })
        }
        CellGateAcquisition::Retired => {
            let promise = rejected_promise(scope, RETIRED_INPUT_GATE);
            return_gate_acquisition(scope, rv, event, None, false, promise); // SHIELD
            return;
        }
    };
    let promise = promise_for(scope, id);
    sections::assign_start(id, &cell, event); // SHIELD
    return_gate_acquisition(scope, rv, event, owner, inside, promise); // SHIELD
}

fn op_gate_wait(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cell = loader::named_object(scope, args.get(0)); // SHIELD
    let section = args.get(1).to_rust_string_lossy(scope).parse().ok(); // SHIELD
    let Some(ended) = cell.and_then(|cell| cell_gate_wait(&cell, section)) else { // SHIELD
        rv.set(v8::null(scope).into());
        return;
    };
    let id = asyncrt::enqueue(async move {
        match ended.await { // SHIELD
            Ok(Ok(())) => Ok(String::new()),
            Ok(Err(failure)) => Err(failure.why), // SHIELD
            Err(_) => Err("cell stopped while waiting for its input gate".to_string()), // SHIELD
        }
    });
    rv.set(promise_for(scope, id));
}

fn op_gate_waits_for_others( // SHIELD
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cell = loader::named_object(scope, args.get(0)); // SHIELD
    let section = args.get(1).number_value(scope).unwrap_or_default() as u64; // SHIELD
    rv.set_bool(cell.is_some_and(|cell| sections::waits_for_others(&cell, section))); // SHIELD
} // SHIELD

fn op_gate_outermost( // SHIELD
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cell = loader::named_object(scope, args.get(0)); // SHIELD
    let section = args // SHIELD
        .get(1)
        .to_rust_string_lossy(scope)
        .parse()
        .unwrap_or_default();
    let gates = cell_gates().lock().unwrap();
    let gate = cell.and_then(|cell| gates.get(&cell)); // SHIELD
    rv.set_bool(gate.is_none_or(|gate| gate.gate.is_outermost(section))); // SHIELD
}

fn op_gate_release(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let event = args.get(1).number_value(scope).unwrap_or_default()
        as cellobjects_engine_logic::gate::EventId; // SHIELD
    let owner = args.get(2).to_rust_string_lossy(scope).parse::<u64>().ok();
    let failure = args.get(3);
    let outcome = if failure.is_null_or_undefined() {
        Ok(())
    } else {
        let open = turn_watch::open_instance(&actor_runtime_state(scope), &cell); // SHIELD
        Err(GateFailure { // SHIELD
            why: failure.to_rust_string_lossy(scope), // SHIELD
            stopping: open.is_some_and(|open| open.is_stopping()), // SHIELD
            isolate_full: false, // SHIELD
        }) // SHIELD
    };
    let Some(owner) = owner else {
        return;
    };
    let active = current_context();
    let context = if active.continuation_id() == Some(owner) {
        Some(active)
    } else {
        actor_runtime_state(scope).io_context(owner)
    };
    let Some(context) = context.filter(|context| context.holds_input_gate(&cell, event)) else { // SHIELD
        return; // SHIELD
    }; // SHIELD
    let alone = outcome.is_ok() && args.length() > 4 && args.get(4).is_true(); // SHIELD
    if alone { // SHIELD
        let inside = cell_gates() // SHIELD
            .lock()
            .unwrap()
            .get_mut(&cell) // SHIELD
            .map_or_else(Vec::new, |gate| gate.gate.close(event)); // SHIELD
        if !inside.is_empty() { // SHIELD
            let ids: Vec<v8::Local<v8::Value>> = inside // SHIELD
                .iter()
                .map(|id| v8::Number::new(scope, *id as f64).into()) // SHIELD
                .collect();
            rv.set(v8::Array::new_with_elements(scope, &ids).into()); // SHIELD
            return; // SHIELD
        } // SHIELD
    } // SHIELD
    if !context.release_input_gate(&cell, event) {
        if alone {
            if let Some(gate) = cell_gates().lock().unwrap().get_mut(&cell) { // SHIELD
                gate.gate.reopen(event); // SHIELD
            } // SHIELD
        } // SHIELD
        return;
    }
    release_cell_gate(&cell, event, outcome);
}

fn op_gate_stands( // SHIELD
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cell = loader::named_object(scope, args.get(0)); // SHIELD
    let entered = entered_section(scope, args.get(1)); // SHIELD
    rv.set_bool(cell.is_some_and(|cell| sections::stands(&cell, entered))); // SHIELD
} // SHIELD

fn op_gate_section( // SHIELD
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cell = loader::named_object(scope, args.get(0)); // SHIELD
    let entered = entered_section(scope, args.get(1)); // SHIELD
    match cell.and_then(|cell| sections::standing(&cell, entered)) { // SHIELD
        Some(section) => rv.set(v8::Number::new(scope, section as f64).into()), // SHIELD
        None => rv.set(v8::null(scope).into()),
    }
}

fn entered_section( // SHIELD
    scope: &mut v8::PinScope,
    value: v8::Local<v8::Value>,
) -> Option<cellobjects_engine_logic::gate::EventId> { // SHIELD
    if value.is_null_or_undefined() {
        return None;
    }
    value.to_rust_string_lossy(scope).parse().ok() // SHIELD
} // SHIELD

fn op_hangup_held( // SHIELD
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let cell = loader::named_object(scope, args.get(0)); // SHIELD
    let id = args.get(1).to_rust_string_lossy(scope); // SHIELD
    let Some(request_id) = crate::engine_api::parse_request_id(&id) else { // SHIELD
        return;
    };
    if !hangup_pending(request_id) // SHIELD
        || cell.is_some_and(|cell| sections::transaction_open(&cell)) // SHIELD
        || !loader::works_for(scope, request_id) // SHIELD
    { // SHIELD
        return; // SHIELD
    } // SHIELD
    let _ = take_disconnect_signal(Some(request_id)); // SHIELD
    sections::outside(|| { // SHIELD
        let _ = abort_incoming_request(scope, request_id); // SHIELD
    }); // SHIELD
}

fn op_timer_alloc(
    scope: &mut v8::PinScope,
    _args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let id = v8::Number::new(scope, NEXT_TIMER_ID.fetch_add(1, Ordering::Relaxed) as f64);
    rv.set(id.into());
}

fn op_timer_cancel(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let timer = isolate_handle(scope, args.get(0)); // SHIELD
    if let Some(cancel) = timer_cancels().lock().unwrap().remove(&timer) { // SHIELD
        let _ = cancel.send(());
    }
}

fn throw_durable_object_id_error(scope: &mut v8::PinScope, message: &str) {
    let message = v8_strings::words(scope, message); // SHIELD
    let exception = v8::Exception::type_error(scope, message);
    scope.throw_exception(exception);
}

fn register_actor_name(
    scope: &mut v8::PinScope,
    actor_scope: &str,
    name: Option<&str>,
) -> Result<()> {
    let Some(name) = name else {
        return Ok(());
    };
    let cell = cell_state(scope)?;
    let names_key = v8::String::new(scope, "idNames").unwrap();
    let names = cell
        .get(scope, names_key.into())
        .and_then(|value| value.to_object(scope))
        .ok_or_else(|| anyhow!("missing Durable Object name registry"))?;
    let actor_scope_key = v8::String::new(scope, actor_scope).unwrap();
    if let Some(existing) = names.get(scope, actor_scope_key.into()) {
        if !existing.is_undefined() {
            if existing.to_rust_string_lossy(scope) == name {
                return Ok(());
            }
            anyhow::bail!("actor name conflicts with active identity for {actor_scope}");
        }
    }

    let (class_name, id) = actor_scope
        .split_once(':')
        .ok_or_else(|| anyhow!("named Durable Object scope has no class separator"))?;
    let namespace_keys_key = v8::String::new(scope, "namespaceKeys").unwrap();
    let namespace_keys = cell
        .get(scope, namespace_keys_key.into())
        .and_then(|value| value.to_object(scope))
        .ok_or_else(|| anyhow!("missing Durable Object namespace registry"))?;
    let class_name_key = v8::String::new(scope, class_name).unwrap();
    let namespace_key = namespace_keys
        .get(scope, class_name_key.into())
        .filter(|value| value.is_string())
        .ok_or_else(|| anyhow!("missing namespace key for Durable Object class {class_name}"))?
        .to_rust_string_lossy(scope);
    let expected = durable_object_id_hex(&durable_object_id_for_name(&namespace_key, name));
    if id != expected {
        anyhow::bail!("actor name does not match Durable Object ID for {actor_scope}");
    }
    storage::set_actor_name(actor_scope, name)?;

    let name_value = v8::String::new(scope, name).unwrap();
    if !names
        .set(scope, actor_scope_key.into(), name_value.into())
        .unwrap_or(false)
    {
        anyhow::bail!("could not register Durable Object name");
    }
    Ok(())
}

fn op_do_id(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    use hmac::Mac;

    let namespace_key = args.get(0).to_rust_string_lossy(scope);
    let operation = args.get(1).to_rust_string_lossy(scope);
    let input = args.get(2).to_rust_string_lossy(scope);
    let key = durable_object_id_key(&namespace_key);
    let mut id = [0_u8; 32];

    match operation.as_str() {
        "name" => {
            id = durable_object_id_for_name(&namespace_key, &input);
            rv.set(
                v8::String::new(scope, &durable_object_id_hex(&id))
                    .unwrap()
                    .into(),
            );
            return;
        }
        "unique" => {
            if getrandom::fill(&mut id[..16]).is_err() {
                throw_durable_object_id_error(scope, "secure random generation failed");
                return;
            }
        }
        "validate" => {
            let Some(decoded) = decode_durable_object_id(&input) else {
                throw_durable_object_id_error(
                    scope,
                    "Invalid Durable Object ID: must be 64 hex digits",
                );
                return;
            };
            if durable_object_id_hmac(&key, &decoded[..16])
                .verify_truncated_left(&decoded[16..])
                .is_err()
            {
                throw_durable_object_id_error(
                    scope,
                    "Durable Object ID is not valid for this namespace",
                );
                return;
            }
            rv.set(
                v8::String::new(scope, &input.to_ascii_lowercase())
                    .unwrap()
                    .into(),
            );
            return;
        }
        _ => {
            throw_durable_object_id_error(scope, "unknown Durable Object ID operation");
            return;
        }
    }

    let digest = durable_object_id_hmac(&key, &id[..16])
        .finalize()
        .into_bytes();
    id[16..].copy_from_slice(&digest[..16]);
    rv.set(
        v8::String::new(scope, &durable_object_id_hex(&id))
            .unwrap()
            .into(),
    );
}

fn view_bytes(value: v8::Local<v8::Value>) -> Option<Vec<u8>> {
    let view = v8::Local::<v8::ArrayBufferView>::try_from(value).ok()?;
    let mut bytes = vec![0_u8; view.byte_length()];
    view.copy_contents(&mut bytes);
    Some(bytes)
}

fn webcrypto_return_bytes(
    scope: &mut v8::PinScope,
    mut rv: v8::ReturnValue<v8::Value>,
    bytes: &[u8],
) {
    rv.set(bytes_value(scope, bytes.to_vec())); // SHIELD
}

mod container;
mod crypto;
mod html_rewriter;
mod loader;
mod tcp;
mod workflows; // SHIELD
mod zlib;

fn op_actor_abort(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let Some(context) = current_reaction_io_context(scope) else {
        return;
    };
    let cell = args.get(0).to_rust_string_lossy(scope);
    let reason = args.get(1).to_rust_string_lossy(scope);
    let state = actor_runtime_state(scope);
    *state.termination.lock().expect("termination lock poisoned") = Some(ExecutionTermination {
        error: format!("__CELLOBJECTS_ACTOR_ABORT__:{reason}"),
        actor_scope: Some(cell),
        context_id: context.continuation_id(),
    });
    scope.terminate_execution();
}

fn op_instance_open( // SHIELD
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let state = actor_runtime_state(scope);
    let limits = state.resource_limits; // SHIELD
    let instance = turn_watch::instance(&state, &cell, || cell_cpu_limit_ms(&cell, limits)); // SHIELD
    rv.set(v8::Number::new(scope, instance.id() as f64).into()); // SHIELD
}

fn op_instance_reset( // SHIELD
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let id = args.get(1).integer_value(scope).unwrap_or(0).max(0) as u64;
    let reason = args.get(2).to_rust_string_lossy(scope);
    let mark = args.get(3).to_rust_string_lossy(scope); // SHIELD
    let state = actor_runtime_state(scope);
    let own = !args.get(4).is_true() && !turn_watch::is_ending(&state, &event_context(scope)); // SHIELD
    tracing::info!(target: "cotrace::cell", ev = "cell.reset", cell, instance = id, reason, own); // SHIELD
    let Some(instance) = turn_watch::open_instance(&state, &cell).filter(|open| open.id() == id) // SHIELD
    else { // SHIELD
        rv.set_bool(false); // SHIELD
        return; // SHIELD
    }; // SHIELD
    let cut = turn_watch::Cut::Reset { // SHIELD
        reason: reason.into(), // SHIELD
        mark: mark.into(), // SHIELD
        own, // SHIELD
    }; // SHIELD
    end_instance(scope, &state, &instance, &cut); // SHIELD
    rv.set_bool(true); // SHIELD
} // SHIELD

fn op_invocation_begin( // SHIELD
    scope: &mut v8::PinScope,
    _args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    turn_watch::restart(&actor_runtime_state(scope)); // SHIELD
} // SHIELD

fn op_invocation_failed( // SHIELD
    scope: &mut v8::PinScope,
    _args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    event_context(scope).breaks_off(); // SHIELD
}

fn op_process_exit(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let code = args.get(0).integer_value(scope).unwrap_or(0);
    let Some(context) = reaction_or_current_context(scope) else { // SHIELD
        tracing::warn!(
            code,
            "process.exit called without an active request; ignoring"
        );
        return;
    };
    if context.depth() == 0 {
        tracing::warn!(
            code,
            "process.exit called without an active request; ignoring"
        );
        return;
    }
    let state = actor_runtime_state(scope);
    if turn_watch::is_ending(&state, &context) { // SHIELD
        return;
    }
    let actor_scope = args.get(1).to_rust_string_lossy(scope);
    let actor_scope = (!actor_scope.is_empty()).then_some(actor_scope);
    let mark = actor_scope.as_ref().map_or("", |_| "__CELLOBJECTS_PROCESS_EXIT__:"); // SHIELD
    *state.termination.lock().expect("termination lock poisoned") = Some(ExecutionTermination {
        error: format!("{mark}The Node.js process.exit({code}) API was called."), // SHIELD
        actor_scope,
        context_id: context.continuation_id(),
    });
    scope.terminate_execution();
}

fn op_log(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let mut msg: Vec<String> = (0..args.length())
        .map(|i| args.get(i).to_rust_string_lossy(scope))
        .collect();
    let level = if msg.len() >= 2
        && matches!(
            msg.first().map(String::as_str),
            Some("debug" | "error" | "info" | "log" | "warn")
        ) {
        msg.remove(0)
    } else {
        "log".to_string()
    };
    let body = msg.join(" ");
    if let Some(context) = reaction_or_current_context(scope) {
        context.record_tail_log(&level, &body);
    }
    if let Some(caller) = traced_native_caller(scope) { // SHIELD
        tracing::info!(target: "cotrace::js", ev = "console.emitted", // SHIELD
            ?caller, text_bytes = body.len(), cpu_ns = platform_thread_cpu_nanos(), // SHIELD
            turn_sql_us = crate::storage::traced_turn_sql_us()); // SHIELD
    } // SHIELD
    if let Some(sink) = CONSOLE_SINK.get() { // SHIELD
        let state = actor_runtime_state(scope);
        let (script, loaded_worker) = state.whose_code(); // SHIELD
        sink(ConsoleLine { level: &level, text: &body, script, loaded_worker }); // SHIELD
        return; // SHIELD
    }
    let displayed = match level.as_str() {
        "error" => format!("ERROR {body}"),
        "warn" => format!("WARN {body}"),
        _ => body,
    };
    tracing::info!(target: "cell_console", "{}", displayed);
}

pub struct ConsoleLine<'a> { // SHIELD
    pub level: &'a str, // SHIELD
    pub text: &'a str, // SHIELD
    pub script: &'a str, // SHIELD
    pub loaded_worker: &'a str, // SHIELD
} // SHIELD

pub type ConsoleSink = Box<dyn Fn(ConsoleLine) + Send + Sync>; // SHIELD

static CONSOLE_SINK: OnceLock<ConsoleSink> = OnceLock::new(); // SHIELD

#[doc(hidden)]
pub fn set_console_sink(sink: ConsoleSink) { // SHIELD
    let _ = CONSOLE_SINK.set(sink); // SHIELD
}
fn op_isolate_condemn(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let mut reason = args.get(0).to_rust_string_lossy(scope);
    if let Some((cut, _)) = reason.char_indices().nth(MAX_CONDEMN_REASON_CHARS) {
        reason.truncate(cut);
    }
    let condemned = crate::pool::current_slot().is_some_and(|slot| slot.condemn(&reason));
    rv.set(v8::Boolean::new(scope, condemned).into());
}

const MAX_CONDEMN_REASON_CHARS: usize = 256;

fn op_json_piece( // SHIELD
    scope: &mut v8::PinScope,
    _args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let piece = json_cut::piece(scope); // SHIELD
    rv.set(v8::Number::new(scope, piece as f64).into()); // SHIELD
} // SHIELD

fn op_json_cut( // SHIELD
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let Ok(text) = v8::Local::<v8::String>::try_from(args.get(0)) else { // SHIELD
        return;
    };
    let from = args.get(1).integer_value(scope).unwrap_or(0) as usize; // SHIELD
    let most = json_cut::piece(scope); // SHIELD
    if let Some(parts) = json_cut::cut_for_json_js(scope, text, from, most) { // SHIELD
        rv.set(parts.into()); // SHIELD
    } // SHIELD
} // SHIELD

fn op_json_plain_names( // SHIELD
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    if let Ok(text) = v8::Local::<v8::String>::try_from(args.get(0)) { // SHIELD
        if let Some(plain) = json_cut::plain_names_for_json_js(scope, text) { // SHIELD
            rv.set(plain.into()); // SHIELD
        } // SHIELD
    }
}

pub(crate) mod r2_ops;
mod storage_ops;
use storage_ops::{actor_runtime_state, throw_storage_error};

fn op_url_parse(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let input = args.get(0).to_rust_string_lossy(scope);
    let base = args.get(1);
    let parsed = if base.is_undefined() {
        url::Url::parse(&input)
    } else {
        url::Url::options()
            .base_url(
                url::Url::parse(&base.to_rust_string_lossy(scope))
                    .ok()
                    .as_ref(),
            )
            .parse(&input)
    };
    let u = match parsed {
        Ok(u) => u,
        Err(e) => {
            let msg = v8::String::new(scope, &format!("Invalid URL: {e}")).unwrap();
            let exc = v8::Exception::type_error(scope, msg);
            scope.throw_exception(exc);
            return;
        }
    };
    let o = v8::Object::new(scope);
    let port = u.port().map(|p| p.to_string()).unwrap_or_default();
    let fields: [(&'static v8::OneByteConst, &str); 9] = [
        (&v8_strings::URL_PROTOCOL, u.scheme()),
        (&v8_strings::URL_USERNAME, u.username()),
        (&v8_strings::URL_PASSWORD, u.password().unwrap_or("")),
        (&v8_strings::URL_HOST, u.host_str().unwrap_or("")),
        (&v8_strings::URL_PORT, &port),
        (&v8_strings::URL_PATHNAME, u.path()),
        (&v8_strings::URL_SEARCH, u.query().unwrap_or("")),
        (&v8_strings::URL_HASH, u.fragment().unwrap_or("")),
        (&v8_strings::URL_HREF, u.as_str()),
    ];
    for (k, v) in fields {
        let key = static_key(scope, k);
        let Some(val) = v8_strings::text(scope, v) else { // SHIELD
            return; // SHIELD
        }; // SHIELD
        match o.set(scope, key.into(), val.into()) {
            Some(true) => {}
            None => return,
            Some(false) => {
                let name = key.to_rust_string_lossy(scope);
                let msg = v8::String::new(
                    scope,
                    &format!("Invalid URL: the {name} property of the URL record was refused"),
                )
                .unwrap();
                let exc = v8::Exception::type_error(scope, msg);
                scope.throw_exception(exc);
                return;
            }
        }
    }
    rv.set(o.into());
}

fn urlpattern_input(scope: &mut v8::PinScope, json: &str) -> Option<urlpattern::quirks::StringOrInit> { // SHIELD
    match from_js::text(json) { // SHIELD
        Ok(input) => Some(input), // SHIELD
        Err(error) => {
            let words = v8_strings::words(scope, &format!("Invalid URLPattern input: {error}")); // SHIELD
            let exception = v8::Exception::type_error(scope, words); // SHIELD
            scope.throw_exception(exception);
            None
        }
    }
}

fn op_urlpattern_parse(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    use urlpattern::quirks;
    let input = args.get(0).to_rust_string_lossy(scope);
    let Some(input) = urlpattern_input(scope, &input) else { // SHIELD
        return; // SHIELD
    }; // SHIELD
    let base = args.get(1);
    let base = (!base.is_undefined()).then(|| base.to_rust_string_lossy(scope));
    let options = urlpattern::UrlPatternOptions {
        ignore_case: args.get(2).boolean_value(scope),
    };
    let pattern = quirks::process_construct_pattern_input(input, base.as_deref())
        .and_then(|init| quirks::parse_pattern(init, options));
    let p = match pattern {
        Ok(p) => p,
        Err(e) => {
            let msg = v8_strings::words(scope, &e.to_string()); // SHIELD
            let exc = v8::Exception::type_error(scope, msg);
            scope.throw_exception(exc);
            return;
        }
    };
    let component = |c: &quirks::UrlPatternComponent| {
        serde_json::json!({
            "patternString": c.pattern_string,
            "regexpString": c.regexp_string,
            "groupNameList": c.group_name_list,
        })
    };
    let out = serde_json::json!({
        "protocol": component(&p.protocol),
        "username": component(&p.username),
        "password": component(&p.password),
        "hostname": component(&p.hostname),
        "port": component(&p.port),
        "pathname": component(&p.pathname),
        "search": component(&p.search),
        "hash": component(&p.hash),
        "hasRegexpGroups": p.has_regexp_groups,
    });
    v8_strings::answer(scope, rv, &out.to_string()); // SHIELD
}

fn op_urlpattern_match_input(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    use urlpattern::quirks;
    let input = args.get(0).to_rust_string_lossy(scope);
    let Some(input) = urlpattern_input(scope, &input) else { // SHIELD
        return; // SHIELD
    }; // SHIELD
    let base = args.get(1);
    let base = (!base.is_undefined()).then(|| base.to_rust_string_lossy(scope));
    let null = v8::null(scope).into();
    let m = match quirks::process_match_input(input, base.as_deref()) {
        Ok(Some((input_, _inputs))) => match quirks::parse_match_input(input_) {
            Some(m) => m,
            None => return rv.set(null),
        },
        Ok(None) => return rv.set(null),
        Err(e) => {
            let msg = v8_strings::words(scope, &e.to_string()); // SHIELD
            let exc = v8::Exception::type_error(scope, msg);
            scope.throw_exception(exc);
            return;
        }
    };
    let out = serde_json::json!([
        m.protocol, m.username, m.password, m.hostname, m.port, m.pathname, m.search, m.hash,
    ]);
    v8_strings::answer(scope, rv, &out.to_string()); // SHIELD
}

fn op_atob(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    use base64::engine::{GeneralPurpose, GeneralPurposeConfig};
    use base64::Engine;
    let input = args.get(0).to_rust_string_lossy(scope);
    let cleaned: Vec<u8> = input
        .bytes()
        .filter(|b| !matches!(b, b'\t' | b'\n' | b'\x0c' | b'\r' | b' '))
        .collect();
    let mut data = cleaned.as_slice();
    if data.len().is_multiple_of(4) {
        data = data
            .strip_suffix(b"==")
            .or_else(|| data.strip_suffix(b"="))
            .unwrap_or(data);
    }
    const FORGIVING: GeneralPurpose = GeneralPurpose::new(
        &base64::alphabet::STANDARD,
        GeneralPurposeConfig::new()
            .with_decode_padding_mode(base64::engine::DecodePaddingMode::RequireNone)
            .with_decode_allow_trailing_bits(true),
    );
    match FORGIVING.decode(data) {
        Ok(bytes) => {
            if args.get(1).boolean_value(scope) {
                rv.set(bytes_value(scope, bytes));
                return;
            }
            let s: String = bytes.iter().map(|&b| b as char).collect();
            v8_strings::answer(scope, rv, &s); // SHIELD
        }
        Err(_) => {
            let msg = v8::String::new(scope, "Invalid base64").unwrap();
            let exc = v8::Exception::error(scope, msg);
            scope.throw_exception(exc);
        }
    }
}

#[derive(Default)]
struct IoEventFrame {
    wait_until: Vec<v8::Global<v8::Promise>>,
}

#[derive(Default)]
struct IoEventState {
    frames: Vec<IoEventFrame>,
    late_wait_until: Vec<v8::Global<v8::Promise>>,
    wait_until_active: bool,
}

struct RequestVfs {
    nodes: HashMap<String, VfsNode>,
}

enum VfsNode {
    Directory { writable: bool },
}

struct BundleTree {
    nodes: HashMap<String, BundleNode>,
}

enum BundleNode {
    Directory,
    File(bytes::Bytes),
}

struct BundleFs {
    config: Arc<WorkerConfig>,
    tree: OnceLock<Arc<BundleTree>>,
}

impl BundleFs {
    fn tree(&self) -> Arc<BundleTree> {
        self.tree
            .get_or_init(|| Arc::new(BundleTree::project(&self.config)))
            .clone()
    }
}

impl BundleTree {
    fn project(config: &WorkerConfig) -> Self {
        let mut nodes = HashMap::new();
        nodes.insert("/bundle".to_string(), BundleNode::Directory);
        let entry = std::iter::once((
            ENTRY_MODULE_NAME,
            bytes::Bytes::copy_from_slice(config.src.as_bytes()),
        ));
        let modules = config.modules.iter().map(|(name, source)| (name.as_str(), source.content())); // SHIELD
        for (name, bytes) in entry.chain(modules) {
            let segments: Vec<&str> = name.split('/').filter(|part| !part.is_empty()).collect();
            let Some((file, directories)) = segments.split_last() else {
                continue;
            };
            let mut path = String::from("/bundle");
            for directory in directories {
                path.push('/');
                path.push_str(directory);
                nodes.entry(path.clone()).or_insert(BundleNode::Directory);
            }
            path.push('/');
            path.push_str(file);
            nodes.insert(path, BundleNode::File(bytes));
        }
        Self { nodes }
    }
}

enum VfsMkdirResult {
    Created(Option<String>),
    Error(&'static str),
}

impl Default for RequestVfs {
    fn default() -> Self {
        Self {
            nodes: [
                ("/", false),
                ("/bundle", false),
                ("/dev", false),
                ("/tmp", true),
            ]
            .into_iter()
            .map(|(path, writable)| (path.to_string(), VfsNode::Directory { writable }))
            .collect(),
        }
    }
}

struct InputGateClaims {
    retired: bool,
    held: HashMap<cellobjects_engine_logic::gate::EventId, String>, // SHIELD
    retirement: tokio::sync::watch::Sender<bool>,
}

impl Default for InputGateClaims {
    fn default() -> Self {
        let (retirement, _) = tokio::sync::watch::channel(false);
        Self {
            retired: false,
            held: HashMap::new(),
            retirement,
        }
    }
}

impl RequestVfs {
    fn stat(&self, path: &str) -> Option<bool> {
        self.nodes.get(path).map(|node| match node {
            VfsNode::Directory { writable } => *writable,
        })
    }

    fn mkdir(&mut self, path: &str, recursive: bool) -> VfsMkdirResult {
        if path != "/tmp" && !path.starts_with("/tmp/") {
            return VfsMkdirResult::Error("EPERM");
        }
        if self.stat(path).is_some() {
            return VfsMkdirResult::Created(None);
        }
        if recursive {
            let mut current = "/tmp".to_string();
            let mut first_created = None;
            for segment in path.trim_start_matches("/tmp/").split('/') {
                current.push('/');
                current.push_str(segment);
                if self
                    .nodes
                    .insert(current.clone(), VfsNode::Directory { writable: true })
                    .is_none()
                    && first_created.is_none()
                {
                    first_created = Some(current.clone());
                }
            }
            return VfsMkdirResult::Created(first_created);
        }
        let parent =
            path.rsplit_once('/').map_or(
                "/",
                |(parent, _)| {
                    if parent.is_empty() {
                        "/"
                    } else {
                        parent
                    }
                },
            );
        if self.stat(parent).is_none() {
            return VfsMkdirResult::Error("ENOENT");
        }
        self.nodes
            .insert(path.to_string(), VfsNode::Directory { writable: true });
        VfsMkdirResult::Created(None)
    }
}

pub struct IoContext {
    id: u64,
    holder: Holder, // SHIELD
    continuation: Option<(u64, Weak<ActorRuntimeState>)>,
    host_request: OnceLock<RequestId>, // SHIELD
    called: OnceLock<Called>, // SHIELD
    calls_made: Arc<Mutex<CallsMade>>, // SHIELD
    events: Mutex<IoEventState>,
    vfs: OnceLock<Mutex<RequestVfs>>,
    sockets: Mutex<Vec<u64>>,
    rewriters: Mutex<Vec<Handle>>, // SHIELD
    produced: Mutex<Vec<BodyRef>>, // SHIELD
    input_gates: Mutex<InputGateClaims>,
    reset: Mutex<Option<String>>, // SHIELD
    cross_entry_gates: CrossEntryGateClaims,
    body_streams: Mutex<HashMap<BodyRef, HttpStreamClaim>>, // SHIELD
    answers: Arc<RequestAnswers>, // SHIELD
    read_lately: Mutex<ReadLately>, // SHIELD
    ws_capture: Mutex<Vec<websocket::WsCapture>>,
    egress: Mutex<Vec<EgressFrame>>,
    handed: Mutex<Mailbox>, // SHIELD
    handed_len: AtomicUsize,
    handed_wake: Arc<tokio::sync::Notify>, // SHIELD
    calls_facets: AtomicBool, // SHIELD
    pending_events: Mutex<HashSet<u64>>,
    subrequest_limit: Option<u32>,
    subrequests: AtomicUsize,
    broke_off: AtomicBool, // SHIELD
    answered_elsewhere: AtomicBool, // SHIELD
    allowance: Arc<turn_watch::Allowance>, // SHIELD
    instance: Option<Arc<Instance>>, // SHIELD
    tail_reporting: bool,
    tail_logs: Mutex<TailLogCapture>,
}

type HandedOp = (u64, asyncrt::OpFuture, asyncrt::OpLifetime);

#[derive(Default)]
struct Mailbox { // SHIELD
    closed: bool,
    ops: Vec<HandedOp>, // SHIELD
} // SHIELD

impl IoContext {
    fn record_tail_log(&self, level: &str, body: &str) {
        if !self.tail_reporting {
            return;
        }
        let mut capture = self.tail_logs.lock().unwrap();
        if capture.full {
            return;
        }
        let separator = usize::from(!capture.records.is_empty());
        let minimum_bytes = capture
            .serialized_bytes
            .saturating_add(separator)
            .saturating_add(body.len())
            .saturating_add(2);
        if minimum_bytes > TAIL_LOG_LIMIT_BYTES {
            capture.full = true;
            return;
        }
        let record = TailLog {
            timestamp: crate::telemetry::now_unix_us() / 1_000,
            level: level.to_string(),
            message: vec![body.to_string()],
        };
        let record_bytes = serialized_json_bytes(&record);
        let next_bytes = capture
            .serialized_bytes
            .saturating_add(separator)
            .saturating_add(record_bytes);
        if next_bytes.saturating_add(2) > TAIL_LOG_LIMIT_BYTES {
            capture.full = true;
            return;
        }
        capture.serialized_bytes = next_bytes;
        capture.records.push(record);
    }

    fn take_tail_logs(&self) -> Vec<TailLog> {
        std::mem::take(&mut *self.tail_logs.lock().unwrap()).records
    }

    fn continuation_id(&self) -> Option<u64> {
        self.continuation.as_ref().map(|(id, _)| *id)
    }

    fn charge_subrequest(&self) -> Result<(), String> {
        let Some(limit) = self.subrequest_limit else {
            return Ok(());
        };
        let used = self.subrequests.fetch_add(1, Ordering::Relaxed) + 1;
        if used > limit as usize {
            return Err(format!("Worker exceeded subrequest limit of {limit}"));
        }
        Ok(())
    }

    fn subrequests_left(&self) -> Option<u32> { // SHIELD
        self.subrequest_limit.map(|limit| { // SHIELD
            let used = self.subrequests.load(Ordering::Relaxed); // SHIELD
            (limit as usize).saturating_sub(used) as u32 // SHIELD
        }) // SHIELD
    }

    #[allow(clippy::new_ret_no_self, clippy::new_without_default)]
    #[doc(hidden)]
    pub fn new() -> Arc<Self> {
        Self::with_resource_limits(IsolateId::default(), None) // SHIELD
    } // SHIELD

    pub fn host_request(&self) -> Option<RequestId> { // SHIELD
        self.host_request.get().copied() // SHIELD
    } // SHIELD

    fn set_host_request(&self, request: Option<RequestId>) { // SHIELD
        if let Some(request) = request {
            let _ = self.host_request.set(request); // SHIELD
        } // SHIELD
    } // SHIELD

    fn run_for_caller(&self, calling: Calling) { // SHIELD
        let Calling { request, sections, open } = calling; // SHIELD
        let open = open.iter().map(Arc::downgrade).collect(); // SHIELD
        let _ = self.called.set(Called { sections, open }); // SHIELD
        self.set_host_request(request); // SHIELD
    } // SHIELD

    fn with_resource_limits(isolate: IsolateId, limits: Option<ResourceLimits>) -> Arc<Self> { // SHIELD
        Self::with_options(isolate, limits, false) // SHIELD
    } // SHIELD

    fn with_options( // SHIELD
        isolate: IsolateId, // SHIELD
        limits: Option<ResourceLimits>, // SHIELD
        tail_reporting: bool,
    ) -> Arc<Self> {
        Arc::new(Self {
            id: allocate_io_context_id(), // SHIELD
            holder: Holder::isolate(isolate), // SHIELD
            continuation: None,
            host_request: OnceLock::new(), // SHIELD
            called: OnceLock::new(), // SHIELD
            calls_made: Arc::default(), // SHIELD
            events: Mutex::new(IoEventState::default()),
            vfs: OnceLock::new(),
            sockets: Mutex::new(Vec::new()),
            rewriters: Mutex::new(Vec::new()),
            produced: Mutex::new(Vec::new()), // SHIELD
            input_gates: Mutex::new(InputGateClaims::default()),
            reset: Mutex::new(None), // SHIELD
            cross_entry_gates: CrossEntryGateClaims::default(),
            body_streams: Mutex::new(HashMap::new()),
            answers: Arc::default(), // SHIELD
            read_lately: Mutex::default(), // SHIELD
            ws_capture: Mutex::new(Vec::new()),
            egress: Mutex::new(Vec::new()),
            handed: Mutex::default(), // SHIELD
            handed_len: AtomicUsize::new(0),
            handed_wake: Arc::default(), // SHIELD
            calls_facets: AtomicBool::new(false), // SHIELD
            pending_events: Mutex::new(HashSet::new()),
            subrequest_limit: limits.and_then(|limits| limits.sub_requests),
            subrequests: AtomicUsize::new(0),
            broke_off: AtomicBool::new(false), // SHIELD
            answered_elsewhere: AtomicBool::new(false), // SHIELD
            allowance: turn_watch::Allowance::new(limits.and_then(|limits| limits.cpu_ms), false), // SHIELD
            instance: None, // SHIELD
            tail_reporting,
            tail_logs: Mutex::new(TailLogCapture::default()),
        })
    }

    fn with_token(mut self: Arc<Self>, runtime_state: &Arc<ActorRuntimeState>) -> Arc<Self> { // SHIELD
        let id = self.id; // SHIELD
        Arc::get_mut(&mut self).expect("a new context").continuation = // SHIELD
            Some((id, Arc::downgrade(runtime_state)));
        runtime_state.io_contexts.lock().unwrap().insert(id, Arc::downgrade(&self)); // SHIELD
        self // SHIELD
    } // SHIELD

    fn tracked(runtime_state: &Arc<ActorRuntimeState>, instance: &Arc<Instance>) -> Arc<Self> { // SHIELD
        let id = allocate_io_context_id();
        let context = Arc::new(Self {
            id,
            holder: Holder::object(runtime_state.isolate, instance.id()), // SHIELD
            continuation: Some((id, Arc::downgrade(runtime_state))),
            host_request: OnceLock::new(), // SHIELD
            called: OnceLock::new(), // SHIELD
            calls_made: instance.calls_made.clone(), // SHIELD
            events: Mutex::new(IoEventState::default()),
            vfs: OnceLock::new(),
            sockets: Mutex::new(Vec::new()),
            rewriters: Mutex::new(Vec::new()),
            produced: Mutex::new(Vec::new()), // SHIELD
            input_gates: Mutex::new(InputGateClaims::default()),
            reset: Mutex::new(None), // SHIELD
            cross_entry_gates: CrossEntryGateClaims::default(),
            body_streams: Mutex::new(HashMap::new()),
            answers: Arc::default(), // SHIELD
            read_lately: Mutex::default(), // SHIELD
            ws_capture: Mutex::new(Vec::new()),
            egress: Mutex::new(Vec::new()),
            handed: Mutex::default(), // SHIELD
            handed_len: AtomicUsize::new(0),
            handed_wake: Arc::default(), // SHIELD
            calls_facets: AtomicBool::new(false), // SHIELD
            pending_events: Mutex::new(HashSet::new()),
            subrequest_limit: runtime_state
                .resource_limits
                .and_then(|limits| limits.sub_requests),
            subrequests: AtomicUsize::new(0),
            broke_off: AtomicBool::new(false), // SHIELD
            answered_elsewhere: AtomicBool::new(false), // SHIELD
            allowance: instance.allowance.clone(), // SHIELD
            instance: Some(instance.clone()), // SHIELD
            tail_reporting: false,
            tail_logs: Mutex::new(TailLogCapture::default()),
        });
        runtime_state
            .io_contexts
            .lock()
            .unwrap()
            .insert(id, Arc::downgrade(&context));
        context
    }

    fn hand_op(
        &self,
        id: u64,
        future: asyncrt::OpFuture,
        lifetime: asyncrt::OpLifetime,
    ) -> Result<(), asyncrt::OpFuture> { // SHIELD
        let mut handed = self.handed.lock().unwrap();
        if handed.closed { // SHIELD
            return Err(future); // SHIELD
        } // SHIELD
        handed.ops.push((id, future, lifetime)); // SHIELD
        self.handed_len.store(handed.ops.len(), Ordering::Release); // SHIELD
        drop(handed);
        self.handed_wake.notify_one();
        Ok(())
    }

    pub(crate) fn has_handed_ops(&self) -> bool {
        self.handed_len.load(Ordering::Acquire) != 0
    }

    fn accepts_handed_ops(&self) -> bool {
        !self.handed.lock().unwrap().closed // SHIELD
    } // SHIELD

    fn is_kept_or_closes(&self, keeps: impl Fn(asyncrt::OpLifetime) -> bool) -> bool { // SHIELD
        let handed = self.handed.lock().unwrap(); // SHIELD
        let kept = handed.ops.iter().any(|(_, _, lifetime)| keeps(*lifetime)); // SHIELD
        if !kept && self.instance.is_some() { // SHIELD
            self.takes_no_more(handed); // SHIELD
        } // SHIELD
        kept // SHIELD
    } // SHIELD

    fn takes_no_more(&self, mut handed: std::sync::MutexGuard<'_, Mailbox>) { // SHIELD
        let was_closed = std::mem::replace(&mut handed.closed, true); // SHIELD
        drop(handed);
        if !was_closed { // SHIELD
            self.end_connections(); // SHIELD
        } // SHIELD
    } // SHIELD

    fn breaks_off(&self) { // SHIELD
        self.broke_off.store(true, Ordering::Release); // SHIELD
    }

    fn end_connections(&self) { // SHIELD
        let state = || self.continuation.as_ref()?.1.upgrade(); // SHIELD
        if let Some(state) = state() { // SHIELD
            let broke_off = self.broke_off.load(Ordering::Acquire); // SHIELD
            state.tcp.end_of_request(self.id, broke_off); // SHIELD
        } // SHIELD
    }

    fn register_pending_event(&self, id: u64) {
        self.pending_events.lock().unwrap().insert(id);
        self.handed_wake.notify_one();
    }

    fn finish_pending_event(&self, id: u64) {
        self.pending_events.lock().unwrap().remove(&id);
    }

    fn has_pending_events(&self) -> bool {
        !self.pending_events.lock().unwrap().is_empty()
    }

    fn take_pending_events(&self) -> Vec<u64> {
        let mut pending = self.pending_events.lock().unwrap();
        let mut ids = pending.drain().collect::<Vec<_>>();
        ids.sort_unstable();
        ids
    }

    pub(crate) async fn handed_ready(&self) {
        self.handed_wake.notified().await;
    }

    fn take_handed_ops(&self) -> Vec<HandedOp> {
        let mut handed = self.handed.lock().unwrap();
        self.handed_len.store(0, Ordering::Release);
        std::mem::take(&mut handed.ops) // SHIELD
    }

    #[must_use]
    fn close_handed_ops(&self) -> Vec<HandedOp> {
        let mut handed = self.handed.lock().unwrap();
        self.handed_len.store(0, Ordering::Release);
        let left = std::mem::take(&mut handed.ops); // SHIELD
        self.takes_no_more(handed); // SHIELD
        left // SHIELD
    }

    fn begin_event(&self) {
        self.events
            .lock()
            .unwrap()
            .frames
            .push(IoEventFrame::default());
    }

    fn holds_input_gate(&self, cell: &str, event: cellobjects_engine_logic::gate::EventId) -> bool { // SHIELD
        self.input_gates.lock().unwrap().held.get(&event).is_some_and(|owned| owned == cell) // SHIELD
    }

    fn release_input_gate(
        &self,
        cell: &str,
        event: cellobjects_engine_logic::gate::EventId, // SHIELD
    ) -> bool {
        let mut claims = self.input_gates.lock().unwrap();
        if !claims.held.get(&event).is_some_and(|owned| owned == cell) {
            return false;
        }
        claims.held.remove(&event);
        true
    }

    fn retire_input_gates(&self) -> Vec<(String, cellobjects_engine_logic::gate::EventId)> { // SHIELD
        let mut claims = self.input_gates.lock().unwrap();
        claims.retired = true;
        claims.retirement.send_replace(true);
        let mut held = claims
            .held
            .drain()
            .map(|(event, cell)| (cell, event))
            .collect::<Vec<_>>();
        held.sort_unstable();
        held
    }

    fn end_event(&self) -> Option<Vec<v8::Global<v8::Promise>>> {
        let mut events = self.events.lock().unwrap();
        let frame = events.frames.pop()?;
        if events.frames.is_empty() && !frame.wait_until.is_empty() {
            events.wait_until_active = true;
        }
        Some(frame.wait_until)
    }

    fn register_wait_until(&self, promise: v8::Global<v8::Promise>) {
        let mut events = self.events.lock().unwrap();
        if let Some(frame) = events.frames.last_mut() {
            frame.wait_until.push(promise);
        } else if events.wait_until_active {
            events.late_wait_until.push(promise);
        }
    }

    fn take_wait_until(&self) -> Vec<v8::Global<v8::Promise>> { // SHIELD
        let mut events = self.events.lock().unwrap();
        events
            .frames
            .last_mut()
            .map(|frame| std::mem::take(&mut frame.wait_until)) // SHIELD
            .unwrap_or_default()
    }

    fn accepts_wait_until(&self) -> bool {
        let events = self.events.lock().unwrap();
        !events.frames.is_empty() || events.wait_until_active
    }

    fn take_late_wait_until(&self) -> Vec<v8::Global<v8::Promise>> {
        let mut events = self.events.lock().unwrap();
        let late = std::mem::take(&mut events.late_wait_until);
        if late.is_empty() {
            events.wait_until_active = false;
        }
        late
    }

    fn seal_wait_until(&self) {
        let mut events = self.events.lock().unwrap();
        events.wait_until_active = false;
        events.late_wait_until.clear();
    }

    fn depth(&self) -> usize {
        self.events.lock().unwrap().frames.len()
    }

    fn close_sockets(&self) {
        let opened = self.sockets.lock().unwrap().drain(..).collect();
        ws_close_request_sockets(opened);
        if self.instance.is_some() { // SHIELD
            self.end_connections(); // SHIELD
        } // SHIELD
        let rewriters: Vec<Handle> = self.rewriters.lock().unwrap().drain(..).collect(); // SHIELD
        for id in rewriters {
            html_rewriter::free(id);
        }
    }

    fn fail_open_bodies(&self) { // SHIELD
        fail_open_bodies(std::mem::take(&mut *self.produced.lock().unwrap())); // SHIELD
    } // SHIELD

    fn reads_body(&self, body: BodyRef) { // SHIELD
        self.read_lately.lock().unwrap().read(body); // SHIELD
    } // SHIELD

    fn holds_what_it_passes_on(&self, service: &Arc<HttpStreamService>) -> HttpStreamHold { // SHIELD
        service.hold(self.read_lately.lock().unwrap().writes()) // SHIELD
    } // SHIELD

    fn own_body_stream(&self, body: BodyRef) { // SHIELD
        let Some(claim) = http_stream_service().claim_for(body, self.holder) else { // SHIELD
            return;
        };
        let replaced = self.body_streams.lock().unwrap().insert(body, claim); // SHIELD
        drop(replaced);
    }

    fn take_body_claim(&self, body: BodyRef) -> Option<HttpStreamClaim> { // SHIELD
        self.body_streams.lock().unwrap().remove(&body) // SHIELD
    } // SHIELD

    fn replace_body_stream(
        &self,
        stream_id: BodyRef, // SHIELD
        service: &Arc<HttpStreamService>,
        branches: (BodyRef, BodyRef), // SHIELD
    ) {
        let original = self.body_streams.lock().unwrap().remove(&stream_id);
        let Some(original) = original else {
            return self.answers.split(stream_id, service, branches); // SHIELD
        };
        debug_assert!(Arc::ptr_eq(&original.service, service));
        let mut branch_claims = Vec::new();
        for branch in [branches.0, branches.1] {
            if let Some(claim) = service.claim(branch) {
                branch_claims.push((branch, claim));
            }
        }
        let replaced = {
            let mut owned = self.body_streams.lock().unwrap();
            branch_claims
                .into_iter()
                .filter_map(|(branch, claim)| owned.insert(branch, claim))
                .collect::<Vec<_>>()
        };
        drop(original);
        drop(replaced);
    }
}

impl Drop for IoContext {
    fn drop(&mut self) {
        let already_panicking = std::thread::panicking();
        let _ = abandon_context_input_gates(self);
        self.close_sockets();
        self.fail_open_bodies(); // SHIELD
        let mut claims = self
            .body_streams
            .get_mut()
            .unwrap()
            .drain()
            .collect::<Vec<_>>();
        claims.sort_unstable_by_key(|(stream_id, _)| *stream_id);
        let mut first_panic = None;
        for (_, claim) in claims {
            retain_first_http_cleanup_panic(
                &mut first_panic,
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(claim))),
            );
        }
        if let Some((id, runtime_state)) = &self.continuation {
            if let Some(runtime_state) = runtime_state.upgrade() {
                runtime_state.io_contexts.lock().unwrap().remove(id);
            }
        }
        if let Some(payload) = first_panic {
            if already_panicking {
                std::mem::forget(payload);
            } else {
                std::panic::resume_unwind(payload);
            }
        }
    }
}

const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<HeapLimitState>();
    assert_send_sync::<ActorRuntimeState>();
    assert_send_sync::<ModuleRegistry>();
    assert_send_sync::<LoaderOwner>();
};

const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Arc<IoContext>>();
};

thread_local! {
    static CURRENT: RefCell<Option<Arc<IoContext>>> =
        const { RefCell::new(None) };
}

pub struct CurrentGuard(Option<Arc<IoContext>>);

impl CurrentGuard {
    pub fn enter(context: Arc<IoContext>) -> Self {
        CurrentGuard(CURRENT.replace(Some(context))) // SHIELD
    } // SHIELD

    fn none() -> Self { // SHIELD
        CurrentGuard(CURRENT.take()) // SHIELD
    }
}

impl Drop for CurrentGuard {
    fn drop(&mut self) {
        let ended = CURRENT.replace(self.0.take()); // SHIELD
        drop(ended); // SHIELD
    }
}

fn current_context() -> Arc<IoContext> {
    CURRENT.with(|current| {
        let mut current = current.borrow_mut();
        current.get_or_insert_with(IoContext::new).clone()
    })
}

fn op_event_begin(
    scope: &mut v8::PinScope,
    _args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    if let Some(context) = reaction_or_current_context(scope) {
        context.begin_event(); // SHIELD
    } // SHIELD
}

fn op_event_end<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    _args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let Some(frame) = reaction_or_current_context(scope).and_then(|context| context.end_event()) else { // SHIELD
        rv.set_null();
        return;
    };
    match wait_until_aggregate(scope, &frame) {
        Some(aggregate) => rv.set(aggregate.into()),
        None => rv.set_null(),
    }
}

fn reaction_or_current_context(scope: &mut v8::PinScope) -> Option<Arc<IoContext>> {
    match reaction_continuation_id(scope) {
        Some(id) => actor_runtime_state(scope).io_context(id),
        None => Some(current_context()),
    }
}

fn op_pending_event_begin(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let Some(id) = args.get(0).integer_value(scope) else {
        return;
    };
    if let Some(context) = reaction_or_current_context(scope) {
        context.register_pending_event(id as u64);
    }
}

fn op_pending_event_end(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let Some(id) = args.get(0).integer_value(scope) else {
        return;
    };
    if let Some(context) = reaction_or_current_context(scope) {
        context.finish_pending_event(id as u64);
    }
}

fn op_vfs_mkdir(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    let path = args.get(0).to_rust_string_lossy(scope);
    let recursive = args.get(1).boolean_value(scope);
    let result = event_context(scope) // SHIELD
        .vfs
        .get_or_init(|| Mutex::new(RequestVfs::default()))
        .lock()
        .unwrap()
        .mkdir(&path, recursive);
    let result = match result {
        VfsMkdirResult::Created(Some(path)) => path,
        VfsMkdirResult::Created(None) => String::new(),
        VfsMkdirResult::Error(code) => code.to_string(),
    };
    v8_strings::answer(scope, rv, &result); // SHIELD
}

fn op_vfs_stat(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let path = args.get(0).to_rust_string_lossy(scope);
    let (kind, size) = match event_context(scope) // SHIELD
        .vfs
        .get_or_init(|| Mutex::new(RequestVfs::default()))
        .lock()
        .unwrap()
        .stat(&path)
    {
        Some(writable) => (if writable { 2 } else { 1 }, 0),
        None => match bundle_node(scope, &path) {
            Some(BundleStat::Directory) => (1, 0),
            Some(BundleStat::File(size)) => (3, size),
            None => (0, 0),
        },
    };
    let pair = v8::Array::new(scope, 2);
    let kind = v8::Integer::new(scope, kind).into();
    let size = v8::Number::new(scope, size as f64).into();
    pair.set_index(scope, 0, kind);
    pair.set_index(scope, 1, size);
    rv.set(pair.into());
}

enum BundleStat {
    Directory,
    File(usize),
}

fn bundle_node(scope: &mut v8::PinScope, path: &str) -> Option<BundleStat> {
    let bundle = scope.get_slot::<Arc<BundleFs>>().cloned()?;
    match bundle.tree().nodes.get(path)? {
        BundleNode::Directory => Some(BundleStat::Directory),
        BundleNode::File(bytes) => Some(BundleStat::File(bytes.len())),
    }
}

fn op_vfs_read_file(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let path = args.get(0).to_rust_string_lossy(scope);
    let Some(bundle) = scope.get_slot::<Arc<BundleFs>>().cloned() else {
        return;
    };
    let tree = bundle.tree();
    let Some(BundleNode::File(bytes)) = tree.nodes.get(&path) else {
        return;
    };
    rv.set(array_buffer(scope, bytes.to_vec()).into()); // SHIELD
}

fn op_wait_until<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    args: v8::FunctionCallbackArguments<'s>,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let value = args.get(0);
    let promise = match value.try_cast::<v8::Promise>() {
        Ok(promise) => promise,
        Err(_) => match resolved_promise(scope, value) {
            Ok(promise) => promise,
            Err(_) => return,
        },
    };
    if let Some(context) = reaction_or_current_context(scope) {
        context.register_wait_until(v8::Global::new(scope, promise));
    }
}

fn op_wait_until_take<'s>( // SHIELD
    scope: &mut v8::PinScope<'s, '_>,
    _args: v8::FunctionCallbackArguments<'s>, // SHIELD
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let taken = reaction_or_current_context(scope) // SHIELD
        .map(|context| context.take_wait_until()) // SHIELD
        .unwrap_or_default();
    let promises: Vec<v8::Local<v8::Value>> = taken // SHIELD
        .iter()
        .map(|promise| v8::Local::new(scope, promise).into())
        .collect();
    rv.set(v8::Array::new_with_elements(scope, &promises).into()); // SHIELD
}

fn op_wait_until_active(
    scope: &mut v8::PinScope,
    _args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let active =
        reaction_or_current_context(scope).is_some_and(|context| context.accepts_wait_until());
    rv.set(v8::Boolean::new(scope, active).into());
}

fn charge_subrequest(scope: &mut v8::PinScope) -> Result<(), String> { // SHIELD
    reaction_or_current_context(scope).map_or(Ok(()), |context| context.charge_subrequest()) // SHIELD
} // SHIELD

fn op_charge_subrequest( // SHIELD
    scope: &mut v8::PinScope,
    _args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    if let Err(error) = charge_subrequest(scope) { // SHIELD
        loader_throw(scope, &error); // SHIELD
    } // SHIELD
}

fn op_event_depth(
    scope: &mut v8::PinScope,
    _args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let depth = reaction_or_current_context(scope).map_or(0, |context| context.depth()); // SHIELD
    rv.set(v8::Integer::new(scope, depth as i32).into());
}

fn all_settled<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    values: v8::Local<'s, v8::Value>,
) -> Option<v8::Local<'s, v8::Value>> {
    let global = scope.get_current_context().global(scope);
    let key = v8::String::new(scope, "Promise").unwrap();
    let promise_ctor: v8::Local<v8::Object> = global.get(scope, key.into())?.try_into().ok()?;
    let key = v8::String::new(scope, "allSettled").unwrap();
    let all_settled: v8::Local<v8::Function> =
        promise_ctor.get(scope, key.into())?.try_into().ok()?;
    all_settled.call(scope, promise_ctor.into(), &[values])
}

fn op_als_get(
    scope: &mut v8::PinScope,
    _args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    rv.set(cped_frame(scope));
}

fn op_als_set(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let trace = cped_trace(scope);
    let io_context = cped_io_context(scope);
    set_cped(scope, args.get(0), trace, io_context);
}

fn op_util_type_flags(
    _scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let v = args.get(0);
    let checks: [bool; 27] = [
        v.is_external(),
        v.is_date(),
        v.is_arguments_object(),
        v.is_big_int_object(),
        v.is_boolean_object(),
        v.is_number_object(),
        v.is_string_object(),
        v.is_symbol_object(),
        v.is_native_error(),
        v.is_reg_exp(),
        v.is_async_function(),
        v.is_generator_function(),
        v.is_generator_object(),
        v.is_promise(),
        v.is_map(),
        v.is_set(),
        v.is_map_iterator(),
        v.is_set_iterator(),
        v.is_weak_map(),
        v.is_weak_set(),
        v.is_array_buffer(),
        v.is_data_view(),
        v.is_shared_array_buffer(),
        v.is_proxy(),
        v.is_module_namespace_object(),
        v.is_typed_array(),
        v.is_array_buffer_view(),
    ];
    let mut flags: u32 = 0;
    for (i, hit) in checks.iter().enumerate() {
        if *hit {
            flags |= 1 << i;
        }
    }
    rv.set_uint32(flags);
}

fn op_util_constructor_name(
    _scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let Ok(obj) = v8::Local::<v8::Object>::try_from(args.get(0)) else {
        return;
    };
    rv.set(obj.get_constructor_name().into());
}

fn op_util_proxy_details(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let Ok(proxy) = v8::Local::<v8::Proxy>::try_from(args.get(0)) else {
        return;
    };
    let target = proxy.get_target(scope);
    let handler = proxy.get_handler(scope);
    rv.set(v8::Array::new_with_elements(scope, &[target, handler]).into());
}

fn op_util_promise_details(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let Ok(promise) = v8::Local::<v8::Promise>::try_from(args.get(0)) else {
        return;
    };
    let state = match promise.state() {
        v8::PromiseState::Pending => 0,
        v8::PromiseState::Fulfilled => 1,
        v8::PromiseState::Rejected => 2,
    };
    let pending = state == 0;
    let state: v8::Local<v8::Value> = v8::Integer::new(scope, state).into();
    let elements = if pending {
        vec![state]
    } else {
        vec![state, promise.result(scope)]
    };
    rv.set(v8::Array::new_with_elements(scope, &elements).into());
}

fn op_util_preview_entries(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let Ok(obj) = v8::Local::<v8::Object>::try_from(args.get(0)) else {
        return;
    };
    let (entries, is_key_value) = obj.preview_entries(scope);
    let Some(entries) = entries else { return };
    let flag: v8::Local<v8::Value> = v8::Boolean::new(scope, is_key_value).into();
    rv.set(v8::Array::new_with_elements(scope, &[entries.into(), flag]).into());
}

fn op_alarm_set(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let s = args.get(0).to_rust_string_lossy(scope);
    let at = args.get(1).number_value(scope).unwrap_or(0.0) as i64;
    let timing_started = (tracing::enabled!(target: "queue_timing", tracing::Level::DEBUG)
        && is_queue(&s)) // SHIELD
    .then(crate::asyncrt::mono_us);
    let result = storage::set_alarm(&s, at);
    if let Some(timing_started) = timing_started {
        tracing::debug!(
            target: "queue_timing",
            event = "queue_alarm_write_timing",
            total_us = crate::asyncrt::mono_us().saturating_sub(timing_started),
            ok = result.is_ok(),
            "Queue alarm write completed"
        );
    }
    match result {
        Err(error) => throw_storage_error(scope, "setAlarm", error),
        Ok(Some(committed)) if committed >= 0 => {
            announce_arm(&s, committed, current_reaction_io_context(scope)) // SHIELD
        }
        Ok(None) if storage::alarm_is_deferred(&s) => { // SHIELD
            let context = current_reaction_io_context(scope); // SHIELD
            storage::await_deferred_alarm(&s, context.and_then(|context| context.host_request())); // SHIELD
        }
        Ok(_) => {}
    }
}

fn op_queue_alarm_set_wait(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let cell = args.get(0).to_rust_string_lossy(scope);
    let at_ms = args.get(1).number_value(scope).unwrap_or(0.0) as i64;
    let committed = match storage::set_alarm(&cell, at_ms) {
        Ok(committed) => committed,
        Err(error) => {
            throw_storage_error(scope, "Queue setAlarm", error);
            return;
        }
    };
    let request = current_reaction_io_context(scope).and_then(|context| context.host_request()); // SHIELD
    if committed.is_none() && storage::alarm_is_deferred(&cell) { // SHIELD
        storage::await_deferred_alarm(&cell, request); // SHIELD
        for producer in host_request_tokens(scope, args.get(2)) { // SHIELD
            storage::await_deferred_alarm(&cell, Some(producer)); // SHIELD
        } // SHIELD
        return; // SHIELD
    } // SHIELD
    let Some(committed) = committed.filter(|committed| *committed >= 0) else {
        return;
    };
    let alarm = observe_alarm(&cell, Some(committed)); // SHIELD
    crate::wake_entry::arm_through_host(&cell, alarm, request); // SHIELD
    let mut producers = host_request_tokens(scope, args.get(2)); // SHIELD
    producers.sort_unstable(); // SHIELD
    producers.dedup(); // SHIELD
    for producer in producers.into_iter().filter(|producer| Some(*producer) != request) { // SHIELD
        crate::wake_entry::arm_through_host(&cell, alarm, Some(producer)); // SHIELD
    } // SHIELD
} // SHIELD

fn op_host_request_token( // SHIELD
    scope: &mut v8::PinScope,
    _args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    if let Some(request) = event_context(scope).host_request() { // SHIELD
        let token = v8::String::new(scope, &request_id_string(request)).unwrap(); // SHIELD
        rv.set(token.into()); // SHIELD
    } // SHIELD
} // SHIELD

fn host_request_tokens(scope: &mut v8::PinScope, list: v8::Local<v8::Value>) -> Vec<RequestId> { // SHIELD
    let Ok(list) = v8::Local::<v8::Array>::try_from(list) else { // SHIELD
        return Vec::new();
    };
    let mut requests = Vec::with_capacity(list.length() as usize); // SHIELD
    for index in 0..list.length() {
        let Some(token) = list.get_index(scope, index) else { // SHIELD
            continue;
        };
        requests.extend(parse_request_id(&token.to_rust_string_lossy(scope))); // SHIELD
    } // SHIELD
    requests // SHIELD
}

fn op_alarm_get(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let s = args.get(0).to_rust_string_lossy(scope);
    match storage::get_alarm(&s) {
        Ok(Some(at)) => rv.set(v8::Number::new(scope, at as f64).into()), // SHIELD
        Ok(None) => rv.set(v8::null(scope).into()),
        Err(error) => throw_storage_error(scope, "getAlarm", error), // SHIELD
    }
}
fn op_alarm_delete(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let s = args.get(0).to_rust_string_lossy(scope);
    if let Err(error) = storage::delete_alarm(&s) {
        throw_storage_error(scope, "deleteAlarm", error);
    }
}

fn op_cron_plan(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let Ok(list) = v8::Local::<v8::Array>::try_from(args.get(0)) else {
        return;
    };
    let mut crons = Vec::with_capacity(list.length() as usize);
    let mut positions = Vec::with_capacity(list.length() as usize);
    for index in 0..list.length() {
        let Some(value) = list.get_index(scope, index) else {
            continue;
        };
        if let Ok(cron) = cellobjects_engine_logic::cron::parse(&value.to_rust_string_lossy(scope)) // SHIELD
        {
            crons.push(cron);
            positions.push(index as usize);
        }
    }
    let fired_ms = args.get(1).number_value(scope).unwrap_or(-1.0) as i64;
    let now_ms = args.get(2).number_value(scope).unwrap_or(0.0) as i64;
    let retry = args.get(3).number_value(scope).unwrap_or(0.0) as i64;
    let failed = args.get(4).boolean_value(scope);

    let cellobjects_engine_logic::cron::Plan { // SHIELD
        matching,
        arm_at,
        arm_is_retry,
    } = cellobjects_engine_logic::cron::plan( // SHIELD
        &crons,
        (fired_ms >= 0).then_some(fired_ms),
        now_ms,
        retry,
        failed,
    );

    let indices = v8::Array::new(scope, matching.len() as i32);
    for (slot, index) in matching.iter().enumerate() {
        let value = v8::Number::new(scope, positions[*index] as f64);
        indices.set_index(scope, slot as u32, value.into());
    }
    let result = v8::Object::new(scope);
    let key = v8::String::new(scope, "matching").unwrap();
    result.set(scope, key.into(), indices.into());
    let key = v8::String::new(scope, "armAt").unwrap();
    let value: v8::Local<v8::Value> = match arm_at {
        Some(at) => v8::Number::new(scope, at as f64).into(),
        None => v8::null(scope).into(),
    };
    result.set(scope, key.into(), value);
    let key = v8::String::new(scope, "armIsRetry").unwrap();
    let value = v8::Boolean::new(scope, arm_is_retry);
    result.set(scope, key.into(), value.into());
    rv.set(result.into());
}

fn op_btoa(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    use base64::Engine;
    let bytes = view_bytes(args.get(0)).unwrap_or_else(|| {
        args.get(0)
            .to_rust_string_lossy(scope)
            .chars()
            .map(|c| c as u8)
            .collect()
    });
    let s = base64::engine::general_purpose::STANDARD.encode(bytes);
    v8_strings::answer(scope, rv, &s); // SHIELD
}

#[derive(Default)]
struct TextDecoders(HashMap<u64, encoding_rs::Decoder>);

static TEXT_DECODER_NEXT: AtomicU64 = AtomicU64::new(1);

fn text_decoders<'a>(scope: &'a mut v8::PinScope) -> &'a mut HashMap<u64, encoding_rs::Decoder> {
    if scope.get_slot::<TextDecoders>().is_none() {
        scope.set_slot(TextDecoders::default());
    }
    &mut scope.get_slot_mut::<TextDecoders>().expect("just set").0
}

fn op_text_decoder_label(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    let label = args.get(0).to_rust_string_lossy(scope);
    if let Some(enc) = encoding_rs::Encoding::for_label_no_replacement(label.as_bytes()) {
        let name = enc.name().to_ascii_lowercase();
        v8_strings::answer(scope, rv, &name); // SHIELD
    } // SHIELD
} // SHIELD

const UNRESOLVED_LABEL: &str = "the encoding label is not supported"; // SHIELD

fn op_text_decoder_new(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let name = args.get(0).to_rust_string_lossy(scope);
    let ignore_bom = args.get(1).boolean_value(scope);
    let Some(enc) = encoding_rs::Encoding::for_label(name.as_bytes()) else { // SHIELD
        return loader_throw(scope, UNRESOLVED_LABEL); // SHIELD
    }; // SHIELD
    let dec = if ignore_bom {
        enc.new_decoder_without_bom_handling()
    } else {
        enc.new_decoder_with_bom_removal()
    };
    let id = TEXT_DECODER_NEXT.fetch_add(1, Ordering::Relaxed);
    text_decoders(scope).insert(id, dec);
    rv.set(v8::Number::new(scope, id as f64).into());
}

const LONGEST_TEXT: usize = 128 * 1024 * 1024 - 1; // SHIELD

const LARGE_TEXT: usize = 16 * 1024 * 1024; // SHIELD

fn bytes_of_a_text(scope: &mut v8::PinScope, value: v8::Local<v8::Value>) -> Option<Vec<u8>> { // SHIELD
    let length = v8::Local::<v8::ArrayBufferView>::try_from(value).map_or(0, |view| view.byte_length()); // SHIELD
    if length > LONGEST_TEXT { // SHIELD
        let error = v8_strings::too_long(scope); // SHIELD
        scope.throw_exception(error); // SHIELD
        return None; // SHIELD
    } // SHIELD
    if length > LARGE_TEXT { // SHIELD
        if let Some(heap) = scope.get_slot::<Arc<HeapLimitState>>() { // SHIELD
            heap.take_room_in_advance(); // SHIELD
        } // SHIELD
    } // SHIELD
    Some(view_bytes(value).unwrap_or_default()) // SHIELD
}

fn op_text_decoder_decode(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    let Some(bytes) = bytes_of_a_text(scope, args.get(1)) else { // SHIELD
        return;
    };
    let fatal = args.get(2).boolean_value(scope);
    let last = args.get(3).boolean_value(scope);
    if bytes.is_empty() && !last {
        rv.set(v8::String::empty(scope).into());
        return;
    }
    let Some(mut dec) = text_decoders(scope).remove(&id) else { // SHIELD
        throw_invalid_encoded_data(scope);
        return;
    };
    let Ok(out) = run_decoder(&mut dec, &bytes, fatal, last) else {
        throw_invalid_encoded_data(scope);
        return;
    };
    if !last {
        text_decoders(scope).insert(id, dec);
    }
    v8_strings::answer(scope, rv, &out); // SHIELD
}

fn op_text_decoder_decode_once(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    rv: v8::ReturnValue<v8::Value>,
) {
    let name = args.get(0).to_rust_string_lossy(scope);
    let Some(bytes) = bytes_of_a_text(scope, args.get(1)) else { // SHIELD
        return;
    };
    let fatal = args.get(2).boolean_value(scope);
    let ignore_bom = args.get(3).boolean_value(scope);
    let Some(enc) = encoding_rs::Encoding::for_label(name.as_bytes()) else { // SHIELD
        return loader_throw(scope, UNRESOLVED_LABEL); // SHIELD
    }; // SHIELD
    let mut dec = if ignore_bom {
        enc.new_decoder_without_bom_handling()
    } else {
        enc.new_decoder_with_bom_removal()
    };
    match run_decoder(&mut dec, &bytes, fatal, true) {
        Ok(out) => v8_strings::answer(scope, rv, &out), // SHIELD
        Err(()) => throw_invalid_encoded_data(scope),
    }
}

fn run_decoder(
    dec: &mut encoding_rs::Decoder,
    bytes: &[u8],
    fatal: bool,
    last: bool,
) -> Result<String, ()> {
    let mut out = String::new();
    if fatal {
        let cap = dec
            .max_utf8_buffer_length_without_replacement(bytes.len())
            .unwrap();
        out.reserve(cap);
        if !matches!(
            dec.decode_to_string_without_replacement(bytes, &mut out, last),
            (encoding_rs::DecoderResult::InputEmpty, _),
        ) {
            return Err(());
        }
    } else {
        let cap = dec.max_utf8_buffer_length(bytes.len()).unwrap();
        out.reserve(cap);
        let _ = dec.decode_to_string(bytes, &mut out, last);
    }
    Ok(out)
}

fn throw_invalid_encoded_data(scope: &mut v8::PinScope) {
    let msg = v8::String::new(scope, "The encoded data was not valid.").unwrap();
    let exc = v8::Exception::type_error(scope, msg);
    scope.throw_exception(exc);
}

fn op_text_decoder_free(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0) as u64;
    text_decoders(scope).remove(&id);
}

#[doc(hidden)]
mod app_start; // SHIELD
pub mod array_buffers; // SHIELD
pub mod bootstrap;
pub mod modules;
mod v8_strings;
use bootstrap::{
    adopt_cell, adopt_embedded_cell, begin_event_context, build_env, configure_facet, end_event_context, finish_cell_adoption, // SHIELD
    harness_env, inject_compatibility_flags, inject_containers, inject_crons, inject_kv_limits,
    inject_namespace_keys, inject_queue_config, inject_routing, inject_storage_compatibility,
    inject_workflows, install_harness, install_prelude, populate_cf_exports, register_class,
    register_entrypoints, validate_workflow_classes, EmbeddedStartup, MadeWith, // SHIELD
}; // SHIELD
use modules::{
    host_import_module_dynamically, install_lazy_globals, op_builtin_module, // SHIELD
    register_loader_modules, register_stubs, register_value_modules, resolve_external, // SHIELD
    ModuleRegistry,
};
use v8_strings::key as static_key;
fn make_incoming_request<'s>(
    tc: &mut v8::PinScope<'s, '_>,
    url: &str,
    method: &str,
    body: RequestBody,
    headers: &[(String, String)],
    cf: Option<&str>, // SHIELD
) -> Result<v8::Local<'s, v8::Value>> {
    let f = internal_function(tc, "__makeIncomingRequest")?;
    let url = v8::String::new(tc, url).unwrap();
    let method = v8::String::new(tc, method).unwrap();
    let headers = v8::String::new(
        tc,
        &serde_json::to_string(headers).unwrap_or_else(|_| "[]".into()),
    )
    .unwrap();
    let stream_id = body.stream_id();
    let (body, stream_id) = match stream_id {
        None => (
            bytes_value(tc, body.into_held_bytes().unwrap()),
            v8::undefined(tc).into(),
        ),
        Some(body) => ( // SHIELD
            v8::undefined(tc).into(),
            v8::Number::new(tc, body.number() as f64).into(), // SHIELD
        ),
    };
    let cf = cf_value(tc, cf); // SHIELD
    let recv = v8::undefined(tc).into();
    f.call(
        tc,
        recv,
        &[url.into(), method.into(), body, headers.into(), stream_id, cf], // SHIELD
    )
    .ok_or_else(|| anyhow!("__makeIncomingRequest threw"))
}

fn register_incoming_request(
    tc: &mut v8::PinScope,
    request_id: RequestId,
    request: v8::Local<v8::Value>,
) -> Result<()> {
    let function = internal_function(tc, "__registerIncomingRequest")?;
    let id = v8::String::new(tc, &request_id_string(request_id)).unwrap();
    let recv = v8::undefined(tc).into();
    function
        .call(tc, recv, &[id.into(), request])
        .ok_or_else(|| anyhow!("__registerIncomingRequest threw"))?;
    Ok(())
}

fn finish_incoming_request(tc: &mut v8::PinScope, request_id: RequestId) {
    let Ok(function) = internal_function(tc, "__finishIncomingRequest") else {
        return;
    };
    let id = v8::String::new(tc, &request_id_string(request_id)).unwrap();
    let recv = v8::undefined(tc).into();
    let _ = function.call(tc, recv, &[id.into()]);
}

fn make_request<'s>(
    tc: &mut v8::PinScope<'s, '_>,
    url: &str,
    method: &str,
    body: RequestBody,
    headers: &[(String, String)],
    cf: Option<&str>, // SHIELD
) -> Result<v8::Local<'s, v8::Value>> {
    let f = internal_function(tc, "__makeRequest")?;
    let u = v8::String::new(tc, url).unwrap();
    let m = v8::String::new(tc, method).unwrap();
    let bytes = body.into_held_bytes().unwrap_or_default();
    let b = bytes_value(tc, bytes);
    let h = v8::String::new(tc, &serde_json::to_string(headers)?).unwrap();
    let cf = cf_value(tc, cf); // SHIELD
    let undefined = v8::undefined(tc).into();
    f.call(tc, undefined, &[u.into(), m.into(), b, h.into(), undefined, undefined, cf]) // SHIELD
        .ok_or_else(|| anyhow!("makeRequest threw"))
}

fn read_response(
    scope: &mut v8::PinScope,
    holder: Holder, // SHIELD
    ret: v8::Local<v8::Value>,
) -> Result<HttpResponse> {
    let f = internal_function(scope, "__readResponse")?;
    let recv = v8::undefined(scope).into();
    let out = f
        .call(scope, recv, &[ret])
        .ok_or_else(|| anyhow!("readResponse threw"))?;
    if out.is_promise() {
        return Err(anyhow!("__readResponse returned a promise"));
    }
    let out = out.to_object(scope).ok_or_else(|| anyhow!("not object"))?;
    let ek = v8::String::new(scope, "error").unwrap();
    if let Some(error) = out.get(scope, ek.into()).filter(|value| value.is_string()) {
        return Err(anyhow!(error.to_rust_string_lossy(scope)));
    }
    let sk = v8::String::new(scope, "status").unwrap();
    let bk = v8::String::new(scope, "bodyBytes").unwrap();
    let tk = v8::String::new(scope, "bodyStreamId").unwrap();
    let hk = v8::String::new(scope, "headersJson").unwrap();
    let wk = v8::String::new(scope, "wsTargetJson").unwrap();
    let worker_wk = v8::String::new(scope, "workerSocketId").unwrap();
    let status = out
        .get(scope, sk.into())
        .and_then(|v| v.uint32_value(scope))
        .unwrap_or(200) as u16;
    let body = out
        .get(scope, bk.into())
        .and_then(|v| v8::Local::<v8::ArrayBufferView>::try_from(v).ok())
        .map(|view| {
            let mut buf = vec![0u8; view.byte_length()];
            view.copy_contents(&mut buf);
            buf
        })
        .unwrap_or_default();
    let stream_id = out
        .get(scope, tk.into())
        .and_then(|value| value.integer_value(scope))
        .unwrap_or(0)
        .max(0) as u64;
    let stream = if stream_id == 0 {
        None
    } else {
        let service = http_stream_service();
        let source = service
            .named(stream_id, holder, BodyEnd::Read) // SHIELD
            .and_then(|body| service.checkout_transfer(body, None)) // SHIELD
            .map_err(|why| anyhow!(why))?; // SHIELD
        Some(Box::pin(source) as HttpChunkStream) // SHIELD
    };
    let headers = out.get(scope, hk.into()).ok_or_else(|| anyhow!("no response headers"))?; // SHIELD
    let headers = from_js::value(scope, headers) // SHIELD
        .map_err(|error| anyhow!("the response headers are not a name/value list: {error}"))?; // SHIELD
    let ws_json = out
        .get(scope, wk.into())
        .map(|v| v.to_rust_string_lossy(scope))
        .unwrap_or_else(|| "null".into());
    let ws = from_js::text(&ws_json).ok(); // SHIELD
    let worker_id = out
        .get(scope, worker_wk.into())
        .and_then(|value| value.integer_value(scope))
        .unwrap_or(0)
        .max(0) as u64;
    let worker_ws = if worker_id == 0 {
        None
    } else {
        Some(
            websocket::transfer_worker_websocket_handoff(worker_id)
                .ok_or_else(|| anyhow!("Worker WebSocket {worker_id} has no frame handoff"))?,
        )
    };
    if status == 101 {
        tracing::info!(%ws_json, has_target = ws.is_some(), "JS WebSocket response");
    }
    let websocket = match (ws, worker_ws) {
        (Some(target), None) => Some(HttpResponseWebSocket::Cell(target)),
        (None, Some(worker)) => Some(HttpResponseWebSocket::Worker(worker)),
        (None, None) => None,
        (Some(_), Some(_)) => return Err(anyhow!("Worker response has two WebSocket targets")),
    };
    Ok(HttpResponse {
        status,
        body,
        stream,
        headers,
        websocket,
        write_position: None,
        observed_position: None,
    })
}
