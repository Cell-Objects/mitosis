pub mod calls;
mod do_call;
mod facet;
mod fetch;
mod gate;
mod kv;
pub mod queue;
mod r2;
mod service;
mod ws_connect;

use std::collections::HashMap;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;

use cellobjects::host_channels::AssetCallReq;
use cellobjects::host_channels::FacetReq;
use cellobjects::host_channels::FetchReq;
use cellobjects::host_channels::QueueDispatchReq;
use cellobjects::host_channels::SvcCallReq;
use cellobjects::host_channels::SvcRpcReq;
use cellobjects::host_channels::GateReq;
use cellobjects::host_channels::KvBlobReq;
use cellobjects::host_channels::R2Req;
use cellobjects::host_channels::RpcCallReq;
use cellobjects::js::CallOrder;
use cellobjects::js::DoCallReq;
use cellobjects_engine_wire::conn::Conn;
use cellobjects_engine_wire::conn::EngineSide;
use cellobjects_engine_wire::v1;
use tokio::sync::mpsc::UnboundedReceiver;

use crate::cells::Requests;

pub use calls::Calls;

static INSTALLED: AtomicBool = AtomicBool::new(false);

pub struct Channels {
    gate: UnboundedReceiver<GateReq>,
    do_call: UnboundedReceiver<DoCallReq>,
    rpc_call: UnboundedReceiver<RpcCallReq>,
    fetch: UnboundedReceiver<FetchReq>,
    svc_call: UnboundedReceiver<SvcCallReq>,
    svc_rpc: UnboundedReceiver<SvcRpcReq>,
    asset: UnboundedReceiver<AssetCallReq>,
    queue: UnboundedReceiver<QueueDispatchReq>,
    kv: UnboundedReceiver<KvBlobReq>,
    r2: UnboundedReceiver<R2Req>,
    facet: UnboundedReceiver<FacetReq>,
    ws_connect: UnboundedReceiver<cellobjects::ws_registry::OutboundWsReq>,
}

pub fn install() -> Channels {
    assert!(
        !INSTALLED.swap(true, Ordering::SeqCst),
        "one engine per process: the host channels keep their first sender"
    );
    let (gate_tx, gate) = tokio::sync::mpsc::unbounded_channel();
    let (do_call_tx, do_call) = tokio::sync::mpsc::unbounded_channel();
    let (rpc_call_tx, rpc_call) = tokio::sync::mpsc::unbounded_channel();
    cellobjects::host_channels::set_gate_tx(gate_tx);
    cellobjects::js::set_do_call_tx(do_call_tx);
    cellobjects::host_channels::set_rpc_call_tx(rpc_call_tx);
    let (fetch_tx, fetch) = tokio::sync::mpsc::unbounded_channel();
    cellobjects::host_channels::set_fetch_tx(fetch_tx);
    let (svc_call_tx, svc_call) = tokio::sync::mpsc::unbounded_channel();
    cellobjects::host_channels::set_svc_call_tx(svc_call_tx);
    let (svc_rpc_tx, svc_rpc) = tokio::sync::mpsc::unbounded_channel();
    cellobjects::host_channels::set_svc_rpc_tx(svc_rpc_tx);
    let (asset_tx, asset) = tokio::sync::mpsc::unbounded_channel();
    cellobjects::host_channels::set_asset_call_tx(asset_tx);
    let (queue_tx, queue) = tokio::sync::mpsc::unbounded_channel();
    cellobjects::host_channels::set_queue_dispatch_tx(queue_tx);
    let (kv_tx, kv) = tokio::sync::mpsc::unbounded_channel();
    cellobjects::host_channels::set_kv_blob_tx(kv_tx);
    let (r2_tx, r2) = tokio::sync::mpsc::unbounded_channel();
    cellobjects::host_channels::set_r2_tx(r2_tx);
    let (facet_tx, facet) = tokio::sync::mpsc::unbounded_channel();
    cellobjects::host_channels::set_facet_tx(facet_tx);
    let (ws_connect_tx, ws_connect) = tokio::sync::mpsc::unbounded_channel();
    cellobjects::host_channels::set_outbound_ws_tx(ws_connect_tx);
    Channels {
        gate,
        do_call,
        rpc_call,
        fetch,
        svc_call,
        svc_rpc,
        asset,
        queue,
        kv,
        r2,
        facet,
        ws_connect,
    }
}

#[derive(Clone)]
pub struct Bridge {
    pub conn: Conn<EngineSide>,
    pub runtime: tokio::runtime::Handle,
    pub requests: Arc<Requests>,
    pub orders: Arc<Orders>,
    pub calls: Arc<Calls>,
    pub sockets: Arc<crate::websockets::Sockets>,
}

impl Channels {
    pub fn serve(self, bridge: Bridge) {
        let Channels {
            mut gate,
            mut do_call,
            mut rpc_call,
            mut fetch,
            mut svc_call,
            mut svc_rpc,
            mut asset,
            mut queue,
            mut kv,
            mut r2,
            facet: mut facets,
            mut ws_connect,
        } = self;
        let runtime = bridge.runtime.clone();
        runtime.spawn(async move {
            while let Some(request) = facets.recv().await {
                facet::refuse(request);
            }
        });
        let on = bridge.clone();
        runtime.spawn(async move {
            while let Some(request) = gate.recv().await {
                crate::trace::js("gate", request.request, &[("scope", &request.scope)]);
                on.runtime.spawn(gate::hold(on.clone(), request));
            }
        });
        let on = bridge.clone();
        runtime.spawn(async move {
            while let Some(request) = do_call.recv().await {
                crate::trace::js("do_call", request.caller, &[("scope", &request.scope), ("name", &request.name), ("method", &request.method), ("url", &request.url)]);
                on.runtime.spawn(do_call::fetch(on.clone(), request));
            }
        });
        let on = bridge.clone();
        runtime.spawn(async move {
            while let Some(request) = svc_call.recv().await {
                crate::trace::js("svc_call", request.caller, &[("script", &request.script), ("method", &request.method), ("url", &request.url)]);
                on.runtime.spawn(service::call(on.clone(), request));
            }
        });
        let on = bridge.clone();
        runtime.spawn(async move {
            while let Some(request) = svc_rpc.recv().await {
                crate::trace::js("svc_rpc", request.caller, &[("script", &request.script), ("entrypoint", &request.entrypoint)]);
                on.runtime.spawn(service::rpc(on.clone(), request));
            }
        });
        let on = bridge.clone();
        runtime.spawn(async move {
            while let Some(request) = asset.recv().await {
                crate::trace::js("asset_call", request.caller, &[("script", &request.script), ("method", &request.method), ("url", &request.url)]);
                on.runtime.spawn(service::asset(on.clone(), request));
            }
        });
        let on = bridge.clone();
        runtime.spawn(async move {
            while let Some(request) = kv.recv().await {
                crate::trace::js("kv_blob", request.caller, &[("cell", &request.cell), ("epoch", &request.epoch), ("mode", &request.mode)]);
                on.runtime.spawn(kv::blob(on.clone(), request));
            }
        });
        let on = bridge.clone();
        runtime.spawn(async move {
            while let Some(request) = r2.recv().await {
                crate::trace::js("r2", request.caller, &[("bucket", &request.bucket)]);
                on.runtime.spawn(r2::op(on.clone(), request));
            }
        });
        let on = bridge.clone();
        runtime.spawn(async move {
            while let Some(request) = queue.recv().await {
                crate::trace::js("queue_dispatch", request.caller, &[("scope", &request.scope), ("script", &request.script), ("lease_id", &request.lease_id)]);
                on.runtime.spawn(queue::dispatch(on.clone(), request));
            }
        });
        let on = bridge.clone();
        runtime.spawn(async move {
            while let Some(request) = ws_connect.recv().await {
                crate::trace::js("ws_connect", request.caller, &[("scope", &request.scope), ("url", &request.url)]);
                on.runtime.spawn(ws_connect::connect(on.clone(), request));
            }
        });
        let on = bridge.clone();
        runtime.spawn(async move {
            while let Some(request) = fetch.recv().await {
                crate::trace::js("fetch", request.caller, &[("method", &request.method), ("url", &request.url), ("redirect", &request.redirect)]);
                on.runtime.spawn(fetch::fetch(on.clone(), request));
            }
        });
        runtime.spawn(async move {
            while let Some(request) = rpc_call.recv().await {
                crate::trace::js("rpc_call", request.caller, &[("scope", &request.scope), ("name", &request.name), ("method", &request.method)]);
                bridge.runtime.spawn(do_call::rpc(bridge.clone(), request));
            }
        });
    }
}

#[derive(Default)]
pub struct Orders {
    waiting: Mutex<HashMap<(u64, String, u64, String), CallOrder>>,
}

impl Orders {
    fn key(order: &v1::CallOrder, target: &str) -> (u64, String, u64, String) {
        (
            order.caller_req_id,
            order.caller_cell.clone(),
            order.seq,
            target.to_string(),
        )
    }

    fn keep(&self, order: &v1::CallOrder, target: &str, place: CallOrder) {
        self.waiting
            .lock()
            .expect("orders poisoned")
            .insert(Self::key(order, target), place);
    }

    pub fn take(&self, order: &v1::CallOrder, target: &str) -> Option<CallOrder> {
        self.waiting
            .lock()
            .expect("orders poisoned")
            .remove(&Self::key(order, target))
    }
}

pub fn orphan(conn: &Conn<EngineSide>, late: v1::ToEngine) {
    use cellobjects_engine_wire::conn::Envelope as _;
    let owner = late.owner();
    for handle in streams_of(&late) {
        conn.refuse(handle, &owner, v1::StreamCode::Refused);
    }
}

fn streams_of(reply: &v1::ToEngine) -> Vec<u64> {
    use v1::to_engine::Msg;
    fn body(body: Option<&v1::Body>) -> Option<u64> {
        match body?.kind.as_ref()? {
            v1::body::Kind::Stream(handle) => Some(*handle),
            v1::body::Kind::Inline(_) => None,
        }
    }
    fn response(response: Option<&v1::HttpResponse>) -> Option<u64> {
        body(response?.body.as_ref())
    }
    let named = match &reply.msg {
        Some(Msg::FetchReply(reply)) => [response(reply.response.as_ref()), None],
        Some(Msg::SvcCallReply(reply)) => [response(reply.response.as_ref()), None],
        Some(Msg::AssetCallReply(reply)) => [response(reply.response.as_ref()), None],
        Some(Msg::DoCallReply(reply)) => match &reply.result {
            Some(v1::do_call_reply::Result::Response(answer)) => [response(Some(answer)), None],
            Some(v1::do_call_reply::Result::Data(data)) => match &data.kind {
                Some(v1::rpc_data::Kind::V8Stream(handle)) => [Some(*handle), None],
                Some(v1::rpc_data::Kind::V8(_) | v1::rpc_data::Kind::Json(_)) | None => [None, None],
            },
            None => [None, None],
        },
        Some(Msg::R2Reply(reply)) => [body(reply.body.as_ref()), None],
        Some(Msg::KvBlobReply(reply)) => match &reply.result {
            Some(v1::kv_blob_reply::Result::Bytes(value)) => [body(Some(value)), None],
            Some(v1::kv_blob_reply::Result::Json(_)) | None => [None, None],
        },
        Some(Msg::TcpReply(reply)) => [Some(reply.read_stream), None],
        Some(Msg::ContainerReply(reply)) => [Some(reply.stdout_stream), Some(reply.stderr_stream)],
        Some(Msg::WsConnectReply(reply)) => [body(reply.body.as_ref()), None],
        Some(
            Msg::HoldOutputReply(_)
            | Msg::SvcRpcReply(_)
            | Msg::QueueDispatchReply(_)
            | Msg::FacetReply(_)
            | Msg::PageRunReply(_),
        ) => [None, None],
        Some(
            Msg::Init(_)
            | Msg::LoadGeneration(_)
            | Msg::AdoptGeneration(_)
            | Msg::Capture(_)
            | Msg::SetShedding(_)
            | Msg::SetFleetClock(_)
            | Msg::Census(_)
            | Msg::Trim(_)
            | Msg::FetchWorker(_)
            | Msg::RpcWorker(_)
            | Msg::QueueBatch(_)
            | Msg::OpenCapture(_)
            | Msg::OpenCell(_)
            | Msg::PublishCell(_)
            | Msg::ReleaseCell(_)
            | Msg::Checkpoint(_)
            | Msg::Compare(_)
            | Msg::RegisterPaged(_)
            | Msg::CloseCapture(_)
            | Msg::UnregisterPaged(_)
            | Msg::FetchCell(_)
            | Msg::RpcCell(_)
            | Msg::FireAlarm(_)
            | Msg::WsOpen(_)
            | Msg::WsIn(_)
            | Msg::WsClosed(_)
            | Msg::Abort(_)
            | Msg::WsAdopt(_)
            | Msg::WsNote(_)
            | Msg::Stream(_)
            | Msg::LaneCredit(_),
        )
        | None => [None, None],
    };
    named.into_iter().flatten().filter(|handle| *handle != 0).collect()
}

fn streams_of_request(request: &v1::FromEngine) -> Vec<u64> {
    use v1::from_engine::Msg;
    fn body(body: Option<&v1::Body>) -> Option<u64> {
        match body?.kind.as_ref()? {
            v1::body::Kind::Stream(handle) => Some(*handle),
            v1::body::Kind::Inline(_) => None,
        }
    }
    let named = match &request.msg {
        Some(Msg::Fetch(fetch)) => body(fetch.body.as_ref()),
        Some(Msg::DoCall(call)) => match &call.call {
            Some(v1::do_call::Call::Fetch(fetch)) => body(fetch.body.as_ref()),
            Some(v1::do_call::Call::Rpc(rpc)) => {
                match rpc.args.as_ref().and_then(|args| args.kind.as_ref()) {
                    Some(v1::rpc_data::Kind::V8Stream(handle)) => Some(*handle),
                    Some(v1::rpc_data::Kind::V8(_) | v1::rpc_data::Kind::Json(_)) | None => None,
                }
            }
            None => None,
        },
        Some(Msg::SvcCall(call)) => body(call.body.as_ref()),
        Some(Msg::R2(op)) => match &op.op {
            Some(v1::r2_op::Op::Put(put)) => body(put.body.as_ref()),
            Some(v1::r2_op::Op::MpPart(part)) => body(part.body.as_ref()),
            Some(
                v1::r2_op::Op::Head(_)
                | v1::r2_op::Op::Get(_)
                | v1::r2_op::Op::Delete(_)
                | v1::r2_op::Op::List(_)
                | v1::r2_op::Op::MpBegin(_)
                | v1::r2_op::Op::MpResume(_)
                | v1::r2_op::Op::MpComplete(_)
                | v1::r2_op::Op::MpAbort(_),
            )
            | None => None,
        },
        Some(Msg::KvBlob(blob)) => body(blob.value.as_ref()),
        Some(Msg::Tcp(_) | Msg::Container(_) | Msg::Facet(_) | Msg::WsConnect(_)) => None,
        Some(
            Msg::PageRunRequest(_)
            | Msg::HoldOutput(_)
            | Msg::SvcRpc(_)
            | Msg::AssetCall(_)
            | Msg::QueueDispatch(_)
            | Msg::CancelEgress(_)
            | Msg::InitReply(_)
            | Msg::LoadGenerationReply(_)
            | Msg::AdoptGenerationReply(_)
            | Msg::CaptureReply(_)
            | Msg::SetSheddingReply(_)
            | Msg::SetFleetClockReply(_)
            | Msg::CensusReply(_)
            | Msg::TrimReply(_)
            | Msg::FetchWorkerReply(_)
            | Msg::RpcWorkerReply(_)
            | Msg::QueueBatchReply(_)
            | Msg::OpenCaptureReply(_)
            | Msg::OpenCellReply(_)
            | Msg::PublishCellReply(_)
            | Msg::ReleaseCellReply(_)
            | Msg::CheckpointReply(_)
            | Msg::CompareReply(_)
            | Msg::RegisterPagedReply(_)
            | Msg::CloseCaptureReply(_)
            | Msg::UnregisterPagedReply(_)
            | Msg::FetchCellReply(_)
            | Msg::RpcCellReply(_)
            | Msg::FireAlarmReply(_)
            | Msg::WsOpenReply(_)
            | Msg::WsInReply(_)
            | Msg::WsClosedReply(_)
            | Msg::WsAdoptReply(_)
            | Msg::WsNoteReply(_)
            | Msg::Answered(_)
            | Msg::Retired(_)
            | Msg::TurnReport(_)
            | Msg::AlarmMoved(_)
            | Msg::ArmWake(_)
            | Msg::WsOut(_)
            | Msg::WsInStarted(_)
            | Msg::CaptureDone(_)
            | Msg::GenerationDrained(_)
            | Msg::EngineMem(_)
            | Msg::Stream(_)
            | Msg::LaneCredit(_)
            | Msg::PagedFilled(_)
            | Msg::WsState(_)
            | Msg::WsAutoResponse(_)
            | Msg::ConsoleRecord(_)
            | Msg::CpuLimitHit(_)
            | Msg::WsTaken(_),
        )
        | None => None,
    };
    named.filter(|handle| *handle != 0).into_iter().collect()
}

