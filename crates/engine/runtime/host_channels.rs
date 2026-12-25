// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use crate::engine_api::HttpResponse;
use crate::engine_api::QueueBatch;
use crate::engine_api::RequestBody;
use crate::engine_api::RpcData;
use crate::http_streams::RequestBodyGuard;
use crate::ws_registry::OutboundWsReq;
use anyhow::Result;
use std::sync::OnceLock;

pub struct GateReq {
    pub scope: String,
    pub ticket: crate::engine_api::GateTicket, // SHIELD
    pub request: Option<crate::engine_api::RequestId>, // SHIELD
    pub reply: tokio::sync::oneshot::Sender<Result<(), cellobjects_engine_logic::RequestError>>, // SHIELD
}
pub(crate) static GATE_TX: OnceLock<tokio::sync::mpsc::UnboundedSender<GateReq>> = OnceLock::new();

pub enum FacetReq {
    Open {
        root: String,
        epoch: u64,
        names: Vec<String>,
        reply: tokio::sync::oneshot::Sender<Result<(std::path::PathBuf, bool)>>,
    },
    Delete {
        root: String,
        epoch: u64,
        names: Vec<String>,
        reply: tokio::sync::oneshot::Sender<Result<()>>,
    },
    Prove {
        stream: String,
        epoch: u64,
        reply: tokio::sync::oneshot::Sender<Result<()>>,
    },
}
pub(crate) static FACET_TX: OnceLock<tokio::sync::mpsc::UnboundedSender<FacetReq>> =
    OnceLock::new();
pub fn set_facet_tx(tx: tokio::sync::mpsc::UnboundedSender<FacetReq>) {
    let _ = FACET_TX.set(tx);
}
pub fn set_gate_tx(tx: tokio::sync::mpsc::UnboundedSender<GateReq>) {
    let _ = GATE_TX.set(tx);
}

pub type SaveReporter = std::sync::Arc<dyn Fn(&str, u64, u64) + Send + Sync>; // SHIELD

static SAVE_REPORTER: OnceLock<SaveReporter> = OnceLock::new(); // SHIELD

pub fn set_save_reporter(reporter: SaveReporter) { // SHIELD
    let _ = SAVE_REPORTER.set(reporter); // SHIELD
} // SHIELD

pub fn report_save(cell: &str, epoch: u64, position: u64) { // SHIELD
    if let Some(report) = SAVE_REPORTER.get() { // SHIELD
        report(cell, epoch, position); // SHIELD
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Withdrawal { // SHIELD
    Aborted, // SHIELD
    CallerGone, // SHIELD
} // SHIELD

pub struct SvcCallReq {
    pub caller: Option<crate::engine_api::RequestId>, // SHIELD
    pub cancel: Option<tokio::sync::oneshot::Receiver<Withdrawal>>, // SHIELD
    pub generation: crate::generation::GenerationId,
    pub script: String,
    pub entrypoint: Option<crate::WorkerFetchEntrypoint>,
    pub url: String,
    pub method: String,
    pub body: RequestBody,
    pub body_guard: RequestBodyGuard,
    pub headers: Vec<(String, String)>,
    pub reply: tokio::sync::oneshot::Sender<Result<HttpResponse>>,
}
pub(crate) static SVC_CALL_TX: OnceLock<tokio::sync::mpsc::UnboundedSender<SvcCallReq>> =
    OnceLock::new();

pub struct AssetCallReq {
    pub caller: Option<crate::engine_api::RequestId>, // SHIELD
    pub generation: crate::generation::GenerationId,
    pub script: String,
    pub url: String,
    pub method: String,
    pub headers: Vec<(String, String)>,
    pub reply: tokio::sync::oneshot::Sender<Result<HttpResponse>>,
}
pub(crate) static ASSET_CALL_TX: OnceLock<tokio::sync::mpsc::UnboundedSender<AssetCallReq>> =
    OnceLock::new();

pub struct SvcRpcReq {
    pub caller: Option<crate::engine_api::RequestId>, // SHIELD
    pub generation: crate::generation::GenerationId,
    pub script: String,
    pub entrypoint: String,
    pub props: Vec<u8>,
    pub operation: crate::WorkerRpcOperation,
    pub reply: tokio::sync::oneshot::Sender<Result<Vec<u8>>>,
}
pub(crate) static SVC_RPC_TX: OnceLock<tokio::sync::mpsc::UnboundedSender<SvcRpcReq>> =
    OnceLock::new();

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct QueueLeaseRef {
    pub message_id: String,
    pub seq: i64,
    pub generation: u64,
}

pub struct QueueDispatchReq {
    pub caller: Option<crate::engine_api::RequestId>, // SHIELD
    pub scope: String,
    pub generation: crate::generation::GenerationId,
    pub script: String,
    pub lease_id: String,
    pub leases: Vec<QueueLeaseRef>,
    pub batch: QueueBatch,
    pub handed: Option<tokio::sync::oneshot::Sender<Result<(), String>>>, // SHIELD
}
pub(crate) static QUEUE_DISPATCH_TX: OnceLock<
    tokio::sync::mpsc::UnboundedSender<QueueDispatchReq>,
> = OnceLock::new();
pub fn set_svc_rpc_tx(tx: tokio::sync::mpsc::UnboundedSender<SvcRpcReq>) {
    let _ = SVC_RPC_TX.set(tx);
}
pub fn set_svc_call_tx(tx: tokio::sync::mpsc::UnboundedSender<SvcCallReq>) {
    let _ = SVC_CALL_TX.set(tx);
}
pub fn set_queue_dispatch_tx(tx: tokio::sync::mpsc::UnboundedSender<QueueDispatchReq>) {
    let _ = QUEUE_DISPATCH_TX.set(tx);
}
pub fn set_asset_call_tx(tx: tokio::sync::mpsc::UnboundedSender<AssetCallReq>) {
    let _ = ASSET_CALL_TX.set(tx);
}

pub struct KvBlobReq { // SHIELD
    pub caller: Option<crate::engine_api::RequestId>, // SHIELD
    pub cell: String,
    pub epoch: u64,
    pub request: String, // SHIELD
    pub mode: String, // SHIELD
    pub value: Option<Vec<u8>>, // SHIELD
    pub reply: tokio::sync::oneshot::Sender<std::result::Result<KvBlobAnswer, String>>, // SHIELD
} // SHIELD

pub enum KvBlobAnswer { // SHIELD
    Bytes(Vec<u8>),
    Json(String),
}
pub(crate) static KV_BLOB_TX: OnceLock<tokio::sync::mpsc::UnboundedSender<KvBlobReq>> = // SHIELD
    OnceLock::new();
pub fn set_kv_blob_tx(tx: tokio::sync::mpsc::UnboundedSender<KvBlobReq>) { // SHIELD
    let _ = KV_BLOB_TX.set(tx); // SHIELD
} // SHIELD

pub struct FetchReq { // SHIELD
    pub caller: Option<crate::engine_api::RequestId>, // SHIELD
    pub cancel: Option<tokio::sync::oneshot::Receiver<Withdrawal>>, // SHIELD
    pub url: String,
    pub method: String,
    pub headers: Vec<(String, String)>,
    pub body: Option<RequestBody>, // SHIELD
    pub body_length: Option<u64>, // SHIELD
    pub body_guard: RequestBodyGuard,
    pub redirect: String, // SHIELD
    pub redirects_left: Option<u32>, // SHIELD
    pub subrequest_limit: Option<u32>, // SHIELD
    pub redirected: Box<dyn FnOnce(u32) + Send>, // SHIELD
    pub reply: tokio::sync::oneshot::Sender<Result<HttpResponse>>,
}
pub(crate) static FETCH_TX: OnceLock<tokio::sync::mpsc::UnboundedSender<FetchReq>> = // SHIELD
    OnceLock::new();
pub fn set_fetch_tx(tx: tokio::sync::mpsc::UnboundedSender<FetchReq>) { // SHIELD
    let _ = FETCH_TX.set(tx); // SHIELD
}

pub struct RpcCallReq {
    pub caller: Option<crate::engine_api::RequestId>, // SHIELD
    pub scope: String,
    pub name: Option<String>,
    pub method: String,
    pub args: RpcData,
    pub reply: tokio::sync::oneshot::Sender<Result<RpcData>>,
}
pub(crate) static RPC_CALL_TX: OnceLock<tokio::sync::mpsc::UnboundedSender<RpcCallReq>> =
    OnceLock::new();
pub fn set_rpc_call_tx(tx: tokio::sync::mpsc::UnboundedSender<RpcCallReq>) {
    let _ = RPC_CALL_TX.set(tx);
}

pub(crate) static OUTBOUND_WS_TX: OnceLock<tokio::sync::mpsc::UnboundedSender<OutboundWsReq>> = // SHIELD
    OnceLock::new();

pub(crate) fn outbound_ws_tx() -> Option<tokio::sync::mpsc::UnboundedSender<OutboundWsReq>> {
    OUTBOUND_WS_TX.get().cloned()
}

pub fn set_outbound_ws_tx(tx: tokio::sync::mpsc::UnboundedSender<OutboundWsReq>) {
    let _ = OUTBOUND_WS_TX.set(tx);
}

pub const R2_REMOTE_OPENER: &str = "@opener"; // SHIELD

#[derive(Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)] // SHIELD
#[serde(deny_unknown_fields)]
pub struct OpenedR2Bucket { // SHIELD
    pub opener: String, // SHIELD
    pub binding: String, // SHIELD
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    pub access_key_id: String,
    pub secret_access_key: String,
}

impl OpenedR2Bucket { // SHIELD
    const NAME_PREFIX: &'static str = "@open:"; // SHIELD

    pub fn name(&self) -> String { // SHIELD
        format!( // SHIELD
            "{}{}", // SHIELD
            Self::NAME_PREFIX, // SHIELD
            serde_json::to_string(self).unwrap_or_default() // SHIELD
        ) // SHIELD
    } // SHIELD

    pub fn from_name(name: &str) -> Option<std::result::Result<Self, ()>> { // SHIELD
        let settings = name.strip_prefix(Self::NAME_PREFIX)?; // SHIELD
        Some(serde_json::from_str(settings).map_err(|_| ())) // SHIELD
    } // SHIELD
} // SHIELD

impl std::fmt::Debug for OpenedR2Bucket { // SHIELD
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpenedR2Bucket") // SHIELD
            .field("opener", &self.opener) // SHIELD
            .field("binding", &self.binding) // SHIELD
            .field("bucket", &self.bucket) // SHIELD
            .finish_non_exhaustive() // SHIELD
    } // SHIELD
} // SHIELD

pub struct R2Req { // SHIELD
    pub caller: Option<crate::engine_api::RequestId>, // SHIELD
    pub bucket: String,
    pub call: R2Call, // SHIELD
    pub reply: tokio::sync::oneshot::Sender<std::result::Result<R2Answer, String>>, // SHIELD
} // SHIELD

pub enum R2Call { // SHIELD
    Head { // SHIELD
        key: String, // SHIELD
    }, // SHIELD
    Get { // SHIELD
        key: String, // SHIELD
        options: String, // SHIELD
    }, // SHIELD
    Put { // SHIELD
        key: String, // SHIELD
        body: R2Body, // SHIELD
        options: String, // SHIELD
    },
    Delete {
        keys: Vec<String>,
    },
    List {
        options: String, // SHIELD
    }, // SHIELD
    MultipartBegin { // SHIELD
        key: String, // SHIELD
        options: String, // SHIELD
    }, // SHIELD
    MultipartResume { // SHIELD
        key: String, // SHIELD
        upload_id: String, // SHIELD
    }, // SHIELD
    MultipartPart { // SHIELD
        key: String, // SHIELD
        upload_id: String, // SHIELD
        part_number: u32, // SHIELD
        body: Vec<u8>,
    },
    MultipartComplete { // SHIELD
        key: String, // SHIELD
        upload_id: String, // SHIELD
        part_numbers: Vec<u32>, // SHIELD
    }, // SHIELD
    MultipartAbort { // SHIELD
        key: String, // SHIELD
        upload_id: String, // SHIELD
    }, // SHIELD
} // SHIELD

pub enum R2Body { // SHIELD
    Bytes(Vec<u8>),
    Stream(crate::engine_api::HttpChunkStream), // SHIELD
} // SHIELD

pub struct R2Answer { // SHIELD
    pub json: String, // SHIELD
    pub body: Option<crate::engine_api::HttpChunkStream>, // SHIELD
} // SHIELD
pub(crate) static R2_TX: OnceLock<tokio::sync::mpsc::UnboundedSender<R2Req>> = OnceLock::new(); // SHIELD
pub fn set_r2_tx(tx: tokio::sync::mpsc::UnboundedSender<R2Req>) { // SHIELD
    let _ = R2_TX.set(tx); // SHIELD
}

pub(crate) enum GateRefusal {
    NoChannel,
    Unproven(cellobjects_engine_logic::RequestError), // SHIELD
    Dropped,
    Unpersisted(String),
}

impl std::fmt::Display for GateRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            GateRefusal::NoChannel => f.write_str("no output-gate channel"),
            GateRefusal::Unproven(
                error @ cellobjects_engine_logic::RequestError::DurabilityUnproven, // SHIELD
            ) => {
                write!(
                    f,
                    "the write this request follows is not durable ({error:?})"
                )
            }
            GateRefusal::Unproven(error) => {
                write!(f, "the output gate refused the ticket ({error:?})")
            }
            GateRefusal::Dropped => f.write_str("output gate dropped"),
            GateRefusal::Unpersisted(error) => {
                write!(f, "the facet's write did not reach its database ({error})")
            }
        }
    }
}

pub(crate) async fn request_gate(
    channel: Option<&tokio::sync::mpsc::UnboundedSender<GateReq>>,
    scope: String,
    request: Option<crate::engine_api::RequestId>, // SHIELD
    ticket: crate::engine_api::GateTicket, // SHIELD
) -> std::result::Result<(), GateRefusal> {
    let (tx, receive) = tokio::sync::oneshot::channel();
    let sent = channel
        .map(|gate| {
            gate.send(GateReq {
                scope,
                ticket,
                request,
                reply: tx,
            })
            .is_ok()
        })
        .unwrap_or(false);
    if !sent {
        return Err(GateRefusal::NoChannel);
    }
    match receive.await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => Err(GateRefusal::Unproven(error)),
        Err(_) => Err(GateRefusal::Dropped),
    }
}

pub(crate) async fn send_after_gate<'a, T: 'a>(
    gate: impl std::future::Future<Output = std::result::Result<(), String>>,
    channel: impl FnOnce() -> Option<&'a tokio::sync::mpsc::UnboundedSender<T>>,
    request: T,
    missing: &'static str,
) -> std::result::Result<(), String> {
    gate.await?;
    match channel() {
        Some(tx) if tx.send(request).is_ok() => Ok(()),
        _ => Err(missing.to_string()),
    }
}
