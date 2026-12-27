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
    pub reply: GateReply, // SHIELD
} // SHIELD

pub type FirstToHear = Box<dyn FnOnce(cellobjects_engine_logic::RequestError) + Send>; // SHIELD

pub struct GateReply { // SHIELD
    to: tokio::sync::oneshot::Sender<Result<(), cellobjects_engine_logic::RequestError>>, // SHIELD
    first: Option<FirstToHear>, // SHIELD
} // SHIELD

impl GateReply { // SHIELD
    pub fn send( // SHIELD
        self, // SHIELD
        verdict: Result<(), cellobjects_engine_logic::RequestError>, // SHIELD
    ) -> Result<(), Result<(), cellobjects_engine_logic::RequestError>> { // SHIELD
        if let (Err(why), Some(first)) = (verdict, self.first) { // SHIELD
            first(why); // SHIELD
        } // SHIELD
        self.to.send(verdict) // SHIELD
    } // SHIELD

    pub async fn closed(&mut self) { // SHIELD
        self.to.closed().await; // SHIELD
    } // SHIELD

    pub fn is_closed(&self) -> bool {
        self.to.is_closed() // SHIELD
    } // SHIELD
}
pub(crate) static GATE_TX: OnceLock<tokio::sync::mpsc::UnboundedSender<GateReq>> = OnceLock::new();

pub enum FacetReq {
    Open {
        room: String, // SHIELD
        epoch: u64, // SHIELD
        parent: String, // SHIELD
        number: String, // SHIELD
        reply: tokio::sync::oneshot::Sender<Result<OpenedFacet>>, // SHIELD
    }, // SHIELD
    Delete { // SHIELD
        room: String, // SHIELD
        epoch: u64, // SHIELD
        parent: String, // SHIELD
        numbers: Vec<String>, // SHIELD
        reply: tokio::sync::oneshot::Sender<Result<()>>,
    },
    Prove {
        room: String, // SHIELD
        epoch: u64, // SHIELD
        place: String, // SHIELD
        reply: tokio::sync::oneshot::Sender<Result<()>>,
    },
    List {
        room: String, // SHIELD
        epoch: u64, // SHIELD
        parent: String, // SHIELD
        reply: tokio::sync::oneshot::Sender<Result<Vec<String>>>, // SHIELD
    },
}

#[derive(Debug)]
pub struct OpenedFacet { // SHIELD
    pub place: String, // SHIELD
    pub path: std::path::PathBuf,
}
pub const NO_FACETS: &str = "Durable Object facets are not available on this runtime"; // SHIELD
pub(crate) static FACET_TX: OnceLock<tokio::sync::mpsc::UnboundedSender<FacetReq>> =
    OnceLock::new();
pub fn set_facet_tx(tx: tokio::sync::mpsc::UnboundedSender<FacetReq>) {
    let _ = FACET_TX.set(tx);
}

pub(crate) async fn ask_facets<T>( // SHIELD
    request: impl FnOnce(tokio::sync::oneshot::Sender<Result<T>>) -> FacetReq, // SHIELD
) -> Result<T> { // SHIELD
    let sender = FACET_TX.get().ok_or_else(|| anyhow::anyhow!(NO_FACETS))?; // SHIELD
    let (reply, answer) = tokio::sync::oneshot::channel(); // SHIELD
    sender // SHIELD
        .send(request(reply)) // SHIELD
        .map_err(|_| anyhow::anyhow!("the facet channel closed"))?; // SHIELD
    answer // SHIELD
        .await
        .map_err(|_| anyhow::anyhow!("the facet request was dropped"))? // SHIELD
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
    match SAVE_REPORTER.get() { // SHIELD
        Some(report) => report(cell, epoch, position), // SHIELD
        None if cfg!(test) => {} // SHIELD
        None => panic!("no node is told of the saves of this process"), // SHIELD
    }
}

#[derive(Clone, Debug)]
pub struct AskedSave(std::sync::Arc<Asked>); // SHIELD

#[derive(Debug)]
struct Asked { // SHIELD
    cell: String,
    epoch: u64,
    position: u64,
    opening: std::sync::Weak<std::sync::atomic::AtomicBool>, // SHIELD
    told: std::sync::atomic::AtomicBool, // SHIELD
}

impl AskedSave { // SHIELD
    pub fn new(cell: String, epoch: u64, position: u64, opening: std::sync::Weak<std::sync::atomic::AtomicBool>) -> Self { // SHIELD
        Self(std::sync::Arc::new(Asked { cell, epoch, position, opening, told: Default::default() })) // SHIELD
    } // SHIELD

    pub fn cell(&self) -> &str { // SHIELD
        &self.0.cell // SHIELD
    } // SHIELD

    pub fn epoch(&self) -> u64 { // SHIELD
        self.0.epoch // SHIELD
    } // SHIELD

    pub fn position(&self) -> u64 { // SHIELD
        self.0.position // SHIELD
    } // SHIELD

    pub fn told(&self) -> u64 { // SHIELD
        self.0.told.store(true, std::sync::atomic::Ordering::Relaxed); // SHIELD
        self.0.position // SHIELD
    } // SHIELD
} // SHIELD

impl PartialEq for AskedSave { // SHIELD
    fn eq(&self, other: &Self) -> bool { // SHIELD
        std::sync::Arc::ptr_eq(&self.0, &other.0) // SHIELD
    } // SHIELD
} // SHIELD

impl Eq for AskedSave {} // SHIELD

impl Drop for Asked { // SHIELD
    fn drop(&mut self) {
        if !*self.told.get_mut() && self.opening.strong_count() > 0 { // SHIELD
            report_save(&self.cell, self.epoch, self.position); // SHIELD
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Withdrawal { // SHIELD
    Aborted, // SHIELD
    CallerGone, // SHIELD
}

#[derive(Clone, Debug, PartialEq)]
pub enum ServiceTarget { // SHIELD
    Binding(String), // SHIELD
    OwnExport { name: String, props: Vec<u8> }, // SHIELD
} // SHIELD

impl ServiceTarget { // SHIELD
    pub fn label(&self) -> String { // SHIELD
        match self { // SHIELD
            ServiceTarget::Binding(name) => format!("binding {name}"), // SHIELD
            ServiceTarget::OwnExport { name, .. } => format!("own export {name}"), // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

pub struct SvcCallReq {
    pub caller: Option<crate::engine_api::RequestId>, // SHIELD
    pub cancel: Option<tokio::sync::oneshot::Receiver<Withdrawal>>, // SHIELD
    pub generation: crate::generation::GenerationId,
    pub target: ServiceTarget, // SHIELD
    pub url: String,
    pub method: String,
    pub body: RequestBody,
    pub body_guard: RequestBodyGuard,
    pub headers: Vec<(String, String)>,
    pub cf: String, // SHIELD
    pub reply: tokio::sync::oneshot::Sender<Result<HttpResponse>>,
}
pub(crate) static SVC_CALL_TX: OnceLock<tokio::sync::mpsc::UnboundedSender<SvcCallReq>> =
    OnceLock::new();

pub struct AssetCallReq {
    pub caller: Option<crate::engine_api::RequestId>, // SHIELD
    pub generation: crate::generation::GenerationId,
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
    pub target: ServiceTarget, // SHIELD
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
    pub order: crate::js::CallOrder, // SHIELD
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
                write!(f, "the write before it is not proven durable ({error})") // SHIELD
            } // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

impl GateRefusal { // SHIELD
    pub(crate) fn words(self) -> String { // SHIELD
        match self { // SHIELD
            GateRefusal::Unproven(_) | GateRefusal::Unpersisted(_) => {
                format!("refusing to send: {self}") // SHIELD
            }
            GateRefusal::NoChannel | GateRefusal::Dropped => self.to_string(), // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

pub struct Held(HeldAnswer); // SHIELD

enum HeldAnswer { // SHIELD
    Open, // SHIELD
    Refused(GateRefusal), // SHIELD
    Asked(tokio::sync::oneshot::Receiver<Result<(), cellobjects_engine_logic::RequestError>>), // SHIELD
    Later(tokio::sync::oneshot::Receiver<Held>), // SHIELD
} // SHIELD

impl Held { // SHIELD
    pub fn open() -> Self { // SHIELD
        Self(HeldAnswer::Open) // SHIELD
    }

    pub fn is_open(&self) -> bool {
        matches!(self.0, HeldAnswer::Open) // SHIELD
    } // SHIELD

    pub(crate) fn refused(why: GateRefusal) -> Self { // SHIELD
        Self(HeldAnswer::Refused(why)) // SHIELD
    } // SHIELD

    pub(crate) fn later() -> (tokio::sync::oneshot::Sender<Self>, Self) { // SHIELD
        let (question, held) = tokio::sync::oneshot::channel(); // SHIELD
        (question, Self(HeldAnswer::Later(held))) // SHIELD
    } // SHIELD

    pub async fn answer(self) -> std::result::Result<(), String> { // SHIELD
        self.verdict().await.map_err(GateRefusal::words) // SHIELD
    } // SHIELD

    pub(crate) async fn verdict(self) -> std::result::Result<(), GateRefusal> { // SHIELD
        let mut held = self.0; // SHIELD
        while let HeldAnswer::Later(question) = held { // SHIELD
            held = question.await.map_err(|_| GateRefusal::Dropped)?.0; // SHIELD
        } // SHIELD
        match held { // SHIELD
            HeldAnswer::Open => Ok(()), // SHIELD
            HeldAnswer::Refused(why) => Err(why), // SHIELD
            HeldAnswer::Asked(answer) => match answer.await { // SHIELD
                Ok(Ok(())) => Ok(()),
                Ok(Err(why)) => Err(GateRefusal::Unproven(why)), // SHIELD
                Err(_) => Err(GateRefusal::Dropped),
            },
            HeldAnswer::Later(_) => unreachable!("the loop waits for the question"), // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

pub fn ask_gate( // SHIELD
    channel: Option<&tokio::sync::mpsc::UnboundedSender<GateReq>>,
    scope: String,
    request: Option<crate::engine_api::RequestId>, // SHIELD
    ticket: crate::engine_api::GateTicket, // SHIELD
    first: Option<FirstToHear>, // SHIELD
) -> Held { // SHIELD
    let (to, answer) = tokio::sync::oneshot::channel(); // SHIELD
    let question = GateReq { // SHIELD
        scope, // SHIELD
        ticket, // SHIELD
        request, // SHIELD
        reply: GateReply { to, first }, // SHIELD
    }; // SHIELD
    match channel.map(|gate| gate.send(question)) { // SHIELD
        Some(Ok(())) => Held(HeldAnswer::Asked(answer)), // SHIELD
        Some(Err(_)) | None => Held::refused(GateRefusal::NoChannel), // SHIELD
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

pub type TcpAnswer = tokio::sync::oneshot::Sender<std::result::Result<(), String>>; // SHIELD

pub struct TcpConnectReq { // SHIELD
    pub caller: Option<crate::engine_api::RequestId>, // SHIELD
    pub gate: Held, // SHIELD
    pub host: String,
    pub port: u16, // SHIELD
    pub secure: bool, // SHIELD
    pub owner: TcpOwned, // SHIELD
    pub side: TcpSide, // SHIELD
} // SHIELD
pub(crate) static TCP_TX: OnceLock<tokio::sync::mpsc::UnboundedSender<TcpConnectReq>> = // SHIELD
    OnceLock::new();
pub fn set_tcp_tx(tx: tokio::sync::mpsc::UnboundedSender<TcpConnectReq>) { // SHIELD
    let _ = TCP_TX.set(tx); // SHIELD
} // SHIELD

pub enum TcpEntry { // SHIELD
    Write { // SHIELD
        gate: Held, // SHIELD
        bytes: bytes::Bytes,
        done: TcpAnswer, // SHIELD
    }, // SHIELD
    End { gate: Held, done: TcpAnswer }, // SHIELD
    Upgrade { // SHIELD
        caller: Option<crate::engine_api::RequestId>, // SHIELD
        gate: Held, // SHIELD
        server_name: String, // SHIELD
        flushed: TcpAnswer, // SHIELD
        next: TcpSide, // SHIELD
    }, // SHIELD
} // SHIELD

pub struct TcpOwner { // SHIELD
    entries: tokio::sync::mpsc::UnboundedSender<TcpEntry>, // SHIELD
    abort: tokio::sync::oneshot::Sender<TcpAbort>, // SHIELD
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TcpAbort { // SHIELD
    Application,
    OwnerCut,
}

pub struct TcpOwned { // SHIELD
    pub entries: tokio::sync::mpsc::UnboundedReceiver<TcpEntry>, // SHIELD
    pub abort: tokio::sync::oneshot::Receiver<TcpAbort>, // SHIELD
} // SHIELD

impl TcpOwner { // SHIELD
    pub fn new() -> (Self, TcpOwned) { // SHIELD
        let (entries, taken) = tokio::sync::mpsc::unbounded_channel(); // SHIELD
        let (abort, aborted) = tokio::sync::oneshot::channel(); // SHIELD
        let owned = TcpOwned { // SHIELD
            entries: taken, // SHIELD
            abort: aborted, // SHIELD
        }; // SHIELD
        (Self { entries, abort }, owned) // SHIELD
    } // SHIELD

    pub fn put(&self, entry: TcpEntry) { // SHIELD
        let _ = self.entries.send(entry); // SHIELD
    } // SHIELD

    pub fn abort(self) { // SHIELD
        let _ = self.abort.send(TcpAbort::Application); // SHIELD
    } // SHIELD

    pub fn cut(self) { // SHIELD
        let _ = self.abort.send(TcpAbort::OwnerCut); // SHIELD
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TcpEnd { // SHIELD
    Open, // SHIELD
    Done, // SHIELD
    Failed(String), // SHIELD
} // SHIELD

pub struct TcpSide { // SHIELD
    pub opened: TcpAnswer, // SHIELD
    pub reads: tokio::sync::mpsc::Sender<bytes::Bytes>, // SHIELD
    pub ended: tokio::sync::watch::Sender<TcpEnd>, // SHIELD
} // SHIELD

pub struct TcpSocket { // SHIELD
    pub opened: tokio::sync::oneshot::Receiver<std::result::Result<(), String>>, // SHIELD
    pub reads: tokio::sync::mpsc::Receiver<bytes::Bytes>, // SHIELD
    pub ended: tokio::sync::watch::Receiver<TcpEnd>, // SHIELD
} // SHIELD

impl TcpSide { // SHIELD
    pub fn new() -> (Self, TcpSocket) { // SHIELD
        let (opened, open) = tokio::sync::oneshot::channel(); // SHIELD
        let (reads, read) = tokio::sync::mpsc::channel(1); // SHIELD
        let (ended, end) = tokio::sync::watch::channel(TcpEnd::Open); // SHIELD
        let side = Self { // SHIELD
            opened, // SHIELD
            reads, // SHIELD
            ended, // SHIELD
        }; // SHIELD
        let socket = TcpSocket { // SHIELD
            opened: open, // SHIELD
            reads: read, // SHIELD
            ended: end, // SHIELD
        }; // SHIELD
        (side, socket) // SHIELD
    } // SHIELD
} // SHIELD
