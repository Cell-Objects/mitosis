// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use crate::host_channels::AskedSave; // SHIELD
use crate::ws_registry::WorkerWebSocket;
use anyhow::Result;
use cellobjects_engine_logic::isolate::Refusal; // SHIELD
use cellobjects_engine_logic::Channel; // SHIELD
use serde::{Deserialize, Serialize};
use std::cell::RefCell;
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::OnceLock;

pub(crate) const BARE_NODE_BUILTINS: &[&str] = &[
    "assert",
    "async_hooks",
    "buffer",
    "child_process",
    "cluster",
    "constants",
    "crypto",
    "dgram",
    "diagnostics_channel",
    "dns",
    "events",
    "fs",
    "fs/promises",
    "http",
    "http2",
    "https",
    "inspector",
    "module",
    "net",
    "os",
    "path",
    "perf_hooks",
    "process",
    "punycode",
    "querystring",
    "readline",
    "sqlite",
    "stream",
    "string_decoder",
    "timers",
    "tls",
    "tty",
    "url",
    "util",
    "util/types",
    "v8",
    "vm",
    "worker_threads",
    "zlib",
];

pub type RequestId = u128;

pub fn next_request_id() -> RequestId {
    next_do_request_id()
}

static NEXT_DO_REQUEST_ID: AtomicU64 = AtomicU64::new(1);
static DO_REQUEST_PROCESS_PREFIX: OnceLock<u64> = OnceLock::new();

#[doc(hidden)]
pub fn next_do_request_id() -> RequestId {
    let prefix = *DO_REQUEST_PROCESS_PREFIX.get_or_init(|| {
        let mut bytes = [0; 8];
        getrandom::fill(&mut bytes).expect("OS random source unavailable");
        u64::from_ne_bytes(bytes)
    });
    let sequence = NEXT_DO_REQUEST_ID.fetch_add(1, Ordering::Relaxed);
    (u128::from(prefix) << 64) | u128::from(sequence)
}

pub fn request_id_string(request_id: RequestId) -> String {
    format!("{request_id:032x}")
}

pub fn parse_request_id(value: &str) -> Option<RequestId> {
    u128::from_str_radix(value, 16).ok()
}

pub enum RpcData {
    Json(String),
    V8(bytes::Bytes),
}

pub type HttpChunkStream =
    Pin<Box<dyn futures_util::Stream<Item = Result<Vec<u8>, String>> + Send>>;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct WsTarget {
    pub id: u64,
    pub scope: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tunnel: Option<u64>,
}

pub enum HttpResponseWebSocket {
    Cell(WsTarget),
    Worker(WorkerWebSocket),
}

pub struct HttpResponse {
    pub status: u16,
    pub body: Vec<u8>,
    pub stream: Option<HttpChunkStream>,
    pub headers: Vec<(String, String)>,
    pub websocket: Option<HttpResponseWebSocket>,
    pub write_position: Option<AskedSave>, // SHIELD
    pub observed_position: Option<u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QueueContentType {
    Text,
    Bytes,
    Json,
    V8,
}

impl QueueContentType {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Text => "text",
            Self::Bytes => "bytes",
            Self::Json => "json",
            Self::V8 => "v8",
        }
    }
}

pub struct QueueMessage {
    pub id: String,
    pub timestamp_ms: i64,
    pub body: Vec<u8>,
    pub content_type: QueueContentType,
    pub attempts: u16,
}

pub struct QueueMetrics {
    pub backlog_count: f64,
    pub backlog_bytes: f64,
    pub oldest_message_timestamp_ms: Option<i64>,
}

pub struct QueueBatch {
    pub queue: String,
    pub messages: Vec<QueueMessage>,
    pub metrics: QueueMetrics,
}

#[derive(Debug, Eq, PartialEq)]
pub struct QueueRetryBatch {
    pub retry: bool,
    pub delay_seconds: Option<i32>,
}

#[derive(Debug, Eq, PartialEq)]
pub struct QueueRetryMessage {
    pub msg_id: String,
    pub delay_seconds: Option<i32>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QueueOutcome {
    Ok,
    Exception,
    Cut,
}

#[derive(Debug, Eq, PartialEq)]
pub struct QueueDispatchResult {
    pub outcome: QueueOutcome,
    pub error: Option<String>,
    pub ack_all: bool,
    pub retry_batch: QueueRetryBatch,
    pub explicit_acks: Vec<String>,
    pub retry_messages: Vec<QueueRetryMessage>,
}

#[doc(hidden)]
#[derive(Debug)]
pub struct CellOverloaded;

#[doc(hidden)]
pub const CELL_OVERLOAD_ERROR_MARKER: &str =
    "cellobjects-internal-cell-overload-7ec38c64-12d7-4ddc-9e77-b63f9dc14130";

impl std::fmt::Display for CellOverloaded {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "cell overload: admission refused ({CELL_OVERLOAD_ERROR_MARKER})"
        )
    }
}

impl std::error::Error for CellOverloaded {}

#[doc(hidden)]
#[derive(Debug)]
pub struct CpuLimitExceeded(pub(crate) String); // SHIELD

impl std::fmt::Display for CpuLimitExceeded { // SHIELD
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for CpuLimitExceeded {} // SHIELD

#[doc(hidden)]
#[derive(Debug)]
pub struct MemoryLimitExceeded(pub(crate) String); // SHIELD

impl std::fmt::Display for MemoryLimitExceeded { // SHIELD
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for MemoryLimitExceeded {} // SHIELD

#[derive(Clone, Copy, Default)]
pub struct Compat {
    pub delete_all_deletes_alarm: bool,
    pub js_rpc: bool,
    pub fetcher_get_put_delete: bool,
    pub sqlite_vec: bool,
    pub websocket_standard_binary_type: bool,
    pub queue_json_messages: bool,
    pub rpc_params_dup_stubs: bool, // SHIELD
}

#[derive(Clone)]
pub enum ModuleSource {
    Text(String),
    EsModule(String),
    Wasm(bytes::Bytes),
    Json(String),
    Data(bytes::Bytes), // SHIELD
} // SHIELD

impl ModuleSource { // SHIELD
    pub fn content(&self) -> bytes::Bytes { // SHIELD
        match self { // SHIELD
            Self::Text(text) | Self::EsModule(text) | Self::Json(text) => bytes::Bytes::copy_from_slice(text.as_bytes()), // SHIELD
            Self::Wasm(bytes) | Self::Data(bytes) => bytes.clone(), // SHIELD
        }
    }

    pub fn size(&self) -> usize { // SHIELD
        match self { // SHIELD
            Self::Text(text) | Self::EsModule(text) | Self::Json(text) => text.len(), // SHIELD
            Self::Wasm(bytes) | Self::Data(bytes) => bytes.len(), // SHIELD
        }
    }
}

pub struct WorkflowBinding {
    pub environment: String,
    pub workflow: String,
    pub class: String,
}

#[derive(Clone)]
pub struct QueueBinding {
    pub environment: String,
    pub queue: String,
    pub delivery_delay: u32,
}

pub struct WorkerConfigOptions {
    pub src: String,
    pub script_name: String,
    pub tenant: String, // SHIELD
    pub do_classes: Vec<String>,
    pub bindings: Vec<(String, String)>,
    pub r2_bindings: Vec<(String, String)>,
    pub d1_bindings: Vec<(String, String)>,
    pub kv_bindings: Vec<(String, String)>,
    pub queue_bindings: Vec<QueueBinding>,
    pub queue_consumers: Vec<crate::engine_api::QueueConsumerConfig>, // SHIELD
    pub workflow_bindings: Vec<WorkflowBinding>,
    pub vars: Vec<(String, String)>,
    pub node: String,
    pub modules: Vec<(String, ModuleSource)>,
    pub compat: Compat,
}

#[derive(Debug)]
pub struct FailedInTurn {
    pub(crate) write_position: Option<AskedSave>, // SHIELD
    pub(crate) observed_position: Option<u64>,
    source: anyhow::Error,
}

impl std::fmt::Display for FailedInTurn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.source)
    }
}

impl std::error::Error for FailedInTurn {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        let source: &(dyn std::error::Error + 'static) = self.source.as_ref();
        source.source()
    }
}

pub(crate) fn fail_in_turn_error(
    error: anyhow::Error,
    positions: (Option<AskedSave>, Option<u64>), // SHIELD
) -> anyhow::Error {
    let (write_position, observed_position) = positions;
    if write_position.is_none() && observed_position.is_none() {
        return error;
    }
    anyhow::Error::new(FailedInTurn {
        write_position,
        observed_position,
        source: error,
    })
}

pub fn exceeded_cpu_limit(error: &anyhow::Error) -> bool { // SHIELD
    handlers_own(error).is::<CpuLimitExceeded>() // SHIELD
} // SHIELD

pub fn exceeded_memory_limit(error: &anyhow::Error) -> bool { // SHIELD
    handlers_own(error).is::<MemoryLimitExceeded>() // SHIELD
} // SHIELD

fn handlers_own(error: &anyhow::Error) -> &anyhow::Error { // SHIELD
    error
        .downcast_ref::<FailedInTurn>()
        .map_or(error, |failed| &failed.source) // SHIELD
}

pub fn failed_write_position(error: &anyhow::Error) -> Option<AskedSave> { // SHIELD
    error
        .downcast_ref::<FailedInTurn>()
        .and_then(|failed| failed.write_position.clone()) // SHIELD
}

pub enum RequestBody {
    Bytes(bytes::Bytes),
    Stream(crate::http_streams::BodyRef), // SHIELD
} // SHIELD

impl RequestBody {
    pub fn stream_id(&self) -> Option<crate::http_streams::BodyRef> { // SHIELD
        match self {
            Self::Bytes(_) => None,
            Self::Stream(id) => Some(*id),
        }
    }

    pub(crate) fn into_held_bytes(self) -> Option<Vec<u8>> {
        match self {
            Self::Bytes(bytes) => Some(bytes.into()),
            Self::Stream(_) => None,
        }
    }
}

impl From<Vec<u8>> for RequestBody {
    fn from(bytes: Vec<u8>) -> Self {
        Self::Bytes(bytes.into())
    }
}

thread_local! {
    static DO_ID_KEYS: RefCell<HashMap<String, [u8; 32]>> = RefCell::new(HashMap::new());
}

pub(crate) fn durable_object_id_key(namespace_key: &str) -> [u8; 32] {
    DO_ID_KEYS.with(|keys| {
        if let Some(key) = keys.borrow().get(namespace_key) {
            return *key;
        }
        use sha2::Digest;
        let key: [u8; 32] = sha2::Sha256::digest(namespace_key.as_bytes()).into();
        keys.borrow_mut().insert(namespace_key.to_string(), key);
        key
    })
}

pub(crate) fn durable_object_id_hmac(key: &[u8; 32], input: &[u8]) -> hmac::Hmac<sha2::Sha256> {
    use hmac::Mac;
    let mut mac = <hmac::Hmac<sha2::Sha256> as hmac::Mac>::new_from_slice(key)
        .expect("SHA-256 accepts any HMAC key");
    mac.update(input);
    mac
}

const DO_ID_CACHE_MAX: usize = 4096;

pub(crate) fn durable_object_id_for_name(namespace_key: &str, name: &str) -> [u8; 32] {
    use hmac::Mac;

    thread_local! {
        static IDS: RefCell<HashMap<(String, String), [u8; 32]>> =
            RefCell::new(HashMap::new());
    }
    let cached = IDS.with(|ids| {
        ids.borrow()
            .get(&(namespace_key.to_string(), name.to_string()))
            .copied()
    });
    if let Some(id) = cached {
        return id;
    }

    let key = durable_object_id_key(namespace_key);
    let mut id = [0_u8; 32];
    let digest = durable_object_id_hmac(&key, name.as_bytes())
        .finalize()
        .into_bytes();
    id[..16].copy_from_slice(&digest[..16]);
    let digest = durable_object_id_hmac(&key, &id[..16])
        .finalize()
        .into_bytes();
    id[16..].copy_from_slice(&digest[..16]);

    IDS.with(|ids| {
        let mut ids = ids.borrow_mut();
        if ids.len() >= DO_ID_CACHE_MAX {
            ids.clear();
        }
        ids.insert((namespace_key.to_string(), name.to_string()), id);
    });
    id
}

pub(crate) const D1_NAMESPACE_KEY: &str = "cells:v1:d1:__D1Database";

pub(crate) const KV_NAMESPACE_KEY: &str = "cells:v1:kv:__KvNamespace";

pub(crate) const QUEUE_NAMESPACE_KEY: &str = "cells:v1:queue:__Queue";

fn shared_namespace_key(class_name: &str) -> Option<&'static str> {
    use crate::reserved::RuntimeClass; // SHIELD
    match RuntimeClass::named(class_name)? { // SHIELD
        RuntimeClass::D1 => Some(D1_NAMESPACE_KEY), // SHIELD
        RuntimeClass::Kv => Some(KV_NAMESPACE_KEY), // SHIELD
        RuntimeClass::Queue => Some(QUEUE_NAMESPACE_KEY), // SHIELD
        RuntimeClass::Workflow | RuntimeClass::Cron => None, // SHIELD
    }
}

pub(crate) fn namespace_key(script_name: &str, class_name: &str) -> String {
    match shared_namespace_key(class_name) {
        Some(shared) => shared.to_string(),
        None => format!("cells:v1:{}:{script_name}:{class_name}", script_name.len()),
    }
}

pub(crate) fn namespace_key_for(tenant: &str, script_name: &str, class_name: &str) -> String { // SHIELD
    match shared_namespace_key(class_name) {
        Some(_) if !tenant.is_empty() => { // SHIELD
            format!("cells:v1:{}:{tenant}:{class_name}", tenant.len()) // SHIELD
        } // SHIELD
        _ => namespace_key(script_name, class_name), // SHIELD
    } // SHIELD
}

pub(crate) fn durable_object_id_hex(bytes: &[u8; 32]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(64);
    for byte in bytes {
        output.push(HEX[(byte >> 4) as usize] as char);
        output.push(HEX[(byte & 0x0f) as usize] as char);
    }
    output
}

pub(crate) fn decode_durable_object_id(value: &str) -> Option<[u8; 32]> {
    if value.len() != 64 {
        return None;
    }
    let mut output = [0_u8; 32];
    for (index, pair) in value.as_bytes().as_chunks::<2>().0.iter().enumerate() {
        let nibble = |byte| match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'a'..=b'f' => Some(byte - b'a' + 10),
            b'A'..=b'F' => Some(byte - b'A' + 10),
            _ => None,
        };
        output[index] = (nibble(pair[0])? << 4) | nibble(pair[1])?;
    }
    Some(output)
}
pub type AlarmObserver =
    Arc<dyn Fn(String, cellobjects_engine_logic::wake::AlarmSnapshot) + Send + Sync>; // SHIELD

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct PoolCensus {
    pub live: usize,
    pub live_empty: usize,
    pub retiring: usize,
    pub freed: usize,
    pub cells: usize,
    pub requests: usize,
    pub turns: usize,
    pub heap_bytes: u64,
    pub external_bytes: u64,
}

#[derive(Debug)]
pub enum AdmitError {
    Refused(Refusal),
    Build(anyhow::Error),
}

impl From<Refusal> for AdmitError {
    fn from(refusal: Refusal) -> Self {
        AdmitError::Refused(refusal)
    }
}

impl std::fmt::Display for AdmitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AdmitError::Refused(Refusal::NodeFull) => {
                write!(f, "node is at its stateless request limit")
            }
            AdmitError::Refused(Refusal::NodePressured) => write!(f, "node is shedding load"),
            AdmitError::Build(error) => write!(f, "isolate could not be started: {error}"),
        }
    }
}

impl std::error::Error for AdmitError {}

pub struct RuntimeOptions {
    pub data_dir: std::path::PathBuf,
    pub alarm_observer: AlarmObserver,
    pub node: String,
    pub region: String,
}

pub struct RuntimeFetch {
    pub url: String,
    pub method: String,
    pub body: RequestBody,
    pub headers: Vec<(String, String)>,
    pub order: Option<crate::js::CallOrder>,
}

pub struct RpcOutcome {
    pub data: RpcData,
    pub write_position: Option<AskedSave>, // SHIELD
    pub observed_position: Option<u64>,
}

pub trait GatedAnswer {
    fn write_position(&self) -> Option<&AskedSave>; // SHIELD
    fn observed_position(&self) -> Option<u64>;
}

impl GatedAnswer for HttpResponse {
    fn write_position(&self) -> Option<&AskedSave> { // SHIELD
        self.write_position.as_ref() // SHIELD
    }

    fn observed_position(&self) -> Option<u64> {
        self.observed_position
    }
}

impl GatedAnswer for RpcOutcome {
    fn write_position(&self) -> Option<&AskedSave> { // SHIELD
        self.write_position.as_ref() // SHIELD
    }

    fn observed_position(&self) -> Option<u64> {
        self.observed_position
    }
}

impl GatedAnswer for crate::ws_registry::WsDispatch { // SHIELD
    fn write_position(&self) -> Option<&AskedSave> { // SHIELD
        self.write_position.as_ref() // SHIELD
    }

    fn observed_position(&self) -> Option<u64> {
        self.observed_position
    }
}

pub fn failure_positions(error: &anyhow::Error) -> Option<(Option<&AskedSave>, Option<u64>)> { // SHIELD
    error
        .downcast_ref::<FailedInTurn>()
        .map(|failed| (failed.write_position.as_ref(), failed.observed_position)) // SHIELD
} // SHIELD

pub fn answer_positions<T: GatedAnswer>(result: &Result<T>) -> Option<(Option<&AskedSave>, Option<u64>)> { // SHIELD
    match result {
        Ok(answer) => Some((answer.write_position(), answer.observed_position())), // SHIELD
        Err(error) => failure_positions(error), // SHIELD
    }
}

#[cfg(debug_assertions)]
pub(crate) fn injected_swap_release_failure() -> Option<anyhow::Error> {
    use std::sync::atomic::AtomicI64;
    use std::sync::atomic::Ordering;

    static REMAINING: std::sync::OnceLock<AtomicI64> = std::sync::OnceLock::new();
    let remaining = REMAINING.get_or_init(|| {
        AtomicI64::new(
            std::env::var("CELLOBJECTS_TEST_SWAP_RELEASE_FAILURES")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(0),
        )
    });
    (remaining.fetch_sub(1, Ordering::Relaxed) > 0)
        .then(|| anyhow::anyhow!("injected generation swap release failure"))
}

pub fn admission_wait() -> std::time::Duration {
    let ms = crate::env_vars::with_default("CELLOBJECTS_ADMISSION_WAIT_MS", 1000u64)
        .expect("validated CELLOBJECTS_ADMISSION_WAIT_MS");
    std::time::Duration::from_millis(ms)
}

static DEFAULT_CPU_LIMIT_MS: OnceLock<Option<u32>> = OnceLock::new(); // SHIELD

static ALARM_RUN: OnceLock<std::time::Duration> = OnceLock::new(); // SHIELD

pub fn set_alarm_run(limit: std::time::Duration) { // SHIELD
    let _ = ALARM_RUN.set(limit); // SHIELD
} // SHIELD

pub fn alarm_run() -> Option<std::time::Duration> { // SHIELD
    ALARM_RUN.get().copied() // SHIELD
} // SHIELD

static WORKER_NOT_READING: OnceLock<std::time::Duration> = OnceLock::new(); // SHIELD

pub fn set_worker_not_reading(limit: std::time::Duration) { // SHIELD
    let _ = WORKER_NOT_READING.set(limit); // SHIELD
} // SHIELD

pub fn worker_not_reading() -> std::time::Duration { // SHIELD
    *WORKER_NOT_READING // SHIELD
        .get() // SHIELD
        .expect("Init says how long a body waits for its next read") // SHIELD
} // SHIELD

pub fn set_default_cpu_limit_ms(limit_ms: Option<u32>) { // SHIELD
    let _ = DEFAULT_CPU_LIMIT_MS.set(limit_ms); // SHIELD
} // SHIELD

pub fn default_cpu_limit_ms() -> Option<u32> { // SHIELD
    DEFAULT_CPU_LIMIT_MS.get().copied().flatten() // SHIELD
} // SHIELD

struct LineBudgets { // SHIELD
    caller_waits: Option<std::time::Duration>, // SHIELD
    nobody_waits: std::time::Duration, // SHIELD
} // SHIELD

static LINE_BUDGETS: OnceLock<LineBudgets> = OnceLock::new(); // SHIELD

pub fn set_line_budgets( // SHIELD
    caller_waits: Option<std::time::Duration>, // SHIELD
    nobody_waits: std::time::Duration, // SHIELD
) { // SHIELD
    let _ = LINE_BUDGETS.set(LineBudgets { // SHIELD
        caller_waits, // SHIELD
        nobody_waits, // SHIELD
    }); // SHIELD
} // SHIELD

fn line_budgets() -> &'static LineBudgets { // SHIELD
    LINE_BUDGETS.get().expect("Init sets the line budgets") // SHIELD
} // SHIELD

pub fn caller_waits() -> Option<std::time::Duration> { // SHIELD
    line_budgets().caller_waits // SHIELD
} // SHIELD

pub fn nobody_waits() -> std::time::Duration { // SHIELD
    line_budgets().nobody_waits // SHIELD
}

pub fn handler_budget() -> std::time::Duration {
    static BUDGET: OnceLock<std::time::Duration> = OnceLock::new();
    *BUDGET.get_or_init(|| {
        std::time::Duration::from_secs(
            crate::env_vars::positive_or("CELLOBJECTS_HANDLER_BUDGET_S", 300)
                .expect("validated CELLOBJECTS_HANDLER_BUDGET_S"),
        )
    })
}


const DEFAULT_OPERATION_DEADLINE_MS: u64 = 15_000;

#[doc(hidden)]
pub fn operation_deadline_ms() -> anyhow::Result<u64> {
    crate::env_vars::positive_or(
        "CELLOBJECTS_OPERATION_DEADLINE_MS",
        DEFAULT_OPERATION_DEADLINE_MS,
    )
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GateTicket {
    pub channel: Channel,
    pub save: Option<AskedSave>, // SHIELD
    pub observed: Option<u64>,
    pub epoch: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueConsumerConfig {
    pub queue: String,
    pub max_batch_size: u16,
    pub max_batch_timeout: u16,
    pub max_retries: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dead_letter_queue: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrency: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_delay: Option<u32>,
}
