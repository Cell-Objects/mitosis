// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

#![warn(clippy::disallowed_methods, clippy::disallowed_types)]

mod tokio_select;
#[doc(hidden)]
pub use tokio_select::__asyncrt_select_support;

pub mod asyncrt;
pub mod cell_runtime;
pub mod engine_api;
pub mod env_vars;
pub(crate) mod facet_table; // SHIELD
pub mod fleet_clock; // SHIELD
pub mod generation;
pub(crate) mod holder; // SHIELD
pub mod host_channels;
pub mod host_services;
pub mod http_streams;
pub mod js;
pub mod kv_blob;
pub mod memory;
pub mod pool;
pub(crate) mod queue_batching;
pub mod queue_policy;
pub mod reserved; // SHIELD
pub mod runtime;
pub mod storage;
pub mod telemetry;
pub mod wake_entry;
pub mod ws_registry;

#[derive(Clone, Debug, PartialEq)]
pub struct WorkerFetchEntrypoint {
    pub name: String,
    pub props: Props, // SHIELD
    pub cf: String, // SHIELD
}

#[derive(Clone, Debug, Default, PartialEq)] // SHIELD
pub enum Props { // SHIELD
    #[default] // SHIELD
    None, // SHIELD
    Cloned(Vec<u8>), // SHIELD
    Json(String),
}

impl From<Vec<u8>> for Props { // SHIELD
    fn from(bytes: Vec<u8>) -> Self {
        if bytes.is_empty() {
            Props::None
        } else {
            Props::Cloned(bytes) // SHIELD
        } // SHIELD
    } // SHIELD
}

#[doc(hidden)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkerInvocationLimits {
    pub cpu_ms: Option<u32>,
    pub sub_requests: Option<u32>,
}

#[doc(hidden)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AppWaits { // SHIELD
    pub caller_waits: Option<std::time::Duration>, // SHIELD
    pub nobody_waits: Option<std::time::Duration>, // SHIELD
    pub alarm: Option<std::time::Duration>, // SHIELD
}

pub enum WorkerRpcOperation {
    Get { path: Vec<String> },
    Call { path: Vec<String>, args: Vec<u8> },
}

pub enum WorkerJob {
    Fetch {
        queued_at: std::time::Instant,
        entrypoint: Option<WorkerFetchEntrypoint>,
        invocation_limits: Option<WorkerInvocationLimits>,
        url: String,
        method: String,
        body: js::RequestBody,
        headers: Vec<(String, String)>,
        request_id: Option<js::RequestId>,
        tail_report: Option<tokio::sync::oneshot::Sender<String>>,
        reply: tokio::sync::oneshot::Sender<anyhow::Result<js::HttpResponse>>,
    },
    Rpc {
        entrypoint: String,
        operation: WorkerRpcOperation,
        props: Props, // SHIELD
        invocation_limits: Option<WorkerInvocationLimits>,
        host_request: Option<crate::engine_api::RequestId>, // SHIELD
        reply: tokio::sync::oneshot::Sender<anyhow::Result<Vec<u8>>>,
    },
    Queue {
        queued_at: std::time::Instant,
        batch: js::QueueBatch,
        host_request: Option<crate::engine_api::RequestId>, // SHIELD
        reply: tokio::sync::oneshot::Sender<anyhow::Result<js::QueueDispatchResult>>,
    },
}

impl WorkerJob { // SHIELD
    pub(crate) fn fail(self, error: anyhow::Error) { // SHIELD
        match self {
            WorkerJob::Fetch { reply, .. } => drop(reply.send(Err(error))), // SHIELD
            WorkerJob::Rpc { reply, .. } => drop(reply.send(Err(error))), // SHIELD
            WorkerJob::Queue { reply, .. } => drop(reply.send(Err(error))), // SHIELD
        }
    }
}

pub fn worker_compat(metadata: &serde_json::Value) -> js::Compat {
    let flags = metadata
        .get("compatibility_flags")
        .and_then(serde_json::Value::as_array);
    let has_flag = |name: &str| {
        flags.is_some_and(|flags| {
            flags
                .iter()
                .any(|flag| flag.as_str().is_some_and(|flag| flag == name))
        })
    };
    let date = metadata
        .get("compatibility_date")
        .and_then(serde_json::Value::as_str);
    let switch = |enable: &str, disable: &str, since: &str| {
        if has_flag(enable) {
            return true;
        }
        if has_flag(disable) {
            return false;
        }
        date.is_some_and(|date| date >= since)
    };
    js::Compat {
        delete_all_deletes_alarm: switch(
            "delete_all_deletes_alarm",
            "delete_all_preserves_alarm",
            "2026-02-24",
        ),
        js_rpc: has_flag("js_rpc"),
        fetcher_get_put_delete: !switch(
            "fetcher_no_get_put_delete",
            "fetcher_has_get_put_delete",
            "2024-03-26",
        ),
        sqlite_vec: has_flag("sqlite_vec"),
        websocket_standard_binary_type: has_flag("websocket_standard_binary_type"),
        queue_json_messages: switch("queue_json_messages", "queue_v8_messages", "2024-03-18"),
        rpc_params_dup_stubs: switch("rpc_params_dup_stubs", "rpc_params_transfer_stubs", "2026-01-20"), // SHIELD
    } // SHIELD
} // SHIELD
