// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! The object-store side of an `r2_buckets` binding: the R2 object record,
//! the request shapes, and the reads and writes that `cellobjects r2` and the cell
//! runtime share. Every engine reaches the fleet bucket through this module,
//! so an operator and a Worker cannot disagree about the key an object lives
//! under or the record it carries. The V8 ops live in `js/r2_ops.rs`.

use crate::asyncrt;
use crate::bucket::BlobAttributes;
use crate::bucket::BlobConditions;
use crate::bucket::BlobMeta;
use crate::bucket::BlobRange;
use crate::bucket::BlobRead;
use crate::bucket::Bucket;
use crate::host_channels::R2_STORE;
use futures_util::StreamExt as _;
use object_store::MultipartUpload;
use serde::Deserialize;
use serde::Serialize;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::OnceLock;
use std::time::Duration;
use std::time::Instant;

/// A page of an R2 listing. R2's own default and maximum is 1,000.
const LIST_LIMIT: usize = 1000;

/// How many of a listing page's heads are in flight at once when the
/// caller asked for `include`. A page can hold a thousand objects, and
/// reading their metadata one round trip after another would make the
/// option unusable.
const LIST_HEADS: usize = 16;

/// The part size a streaming `put` cuts at once it is too big to write in
/// one request. Above S3's 5 MiB floor, and a round number of pages.
const STREAM_PART: usize = 8 << 20;

/// The user-metadata name the R2 object record lives under. See
/// [`Envelope`]. The bucket stores it as `cellobjects_r2` on Azure, which
/// refuses a hyphen in a metadata name.
const ENVELOPE: &str = "cellobjects-r2";

/// The key space one binding owns inside the fleet bucket. `bucket_name`
/// comes from the deployment manifest, which validates it, so the prefix
/// cannot escape into the fleet's own keys.
pub(crate) fn blob_key(bucket_name: &str, key: &str) -> String {
    format!("r2/{bucket_name}/{key}")
}

/// The fleet bucket, or the error every op answers without one.
pub(crate) fn store() -> Result<&'static Bucket, String> {
    R2_STORE.get().ok_or_else(|| {
        "R2 bindings need a fleet bucket: start cellobjects with --bucket (or CELLOBJECTS_BUCKET)".to_string()
    })
}

// ---- remote buckets -------------------------------------------------------
//
// An `r2_remote_buckets` binding keeps its objects in an R2 bucket of its own
// (an https endpoint, a bucket, a key), never under `r2/<bucket_name>/` in the
// fleet bucket. When a deployment loads, the node registers each such binding
// here and hands the isolate the name `@remote/<n>` where a fleet binding has
// its bucket_name. No bucket_name can start with `@` (deploy.rs
// valid_resource_name), so a remote binding never falls back to the fleet.
//
// Registrations are append-only, and the same binding with the same settings
// gets the same name: loading a deployment -- also one that then fails to be
// adopted -- never changes what a name a running generation holds points to.
//
// The key is the deployment's own pair of vars, CELLOBJECTS_R2__<BINDING>__...
// (credential_vars; deploy.rs refuses a binding without them), never a node
// environment variable; fleet.rs keeps those vars out of the Worker's env.
//
// Two HTTP clients, so two connection pools, per endpoint + key, shared by every
// bucket opened with them, as the fleet bucket has its bounded client and patch
// 3's streaming one; idle connections close after POOL_IDLE. Both speak https
// only, use no proxy, and read no AWS_* setting. The bounded one serves every
// op but a streamed read; its time limits are per step (connect, then each
// read), never for a whole request (REREVIEW-A M3). Streamed reads (an R2 get,
// `read`) go through patch 3's own transport over the second one
// (stream_client::idle_bounded: the stall bound that never counts the reader's
// own pace, and the range check on every retry and resume) and its retry
// window, then patch 3's resume layer: the fleet binding's path, so a slow
// client gets a large object whole (handover 0004 T2). Both clients are
// HTTP/1.1 only, as the fleet's are (remote_base_builder, T6 review 1); a body
// that fails mid-way reaches the Worker short too (short_body, T6 review 2).
//
// A bucket is proved on first use with a one-key listing (S3 answers a read of
// a missing bucket with the same bare 404 as a missing key, so an unproved
// bucket would read as empty). One proof at a time per bucket; it gives up
// after PROOF_TIMEOUT (a cold connect plus one read, as an op could take); a
// failure is remembered and the next proof waits a backoff that doubles from
// RETRY_FIRST_MS to RETRY_MAX_MS. Every failure of a remote bucket -- its proof
// or any later op -- reaches the Worker short (the binding and the S3 code, no
// endpoint, no body); the node log has the full error chain, at most once per
// binding per LOG_EVERY_MS (REREVIEW-A M1, L1).

/// The name a remote binding has inside the isolate: `@remote/<n>`.
pub(crate) const REMOTE_NAME_PREFIX: &str = "@remote/";
/// The vars that hold remote buckets' keys start with this; deploy.rs
/// reserves the prefix and fleet.rs hides such vars from the Worker.
pub(crate) const CREDENTIAL_VAR_PREFIX: &str = "CELLOBJECTS_R2__";
/// A connection may take this long, then the answer's headers and each
/// later read of its body READ_TIMEOUT (the fleet client's 3 s and 15 s,
/// bucket.rs Bucket::open_with_sources, but per step, not per request).
const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const READ_TIMEOUT_LIVE: Duration = Duration::from_secs(15);
const READ_TIMEOUT: Duration = if cfg!(test) {
    Duration::from_millis(1_000)
} else {
    READ_TIMEOUT_LIVE
};
/// A proof is a cold connect and one listing, so it may take what such an
/// op may take: CONNECT_TIMEOUT + READ_TIMEOUT, and a little (REREVIEW-A L6).
const PROOF_TIMEOUT_LIVE: Duration = Duration::from_secs(20);
const PROOF_TIMEOUT: Duration = if cfg!(test) {
    Duration::from_millis(400)
} else {
    PROOF_TIMEOUT_LIVE
};
const RETRY_FIRST_MS: u64 = if cfg!(test) { 300 } else { 1_000 };
const RETRY_MAX_MS: u64 = 15_000;
/// A failing binding's full error goes to the node log at most this often.
const LOG_EVERY_MS: u64 = if cfg!(test) { 500 } else { 60_000 };
/// A streamed read's stall bound: patch 3's, shorter in tests.
const STREAM_IDLE: Duration = if cfg!(test) {
    READ_TIMEOUT
} else {
    crate::stream_client::STREAM_IDLE_TIMEOUT
};
const POOL_IDLE: Duration = Duration::from_secs(30);
const POOL_MAX_IDLE: usize = 8;
/// What a Worker sees of a failure, at most.
const ERROR_TEXT_MAX: usize = 160;

/// The two vars that hold `binding`'s key: (access key id, secret).
pub(crate) fn credential_vars(binding: &str) -> (String, String) {
    (
        format!("{CREDENTIAL_VAR_PREFIX}{binding}__ACCESS_KEY_ID"),
        format!("{CREDENTIAL_VAR_PREFIX}{binding}__SECRET_ACCESS_KEY"),
    )
}

/// One remote binding's settings: its manifest binding plus its two vars.
/// No `Debug`: it holds the secret.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct RemoteConfig {
    pub(crate) binding: String,
    pub(crate) endpoint: String,
    pub(crate) bucket: String,
    pub(crate) region: String,
    pub(crate) access_key_id: String,
    pub(crate) secret_access_key: String,
}

impl RemoteConfig {
    /// From a manifest `r2_remote_bucket` binding and that deployment's vars,
    /// checked again (a manifest is data): https endpoint, R2 bucket name,
    /// both key vars present. Nothing else is read.
    pub(crate) fn from_manifest(
        binding: &serde_json::Value,
        vars: &[(String, String)],
    ) -> Result<RemoteConfig, String> {
        let field = |name: &str| binding.get(name).and_then(serde_json::Value::as_str);
        let name = field("name").unwrap_or_default().to_string();
        if name.is_empty() {
            return Err("an r2_remote_bucket binding has no name".to_string());
        }
        let (key_var, secret_var) = credential_vars(&name);
        let var = |var: &str| {
            vars.iter()
                .find(|(candidate, value)| candidate == var && !value.is_empty())
                .map(|(_, value)| value.clone())
                .ok_or_else(|| format!("r2 remote bucket {name}: the deployment has no var {var}"))
        };
        let config = RemoteConfig {
            endpoint: field("endpoint").unwrap_or_default().to_string(),
            bucket: field("bucket").unwrap_or_default().to_string(),
            region: field("region").unwrap_or("auto").to_string(),
            access_key_id: var(&key_var)?,
            secret_access_key: var(&secret_var)?,
            binding: name,
        };
        if !crate::deploy::https_endpoint(&config.endpoint) {
            return Err(format!(
                "r2 remote bucket {}: the endpoint is not https://HOST[:PORT]",
                config.binding
            ));
        }
        if !valid_r2_bucket(&config.bucket) {
            return Err(format!(
                "r2 remote bucket {}: {:?} is not an R2 bucket name",
                config.binding, config.bucket
            ));
        }
        Ok(config)
    }
}

/// One registered remote binding and what its first use found.
struct Remote {
    config: RemoteConfig,
    proved: std::sync::RwLock<Option<Bucket>>,
    /// Held while a proof runs, so there is one at a time.
    gate: tokio::sync::Mutex<Retry>,
    /// asyncrt::mono_ms() + 1 of the last failure logged in full (0: none yet).
    logged_ms: std::sync::atomic::AtomicU64,
}

#[derive(Default)]
struct Retry {
    failures: u32,
    retry_at_ms: u64,
    error: String,
}

type Remotes = std::sync::Mutex<Vec<Arc<Remote>>>;
static REMOTES: OnceLock<Remotes> = OnceLock::new();

fn remotes() -> &'static Remotes {
    REMOTES.get_or_init(Default::default)
}

fn unpoison<T>(result: std::sync::LockResult<T>) -> T {
    result.unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The isolate's name for `config`: the one it already has when the same
/// binding with the same settings was registered before, else a new one.
/// Never changes or removes an earlier registration.
pub(crate) fn register_remote(config: RemoteConfig) -> String {
    let mut table = unpoison(remotes().lock());
    let index = match table.iter().position(|remote| remote.config == config) {
        Some(index) => index,
        None => {
            table.push(Arc::new(Remote {
                config,
                proved: Default::default(),
                gate: Default::default(),
                logged_ms: Default::default(),
            }));
            table.len() - 1
        }
    };
    format!("{REMOTE_NAME_PREFIX}{index}")
}

/// `cellobjects r2 --direct`: every name is served out of this bucket, keys at its
/// root (or its prefix). Only the CLI process sets it.
static DIRECT: OnceLock<Bucket> = OnceLock::new();

pub(crate) fn set_direct(bucket: Bucket) {
    let _ = DIRECT.set(bucket);
}

/// R2's bucket-name rule: 3 to 63 lowercase letters, digits and `-`,
/// starting and ending with a letter or digit.
pub(crate) fn valid_r2_bucket(name: &str) -> bool {
    let ok = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit();
    (3..=63).contains(&name.len())
        && name.chars().all(|c| ok(c) || c == '-')
        && name.starts_with(ok)
        && name.ends_with(ok)
}

/// Where a binding's keys live: the store, the text put in front of every
/// key, and for a remote bucket the binding whose errors are shortened.
pub(crate) struct Target {
    pub(crate) store: Bucket,
    pub(crate) scope: String,
    remote: Option<Arc<Remote>>,
}

impl Target {
    /// An op's failure as the Worker sees it: as upstream for the fleet, the
    /// short form for a remote bucket (and the full chain in the node log).
    pub(crate) fn error(&self, error: impl std::fmt::Display) -> String {
        match &self.remote {
            None => error.to_string(),
            Some(remote) => remote.failed(&format!("{error:#}")),
        }
    }
}

/// The registered remote binding `bucket_name` names, if it names one.
fn remote_of(bucket_name: &str) -> Option<Arc<Remote>> {
    Some(bucket_name.strip_prefix(REMOTE_NAME_PREFIX)?)
        // only the names register_remote writes: digits, no leading zero
        .filter(|index| index.chars().all(|c| c.is_ascii_digit()))
        .filter(|index| *index == "0" || !index.starts_with('0'))
        .and_then(|index| index.parse::<usize>().ok())
        .and_then(|index| unpoison(remotes().lock()).get(index).cloned())
}

/// A failure of an op that holds only its `bucket_name` (multipart parts and
/// completion, streamed puts): `context: error` for a fleet binding, exactly
/// as upstream; the short form for a remote bucket, the chain in the node log.
pub(crate) fn r2_error(bucket_name: &str, context: &str, error: impl std::fmt::Display) -> String {
    match remote_of(bucket_name) {
        None => format!("{context}: {error}"),
        Some(remote) => remote.failed(&format!("{context}: {error:#}")),
    }
}

/// `bucket_name` is a fleet binding's bucket_name (served as upstream), or
/// the `@remote/<n>` name of a registered remote binding.
pub(crate) async fn target(bucket_name: &str) -> Result<Target, String> {
    if let Some(bucket) = DIRECT.get() {
        return Ok(Target {
            store: bucket.clone(),
            scope: String::new(),
            remote: None,
        });
    }
    if !bucket_name.starts_with(REMOTE_NAME_PREFIX) {
        // A fleet binding: exactly as upstream.
        return Ok(Target {
            store: store()?.clone(),
            scope: blob_key(bucket_name, ""),
            remote: None,
        });
    }
    let remote = remote_of(bucket_name)
        .ok_or_else(|| format!("R2 bucket {bucket_name:?} is not registered on this node"))?;
    let store = remote.bucket().await?;
    Ok(Target {
        store,
        scope: String::new(),
        remote: Some(remote),
    })
}

impl Remote {
    /// A failure as the Worker sees it (short_error), after the full `detail`
    /// went to the node log -- at most once per LOG_EVERY_MS for this binding,
    /// so a failing bucket under load cannot flood the log.
    fn failed(&self, detail: &str) -> String {
        use std::sync::atomic::Ordering;
        let now = asyncrt::mono_ms() + 1;
        let last = self.logged_ms.load(Ordering::Relaxed);
        if (last == 0 || now >= last + LOG_EVERY_MS)
            && self
                .logged_ms
                .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
        {
            tracing::warn!(
                binding = %self.config.binding,
                bucket = %self.config.bucket,
                error = %detail,
                "R2 remote bucket op failed"
            );
        }
        short_error(&self.config.binding, detail)
    }

    /// The proved bucket, proving it first if it has not been.
    async fn bucket(&self) -> Result<Bucket, String> {
        if let Some(bucket) = unpoison(self.proved.read()).as_ref() {
            return Ok(bucket.clone());
        }
        let mut retry = self.gate.lock().await;
        // Proved while this call waited for the one running proof.
        if let Some(bucket) = unpoison(self.proved.read()).as_ref() {
            return Ok(bucket.clone());
        }
        if retry.failures > 0 && asyncrt::mono_ms() < retry.retry_at_ms {
            return Err(retry.error.clone());
        }
        match self.prove().await {
            Ok(bucket) => {
                *unpoison(self.proved.write()) = Some(bucket.clone());
                *retry = Retry::default();
                Ok(bucket)
            }
            Err(detail) => {
                retry.failures += 1;
                let wait = RETRY_FIRST_MS
                    .saturating_mul(1 << (retry.failures - 1).min(10))
                    .min(RETRY_MAX_MS);
                retry.retry_at_ms = asyncrt::mono_ms() + wait;
                retry.error = short_error(&self.config.binding, &detail);
                tracing::warn!(
                    binding = %self.config.binding,
                    bucket = %self.config.bucket,
                    failures = retry.failures,
                    retry_in_ms = wait,
                    error = %detail,
                    "R2 remote bucket unavailable"
                );
                Err(retry.error.clone())
            }
        }
    }

    /// Open the bucket and list one key of it, within PROOF_TIMEOUT.
    async fn prove(&self) -> Result<Bucket, String> {
        let bucket = open_remote(&self.config).map_err(|error| format!("{error:#}"))?;
        match asyncrt::timeout(PROOF_TIMEOUT, bucket.list_page("", None, 1, None)).await {
            Ok(Ok(_)) => Ok(bucket),
            Ok(Err(error)) => Err(format!("{error:#}")),
            Err(_) => Err(format!("no answer within {} ms", PROOF_TIMEOUT.as_millis())),
        }
    }
}

/// A remote failure as a Worker sees it: the binding and the S3 error code
/// (or what kind of failure it was), never the response body or the endpoint.
fn short_error(binding: &str, detail: &str) -> String {
    let code = detail
        .split_once("<Code>")
        .and_then(|(_, rest)| rest.split_once("</Code>"))
        .map(|(code, _)| code)
        .filter(|code| {
            !code.is_empty() && code.len() <= 64 && code.chars().all(|c| c.is_ascii_alphanumeric())
        });
    // Without an S3 code (a HEAD answers with no body), object_store's error
    // kind (lib.rs Error's messages), then the transport's failure.
    let kind = match code {
        Some(code) => code,
        None if detail.contains("lacked the necessary privileges") => "AccessDenied",
        None if detail.contains("lacked valid authentication credentials") => "Unauthenticated",
        None if detail.contains("precondition failure") => "PreconditionFailed",
        None if detail.contains("Object at location") && detail.contains("not found") => "NotFound",
        // patch 3's stall errors on a streamed read ("no response headers for 15 s", "no body bytes for 15 s") too
        None if detail.starts_with("no answer within")
            || detail.contains("timed out")
            || detail.contains("no response headers for")
            || detail.contains("no body bytes for") =>
        {
            "timeout"
        }
        None if detail.contains("certificate")
            || detail.contains("TLS")
            || detail.contains("tls") =>
        {
            "TLS failure"
        }
        None if detail.contains("onnect") => "cannot connect",
        None => "unavailable",
    };
    let mut text = format!("R2 bucket {binding}: {kind} (details in the node log)");
    if text.len() > ERROR_TEXT_MAX {
        let mut end = ERROR_TEXT_MAX;
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        text.truncate(end);
    }
    text
}

/// One endpoint + key's two clients (see the section's comment).
#[derive(Clone)]
struct ClientPair {
    /// Every op but a streamed read: per-step limits (remote_http_builder).
    bounded: object_store::client::HttpClient,
    /// Streamed reads: patch 3's transport (stream_client::idle_bounded) over
    /// a client with no limit of its own but the connect (remote_stream_builder).
    streaming: object_store::client::HttpClient,
}

impl ClientPair {
    /// The one place the two clients are made, for production and tests alike
    /// (T6 review 3a: tests that built their own pair could not see the two
    /// swapped). `tune` finishes both builders: https only in production.
    fn build(
        tune: impl Fn(reqwest::ClientBuilder) -> reqwest::ClientBuilder,
        idle: Duration,
    ) -> anyhow::Result<ClientPair> {
        Ok(ClientPair {
            bounded: object_store::client::HttpClient::new(tune(remote_http_builder()).build()?),
            streaming: crate::stream_client::idle_bounded(
                object_store::client::HttpClient::new(tune(remote_stream_builder()).build()?),
                idle,
            ),
        })
    }
}

type Clients = std::sync::Mutex<HashMap<(String, String, String), ClientPair>>;
static CLIENTS: OnceLock<Clients> = OnceLock::new();

fn clients() -> &'static Clients {
    CLIENTS.get_or_init(Default::default)
}

/// The clients for `config`'s endpoint + key, built once per process. Built
/// outside the lock (T6 review 4): building reads the system's root
/// certificates, and another endpoint + key's first use must not wait for it.
/// Two first uses of one endpoint + key at once may both build; the first
/// insert wins and the other pair is dropped unused. Pairs are never removed:
/// a key rotation leaves the old pair (about 250 KiB) until the process ends,
/// as REMOTES keeps the old registration.
fn shared_clients(config: &RemoteConfig) -> anyhow::Result<ClientPair> {
    let key = (
        account(&config.endpoint),
        config.access_key_id.clone(),
        config.secret_access_key.clone(),
    );
    if let Some(pair) = unpoison(clients().lock()).get(&key) {
        return Ok(pair.clone());
    }
    let pair = ClientPair::build(|builder| builder.https_only(true), STREAM_IDLE)?;
    Ok(unpoison(clients().lock())
        .entry(key)
        .or_insert(pair)
        .clone())
}

/// The account an endpoint names, for comparing two: `https://` and a
/// trailing `/` dropped, lowercased, a trailing `.` on the host dropped, the
/// port as a number and the default `:443` dropped (REREVIEW-A L4). Two names
/// for one host -- an IP and a hostname, a CNAME -- are NOT seen as the same.
pub(crate) fn account(endpoint: &str) -> String {
    let rest = endpoint.strip_prefix("https://").unwrap_or(endpoint);
    let rest = rest.trim_end_matches('/').to_ascii_lowercase();
    let (host, port) = match rest.rsplit_once(':') {
        Some((host, port)) if !host.is_empty() => (host, port.parse::<u32>().ok()),
        _ => (rest.as_str(), Some(443)),
    };
    let host = host.trim_end_matches('.');
    match port {
        Some(443) => host.to_string(),
        Some(port) => format!("{host}:{port}"),
        None => rest.clone(),
    }
}

/// The bounded client as production builds it (https only), for its tests.
#[cfg(test)]
fn remote_http_client() -> anyhow::Result<reqwest::Client> {
    Ok(remote_http_builder().https_only(true).build()?)
}

/// The bounded client's settings, but https_only (ClientPair::build's `tune`).
/// Per-step time limits only: a connect may take CONNECT_TIMEOUT and each read
/// READ_TIMEOUT (reqwest's read timeout restarts after every successful read),
/// and there is NO limit on a whole request (REREVIEW-A M3: a total 15 s limit
/// cut slow downloads at 30-45 s with status 200). Since T2 it serves every op
/// but a streamed read: puts, heads, lists, multipart, conditional-get heads.
fn remote_http_builder() -> reqwest::ClientBuilder {
    remote_base_builder().read_timeout(READ_TIMEOUT)
}

/// The streaming client as production builds it (https only), for its tests.
#[cfg(test)]
fn remote_stream_client() -> anyhow::Result<reqwest::Client> {
    Ok(remote_stream_builder().https_only(true).build()?)
}

/// The streaming client's settings, but https_only: the bounded one's without
/// its read timeout -- stream_client::idle_bounded bounds the waits instead,
/// and never counts the reader's own pace (patch 3).
fn remote_stream_builder() -> reqwest::ClientBuilder {
    remote_base_builder()
}

/// What both of a remote bucket's clients share: the connect bound, the pool,
/// no proxy, no compression (object_store turns it off: it breaks
/// Content-Length), and HTTP/1.1 only -- object_store's own default, so the
/// fleet's clients are HTTP/1.1 only too (ClientOptions' http1_only). Over
/// HTTP/2 every read of an endpoint + key would share one connection and its
/// flow-control window: readers that stop pulling (a paused video) would
/// starve every other read of that bucket, and a resume would open its stream
/// on the same starved connection (T6 review 1: shown against a TLS stand-in
/// that offers h2 by ALPN, as Cloudflare's edge does).
fn remote_base_builder() -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .user_agent("cellobjects app/r2-remote")
        .no_proxy()
        .http1_only()
        .connect_timeout(CONNECT_TIMEOUT)
        .pool_idle_timeout(POOL_IDLE)
        .pool_max_idle_per_host(POOL_MAX_IDLE)
        .no_gzip()
        .no_brotli()
        .no_zstd()
        .no_deflate()
}

/// A client for one remote bucket, from its own settings only.
fn open_remote(config: &RemoteConfig) -> anyhow::Result<Bucket> {
    open_remote_with(config, shared_clients(config)?)
}

/// open_remote over the given clients: every op but a streamed read through
/// `clients.bounded`; the streamed reads' store built by
/// Bucket::open_with_sources as patch 3 builds the fleet's (its retry window,
/// then the resume layer), over `clients.streaming`. What still differs from
/// the fleet's streaming client: no DNS address shuffling, idle connections
/// closed after 30 s (the fleet's: 90 s).
fn open_remote_with(config: &RemoteConfig, clients: ClientPair) -> anyhow::Result<Bucket> {
    let mut sources = crate::bucket::CloudSources::isolated();
    sources.s3 = sources
        .s3
        .with_http_connector(crate::stream_client::GivenClient(clients.bounded));
    sources.s3_stream = Some(clients.streaming);
    Bucket::open_with_sources(
        &format!("s3://{}", config.bucket),
        Some(&config.endpoint),
        &config.region,
        Some(crate::bucket::StaticCredentials {
            access_key_id: config.access_key_id.clone(),
            secret_access_key: config.secret_access_key.clone(),
            session_token: None,
        }),
        Some("r2-remote"),
        sources,
    )
}

/// A remote bucket over plain-http clients with the stall bound `idle`, for
/// tests against a loopback stand-in (stream_client's tests).
#[cfg(test)]
pub(crate) fn open_remote_plain_for_test(endpoint: &str, idle: Duration) -> Bucket {
    let config = RemoteConfig {
        binding: "TEST".to_string(),
        endpoint: endpoint.to_string(),
        bucket: "ps-media-test".to_string(),
        region: "auto".to_string(),
        access_key_id: "test".to_string(),
        secret_access_key: "test".to_string(),
    };
    // the production pair, but plain http (the stand-in speaks no TLS)
    open_remote_with(&config, ClientPair::build(|builder| builder, idle).unwrap()).unwrap()
}

// ---- the object record ---------------------------------------------------

/// R2's `httpMetadata`. Five of the six are ordinary HTTP headers that
/// every backend stores as headers, and travel as headers. `cacheExpiry`
/// is not a header anywhere, so it travels in the [`Envelope`] with the
/// rest of the record.
#[derive(Default, Clone, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct HttpMeta {
    #[serde(skip_serializing_if = "Option::is_none")]
    content_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    content_language: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    content_disposition: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    content_encoding: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cache_control: Option<String>,
    /// Milliseconds since the epoch, as R2 spells it.
    #[serde(skip_serializing_if = "Option::is_none")]
    cache_expiry: Option<i64>,
}

/// Everything an R2 object carries that a blob store has no place for.
///
/// A store keeps bytes, five content headers, and a flat map of ASCII
/// user metadata whose key case it is free to fold. R2 keeps that plus
/// case-sensitive `customMetadata` with arbitrary text in it, a
/// `cacheExpiry`, a set of checksums, and a storage class. So the record
/// is written as one JSON value under a single reserved user-metadata
/// name, escaped to ASCII, and the five content headers are *also*
/// written as headers so the stored object is a well-formed object rather
/// than a cellobjects-private encoding.
///
/// An object with no envelope — one this runtime wrote before the record
/// existed, or one another tool put in the bucket — still reads: its user
/// metadata is its `customMetadata`, and its headers are its
/// `httpMetadata`. That is the whole reason the envelope is additive.
#[derive(Default, Clone, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct Envelope {
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) custom: BTreeMap<String, String>,
    pub(crate) http: HttpMeta,
    /// Lowercase algorithm name (`md5`, `sha1`, `sha256`, `sha384`,
    /// `sha512`) to lowercase hex.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) checksums: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) storage_class: Option<String>,
}

impl Envelope {
    /// The record on an object the store answered. The five content
    /// headers come off the response, because they are the object's own
    /// headers and stay right even for an object written by another tool.
    fn read(attributes: &BlobAttributes) -> Self {
        let mut envelope = attributes
            .metadata_value(ENVELOPE)
            .and_then(|value| serde_json::from_str::<Self>(value).ok())
            .unwrap_or_else(|| Self {
                custom: attributes
                    .metadata
                    .iter()
                    .map(|(name, value)| (name.clone(), value.clone()))
                    .collect(),
                ..Self::default()
            });
        envelope.http.content_type = attributes.content_type.clone();
        envelope.http.content_language = attributes.content_language.clone();
        envelope.http.content_disposition = attributes.content_disposition.clone();
        envelope.http.content_encoding = attributes.content_encoding.clone();
        envelope.http.cache_control = attributes.cache_control.clone();
        envelope
    }

    /// The store-side attributes that carry this record.
    pub(crate) fn write(&self) -> BlobAttributes {
        BlobAttributes {
            content_type: self.http.content_type.clone(),
            content_language: self.http.content_language.clone(),
            content_disposition: self.http.content_disposition.clone(),
            content_encoding: self.http.content_encoding.clone(),
            cache_control: self.http.cache_control.clone(),
            metadata: vec![(ENVELOPE.to_string(), ascii_json(self))],
        }
    }
}

/// A JSON value with every non-ASCII character escaped. User metadata is
/// an HTTP header on all three backends and only US-ASCII survives the
/// trip; JSON's `\u` escapes make that lossless rather than lossy.
fn ascii_json<T: Serialize>(value: &T) -> String {
    let json = serde_json::to_string(value).unwrap_or_else(|_| "{}".to_string());
    if json.is_ascii() {
        return json;
    }
    // Only string contents can be non-ASCII in JSON, so escaping any such
    // character in place stays valid JSON.
    let mut out = String::with_capacity(json.len());
    for character in json.chars() {
        match character.is_ascii() {
            true => out.push(character),
            false => {
                let mut units = [0u16; 2];
                for unit in character.encode_utf16(&mut units) {
                    out.push_str(&format!("\\u{unit:04x}"));
                }
            }
        }
    }
    out
}

/// One R2 object, in the shape `__makeR2Bucket` turns into an `R2Object`.
/// `range` is present only on the answer to a `get`.
pub(crate) fn object_json(
    key: &str,
    meta: &BlobMeta,
    range: Option<(u64, u64)>,
) -> serde_json::Value {
    let envelope = Envelope::read(&meta.attributes);
    let mut json = serde_json::json!({
        "key": key,
        "size": meta.size,
        // R2 gives every write a version id. A versioned bucket has one;
        // everywhere else the etag names the same thing — the bytes this
        // key held at this moment.
        "version": meta.version.clone().or_else(|| meta.etag.clone()),
        "etag": meta.etag,
        "uploaded": meta.uploaded_ms,
        "http": envelope.http,
        "custom": envelope.custom,
        "checksums": envelope.checksums,
        "storageClass": envelope.storage_class.unwrap_or_else(|| "Standard".to_string()),
    });
    if let Some((offset, length)) = range {
        json["range"] = serde_json::json!({ "offset": offset, "length": length });
    }
    json
}

// ---- requests ------------------------------------------------------------

/// R2's `onlyIf`, already normalized by the harness: the `Headers` form
/// and the `R2Conditional` form arrive here the same way.
#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct Conditional {
    etag_matches: Option<String>,
    etag_does_not_match: Option<String>,
    /// Milliseconds since the epoch.
    uploaded_before: Option<i64>,
    uploaded_after: Option<i64>,
}

impl From<Conditional> for BlobConditions {
    fn from(conditional: Conditional) -> Self {
        Self {
            if_match: conditional.etag_matches,
            if_none_match: conditional.etag_does_not_match,
            uploaded_before_ms: conditional.uploaded_before,
            uploaded_after_ms: conditional.uploaded_after,
        }
    }
}

/// R2's `R2Range`, normalized by the harness to the three fields R2
/// documents. `suffix` wins over the other two, as it does on R2.
#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct Range {
    offset: Option<u64>,
    length: Option<u64>,
    suffix: Option<u64>,
}

impl From<Range> for BlobRange {
    fn from(range: Range) -> Self {
        match (range.suffix, range.offset, range.length) {
            (Some(suffix), _, _) => Self::Suffix(suffix),
            (None, offset, Some(length)) => Self::Bounded {
                offset: offset.unwrap_or(0),
                length,
            },
            (None, Some(offset), None) => Self::From(offset),
            (None, None, None) => Self::Whole,
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct GetRequest {
    pub(crate) range: Option<Range>,
    pub(crate) only_if: Option<Conditional>,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct PutRequest {
    pub(crate) http: HttpMeta,
    pub(crate) custom: BTreeMap<String, String>,
    pub(crate) storage_class: Option<String>,
    only_if: Option<Conditional>,
    /// Algorithm name to the lowercase hex digest the caller asserts.
    /// A mismatch is a refused write, as it is on R2.
    verify: BTreeMap<String, String>,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct ListRequest {
    prefix: String,
    cursor: Option<String>,
    start_after: Option<String>,
    limit: Option<i64>,
    delimiter: Option<String>,
    /// `true` when the caller asked for `httpMetadata` or
    /// `customMetadata`, which a listing does not carry and a head does.
    include: bool,
}

// ---- checksums -----------------------------------------------------------

/// The digests an R2 write computes over its own bytes. R2 always records
/// an md5 for an object written in one request, and records whichever
/// other digests the caller asserted; nothing else is computed, because
/// nothing else would ever be read back.
#[derive(Default)]
struct Digests {
    md5: Option<md5::Md5>,
    sha1: Option<sha1::Sha1>,
    sha256: Option<sha2::Sha256>,
    sha384: Option<sha2::Sha384>,
    sha512: Option<sha2::Sha512>,
}

impl Digests {
    /// `md5` unless this write cannot honestly claim one, plus every
    /// algorithm the caller asserted.
    fn wanted(asserted: &BTreeMap<String, String>, md5: bool) -> Self {
        let has = |name: &str| asserted.contains_key(name);
        Self {
            md5: (md5 || has("md5")).then(md5::Md5::default),
            sha1: has("sha1").then(sha1::Sha1::default),
            sha256: has("sha256").then(sha2::Sha256::default),
            sha384: has("sha384").then(sha2::Sha384::default),
            sha512: has("sha512").then(sha2::Sha512::default),
        }
    }

    fn update(&mut self, bytes: &[u8]) {
        use sha2::Digest as _;
        if let Some(digest) = &mut self.md5 {
            digest.update(bytes);
        }
        if let Some(digest) = &mut self.sha1 {
            digest.update(bytes);
        }
        if let Some(digest) = &mut self.sha256 {
            digest.update(bytes);
        }
        if let Some(digest) = &mut self.sha384 {
            digest.update(bytes);
        }
        if let Some(digest) = &mut self.sha512 {
            digest.update(bytes);
        }
    }

    fn finish(self) -> BTreeMap<String, String> {
        use sha2::Digest as _;
        let mut out = BTreeMap::new();
        let mut take = |name: &str, digest: Option<Vec<u8>>| {
            if let Some(digest) = digest {
                out.insert(name.to_string(), hex(&digest));
            }
        };
        take("md5", self.md5.map(|digest| digest.finalize().to_vec()));
        take("sha1", self.sha1.map(|digest| digest.finalize().to_vec()));
        take(
            "sha256",
            self.sha256.map(|digest| digest.finalize().to_vec()),
        );
        take(
            "sha384",
            self.sha384.map(|digest| digest.finalize().to_vec()),
        );
        take(
            "sha512",
            self.sha512.map(|digest| digest.finalize().to_vec()),
        );
        out
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut out, byte| {
        out.push_str(&format!("{byte:02x}"));
        out
    })
}

/// Check the caller's asserted digests against the computed ones. R2
/// refuses a write whose checksum does not match what arrived, which is
/// the entire point of sending one.
fn verify(
    asserted: &BTreeMap<String, String>,
    computed: &BTreeMap<String, String>,
) -> Result<(), String> {
    for (name, claimed) in asserted {
        let claimed = claimed.trim().to_ascii_lowercase();
        match computed.get(name) {
            Some(actual) if *actual == claimed => {}
            Some(actual) => {
                return Err(format!(
                    "R2 put: the {name} checksum of the body is {actual}, not the {claimed} the \
                     caller asserted"
                ))
            }
            None => {
                return Err(format!(
                    "R2 put: cellobjects cannot check a {name} checksum"
                ))
            }
        }
    }
    Ok(())
}

/// One object's record, or `None` when the key does not exist.
///
/// Shared with `cellobjects r2 head`: an operator and a Worker must not be able
/// to disagree about which key an object lives under, and the answer is
/// only right because both sides scope the key the same way.
pub(crate) async fn head(bucket_name: &str, key: &str) -> Result<Option<BlobMeta>, String> {
    // Every op below asks
    // target() for the bucket and key scope instead of store() + blob_key(),
    // and a remote bucket's failures reach the Worker short (Target::error).
    let to = target(bucket_name).await?;
    to.store
        .head_blob(&format!("{}{key}", to.scope))
        .await
        .map_err(|error| to.error(error))
}

/// One conditional read, with the body still on the wire.
///
/// Shared with `cellobjects r2 get`, which drains the body to stdout instead of
/// handing it to an isolate.
///
/// Through the bucket's
/// streaming client, so a client that reads slowly gets the whole object;
/// only a stalled upstream ends the body early.
pub(crate) async fn read(
    bucket_name: &str,
    key: &str,
    range: BlobRange,
    conditions: &BlobConditions,
) -> Result<BlobRead, String> {
    let to = target(bucket_name).await?;
    let read = to
        .store
        .get_blob_streamed(&format!("{}{key}", to.scope), range, conditions)
        .await
        .map_err(|error| to.error(error))?;
    Ok(match (read, to.remote) {
        (BlobRead::Hit(mut blob), Some(remote)) => {
            blob.body = short_body(blob.body, remote);
            BlobRead::Hit(blob)
        }
        (read, _) => read,
    })
}

/// A remote bucket's body that fails mid-way reaches
/// the Worker short too, like every other failure of that bucket (its own
/// error text names the endpoint and the key: T6 review 2); the node log has
/// the chain, at most once per binding per LOG_EVERY_MS.
fn short_body(
    body: futures_util::stream::BoxStream<'static, Result<Vec<u8>, String>>,
    remote: Arc<Remote>,
) -> futures_util::stream::BoxStream<'static, Result<Vec<u8>, String>> {
    body.map(move |chunk| chunk.map_err(|error| remote.failed(&error)))
        .boxed()
}

/// Remove every named key. Shared with `cellobjects r2 delete`.
pub(crate) async fn delete(bucket_name: &str, keys: &[String]) -> Result<(), String> {
    let to = target(bucket_name).await?;
    let (store, scope) = (&to.store, &to.scope);
    let keys = keys
        .iter()
        .map(|key| format!("{scope}{key}"))
        .collect::<Vec<_>>();
    // `delete_blobs` reports what went; anything left is a failure the
    // caller must see, because R2's delete either applies or throws.
    let gone = store.delete_blobs(&keys).await;
    if gone != keys.len() {
        return Err(format!(
            "R2 delete removed {gone} of {} keys; the rest failed",
            keys.len()
        ));
    }
    Ok(())
}

/// One listing page, in the shape `__makeR2Bucket` turns into an
/// `R2Objects`. `request_json` is R2's `R2ListOptions`, normalized by the
/// harness.
///
/// Shared with `cellobjects r2 list`, so an operator's listing applies the same
/// prefix scoping, the same cursor rule, and the same page bound as a
/// Worker's.
pub(crate) async fn list(
    bucket_name: &str,
    request_json: &str,
) -> Result<serde_json::Value, String> {
    let request = serde_json::from_str::<ListRequest>(request_json)
        .map_err(|error| format!("invalid R2 list options: {error}"))?;
    let to = target(bucket_name).await?;
    let (store, scope) = (&to.store, &to.scope);
    let limit = match request.limit.unwrap_or(0) {
        limit if limit > 0 => (limit as usize).min(LIST_LIMIT),
        _ => LIST_LIMIT,
    };
    let scoped = format!("{scope}{}", request.prefix);
    // R2 resumes from the cursor when it has one and ignores
    // `startAfter`, which is the same knob for a first page.
    let after = request
        .cursor
        .filter(|cursor| !cursor.is_empty())
        .or(request.start_after)
        .filter(|after| !after.is_empty())
        .map(|after| format!("{scope}{after}"));
    let page = store
        .list_page(
            &scoped,
            after.as_deref(),
            limit,
            request.delimiter.as_deref(),
        )
        .await
        .map_err(|error| to.error(error))?;
    // The binding's key space is the caller's: strip the reserved
    // prefix back off, so a listed key is one the caller can `get`.
    let strip = scope.clone();
    let unscope = |key: &str| key.strip_prefix(&strip).unwrap_or(key).to_string();
    // A listing carries no metadata on any object store; `include` is
    // R2 saying it is worth one head per object to have it, and those
    // heads go out together rather than one after another.
    let objects = match request.include {
        false => page
            .objects
            .iter()
            .map(|entry| {
                let meta = BlobMeta {
                    size: entry.size,
                    etag: entry.etag.clone(),
                    version: entry.version.clone(),
                    cas: None,
                    uploaded_ms: entry.uploaded_ms,
                    attributes: BlobAttributes::default(),
                };
                object_json(&unscope(&entry.key), &meta, None)
            })
            .collect::<Vec<_>>(),
        true => {
            let keys = page
                .objects
                .iter()
                .map(|entry| entry.key.clone())
                .collect::<Vec<_>>();
            let to = &to;
            let heads =
                futures_util::stream::iter(keys)
                    .map(|key| async move {
                        store.head_blob(&key).await.map_err(|error| to.error(error))
                    })
                    .buffered(LIST_HEADS)
                    .collect::<Vec<_>>()
                    .await;
            let mut objects = Vec::with_capacity(heads.len());
            for (entry, head) in page.objects.iter().zip(heads) {
                // A key deleted between the listing and the head is one
                // R2 would not have listed either.
                if let Some(meta) = head? {
                    objects.push(object_json(&unscope(&entry.key), &meta, None));
                }
            }
            objects
        }
    };
    Ok(serde_json::json!({
        "objects": objects,
        "prefixes": page.prefixes.iter().map(|prefix| unscope(prefix)).collect::<Vec<_>>(),
        "truncated": page.truncated,
        "cursor": page.cursor.as_deref().map(unscope),
    }))
}

/// Write `body` under `key`, honoring the request's conditions and
/// checksums. The single-request path: a caller that handed R2 a buffer
/// gets one PUT, and one md5 R2 would also have computed.
pub(crate) async fn put_once(
    bucket_name: String,
    key: String,
    body: Vec<u8>,
    request: PutRequest,
) -> Result<String, String> {
    let mut digests = Digests::wanted(&request.verify, true);
    digests.update(&body);
    let checksums = digests.finish();
    verify(&request.verify, &checksums)?;
    let envelope = Envelope {
        custom: request.custom,
        http: request.http,
        checksums,
        storage_class: request.storage_class,
    };
    let conditions = BlobConditions::from(request.only_if.unwrap_or_default());
    let to = target(&bucket_name).await?;
    let meta = to
        .store
        .put_blob(
            &format!("{}{key}", to.scope),
            body.into(),
            &envelope.write(),
            &conditions,
        )
        .await
        .map_err(|error| to.error(error))?;
    Ok(match meta {
        // R2 answers a refused precondition with `null`, not a throw.
        None => serde_json::json!({ "stored": false }).to_string(),
        Some(meta) => serde_json::json!({
            "stored": true,
            "object": object_json(&key, &meta, None),
        })
        .to_string(),
    })
}

/// A `put` whose body is a `ReadableStream`: the isolate hands over one
/// chunk at a time and the host decides, at the first part boundary,
/// whether this is one request or a multipart upload.
pub(crate) struct PutStream {
    bucket_name: String,
    key: String,
    request: PutRequest,
    digests: Digests,
    /// Bytes not yet handed to the store.
    buffered: Vec<u8>,
    size: u64,
    /// Open once the body outgrew a single request.
    pub(crate) upload: Option<Box<dyn MultipartUpload>>,
    pub(crate) touched: Instant,
}

/// Open a streaming write. `request_json` is R2's `R2PutOptions`,
/// normalized by the harness.
///
/// This is the one constructor, so `cellobjects r2 put` and a Worker's
/// `env.BUCKET.put()` cannot store a different record for the same input:
/// the checksum set, the envelope, and the single-request/multipart choice
/// are all decided here and in [`PutStream::finish`].
// The idle stamp only ages an abandoned write out; it never orders host
// work, so it stays on the ambient clock outside the execution domain.
// `allow`, not `expect`: Linux clippy does not report this call, so an
// expectation that macOS fulfills fails the public release build.
#[allow(
    clippy::disallowed_methods,
    reason = "the idle stamp ages an abandoned write out and orders no host work"
)]
pub(crate) async fn open_put(
    bucket_name: String,
    key: String,
    request_json: &str,
) -> Result<PutStream, String> {
    let request = serde_json::from_str::<PutRequest>(request_json)
        .map_err(|error| format!("invalid R2 put options: {error}"))?;
    // Fail before a byte moves if there is no bucket at all.
    target(&bucket_name).await?;
    let digests = Digests::wanted(&request.verify, true);
    Ok(PutStream {
        bucket_name,
        key,
        request,
        digests,
        buffered: Vec::new(),
        size: 0,
        upload: None,
        touched: Instant::now(),
    })
}

impl PutStream {
    /// Take in one chunk, handing the store every whole part it makes.
    pub(crate) async fn push(&mut self, chunk: Vec<u8>) -> Result<(), String> {
        self.digests.update(&chunk);
        self.size += chunk.len() as u64;
        self.buffered.extend_from_slice(&chunk);
        while self.buffered.len() > STREAM_PART {
            let part = self.buffered.drain(..STREAM_PART).collect::<Vec<_>>();
            self.part(part).await?;
        }
        Ok(())
    }

    /// Hand one whole part to the store, opening the upload if this is the
    /// first.
    async fn part(&mut self, bytes: Vec<u8>) -> Result<(), String> {
        if self.upload.is_none() {
            // A precondition is checked against the version a write is
            // about to replace, and a multipart completion takes none. A
            // small streamed body still goes out as one conditional
            // request; this one has outgrown that.
            if self.request.only_if.is_some() {
                return Err(format!(
                    "R2 put of {}: cellobjects cannot apply `onlyIf` to a streamed body larger than \
                     {STREAM_PART} bytes, because it is written as a multipart upload and a \
                     multipart completion takes no precondition",
                    self.key
                ));
            }
            // The record is fixed when the upload opens, so it can only
            // carry checksums already known: the ones the caller asserted,
            // which the completion refuses to apply if the bytes disagree.
            // A computed md5 is not one of them, and R2's multipart
            // objects do not carry one either.
            if !self.request.verify.contains_key("md5") {
                self.digests.md5 = None;
            }
            let to = target(&self.bucket_name).await?;
            self.upload = Some(
                to.store
                    .begin_multipart(
                        &format!("{}{}", to.scope, self.key),
                        &self.envelope().write(),
                    )
                    .await
                    .map_err(|error| to.error(error))?,
            );
        }
        let upload = self.upload.as_mut().expect("just opened");
        upload
            .put_part(bytes.into())
            .await
            .map_err(|error| r2_error(&self.bucket_name, &format!("R2 put of {}", self.key), error))
    }

    /// Close the stream out: one request if nothing was ever parted off,
    /// the multipart completion otherwise.
    pub(crate) async fn finish(&mut self) -> Result<String, String> {
        let Some(mut upload) = self.upload.take() else {
            return put_once(
                std::mem::take(&mut self.bucket_name),
                std::mem::take(&mut self.key),
                std::mem::take(&mut self.buffered),
                std::mem::take(&mut self.request),
            )
            .await;
        };
        let mut failed = None;
        if !self.buffered.is_empty() {
            let last = std::mem::take(&mut self.buffered);
            if let Err(error) = upload.put_part(last.into()).await {
                failed = Some(r2_error(
                    &self.bucket_name,
                    &format!("R2 put of {}", self.key),
                    error,
                ));
            }
        }
        let computed = std::mem::take(&mut self.digests).finish();
        if failed.is_none() {
            failed = verify(&self.request.verify, &computed).err();
        }
        // A body that did not match what the caller asserted is not
        // written at all, so the parts already on the store go away.
        if let Some(error) = failed {
            if let Err(error) = upload.abort().await {
                tracing::warn!(%error, key = self.key, "refused R2 write could not be aborted");
            }
            return Err(error);
        }
        let result = upload.complete().await.map_err(|error| {
            r2_error(&self.bucket_name, &format!("R2 put of {}", self.key), error)
        })?;
        let meta = BlobMeta {
            size: self.size,
            etag: result.e_tag.clone(),
            version: result.version,
            cas: None,
            uploaded_ms: asyncrt::wall_ms(),
            // The record the object actually carries, which is the one
            // written when the upload opened.
            attributes: self.envelope().write(),
        };
        Ok(serde_json::json!({
            "stored": true,
            "object": object_json(&self.key, &meta, None),
        })
        .to_string())
    }

    /// The record a multipart-sized body is stored with.
    fn envelope(&self) -> Envelope {
        Envelope {
            custom: self.request.custom.clone(),
            http: self.request.http.clone(),
            checksums: self.request.verify.clone(),
            storage_class: self.request.storage_class.clone(),
        }
    }
}

/// The open writes, by host id.
///
/// The inner lock is asynchronous because the work it guards is: a Worker
/// may have several calls against one write in flight, and they have to
/// queue behind each other rather than find the entry missing. The outer
/// lock only ever guards the map.
pub(crate) type Open<T> = std::sync::Mutex<HashMap<u64, Arc<tokio::sync::Mutex<T>>>>;

static PUTS: OnceLock<Open<PutStream>> = OnceLock::new();

pub(crate) fn puts() -> &'static Open<PutStream> {
    PUTS.get_or_init(|| std::sync::Mutex::new(HashMap::new()))
}

/// The registry and the
/// client table are process-wide: each test uses its own binding names and
/// endpoints (its own listener ports).
#[cfg(test)]
pub(crate) mod r2_remote_tests {
    use super::*;
    use serde_json::json;
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// The node's host runtime (asyncrt's clock and timeouts), once per test
    /// binary (set_host_handle runs once per process): every test of the
    /// crate that needs it calls this one.
    pub(crate) fn run<F: std::future::Future>(test: F) -> F::Output {
        static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
        let runtime = RUNTIME.get_or_init(|| {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(4)
                .enable_all()
                .build()
                .unwrap();
            crate::asyncrt::set_host_handle(runtime.handle().clone());
            runtime
        });
        runtime.block_on(test)
    }

    /// The fleet bucket for the fallback path: a local store, once.
    fn fleet() -> &'static Bucket {
        static DIR: OnceLock<tempfile::TempDir> = OnceLock::new();
        DIR.get_or_init(|| {
            let dir = tempfile::tempdir().unwrap();
            crate::host_channels::set_r2_store(
                Bucket::open_dev(&dir.path().join("fleet.sqlite3")).unwrap(),
            );
            dir
        });
        store().unwrap()
    }

    /// A TCP server that accepts and holds every connection and answers
    /// nothing (a TLS handshake never completes): (port, accepted count).
    fn silent_server() -> (u16, Arc<AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let accepted = Arc::new(AtomicUsize::new(0));
        let count = accepted.clone();
        std::thread::spawn(move || {
            let mut held = Vec::new();
            for stream in listener.incoming() {
                count.fetch_add(1, Ordering::SeqCst);
                held.push(stream);
            }
        });
        (port, accepted)
    }

    fn config(binding: &str, endpoint: &str, bucket: &str) -> RemoteConfig {
        RemoteConfig {
            binding: binding.to_string(),
            endpoint: endpoint.to_string(),
            bucket: bucket.to_string(),
            region: "auto".to_string(),
            access_key_id: "kid".to_string(),
            secret_access_key: "secret".to_string(),
        }
    }

    fn registered(name: &str) -> RemoteConfig {
        let index = name
            .strip_prefix(REMOTE_NAME_PREFIX)
            .unwrap()
            .parse::<usize>()
            .unwrap();
        unpoison(remotes().lock())[index].config.clone()
    }

    fn refusal(name: &str) -> String {
        match run(target(name)) {
            Ok(_) => panic!("{name}: served"),
            Err(error) => error,
        }
    }

    // ---- valid_r2_bucket ----

    #[test]
    fn r2_bucket_name_normal() {
        let longest = "a".repeat(63);
        for name in [
            "media-bucket",
            "abc",
            "0ab",
            "a--b",
            "xn--bcher-kva",
            longest.as_str(),
        ] {
            assert!(valid_r2_bucket(name), "{name:?}");
        }
    }

    #[test]
    fn r2_bucket_name_weird() {
        let too_long = "a".repeat(64);
        for name in [
            "",
            "ab",
            too_long.as_str(),
            "-abc",
            "abc-",
            "Abc",
            "a_bc",
            "a.bc",
            "abç",
            "a/bc",
            "a bc",
            "ab\0",
            "{name}x",
            "１２３",
            "abc\n",
        ] {
            assert!(!valid_r2_bucket(name), "{name:?}");
        }
    }

    // ---- RemoteConfig::from_manifest (REVIEW-A F2: keys only from the deployment) ----

    fn manifest_binding(endpoint: &str) -> serde_json::Value {
        json!({ "type": "r2_remote_bucket", "name": "MB__T", "endpoint": endpoint, "bucket": "ps-media-t", "region": "auto" })
    }

    fn vars(id: &str, secret: &str) -> Vec<(String, String)> {
        let (id_var, secret_var) = credential_vars("MB__T");
        vec![
            (id_var, id.to_string()),
            (secret_var, secret.to_string()),
            ("OTHER".into(), "x".into()),
        ]
    }

    #[test]
    fn from_manifest_normal() {
        let config = RemoteConfig::from_manifest(
            &manifest_binding("https://acct.example"),
            &vars("kid", "sec"),
        )
        .unwrap();
        assert_eq!(
            (
                config.binding.as_str(),
                config.endpoint.as_str(),
                config.bucket.as_str(),
                config.region.as_str()
            ),
            ("MB__T", "https://acct.example", "ps-media-t", "auto")
        );
        assert_eq!(
            (
                config.access_key_id.as_str(),
                config.secret_access_key.as_str()
            ),
            ("kid", "sec")
        );
        assert_eq!(
            credential_vars("MB__T"),
            (
                "CELLOBJECTS_R2__MB__T__ACCESS_KEY_ID".into(),
                "CELLOBJECTS_R2__MB__T__SECRET_ACCESS_KEY".into()
            )
        );
    }

    #[test]
    fn from_manifest_weird() {
        let ok = manifest_binding("https://acct.example");
        let err = |binding: &serde_json::Value, vars: &[(String, String)]| {
            match RemoteConfig::from_manifest(binding, vars) {
                Ok(_) => panic!("accepted {binding}"),
                Err(error) => error,
            }
        };
        assert!(err(&ok, &[]).contains("no var CELLOBJECTS_R2__MB__T__ACCESS_KEY_ID"));
        assert!(
            err(&ok, &vars("kid", "")).contains("no var CELLOBJECTS_R2__MB__T__SECRET_ACCESS_KEY")
        );
        assert!(err(&ok, &vars("", "sec")).contains("ACCESS_KEY_ID"));
        assert!(
            err(&manifest_binding("http://acct.example"), &vars("k", "s")).contains("not https")
        );
        assert!(
            err(&manifest_binding("https://acct.example/x"), &vars("k", "s")).contains("not https")
        );
        let mut bad = ok.clone();
        bad["bucket"] = json!("PS_MEDIA");
        assert!(err(&bad, &vars("k", "s")).contains("not an R2 bucket name"));
        let mut nameless = ok.clone();
        nameless.as_object_mut().unwrap().remove("name");
        assert!(err(&nameless, &vars("k", "s")).contains("has no name"));
        // a var of another binding is not this binding's key
        let (other_id, other_secret) = credential_vars("MB__OTHER");
        assert!(err(&ok, &[(other_id, "k".into()), (other_secret, "s".into())]).contains("no var"));
    }

    #[test]
    fn from_manifest_never_reads_the_node_environment() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "r2_store::r2_remote_tests::environment_probe",
                "--ignored",
            ])
            .env("CELLOBJECTS_R2__MB__T__ACCESS_KEY_ID", "from-the-node")
            .env("CELLOBJECTS_R2__MB__T__SECRET_ACCESS_KEY", "from-the-node")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout}{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[test]
    #[ignore = "run by from_manifest_never_reads_the_node_environment, with the key vars in its environment"]
    fn environment_probe() {
        assert_eq!(
            std::env::var("CELLOBJECTS_R2__MB__T__ACCESS_KEY_ID").as_deref(),
            Ok("from-the-node")
        );
        let error = RemoteConfig::from_manifest(&manifest_binding("https://acct.example"), &[])
            .err()
            .unwrap();
        assert!(error.contains("the deployment has no var"), "{error}");
    }

    // ---- register_remote and target (REVIEW-A F1) ----

    #[test]
    fn register_same_settings_same_name() {
        let name = register_remote(config("REG_A", "https://reg-a.example", "ps-media-a"));
        assert!(name.starts_with(REMOTE_NAME_PREFIX));
        assert_eq!(
            register_remote(config("REG_A", "https://reg-a.example", "ps-media-a")),
            name
        );
        assert_eq!(registered(&name).bucket, "ps-media-a");
    }

    #[test]
    fn a_later_registration_never_changes_an_earlier_name() {
        // v1 serving; a v2 deploy (that may then fail) registers new settings
        // for the same binding: v1's name still means v1's bucket and key.
        let v1 = register_remote(config("REG_F1", "https://reg-f1.example", "ps-media-v1"));
        let mut changed = config("REG_F1", "https://reg-f1.example", "ps-media-v2");
        let v2 = register_remote(changed.clone());
        changed.access_key_id = "another".into();
        let v3 = register_remote(changed);
        let v4 = register_remote(config("REG_F1", "https://other.example", "ps-media-v1"));
        assert!(v1 != v2 && v2 != v3 && v3 != v4 && v1 != v4);
        assert_eq!(registered(&v1).bucket, "ps-media-v1");
        assert_eq!(registered(&v1).endpoint, "https://reg-f1.example");
        assert_eq!(registered(&v1).access_key_id, "kid");
        assert_eq!(registered(&v2).bucket, "ps-media-v2");
        // and back to v1's settings: v1's name again, not a new one
        assert_eq!(
            register_remote(config("REG_F1", "https://reg-f1.example", "ps-media-v1")),
            v1
        );
    }

    #[test]
    fn target_fleet_names_as_upstream() {
        let fleet = fleet();
        let to = run(target("t-plain")).unwrap();
        assert_eq!(
            (to.store.name.as_str(), to.scope.as_str()),
            (fleet.name.as_str(), "r2/t-plain/")
        );
        assert_eq!(to.error("as is"), "as is");
    }

    #[test]
    fn target_weird_remote_names_are_never_the_fleet() {
        fleet();
        for name in [
            "@remote/",
            "@remote/x",
            "@remote/01",
            "@remote/+1",
            "@remote/-1",
            "@remote/99999999",
            "@remote/0/../a",
            "@remote/ 0",
            "@remote/0 ",
        ] {
            let error = refusal(name);
            assert!(
                error.contains("is not registered on this node"),
                "{name}: {error}"
            );
        }
    }

    // ---- the first-use proof (REVIEW-A F4) ----

    #[test]
    fn proof_runs_once_at_a_time_and_a_failure_is_remembered() {
        let (port, accepted) = silent_server();
        let name = register_remote(config(
            "PROOF_SILENT",
            &format!("https://127.0.0.1:{port}"),
            "ps-media-silent",
        ));
        // 20 requests at once: ONE proof (one connection), all refused
        let errors = run(async {
            let calls = (0..20).map(|_| target(&name));
            futures_util::future::join_all(calls).await
        });
        assert!(errors.iter().all(Result::is_err));
        assert_eq!(accepted.load(Ordering::SeqCst), 1);
        let error = errors.into_iter().next().unwrap().err().unwrap();
        assert!(
            error.contains("PROOF_SILENT") && error.contains("timeout"),
            "{error}"
        );
        // right away: the remembered failure, no new connection
        for _ in 0..5 {
            assert_eq!(refusal(&name), error);
        }
        assert_eq!(accepted.load(Ordering::SeqCst), 1);
        // after the backoff: one more proof
        std::thread::sleep(Duration::from_millis(RETRY_FIRST_MS + 100));
        assert!(refusal(&name).contains("timeout"));
        assert_eq!(accepted.load(Ordering::SeqCst), 2);
        // and the backoff doubled: still remembered after the first wait
        std::thread::sleep(Duration::from_millis(RETRY_FIRST_MS + 100));
        refusal(&name);
        assert_eq!(accepted.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn proof_of_a_closed_port_is_short_and_names_no_endpoint() {
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port(); // closed again
        let name = register_remote(config(
            "PROOF_CLOSED",
            &format!("https://127.0.0.1:{port}"),
            "ps-media-closed",
        ));
        let error = refusal(&name);
        assert!(
            error.contains("PROOF_CLOSED") && error.contains("cannot connect"),
            "{error}"
        );
        assert!(
            !error.contains("127.0.0.1")
                && !error.contains(&port.to_string())
                && error.len() <= ERROR_TEXT_MAX,
            "{error}"
        );
    }

    // ---- one client per endpoint + key (K-B8) ----

    #[test]
    fn one_client_per_endpoint_and_key() {
        let mine = |endpoint: &str| {
            unpoison(clients().lock())
                .keys()
                .filter(|(e, _, _)| *e == account(endpoint))
                .count()
        };
        let endpoint = "https://pool-test.example";
        for bucket in ["ps-media-p1", "ps-media-p2", "ps-media-p3"] {
            open_remote(&config("POOL", endpoint, bucket)).unwrap();
        }
        open_remote(&config("POOL", "HTTPS://POOL-TEST.EXAMPLE/", "ps-media-p4")).unwrap();
        assert_eq!(mine(endpoint), 1);
        let mut other_key = config("POOL", endpoint, "ps-media-p5");
        other_key.access_key_id = "another".into();
        open_remote(&other_key).unwrap();
        let mut other_secret = config("POOL", endpoint, "ps-media-p6");
        other_secret.secret_access_key = "another".into();
        open_remote(&other_secret).unwrap();
        assert_eq!(mine(endpoint), 3);
        open_remote(&config(
            "POOL",
            "https://pool-test-2.example",
            "ps-media-p1",
        ))
        .unwrap();
        assert_eq!(mine("https://pool-test-2.example"), 1);
    }

    #[test]
    fn a_remote_bucket_streams_through_a_store_of_its_own() {
        // T2: no longer the bounded store (it lacked patch 3's transport); the
        // streamed reads' behaviour through a remote bucket is tested against
        // the loopback stand-in in stream_client/tests.rs ("remote bucket").
        let bucket = open_remote(&config(
            "STREAMS",
            "https://streams.example",
            "ps-media-streams",
        ))
        .unwrap();
        assert!(!Arc::ptr_eq(&bucket.store, &bucket.stream_store));
        assert!(!Arc::ptr_eq(&bucket.cas_store, &bucket.stream_store));
    }

    // ---- no proxy (REVIEW-A F5) ----

    #[test]
    fn the_remote_client_ignores_proxy_settings() {
        let (proxy, _) = silent_server();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "r2_store::r2_remote_tests::proxy_probe",
                "--ignored",
            ])
            .env("HTTPS_PROXY", format!("http://127.0.0.1:{proxy}"))
            .env("HTTP_PROXY", format!("http://127.0.0.1:{proxy}"))
            .env("ALL_PROXY", format!("http://127.0.0.1:{proxy}"))
            .env("https_proxy", format!("http://127.0.0.1:{proxy}"))
            .env("PROXY_PORT", proxy.to_string())
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout}{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[test]
    #[ignore = "run by the_remote_client_ignores_proxy_settings, with proxy variables set"]
    fn proxy_probe() {
        let proxy = std::env::var("PROXY_PORT").unwrap().parse::<u16>().unwrap();
        let (target_port, target_accepted) = silent_server();
        // both of a remote bucket's clients (T2 added the streaming one)
        for client in [
            remote_http_client().unwrap(),
            remote_stream_client().unwrap(),
        ] {
            let _ = run(async {
                crate::asyncrt::timeout(
                    Duration::from_millis(500),
                    client
                        .get(format!("https://127.0.0.1:{target_port}/x"))
                        .send(),
                )
                .await
            });
        }
        // each request went to the endpoint itself (its TLS never completed),
        // and nothing to the proxy, whose own server counts in the parent
        assert_eq!(target_accepted.load(Ordering::SeqCst), 2);
        assert!(std::net::TcpStream::connect(("127.0.0.1", proxy)).is_ok()); // the proxy was up
    }

    // ---- what a Worker sees (REVIEW-A F11) ----

    #[test]
    fn short_error_normal() {
        let body = "Generic S3 error: Error performing list request: Error performing GET https://acct.r2.example/ps-media-x?list-type=2 - Server returned non-2xx status code: 404 Not Found: <?xml version=\"1.0\"?><Error><Code>NoSuchBucket</Code><Message>The specified bucket does not exist</Message><BucketName>ps-media-x</BucketName></Error>";
        assert_eq!(
            short_error("MB__X", body),
            "R2 bucket MB__X: NoSuchBucket (details in the node log)"
        );
    }

    #[test]
    fn short_error_weird() {
        assert_eq!(
            short_error("B", ""),
            "R2 bucket B: unavailable (details in the node log)"
        );
        assert!(short_error("B", "no answer within 400 ms").contains(": timeout"));
        assert!(
            short_error("B", "error sending request: client error (Connect)")
                .contains("cannot connect")
        );
        assert!(short_error("B", "invalid peer certificate: UnknownIssuer").contains("TLS failure"));
        // a code with odd characters is not trusted as one
        assert!(short_error("B", "<Code>No Such</Code>").contains("unavailable"));
        assert!(short_error("B", "<Code></Code>").contains("unavailable"));
        assert!(short_error("B", "<Code>AccessDenied").contains("unavailable"));
        // a huge body with a code: the code only; a huge binding name: cut
        let huge = format!(
            "{}<Code>AccessDenied</Code>{}",
            "x".repeat(100_000),
            "y".repeat(100_000)
        );
        assert_eq!(
            short_error("B", &huge),
            "R2 bucket B: AccessDenied (details in the node log)"
        );
        let long = "Ä".repeat(300);
        let text = short_error(&long, "x");
        assert!(text.len() <= ERROR_TEXT_MAX && text.starts_with("R2 bucket Ä"));
        assert!(
            !short_error("B", "https://acct.example:443/ps-media-x?x-id=PutObject")
                .contains("acct")
        );
    }

    // ---- the node log for an op's failure (REREVIEW-A M1, L1) ----

    /// Everything the node logs on this thread while `f` runs.
    fn logged<T>(f: impl FnOnce() -> T) -> (T, String) {
        #[derive(Clone, Default)]
        struct Captured(Arc<std::sync::Mutex<Vec<u8>>>);
        impl std::io::Write for Captured {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Captured {
            type Writer = Captured;
            fn make_writer(&'a self) -> Captured {
                self.clone()
            }
        }
        let captured = Captured::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(captured.clone())
            .with_ansi(false)
            .finish();
        let out = tracing::subscriber::with_default(subscriber, f);
        let text = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
        (out, text)
    }

    /// An op's error as bucket.rs makes it: the S3 answer inside, the
    /// op's own words outside (so Display shows only "head s3://...").
    fn op_error(code: &str) -> anyhow::Error {
        anyhow::Error::new(object_store::Error::Generic {
            store: "S3",
            source: format!(
                "Error performing HEAD https://m1.example/ps-media-m1/k - Server returned \
                 non-2xx status code: 403 Forbidden: <Error><Code>{code}</Code></Error>"
            )
            .into(),
        })
        .context("head s3://ps-media-m1/k")
    }

    fn op_lines(log: &str) -> usize {
        log.matches("R2 remote bucket op failed").count()
    }

    #[test]
    fn an_op_failure_keeps_the_s3_code_and_logs_the_chain_once_a_window() {
        run(async {}); // the node clock
        let name = register_remote(config("OPS_M1", "https://m1.example", "ps-media-m1"));
        let to = Target {
            store: fleet().clone(),
            scope: String::new(),
            remote: remote_of(&name),
        };
        // what made it "unavailable" before: Display is the outer context only
        assert_eq!(
            op_error("AccessDenied").to_string(),
            "head s3://ps-media-m1/k"
        );
        // 50 failures at once: each says the code, ONE log line with the chain
        let (texts, log) = logged(|| {
            (0..50)
                .map(|_| to.error(op_error("AccessDenied")))
                .collect::<Vec<_>>()
        });
        for text in &texts {
            assert_eq!(
                text,
                "R2 bucket OPS_M1: AccessDenied (details in the node log)"
            );
        }
        assert_eq!(op_lines(&log), 1, "{log}");
        for part in [
            "OPS_M1",
            "ps-media-m1",
            "head s3://ps-media-m1/k",
            "<Code>AccessDenied</Code>",
            "403 Forbidden",
        ] {
            assert!(log.contains(part), "{part}: {log}");
        }
        // another binding failing in the same window has its own line
        let other = register_remote(config("OPS_M1B", "https://m1.example", "ps-media-m1b"));
        let (_, log) = logged(|| r2_error(&other, "R2 put of k", op_error("NoSuchBucket")));
        assert_eq!(op_lines(&log), 1, "{log}");
        // the next window: one more line, then quiet again
        std::thread::sleep(Duration::from_millis(LOG_EVERY_MS + 100));
        let (text, log) = logged(|| {
            to.error(op_error("SlowDown"));
            to.error(op_error("SlowDown"))
        });
        assert_eq!(text, "R2 bucket OPS_M1: SlowDown (details in the node log)");
        assert_eq!(op_lines(&log), 1, "{log}");
        // the fleet binding: upstream's text, no line
        let fleet_to = Target {
            store: fleet().clone(),
            scope: String::new(),
            remote: None,
        };
        let (text, log) = logged(|| fleet_to.error(op_error("AccessDenied")));
        assert_eq!(text, "head s3://ps-media-m1/k");
        assert_eq!(op_lines(&log), 0, "{log}");
    }

    #[test]
    fn many_threads_failing_at_once_log_one_line() {
        run(async {});
        let name = register_remote(config("OPS_M1T", "https://m1t.example", "ps-media-m1t"));
        let remote = remote_of(&name).unwrap();
        let (_, log) = logged(|| {
            // the threads log to their own (absent) subscriber; this thread
            // proves the window is shared: it logs nothing after them
            std::thread::scope(|scope| {
                for _ in 0..8 {
                    scope.spawn(|| {
                        for _ in 0..100 {
                            remote.failed("x");
                        }
                    });
                }
            });
            remote.failed("x")
        });
        assert_eq!(op_lines(&log), 0, "{log}");
        assert_ne!(remote.logged_ms.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn r2_error_is_upstream_for_the_fleet_and_short_for_a_remote() {
        run(async {});
        let detail = "Object at location mpx not found: Error performing PUT \
            https://127.0.0.1:9641/ps-media-l1/mpx?partNumber=2&uploadId=u 404 Not Found: \
            <?xml version=\"1.0\"?><Error><Code>NoSuchUpload</Code></Error>";
        assert_eq!(
            r2_error("MEDIA", "R2 multipart part 2 of mpx", detail),
            format!("R2 multipart part 2 of mpx: {detail}")
        );
        let name = register_remote(config("OPS_L1", "https://l1.example", "ps-media-l1"));
        let (text, log) = logged(|| r2_error(&name, "R2 multipart part 2 of mpx", detail));
        assert_eq!(
            text,
            "R2 bucket OPS_L1: NoSuchUpload (details in the node log)"
        );
        assert!(
            log.contains("R2 multipart part 2 of mpx") && log.contains("partNumber=2"),
            "{log}"
        );
        // a streamed put's part, whose error is object_store's own
        let put = object_store::Error::Generic {
            store: "S3",
            source:
                "Error performing PUT https://127.0.0.1:9641/ps-media-l1/streamx?partNumber=2 - 404"
                    .into(),
        };
        let text = r2_error(&name, "R2 put of streamx", put);
        assert!(
            !text.contains("127.0.0.1") && !text.contains("https"),
            "{text}"
        );
        // names that are not a registered remote are never one
        for weird in [
            "@remote/",
            "@remote/01",
            "@remote/x",
            "@remote/99999999999999999999",
            "@remote/-1",
            "@remote/ 1",
            "@remote/4000000",
        ] {
            assert_eq!(r2_error(weird, "c", "e"), "c: e", "{weird}");
        }
    }

    #[test]
    fn a_remote_body_that_fails_mid_way_reaches_the_worker_short() {
        // T6 review 2: a body's own error names the endpoint and the key
        use futures_util::StreamExt as _;
        let name = register_remote(config(
            "BODY_SHORT",
            "https://body.example",
            "ps-media-body",
        ));
        let remote = remote_of(&name).unwrap();
        let detail = "read body s3://ps-media-body/media/big: resume: Generic S3 error: Error performing GET \
            https://acct.r2.cloudflarestorage.com/ps-media-body/media/big in 30 ms - HTTP error: no body bytes \
            for 15 s (at byte 4194304 of 52428800, after 5 resumes)";
        let body =
            futures_util::stream::iter(vec![Ok(vec![1u8; 3]), Err(detail.to_string())]).boxed();
        let items: Vec<Result<Vec<u8>, String>> = run(short_body(body, remote).collect());
        assert_eq!(items[0], Ok(vec![1u8; 3]));
        assert_eq!(
            items[1],
            Err("R2 bucket BODY_SHORT: timeout (details in the node log)".to_string())
        );
    }

    // ---- per-step time limits, none for a whole request (REREVIEW-A M3) ----
    // Since T2 the bounded client serves every op but a streamed read (puts,
    // heads, lists, multipart): these pin its per-step bounds, not downloads.

    /// A plain-http server for one request: after `head` (None: never answer)
    /// it sends `chunks` pieces of 1000 bytes, `gap` apart, then holds the
    /// connection open for `hold`.
    fn body_server(head: Option<usize>, gap: Duration, hold: Duration) -> u16 {
        use std::io::{Read, Write};
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0u8; 4096];
            let _ = stream.read(&mut request);
            if let Some(chunks) = head {
                let total = chunks * 1000;
                let _ = stream.write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
                        total + 1000
                    )
                    .as_bytes(),
                );
                for _ in 0..chunks {
                    if stream.write_all(&[b'x'; 1000]).is_err() {
                        return;
                    }
                    std::thread::sleep(gap);
                }
            }
            std::thread::sleep(hold);
        });
        port
    }

    #[test]
    fn a_slow_but_steady_body_is_never_cut() {
        // 17 s of body, a piece every 100 ms: past the old 15 s TOTAL limit
        // (`.timeout(15 s)`, which cut slow downloads at 30-47 s), far
        // inside the per-read one. The reader also pauses for 2 read
        // timeouts: time it spends not reading is never counted.
        let chunks = 170;
        let port = body_server(
            Some(chunks),
            Duration::from_millis(100),
            Duration::from_secs(1),
        );
        let client = remote_http_builder().build().unwrap();
        let (got, secs) = run(async move {
            let started = asyncrt::mono_ms();
            let mut response = client
                .get(format!("http://127.0.0.1:{port}/big"))
                .send()
                .await
                .unwrap();
            let mut got = 0;
            let mut paused = false;
            while got < chunks * 1000 {
                got += response.chunk().await.unwrap().unwrap().len();
                if !paused && got > chunks * 500 {
                    paused = true;
                    asyncrt::sleep(READ_TIMEOUT * 2).await;
                }
            }
            (got, (asyncrt::mono_ms() - started) as f64 / 1000.0)
        });
        assert_eq!(got, chunks * 1000);
        assert!(secs > 16.0, "{secs}");
    }

    #[test]
    fn a_stalled_body_still_fails_after_one_read_timeout() {
        let port = body_server(Some(1), Duration::ZERO, Duration::from_secs(10));
        let client = remote_http_builder().build().unwrap();
        let (error, waited) = run(async move {
            let mut response = client
                .get(format!("http://127.0.0.1:{port}/stall"))
                .send()
                .await
                .unwrap();
            assert_eq!(response.chunk().await.unwrap().unwrap().len(), 1000);
            let started = asyncrt::mono_ms();
            let error = response.chunk().await.unwrap_err();
            (error, Duration::from_millis(asyncrt::mono_ms() - started))
        });
        assert!(error.is_timeout(), "{error:#}");
        assert!(
            waited >= READ_TIMEOUT && waited < READ_TIMEOUT * 4,
            "{waited:?}"
        );
    }

    #[test]
    fn an_answer_that_never_comes_fails_after_one_read_timeout() {
        let port = body_server(None, Duration::ZERO, Duration::from_secs(10));
        let client = remote_http_builder().build().unwrap();
        let (error, waited) = run(async move {
            let started = asyncrt::mono_ms();
            let error = client
                .get(format!("http://127.0.0.1:{port}/silent"))
                .send()
                .await
                .unwrap_err();
            (error, Duration::from_millis(asyncrt::mono_ms() - started))
        });
        assert!(error.is_timeout(), "{error:#}");
        assert!(
            waited >= READ_TIMEOUT && waited < READ_TIMEOUT * 4,
            "{waited:?}"
        );
    }

    #[test]
    fn the_remote_client_still_refuses_plain_http() {
        let port = body_server(Some(1), Duration::ZERO, Duration::ZERO);
        // both of a remote bucket's clients (T2 added the streaming one)
        for client in [
            remote_http_client().unwrap(),
            remote_stream_client().unwrap(),
        ] {
            let error = run(async move {
                client
                    .get(format!("http://127.0.0.1:{port}/x"))
                    .send()
                    .await
                    .unwrap_err()
            });
            // refused before a byte moves (reqwest: "builder error for url")
            assert!(error.is_builder(), "{error:#}");
        }
    }

    // ---- a proof may take what an op may take (REREVIEW-A L6) ----

    #[test]
    fn a_proof_may_take_what_an_op_may_take() {
        // live: a cold connect plus one read of an op, so a path slow enough
        // to fail every proof also fails the ops (it was 5 s against 3 + 15)
        assert!(PROOF_TIMEOUT_LIVE >= CONNECT_TIMEOUT + READ_TIMEOUT_LIVE);
        // a node whose endpoint is back proves again within one bound
        assert!(RETRY_MAX_MS <= PROOF_TIMEOUT_LIVE.as_millis() as u64);
    }

    // ---- one account, however written (REREVIEW-A L4) ----

    #[test]
    fn account_normal() {
        assert_eq!(
            account("https://acct.r2.cloudflarestorage.com"),
            "acct.r2.cloudflarestorage.com"
        );
        assert_eq!(account("https://127.0.0.1:9641"), "127.0.0.1:9641");
    }

    #[test]
    fn account_weird() {
        let one = account("https://acct.r2.cloudflarestorage.com");
        for same in [
            "https://ACCT.R2.cloudflarestorage.com",
            "https://acct.r2.cloudflarestorage.com/",
            "https://acct.r2.cloudflarestorage.com:443",
            "https://acct.r2.cloudflarestorage.com:443/",
            "https://acct.r2.cloudflarestorage.com:0443",
            "https://acct.r2.cloudflarestorage.com.",
            "https://acct.r2.cloudflarestorage.com.:443",
        ] {
            assert_eq!(account(same), one, "{same}");
        }
        for other in [
            "https://acct.r2.cloudflarestorage.com:8443",
            "https://other.r2.cloudflarestorage.com",
            "https://acct.eu.r2.cloudflarestorage.com",
        ] {
            assert_ne!(account(other), one, "{other}");
        }
        // never panics
        for weird in [
            "",
            ":",
            "https://",
            "https://:443",
            "https://a:b",
            "https://a:99999999999",
            "ä:443",
            "https://[::1]:443",
        ] {
            let _ = account(weird);
        }
    }

    #[test]
    fn short_error_names_object_store_kinds_without_a_code() {
        for (detail, kind) in [
            ("head s3://b/k: The operation lacked the necessary privileges to complete for path k: 403", "AccessDenied"),
            ("list s3://b/: The operation lacked valid authentication credentials for path : 401", "Unauthenticated"),
            ("Request precondition failure for path k: 412", "PreconditionFailed"),
            ("Object at location mpx not found: 404 Not Found", "NotFound"),
            ("read body s3://b/k: error decoding response body: operation timed out", "timeout"),
            // patch 3's stall errors, which a remote bucket's streamed reads give since T2 (T6 review 5)
            ("read s3://b/k: Generic S3 error: HTTP error: no response headers for 15 s", "timeout"),
            ("read body s3://b/k: Generic S3 error: HTTP error: no body bytes for 15 s (at byte 1 of 9, after 5 resumes)", "timeout"),
        ] {
            assert_eq!(short_error("B", detail), format!("R2 bucket B: {kind} (details in the node log)"), "{detail}");
        }
        // an S3 code wins over the kind
        assert!(short_error(
            "B",
            "Object at location k not found: <Code>NoSuchBucket</Code>"
        )
        .contains(": NoSuchBucket"));
    }
}

// ---- over TLS: HTTP/1.1 only, so parked readers starve no other read (T6 review 1) ----
//
// The other remote tests speak plain http to loopback stand-ins, where no ALPN
// happens; this one serves a remote bucket over TLS offering h2 first, as an
// edge endpoint does. Over h2 both clients would share one connection and its
// 5 MiB flow-control window, and three readers that stop pulling held the
// fourth read's body at 0 bytes until it failed (the review's probe: 43 s).
#[cfg(test)]
// A test's own TLS server, files and timers, outside the Actor execution
// domain, as stream_client's tests.
#[allow(clippy::disallowed_methods)]
mod r2_remote_tls_tests {
    use super::*;
    use bytes::Bytes;
    use std::convert::Infallible;

    const SIZE: usize = 8 << 20;

    struct Pki {
        ca: Vec<u8>,
        cert: Vec<u8>,
        key: Vec<u8>,
    }

    /// A throwaway CA and a certificate for 127.0.0.1 (openssl, as tests/r2-remote's minio.sh).
    fn pki(dir: &std::path::Path) -> Pki {
        let run = |args: &[&str]| {
            let out = std::process::Command::new("openssl")
                .args(args)
                .current_dir(dir)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "{args:?}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        };
        std::fs::write(
            dir.join("ext.cnf"),
            "subjectAltName=IP:127.0.0.1\nbasicConstraints=CA:FALSE\n",
        )
        .unwrap();
        run(&[
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            "ca.key",
            "-out",
            "ca.pem",
            "-days",
            "2",
            "-subj",
            "/CN=test-ca",
        ]);
        run(&[
            "req",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            "srv.key",
            "-out",
            "srv.csr",
            "-subj",
            "/CN=127.0.0.1",
        ]);
        run(&[
            "x509",
            "-req",
            "-in",
            "srv.csr",
            "-CA",
            "ca.pem",
            "-CAkey",
            "ca.key",
            "-CAcreateserial",
            "-out",
            "srv.pem",
            "-days",
            "2",
            "-extfile",
            "ext.cnf",
        ]);
        run(&[
            "x509", "-in", "srv.pem", "-outform", "DER", "-out", "srv.der",
        ]);
        run(&[
            "pkcs8",
            "-topk8",
            "-nocrypt",
            "-in",
            "srv.key",
            "-outform",
            "DER",
            "-out",
            "srv.key.der",
        ]);
        Pki {
            ca: std::fs::read(dir.join("ca.pem")).unwrap(),
            cert: std::fs::read(dir.join("srv.der")).unwrap(),
            key: std::fs::read(dir.join("srv.key.der")).unwrap(),
        }
    }

    /// One object of SIZE bytes, honouring Range, with an ETag (an S3 GET).
    fn answer(
        request: &hyper::Request<hyper::body::Incoming>,
        object: &Bytes,
    ) -> hyper::Response<http_body_util::Full<Bytes>> {
        let size = object.len() as u64;
        let range = request
            .headers()
            .get(hyper::header::RANGE)
            .and_then(|v| v.to_str().ok())
            .and_then(|spec| {
                let (a, b) = spec.strip_prefix("bytes=")?.split_once('-')?;
                let a: u64 = a.parse().ok()?;
                let b: u64 = if b.is_empty() {
                    size - 1
                } else {
                    b.parse().ok()?
                };
                Some((a, b.min(size - 1)))
            });
        let (start, last) = range.unwrap_or((0, size - 1));
        let mut response = hyper::Response::builder()
            .status(if range.is_some() { 206 } else { 200 })
            .header("content-length", last + 1 - start)
            .header("etag", "\"etag-1\"")
            .header("last-modified", "Thu, 01 Jan 2015 00:00:00 GMT")
            .header("accept-ranges", "bytes");
        if range.is_some() {
            response = response.header("content-range", format!("bytes {start}-{last}/{size}"));
        }
        response
            .body(http_body_util::Full::new(
                object.slice(start as usize..=last as usize),
            ))
            .unwrap()
    }

    /// A TLS stand-in offering h2 and http/1.1 by ALPN, h2 first.
    async fn tls_server(pki: &Pki) -> u16 {
        use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
        let mut config = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![CertificateDer::from(pki.cert.clone())],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(pki.key.clone())),
        )
        .unwrap();
        config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let object = Bytes::from((0..SIZE).map(|i| (i % 251) as u8).collect::<Vec<u8>>());
        tokio::spawn(async move {
            while let Ok((tcp, _)) = listener.accept().await {
                let (acceptor, object) = (acceptor.clone(), object.clone());
                tokio::spawn(async move {
                    let Ok(tls) = acceptor.accept(tcp).await else {
                        return;
                    };
                    let h2 = tls.get_ref().1.alpn_protocol() == Some(b"h2".as_slice());
                    let service = hyper::service::service_fn(
                        move |request: hyper::Request<hyper::body::Incoming>| {
                            let object = object.clone();
                            async move { Ok::<_, Infallible>(answer(&request, &object)) }
                        },
                    );
                    let io = hyper_util::rt::TokioIo::new(tls);
                    if h2 {
                        let _ = hyper::server::conn::http2::Builder::new(
                            hyper_util::rt::TokioExecutor::new(),
                        )
                        .serve_connection(io, service)
                        .await;
                    } else {
                        let _ = hyper::server::conn::http1::Builder::new()
                            .serve_connection(io, service)
                            .await;
                    }
                });
            }
        });
        port
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_remote_bucket_speaks_http1_so_parked_readers_starve_no_other_read() {
        let dir = tempfile::tempdir().unwrap();
        let pki = pki(dir.path());
        let port = tls_server(&pki).await;
        let ca = reqwest::Certificate::from_pem(&pki.ca).unwrap();
        // production's tune (https only) plus the test CA
        let tune = |builder: reqwest::ClientBuilder| {
            builder.add_root_certificate(ca.clone()).https_only(true)
        };
        for (name, builder) in [
            ("bounded", remote_http_builder()),
            ("streaming", remote_stream_builder()),
        ] {
            let response = tune(builder)
                .build()
                .unwrap()
                .get(format!("https://127.0.0.1:{port}/ps-media-tls/big"))
                .header("range", "bytes=0-0")
                .send()
                .await
                .unwrap();
            assert_eq!(response.version(), reqwest::Version::HTTP_11, "{name}");
        }
        let config = RemoteConfig {
            binding: "TLS".to_string(),
            endpoint: format!("https://127.0.0.1:{port}"),
            bucket: "ps-media-tls".to_string(),
            region: "auto".to_string(),
            access_key_id: "k".to_string(),
            secret_access_key: "s".to_string(),
        };
        let bucket = open_remote_with(
            &config,
            ClientPair::build(tune, Duration::from_secs(2)).unwrap(),
        )
        .unwrap();
        // three readers whose clients stopped pulling (a paused player)
        let mut parked = Vec::new();
        for _ in 0..3 {
            match bucket
                .get_blob_streamed("big", BlobRange::Whole, &BlobConditions::default())
                .await
                .unwrap()
            {
                BlobRead::Hit(blob) => parked.push(blob),
                _ => panic!("expected a hit"),
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
        // a fourth, small read of the same bucket arrives whole, at once
        let fourth = async {
            let BlobRead::Hit(blob) = bucket
                .get_blob_streamed(
                    "big",
                    BlobRange::Bounded {
                        offset: 0,
                        length: 64 * 1024,
                    },
                    &BlobConditions::default(),
                )
                .await
                .unwrap()
            else {
                panic!("expected a hit");
            };
            let mut body = blob.body;
            let mut got = Vec::new();
            while let Some(chunk) = body.next().await {
                got.extend_from_slice(&chunk.unwrap());
            }
            got
        };
        let got = tokio::time::timeout(Duration::from_secs(10), fourth)
            .await
            .expect("the fourth read starved");
        assert_eq!(got.len(), 64 * 1024);
        assert!(got.iter().enumerate().all(|(i, b)| *b == (i % 251) as u8));
        drop(parked);
    }
}
