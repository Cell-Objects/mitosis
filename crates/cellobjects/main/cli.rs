// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! The command line: what the process was asked to do, and the help text
//! that documents it.
//!
//! Parsing answers one question — which `Action` to take — and refuses
//! anything ambiguous rather than guessing. The help text is the public
//! description of the configuration surface and remains stable across builds.
pub(crate) struct Settings {
    pub(crate) control_plane: bool,
    pub(crate) bucket: Option<String>,
    pub(crate) load_deployment: bool,
    pub(crate) endpoint: Option<String>,
    pub(crate) region: String,
    pub(crate) listen: cellobjects::startup::Listen,
    pub(crate) internal_listen: cellobjects::startup::Listen,
    pub(crate) advertise: Option<String>,
    pub(crate) unsafe_public_advertise: bool,
    /// Whether forwarded scheme and host headers can set `request.url`.
    /// This option is off unless a trusted proxy replaces both headers.
    pub(crate) trust_forwarded_headers: bool,
    /// Set only by the `cellobjects dev` supervisor for its child node. No fleet
    /// flag or public environment variable selects the local backend.
    pub(crate) dev_store: Option<std::path::PathBuf>,
}

pub(crate) enum Action {
    Run(Settings),
    Diagnose {
        settings: Settings,
        peers: Vec<String>,
        /// Skip the write probe, for an operator who diagnoses with a
        /// credential that cannot write.
        read_only: bool,
        /// Print one JSON object per check instead of a text verdict line.
        json: bool,
    },
    Deploy(Vec<String>),
    Dev(Vec<String>),
    Cell(Vec<String>),
    D1(Vec<String>),
    Kv(Vec<String>),
    Queue(Vec<String>),
    R2(Vec<String>),
    Connect(Vec<String>),
    Credentials(Vec<String>),
    Token(Vec<String>),
    Disconnect(Vec<String>),
    Help,
    Version,
}

impl Action {
    /// Whether this invocation's stdout carries data rather than a log stream.
    ///
    /// A node's stdout *is* its log, and Docker and journald read it. A CLI
    /// subcommand's stdout is its answer: `cellobjects kv get KEY > value` must write
    /// the value and nothing else, and `cellobjects d1 execute` prints JSON a script
    /// parses. Sharing one stream between the two prefixes an operator's data
    /// with whatever the process happened to warn about at startup, which is
    /// how this was found -- an allocator warning landed in front of a value.
    pub(crate) fn stdout_is_data(&self) -> bool {
        !matches!(
            self,
            Self::Run(_) | Self::Dev(_) | Self::Help | Self::Version
        )
    }
}

pub(crate) fn action_from_process() -> anyhow::Result<Action> {
    let mut arguments = std::env::args().skip(1).collect::<Vec<_>>();
    if let Some(action) = arguments.first().map(String::as_str) {
        let arguments = arguments[1..].to_vec();
        match action {
            "deploy" => return Ok(Action::Deploy(arguments)),
            "dev" => return Ok(Action::Dev(arguments)),
            "cell" => return Ok(Action::Cell(arguments)),
            "d1" => return Ok(Action::D1(arguments)),
            "kv" => return Ok(Action::Kv(arguments)),
            "queue" => return Ok(Action::Queue(arguments)),
            "r2" => return Ok(Action::R2(arguments)),
            "connect" => return Ok(Action::Connect(arguments)),
            "credentials" => return Ok(Action::Credentials(arguments)),
            "token" => return Ok(Action::Token(arguments)),
            "disconnect" => return Ok(Action::Disconnect(arguments)),
            _ => {}
        }
    }
    let diagnose = arguments.first().is_some_and(|value| value == "diagnose");
    if diagnose {
        arguments.remove(0);
    }
    if matches!(
        arguments.first().map(String::as_str),
        Some("--help" | "-h" | "help")
    ) {
        return Ok(Action::Help);
    }
    if matches!(
        arguments.first().map(String::as_str),
        Some("--version" | "-V" | "version")
    ) {
        return Ok(Action::Version);
    }
    let env = |name: &str| {
        std::env::var(name)
            .ok()
            .filter(|value| !value.trim().is_empty())
    };
    let cellobjects_bucket = env("CELLOBJECTS_BUCKET");
    let fixture_bucket = env("CELLOBJECTS_TEST_BUCKET");
    let control_plane = cellobjects::env_vars::flag("CELLOBJECTS_CLOUD", false)?;
    let configured_listen = env("CELLOBJECTS_ADDR");
    let configured_internal_listen = env("CELLOBJECTS_INTERNAL_ADDR");
    let configured_advertise = env("CELLOBJECTS_ADVERTISE");
    if !diagnose
        && arguments.is_empty()
        && !control_plane
        && cellobjects_bucket.is_none()
        && fixture_bucket.is_none()
        && configured_listen.is_none()
        && configured_internal_listen.is_none()
        && configured_advertise.is_none()
    {
        return Ok(Action::Help);
    }
    let mut listen_configured = configured_listen.is_some();
    let mut internal_listen_configured = configured_internal_listen.is_some();
    let mut peers = Vec::new();
    let mut read_only = false;
    let mut json = false;
    let mut settings = Settings {
        control_plane,
        bucket: fixture_bucket.or_else(|| cellobjects_bucket.clone()),
        load_deployment: cellobjects_bucket.is_some(),
        endpoint: env("S3_ENDPOINT"),
        region: env("AWS_REGION")
            .or_else(|| env("AWS_DEFAULT_REGION"))
            .unwrap_or_else(|| "us-east-1".to_string()),
        // This placeholder is resolved after command-line mode flags. An
        // explicit environment or CLI address always wins; otherwise managed
        // mode selects the first free demo port and standalone uses 8080,
        // matching cellobjects's listener contract.
        listen: configured_listen
            .map(cellobjects::startup::Listen::Explicit)
            .unwrap_or(cellobjects::startup::Listen::AutoLoopback),
        internal_listen: configured_internal_listen
            .map(cellobjects::startup::Listen::Explicit)
            .unwrap_or(cellobjects::startup::Listen::LoopbackEphemeral),
        advertise: configured_advertise,
        unsafe_public_advertise: cellobjects::env_vars::flag(
            "CELLOBJECTS_UNSAFE_PUBLIC_ADVERTISE",
            false,
        )?,
        trust_forwarded_headers: cellobjects::env_vars::flag(
            "CELLOBJECTS_TRUST_FORWARDED_HEADERS",
            false,
        )?,
        dev_store: if diagnose {
            None
        } else {
            std::env::var_os("CELLOBJECTS_INTERNAL_DEV_STORE").map(std::path::PathBuf::from)
        },
    };
    let mut args = arguments.into_iter();
    while let Some(argument) = args.next() {
        match argument.as_str() {
            "--control-plane" => settings.control_plane = true,
            "--bucket" => {
                let bucket = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--bucket requires a value"))?;
                settings.bucket = Some(bucket);
                settings.load_deployment = true;
            }
            "--endpoint" => {
                settings.endpoint = Some(
                    args.next()
                        .ok_or_else(|| anyhow::anyhow!("--endpoint requires a value"))?,
                );
            }
            "--region" => {
                settings.region = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--region requires a value"))?;
            }
            "--listen" => {
                settings.listen = cellobjects::startup::Listen::Explicit(
                    args.next()
                        .ok_or_else(|| anyhow::anyhow!("--listen requires a value"))?,
                );
                listen_configured = true;
            }
            "--internal-listen" => {
                settings.internal_listen = cellobjects::startup::Listen::Explicit(
                    args.next()
                        .ok_or_else(|| anyhow::anyhow!("--internal-listen requires a value"))?,
                );
                internal_listen_configured = true;
            }
            "--advertise" => {
                settings.advertise = Some(
                    args.next()
                        .ok_or_else(|| anyhow::anyhow!("--advertise requires a value"))?,
                );
            }
            "--unsafe-public-advertise" => settings.unsafe_public_advertise = true,
            "--trust-forwarded-headers" => settings.trust_forwarded_headers = true,
            "--peer" if diagnose => {
                let peer = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--peer requires a node-session ID"))?;
                cellobjects::startup::validate_peer_id(&peer)?;
                peers.push(peer);
            }
            "--read-only" if diagnose => read_only = true,
            "--json" if diagnose => json = true,
            "--no-control-plane" => settings.control_plane = false,
            other => {
                anyhow::bail!(
                    "unknown command or option: {other}; run `cellobjects --help` for usage"
                )
            }
        }
    }
    if !listen_configured {
        settings.listen = if settings.control_plane {
            cellobjects::startup::Listen::AutoLoopback
        } else {
            cellobjects::startup::Listen::Explicit("127.0.0.1:8080".to_string())
        };
    }
    let public_listener_is_non_loopback = match &settings.listen {
        cellobjects::startup::Listen::Explicit(address) => address
            .parse::<std::net::SocketAddr>()
            .is_ok_and(|address| !address.ip().is_loopback()),
        _ => false,
    };
    if listen_configured && public_listener_is_non_loopback && !internal_listen_configured {
        anyhow::bail!(
            "a non-loopback --listen or CELLOBJECTS_ADDR requires an explicit --internal-listen or \
             CELLOBJECTS_INTERNAL_ADDR; cellobjects does not reuse the public Worker listener for peers"
        );
    }
    if settings.advertise.is_some() && !internal_listen_configured {
        anyhow::bail!(
            "--advertise or CELLOBJECTS_ADVERTISE requires an explicit --internal-listen or \
             CELLOBJECTS_INTERNAL_ADDR; the default internal listener uses a random loopback port"
        );
    }
    if settings.dev_store.is_some() {
        anyhow::ensure!(
            !settings.control_plane
                && settings.bucket.as_deref() == Some("cellobjects-dev")
                && settings.endpoint.is_none()
                && settings.advertise.is_none(),
            "the internal development store requires the cellobjects dev node configuration"
        );
    }
    Ok(if diagnose {
        Action::Diagnose {
            settings,
            peers,
            read_only,
            json,
        }
    } else {
        Action::Run(settings)
    })
}

// --internal-listen and --unsafe-public-advertise
// name CELLOBJECTS_OPERATOR_TOKEN and ENVIRONMENT lists it.
pub(crate) fn print_help() -> anyhow::Result<()> {
    let help = format!(
        r#"cellobjects — self-hosted, distributed Durable Objects

USAGE:
  cellobjects --bucket [s3://|gs://|az://]NAME[/PREFIX] [OPTIONS]
  cellobjects deploy [PROJECT] --bucket [s3://|gs://|az://]NAME[/PREFIX] [OPTIONS]
  cellobjects dev [PROJECT] [--host IP] [--port PORT] [--logs]
  cellobjects cell list [CLASS] --bucket [s3://|gs://|az://]NAME[/PREFIX] [OPTIONS]
  cellobjects cell gc --dry-run [CLASS] --bucket [s3://|gs://|az://]NAME[/PREFIX] [OPTIONS]
  cellobjects d1 migrations apply DATABASE [PROJECT] --bucket [s3://|gs://|az://]NAME[/PREFIX]
  cellobjects d1 execute DATABASE --command SQL [PROJECT] --bucket [s3://|gs://|az://]NAME[/PREFIX]
  cellobjects kv get|put|delete|list|info NAMESPACE --bucket [s3://|gs://|az://]NAME[/PREFIX]
  cellobjects queue info|peek|purge|pause|resume|redrive QUEUE --bucket [s3://|gs://|az://]NAME[/PREFIX]
  cellobjects r2 get|head|put|delete|list BUCKET [KEY] --bucket [s3://|gs://|az://]NAME[/PREFIX]
  cellobjects diagnose --bucket [s3://|gs://|az://]NAME[/PREFIX] [OPTIONS] [--peer NODE_ID]...

Production install: cellobjects --bucket s3://NAME [OPTIONS]
                    cellobjects --bucket gs://NAME [OPTIONS]

OPTIONS:
  --bucket [s3://|gs://|az://]NAME[/PREFIX]
                         Fleet bucket; s3:// (or no scheme) uses the standard
                         AWS credential chain, gs:// selects Google Cloud
                         Storage via Application Default Credentials, az://
                         names an Azure Blob Storage container and takes its
                         account from AZURE_STORAGE_ACCOUNT_NAME (cellobjects
                         rejects --endpoint and ignores --region for both). A
                         PREFIX puts every object under it, so several fleets
                         can share one bucket
  --endpoint URL         Optional S3-compatible endpoint
  --region REGION        Storage region (default: AWS_REGION or us-east-1)
  --listen IP:PORT       Public Worker listener (default: 127.0.0.1:8080;
                         a non-loopback address requires --internal-listen)
  --internal-listen IP:PORT
                         Peer and operator listener, unauthenticated unless
                         CELLOBJECTS_OPERATOR_TOKEN is set (default: 127.0.0.1:0)
  --advertise ADDR:PORT  Address peers can reach: IP:PORT or HOST:PORT
                         (requires --internal-listen or CELLOBJECTS_INTERNAL_ADDR)
  --peer NODE_ID         Diagnose one node with a signed direct probe; repeatable
  --json                 Print one JSON object per diagnostic check
  --read-only            Skip the bucket write probe. cellobjects diagnose otherwise
                         tests the conditional write, which writes and deletes a
                         small object under the probe/ prefix
  --unsafe-public-advertise
                         Permit a literal public IP in --advertise. The flag does
                         not resolve hostnames or restrict --internal-listen.
                         Peer traffic has no built-in TLS, and unless
                         CELLOBJECTS_OPERATOR_TOKEN is set the operator routes permit
                         unauthenticated work, eviction, state inspection, and
                         shutdown (set, the token crosses the network in clear)
  --trust-forwarded-headers
                         Let X-Forwarded-Host and X-Forwarded-Proto set the
                         scheme and host in request.url. Set this option only
                         when a trusted proxy replaces both headers
  -h, --help             Show this help
  -V, --version          Show the cellobjects version

ENVIRONMENT:
  Boolean variables accept only `0` or `1`; invalid values stop startup.
  CELLOBJECTS_BUCKET                    Fleet bucket and prefix; same as --bucket
  S3_ENDPOINT                           S3-compatible endpoint; same as --endpoint
  AWS_REGION, AWS_DEFAULT_REGION        Storage region (default: us-east-1)
  AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN
                                        Explicit credentials in the standard AWS chain
  CELLOBJECTS_ADDR                      Public Worker listener; same as --listen
  CELLOBJECTS_INTERNAL_ADDR             Peer and operator listener; same as --internal-listen
  CELLOBJECTS_ADVERTISE                 Peer-reachable address; same as --advertise
  CELLOBJECTS_UNSAFE_PUBLIC_ADVERTISE   `1` permits a literal public IP in
                                        CELLOBJECTS_ADVERTISE; it does not resolve hostnames
                                        or restrict CELLOBJECTS_INTERNAL_ADDR
  CELLOBJECTS_OPERATOR_TOKEN            Bearer token for every internal-listener
                                        route (same value on every node and every
                                        operator command); unset leaves the listener
                                        open, empty refuses to start
  CELLOBJECTS_TRUST_FORWARDED_HEADERS   `1` trusts X-Forwarded-Host and
                                        X-Forwarded-Proto
  CELLOBJECTS_NODE                      Node-session ID (default: generated)
  CELLOBJECTS_WATCH                     Local SQLite/replication working directory
  CELLOBJECTS_ESBUILD                   Override esbuild executable path
  CELLOBJECTS_ACTIVATIONS               Concurrent cold activations
  CELLOBJECTS_ASSET_CACHE_DIR           Downloaded static-asset cache directory
  CELLOBJECTS_ASSET_CACHE_BYTES         Asset cache limit

TUNING:
  CELLOBJECTS_TTL_MS                    Node lease lifetime (default: 10000)
  CELLOBJECTS_OPERATION_DEADLINE_MS     Non-restore operation deadline (default: 15000)
  CELLOBJECTS_SHUTDOWN_TOTAL_MS         Complete process stop bound (default: {shutdown_total_ms})
                                        Internal shutdown waits scale with this bound
  CELLOBJECTS_READY_FLEET_GATE_MS       First-readiness wait for fleet capacity
                                        (default: 120000; 0 disables)
  CELLOBJECTS_REBALANCE_INTERVAL_MS     Ownership balancing sample interval
                                        (default: 5000; 0 disables)
  CELLOBJECTS_PLACEMENT_WEIGHT          Relative ownership share (default: the
                                        CPU count)
  CELLOBJECTS_IDLE_EVICT_S              Idle-cell eviction age (disabled unless set)
  CELLOBJECTS_RECOVERY_RETRY_MS         Dead-owner recovery retry backoff (default: 1000)
  CELLOBJECTS_RECOVERY_RETRIES          Recovery retries before a request fails (default: 240)
  CELLOBJECTS_LOCAL_CACHE_MAX_BYTES     Hibernated SQLite cache limit (default: 2 GiB; 0 disables)
  CELLOBJECTS_MAX_RESIDENT_CELLS        Resident-cell hard cap, enforced at admission
  CELLOBJECTS_MAX_CELL_REQUESTS         Concurrent fetches per cell (default: 64)
  CELLOBJECTS_MAX_REQUEST_BODY_BYTES    Ingress request body limit (default: 1 GiB)
  CELLOBJECTS_MAX_ASSET_FILE_BYTES      Per-file asset limit (default: 25 MiB)
  CELLOBJECTS_MAX_DYNAMIC_WORKER_CODE_BYTES  Loaded module total (default: 64 MiB)
  CELLOBJECTS_PRESSURE_OWNERSHIP        release to rebalance, sticky to cache locally
  CELLOBJECTS_MAX_RSS_MB                Active-memory shed threshold (default: 80%; 0 disables)
  CELLOBJECTS_ALARM_RESIDENT_MS         Near-alarm residency window
  CELLOBJECTS_WAKER_TICK_MS             Orphan-alarm scan interval
  CELLOBJECTS_ALARM_SUMMARY_S           Alarm single-flight log summary interval (default: 3600)
  CELLOBJECTS_V8_HEAP_LIMIT_MB          Per-isolate V8 heap limit
  CELLOBJECTS_FETCH_TIMEOUT_S           Outbound fetch timeout
  CELLOBJECTS_HANDLER_BUDGET_S          JavaScript handler budget
  CELLOBJECTS_TOKIO_THREADS             Tokio runtime worker threads
  CELLOBJECTS_DURABILITY                `fleet` acks when every follower holds the
                                        write on disk, or when the bucket upload
                                        wins, and uploads behind either way; needs
                                        2+ nodes, else every ack waits for the
                                        bucket and writes are much slower
                                        (default: `fleet`; `bucket` always waits)
  CELLOBJECTS_LOG_PIPELINE              Fleet log rounds in flight (default: 4)
  CELLOBJECTS_LOG_HEDGE_MS              Duplicate a slow log append (default: adaptive; 0 disables)
  CELLOBJECTS_LTX_TRUNCATE_PAGES        WAL pages before a truncate checkpoint (default: 128; Queues never truncate; 0 disables)
  CELLOBJECTS_LTX_RETENTION_SECS        Grace in seconds before an owner deletes superseded epochs (default: unset, no deletion)
  RUST_LOG                              Runtime log filter (default: info)

Documentation: https://github.com/Cell-Objects/mitosis/tree/main/docs"#,
        shutdown_total_ms = cellobjects::env_vars::DEFAULT_SHUTDOWN_TOTAL_MS,
    );
    cellobjects::cli_output::Output::new(cellobjects::cli_output::Format::Text).help(&help)
}
