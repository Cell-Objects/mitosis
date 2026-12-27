#![allow(clippy::disallowed_methods)]
#![allow(clippy::disallowed_macros)]

mod bodies;
mod capture;
mod cells;
mod egress;
mod generations;
mod memory;
mod paged;
mod serve;
mod sources;
mod trace;
mod websockets;

use std::os::fd::AsFd;
use std::os::unix::net::UnixStream;
use std::sync::Arc;

use anyhow::Context;
use cellobjects_engine_wire::conn;
use cellobjects_engine_wire::conn::Conn;
use cellobjects_engine_wire::conn::EngineSide;
use cellobjects_engine_wire::conn::Limits;
use cellobjects_engine_wire::framing;
use cellobjects_engine_wire::v1;
use cellobjects_engine_wire::PROTOCOL_VERSION;
use prost::Message;

#[global_allocator]
static ALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[cfg(target_os = "linux")]
const PROCESS_NAME: &std::ffi::CStr = c"cellobjects-eng";

fn main() -> anyhow::Result<()> {
    #[cfg(target_os = "linux")]
    unsafe { libc::prctl(libc::PR_SET_NAME, PROCESS_NAME.as_ptr()) };
    trace::init();

    let mut socket = UnixStream::from(std::io::stdin().as_fd().try_clone_to_owned()?);
    anyhow::ensure!(
        socket.peer_addr().is_ok(),
        "cellobjects-engine is started by cellobjects-node, with a socket as standard input"
    );

    let first = framing::read_payload(&mut socket)?.context("the node sent no Init")?;
    let message = v1::ToEngine::decode(first.as_ref()).context("decode the first message")?;
    let Some(v1::to_engine::Msg::Init(init)) = message.msg else {
        anyhow::bail!("the first message is not Init");
    };
    let started = start(&init);
    let refusal = started.as_ref().err().map(|failure| {
        conn::bounded_error(v1::ErrorKind::InvalidArgument, &format!("{failure:#}"))
    });
    let engine = started.ok().map(Arc::new);
    let connected = engine.clone();
    let calls = Arc::new(egress::Calls::default());
    let (conn, connection) = Conn::<EngineSide>::on_thread(
        socket,
        Some(first),
        Limits::default(),
        move |incoming| {
            let refusal = refusal.clone();
            let engine = engine.clone();
            async move {
                match engine {
                    Some(engine) => engine.dispatch(incoming),
                    None => serve::refuse_init(incoming, refusal).await,
                }
            }
        },
        egress::orphan,
    )?;
    if let Some(engine) = connected {
        engine.connected(conn, calls);
    }
    match connection.join() {
        Ok(gone @ (conn::Error::PeerGone(_) | conn::Error::Closed)) => leave(0, &gone.to_string()),
        Ok(failure) => leave(1, &failure.to_string()),
        Err(_) => leave(1, "the connection thread panicked"),
    }
}

const MOST_SPARE_THREADS: usize = 64;

fn start(init: &v1::Init) -> anyhow::Result<serve::Engine> {
    anyhow::ensure!(
        init.protocol_version == PROTOCOL_VERSION,
        "the engine speaks protocol {PROTOCOL_VERSION}, the node {}",
        init.protocol_version
    );
    apply_settings(init)?;

    cellobjects::runtime::init_v8();
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.enable_all();
    builder.worker_threads(match init.worker_threads {
        0 => {
            std::thread::available_parallelism().map_or(4, |n| n.get())
                + cellobjects::runtime::pool_limits().max_stateless.min(MOST_SPARE_THREADS)
        }
        set => set as usize,
    });
    let runtime = builder.build()?;
    let handle = runtime.handle().clone();
    std::mem::forget(runtime);
    cellobjects::asyncrt::set_host_handle(handle.clone());
    memory::start(&handle);
    capture::configure(init, handle.clone());
    websockets::configure(init);
    Ok(serve::Engine::new(
        handle,
        generations::EngineSettings {
            node: init.node.clone(),
            region: init.region.clone(),
            data_dir: Some(std::path::PathBuf::from(&init.data_dir))
                .filter(|dir| dir.is_absolute()),
        },
    ))
}

fn leave(code: i32, reason: &str) -> ! {
    tracing::info!(event = "engine_exit", code, "{reason}");
    unsafe { libc::_exit(code) }
}

const SETTINGS: &[&str] = &[
    "CELLOBJECTS_ADMISSION_WAIT_MS",
    "CELLOBJECTS_ALARM_RUN_S",
    "CELLOBJECTS_CPU_LIMIT_MS",
    "CELLOBJECTS_HANDLER_BUDGET_S",
    "CELLOBJECTS_LINE_WORKER_NOT_READING_S",
    "CELLOBJECTS_MAX_CELL_REQUESTS",
    "CELLOBJECTS_MAX_DYNAMIC_WORKER_CODE_BYTES",
    "CELLOBJECTS_MAX_REQUESTS",
    "CELLOBJECTS_MAX_STATELESS_ISOLATES",
    "CELLOBJECTS_STATELESS_REFRESH_S",
    "CELLOBJECTS_OPERATION_DEADLINE_MS",
    "CELLOBJECTS_TRACE_CURSOR_PATTERNS",
    "CELLOBJECTS_TRACE_CURSOR_STACK_PATTERN",
    "CELLOBJECTS_TRACE_NATIVE_OPS",
    "CELLOBJECTS_TRACE_TURN_CELL",
    "CELLOBJECTS_V8_HEAP_LIMIT_MB",
];

const BEFORE_INIT: &[&str] = &[
    "CELLOBJECTS_TRACE",
    "CELLOBJECTS_TRACE_ENGINE",
    "CELLOBJECTS_TRACE_FILE",
    "CELLOBJECTS_TRACE_MAX_MB",
    "CELLOBJECTS_TRACE_PROCESS",
];

const DEFAULT_NOBODY_WAITS: std::time::Duration = std::time::Duration::from_secs(600);

fn apply_settings(init: &v1::Init) -> anyhow::Result<()> {
    let mut given = std::collections::BTreeSet::new();
    for setting in &init.settings {
        let name = setting.name.as_str();
        if BEFORE_INIT.contains(&name) {
            anyhow::bail!(
                "Init.settings names {name}, which the engine reads before Init; pass it in the environment"
            );
        }
        anyhow::ensure!(
            SETTINGS.contains(&name),
            "Init.settings names {name:?}, which the engine does not read"
        );
        anyhow::ensure!(given.insert(name), "Init.settings names {name} twice");
        anyhow::ensure!(
            !setting.value.contains('\0'),
            "Init.settings gives {name} a value with a NUL byte"
        );
        std::env::set_var(name, &setting.value);
    }
    if init.v8_heap_limit_bytes > 0 {
        let megabytes = (init.v8_heap_limit_bytes / (1024 * 1024)).max(1);
        std::env::set_var("CELLOBJECTS_V8_HEAP_LIMIT_MB", megabytes.to_string());
    }
    cellobjects::js::array_buffers::set_limit(init.external_memory_limit_bytes);
    if init.handler_budget_ms > 0 {
        let seconds = init.handler_budget_ms.div_ceil(1000);
        std::env::set_var("CELLOBJECTS_HANDLER_BUDGET_S", seconds.to_string());
    }
    let caller_waits =
        (init.caller_waits_ms > 0).then(|| std::time::Duration::from_millis(init.caller_waits_ms));
    let nobody_waits = match init.nobody_waits_ms {
        0 => DEFAULT_NOBODY_WAITS,
        ms => std::time::Duration::from_millis(ms),
    };
    cellobjects::engine_api::set_line_budgets(caller_waits, nobody_waits);
    let cpu_limit_ms = cellobjects::env_vars::with_default("CELLOBJECTS_CPU_LIMIT_MS", 30_000u64)?;
    cellobjects::engine_api::set_default_cpu_limit_ms(
        (cpu_limit_ms > 0).then(|| u32::try_from(cpu_limit_ms).unwrap_or(u32::MAX)),
    );
    cellobjects::env_vars::validate()?;
    cellobjects::engine_api::set_alarm_run(node_seconds(
        &given,
        "CELLOBJECTS_ALARM_RUN_S",
        "the node sends an object's alarm time",
        1..=3600,
    )?);
    cellobjects::engine_api::set_worker_not_reading(node_seconds(
        &given,
        "CELLOBJECTS_LINE_WORKER_NOT_READING_S",
        "the node sends how long a body waits for the Worker's next read",
        10..=600,
    )?);
    Ok(())
}

fn node_seconds(
    given: &std::collections::BTreeSet<&str>,
    name: &'static str,
    who: &str,
    range: std::ops::RangeInclusive<u64>,
) -> anyhow::Result<std::time::Duration> {
    anyhow::ensure!(
        given.contains(name),
        "Init.settings lacks {name}: {who}, and the engine has none of its own"
    );
    let seconds: u64 = cellobjects::env_vars::with_default(name, 0)?;
    anyhow::ensure!(
        range.contains(&seconds),
        "{name} must be from {} to {} seconds, not {seconds}",
        range.start(),
        range.end()
    );
    Ok(std::time::Duration::from_secs(seconds))
}
