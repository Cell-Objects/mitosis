use std::sync::Arc;
use std::sync::OnceLock;
use std::time::Duration;
use std::time::Instant;

use cellobjects::host_services::LiveLoad;
use cellobjects_engine_wire::conn::bounded_error as error;
use cellobjects_engine_wire::conn::EngineSide;
use cellobjects_engine_wire::conn::Responder;
use cellobjects_engine_wire::v1;
use cellobjects_engine_wire::v1::from_engine::Msg as FromMsg;

use crate::generations::Generations;
use crate::serve::reply;

const SAMPLE_PERIOD: Duration = Duration::from_secs(1);

struct Memory {
    load: Arc<LiveLoad>,
    idle: tokio::sync::Mutex<Idle>,
    stopped: Arc<tokio::sync::Notify>,
}

#[derive(Default)]
struct Idle {
    trim: cellobjects::memory::IdleTrim,
    last: Option<(Instant, Duration)>,
}

static MEMORY: OnceLock<Memory> = OnceLock::new();

pub fn start(runtime: &tokio::runtime::Handle) {
    cellobjects::memory::tune_allocator();
    let load = Arc::new(LiveLoad::default());
    cellobjects::asyncrt::services().set_node_load(load.clone());
    let stopped = Arc::new(tokio::sync::Notify::new());
    runtime.spawn(trim_after_stops(stopped.clone()));
    let memory = Memory {
        load,
        idle: tokio::sync::Mutex::default(),
        stopped,
    };
    assert!(MEMORY.set(memory).is_ok(), "memory::start runs once");
}

pub fn cell_released() {
    if let Some(memory) = MEMORY.get() {
        memory.stopped.notify_one();
    }
}

async fn trim_after_stops(stopped: Arc<tokio::sync::Notify>) {
    loop {
        stopped.notified().await;
        tokio::time::sleep(SAMPLE_PERIOD).await;
        let _ = tokio::task::spawn_blocking(cellobjects::memory::trim_c_heap_if_retained).await;
    }
}

pub fn set_shedding(set: &v1::SetShedding) -> v1::SetSheddingReply {
    let Some(memory) = MEMORY.get() else {
        return v1::SetSheddingReply {
            error: Some(error(v1::ErrorKind::Internal, "the engine has not started")),
        };
    };
    let before = memory
        .load
        .pressured
        .swap(set.shedding, std::sync::atomic::Ordering::Relaxed);
    if before != set.shedding {
        tracing::info!(
            event = "engine_shedding",
            shedding = set.shedding,
            "the node says it {} shedding load",
            if set.shedding { "is" } else { "is no longer" }
        );
    }
    v1::SetSheddingReply { error: None }
}

pub async fn census(
    taken: tokio::task::JoinHandle<Vec<v1::PoolCensus>>,
    responder: Responder<EngineSide>,
) {
    let answer = match taken.await {
        Ok(pools) => v1::CensusReply { error: None, pools },
        Err(panic) => v1::CensusReply {
            error: Some(error(
                v1::ErrorKind::Internal,
                &format!("the census panicked: {panic}"),
            )),
            pools: Vec::new(),
        },
    };
    reply(responder, FromMsg::CensusReply(answer)).await;
}

pub async fn trim(generations: Arc<Generations>, responder: Responder<EngineSide>) {
    let Some(memory) = MEMORY.get() else {
        let refused = v1::TrimReply {
            error: Some(error(v1::ErrorKind::Internal, "the engine has not started")),
            mem: None,
        };
        return reply(responder, FromMsg::TrimReply(refused)).await;
    };
    let mut idle = memory.idle.lock().await;
    let figures = tokio::task::spawn_blocking(move || {
        cellobjects::memory::trim_c_heap_if_retained();
        figures(&generations)
    })
    .await;
    let answer = match figures {
        Ok(mem) => v1::TrimReply {
            error: None,
            mem: Some(mem),
        },
        Err(panic) => v1::TrimReply {
            error: Some(error(
                v1::ErrorKind::Internal,
                &format!("the trim panicked: {panic}"),
            )),
            mem: None,
        },
    };
    reply(responder, FromMsg::TrimReply(answer)).await;
    let busy = cpu_percent_x100(&mut idle.last);
    if idle.trim.observe(busy) {
        if let Ok(returned) =
            tokio::task::spawn_blocking(cellobjects::memory::trim_c_heap_on_idle).await
        {
            idle.trim.trimmed(returned);
        }
    }
}

pub fn figures(generations: &Generations) -> v1::EngineMem {
    let (heap, external) = generations
        .census()
        .iter()
        .fold((0, 0), |(heap, external), pool| {
            (heap + pool.heap_bytes, external + pool.external_bytes)
        });
    v1::EngineMem {
        v8_heap_bytes: heap,
        v8_external_bytes: external,
        allocated_bytes: cellobjects::memory::allocator_stats()
            .map_or(0, |stats| stats.allocated_bytes),
        allocator_slack_bytes: cellobjects::memory::allocator_slack_bytes(),
        sqlite_cache_bytes: u64::try_from(unsafe { rusqlite::ffi::sqlite3_memory_used() })
            .unwrap_or(0),
        resident_bytes: cellobjects::memory::resident_bytes(),
    }
}

fn cpu_percent_x100(last: &mut Option<(Instant, Duration)>) -> u64 {
    let now = Instant::now();
    let Some(used) = process_cpu() else {
        return 0;
    };
    match last.replace((now, used)) {
        Some((then, before)) => {
            let elapsed = now.duration_since(then).as_secs_f64();
            if elapsed > 0.0 {
                (used.saturating_sub(before).as_secs_f64() / elapsed * 10_000.0) as u64
            } else {
                0
            }
        }
        None => 0,
    }
}

fn process_cpu() -> Option<Duration> {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
    if unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) } != 0 {
        return None;
    }
    let usage = unsafe { usage.assume_init() };
    let time = |value: libc::timeval| {
        Duration::from_secs(value.tv_sec as u64) + Duration::from_micros(value.tv_usec as u64)
    };
    Some(time(usage.ru_utime) + time(usage.ru_stime))
}
