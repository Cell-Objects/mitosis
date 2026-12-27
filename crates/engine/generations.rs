use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::RwLock;
use std::time::Duration;

use cellobjects::js::ModuleSource;
use cellobjects::js::WorkerConfigOptions;
use cellobjects::runtime::AlarmObserver;
use cellobjects::runtime::RuntimeManager;
use cellobjects::runtime::RuntimeOptions;
use cellobjects::runtime::StatelessRuntime;
use cellobjects_engine_wire::conn::bounded_error as error;
use cellobjects_engine_wire::v1;

pub struct EngineSettings {
    pub node: String,
    pub region: String,
    pub data_dir: Option<PathBuf>,
}

pub struct Generation {
    pub id: u64,
    app: String,
    tenant: String,
    workers: HashMap<String, (String, StatelessRuntime)>,
    retry_delays: HashMap<(String, String), u32>,
    built: Mutex<Built>,
    entered: AtomicU64,
    left: AtomicU64,
}

pub struct InUse(Arc<Generation>);

impl std::ops::Deref for InUse {
    type Target = Generation;

    fn deref(&self) -> &Generation {
        &self.0
    }
}

impl Drop for InUse {
    fn drop(&mut self) {
        self.0.left.fetch_add(1, Ordering::Release);
    }
}

enum Built {
    Loaded(Box<cellobjects::generation::Generation>),
    Adopted(Arc<cellobjects::generation::Generation>),
    Moving,
}

impl Generation {
    pub fn build(
        load: v1::LoadGeneration,
        settings: &EngineSettings,
        alone: bool,
    ) -> Result<Self, v1::Error> {
        let id = load.generation;
        let app = load.app;
        if !app.is_empty() && load.workers.iter().any(|worker| worker.tenant != app) {
            return Err(error(v1::ErrorKind::InvalidArgument, "a deployment contains a Worker of another app"));
        }
        let primary = match load.primary_script.as_str() {
            "" => load.workers.first().map(|worker| worker.script_name.clone()),
            named => Some(named.to_string()),
        }
        .ok_or_else(|| error(v1::ErrorKind::InvalidArgument, "the generation has no script"))?;
        let mut keys = Vec::with_capacity(load.workers.len());
        let mut retry_delays = HashMap::new();
        let default_cpu_ms = cellobjects::engine_api::default_cpu_limit_ms();
        let mut limits = HashMap::new();
        let mut deployments = Vec::with_capacity(load.workers.len());
        for mut worker in load.workers {
            let name = worker.script_name.clone();
            if limits.contains_key(&name) {
                return Err(error(
                    v1::ErrorKind::InvalidArgument,
                    &format!("script {name} is listed twice"),
                ));
            }
            keys.push((worker.tenant.clone(), name.clone()));
            for consumer in &worker.queue_consumers {
                if let Some(delay) = consumer.retry_delay {
                    retry_delays.insert((name.clone(), consumer.queue.clone()), delay);
                }
            }
            let asked = worker.limits.unwrap_or_default();
            limits.insert(
                name.clone(),
                (
                    cellobjects::WorkerInvocationLimits {
                        cpu_ms: asked
                            .cpu_ms
                            .map(|ms| ms.min(u64::from(u32::MAX)) as u32)
                            .or(default_cpu_ms),
                        sub_requests: asked.subrequests,
                    },
                    cellobjects::AppWaits {
                        caller_waits: asked.wait_ms.map(Duration::from_millis),
                        nobody_waits: asked.background_ms.map(Duration::from_millis),
                        alarm: asked.alarm_ms.map(Duration::from_millis),
                    },
                ),
            );
            let services = worker
                .services
                .iter()
                .map(|binding| cellobjects::js::ServiceBinding {
                    name: binding.name.clone(),
                    script: binding.script.clone(),
                    entrypoint: binding.entrypoint.clone(),
                    props_json: binding.props_json.clone(),
                })
                .collect();
            let asset_binding =
                Some(std::mem::take(&mut worker.assets_binding)).filter(|name| !name.is_empty());
            let d1_openers = d1_openers(&mut worker);
            let crons = crons(&mut worker);
            let loader_bindings = std::mem::take(&mut worker.loaders);
            deployments.push(cellobjects::generation::LoadedDeployment {
                options: worker_options(worker, settings)?,
                script_name: name,
                version: id.to_string(),
                prefix: String::new(),
                asset_binding,
                loader_bindings,
                d1_openers,
                services,
                crons,
            });
        }
        let Some(at) = deployments
            .iter()
            .position(|deployment| deployment.script_name == primary)
        else {
            return Err(error(
                v1::ErrorKind::InvalidArgument,
                &format!("the primary script {primary} is not in the generation"),
            ));
        };
        let graph = cellobjects::generation::DeploymentGraph {
            primary: deployments.remove(at),
            cohosted: deployments,
        };
        let fallback = (
            cellobjects::WorkerInvocationLimits::default(),
            cellobjects::AppWaits::default(),
        );
        let options = cellobjects::generation::GenerationOptions {
            node: settings.node.clone(),
            region: settings.region.clone(),
        };
        let built = cellobjects::js::within_build_bound(BUILD_BOUND, || {
            cellobjects::generation::Generation::build_with(id, graph, options, &|config| {
                let (limits, waits) = limits.get(&config.script_name).copied().unwrap_or(fallback);
                config.for_engine(limits, waits).with_start_optional(alone)
            })
        })
        .map_err(|failure| {
            error(
                v1::ErrorKind::BuildFailed,
                &format!("generation {id}: {failure:#}"),
            )
        })?;
        let tenant = keys.iter().find(|(_, script)| *script == primary);
        let tenant = tenant.map(|(tenant, _)| tenant.clone()).unwrap_or_default();
        let mut workers = HashMap::new();
        for (tenant, script) in keys {
            let runtime = built.worker(&script).ok_or_else(|| {
                error(
                    v1::ErrorKind::Internal,
                    &format!("script {script} was built without a pool"),
                )
            })?;
            workers.insert(script, (tenant, runtime));
        }
        Ok(Self {
            id,
            app,
            tenant,
            workers,
            retry_delays,
            built: Mutex::new(Built::Loaded(Box::new(built))),
            entered: AtomicU64::new(0),
            left: AtomicU64::new(0),
        })
    }

    pub fn worker(&self, tenant: &str, script: &str) -> Option<&StatelessRuntime> {
        let (owner, runtime) = self.workers.get(script)?;
        (owner == tenant).then_some(runtime)
    }

    pub fn retry_delay(&self, script: &str, queue: &str) -> Option<u32> {
        self.retry_delays
            .get(&(script.to_string(), queue.to_string()))
            .copied()
    }

    pub fn census(&self) -> Vec<v1::PoolCensus> {
        let mut pools: Vec<v1::PoolCensus> = self
            .workers
            .iter()
            .map(|(script, (tenant, runtime))| {
                pool_census(tenant, script, self.id, runtime.isolates.census(), false)
            })
            .collect();
        pools.sort_by(|a, b| (&a.tenant, &a.script).cmp(&(&b.tenant, &b.script)));
        let adopted = match &*self.built.lock().expect("generation lock poisoned") {
            Built::Adopted(generation) => Some(generation.clone()),
            Built::Loaded(_) | Built::Moving => None,
        };
        if let Some(generation) = adopted {
            for (script, census) in generation.cell_isolate_census() {
                let tenant = self
                    .workers
                    .get(&script)
                    .map_or(self.tenant.as_str(), |(tenant, _)| tenant.as_str());
                pools.push(pool_census(tenant, &script, self.id, census, true));
            }
        }
        pools
    }

    fn is_drained(&self) -> bool {
        match &*self.built.lock().expect("generation lock poisoned") {
            Built::Adopted(generation) => generation.drained(),
            Built::Loaded(_) | Built::Moving => true,
        }
    }
}

const BUILD_BOUND: Duration = Duration::from_secs(120);

fn pool_census(
    tenant: &str,
    script: &str,
    generation: u64,
    census: cellobjects::pool::PoolCensus,
    cell_pool: bool,
) -> v1::PoolCensus {
    v1::PoolCensus {
        tenant: tenant.to_string(),
        script: script.to_string(),
        generation,
        live: census.live as u64,
        live_empty: census.live_empty as u64,
        retiring: census.retiring as u64,
        freed: census.freed as u64,
        cells: census.cells as u64,
        requests: census.requests as u64,
        turns: census.turns as u64,
        heap_bytes: census.heap_bytes,
        external_bytes: census.external_bytes,
        cell_pool,
    }
}

fn worker_options(
    worker: v1::Worker,
    settings: &EngineSettings,
) -> Result<WorkerConfigOptions, v1::Error> {
    let name = worker.script_name.clone();
    if let Some(binding) = worker
        .bindings
        .iter()
        .find(|binding| !worker.do_classes.contains(&binding.value))
    {
        return Err(error(
            v1::ErrorKind::InvalidArgument,
            &format!(
                "script {name}: binding {} names class {}, which the script does not declare",
                binding.name, binding.value
            ),
        ));
    }
    let mut modules = Vec::with_capacity(worker.modules.len());
    for module in worker.modules {
        let source = match module.source {
            Some(v1::module::Source::Text(text)) => ModuleSource::Text(text),
            Some(v1::module::Source::EsModule(source)) => ModuleSource::EsModule(source),
            Some(v1::module::Source::Wasm(bytes)) => ModuleSource::Wasm(bytes),
            Some(v1::module::Source::WasmSlab(_) | v1::module::Source::Stream(_)) | None => {
                return Err(error(
                    v1::ErrorKind::InvalidArgument,
                    &format!("script {name}: module {} has no inline source", module.name),
                ))
            }
        };
        modules.push((module.name, source));
    }
    let compat = worker.compat.unwrap_or_default();
    Ok(WorkerConfigOptions {
        src: worker.src,
        script_name: worker.script_name,
        tenant: worker.tenant,
        do_classes: worker.do_classes,
        bindings: pairs(worker.bindings),
        r2_bindings: r2_bindings(worker.r2_bindings, worker.r2_remote_openers),
        d1_bindings: pairs(worker.d1_bindings),
        kv_bindings: pairs(worker.kv_bindings),
        queue_bindings: worker
            .queue_bindings
            .into_iter()
            .map(|binding| cellobjects::js::QueueBinding {
                environment: binding.environment,
                queue: binding.queue,
                delivery_delay: binding.delivery_delay,
            })
            .collect(),
        queue_consumers: worker
            .queue_consumers
            .into_iter()
            .map(|consumer| cellobjects::engine_api::QueueConsumerConfig {
                queue: consumer.queue,
                max_batch_size: consumer.max_batch_size.min(u32::from(u16::MAX)) as u16,
                max_batch_timeout: consumer.max_batch_timeout.min(u32::from(u16::MAX)) as u16,
                max_retries: consumer.max_retries.min(u32::from(u16::MAX)) as u16,
                dead_letter_queue: consumer.dead_letter_queue,
                max_concurrency: consumer
                    .max_concurrency
                    .map(|count| count.min(u32::from(u16::MAX)) as u16),
                retry_delay: consumer.retry_delay,
            })
            .collect(),
        workflow_bindings: worker
            .workflow_bindings
            .into_iter()
            .map(|binding| cellobjects::engine_api::WorkflowBinding {
                environment: binding.environment,
                workflow: binding.workflow,
                class: binding.class,
            })
            .collect(),
        vars: worker
            .vars
            .into_iter()
            .map(|binding| (binding.name, binding.value))
            .collect(),
        node: settings.node.clone(),
        modules,
        compat: cellobjects::js::Compat {
            delete_all_deletes_alarm: compat.delete_all_deletes_alarm,
            js_rpc: compat.js_rpc,
            fetcher_get_put_delete: compat.fetcher_get_put_delete,
            sqlite_vec: compat.sqlite_vec,
            websocket_standard_binary_type: compat.websocket_standard_binary_type,
            queue_json_messages: compat.queue_json_messages,
            rpc_params_dup_stubs: compat.rpc_params_dup_stubs,
        },
    })
}

fn d1_openers(worker: &mut v1::Worker) -> Vec<String> {
    let (openers, databases): (Vec<_>, Vec<_>) = std::mem::take(&mut worker.d1_bindings)
        .into_iter()
        .partition(|binding| binding.value.is_empty());
    worker.d1_bindings = databases;
    openers.into_iter().map(|binding| binding.name).collect()
}

fn crons(worker: &mut v1::Worker) -> Vec<String> {
    let (crons, vars): (Vec<_>, Vec<_>) = std::mem::take(&mut worker.vars)
        .into_iter()
        .partition(|var| var.name == cellobjects_engine_logic::cron::RESERVED_CLASS);
    worker.vars = vars;
    crons.into_iter().map(|var| var.value).collect()
}

fn r2_bindings(buckets: Vec<v1::Binding>, openers: Vec<String>) -> Vec<(String, String)> {
    let marker = cellobjects::host_channels::R2_REMOTE_OPENER;
    pairs(buckets)
        .into_iter()
        .chain(openers.into_iter().map(|name| (name, marker.to_string())))
        .collect()
}

fn pairs(bindings: Vec<v1::Binding>) -> Vec<(String, String)> {
    bindings
        .into_iter()
        .map(|binding| (binding.name, binding.value))
        .collect()
}

pub struct Generations {
    settings: Arc<EngineSettings>,
    alarms: AlarmObserver,
    state: RwLock<State>,
}

#[derive(Default)]
struct State {
    loaded: HashMap<u64, Arc<Generation>>,
    apps: HashMap<String, AppRuntime>,
}

struct AppRuntime {
    current: Option<u64>,
    cells: RuntimeManager,
}

impl Generations {
    pub fn new(settings: Arc<EngineSettings>, alarms: AlarmObserver) -> Self {
        Self {
            settings,
            alarms,
            state: RwLock::default(),
        }
    }

    pub fn cells(&self, app: &str) -> Option<RuntimeManager> {
        let state = self.state.read().expect("generation lock poisoned");
        let runtime = state.apps.get(app)?;
        runtime.current.map(|_| runtime.cells.clone())
    }

    pub fn insert(&self, generation: Generation) -> Result<(), v1::Error> {
        let mut state = self.state.write().expect("generation lock poisoned");
        if state.loaded.contains_key(&generation.id) {
            return Err(error(
                v1::ErrorKind::InvalidArgument,
                &format!("generation {} is already loaded", generation.id),
            ));
        }
        if !state.apps.contains_key(&generation.app) {
            let mut built = generation.built.lock().expect("generation lock poisoned");
            let Built::Loaded(first) = std::mem::replace(&mut *built, Built::Moving) else {
                unreachable!("a new generation is not adopted");
            };
            let options = RuntimeOptions {
                data_dir: self
                    .settings
                    .data_dir
                    .clone()
                    .unwrap_or_else(std::env::temp_dir),
                alarm_observer: self.alarms.clone(),
                node: self.settings.node.clone(),
                region: self.settings.region.clone(),
            };
            let cells = RuntimeManager::start(*first, options).map_err(|failure| {
                error(
                    v1::ErrorKind::Internal,
                    &format!("start the cell runtime: {failure:#}"),
                )
            })?;
            *built = Built::Adopted(cells.generation());
            state.apps.insert(generation.app.clone(), AppRuntime { cells, current: None });
        }
        state.loaded.insert(generation.id, Arc::new(generation));
        Ok(())
    }

    pub fn adopt(&self, id: u64) -> Result<Option<Arc<Generation>>, v1::Error> {
        let mut state = self.state.write().expect("generation lock poisoned");
        let Some(next) = state.loaded.get(&id).cloned() else {
            return Err(unknown_generation(id));
        };
        let app = state.apps.get_mut(&next.app).expect("a loaded generation has a cell runtime");
        if app.current == Some(id) {
            return Ok(None);
        }
        let cells = &app.cells;
        {
            let mut built = next.built.lock().expect("generation lock poisoned");
            match &*built {
                Built::Adopted(live) if Arc::ptr_eq(live, &cells.generation()) => {}
                Built::Adopted(_) => {
                    return Err(error(
                        v1::ErrorKind::InvalidArgument,
                        &format!("generation {id} was replaced; load it again under a new id"),
                    ))
                }
                Built::Moving => unreachable!("a generation moves under its lock"),
                Built::Loaded(_) => {
                    let Built::Loaded(loaded) = std::mem::replace(&mut *built, Built::Moving)
                    else {
                        unreachable!("checked above");
                    };
                    *built = Built::Adopted(cells.adopt(*loaded));
                }
            }
        }
        let previous = app.current.replace(id);
        Ok(previous.and_then(|previous| state.loaded.get(&previous).cloned()))
    }

    pub fn get(&self, id: u64) -> Result<InUse, v1::Error> {
        let state = self.state.read().expect("generation lock poisoned");
        let id = match id {
            0 => state.apps.get("").and_then(|app| app.current)
                .ok_or_else(|| error(v1::ErrorKind::NotFound, "no generation is adopted"))?,
            id => id,
        };
        let generation = state.loaded.get(&id).ok_or_else(|| unknown_generation(id))?;
        generation.entered.fetch_add(1, Ordering::Relaxed);
        Ok(InUse(generation.clone()))
    }

    pub fn census(&self) -> Vec<v1::PoolCensus> {
        let mut loaded: Vec<Arc<Generation>> = self
            .state
            .read()
            .expect("generation lock poisoned")
            .loaded
            .values()
            .cloned()
            .collect();
        loaded.sort_by_key(|generation| generation.id);
        loaded.iter().flat_map(|generation| generation.census()).collect()
    }

    pub async fn drained(&self, generation: Arc<Generation>) -> u64 {
        loop {
            let entered = generation.entered.load(Ordering::Relaxed);
            if generation.left.load(Ordering::Acquire) == entered && generation.is_drained() {
                let mut state = self.state.write().expect("generation lock poisoned");
                if generation.entered.load(Ordering::Relaxed) == entered {
                    state.loaded.remove(&generation.id);
                    return generation.id;
                }
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
}

fn unknown_generation(id: u64) -> v1::Error {
    error(
        v1::ErrorKind::NotFound,
        &format!("generation {id} is not loaded"),
    )
}
