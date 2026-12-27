// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use super::*;

#[derive(Default)]
pub(super) struct Grants { // SHIELD
    routes: Vec<ServiceTarget>, // SHIELD
    pub(super) script: String, // SHIELD
    pub(super) name: String, // SHIELD
} // SHIELD

const LONGEST_NAME: usize = 128; // SHIELD

fn route_given( // SHIELD
    scope: &mut v8::PinScope,
    route: v8::Local<v8::Value>, // SHIELD
) -> Result<ServiceTarget, String> { // SHIELD
    let malformed = || "worker loader: malformed route of a Fetcher".to_string(); // SHIELD
    let route = v8::Local::<v8::Array>::try_from(route).map_err(|_| malformed())?; // SHIELD
    let part = |index| route.get_index(scope, index).ok_or_else(malformed); // SHIELD
    let (binding, export, props) = (part(0)?, part(1)?, part(2)?); // SHIELD
    Ok(service_target(scope, binding, export, props)) // SHIELD
} // SHIELD

pub(super) fn target( // SHIELD
    scope: &mut v8::PinScope,
    binding: v8::Local<v8::Value>, // SHIELD
    export: v8::Local<v8::Value>, // SHIELD
    props: v8::Local<v8::Value>, // SHIELD
) -> Result<ServiceTarget, String> { // SHIELD
    let state = actor_runtime_state(scope);
    let Some(grants) = &state.grants else { // SHIELD
        return Ok(service_target(scope, binding, export, props)); // SHIELD
    }; // SHIELD
    let number = binding.is_uint32().then(|| binding.uint32_value(scope)).flatten(); // SHIELD
    number // SHIELD
        .and_then(|number| grants.routes.get(number as usize)) // SHIELD
        .cloned() // SHIELD
        .ok_or_else(|| "this loaded Worker holds no such binding".to_string()) // SHIELD
} // SHIELD

const AVAILABLE: [&[&str]; 5] = [ // SHIELD
    WORKS_ON_WHAT_IT_GETS, // SHIELD
    KNOWS_ITS_ISOLATE, // SHIELD
    ASKS_THE_OUTBOUND_POLICY, // SHIELD
    NEEDS_AN_OPEN_OBJECT, // SHIELD
    CHECKS_WHAT_IT_NAMES, // SHIELD
]; // SHIELD

#[rustfmt::skip] // SHIELD
const WORKS_ON_WHAT_IT_GETS: &[&str] = &[ // SHIELD
    "$$aesDecrypt", "$$aesEncrypt", "$$atob", "$$btoa", "$$digest", "$$hkdf", "$$hmacSign", // SHIELD
    "$$hmacVerify", "$$pbkdf2", "$$randomValues", "$$textDecoderLabel", "$$timingSafeEqual", // SHIELD
    "$$urlParse", "$$urlPatternMatchInput", "$$urlPatternParse", "__builtin_module", // SHIELD
    "__crypto_operation", "__sc_decode", "__sc_encode", "__structured_clone", // SHIELD
    "__util_constructor_name", "__util_preview_entries", "__util_promise_details", // SHIELD
    "__util_proxy_details", "__util_type_flags", "__zlib", // SHIELD
]; // SHIELD

#[rustfmt::skip] // SHIELD
const KNOWS_ITS_ISOLATE: &[&str] = &[ // SHIELD
    "$$textDecoderDecode", "$$textDecoderDecodeOnce", "$$textDecoderFree", "$$textDecoderNew", // SHIELD
    "__actor_abort", "__als_get", "__als_set", "__charge_subrequest", "__do_call_cancel", // SHIELD
    "__event_begin", "__event_depth", "__event_end", "__facet_caller", "__hold_origin", "__hr_cmd", "__hr_create", "__hr_end", "__hr_event", "__hr_free", "__hr_take", // SHIELD
    "__hr_write", "__http_stream_cancel", "__http_stream_read", "__http_stream_tee", // SHIELD
    "__instance_open", "__instance_reset", "__invocation_failed", "__io_context_id", "__isolate_condemn", // SHIELD
    "__json_cut", "__json_piece", "__json_plain_names", "__log", "__op_timer", "__op_timer_unrefed", "__origin_lives", "__pending_event_begin", // SHIELD
    "__pending_event_end", "__process_exit", "__release_origin", "__request_stream_create", // SHIELD
    "__request_stream_write", "__response_stream_close", "__response_stream_closed", // SHIELD
    "__response_stream_create", "__response_stream_write", "__rpc_signal_abort", "__rpc_signal_new", // SHIELD
    "__rpc_signal_poll", "__rpc_signal_release", "__rpc_signal_unsubscribe", "__rpc_signal_wait", // SHIELD
    "__running_object", // SHIELD
    "__tcp_abort", "__tcp_cancel", "__tcp_closed", "__tcp_end", "__tcp_let_go", "__tcp_read", // SHIELD
    "__tcp_refusal", "__tcp_starttls", "__tcp_write", "__timer_alloc", "__timer_cancel", "__vfs_mkdir", "__vfs_read_file", "__vfs_stat", // SHIELD
    "__wait_until", "__wait_until_active", "__wait_until_take", "__with_input_gate_context", // SHIELD
    "__with_origin_context", "__zlib_stream_drop", "__zlib_stream_end", "__zlib_stream_new", // SHIELD
    "__zlib_stream_push", // SHIELD
]; // SHIELD

const ASKS_THE_OUTBOUND_POLICY: &[&str] = // SHIELD
    &["__op_fetch", "__tcp_connect", "__ws_connect", "__ws_upgrade"]; // SHIELD

#[rustfmt::skip] // SHIELD
const NEEDS_AN_OPEN_OBJECT: &[&str] = &[ // SHIELD
    "__alarm_delete", "__alarm_get", "__facet_abort", "__facet_delete", "__facet_fetch", "__facet_rpc", // SHIELD
    "__sql_cursor_close", "__sql_cursor_next", "__sql_cursor_start", "__sql_database_size", // SHIELD
    "__sql_ingest", "__storage_cancel_pending_puts", "__storage_delete", "__storage_delete_all", // SHIELD
    "__storage_flush_pending_puts", "__storage_get", "__storage_get_many", "__storage_list", // SHIELD
    "__storage_put", "__storage_put_serialized", "__storage_queue_delete", "__storage_queue_put", // SHIELD
    "__storage_queue_put_many", "__storage_sync", // SHIELD
    "__storage_sync_list_next", "__storage_sync_list_start", // SHIELD
    "__storage_transaction_control", "__stub_event", "__transaction_sync", "__ws_accept", "__ws_accept_regular", // SHIELD
    "__ws_alloc", "__ws_attachment_set", "__ws_auto_response_get", "__ws_auto_response_set", // SHIELD
    "__ws_auto_response_ts", "__ws_check_owner", "__ws_close", "__ws_dial_scope", "__ws_ended", // SHIELD
    "__ws_list", "__ws_next", "__ws_prepare_worker_handoff", "__ws_request_context", "__ws_send", // SHIELD
    "__ws_send_binary", // SHIELD
]; // SHIELD

#[rustfmt::skip] // SHIELD
const CHECKS_WHAT_IT_NAMES: &[&str] = &[ // SHIELD
    "__gate_acquire", "__gate_outermost", "__gate_release", "__gate_section", // SHIELD
    "__gate_stands", "__gate_wait", "__gate_waits_for_others", "__hangup_held", "__svc_call", // SHIELD
    "__svc_call_cancellable", "__svc_rpc", // SHIELD
]; // SHIELD


fn is_loaded(scope: &mut v8::PinScope) -> bool { // SHIELD
    actor_runtime_state(scope).grants.is_some() // SHIELD
} // SHIELD

pub(super) fn withhold_functions<'s>( // SHIELD
    scope: &mut v8::PinScope<'s, '_>,
    functions: &mut [v8::Local<'s, v8::Function>], // SHIELD
) { // SHIELD
    if !is_loaded(scope) { // SHIELD
        return; // SHIELD
    } // SHIELD
    let withheld = v8::Function::new(scope, op_withheld).unwrap(); // SHIELD
    for (name, function) in OP_NAMES.iter().zip(functions) { // SHIELD
        if !AVAILABLE.iter().any(|group| group.contains(name)) { // SHIELD
            *function = withheld; // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

fn op_withheld( // SHIELD
    scope: &mut v8::PinScope,
    _args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    loader_throw(scope, "not available in a loaded Worker"); // SHIELD
} // SHIELD

pub(super) fn forbid_new_code(scope: &mut v8::PinScope, context: v8::Local<v8::Context>) { // SHIELD
    context.set_allow_generation_from_strings(false); // SHIELD
    scope.set_allow_wasm_code_generation_callback(no_webassembly); // SHIELD
} // SHIELD

unsafe extern "C" fn no_webassembly( // SHIELD
    _context: v8::Local<v8::Context>, // SHIELD
    _source: v8::Local<v8::String>, // SHIELD
) -> bool { // SHIELD
    false // SHIELD
} // SHIELD

pub(super) fn named_object(scope: &mut v8::PinScope, named: v8::Local<v8::Value>) -> Option<String> { // SHIELD
    let named = named.to_rust_string_lossy(scope); // SHIELD
    storage::activation_epoch(&named).is_some().then_some(named) // SHIELD
} // SHIELD

pub(super) fn works_for(scope: &mut v8::PinScope, request: RequestId) -> bool { // SHIELD
    event_context(scope).host_request() == Some(request) // SHIELD
}


const DEFAULT_MAX_DYNAMIC_WORKER_CODE_SIZE: usize = 64 * 1024 * 1024;
const MAX_DYNAMIC_WORKER_ENV_SIZE: usize = 1024 * 1024;

fn dynamic_worker_code_limit() -> usize {
    static LIMIT: OnceLock<usize> = OnceLock::new();
    *LIMIT.get_or_init(|| {
        crate::env_vars::positive_or(
            "CELLOBJECTS_MAX_DYNAMIC_WORKER_CODE_BYTES",
            DEFAULT_MAX_DYNAMIC_WORKER_CODE_SIZE,
        )
        .expect("validated CELLOBJECTS_MAX_DYNAMIC_WORKER_CODE_BYTES")
    })
}

const MAX_DYNAMIC_WORKER_PROPS_SIZE: usize = 1024 * 1024;

pub(super) fn loader_props_bytes(value: v8::Local<v8::Value>) -> Result<Vec<u8>, String> { // SHIELD
    let props = if value.is_undefined() {
        Vec::new()
    } else {
        view_bytes(value)
            .ok_or_else(|| "worker loader: the props are not a typed array".to_string())?
    };
    if props.len() > MAX_DYNAMIC_WORKER_PROPS_SIZE {
        return Err(format!(
            "Dynamic Worker props size ({} bytes) exceeds the maximum \
             allowed size of {MAX_DYNAMIC_WORKER_PROPS_SIZE} bytes.",
            props.len()
        ));
    }
    Ok(props)
}

#[derive(Clone)]
pub(super) enum LoaderState { // SHIELD
    Loading,
    Ready(Arc<crate::pool::Slot>),
    Failed(Arc<str>),
}

#[derive(Clone, Eq, PartialEq)]
pub(super) struct LoaderPrincipal { // SHIELD
    script: Arc<str>,
    generation: crate::generation::GenerationId,
}

#[derive(Clone, Eq, PartialEq)]
pub(super) struct LoaderOwner { // SHIELD
    pub(super) id: u64, // SHIELD
    principal: LoaderPrincipal,
}

impl LoaderOwner {
    pub(super) fn fresh(script: &str, generation: crate::generation::GenerationId) -> Self { // SHIELD
        Self {
            id: LOADER_NEXT_OWNER.fetch_add(1, Ordering::Relaxed),
            principal: LoaderPrincipal {
                script: Arc::from(script),
                generation,
            },
        }
    }
}

pub(super) struct LoaderEntry { // SHIELD
    owner: LoaderOwner,
    isolate: std::sync::Weak<crate::pool::Slot>, // SHIELD
    pub(super) state: tokio::sync::watch::Receiver<LoaderState>, // SHIELD
}

pub(super) type LoaderRegistry = HashMap<(u64, u64), LoaderEntry>; // SHIELD
static LOADER_REGISTRY: OnceLock<std::sync::Mutex<LoaderRegistry>> = OnceLock::new();
static LOADER_NEXT_ID: AtomicU64 = AtomicU64::new(1);
static LOADER_NEXT_OWNER: AtomicU64 = AtomicU64::new(1);

pub(super) fn loader_registry() -> &'static std::sync::Mutex<LoaderRegistry> { // SHIELD
    LOADER_REGISTRY.get_or_init(|| std::sync::Mutex::new(HashMap::new()))
}

fn loaded_worker(scope: &mut v8::PinScope, id: u64) -> Option<(u64, u64)> { // SHIELD
    let owner = scope.get_slot::<LoaderOwner>()?.id; // SHIELD
    Some((owner, id)) // SHIELD
} // SHIELD

pub(super) fn loaded_worker_state( // SHIELD
    scope: &mut v8::PinScope,
    id: u64,
) -> Option<tokio::sync::watch::Receiver<LoaderState>> { // SHIELD
    let worker = loaded_worker(scope, id)?; // SHIELD
    let registry = loader_registry().lock().unwrap(); // SHIELD
    Some(registry.get(&worker)?.state.clone()) // SHIELD
} // SHIELD

pub(super) fn take_loader_owner(owner: &LoaderOwner) -> Vec<tokio::sync::watch::Receiver<LoaderState>> { // SHIELD
    let mut registry = loader_registry().lock().unwrap();
    let ids: Vec<(u64, u64)> = registry // SHIELD
        .iter()
        .filter_map(|(id, entry)| (&entry.owner == owner).then_some(*id))
        .collect();
    ids.into_iter()
        .filter_map(|id| registry.remove(&id).map(|entry| entry.state))
        .collect()
}

const MAX_LOADED_WORKERS: usize = 256;
const MAX_LOADED_WORKERS_PER_PRINCIPAL: usize = MAX_LOADED_WORKERS - 1;
const CROWDED: usize = MAX_LOADED_WORKERS / 4 * 3; // SHIELD
const LOADS_PER_COLLECTION: u64 = 32; // SHIELD

const START_BOUND: std::time::Duration = std::time::Duration::from_secs(30); // SHIELD

fn admit_loaded_worker(
    owner: LoaderOwner,
    state: tokio::sync::watch::Receiver<LoaderState>,
) -> Result<(u64, bool), String> { // SHIELD
    let mut registry = loader_registry().lock().unwrap();
    let live = || registry.values().filter(|entry| !matches!(*entry.state.borrow(), LoaderState::Failed(_))); // SHIELD
    let places = live().count(); // SHIELD
    let principal_limit = MAX_LOADED_WORKERS_PER_PRINCIPAL;
    let principal_count = live().filter(|entry| entry.owner.principal == owner.principal).count(); // SHIELD
    if principal_count >= principal_limit {
        return Err(format!(
            "worker loader: too many loaded workers for script \"{}\" in generation {} (limit {principal_limit})",
            owner.principal.script, owner.principal.generation
        ));
    }
    if places >= MAX_LOADED_WORKERS { // SHIELD
        return Err(format!(
            "worker loader: too many loaded workers (limit {MAX_LOADED_WORKERS})"
        ));
    }

    let id = LOADER_NEXT_ID.fetch_add(1, Ordering::Relaxed);
    let isolate = crate::pool::current_slot().map(|slot| Arc::downgrade(&slot)).unwrap_or_default(); // SHIELD
    registry.insert((owner.id, id), LoaderEntry { owner, isolate, state }); // SHIELD
    Ok((id, places >= CROWDED && id.is_multiple_of(LOADS_PER_COLLECTION))) // SHIELD
} // SHIELD

struct CollectedForPlaces(std::time::Instant); // SHIELD

fn collect_everywhere(scope: &mut v8::PinScope, own: u64) { // SHIELD
    collect_for_places(scope); // SHIELD
    let mut isolates = HashMap::new(); // SHIELD
    for ((owner, _), entry) in loader_registry().lock().unwrap().iter() { // SHIELD
        if *owner != own { // SHIELD
            isolates.entry(*owner).or_insert_with(|| entry.isolate.clone()); // SHIELD
        } // SHIELD
    } // SHIELD
    for isolate in isolates.into_values() { // SHIELD
        asyncrt::op_handle().spawn_blocking(move || { // SHIELD
            if let Some(isolate) = isolate.upgrade() { // SHIELD
                isolate.collect_for_places(); // SHIELD
            }
        });
    }
}

pub(super) fn collect_for_places(scope: &mut v8::PinScope) -> bool { // SHIELD
    let now = std::time::Instant::now();
    if scope
        .get_slot::<CollectedForPlaces>() // SHIELD
        .is_some_and(|last| now.duration_since(last.0) < std::time::Duration::from_secs(1)) // SHIELD
    { // SHIELD
        return false;
    }
    scope.set_slot(CollectedForPlaces(now)); // SHIELD
    scope.low_memory_notification(); // SHIELD
    true // SHIELD
}

fn loader_invocation_limits(
    scope: &mut v8::PinScope,
    value: v8::Local<v8::Value>,
) -> Result<Option<ResourceLimits>, String> {
    from_js::value(scope, value) // SHIELD
        .map_err(|error| format!("worker loader: invalid invocation limits: {error}"))
}

fn loaded_modules( // SHIELD
    scope: &mut v8::PinScope,
    given: v8::Local<v8::Value>, // SHIELD
) -> Result<Vec<(String, ModuleSource)>, String> { // SHIELD
    let given = v8::Local::<v8::Array>::try_from(given).map_err(|_| "the modules are not an array")?; // SHIELD
    let mut modules = Vec::new();
    for index in 0..given.length() { // SHIELD
        let module = loaded_module(scope, given, index); // SHIELD
        modules.push(module.ok_or_else(|| format!("module {index} is malformed"))?); // SHIELD
    } // SHIELD
    Ok(modules) // SHIELD
} // SHIELD

fn loaded_module( // SHIELD
    scope: &mut v8::PinScope,
    given: v8::Local<v8::Array>, // SHIELD
    index: u32, // SHIELD
) -> Option<(String, ModuleSource)> { // SHIELD
    let module = v8::Local::<v8::Array>::try_from(given.get_index(scope, index)?).ok()?; // SHIELD
    let kind = module.get_index(scope, 1)?.to_rust_string_lossy(scope); // SHIELD
    let value = module.get_index(scope, 2)?; // SHIELD
    let source = match kind.as_str() { // SHIELD
        "js" => ModuleSource::EsModule(value.to_rust_string_lossy(scope)), // SHIELD
        "text" => ModuleSource::Text(value.to_rust_string_lossy(scope)), // SHIELD
        "json" => ModuleSource::Json(value.to_rust_string_lossy(scope)), // SHIELD
        "data" => ModuleSource::Data(view_bytes(value)?.into()), // SHIELD
        "wasm" => match v8::Local::<v8::WasmModuleObject>::try_from(value) { // SHIELD
            Ok(compiled) => { // SHIELD
                let compiled = compiled.get_compiled_module(); // SHIELD
                ModuleSource::Wasm(bytes::Bytes::copy_from_slice(compiled.get_wire_bytes_ref())) // SHIELD
            } // SHIELD
            Err(_) => ModuleSource::Wasm(view_bytes(value)?.into()), // SHIELD
        }, // SHIELD
        _ => return None,
    };
    let name = module.get_index(scope, 0)?.to_rust_string_lossy(scope); // SHIELD
    Some((name, source)) // SHIELD
} // SHIELD

pub(super) async fn loaded_worker_slot( // SHIELD
    mut state: tokio::sync::watch::Receiver<LoaderState>,
) -> Result<Arc<crate::pool::Slot>, String> {
    loop {
        match state.borrow().clone() {
            LoaderState::Ready(slot) => return Ok(slot),
            LoaderState::Failed(error) => return Err(error.to_string()),
            LoaderState::Loading => {}
        }
        state
            .changed()
            .await
            .map_err(|_| "worker loader: load task dropped".to_string())?;
    }
}

pub(super) fn op_loader_load( // SHIELD
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let generation = current_generation(scope);
    let code: serde_json::Value = match from_js::value(scope, args.get(0)) { // SHIELD
        Ok(code) => code,
        Err(e) => return loader_throw(scope, &format!("worker loader: {e}")),
    };
    for field in ["allowExperimental", "streamingTails"] { // SHIELD
        if code.get(field).is_some() { // SHIELD
            let refusal = format!("worker loader: WorkerCode field `{field}` is not supported"); // SHIELD
            return loader_throw(scope, &refusal); // SHIELD
        } // SHIELD
    }
    let limits = match code.get("limits") {
        Some(value) => match serde_json::from_value::<ResourceLimits>(value.clone()) {
            Ok(limits) => Some(limits),
            Err(error) => {
                return loader_throw(scope, &format!("worker loader: invalid limits: {error}"));
            }
        },
        None => None,
    };
    let limits = effective_resource_limits(actor_runtime_state(scope).resource_limits, limits); // SHIELD
    let tail_reporting = args.get(5).boolean_value(scope); // SHIELD
    let Some(main) = code.get("mainModule").and_then(|v| v.as_str()) else {
        return loader_throw(scope, "worker loader: missing mainModule");
    };
    let mut modules = match loaded_modules(scope, args.get(1)) { // SHIELD
        Ok(modules) => modules, // SHIELD
        Err(error) => return loader_throw(scope, &format!("worker loader: {error}")),
    };
    let found = modules.iter().position(|(name, _)| name == main).map(|at| modules.remove(at).1); // SHIELD
    let Some(ModuleSource::EsModule(src)) = found else { // SHIELD
        return loader_throw(scope, &format!("worker loader: the main module {main:?} is missing or is no JavaScript")); // SHIELD
    }; // SHIELD
    let code_size = src.len() + modules.iter().map(|(_, source)| source.size()).sum::<usize>(); // SHIELD
    let max_code_bytes = dynamic_worker_code_limit();
    if code_size > max_code_bytes {
        return loader_throw(
            scope,
            &format!(
                "Dynamic Worker code size ({code_size} bytes) exceeds the \
                 maximum allowed size of {max_code_bytes} bytes."
            ),
        );
    }
    let env_arg = args.get(3); // SHIELD
    let mut grants = Grants { // SHIELD
        script: actor_runtime_state(scope).script_name.clone(), // SHIELD
        name: args.get(6).to_rust_string_lossy(scope).chars().take(LONGEST_NAME).collect(), // SHIELD
        ..Default::default()
    };
    let loader_env = if env_arg.is_undefined() {
        None
    } else {
        let Some(bytes) = view_bytes(env_arg) else {
            return loader_throw(scope, "worker loader: env is not a typed array");
        };
        let routes_arg = args.get(4); // SHIELD
        let Ok(route_entries) = v8::Local::<v8::Array>::try_from(routes_arg) else {
            return loader_throw(scope, "worker loader: env routes are not an array");
        };
        let mut total_size = bytes.len();
        for index in 0..route_entries.length() {
            let entry = route_entries.get_index(scope, index).unwrap(); // SHIELD
            let route = match route_given(scope, entry) { // SHIELD
                Ok(route) => route,
                Err(error) => return loader_throw(scope, &error),
            };
            if let ServiceTarget::OwnExport { props, .. } = &route { // SHIELD
                total_size = total_size.saturating_add(props.len());
            }
            grants.routes.push(route); // SHIELD
        }
        if total_size > MAX_DYNAMIC_WORKER_ENV_SIZE {
            return loader_throw(
                scope,
                &format!(
                    "Dynamic Worker env size ({total_size} bytes) exceeds the maximum \
                     allowed size of {MAX_DYNAMIC_WORKER_ENV_SIZE} bytes.",
                ),
            );
        }
        Some(bytes)
    };
    let outbound = args.get(2);
    let egress = if outbound.is_undefined() {
        actor_runtime_state(scope).egress.clone()
    } else if outbound.is_null() {
        EgressPolicy::Deny
    } else {
        match route_given(scope, outbound) { // SHIELD
            Ok(target) => EgressPolicy::Broker(OutboundBroker { generation, target }), // SHIELD
            Err(error) => return loader_throw(scope, &error),
        }
    };
    let owner = scope
        .get_slot::<LoaderOwner>()
        .expect("Worker isolate has a Loader owner")
        .clone();
    let mut compat = crate::worker_compat(&serde_json::json!({
        "compatibility_date": code.get("compatibilityDate"),
        "compatibility_flags": code.get("compatibilityFlags"),
    }));
    compat.js_rpc = true;
    let handle = match tokio::runtime::Handle::try_current() {
        Ok(handle) => handle,
        Err(error) => return loader_throw(scope, &format!("worker loader: {error}")),
    };
    let app_waits = scope // SHIELD
        .get_slot::<Arc<ActorRuntimeState>>()
        .map(|state| state.app_waits) // SHIELD
        .unwrap_or_default();
    let application = application(scope); // SHIELD
    let own = owner.id; // SHIELD
    let (loaded, state) = tokio::sync::watch::channel(LoaderState::Loading);
    let (id, collect) = match admit_loaded_worker(owner, state) { // SHIELD
        Ok(admitted) => admitted, // SHIELD
        Err(error) => {
            collect_everywhere(scope, own); // SHIELD
            return loader_throw(scope, &error);
        }
    };
    if collect {
        scope.low_memory_notification(); // SHIELD
    } // SHIELD
    let config = Arc::new(
        WorkerConfig::new(WorkerConfigOptions {
            src,
            script_name: format!("__loader:{id}"),
            tenant: String::new(), // SHIELD
            do_classes: Vec::new(),
            bindings: Vec::new(),
            r2_bindings: Vec::new(),
            d1_bindings: Vec::new(),
            kv_bindings: Vec::new(),
            queue_bindings: Vec::new(),
            queue_consumers: Vec::new(),
            workflow_bindings: Vec::new(),
            vars: Vec::new(),
            node: String::new(),
            modules,
            compat,
        })
        .into_dynamic_worker(application, grants) // SHIELD
        .with_main_module_name(main.to_string())
        .with_generation(generation)
        .with_egress(egress)
        .with_resource_limits(limits)
        .with_app_waits(app_waits) // SHIELD
        .with_tail_reporting(tail_reporting)
        .with_loader_env(loader_env),
    );
    handle.spawn(async move {
        let build: crate::pool::Build = Arc::new(move || { // SHIELD
            within_build_bound(START_BOUND, || Worker::load_config(config.clone())).map_err(|error| { // SHIELD
                if error.is::<BuildStopped>() { // SHIELD
                    return anyhow!("Script startup exceeded CPU time limit."); // SHIELD
                } // SHIELD
                error // SHIELD
            }) // SHIELD
        }); // SHIELD
        let first = build.clone(); // SHIELD
        let state = match tokio::task::spawn_blocking(move || first()).await { // SHIELD
            Ok(Ok(worker)) => LoaderState::Ready(crate::pool::Slot::loaded_worker(worker, build)), // SHIELD
            Ok(Err(error)) => LoaderState::Failed(Arc::from(format!("{error}"))),
            Err(error) => LoaderState::Failed(Arc::from(format!(
                "worker loader: load task failed: {error}"
            ))),
        };
        loaded.send_replace(state);
    });
    rv.set(v8::Number::new(scope, id as f64).into());
}

struct LoadedCall { // SHIELD
    event: Option<Arc<crate::runtime::RequestCancellationLifetime>>, // SHIELD
    caller: Option<Arc<Instance>>, // SHIELD
} // SHIELD

impl LoadedCall { // SHIELD
    fn answered(mut self) -> Arc<crate::runtime::RequestCancellationLifetime> { // SHIELD
        self.event.take().expect("a call is answered once") // SHIELD
    } // SHIELD

    fn abort(&self) { // SHIELD
        if let Some(event) = &self.event { // SHIELD
            event.publish_abort(); // SHIELD
        } // SHIELD
    } // SHIELD
} // SHIELD

impl Drop for LoadedCall { // SHIELD
    fn drop(&mut self) {
        let Some(event) = &self.event else { return }; // SHIELD
        match &self.caller { // SHIELD
            None => event.publish_abort(), // SHIELD
            Some(caller) if caller.cut().is_some() => event.publish_abort_for_shutdown(), // SHIELD
            Some(_) => {} // SHIELD
        } // SHIELD
        event.body_delivered(); // SHIELD
    } // SHIELD
} // SHIELD

fn begin_loaded( // SHIELD
    slot: Arc<crate::pool::Slot>,
    job: crate::WorkerJob,
    request: Option<RequestId>, // SHIELD
    caller: Option<Arc<Instance>>, // SHIELD
) -> (LoadedCall, tokio::task::JoinHandle<()>) { // SHIELD
    let event = crate::runtime::RequestCancellationLifetime::of_loaded_code(request); // SHIELD
    let driving = tokio::spawn(event.clone().drive_job(slot, job)); // SHIELD
    (LoadedCall { event: Some(event), caller }, driving) // SHIELD
} // SHIELD

async fn loaded_answer<T>( // SHIELD
    reply: tokio::sync::oneshot::Receiver<Result<T>>, // SHIELD
    driving: tokio::task::JoinHandle<()>, // SHIELD
    what: &str, // SHIELD
) -> Result<T, String> { // SHIELD
    match reply.await { // SHIELD
        Ok(answer) => answer.map_err(|error| format!("{error}")), // SHIELD
        Err(_) => Err(match driving.await {
            Err(error) => format!("loaded worker task died: {error}"), // SHIELD
            Ok(()) => format!("loaded worker dropped {what}"), // SHIELD
        }), // SHIELD
    } // SHIELD
} // SHIELD

async fn aborted(signal: Option<tokio::sync::oneshot::Receiver<Withdrawal>>) { // SHIELD
    match signal { // SHIELD
        Some(signal) => drop(signal.await), // SHIELD
        None => std::future::pending().await,
    }
}

struct LoadedBody { // SHIELD
    body: HttpChunkStream, // SHIELD
    event: Arc<crate::runtime::RequestCancellationLifetime>, // SHIELD
} // SHIELD

impl futures_util::Stream for LoadedBody { // SHIELD
    type Item = Result<Vec<u8>, String>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let next = std::task::ready!(self.body.as_mut().poll_next(context)); // SHIELD
        if !matches!(next, Some(Ok(_))) { // SHIELD
            self.event.body_delivered(); // SHIELD
        }
        std::task::Poll::Ready(next) // SHIELD
    } // SHIELD
} // SHIELD

impl Drop for LoadedBody { // SHIELD
    fn drop(&mut self) {
        self.event.body_delivered(); // SHIELD
    } // SHIELD
} // SHIELD

pub(super) fn op_loader_fetch( // SHIELD
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0).max(0) as u64;
    let url = args.get(1).to_rust_string_lossy(scope);
    let method = args.get(2).to_rust_string_lossy(scope);
    let entrypoint = args.get(6);
    if !entrypoint.is_string() {
        return loader_throw(scope, "worker loader: the entrypoint is not a string");
    }
    let entrypoint = entrypoint.to_rust_string_lossy(scope);
    let props = match loader_props_bytes(args.get(7)) {
        Ok(props) => props,
        Err(error) => return loader_throw(scope, &error),
    };
    let invocation_limits = match loader_invocation_limits(scope, args.get(8)) {
        Ok(limits) => limits,
        Err(error) => return loader_throw(scope, &error),
    };
    let entrypoint = Some(crate::WorkerFetchEntrypoint { // SHIELD
        name: entrypoint,
        props: props.into(), // SHIELD
        cf: args.get(11).to_rust_string_lossy(scope), // SHIELD
    });
    let stream_arg = args.get(5);
    let body = if stream_arg.is_number() {
        match body_named(scope, stream_arg, BodyEnd::Read) { // SHIELD
            Ok(body) => RequestBody::Stream(body), // SHIELD
            Err(error) => return loader_throw(scope, &format!("worker loader: {error}")),
        }
    } else {
        let Some(bytes) = view_bytes(args.get(3)) else {
            return loader_throw(
                scope,
                "worker loader: the request body is not a typed array",
            );
        };
        RequestBody::Bytes(bytes.into())
    };
    let headers: Vec<(String, String)> =
        match from_js::value(scope, args.get(4)) { // SHIELD
            Ok(headers) => headers,
            Err(error) => {
                return loader_throw(
                    scope,
                    &format!(
                        "worker loader: the request headers are not a name/value list: {error}"
                    ),
                )
            }
        };
    let want_tail_report = args.get(9).boolean_value(scope);
    let cancellable = args.get(10).boolean_value(scope);
    let (cancel_id, cancel, cancel_guard) = if cancellable {
        let (request_id, cancelled, guard) = cancellable_call(scope); // SHIELD
        (Some(request_id), Some(cancelled), Some(guard)) // SHIELD
    } else {
        (None, None, None)
    };
    let (tail_report, tail_receive) = if want_tail_report {
        let (send, receive) = tokio::sync::oneshot::channel();
        (Some(send), Some(receive))
    } else {
        (None, None)
    };
    let mut body_guard = match body.stream_id() {
        Some(stream_id) => match hand_on(scope, stream_id) { // SHIELD
            Ok(guard) => guard,
            Err(error) => return loader_throw(scope, &format!("worker loader: {error}")),
        },
        None => RequestBodyGuard::of(&body),
    };
    let loaded = loaded_worker_state(scope, id); // SHIELD
    let event = event_context(scope); // SHIELD
    let request = event.host_request(); // SHIELD
    let caller = event.instance.clone(); // SHIELD
    let gate = egress_gate_request(&event, cellobjects_engine_logic::Channel::Service); // SHIELD
    let answers = answer_bodies(scope); // SHIELD
    let async_id = asyncrt::enqueue(async move {
        let mut cancel_guard = cancel_guard;
        await_egress_gate(gate).await?;
        let state = loaded.ok_or_else(|| "worker loader: unknown worker".to_string())?;
        let slot = loaded_worker_slot(state).await?;
        let (reply, receive) = tokio::sync::oneshot::channel();
        let job = crate::WorkerJob::Fetch {
            queued_at: Instant::now(),
            entrypoint,
            invocation_limits,
            url,
            method,
            body,
            headers,
            request_id: None,
            tail_report,
            reply,
        };
        let (call, driving) = begin_loaded(slot, job, request, caller); // SHIELD
        let answer = loaded_answer(receive, driving, "response"); // SHIELD
        let answer = asyncrt::select_biased! { // SHIELD
            "an answer that is ready wins a tie with the caller's abort"; // SHIELD
            answer = answer => answer, // SHIELD
            _ = aborted(cancel) => { // SHIELD
                call.abort(); // SHIELD
                Err("service-binding caller disconnected".to_string()) // SHIELD
            } // SHIELD
        };
        if let Some(cancel_guard) = cancel_guard.as_mut() {
            cancel_guard.disarm();
        }
        let mut response = answer?; // SHIELD
        let event = call.answered(); // SHIELD
        body_guard.disarm();
        match response.stream.take() { // SHIELD
            Some(body) => response.stream = Some(Box::pin(LoadedBody { body, event })), // SHIELD
            None => event.body_delivered(), // SHIELD
        } // SHIELD
        encode_http_response(response, false, &answers) // SHIELD
    });
    let response = promise_for(scope, async_id);
    if let Some(request_id) = cancel_id {
        attach_cancel_id(scope, response, request_id);
    }
    let Some(tail_receive) = tail_receive else {
        rv.set(response);
        return;
    };
    let report_id = asyncrt::enqueue(async move {
        tail_receive
            .await
            .map_err(|error| format!("loaded worker dropped tail report: {error}"))
    });
    let report = promise_for(scope, report_id);
    let pair = v8::Array::new_with_elements(scope, &[response, report]);
    rv.set(pair.into());
}

pub(super) fn op_loader_rpc(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0).max(0) as u64;
    let entrypoint = args.get(1).to_rust_string_lossy(scope);
    let method = args.get(2).to_rust_string_lossy(scope);
    let call_args = view_bytes(args.get(3)).unwrap_or_default();
    let props = match loader_props_bytes(args.get(4)) {
        Ok(props) => props,
        Err(error) => return loader_throw(scope, &error),
    };
    let invocation_limits = match loader_invocation_limits(scope, args.get(5)) {
        Ok(limits) => limits,
        Err(error) => return loader_throw(scope, &error),
    };
    let loaded = loaded_worker_state(scope, id); // SHIELD
    let event = event_context(scope); // SHIELD
    let request = event.host_request(); // SHIELD
    let caller = event.instance.clone(); // SHIELD
    let gate = egress_gate_request(&event, cellobjects_engine_logic::Channel::Service); // SHIELD
    let async_id = asyncrt::enqueue(async move {
        await_egress_gate(gate).await?;
        let state = loaded.ok_or_else(|| "worker loader: unknown worker".to_string())?;
        let slot = loaded_worker_slot(state).await?;
        let (reply, receive) = tokio::sync::oneshot::channel();
        let job = crate::WorkerJob::Rpc {
            host_request: None, // SHIELD
            entrypoint,
            operation: crate::WorkerRpcOperation::Call {
                path: vec![method],
                args: call_args,
            },
            props: props.into(), // SHIELD
            invocation_limits,
            reply,
        };
        let (call, driving) = begin_loaded(slot, job, request, caller); // SHIELD
        let result = loaded_answer(receive, driving, "RPC result").await?; // SHIELD
        call.answered(); // SHIELD
        Ok(result) // SHIELD
    });
    rv.set(promise_for(scope, async_id));
}

pub(super) fn op_loader_drop(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    let id = args.get(0).integer_value(scope).unwrap_or(0).max(0) as u64;
    let dropped = loaded_worker(scope, id) // SHIELD
        .and_then(|worker| loader_registry().lock().unwrap().remove(&worker)); // SHIELD
    if let Some(entry) = dropped { // SHIELD
        asyncrt::op_handle().spawn(async move { drop(entry.state) });
    }
}
