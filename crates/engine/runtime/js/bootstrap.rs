// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use super::*;

type BootstrapCache = std::collections::HashMap<&'static str, std::sync::Arc<Vec<u8>>>;

macro_rules! static_source {
    ($name:ident, $file:literal) => {
        static $name: v8::OneByteConst =
            v8::String::create_external_onebyte_const(include_bytes!($file));
    };
}

struct BootstrapSource {
    name: &'static str,
    source: &'static v8::OneByteConst,
}

static_source!(WEBASSEMBLY_SOURCE, "webassembly.js"); // SHIELD
static_source!(TEXT_ENCODING_SOURCE, "text_encoding.js");
static_source!(URL_SEARCH_PARAMS_SOURCE, "url_search_params.js");
static_source!(URL_SOURCE, "url.js");
static_source!(ATOB_BTOA_SOURCE, "atob_btoa.js");
static_source!(HEADERS_SOURCE, "headers.js");
static_source!(STREAMS_SOURCE, "streams.js");
static_source!(WRITABLE_STREAM_SOURCE, "writable_stream.js");
static_source!(TEXT_ENCODING_STREAMS_SOURCE, "text_encoding_streams.js");
static_source!(MESSAGE_CHANNEL_SOURCE, "message_channel.js");
static_source!(EVENT_SOURCE_SOURCE, "event_source.js");
static_source!(CACHE_SOURCE, "cache.js");
static_source!(SOCKETS_SOURCE, "sockets.js");
static_source!(HTML_REWRITER_SOURCE, "html_rewriter.js");
static_source!(CRYPTO_SOURCE, "crypto.js");

static PRELUDE: &[BootstrapSource] = &[
    BootstrapSource {
        name: "webassembly.js", // SHIELD
        source: &WEBASSEMBLY_SOURCE, // SHIELD
    }, // SHIELD
    BootstrapSource {
        name: "text_encoding.js",
        source: &TEXT_ENCODING_SOURCE,
    },
    BootstrapSource {
        name: "url_search_params.js",
        source: &URL_SEARCH_PARAMS_SOURCE,
    },
    BootstrapSource {
        name: "url.js",
        source: &URL_SOURCE,
    },
    BootstrapSource {
        name: "atob_btoa.js",
        source: &ATOB_BTOA_SOURCE,
    },
    BootstrapSource {
        name: "headers.js",
        source: &HEADERS_SOURCE,
    },
    BootstrapSource {
        name: "streams.js",
        source: &STREAMS_SOURCE,
    },
    BootstrapSource {
        name: "writable_stream.js",
        source: &WRITABLE_STREAM_SOURCE,
    },
    BootstrapSource {
        name: "text_encoding_streams.js",
        source: &TEXT_ENCODING_STREAMS_SOURCE,
    },
];

static POST_HARNESS: &[BootstrapSource] = &[
    BootstrapSource {
        name: "message_channel.js",
        source: &MESSAGE_CHANNEL_SOURCE,
    },
    BootstrapSource {
        name: "event_source.js",
        source: &EVENT_SOURCE_SOURCE,
    },
    BootstrapSource {
        name: "cache.js",
        source: &CACHE_SOURCE,
    },
    BootstrapSource {
        name: "sockets.js",
        source: &SOCKETS_SOURCE,
    },
    BootstrapSource {
        name: "html_rewriter.js",
        source: &HTML_REWRITER_SOURCE,
    },
    BootstrapSource {
        name: "crypto.js",
        source: &CRYPTO_SOURCE,
    },
];

static HARNESS_SOURCE: v8::OneByteConst =
    v8::String::create_external_onebyte_const(HARNESS.as_bytes());

const HARNESS: &str = concat!(
    include_str!("json.js"), // SHIELD
    include_str!("harness.js"), // SHIELD
    include_str!("services/kv.js"), // SHIELD
    include_str!("services/loader.js"), // SHIELD
    include_str!("services/workflows.js"), // SHIELD
);

fn bootstrap_code_cache() -> &'static std::sync::Mutex<BootstrapCache> {
    static CACHE: std::sync::OnceLock<std::sync::Mutex<BootstrapCache>> =
        std::sync::OnceLock::new();
    CACHE.get_or_init(Default::default)
}

fn run_bootstrap_static_script<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    source: &'static BootstrapSource,
    arguments: &InternalArguments<'s>,
) -> Result<()> {
    let code = v8_strings::source(scope, source.source);
    run_internal_script(scope, Some(source.name), code, arguments)?;
    Ok(())
}

pub(super) fn run_internal_script<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    cache: Option<&'static str>,
    code: v8::Local<'s, v8::String>,
    arguments: &InternalArguments<'s>,
) -> Result<v8::Local<'s, v8::Value>> {
    use v8::script_compiler::CompileOptions;
    use v8::script_compiler::NoCacheReason;
    let name = cache.unwrap_or("lazy script");
    let cached = cache.and_then(|name| bootstrap_code_cache().lock().unwrap().get(name).cloned());
    let function = match cached {
        Some(bytes) => {
            let data = v8::script_compiler::CachedData::new(&bytes);
            let mut source = v8::script_compiler::Source::new_with_cached_data(code, None, data);
            let function = v8::script_compiler::compile_function(
                scope,
                &mut source,
                &arguments.names,
                &[],
                CompileOptions::ConsumeCodeCache,
                NoCacheReason::NoReason,
            )
            .ok_or_else(|| anyhow!("bootstrap compile {name}"))?;
            debug_assert!(
                !source.get_cached_data().is_some_and(|data| data.rejected()),
                "code cache rejected for {name}"
            );
            function
        }
        None => {
            let mut source = v8::script_compiler::Source::new(code, None);
            let options = match cache {
                Some(_) => CompileOptions::EagerCompile,
                None => CompileOptions::NoCompileOptions,
            };
            let function = v8::script_compiler::compile_function(
                scope,
                &mut source,
                &arguments.names,
                &[],
                options,
                NoCacheReason::NoReason,
            )
            .ok_or_else(|| anyhow!("bootstrap compile {name}"))?;
            if let Some((name, data)) = cache.zip(function.create_code_cache()) {
                bootstrap_code_cache()
                    .lock()
                    .unwrap()
                    .insert(name, std::sync::Arc::new(data.to_vec()));
            }
            function
        }
    };
    let receiver = scope.get_current_context().global(scope).into();
    function
        .call(scope, receiver, &arguments.values)
        .ok_or_else(|| anyhow!("bootstrap run {name}"))
}

fn shipping_harness_source<'s>(scope: &mut v8::PinScope<'s, '_>) -> v8::Local<'s, v8::String> {
    v8::String::new_from_onebyte_const(scope, &HARNESS_SOURCE).expect("static harness source")
}

pub(super) fn install_prelude<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    arguments: &InternalArguments<'s>,
) -> Result<()> {
    for source in PRELUDE {
        run_bootstrap_static_script(scope, source, arguments)?;
    }
    Ok(())
}

pub(super) fn install_harness<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    arguments: &InternalArguments<'s>,
) -> Result<()> {
    {
        let harness = shipping_harness_source(scope);
        run_internal_script(scope, Some("harness.js"), harness, arguments)?;
    }
    for source in POST_HARNESS {
        run_bootstrap_static_script(scope, source, arguments)?;
    }
    install_event_hooks(scope)
}

fn install_event_hooks(scope: &mut v8::PinScope) -> Result<()> {
    let hooks = EventHooks {
        begin_event: internal_global(scope, "__beginEvent")?,
        end_event: internal_global(scope, "__endEvent")?,
        advance_io_time: internal_global(scope, "__advanceIoTime")?,
        abort_incoming_request: internal_global(scope, "__abortIncomingRequest")?,
        request_signal_watched: internal_global(scope, "__requestSignalWatched")?, // SHIELD
    };
    actor_runtime_state(scope)
        .event_hooks
        .set(hooks)
        .map_err(|_| anyhow!("event hooks were already installed"))
}

fn internal_global(scope: &mut v8::PinScope, name: &str) -> Result<v8::Global<v8::Function>> {
    let function = internal_function(scope, name)?;
    Ok(v8::Global::new(scope, function))
}

pub(super) fn register_class(
    scope: &mut v8::PinScope,
    name: &str,
    cls: v8::Local<v8::Value>,
) -> Result<()> {
    let cell = cell_state(scope)?;
    let clk = v8::String::new(scope, "classes").unwrap();
    let classes = cell
        .get(scope, clk.into())
        .and_then(|value| value.to_object(scope))
        .ok_or_else(|| anyhow!("missing Durable Object class registry"))?;
    let nk = v8::String::new(scope, name).unwrap();
    classes.set(scope, nk.into(), cls);
    Ok(())
}

pub(super) fn populate_cf_exports(
    scope: &mut v8::PinScope,
    ns: v8::Local<v8::Object>,
    do_classes: &[String],
) -> Result<()> {
    let cf = internal_object(scope, "__cf")?;
    let exports = cf
        .get(scope, v8::String::new(scope, "exports").unwrap().into())
        .and_then(|value| value.to_object(scope))
        .ok_or_else(|| anyhow!("missing __cf.exports"))?;
    let cell = cell_state(scope)?;
    let make_ns: v8::Local<v8::Function> = cell
        .get(
            scope,
            v8::String::new(scope, "makeNamespace").unwrap().into(),
        )
        .and_then(|value| value.try_into().ok())
        .ok_or_else(|| anyhow!("missing __cell.makeNamespace"))?;
    let do_set: std::collections::HashSet<&str> = do_classes.iter().map(String::as_str).collect();
    let names = ns
        .get_own_property_names(scope, Default::default())
        .ok_or_else(|| anyhow!("no module export names"))?;
    for index in 0..names.length() {
        let name_value = names.get_index(scope, index).ok_or_else(|| anyhow!("export {index}"))?; // SHIELD
        let name = name_value.to_rust_string_lossy(scope);
        if name == "default" {
            continue;
        }
        let export_value = if do_set.contains(name.as_str()) {
            let arg = v8::String::new(scope, &name).unwrap().into();
            make_ns
                .call(scope, cell.into(), &[arg])
                .ok_or_else(|| anyhow!("makeNamespace({name}) failed"))?
        } else {
            ns.get(scope, name_value)
                .ok_or_else(|| anyhow!("export {name}"))?
        };
        let key = v8::String::new(scope, &name).unwrap();
        exports.set(scope, key.into(), export_value);
    }
    Ok(())
}

pub(super) fn inject_namespace_keys(
    scope: &mut v8::PinScope,
    tenant: &str, // SHIELD
    script_name: &str,
    do_classes: &[String],
) -> Result<()> {
    let cell = cell_state(scope)?;
    let keys_key = v8::String::new(scope, "namespaceKeys").unwrap();
    let keys = cell
        .get(scope, keys_key.into())
        .and_then(|value| value.to_object(scope))
        .ok_or_else(|| anyhow!("missing Durable Object namespace registry"))?;
    let script_key = v8::String::new(scope, "script").unwrap();
    let script_value = v8::String::new(scope, script_name).unwrap();
    cell.set(scope, script_key.into(), script_value.into());
    for class_name in do_classes {
        let class_key = v8::String::new(scope, class_name).unwrap();
        let namespace_key = super::namespace_key_for(tenant, script_name, class_name); // SHIELD
        let namespace_key = v8::String::new(scope, &namespace_key).unwrap();
        if !keys
            .set(scope, class_key.into(), namespace_key.into())
            .unwrap_or(false)
        {
            anyhow::bail!("could not register namespace key for {class_name}");
        }
    }
    Ok(())
}

pub(super) fn inject_crons(scope: &mut v8::PinScope, crons: &[String]) -> Result<()> {
    let cell = cell_state(scope)?;
    let list = v8::Array::new(scope, crons.len() as i32);
    for (index, cron) in crons.iter().enumerate() {
        let value = v8::String::new(scope, cron).ok_or_else(|| anyhow!("cron expression"))?;
        list.set_index(scope, index as u32, value.into());
    }
    let key = v8::String::new(scope, "crons").unwrap();
    cell.set(scope, key.into(), list.into());
    Ok(())
}

pub(super) fn inject_workflows(
    scope: &mut v8::PinScope,
    script_name: &str,
    workflow_bindings: &[WorkflowBinding],
) -> Result<()> {
    let cell = cell_state(scope)?;
    let map = v8::Object::new(scope);
    for binding in workflow_bindings {
        let key =
            v8::String::new(scope, &binding.workflow).ok_or_else(|| anyhow!("workflow name"))?;
        let value =
            v8::String::new(scope, &binding.class).ok_or_else(|| anyhow!("workflow class"))?;
        map.set(scope, key.into(), value.into());
    }
    let key = v8::String::new(scope, "workflows").unwrap();
    cell.set(scope, key.into(), map.into());
    if !workflow_bindings.is_empty() {
        alias_workflow_class(scope, cell, script_name)?;
    }
    Ok(())
}

pub(super) fn inject_containers(scope: &mut v8::PinScope) -> Result<()> {
    let cell = cell_state(scope)?;
    let map = v8::Object::new(scope);
    let key = v8::String::new(scope, "containers").unwrap();
    cell.set(scope, key.into(), map.into());
    Ok(())
}

fn alias_workflow_class(
    scope: &mut v8::PinScope,
    cell: v8::Local<v8::Object>,
    script_name: &str,
) -> Result<()> {
    let alias = crate::reserved::workflow_class(script_name); // SHIELD
    let alias = v8::String::new(scope, &alias).ok_or_else(|| anyhow!("workflow class name"))?;
    let base = v8::String::new(scope, crate::reserved::WORKFLOW_CLASS).unwrap(); // SHIELD
    for registry in ["classes", "doExports"] {
        let key = v8::String::new(scope, registry).unwrap();
        let table = cell
            .get(scope, key.into())
            .and_then(|value| value.to_object(scope))
            .ok_or_else(|| anyhow!("missing __cell.{registry}"))?;
        let value = table
            .get(scope, base.into())
            .ok_or_else(|| anyhow!("harness registered no {registry} entry for a workflow"))?;
        table.set(scope, alias.into(), value);
    }
    Ok(())
}

pub(super) fn inject_kv_limits(scope: &mut v8::PinScope) -> Result<()> {
    let cell = cell_state(scope)?;
    let limits = v8::Object::new(scope);
    let entries = crate::kv_blob::limits();
    for (name, value) in entries.as_object().expect("kv limits are an object") {
        let key = v8::String::new(scope, name).unwrap();
        let value: v8::Local<v8::Value> = match value {
            serde_json::Value::Bool(flag) => v8::Boolean::new(scope, *flag).into(),
            other => v8::Number::new(scope, other.as_f64().expect("kv limit")).into(),
        };
        limits.set(scope, key.into(), value);
    }
    let key = v8::String::new(scope, "kvLimits").unwrap();
    cell.set(scope, key.into(), limits.into());
    Ok(())
}

pub(super) fn inject_compatibility_flags(scope: &mut v8::PinScope, compat: Compat) -> Result<()> {
    let context = scope.get_current_context();
    let global = context.global(scope);
    let flags = v8::Object::new(scope);
    let set_flag = |scope: &mut v8::PinScope, name: &str, value: bool| {
        let key = v8::String::new(scope, name).unwrap();
        let value = v8::Boolean::new(scope, value);
        flags.set(scope, key.into(), value.into());
    };
    set_flag(scope, "upper_case_all_http_methods", true);
    set_flag(scope, "capture_async_api_throws", true);
    set_flag(
        scope,
        "delete_all_deletes_alarm",
        compat.delete_all_deletes_alarm,
    );
    set_flag(scope, "js_rpc", compat.js_rpc);
    set_flag(scope, "sqlite_vec", compat.sqlite_vec);
    set_flag(
        scope,
        "fetcher_no_get_put_delete",
        !compat.fetcher_get_put_delete,
    );
    let cloudflare = v8::Object::new(scope);
    let key = v8::String::new(scope, "compatibilityFlags").unwrap();
    cloudflare.set(scope, key.into(), flags.into());
    let key = v8::String::new(scope, "Cloudflare").unwrap();
    global.set(scope, key.into(), cloudflare.into());
    Ok(())
}

pub(super) fn build_env(scope: &mut v8::PinScope, config: &WorkerConfig) -> Result<()> {
    let bindings = config.bindings.as_slice();
    let r2_bindings = config.r2_bindings.as_slice();
    let d1_bindings = config.d1_bindings.as_slice();
    let kv_bindings = config.kv_bindings.as_slice();
    let queue_bindings = config.queue_bindings.as_slice();
    let workflow_bindings = config.workflow_bindings.as_slice();
    let vars = config.vars.as_slice();
    let services = config.services.as_slice();
    let asset_binding = config.asset_binding.as_deref();
    let src = {
        let mut lines = String::from("const e = __cellobjects.__cell.env;\n");
        for (bname, cname) in bindings {
            lines.push_str(&format!(
                "e[{:?}] = __cellobjects.__cell.makeNamespace({:?});\n",
                bname, cname
            ));
        }
        for (name, bucket) in r2_bindings {
            if bucket == crate::host_channels::R2_REMOTE_OPENER { // SHIELD
                lines.push_str(&format!(
                    "e[{:?}] = __cellobjects.__makeR2RemoteOpener({:?});\n", // SHIELD
                    name, name // SHIELD
                )); // SHIELD
                continue; // SHIELD
            } // SHIELD
            lines.push_str(&format!(
                "e[{:?}] = __cellobjects.__makeR2Bucket({:?}, {:?});\n",
                name, name, bucket
            ));
        }
        for (binding, id) in kv_bindings {
            lines.push_str(&format!(
                "e[{:?}] = __cellobjects.__makeKvNamespace({:?}, {:?});\n",
                binding,
                id,
                cellobjects_engine_logic::kv::cell_name(id, 0), // SHIELD
            ));
        }
        for binding in queue_bindings {
            lines.push_str(&format!(
                "e[{:?}] = __cellobjects.__makeQueue({:?}, {:?}, {});\n",
                binding.environment,
                binding.queue,
                cellobjects_engine_logic::queue::cell_name(&binding.queue), // SHIELD
                binding.delivery_delay,
            ));
        }
        for (name, database) in d1_bindings {
            lines.push_str(&format!(
                "e[{:?}] = __cellobjects.__makeD1Database({:?});\n",
                name, database
            ));
        }
        for name in &config.d1_openers { // SHIELD
            lines.push_str(&format!(
                "e[{:?}] = __cellobjects.__makeD1Opener({:?});\n", // SHIELD
                name, name // SHIELD
            ));
        }
        for binding in workflow_bindings {
            lines.push_str(&format!(
                "e[{:?}] = __cellobjects.__makeWorkflow({:?});\n",
                binding.environment, binding.workflow
            ));
        }
        for service in services {
            lines.push_str(&format!(
                "e[{}] = __cellobjects.__makeConfiguredServiceBinding({}, {}, {}, {});\n", // SHIELD
                serde_json::to_string(&service.name)?, // SHIELD
                serde_json::to_string(&service.name)?, // SHIELD
                serde_json::to_string(&service.script)?, // SHIELD
                serde_json::to_string(&service.entrypoint)?, // SHIELD
                serde_json::to_string(&service.props_json)?, // SHIELD
            ));
        }
        for (name, value) in vars {
            lines.push_str(&format!("e[{:?}] = {:?};\n", name, value));
        }
        if let Some(name) = asset_binding {
            lines.push_str(&format!(
                "e[{:?}] = __cellobjects.__makeAssetsBinding();\n", // SHIELD
                name // SHIELD
            ));
        }
        for name in &config.loader_bindings {
            lines.push_str(&format!("e[{:?}] = __cellobjects.__makeLoader();\n", name));
        }
        lines
    };
    run_internal_snippet(scope, &src).ok_or_else(|| anyhow!("env install failed"))?;
    if let Some(values) = &config.loader_env { // SHIELD
        let installer = internal_function(scope, "__installLoaderEnv")?;
        let bytes = super::bytes_value(scope, values.clone()); // SHIELD
        let tc = std::pin::pin!(v8::TryCatch::new(scope));
        let tc = &mut tc.init();
        let receiver = v8::undefined(tc).into();
        installer
            .call(tc, receiver, &[bytes])
            .ok_or_else(|| anyhow!("loader env install: {}", exc!(tc)))?;
    }
    Ok(())
}

pub(super) fn inject_queue_config(scope: &mut v8::PinScope, config: &WorkerConfig) -> Result<()> {
    let queue = crate::queue_policy::consumer_config(config)?;
    let source = format!(
        "const q = {queue};\n\
         const c = __cellobjects.__cell;\n\
         c.queueConsumers = q.consumers;\n\
         c.queueLeaseDurationMs = q.leaseDurationMs;\n\
         c.queueLimits = q.limits;"
    );
    run_internal_snippet(scope, &source).ok_or_else(|| anyhow!("queue config install failed"))?;
    Ok(())
}

pub(super) fn register_entrypoints(
    scope: &mut v8::PinScope,
    ns: v8::Local<v8::Object>,
) -> Result<()> {
    let cell = cell_state(scope)?;
    let key = v8::String::new(scope, "entrypoints").unwrap();
    let entrypoints = cell
        .get(scope, key.into())
        .and_then(|value| value.to_object(scope))
        .ok_or_else(|| anyhow!("missing entrypoint registry"))?;
    let key = v8::String::new(scope, "objectEntrypoints").unwrap();
    let object_entrypoints = cell
        .get(scope, key.into())
        .and_then(|value| value.to_object(scope))
        .ok_or_else(|| anyhow!("missing object-entrypoint registry"))?;
    let key = v8::String::new(scope, "doExports").unwrap();
    let do_exports = cell
        .get(scope, key.into())
        .and_then(|value| value.to_object(scope))
        .ok_or_else(|| anyhow!("missing doExports registry"))?;
    let key = v8::String::new(scope, "classes").unwrap();
    let classes = cell
        .get(scope, key.into())
        .and_then(|value| value.to_object(scope))
        .ok_or_else(|| anyhow!("missing Durable Object class registry"))?;
    let cf = internal_object(scope, "__cf")?;
    let key = v8::String::new(scope, "WorkerEntrypoint").unwrap();
    let entrypoint_base = cf
        .get(scope, key.into())
        .ok_or_else(|| anyhow!("missing WorkerEntrypoint base"))?;
    let key = v8::String::new(scope, "DurableObject").unwrap();
    let durable_base = cf
        .get(scope, key.into())
        .ok_or_else(|| anyhow!("missing DurableObject base"))?;
    let key = v8::String::new(scope, "WorkflowEntrypoint").unwrap();
    let workflow_base = cf
        .get(scope, key.into())
        .ok_or_else(|| anyhow!("missing WorkflowEntrypoint base"))?;
    let Some(names) = ns.get_own_property_names(scope, Default::default()) else {
        return Ok(());
    };
    let yes = v8::Boolean::new(scope, true);
    let extends = compile_fn(scope, EXTENDS_SRC)?;
    for index in 0..names.length() {
        let Some(name) = names.get_index(scope, index) else {
            continue;
        };
        let Some(value) = ns.get(scope, name) else {
            continue;
        };
        if !value.is_function() {
            if value.is_object() {
                object_entrypoints.set(scope, name, value);
            }
            continue;
        }
        if call_extends(scope, extends, value, entrypoint_base)? {
            entrypoints.set(scope, name, value);
        } else if call_extends(scope, extends, value, durable_base)? {
            do_exports.set(scope, name, yes.into());
            classes.set(scope, name, value);
        } else if !call_extends(scope, extends, value, workflow_base)? {
            classes.set(scope, name, value);
        }
    }
    Ok(())
}

pub(super) fn validate_workflow_classes(
    scope: &mut v8::PinScope,
    ns: v8::Local<v8::Object>,
    workflow_bindings: &[WorkflowBinding],
) -> Result<()> {
    if workflow_bindings.is_empty() {
        return Ok(());
    }
    let cf = internal_object(scope, "__cf")?;
    let key = v8::String::new(scope, "WorkflowEntrypoint").unwrap();
    let base = cf
        .get(scope, key.into())
        .ok_or_else(|| anyhow!("missing WorkflowEntrypoint base"))?;
    let extends = compile_fn(scope, EXTENDS_SRC)?;
    for binding in workflow_bindings {
        let class_name = binding.class.as_str();
        let key = v8::String::new(scope, class_name).unwrap();
        let class = ns
            .get(scope, key.into())
            .filter(|value| !value.is_undefined())
            .ok_or_else(|| {
                anyhow!("workflow class {class_name} is not exported by the Worker module")
            })?;
        if !class.is_function() || !call_extends(scope, extends, class, base)? {
            anyhow::bail!(
                "workflow class {class_name} must extend WorkflowEntrypoint \
                 from cloudflare:workers"
            );
        }
    }
    Ok(())
}

const EXTENDS_SRC: &str = "((cls, base) => { \
    const seen = new Set(); \
    for (let p = Reflect.getPrototypeOf(cls); p; p = Reflect.getPrototypeOf(p)) { \
        if (p === base) return true; \
        if (seen.has(p) || seen.size >= 1000) return false; \
        seen.add(p); \
    } \
    return false; })";

fn call_extends(
    scope: &mut v8::PinScope,
    extends: v8::Local<v8::Function>,
    class: v8::Local<v8::Value>,
    base: v8::Local<v8::Value>,
) -> Result<bool> {
    let tc = std::pin::pin!(v8::TryCatch::new(scope));
    let scope = &mut tc.init();
    let recv = v8::undefined(scope).into();
    match extends.call(scope, recv, &[class, base]) {
        Some(result) => Ok(result.is_true()),
        None => Err(anyhow!("inspect export prototype chain: {}", exc!(scope))),
    }
}

pub(super) fn inject_routing(scope: &mut v8::PinScope, node: &str) -> Result<()> {
    let src = format!("__cellobjects.__cell.node = {node:?};");
    run_internal_snippet(scope, &src).ok_or_else(|| anyhow!("routing install failed"))?;
    Ok(())
}

pub(super) fn adopt_cell(
    tc: &mut v8::PinScope,
    cell: &str,
    cell_storage: Option<CellStorage<'_>>,
    compat: Compat,
) -> Result<Option<i64>> {
    let owned = cell_storage.is_some();
    if let Some(cell_storage) = cell_storage {
        storage::open_at_epoch(
            cell,
            cell_storage.path,
            cell_storage.epoch,
            cell_storage.replicated_wake,
            cell_storage.vfs,
            compat.sqlite_vec,
        )
        .context("cell storage open failed")?;
    }
    finish_cell_adoption(tc, cell, owned)
}

pub(super) struct EmbeddedStartup {
    pub number: String, // SHIELD
    pub heard: Arc<storage::Heard>, // SHIELD
    pub file: storage::OpenFile, // SHIELD
    pub made_with: Arc<MadeWith>, // SHIELD
} // SHIELD

pub(super) struct MadeWith { // SHIELD
    pub id_sc: Vec<u8>,
    pub props_sc: Vec<u8>,
}

pub(super) fn adopt_embedded_cell(
    tc: &mut v8::PinScope,
    cell: &str,
    parent: &storage::StorageIdentity,
    startup: EmbeddedStartup,
    compat: Compat,
) -> Result<Option<i64>> {
    storage::open_embedded(cell, parent, startup.heard, startup.number, startup.file, compat.sqlite_vec) // SHIELD
        .context("facet storage open failed")?;
    let alarm = finish_cell_adoption(tc, cell, true)?;
    configure_facet(tc, cell, &startup.made_with)?; // SHIELD
    Ok(alarm) // SHIELD
} // SHIELD

pub(super) fn configure_facet(tc: &mut v8::PinScope, cell: &str, made_with: &MadeWith) -> Result<()> { // SHIELD
    let facet = storage::place_of(cell).context("the facet is not open")?; // SHIELD
    let cell_state = cell_state(tc)?;
    let configs_key = v8::String::new(tc, "facetConfigs").unwrap();
    let configs = cell_state
        .get(tc, configs_key.into())
        .and_then(|value| value.to_object(tc))
        .ok_or_else(|| anyhow!("missing facet config registry"))?;
    let config = v8::Object::new(tc);
    let id_key = v8::String::new(tc, "id").unwrap();
    let id_value =
        storage_ops::deserialize_storage_value(tc, storage::StoredValue::V8(made_with.id_sc.clone())) // SHIELD
            .ok_or_else(|| anyhow!("decode facet identity"))?;
    config.set(tc, id_key.into(), id_value);
    let props = if made_with.props_sc.is_empty() { // SHIELD
        v8::undefined(tc).into()
    } else {
        storage_ops::deserialize_storage_value(tc, storage::StoredValue::V8(made_with.props_sc.clone())) // SHIELD
            .ok_or_else(|| anyhow!("decode facet props"))?
    };
    let props_key = v8::String::new(tc, "props").unwrap();
    config.set(tc, props_key.into(), props);
    let depth_key = v8::String::new(tc, "depth").unwrap();
    let depth_value = v8::Integer::new(tc, facet.facet_path.len() as i32); // SHIELD
    config.set(tc, depth_key.into(), depth_value.into());
    let room_key = v8::String::new(tc, "room").unwrap(); // SHIELD
    let room = v8::String::new(tc, &facet.root_scope).unwrap(); // SHIELD
    config.set(tc, room_key.into(), room.into()); // SHIELD
    let cell_key = v8::String::new(tc, cell).unwrap();
    configs.set(tc, cell_key.into(), config.into());
    Ok(())
}

pub(super) fn finish_cell_adoption(tc: &mut v8::PinScope, cell: &str, owned: bool) -> Result<Option<i64>> {
    let state = actor_runtime_state(tc);
    if !owned {
        release_facets(tc, &state, cell); // SHIELD
    } // SHIELD
    if let Some(open) = turn_watch::open_instance(&state, cell) { // SHIELD
        open.begin_end(&state); // SHIELD
        turn_watch::forget(&state, &open); // SHIELD
        state.tcp.end_of_object(open.id(), STOPPING); // SHIELD
        if !owned { // SHIELD
            turn_watch::end_released(&state, &open, &released()); // SHIELD
        } // SHIELD
    } // SHIELD
    let source = format!("__cellobjects.__cell.release({cell:?});");
    run_internal_snippet(tc, &source).ok_or_else(|| anyhow!("adopt failed"))?;
    if !owned {
        storage::close(cell);
        return Ok(None);
    }
    let name = storage::get_actor_name(cell).context("read actor name")?;
    register_actor_name(tc, cell, name.as_deref())?;
    storage::get_alarm(cell) // SHIELD
}

pub(super) fn inject_storage_compatibility(scope: &mut v8::PinScope, compat: Compat) -> Result<()> {
    let by_fetcher = matches!(actor_runtime_state(scope).egress, EgressPolicy::Broker(_)); // SHIELD
    let source = format!(
        "const c = __cellobjects.__cell;\n\
         c.fetchesByFetcher = {by_fetcher};\n\
         c.deleteAllDeletesAlarm = {};\n\
         c.compat.jsRpc = {};\n\
         c.compat.fetcherGetPutDelete = {};\n\
         c.compat.websocketStandardBinaryType = {};\n\
         c.compat.queueJsonMessages = {};\n\
         c.compat.rpcParamsDupStubs = {};", // SHIELD for lines 793, 798-799
        compat.delete_all_deletes_alarm,
        compat.js_rpc,
        compat.fetcher_get_put_delete,
        compat.websocket_standard_binary_type,
        compat.queue_json_messages,
        compat.rpc_params_dup_stubs, // SHIELD
    );
    run_internal_snippet(scope, &source).ok_or_else(|| anyhow!("compatibility install failed"))?;
    Ok(())
}

pub(super) fn harness_env<'s>(
    scope: &mut v8::PinScope<'s, '_>,
) -> Result<v8::Local<'s, v8::Value>> {
    let cell = cell_state(scope)?;
    let ek = static_key(scope, &v8_strings::ENV);
    Ok(cell.get(scope, ek.into()).unwrap())
}

pub(super) fn begin_event_context<'s>(
    scope: &mut v8::PinScope<'s, '_>,
) -> Result<v8::Local<'s, v8::Value>> {
    let function = event_hook(scope, |hooks| &hooks.begin_event)?;
    let recv = v8::undefined(scope).into();
    function
        .call(scope, recv, &[])
        .ok_or_else(|| anyhow!("__beginEvent threw"))
}

pub(super) fn end_event_context<'s>(
    scope: &mut v8::PinScope<'s, '_>,
) -> Result<Option<v8::Local<'s, v8::Promise>>> {
    let function = event_hook(scope, |hooks| &hooks.end_event)?;
    let recv = v8::undefined(scope).into();
    let value = function
        .call(scope, recv, &[])
        .ok_or_else(|| anyhow!("__endEvent threw"))?;
    if value.is_null_or_undefined() {
        Ok(None)
    } else {
        Ok(Some(value.try_into().map_err(|_| {
            anyhow!("__endEvent did not return a promise")
        })?))
    }
}
