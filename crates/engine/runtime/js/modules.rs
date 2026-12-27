// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use super::*;

macro_rules! static_source {
    ($name:ident, $file:literal) => {
        static $name: v8::OneByteConst =
            v8::String::create_external_onebyte_const(include_bytes!($file));
    };
}

static_source!(NODE_ASSERT_SOURCE, "node_assert.js");
static_source!(NODE_TIMERS_SOURCE, "node_timers.js");
static_source!(NODE_TEST_SOURCE, "node_test.js");
static_source!(NODE_UTIL_SOURCE, "node_util.js");
static_source!(NODE_EVENTS_SOURCE, "node_events.js");
static_source!(NODE_NET_SOURCE, "node_net.js"); // SHIELD
static_source!(NODE_OS_SOURCE, "node_os.js");
static_source!(NODE_PATH_SOURCE, "node_path.js");
static_source!(NODE_BUFFER_SOURCE, "node_buffer.js");
static_source!(NODE_CRYPTO_SOURCE, "node_crypto.js");
static_source!(NODE_ASYNC_HOOKS_SOURCE, "node_async_hooks.js");
static_source!(
    NODE_DIAGNOSTICS_CHANNEL_SOURCE,
    "node_diagnostics_channel.js"
);
static_source!(NODE_STREAM_SOURCE, "node_stream.js");
static_source!(
    IDENTITY_TRANSFORM_STREAM_SOURCE,
    "identity_transform_stream.js"
);
static_source!(COMPRESSION_STREAMS_SOURCE, "compression_streams.js");
static_source!(BYTE_STREAMS_SOURCE, "byte_streams.js");
static_source!(SET_IMMEDIATE_SOURCE, "set_immediate.js");
static_source!(URL_PATTERN_SOURCE, "url_pattern.js");

#[derive(Default)]
pub(super) struct SharedCompilation { // SHIELD
    state: std::sync::RwLock<CompilationState>, // SHIELD
} // SHIELD

#[derive(Default)]
struct CompilationState { // SHIELD
    bytecode: Option<Arc<[u8]>>, // SHIELD
    compiled: bool, // SHIELD
} // SHIELD

impl SharedCompilation { // SHIELD
    pub(super) fn compile<'s>( // SHIELD
        &self,
        scope: &mut v8::PinScope<'s, '_>,
        name: &str,
        src: &str,
    ) -> Option<v8::Local<'s, v8::Module>> {
        let shared = self.state.read().unwrap().bytecode.clone(); // SHIELD
        let (module, accepted) = compile(scope, name, src, shared.as_deref())?; // SHIELD
        if accepted { // SHIELD
            return Some(module);
        }
        let make = {
            let mut state = self.state.write().unwrap(); // SHIELD
            if let (Some(refused), Some(now)) = (&shared, &state.bytecode) { // SHIELD
                if Arc::ptr_eq(refused, now) { // SHIELD
                    tracing::warn!(%name, "V8 refused a module's shared bytecode"); // SHIELD
                    state.bytecode = None; // SHIELD
                } // SHIELD
            } // SHIELD
            state.bytecode.is_none() && std::mem::replace(&mut state.compiled, true) // SHIELD
        }; // SHIELD
        if make { // SHIELD
            if let Some(made) = module.get_unbound_module_script(scope).create_code_cache() { // SHIELD
                self.state.write().unwrap().bytecode = Some(Arc::from(&made[..])); // SHIELD
            } // SHIELD
        } // SHIELD
        Some(module)
    }


}

pub(super) fn compile_module<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    name: &str,
    src: &str,
) -> Option<v8::Local<'s, v8::Module>> {
    compile(scope, name, src, None).map(|(module, _)| module) // SHIELD
} // SHIELD

fn compile<'s>( // SHIELD
    scope: &mut v8::PinScope<'s, '_>,
    name: &str,
    src: &str,
    bytecode: Option<&[u8]>, // SHIELD
) -> Option<(v8::Local<'s, v8::Module>, bool)> { // SHIELD
    use v8::script_compiler::CachedData; // SHIELD
    use v8::script_compiler::CompileOptions;
    use v8::script_compiler::NoCacheReason;
    use v8::script_compiler::Source; // SHIELD
    let name = v8::String::new(scope, name)?;
    let source = v8::String::new(scope, src)?;
    let origin = v8::ScriptOrigin::new(
        scope,
        name.into(),
        0,
        0,
        false,
        0,
        None,
        false,
        false,
        true,
        None,
    );
    let Some(bytecode) = bytecode else { // SHIELD
        let mut source = Source::new(source, Some(&origin)); // SHIELD
        let module = v8::script_compiler::compile_module(scope, &mut source)?; // SHIELD
        return Some((module, false)); // SHIELD
    }; // SHIELD
    let mut source = // SHIELD
        Source::new_with_cached_data(source, Some(&origin), CachedData::new(bytecode)); // SHIELD
    let module = v8::script_compiler::compile_module2( // SHIELD
        scope, // SHIELD
        &mut source, // SHIELD
        CompileOptions::ConsumeCodeCache,
        NoCacheReason::NoReason,
    )?;
    let refused = source.get_cached_data().is_none_or(|data| data.rejected()); // SHIELD
    Some((module, !refused)) // SHIELD
}

#[derive(Default)]
pub(super) struct ModuleRegistry {
    modules: Mutex<HashMap<String, v8::Global<v8::Module>>>,
    source_names: Mutex<Vec<(v8::Global<v8::Module>, String)>>,
    trusted: Mutex<Vec<v8::Global<v8::Module>>>,
    internals: Mutex<Option<v8::Global<v8::Module>>>,
    values: Mutex<Vec<(v8::Global<v8::Module>, v8::Global<v8::Value>)>>, // SHIELD
}

impl ModuleRegistry {
    fn register(
        &self,
        scope: &mut v8::PinScope,
        specs: impl IntoIterator<Item = String>,
        module: v8::Local<v8::Module>,
        trusted: bool,
        source_name: Option<&str>,
    ) {
        let global = v8::Global::new(scope, module);
        if trusted {
            self.trusted.lock().unwrap().push(global.clone());
        }
        if let Some(source_name) = source_name {
            self.source_names
                .lock()
                .unwrap()
                .push((global.clone(), source_name.to_string()));
        }
        let mut modules = self.modules.lock().unwrap();
        for spec in specs {
            modules.insert(spec, global.clone());
        }
    }

    fn source_name(
        &self,
        scope: &mut v8::PinScope,
        module: v8::Local<v8::Module>,
    ) -> Option<String> {
        self.source_names
            .lock()
            .unwrap()
            .iter()
            .find(|(registered, _)| v8::Local::new(scope, registered) == module)
            .map(|(_, name)| name.clone())
    }

    fn trusts(&self, scope: &mut v8::PinScope, module: v8::Local<v8::Module>) -> bool {
        self.trusted
            .lock()
            .unwrap()
            .iter()
            .any(|trusted| v8::Local::new(scope, trusted) == module)
    }
}

const INTERNALS_SPECIFIER: &str = "cellobjects:internals";

const PYTHON_HOST_SPECIFIER: &str = "cellobjects:python";

fn internals_module<'s>(scope: &mut v8::PinScope<'s, '_>) -> v8::Local<'s, v8::Module> {
    let registry = modreg(scope);
    let cached = registry
        .internals
        .lock()
        .unwrap()
        .as_ref()
        .map(|module| v8::Local::new(scope, module));
    if let Some(module) = cached {
        return module;
    }
    let name = v8::String::new(scope, INTERNALS_SPECIFIER).unwrap();
    let default = v8::String::new(scope, "default").unwrap();
    let module =
        v8::Module::create_synthetic_module(scope, name, &[default], internals_evaluation_steps);
    *registry.internals.lock().unwrap() = Some(v8::Global::new(scope, module));
    module
}

fn internals_evaluation_steps<'s>(
    context: v8::Local<'s, v8::Context>,
    module: v8::Local<'s, v8::Module>,
) -> Option<v8::Local<'s, v8::Value>> {
    v8::callback_scope!(unsafe scope, context);
    let internals = internals(scope);
    let default = v8::String::new(scope, "default").unwrap();
    module.set_synthetic_module_export(scope, default, internals.into())?;
    Some(v8::undefined(scope).into())
}

fn register_internal_stub(scope: &mut v8::PinScope, spec: &str, source: &str) {
    let Some(module) = compile_module(scope, spec, source) else {
        tracing::warn!(%spec, "module stub failed to compile");
        return;
    };
    modreg(scope).register(scope, [spec.to_string()], module, true, None);
}

fn modreg(scope: &mut v8::PinScope) -> Arc<ModuleRegistry> {
    scope
        .get_slot::<Arc<ModuleRegistry>>()
        .cloned()
        .expect("isolate has no module registry")
}

fn is_external(spec: &str) -> bool {
    if spec.starts_with("node:") || spec.starts_with("cloudflare:") || spec == PYTHON_HOST_SPECIFIER
    {
        return true;
    }
    BARE_NODE_BUILTINS.contains(&spec)
        || BARE_NODE_BUILTINS.contains(&spec.split('/').next().unwrap_or(""))
}

static IMPORT_RE: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
    regex::Regex::new(r#"\bimport(\s+[^;]*?|\s*[{*][^;]*?)\s*from\s*["']([^"']+)["']"#).unwrap()
});
static IMPORT_BRACES_RE: std::sync::LazyLock<regex::Regex> =
    std::sync::LazyLock::new(|| regex::Regex::new(r"\{([^}]*)\}").unwrap());

pub(super) type ExternalImports =
    std::collections::BTreeMap<String, std::collections::BTreeSet<String>>;

pub(super) fn scan_external_imports(src: &str) -> ExternalImports {
    let mut map = ExternalImports::default();
    for cap in IMPORT_RE.captures_iter(src) {
        if !is_external(&cap[2]) {
            continue;
        }
        let clause = cap[1].trim();
        let set = map.entry(cap[2].to_string()).or_default();
        if let Some(b) = IMPORT_BRACES_RE.captures(clause) {
            for part in b[1].split(',') {
                let name = part.split_whitespace().next().unwrap_or("");
                if !name.is_empty() && !name.starts_with("//") {
                    set.insert(name.to_string());
                }
            }
        }
        let head = clause
            .split(['{', '*'])
            .next()
            .unwrap_or("")
            .trim()
            .trim_end_matches(',')
            .trim();
        if !head.is_empty() {
            set.insert("default".into());
        }
        if clause.contains('*') {
            set.insert("*".into());
        }
    }
    map
}

struct LazyModule {
    specs: &'static [&'static str],
    global: &'static str,
    source: &'static v8::OneByteConst,
}

const LAZY_MODULES: &[LazyModule] = &[
    LazyModule {
        specs: &["assert", "node:assert"],
        global: "__assertModule",
        source: &NODE_ASSERT_SOURCE,
    },
    LazyModule {
        specs: &["assert/strict", "node:assert/strict"],
        global: "__assertStrictModule",
        source: &NODE_ASSERT_SOURCE,
    },
    LazyModule {
        specs: &["timers/promises", "node:timers/promises"],
        global: "__timersPromises",
        source: &NODE_TIMERS_SOURCE,
    },
    LazyModule {
        specs: &["test", "node:test", "node:test/reporters"],
        global: "__nodeTest",
        source: &NODE_TEST_SOURCE,
    },
    LazyModule {
        specs: &["util", "node:util"],
        global: "__utilModule",
        source: &NODE_UTIL_SOURCE,
    },
    LazyModule {
        specs: &["util/types", "node:util/types"],
        global: "__utilTypesModule",
        source: &NODE_UTIL_SOURCE,
    },
    LazyModule {
        specs: &["events", "node:events"],
        global: "__eventsModule",
        source: &NODE_EVENTS_SOURCE,
    },
    LazyModule {
        specs: &["net", "node:net"], // SHIELD
        global: "__netModule", // SHIELD
        source: &NODE_NET_SOURCE, // SHIELD
    },
    LazyModule {
        specs: &["os", "node:os"],
        global: "__osModule",
        source: &NODE_OS_SOURCE,
    },
    LazyModule {
        specs: &["path", "node:path", "path/posix", "node:path/posix"],
        global: "__pathModule",
        source: &NODE_PATH_SOURCE,
    },
    LazyModule {
        specs: &["path/win32", "node:path/win32"],
        global: "__pathWin32Module",
        source: &NODE_PATH_SOURCE,
    },
    LazyModule {
        specs: &["buffer", "node:buffer"],
        global: "__buffer",
        source: &NODE_BUFFER_SOURCE,
    },
    LazyModule {
        specs: &["crypto", "node:crypto"],
        global: "__cryptoModule",
        source: &NODE_CRYPTO_SOURCE,
    },
    LazyModule {
        specs: &["async_hooks", "node:async_hooks"],
        global: "__asyncHooksModule",
        source: &NODE_ASYNC_HOOKS_SOURCE,
    },
    LazyModule {
        specs: &["diagnostics_channel", "node:diagnostics_channel"],
        global: "__diagnosticsChannelModule",
        source: &NODE_DIAGNOSTICS_CHANNEL_SOURCE,
    },
    LazyModule {
        specs: &["stream", "node:stream"],
        global: "__streamModule",
        source: &NODE_STREAM_SOURCE,
    },
    LazyModule {
        specs: &["stream/promises", "node:stream/promises"],
        global: "__streamPromises",
        source: &NODE_STREAM_SOURCE,
    },
    LazyModule {
        specs: &["stream/web", "node:stream/web"],
        global: "__streamWeb",
        source: &NODE_STREAM_SOURCE,
    },
    LazyModule {
        specs: &["stream/consumers", "node:stream/consumers"],
        global: "__streamConsumers",
        source: &NODE_STREAM_SOURCE,
    },
];

struct LazyGlobal {
    names: &'static [&'static str],
    source: &'static v8::OneByteConst,
}

const LAZY_GLOBALS: &[LazyGlobal] = &[
    LazyGlobal {
        names: &["IdentityTransformStream", "FixedLengthStream"],
        source: &IDENTITY_TRANSFORM_STREAM_SOURCE,
    },
    LazyGlobal {
        names: &["CompressionStream", "DecompressionStream"],
        source: &COMPRESSION_STREAMS_SOURCE,
    },
    LazyGlobal {
        names: &[
            "ReadableByteStreamController",
            "ReadableStreamBYOBReader",
            "ReadableStreamBYOBRequest",
        ],
        source: &BYTE_STREAMS_SOURCE,
    },
    LazyGlobal {
        names: &["Buffer"],
        source: &NODE_BUFFER_SOURCE,
    },
    LazyGlobal {
        names: &["setImmediate", "clearImmediate"],
        source: &SET_IMMEDIATE_SOURCE,
    },
    LazyGlobal {
        names: &["URLPattern"],
        source: &URL_PATTERN_SOURCE,
    },
];

fn lazy_global_getter(
    scope: &mut v8::PinScope,
    name: v8::Local<v8::Name>,
    args: v8::PropertyCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let index = args.data().integer_value(scope).unwrap();
    if let Some(value) = install_lazy_global(scope, name, &LAZY_GLOBALS[index as usize]) { // SHIELD
        rv.set(value);
    }
}

fn install_lazy_global<'s>( // SHIELD
    scope: &mut v8::PinScope<'s, '_>,
    name: v8::Local<v8::Name>,
    group: &LazyGlobal, // SHIELD
) -> Option<v8::Local<'s, v8::Value>> {
    let code = v8_strings::source(scope, group.source);
    let arguments = internal_arguments(scope);
    let exports = super::bootstrap::run_internal_script(scope, None, code, &arguments).ok()?;
    let exports: v8::Local<v8::Object> = exports.try_into().ok()?; // SHIELD
    let global = scope.get_current_context().global(scope);
    for other in group.names {
        let key = v8::String::new(scope, other).unwrap();
        if name.strict_equals(key.into()) {
            continue;
        }
        let value = exports.get(scope, key.into())?;
        global.create_data_property(scope, key.into(), value);
    }
    exports.get(scope, name.into())
}

pub(super) fn install_lazy_globals(scope: &mut v8::PinScope) -> Result<()> {
    let global = scope.get_current_context().global(scope);
    for (i, group) in LAZY_GLOBALS.iter().enumerate() {
        let data = v8::Integer::new(scope, i as i32);
        for name in group.names {
            let key = v8::String::new(scope, name).unwrap();
            global.set_lazy_data_property_with_data(
                scope,
                key.into(),
                lazy_global_getter,
                data.into(),
                v8::PropertyAttribute::NONE,
                v8::SideEffectType::HasSideEffect,
                v8::SideEffectType::HasSideEffect,
            );
        }
    }
    Ok(())
}

fn eager_module_global(spec: &str) -> Option<&'static str> {
    Some(match spec {
        "fs" | "node:fs" => "__fs",
        "fs/promises" | "node:fs/promises" => "__fsPromises",
        "zlib" | "node:zlib" => "__zlibModule",
        _ => return None,
    })
}

fn install_lazy_module(scope: &mut v8::PinScope, spec: &str) -> Option<&'static LazyModule> {
    let module = LAZY_MODULES
        .iter()
        .find(|module| module.specs.contains(&spec))?;
    if internal_value(scope, module.global).is_some() {
        return Some(module);
    }
    let code = v8_strings::source(scope, module.source);
    let arguments = internal_arguments(scope);
    super::bootstrap::run_internal_script(scope, None, code, &arguments).ok()?;
    Some(module)
}

fn stub_source(spec: &str, names: &std::collections::BTreeSet<String>) -> String {
    let cf = spec == "cloudflare:workers";
    let cf_sockets = spec == "cloudflare:sockets";
    let cf_workflows = spec == "cloudflare:workflows";
    let python_host = spec == PYTHON_HOST_SPECIFIER;
    let lazy = LAZY_MODULES.iter().find(|m| m.specs.contains(&spec));
    let eager = eager_module_global(spec);
    let base = if cf {
        "__cellobjects.__cf".to_string()
    } else if cf_sockets {
        "__cellobjects.__cfSockets".to_string()
    } else if cf_workflows {
        "__cellobjects.__cfWorkflows".to_string()
    } else if python_host {
        "__cellobjects.__pythonHost".to_string()
    } else if let Some(m) = lazy {
        format!("__cellobjects.{}", m.global)
    } else if let Some(global) = eager {
        format!("__cellobjects.{global}")
    } else {
        format!(
            "__cellobjects.__nodeStubFor({})",
            serde_json::to_string(spec).unwrap()
        )
    };
    let mut out = internals_import();
    for (i, n) in names.iter().enumerate() { // SHIELD
        if n == "*" {
            continue;
        } else if n == "default" {
            out.push_str(&format!("export default {base};\n"));
        } else {
            let n = serde_json::to_string(n).unwrap(); // SHIELD
            out.push_str(&format!( // SHIELD
                "const __e{i} = {base}[{n}]; export {{ __e{i} as {n} }};\n" // SHIELD
            ));
        }
    }
    out
}

fn internals_import() -> String {
    format!("import __cellobjects from {INTERNALS_SPECIFIER:?};\n")
}

pub(super) fn register_stubs(scope: &mut v8::PinScope, config: &WorkerConfig) {
    let registry = modreg(scope);
    registry.modules.lock().unwrap().clear();
    registry.trusted.lock().unwrap().clear();
    for (spec, names) in &config.imports { // SHIELD
        install_lazy_module(scope, spec);
        let s = if names.contains("*") {
            full_surface_source(scope, spec, names).unwrap_or_else(|| stub_source(spec, names))
        } else {
            stub_source(spec, names)
        };
        register_internal_stub(scope, spec, &s);
    }
    tracing::debug!(
        mods = modreg(scope).modules.lock().unwrap().len(),
        "registered import stubs" // SHIELD
    );
}

fn register_sibling_module(scope: &mut v8::PinScope, name: &str, source: &str) { // SHIELD
    let module = compile_module(scope, name, source); // SHIELD
    register_compiled_sibling(scope, name, module); // SHIELD
} // SHIELD

fn register_compiled_sibling(scope: &mut v8::PinScope, name: &str, module: Option<v8::Local<v8::Module>>) { // SHIELD
    let Some(m) = module else { // SHIELD
        tracing::warn!(%name, "sibling module failed to compile");
        return;
    };
    register_named_module(scope, name, m);
}

fn register_named_module(scope: &mut v8::PinScope, name: &str, module: v8::Local<v8::Module>) {
    let specs = [name.to_string(), format!("./{name}")]
        .into_iter()
        .flat_map(|spec| [format!("dyn:{spec}"), spec]);
    modreg(scope).register(scope, specs, module, false, Some(name)); // SHIELD
}

#[derive(Default)]
struct CompiledWasmCache {
    entries: HashMap<[u8; 32], (Arc<v8::CompiledWasmModule>, u64)>, // SHIELD
    tick: u64,
}

const MAX_COMPILED_WASM_MODULES: usize = 32;

impl CompiledWasmCache {
    fn get(&mut self, hash: &[u8; 32]) -> Option<Arc<v8::CompiledWasmModule>> { // SHIELD
        self.tick += 1;
        let tick = self.tick;
        self.entries.get_mut(hash).map(|(module, used)| {
            *used = tick;
            module.clone() // SHIELD
        })
    }

    fn insert(&mut self, hash: [u8; 32], module: v8::CompiledWasmModule) {
        if self.entries.len() >= MAX_COMPILED_WASM_MODULES {
            let lru = self
                .entries
                .iter()
                .min_by_key(|(_, (_, used))| *used)
                .map(|(hash, _)| *hash);
            if let Some(lru) = lru {
                self.entries.remove(&lru);
            }
        }
        self.tick += 1;
        self.entries.insert(hash, (Arc::new(module), self.tick)); // SHIELD
    }
}

fn compile_wasm<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    bytes: &[u8],
    hash: [u8; 32],
    cache: &Mutex<CompiledWasmCache>,
) -> Result<v8::Local<'s, v8::WasmModuleObject>, String> {
    let compiled = {
        let tc = std::pin::pin!(v8::TryCatch::new(scope));
        let tcs = &mut tc.init();
        match v8::WasmModuleObject::compile(tcs, bytes) {
            Some(module) => {
                cache
                    .lock()
                    .unwrap()
                    .insert(hash, module.get_compiled_module());
                Ok(v8::Global::new(tcs, module))
            }
            None => Err(exc!(tcs)),
        }
    };
    compiled.map(|module| v8::Local::new(scope, &module))
}

fn wasm_module<'s>( // SHIELD
    scope: &mut v8::PinScope<'s, '_>,
    bytes: &[u8],
) -> Result<v8::Local<'s, v8::WasmModuleObject>, String> {
    static COMPILED: OnceLock<Mutex<CompiledWasmCache>> = OnceLock::new();
    let cache = COMPILED.get_or_init(Default::default);
    use sha2::Digest;
    let hash: [u8; 32] = sha2::Sha256::digest(bytes).into();
    let compiled = cache.lock().unwrap().get(&hash); // SHIELD
    let cached = compiled.and_then(|compiled| v8::WasmModuleObject::from_compiled_module(scope, &compiled)); // SHIELD
    cached.map_or_else(|| compile_wasm(scope, bytes, hash, cache), Ok) // SHIELD
} // SHIELD

fn json_value<'s>(scope: &mut v8::PinScope<'s, '_>, text: &str) -> Result<v8::Local<'s, v8::Value>, String> { // SHIELD
    let text = v8::String::new(scope, text).ok_or("the text is too long")?; // SHIELD
    let value = { // SHIELD
        let tc = std::pin::pin!(v8::TryCatch::new(scope));
        let tcs = &mut tc.init();
        let mut found: v8::Local<v8::Value> = tcs.get_current_context().global(tcs).into(); // SHIELD
        for name in ["JSON", "parse"] { // SHIELD
            let name = v8::String::new(tcs, name).unwrap(); // SHIELD
            found = found.to_object(tcs).and_then(|object| object.get(tcs, name.into())).expect("the harness ran"); // SHIELD
        } // SHIELD
        let parse = v8::Local::<v8::Function>::try_from(found).expect("the harness ran"); // SHIELD
        let nothing = v8::undefined(tcs).into(); // SHIELD
        match parse.call(tcs, nothing, &[text.into()]) { // SHIELD
            Some(value) => v8::Global::new(tcs, value), // SHIELD
            None => return Err(exc!(tcs)), // SHIELD
        }
    };
    Ok(v8::Local::new(scope, &value)) // SHIELD
} // SHIELD

pub(super) fn register_value_modules(scope: &mut v8::PinScope, modules: &[(String, ModuleSource)]) -> Result<()> { // SHIELD
    for (name, source) in modules { // SHIELD
        let value = match source { // SHIELD
            ModuleSource::EsModule(_) => continue, // SHIELD
            ModuleSource::Text(text) => { // SHIELD
                v8::String::new(scope, text).map(Into::into).ok_or_else(|| "the text is too long".to_string()) // SHIELD
            } // SHIELD
            ModuleSource::Json(text) => json_value(scope, text), // SHIELD
            ModuleSource::Data(bytes) => Ok(array_buffer(scope, bytes.to_vec()).into()), // SHIELD
            ModuleSource::Wasm(bytes) => wasm_module(scope, bytes).map(Into::into), // SHIELD
        };
        if let Some(error) = take_execution_termination(scope) {
            return Err(error);
        }
        match value {
            Ok(value) => register_value_module(scope, name, value), // SHIELD
            Err(error) => {
                tracing::warn!(%name, %error, "a module without code failed to load"); // SHIELD
                let class = if matches!(source, ModuleSource::Wasm(_)) { "WebAssembly.CompileError" } else { "Error" }; // SHIELD
                let message = serde_json::to_string(&format!("{name} failed to compile: {error}")).unwrap();
                register_sibling_module(scope, name, &format!("throw new {class}({message}); export default undefined;")); // SHIELD
            }
        }
    }
    Ok(())
}

fn register_value_module(scope: &mut v8::PinScope, name: &str, value: v8::Local<v8::Value>) { // SHIELD
    let shown = v8::String::new(scope, name).unwrap(); // SHIELD
    let default = v8::String::new(scope, "default").unwrap();
    let module = v8::Module::create_synthetic_module(scope, shown, &[default], export_the_value); // SHIELD
    let entry = (v8::Global::new(scope, module), v8::Global::new(scope, value)); // SHIELD
    modreg(scope).values.lock().unwrap().push(entry); // SHIELD
    register_named_module(scope, name, module); // SHIELD
} // SHIELD

fn export_the_value<'s>( // SHIELD
    context: v8::Local<'s, v8::Context>,
    module: v8::Local<'s, v8::Module>,
) -> Option<v8::Local<'s, v8::Value>> {
    v8::callback_scope!(unsafe scope, context);
    let registry = modreg(scope);
    let value = {
        let mut values = registry.values.lock().unwrap(); // SHIELD
        let at = values.iter().position(|(registered, _)| v8::Local::new(scope, registered) == module); // SHIELD
        values.swap_remove(at.expect("every module without code has a value")).1 // SHIELD
    }; // SHIELD
    let value = v8::Local::new(scope, value); // SHIELD
    let default = v8::String::new(scope, "default").unwrap();
    module.set_synthetic_module_export(scope, default, value)?; // SHIELD
    Some(v8::undefined(scope).into())
}

pub(super) fn register_loader_modules(
    scope: &mut v8::PinScope,
    config: &WorkerConfig,
    main: v8::Local<v8::Module>,
) {
    register_named_module(scope, &config.main_module_name, main); // SHIELD
    for ((name, source), shared) in es_module_sources(&config.modules).zip(&config.module_bytecode) { // SHIELD
        let module = shared.compile(scope, name, source); // SHIELD
        register_compiled_sibling(scope, name, module); // SHIELD
    }
}

pub(super) fn resolve_external<'s>(
    context: v8::Local<'s, v8::Context>,
    specifier: v8::Local<'s, v8::String>,
    _a: v8::Local<'s, v8::FixedArray>,
    referrer: v8::Local<'s, v8::Module>,
) -> Option<v8::Local<'s, v8::Module>> {
    v8::callback_scope!(unsafe scope, context);
    let spec = specifier.to_rust_string_lossy(scope);
    let registry = modreg(scope);
    if spec == INTERNALS_SPECIFIER {
        if registry.trusts(scope, referrer) {
            return Some(internals_module(scope));
        }
        let message = v8::String::new(scope, "cellobjects:internals is not importable").unwrap();
        let exception = v8::Exception::type_error(scope, message);
        scope.throw_exception(exception);
        return None;
    }
    let resolved = registry
        .source_name(scope, referrer)
        .and_then(|referrer| resolve_relative_specifier(&referrer, &spec));
    let key = resolved.as_deref().unwrap_or(&spec);
    let m = registry
        .modules
        .lock()
        .unwrap()
        .get(key)
        .map(|module| v8::Local::new(scope, module));
    if m.is_none() {
        tracing::warn!(%spec, resolved = key, "resolve: no stub for specifier");
    }
    m
}

fn resolve_relative_specifier(referrer: &str, spec: &str) -> Option<String> {
    if !spec.starts_with("./") && !spec.starts_with("../") {
        return None;
    }
    let absolute = referrer.starts_with('/');
    let mut segments: Vec<&str> = referrer
        .rsplit_once('/')
        .map_or("", |(parent, _)| parent)
        .split('/')
        .filter(|segment| !segment.is_empty())
        .collect();
    for segment in spec.split('/') {
        match segment {
            "" | "." => {}
            ".." if segments.last().is_some_and(|segment| *segment != "..") => {
                segments.pop();
            }
            ".." if !absolute => segments.push(segment),
            ".." => {}
            _ => segments.push(segment),
        }
    }
    let path = segments.join("/");
    Some(if absolute { format!("/{path}") } else { path })
}

fn builtin_source(scope: &mut v8::PinScope, spec: &str) -> Option<String> {
    if spec == "cloudflare:workers" {
        return Some("__cellobjects.__cf".into());
    }
    if spec == "cloudflare:sockets" {
        return Some("__cellobjects.__cfSockets".into());
    }
    if spec == "cloudflare:workflows" {
        return Some("__cellobjects.__cfWorkflows".into());
    }
    if spec == PYTHON_HOST_SPECIFIER {
        return Some("__cellobjects.__pythonHost".into());
    }
    if let Some(module) = install_lazy_module(scope, spec) {
        return Some(format!("__cellobjects.{}", module.global));
    }
    if let Some(global) = eager_module_global(spec) {
        return Some(format!("__cellobjects.{global}"));
    }
    is_external(spec).then(|| {
        format!(
            "__cellobjects.__nodeStubFor({})",
            serde_json::to_string(spec).unwrap()
        )
    })
}

fn full_surface_source(
    scope: &mut v8::PinScope,
    spec: &str,
    extra: &std::collections::BTreeSet<String>,
) -> Option<String> {
    let expr = builtin_source(scope, spec)?;
    let probe = format!("return JSON.stringify(Object.keys(Object({expr})));");
    let keys = run_internal_snippet(scope, &probe)?.to_rust_string_lossy(scope);
    let mut names: Vec<String> = serde_json::from_str(&keys).unwrap_or_default();
    for name in extra {
        if name != "*" && !names.contains(name) {
            names.push(name.clone());
        }
    }
    let mut src = internals_import();
    src.push_str(&format!("const __b = {expr};\nexport default __b;\n"));
    for (i, name) in names.iter().enumerate() {
        if name == "default" {
            continue;
        }
        let name = serde_json::to_string(name).unwrap();
        src.push_str(&format!(
            "const __e{i} = __b[{name}]; export {{ __e{i} as {name} }};\n"
        ));
    }
    Some(src)
}

pub(super) fn op_builtin_module(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    let spec = args.get(0).to_rust_string_lossy(scope);
    if spec.starts_with("cloudflare:") || spec == PYTHON_HOST_SPECIFIER {
        return;
    }
    let Some(expr) = builtin_source(scope, &spec) else {
        return;
    };
    if let Some(value) = run_internal_snippet(scope, &format!("return {expr};")) {
        rv.set(value);
    }
}

fn dynamic_module<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    spec: &str,
) -> Result<v8::Local<'s, v8::Module>> {
    let key = format!("dyn:{spec}");
    let registry = modreg(scope);
    let cached = registry
        .modules
        .lock()
        .unwrap()
        .get(&key)
        .map(|module| v8::Local::new(scope, module));
    let module = match cached {
        Some(module) => module,
        None => {
            let src = full_surface_source(scope, spec, &Default::default())
                .ok_or_else(|| anyhow!("dynamic import of \"{spec}\" is not supported"))?;
            let module = compile_module(scope, spec, &src)
                .ok_or_else(|| anyhow!("dynamic module for {spec} did not compile"))?;
            modreg(scope).register(scope, [key], module, true, None);
            module
        }
    };
    if module.get_status() == v8::ModuleStatus::Uninstantiated {
        module
            .instantiate_module(scope, resolve_external)
            .filter(|linked| *linked)
            .ok_or_else(|| anyhow!("dynamic module for {spec} did not link"))?;
    }
    Ok(module)
}

fn return_callback_data(
    _scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    mut rv: v8::ReturnValue<v8::Value>,
) {
    rv.set(args.data());
}

fn evaluate_dynamic_module<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    spec: &str,
) -> Result<v8::Local<'s, v8::Promise>> {
    let module = dynamic_module(scope, spec)?;
    let evaluated = tcp::at_top_level(|| module.evaluate(scope)) // SHIELD
        .ok_or_else(|| anyhow!("dynamic module for {spec} threw"))?
        .try_cast::<v8::Promise>()
        .map_err(|_| anyhow!("dynamic module for {spec} returned no promise"))?;
    let namespace = module.get_module_namespace();
    let return_namespace = v8::Function::builder(return_callback_data)
        .data(namespace)
        .build(scope)
        .ok_or_else(|| anyhow!("dynamic module for {spec} created no namespace callback"))?;
    evaluated
        .then(scope, return_namespace)
        .ok_or_else(|| anyhow!("dynamic module for {spec} created no namespace promise"))
}

pub(super) fn host_import_module_dynamically<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    _host_defined_options: v8::Local<'s, v8::Data>,
    resource_name: v8::Local<'s, v8::Value>,
    specifier: v8::Local<'s, v8::String>,
    _import_attributes: v8::Local<'s, v8::FixedArray>,
) -> Option<v8::Local<'s, v8::Promise>> {
    let resolver = v8::PromiseResolver::new(scope)?;
    let promise = resolver.get_promise(scope);
    let spec = specifier.to_rust_string_lossy(scope);
    let referrer = resource_name.to_rust_string_lossy(scope);
    let resolved = resolve_relative_specifier(&referrer, &spec);
    let spec = resolved.as_deref().unwrap_or(&spec);
    let tc = std::pin::pin!(v8::TryCatch::new(scope));
    let tc = &mut tc.init();
    match evaluate_dynamic_module(tc, spec) {
        Ok(import) => return Some(import),
        Err(error) => {
            let caught = tc.exception();
            tc.reset();
            let exception = caught.unwrap_or_else(|| {
                let message = v8_strings::words(tc, &error.to_string()); // SHIELD
                v8::Exception::error(tc, message)
            });
            resolver.reject(tc, exception);
        }
    }
    Some(promise)
}
