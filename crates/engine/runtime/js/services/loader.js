// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

function __loaderService() { // SHIELD
  const __outboundMeta = new __PrivateTable(); // SHIELD
  __cellobjects.__makeLoader = () => {
    const byName = new Map();
    const refuseOthers = (what, given, known) => { // SHIELD
      const extra = Object.keys(given).filter((key) => !known.includes(key)); // SHIELD
      if (extra.length !== 0)
        throw new TypeError(
          what + ' does not support the option "' + extra.join('", "') + '".'); // SHIELD
    }; // SHIELD
    const loaderOptions = (method, options, supportsLimits) => {
      if (options === null || options === undefined) return undefined;
      if (typeof options !== "object")
        throw new TypeError(method + "() options must be an object.");
      refuseOthers( // SHIELD
        method + "()", options, supportsLimits ? ["props", "limits"] : ["props"]); // SHIELD
      return options;
    };
    const codeFields = [ // SHIELD
      "compatibilityDate", "compatibilityFlags", "allowExperimental", "limits", // SHIELD
      "mainModule", "modules", "env", "globalOutbound", "tails", // SHIELD
      "streamingTails", // SHIELD
    ]; // SHIELD
    const loaderPropsSc = (method, options) => {
      const props = loaderOptions(method, options, false)?.props;
      if (props === undefined) return undefined;
      return __rpcOut(props, false);
    };
    const loaderEntrypointOptions = (options) => {
      options = loaderOptions("getEntrypoint", options, true);
      const props = options?.props;
      return {
        propsSc: props === undefined ? undefined : __rpcOut(props, false),
        limitsJson: JSON.stringify(options?.limits ?? null),
      };
    };
    const makeEntrypoint = (loadPromise, entrypoint, propsSc, limitsJson) => {
      const sendOnce = async (req) => {
          const { id, tails } = await loadPromise;
          const signal = req._signalForSubrequests;
          if (signal?.aborted) throw signal.reason;
          const upload = __streamedBody(req), { body, streamId } = upload; // SHIELD
          __sayEmptyBody(req, body, streamId); // SHIELD
          const headers = JSON.stringify(req.headers.__cellobjectsHeaderList);
          let dispatch; // SHIELD
          const r = JSON.parse(await __withUpload(upload, () => { // SHIELD
            const loaded = __loader_fetch(
              id, req.url, req.method, body, headers, streamId, entrypoint,
              propsSc === undefined ? new Uint8Array() : propsSc,
              limitsJson, tails.length !== 0, signal != null, __cfJson(req)); // SHIELD
            dispatch = tails.length === 0 ? loaded : loaded[0];
            const response = signal
              ? __awaitCancellableDoCall(dispatch, signal)
              : dispatch;
            if (tails.length !== 0) {
              const delivery = loaded[1]
                .then((report) => JSON.parse(report))
                .then((events) => Promise.allSettled(
                  tails.map((tail) => tail.tail(events))))
                .then((results) => {
                  for (const result of results) {
                    if (result.status === "rejected")
                      console.error("Tail Worker failed:", result.reason);
                  }
                })
                .catch((error) => console.error("Tail delivery failed:", error));
              __registerWaitUntil(delivery);
            }
            return response;
          }));
          return __wrapServiceResponse(
            new Response(__answerBody(r, signal, dispatch, upload), { // SHIELD
              status: r.status, headers: r.headers,
            }),
            req.url);
      };
      const target = {
        async fetch(input, init) {
          const req = new Request(input, init);
          const replay = __lazyRedirectState(req);
          return __followThrough(await sendOnce(req), req, replay,
            (url, next) => sendOnce(new Request(url, next)));
        },
      };
      const session = {
        get: () => Promise.reject(new Error(
          "Awaitable properties on loaded workers are not supported yet.")),
        call: (path, args) => (async () => {
          if (path.length !== 1)
            throw new Error(
              "Pipelined property paths on loaded workers are not supported " +
              "yet.");
          const { id } = await loadPromise;
          return __rpcDes(
            await __loader_rpc(id, entrypoint, path[0], __rpcOut(args, false),
              propsSc, limitsJson), false); // SHIELD
        })(),
      };
      return new Proxy(target, {
        get: (base, prop) => {
          if (prop === "then") return undefined;
          if (Reflect.has(base, prop)) return Reflect.get(base, prop);
          if (typeof prop !== "string") return undefined;
          return __makeNode(session, [prop], null);
        },
      });
    };
    const finalizer = new FinalizationRegistry(({ id, name, ref }) => {
      if (ref !== undefined && byName.get(name) === ref) byName.delete(name);
      if (id !== undefined) __loader_drop(id);
    });
    const track = (loadPromise, name, ref) => {
      const held = { id: undefined, name, ref };
      finalizer.register(loadPromise, held, loadPromise);
      loadPromise.then(({ id }) => { held.id = id; }, () => {});
      return loadPromise;
    };
    const makeStub = (loadPromise, name, ref) => {
      const drop = () => {
        if (ref !== undefined && byName.get(name) === ref) byName.delete(name);
        finalizer.unregister(loadPromise);
        loadPromise.then(({ id }) => __loader_drop(id), () => {});
      };
      const stub = {
        getEntrypoint(name = null, options = {}) {
          const { propsSc, limitsJson } = loaderEntrypointOptions(options);
          return makeEntrypoint(
            loadPromise, name === null ? "default" : String(name),
            propsSc, limitsJson);
        },
        getDurableObjectClass(name = null, options = {}) {
          return __makeDurableObjectClass(
            loadPromise, name, loaderPropsSc("getDurableObjectClass", options));
        },
        dispose: drop,
      };
      if (typeof Symbol.dispose === "symbol") stub[Symbol.dispose] = drop;
      return stub;
    };
    const toBytes = (v) => v instanceof ArrayBuffer ? new Uint8Array(v)
      : ArrayBuffer.isView(v)
        ? new Uint8Array(v.buffer, v.byteOffset, v.byteLength) : null;
    const moduleKinds = [
      "js", "cjs", "py", "text", "data", "json", "wasm",
    ];
    const encodeModule = (name, value) => { // SHIELD
      const wrong = (words) => new TypeError(`Module '${name}'${words}`); // SHIELD
      if (typeof value === "string") {
        if (name.endsWith(".js")) return [name, "js", value]; // SHIELD
        throw new TypeError(
          "Module name must end with '.js' (or the content must be an object " + // SHIELD
          `indicating the type explicitly). Got: ${name}`); // SHIELD
      }
      if (value === null || typeof value !== "object")
        throw wrong(" must be a string, a WebAssembly.Module or an object " + // SHIELD
          "that names its type."); // SHIELD
      if (value instanceof WebAssembly.Module) return [name, "wasm", value]; // SHIELD
      const kinds = moduleKinds.filter((kind) => Object.hasOwn(value, kind)); // SHIELD
      if (kinds.length !== 1) // SHIELD
        throw new TypeError(
          "Each module must contain exactly one of 'js', 'cjs', 'text', " +
          `'data', 'json', 'py', or 'wasm'. Module '${name}' contained ` +
          `${kinds.length} properties.`); // SHIELD
      const [kind] = kinds; // SHIELD
      const content = value[kind]; // SHIELD
      switch (kind) { // SHIELD
        case "js": // SHIELD
        case "text": // SHIELD
          if (typeof content === "string") return [name, kind, content]; // SHIELD
          throw wrong(`: '${kind}' must be a string.`); // SHIELD
        case "json": {
          const text = __jsonStringify(content); // SHIELD
          if (text !== undefined) return [name, kind, text]; // SHIELD
          throw wrong(": 'json' must be a value that JSON has."); // SHIELD
        } // SHIELD
        case "wasm": // SHIELD
          if (content instanceof WebAssembly.Module) return [name, kind, content]; // SHIELD
        case "data": { // SHIELD
          const bytes = toBytes(content); // SHIELD
          if (bytes !== null) return [name, kind, bytes]; // SHIELD
          throw wrong(`: '${kind}' must be an ArrayBuffer or a view of one.`); // SHIELD
        } // SHIELD
        default: // SHIELD
          throw wrong(`: modules of type '${kind}' are not supported.`); // SHIELD
      } // SHIELD
    }; // SHIELD
    const routeOf = ({ binding, exportName, propsSc, props }) => // SHIELD
      binding !== null // SHIELD
        ? [binding, null, null] // SHIELD
        : [null, exportName, propsSc ?? (props === undefined // SHIELD
          ? new Uint8Array() : __rpcOut(props, false))]; // SHIELD
    const encodeLoaderEnv = (value) => {
      if (value === undefined || value === null)
        return { env: undefined, envRoutes: [] };
      const envRoutes = [];
      const markers = []; // SHIELD
      const seen = new Map();
      const project = (v) => {
        if (v === null ||
            (typeof v !== "object" && typeof v !== "function")) return v;
        const cached = seen.get(v);
        if (cached !== undefined) return cached;
        const route = __outboundMeta.get(v);
        if (route !== undefined) {
          const marker = { route: envRoutes.length }; // SHIELD
          seen.set(v, marker);
          markers.push(marker); // SHIELD
          envRoutes.push(routeOf(route)); // SHIELD
          return marker;
        }
        if (typeof v === "function" || v instanceof __cf.RpcTarget ||
            __stubMeta.has(v) || __doStubMeta.has(v))
          throw new DOMException(
            "Worker Loader env supports only Service Binding capabilities.",
            "DataCloneError");
        if (v instanceof Map) {
          const out = new Map();
          seen.set(v, out);
          for (const [key, item] of v) out.set(project(key), project(item));
          return out;
        }
        if (v instanceof Set) {
          const out = new Set();
          seen.set(v, out);
          for (const item of v) out.add(project(item));
          return out;
        }
        const proto = Object.getPrototypeOf(v);
        if (!Array.isArray(v) && proto !== Object.prototype && proto !== null)
          return v;
        const out = Array.isArray(v) ? [] : {};
        seen.set(v, out);
        for (const key of Object.keys(v)) __setOwn(out, key, project(v[key])); // SHIELD
        return out;
      };
      return { env: __sc_encode([project(value), markers]), envRoutes }; // SHIELD
    };
    const encodeModules = (c) => {
      if (c === null || typeof c !== "object" || c.modules === null
          || typeof c.modules !== "object")
        return { config: c, modules: [], outbound: undefined, tails: [] }; // SHIELD
      refuseOthers("WorkerCode", c, codeFields); // SHIELD
      if (!/^\d{4}-\d\d-\d\d$/.test(c.compatibilityDate)) // SHIELD
        throw new Error(`Invalid compatibility date: ${c.compatibilityDate}`);
      const modules = Object.entries(c.modules) // SHIELD
        .map(([name, value]) => encodeModule(name, value)); // SHIELD
      let outbound;
      if (Object.prototype.hasOwnProperty.call(c, "globalOutbound")) {
        if (c.globalOutbound === undefined) {
          outbound = undefined;
        } else if (c.globalOutbound === null) {
          outbound = null;
        } else {
          const meta = __outboundMeta.get(c.globalOutbound);
          if (meta === undefined)
            throw new TypeError("globalOutbound must be a Fetcher or null.");
          outbound = routeOf(meta); // SHIELD
        }
      }
      const { env, envRoutes } = encodeLoaderEnv(c.env);
      let tails = [];
      if (c.tails !== undefined) { // SHIELD
        if (!Array.isArray(c.tails))
          throw new TypeError("tails must be an array of Fetchers.");
        tails = c.tails.map((tail) => {
          if (!__outboundMeta.has(tail))
            throw new TypeError("tails must be an array of Fetchers.");
          return tail;
        });
      }
      const {
        globalOutbound: _globalOutbound,
        env: _env,
        tails: _tails,
        modules: _modules, // SHIELD
        ...config // SHIELD
      } = c; // SHIELD
      return { // SHIELD
          config, modules, outbound, env, envRoutes, tails, // SHIELD
      };
    };
    const loadWhenThereIsPlace = async (...given) => { // SHIELD
      for (const wait of [100, 300, 600]) { // SHIELD
        try { return __loader_load(...given); } catch (error) { // SHIELD
          if (!error.message.startsWith("worker loader: too many loaded workers")) throw error; // SHIELD
        } // SHIELD
        await new Promise((done) => setTimeout(done, wait)); // SHIELD
      } // SHIELD
      return __loader_load(...given); // SHIELD
    }; // SHIELD
    const loadFrom = (getCode, name) => // SHIELD
      Promise.resolve().then(getCode)
        .then(async (c) => { // SHIELD
          const { // SHIELD
            config, modules, outbound, env, envRoutes, tails, // SHIELD
          } = encodeModules(c);
          const id = await loadWhenThereIsPlace( // SHIELD
            JSON.stringify(config), modules, outbound, env, envRoutes, // SHIELD
            tails.length !== 0, name); // SHIELD
          return { id, tails };
        });
    return {
      load(code) { return makeStub(track(loadFrom(() => code, "load()"))); }, // SHIELD
      get(name, getCode) {
        if (name === null || name === undefined) // SHIELD
          return makeStub(track(loadFrom(getCode, "get()"))); // SHIELD
        name = `${name}`;
        let ref = byName.get(name);
        let loadPromise = ref?.deref();
        if (loadPromise === undefined) {
          loadPromise = loadFrom(getCode, name || 'get("")'); // SHIELD
          ref = new WeakRef(loadPromise);
          byName.set(name, ref);
          track(loadPromise, name, ref);
        }
        return makeStub(loadPromise, name, ref);
      },
    };
  };

  __cellobjects.__installLoaderEnv = (bytes) => { // SHIELD
    const [env, markers] = __sc_decode(bytes); // SHIELD
    const real = new Set(markers); // SHIELD
    const seen = new Set();
    const revive = (v) => {
      if (v === null || typeof v !== "object") return v;
      if (real.has(v)) return __makeServiceBinding(v.route); // SHIELD
      if (seen.has(v)) return v;
      seen.add(v);
      if (v instanceof Map) {
        const entries = [...v];
        v.clear();
        for (const [key, item] of entries) v.set(revive(key), revive(item));
        return v;
      }
      if (v instanceof Set) {
        const items = [...v];
        v.clear();
        for (const item of items) v.add(revive(item));
        return v;
      }
      if (Array.isArray(v) || Object.getPrototypeOf(v) === Object.prototype ||
          Object.getPrototypeOf(v) === null)
        __reviveInside(v, revive); // SHIELD
      return v;
    };
    Object.assign(__cell.env, revive(env));
  };

  return { outboundMeta: __outboundMeta }; // SHIELD
} // SHIELD
