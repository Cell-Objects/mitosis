import { WorkerEntrypoint } from "cloudflare:workers";
import * as cloudflareWorkers from "cloudflare:workers";
import * as cloudflareSockets from "cloudflare:sockets";
import "./pyodide.asm.js";
import { loadPyodide } from "./pyodide.mjs";
import workerSource from "./worker.py";
import files from "./files.bin";
import { COMPATIBILITY_FLAGS, LOCK, MAIN_MODULE, PROCESS_PTH_FILES } from "./config.js";
import { RUNTIME_URL } from "./shims.js";
import { fatalGate } from "./fatal.js";
import { condemnIsolate } from "cellobjects:python";

if (globalThis.process) {
  globalThis.process.exit = function exit() {
    throw new Error("process.exit() is not supported in Python Workers on cellobjects");
  };
}

function unpack(bytes) {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const decoder = new TextDecoder();
  let offset = 0;
  const u32 = () => {
    const value = view.getUint32(offset, true);
    offset += 4;
    return value;
  };
  const entries = [];
  for (let count = u32(); count > 0; count--) {
    const pathLength = u32();
    const path = decoder.decode(bytes.subarray(offset, offset + pathLength));
    offset += pathLength;
    const size = u32();
    entries.push([path, bytes.subarray(offset, offset + size)]);
    offset += size;
  }
  return entries;
}

const fatal = fatalGate();

function retaining(waitUntil) {
  return (awaitable) => {
    waitUntil((async () => {
      if (awaitable && typeof awaitable.copy === "function") awaitable = awaitable.copy();
      try {
        await fatal.guard(awaitable);
      } finally {
        if (awaitable && typeof awaitable.destroy === "function") release(awaitable);
      }
    })());
  };
}

const patched = new WeakSet();
function patchWaitUntil(ctx) {
  if (ctx === null || typeof ctx !== "object" || patched.has(ctx)) return;
  if (typeof ctx.waitUntil !== "function") return;
  ctx.waitUntil = retaining(ctx.waitUntil.bind(ctx));
  patched.add(ctx);
}

const workersWaitUntil = retaining(cloudflareWorkers.waitUntil);
const cloudflareWorkersModule = new Proxy(cloudflareWorkers, {
  get(target, property, receiver) {
    return property === "waitUntil"
      ? workersWaitUntil
      : Reflect.get(target, property, receiver);
  },
});

const entrypointHelper = {
  cloudflareWorkersModule,
  cloudflareSocketsModule: cloudflareSockets,
  patchWaitUntil,
  doAnImport(name) {
    throw new Error(`JavaScript module import is not supported in Python Workers on cellobjects: ${name}`);
  },
  patch_env_helper() {
    throw new Error("workers.patch_env is not supported in Python Workers on cellobjects");
  },
};

let started;
function describe(error) {
  try {
    return String(error);
  } catch {
    return "an error that cannot be printed";
  }
}

async function start() {
  const pyodide = await loadPyodide({
    indexURL: RUNTIME_URL,
    lockFileContents: LOCK,
    jsglobals: globalThis,
    env: { HOME: "/session", PYTHONHASHSEED: "111" },
  });
  pyodide._api.on_fatal = (error) => {
    const reason = `Python Worker fatal error: ${describe(error)}`;
    fatal.fail(new Error(reason));
    condemnIsolate(reason);
  };
  pyodide.loadPackage = () => {
    throw new Error("pyodide.loadPackage is disabled");
  };
  for (const [path, contents] of unpack(files)) {
    const full = `/session/metadata/${path}`;
    pyodide.FS.mkdirTree(full.slice(0, full.lastIndexOf("/")));
    pyodide.FS.writeFile(full, contents);
  }
  pyodide.registerJsModule("_pyodide_entrypoint_helper", entrypointHelper);
  pyodide.registerJsModule("_cloudflare_compat_flags", COMPATIBILITY_FLAGS);
  const namespace = pyodide.globals.get("dict")();
  pyodide.runPython(workerSource, { globals: namespace, filename: "<cellobjects-python-worker>" });
  namespace.get("setup_python_search_path")(PROCESS_PTH_FILES);
  const main = pyodide.pyimport(MAIN_MODULE);
  return {
    Default: namespace.get("default_entrypoint")(main),
    callMethod: namespace.get("call_method"),
  };
}

function runtime() {
  if (fatal.error !== null) throw fatal.error;
  return started ??= start();
}

function release(proxy) {
  if (fatal.error !== null) return;
  try {
    proxy.destroy();
  } catch {
  }
}

async function call(entry, name, args) {
  const { callMethod } = await runtime();
  const instance = await entry;
  try {
    if (fatal.error !== null) throw fatal.error;
    const future = callMethod(name === "fetch", instance, name, ...args);
    try {
      return await fatal.guard(future);
    } finally {
      release(future);
    }
  } finally {
    release(instance);
  }
}

export default class Default extends WorkerEntrypoint {
  #instance;

  constructor(ctx, env) {
    super(ctx, env);
    this.#instance = (async () => {
      const { Default: cls } = await runtime();
      if (cls === undefined || cls === null) {
        throw new Error("Handler does not export a fetch() function.");
      }
      return cls(ctx, env);
    })();
    this.#instance.catch(() => {});
  }

  fetch(request) {
    return call(this.#instance, "fetch", [request]);
  }
}
