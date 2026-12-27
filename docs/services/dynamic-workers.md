# Dynamic Workers

A Dynamic Worker is Worker code that a running Worker supplies at runtime and
loads through a Worker Loader binding, such as code that a model writes or that
your own users put together. cellobjects compiles the code into a separate V8
isolate on the node of the loader. Cloudflare runs this feature in an
[open beta](https://developers.cloudflare.com/changelog/post/2026-03-24-dynamic-workers-open-beta/),
so the API can change.

**Load only code that you trust.** Your own code, your own model's, or that of
users you trust: yes. Code of strangers: not yet. Loaded
code gets nothing but what you hand it, but it runs inside the process of your
application, and a fault in V8 would open that whole process to it: every secret
and every object of the application. `cellobjects deploy` says so too when a project has
`worker_loaders`. Where one engine runs several applications (`--dedicated-apps`),
loaders are refused.

Read the
[Cloudflare Dynamic Workers documentation](https://developers.cloudflare.com/dynamic-workers/)
and the
[API reference](https://developers.cloudflare.com/dynamic-workers/api-reference/)
for the standard API.

## Example

The [Dynamic Workers example](../../examples/dynamic-worker-tails) loads a
Worker and sends its invocation records to a Tail Worker.

## API

- `env.LOADER.get(id, getCode)` loads a Worker under a string id, and
  `env.LOADER.load(code)` loads an anonymous Worker.
- `getCode` returns a `WorkerCode` object: `mainModule`, `modules`,
  `compatibilityDate`, `compatibilityFlags`, `env`, `globalOutbound`, `limits`,
  and `tails`.
- `stub.getEntrypoint(name, options)` returns a Fetcher for the default export
  or for a named `WorkerEntrypoint`.
- `stub.getDurableObjectClass(name, options)` returns a Durable Object class,
  for example for a [facet](durable-object-facets.md).
- `stub.dispose()` releases the loaded Worker.

## Loading a Worker

A `worker_loaders` entry accepts only the `binding` name, as in Wrangler.
cellobjects stops the deployment when the entry sets `tails` or `limits`; set them in
the `WorkerCode` object, or set `limits` in a `getEntrypoint()` call.

cellobjects calls the `getCode` callback of `env.LOADER.get(id, getCode)` only when
it must compile, so a throw in `getCode` surfaces at the first use of the
Worker, not at `get()`.

- A `modules` value is the text of a JavaScript module, or an object that names
  its kind: `{ js: text }`, `{ text: string }`, `{ json: value }`,
  `{ data: bytes }` or `{ wasm: bytes }`. A module without code exports its value
  as `default`. The [WebAssembly page](../wasm.md#dynamic-workers) shows the last
  form. `cjs` and `py` are refused, and so are bare bytes, as in workerd.
- A relative import resolves from the name of the importing module, so
  `dir/a.js` can import `./b.js` when the map contains `dir/b.js`.
- `compatibilityDate` is required, as in workerd.
- The module sources can total 64 MiB by default, as in workerd. An operator
  can set `CELLOBJECTS_MAX_DYNAMIC_WORKER_CODE_BYTES` on each node to a larger byte
  count. Loaded code cannot raise it, and the heap, execution, and admission
  limits still apply.
- When both `WorkerCode.limits` and `getEntrypoint()` set a limit, cellobjects uses
  the lower value.

## The isolation boundary

The loaded isolate has its own context and heap, but it runs in the process of
the loader. It is not a second process or a virtual machine, so the boundary
scopes what the code can address and makes no claim about V8 escape safety.
For a kernel boundary, run a node of its own in a virtual machine for that code.

The loaded Worker gets no binding and no `vars` entry of the deployment, and no
Worker Loader binding, so it cannot load another Worker. It reaches only the
`env` of its `WorkerCode`. A capability call is an RPC into the isolate of the
loader. cellobjects passes host operations to its internal scripts as function
parameters, never as globals, so `globalThis` exposes none.

When `WorkerCode` omits `globalOutbound`, the loaded Worker reaches what the
loader reaches: public addresses, and the exceptions in
`CELLOBJECTS_EGRESS_ALLOW`, such as your database. With `CELLOBJECTS_EGRESS=open`,
which is also the default of `cellobjects dev`, that is every address that the
machine can reach, private ones included
([security](../security.md#where-an-application-may-connect-to)). A `null` value makes `fetch()` throw, and the `opened` and
`closed` promises of `connect()` reject. A Fetcher brokers each `fetch()` through
the loader, and each hop of a redirect. It cannot carry a `connect()` or a
WebSocket, because the cellobjects service protocol has no bidirectional tunnel.

## Lifetime and caching

`get(id, getCode)` memoizes the compiled Worker by id inside one loader binding
of one host isolate, so module scope survives between calls there. Each
isolate, each node, and each `worker_loaders` entry has its own map, and pays
the compile again. Cloudflare describes this reuse as possible, not
guaranteed. `load(code)` compiles on each call.

A stub, an entrypoint, a Durable Object class, or a running facet keeps its
loaded Worker alive. The id map holds a weak reference, so after the last
reference disappears the garbage collector can release the Worker, at no
guaranteed time, and a later `get()` runs `getCode` again.

The `dispose()` method of a stub releases its loaded Worker and removes the id
from the map. The other stubs for that load cannot start new calls, and an
in-flight call finishes.

cellobjects drops every loaded Worker when its host isolate retires, after in-flight
calls finish. A loaded Worker never outlives its loader, and a redeploy
compiles the code again.

A loaded Worker works for the request that called it. Its `fetch()` and its
binding calls are calls of that request, and the request is over only when the
loaded code is. When the loader aborts a call, or a Worker's request ends
without waiting for one, the loaded code is aborted; with `tails` it is not, and
runs on until the time of `waitUntil()` work is over. Its `waitUntil()` work
goes on behind the answer, for 10 minutes at most, or for the time that the
loader's `background_ms` allows. When a Durable Object stops, the code that it
loaded stops too. That can take as long as the CPU limit when another request
calculates in the same loaded Worker, because `get(id)` gives several objects one.

Be careful when the requests of one loaded Worker share a promise that one of
them started, such as `ready ??= fetch(...)` at the top of the module. When that
request ends before the call does, the call ends with it, and the others fail
with `The operation was ended: the request that started it is over`. When the
promise waits for a `setTimeout`, nobody tells them, and they can hang.
Start the call in each request, and keep the value once it is there:

```js
let config;
export default {
  async fetch() {
    config ??= await (await fetch("https://example.com/config")).json();
    return Response.json(config);
  },
};
```

## Differences from Cloudflare

- The process limit is 256 live Dynamic Workers, and each script generation can
  use 255 slots, so one loader cannot take the whole process. Every loader and
  script shares the process limit, and a load over either limit throws. A name
  that nobody uses gives its slot back when V8 collects; from 192 slots in use on
  cellobjects has it collect more often. Code that failed to load uses no slot.
- The process rejects the removed `CELLOBJECTS_MAX_LOADED_WORKERS` environment
  variable.
- `getEntrypoint()` supports `props` and `limits` options, while
  `getDurableObjectClass()` supports only `props`. A structured-clone encoded
  `props` value can be at most 1 MiB.
- A `globalOutbound` Fetcher cannot use `connect()` or a WebSocket.
- A Dynamic Worker that a Durable Object loaded cannot open a WebSocket with
  `new WebSocket()`. One that a Worker loaded can.
- A `WorkerCode.tails` array accepts Service Binding Fetchers. Each Fetcher
  receives one event after a Dynamic Worker fetch invocation finishes.
- The event contains the request metadata, the response status, the console
  logs, the uncaught exception, and the invocation outcome.
- cellobjects records at most 256 KiB of serialized console log records for each
  invocation. It stops recording when the next complete record exceeds this
  limit.
- Tail delivery starts after the response is available. A Tail Worker failure
  does not change the response, and cellobjects writes the failure to the console.
- A field that `WorkerCode` does not have throws a `TypeError` that names it.
  Cloudflare ignores it, and `globalOutbond: null` leaves the network open there.
  `allowExperimental` and `streamingTails` are refused by name.
- A `compatibilityDate` that is still to come and a flag that nobody knows are
  accepted, as in a deployed script. Cloudflare refuses both.
- cellobjects enforces `cpuMs` and `subRequests` in `WorkerCode.limits` and in a
  `getEntrypoint()` call. They can only lower the
  limits of the script that loads the code, which each call has otherwise: 30 s
  of CPU, unless the script sets its own.
- The start of loaded code may take 30 s of real time: its top level, and what
  runs when its handlers are read, such as a getter `fetch`. On Cloudflare it has
  1 s of CPU. After that the calls fail with `Script startup exceeded CPU time
  limit.`
- What loaded code calculates does not count for the script that loaded it. A
  script that loads fifty endless loops uses fifty threads until their limits.
- `WorkerCode.env` accepts structured-clone values and Service Binding
  capabilities. The encoded values and the capability props can total 1 MiB.
- A loaded Worker entrypoint cannot transfer to another Worker. Awaitable and
  pipelined properties are also unavailable.

The [Cloudflare compatibility](../cloudflare-compat.md#services) page
lists the runtime APIs and the unsupported services.
