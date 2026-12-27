# Cloudflare compatibility

This page lists only the differences from the linked Cloudflare APIs. An entry
without a note matches Cloudflare.

- **Yes**: implemented, except for the listed differences.
- **Partial**: a substantial part is unavailable.
- **Experimental**: can change without notice.
- **No**: not implemented.

cellobjects rejects an unsupported configuration or API at deployment or first use.
An unsupported feature that does not cause an error is a defect.

## Services

| service | status |
| --- | --- |
| [Workers](services/workers.md) | **Yes** |
| [Durable Objects](services/durable-objects.md) | **Yes** |
| [Durable Object Facets](services/durable-object-facets.md) | **Yes**, without WebSockets in a facet |
| Containers | **No** — refused at deployment |
| [Static assets](services/static-assets.md) | **Yes** |
| [Cron Triggers](services/cron-triggers.md) | **Yes** |
| [Service bindings](services/service-bindings.md) | **Yes** — no WebSockets through them, and crons in the primary script only |
| [Dynamic Workers](services/dynamic-workers.md) | **Yes** — for code that you trust |
| [KV](services/kv.md) | **Yes** |
| [Queues](services/queues.md) | **Yes** |
| [D1](services/d1.md) | **Yes** |
| [Workflows](services/workflows.md) | **Yes** |
| [R2](services/r2.md) | **Yes** |
| Workers AI | **No** |
| Vectorize | **No** |
| Hyperdrive | **No** |
| Browser Rendering | **No** |
| Email Workers | **No** |
| Python Workers | **No** — refused at deployment |

An open `storage.transaction()` holds back the object's other work, as on Cloudflare. A transaction that awaits a
`fetch()`, a timer or a body that was started outside it therefore ends at its 30 s with an error that says so; see
[Durable Objects](services/durable-objects.md).
A `blockConcurrencyWhile()` whose callback starts a transaction and returns before it settles its promise only after that
transaction; Cloudflare settles it at once and keeps new events out until the transaction is over.
A request's abort signal waits while a transaction of its object is open, the request's own included, as on Cloudflare. A
transaction that waits for its own request's abort therefore meets its 30 s limit and resets the object.
A callback that a block's code hands to another object stands in the block when that object calls it back, as on
Cloudflare, but only up to the callback's first `await`: a transaction or a block that it starts after that waits until
the block is over, which the block, waiting for the callback, never is (its 30 s limit then resets the object). Cloudflare
runs it inside the block.
A value that one object's code leaves in a module variable, and that another object of the same isolate reads and sends on,
passes no output gate: it can reveal a save of the first object before that save is copied. It is the same on Cloudflare,
which gates storage and I/O, not memory; Cloudflare's rules advise against sharing module state between objects.

## Runtime APIs

| API | status |
| --- | --- |
| [Fetch, Request, Response, and Headers](#fetch-request-response-and-headers) | **Yes** |
| [Bindings](#bindings) | **Yes** |
| [Context](#context) | **Yes** |
| [Handlers](#handlers) | **Yes** |
| [RPC](#rpc) | **Yes** |
| [Streams](#streams) | **Yes** |
| Encoding | **Yes** |
| [WebSockets](#websockets) | **Yes** |
| [Web Crypto](#web-crypto) | **Yes** |
| [Web standards](#web-standards) | **Yes** |
| WebAssembly | **Yes** |
| [Performance and timers](#performance-and-timers) | **Yes** |
| Console | **Yes** |
| [Node.js compatibility](#nodejs-compatibility) | **Partial** |
| [Cache](#cache) | **Partial** |
| HTMLRewriter | **Yes** — [at most 128 transforms at once](limitations.md#memory-of-one-call) in an isolate |
| [TCP sockets](#tcp-sockets) | **Yes** |
| EventSource | **Yes** |
| MessageChannel | **Yes** |
| BroadcastChannel | **No** |

### [Fetch, Request, Response, and Headers](https://developers.cloudflare.com/workers/runtime-apis/fetch/)

- The `cache` request option is unavailable.
- `new Request(request)` throws a `TypeError` when the body of `request` was read, as on Cloudflare. celld sent the
  body again.
- When a redirect leads to another origin, `Cookie`, `Proxy-Authorization` and `Host` stay behind, as `Authorization`
  does. That holds for `fetch()` and for a service binding, an object or a loaded Worker's `globalOutbound`.
- An inbound `Request` has a `cf` object without Cloudflare edge fields. cellobjects
  cannot prove the geolocation, colo, or TLS metadata.
- `CF-Connecting-IP` and `X-Real-IP` never leave with a `fetch()` or an outbound
  WebSocket, also when the Worker writes them. Cloudflare removes `X-Real-IP` too,
  but lets a Worker send `CF-Connecting-IP` to a server that is not behind
  Cloudflare. Write the address into another header, such as `X-Forwarded-For`.
- cellobjects removes `Content-Length` from a Worker response, except for a `HEAD`
  response.
- A remote Durable Object call cannot retry after request-body transmission
  starts because cellobjects keeps no replay copy.
- A remote Durable Object call waits for a rejected owner generation to change
  for at most `CELLOBJECTS_OPERATION_DEADLINE_MS`.

### [Bindings](https://developers.cloudflare.com/workers/runtime-apis/bindings/)

Only the binding types in the [services table](#services) are available.

### [Context](https://developers.cloudflare.com/workers/runtime-apis/context/)

- `passThroughOnException()` has no effect because cellobjects has no CDN fallback.
- `ctx.facets` works with classes of the application, and of code that a Worker Loader loads. The differences are on the
  [facets page](services/durable-object-facets.md#differences-from-cloudflare).
- Requests of one isolate can share work through a module variable: one request
  begins a load, and others wait for the same promise. The work belongs to the
  request whose code began it and ends with that request, as on Cloudflare. If
  that request answers first, whoever still waits gets an error that says so,
  and what its code tries to begin afterwards is refused with another. Keep the
  work with `ctx.waitUntil(load)`, called in the request that begins it. The same
  holds for a loop in which one request works through the jobs of others. Only a
  pause made with `setTimeout` cannot say that it ended: whoever waits for that
  still hangs.

### [Handlers](https://developers.cloudflare.com/workers/runtime-apis/handlers/)

The `tail` and `email` handlers are unavailable.

`isolateStart(env)` is ours, and Cloudflare never calls it. On a default export
that is an object, it runs once in each isolate that serves requests, after the
module and before the first request, and never in an isolate of Durable Objects
or of a Worker that a Worker Loader loads.
It is for set-up that a request should not wait for and that Durable Objects do
not need; what both need belongs at the top level. The rules are those of the
top level: no network, no storage, no timers. If it throws, waits for one of
these, takes 10 s of processor time or keeps nine tenths of the memory, the
isolate is not used, and a new deployment is refused. What it begins and does not wait for is dropped, with an
`app_start_left_work` in the log. Only when no
version of the application serves, as after a restart, does the first isolate
serve without it, and the log has an `app_load_failed`. So the first request
still has to do the set-up when it was not done, as it does on Cloudflare.

### [RPC](https://developers.cloudflare.com/workers/runtime-apis/rpc/)

- An RPC stub cannot cross an isolate boundary.
- An `AbortSignal` in a Durable Object RPC call does not cross a node boundary.
- Calls that one caller makes to one Durable Object without waiting between them
  begin in the order in which they were made only while the caller runs on the
  object's node. See
  [Ownership](services/durable-objects.md#ownership-and-the-single-threaded-model).
- A remote RPC retries only when the failed peer attempt did not start the
  method. Use a stable operation ID for an application retry.

### [Streams](https://developers.cloudflare.com/workers/runtime-apis/streams/)

- A body that a Worker asked for and does not read for 120 seconds is given up,
  and its connection closed; celld did so after 60 seconds. Each read starts
  the time again, and neither a read that waits for the origin nor a write
  that waits for a slow visitor counts.
  Cloudflare documents no limit, and recommends `response.body.cancel()` for a
  body that is not needed. See
  [Waiting](limitations.md#waiting) and
  `CELLOBJECTS_LINE_WORKER_NOT_READING_S`.
- The next read of such a body reports an error that says why, instead of EOF;
  so does a read of an unknown stream.

### [WebSockets](https://developers.cloudflare.com/workers/runtime-apis/websockets/)

- An outbound Worker socket closes when its event and `waitUntil` work end. A
  socket returned in the response stays open.
- Each isolate-polled input queue has a 1 MiB budget for non-terminal frames. A
  message larger than 1 MiB uses the complete budget.
- If the isolate stops polling, cellobjects discards unread frames during cleanup. A
  later pull reports an abnormal close.
- A WebSocket transport cannot move to a new cell owner. A client must reconnect
  with the same application operation ID.
- A tunneled connection forwards the owner's Close without an additional Close.
  If the owner connection fails between frames before a Close, the ingress sends
  code 1012. If a frame is incomplete, the ingress closes the transport instead.
- `acceptWebSocket()` throws above 90 percent of the V8 heap limit.
- A hibernatable socket survives its engine's restart, and an object that has
  one is not moved for balance; a node short of memory or one that stops moves
  it and closes the socket with 1012.
- `close()` takes workerd's codes (1000 to 4999 but 1004, 1005, 1006 and
  1015); a socket allows 10 tags of 256 bytes and a 16 KiB attachment, as on
  Cloudflare, with workerd's errors.
- A message to a client is capped at 32 MiB (1009), a client that reads
  nothing is closed with 1011 once 32 MiB wait for it, and a socket stops
  reading while 4 MiB of its messages wait for their handlers.
- `setHibernatableWebSocketEventTimeout()` is missing.
- A response with a WebSocket to a request without `Upgrade: websocket` fails,
  as in workerd. A Durable Object's `stub.fetch()` call then rejects, and an
  HTTP client receives status 500. The server end of the socket receives a close
  event with code 1006.
- A Durable Object's `stub.fetch()` call rejects when the handler fails, on the
  owner node and on any other node.

### [Web Crypto](https://developers.cloudflare.com/workers/runtime-apis/web-crypto/)

- HMAC accepts MD5, SHA-1, SHA-224, SHA-256, SHA-384, and SHA-512.
- ECDSA supports only the P-256 curve with SHA-256.
- AES-GCM accepts authentication tags from 96 through 128 bits in 8-bit steps.
- RSA-OAEP accepts SHA-1, SHA-256, SHA-384, and SHA-512. A nonempty label must
  contain valid UTF-8.
- A secret key cannot use `jwk` with `exportKey()` or `wrapKey()`.
- Ed25519 signs and verifies, and `NODE-ED25519` names the same algorithm. A
  signature from one spelling verifies under the other.
- X25519 derives bits and keys. A peer key of a low order gives a shared secret
  of all zero bytes, so `deriveBits()` rejects that key instead.
- An Ed25519 or X25519 public key uses its 32-byte point for the `raw` format,
  so `importKey()` and `exportKey()` both carry the point alone.

### [Web standards](https://developers.cloudflare.com/workers/runtime-apis/web-standards/)

### Half a character

A JavaScript text may end in the middle of a character, as an emoji cut by
`slice()` does. Such a half becomes U+FFFD (`\ufffd`) wherever a text leaves the
isolate: in a header, a SQL value, a key of KV or R2, a tag. That is what
`toWellFormed()` does. Two places keep the half: `storage.put()`, and a JSON text
that the application made itself. Cloudflare's simulator refuses a KV key with a
half.

### Isolates of one Worker

As on Cloudflare, requests share one isolate and queue for it, and another
starts only when they stay blocked behind each other. Here that is a line that
stood for two seconds; Cloudflare gives no number. A node has at most
`CELLOBJECTS_MAX_STATELESS_ISOLATES` of one Worker (default: its cores, at least two; `1` is
workerd's default), and keeps an unneeded one for five minutes.

### [Performance and timers](https://developers.cloudflare.com/workers/runtime-apis/performance/)

`performance.timeOrigin` is `0`, and `performance.now()` matches `Date.now()`.
Both clocks advance at an I/O boundary and stay fixed during JavaScript
execution.

### [Node.js compatibility](https://developers.cloudflare.com/workers/runtime-apis/nodejs/)

- cellobjects implements `node:assert`, `node:async_hooks`, `node:buffer`,
  `node:diagnostics_channel`, `node:events`, `node:fs`, `node:os`, `node:path`,
  `node:stream`, `node:timers/promises`, and `node:util`.
- `node:diagnostics_channel` does not export messages to a tail Worker.
- `node:crypto` does not implement Diffie-Hellman, streaming signatures,
  ciphers, RSA-PSS, or DSA signatures and key generation.
- `KeyObject.toCryptoKey()` applies the requested algorithm, extractability,
  and usages to an asymmetric key.
- `node:zlib` implements only the synchronous gzip and deflate functions. One
  call decompresses at most 32 MiB; see
  [Memory of one call](limitations.md#memory-of-one-call).
- `node:net` provides only `isIP`, `isIPv4`, and `isIPv6`. A call of any other
  name throws.
- `node:fs` provides `access`, `mkdir`, `realpath`, `stat`, `lstat`, and
  `readFile`. It exposes an empty, request-local `/tmp` and a read-only
  `/bundle` that contains the Worker modules.
- The global `process` matches workerd for each field that it defines, such
  as `process.execPath`, `process.argv`, and `process.title`. Other fields,
  such as `process.kill` and `process.features`, are undefined.
- The cellobjects bundler supports a synchronous CommonJS `require()` of a Node.js
  built-in module. A raw ESM Worker has no global `require()`.
- A Node.js built-in module object is writable, so a dependency such as
  `graceful-fs` can patch it at load. The patch stays in its isolate.
- An import of another Node.js module succeeds, but its first call throws an
  error.

### [Cache](https://developers.cloudflare.com/workers/runtime-apis/cache/)

cellobjects provides an always-miss cache because it has no shared edge cache.
`put()` validates and consumes a response but stores nothing, `match()` returns
`undefined`, and `delete()` returns `false`.

### [TCP sockets](https://developers.cloudflare.com/workers/runtime-apis/tcp-sockets/)

`connect()` opens a TCP connection, with TLS from the start or later through
`startTls()`. For the numbers and the network rules, see
[TCP connections](limitations.md#tcp-connections). What to know, and what
differs from Cloudflare:

- A connection that a Worker opens ends with its request. One that a Durable
  Object opens belongs to the object: later requests and alarms can use it, and
  it keeps the object in memory for as long as it is open (on Cloudflare for 15
  minutes at most).
- An object's connection ends when the object moves to another node, at a deploy
  or a restart, and when a node short of memory puts the object away. Connect
  again then.
- If a handler fails or is stopped, the server sees a broken connection and not
  a clean end. So half a message never looks like a whole one.
- What an object's method returns, such as a session or the connection's
  `readable`, stops working soon after the method has answered; on Cloudflare it
  goes on. Read `socket.closed` in the method to keep it, or give the object a
  method for each question.
- Do not use an object's connection inside `storage.transaction()`. A write
  there can wait for an earlier one that itself waits for the transaction. After
  30 seconds the transaction fails and the object is reset. Talk to the server
  before or after.
- All cron expressions that are due in the same minute are one event. If one of
  their handlers throws, the connections of the others break too.
- An error says what happened (`connection to db.example:5432 failed: ...`).
  Cloudflare has one text for every failure.
- `startTls({ expectedServerHostname })` checks the certificate against that
  name; Cloudflare ignores the option. The certificates that `fetch()` trusts
  are trusted here: the machine's and Mozilla's.
- A facet has no network connections of its own; its object can open one. A
  loaded Worker whose `globalOutbound` is `null` or a Fetcher cannot open one.
- Use a driver that is built on `cloudflare:sockets`. One that needs `node:net`
  or `node:tls` [does not work](#nodejs-compatibility).

### BroadcastChannel

The class exists so that a bundle can load, but its constructor throws.

## Compatibility flags

cellobjects honors these compatibility flags:

- `delete_all_deletes_alarm`
- `js_rpc`
- `fetcher_no_get_put_delete`
- `sqlite_vec`
- `websocket_standard_binary_type`
- The static-assets navigation flags

cellobjects accepts every other flag without effect.
`Cloudflare.compatibilityFlags` reports only the honored flags.

## Wrangler configuration

`cellobjects deploy` accepts `wrangler.jsonc` or `wrangler.json`, not
`wrangler.toml`.

The `name` value must contain 1 to 63 lowercase ASCII letters, digits, or
internal hyphens. It cannot start or end with a hyphen.

The accepted top-level keys:

- `$schema`, `name`, `main`, and `no_bundle`
- `compatibility_date` and `compatibility_flags`
- `durable_objects` and `migrations`
- `assets`, `services`, `triggers`, and `vars`
- `d1_databases`, `kv_namespaces`, `queues`, `workflows`, and
  `r2_buckets`
- `worker_loaders`
- `define` and `rules`
- `limits`

Any other top-level key, including `routes`, stops the deployment.

`define` and `rules` go to the esbuild run. Each `define` value is a
JavaScript expression, as in Wrangler. A rule `type` must be `Text`, `Data`,
or `CompiledWasm`, and each glob must have the form `**/*.ext` or `*.ext`,
because esbuild selects a loader by extension. Two rules that give one
extension different types stop the deployment. cellobjects already applies
`CompiledWasm` to `**/*.wasm`, so only that type is valid for `.wasm`.
`no_bundle` skips esbuild, so `no_bundle` with `define` or `rules` stops the
deployment.

`limits.cpu_ms` is how many milliseconds one invocation may calculate, a whole
number from 1 to 300000, as on Cloudflare. Without it an invocation has the
node's limit, 30 s unless its operator set another, and more than that limit it
does not get; see [Limitations](limitations.md#calculation). `limits` also takes
`background_ms`, `wait_ms`, `upload_silence_ms` and `alarm_ms`, which Cloudflare
does not have; see [Waiting](limitations.md#waiting). Any other key in it stops
the deployment. A change of `limits` alone is a new version.

An asset-only project can omit `main`. `cellobjects deploy` refuses an unsafe asset
path. It reads `.assetsignore` as Wrangler does, with one difference: a name that
begins with a dot, such as `.env`, stays private unless a line such as `!/.vite`
in `.assetsignore` publishes it. Only `.well-known` is public without one. See
[What is published](services/static-assets.md#what-is-published).

See [Limitations](limitations.md) for the operational limits.
