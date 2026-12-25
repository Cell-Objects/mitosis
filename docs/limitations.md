# Limitations

This version of cellobjects is a beta with these operational limits. See
[Cloudflare compatibility](cloudflare-compat.md) for the supported services,
APIs, and Wrangler configuration.

We are fixing 6 issues at the moment.

## Fleets

- A fleet runs one application. cellobjects has no account service, multi-tenant
  scheduler, or managed ingress.
- A fleet stores its durable state in an S3-compatible bucket, a Google Cloud
  Storage bucket, or an Azure Blob Storage container. Only `cellobjects dev` can use
  the local SQLite object store.
- Ownership balancing counts cells by node weight, not by CPU or memory use.
  It moves only hibernated cells, so a fleet without idle eviction balances
  only the cells that hibernate on their own.

## Networking and security

- cellobjects does not terminate TLS. Terminate public TLS at an ingress proxy, and
  put the internal listener on a private network or an encrypted overlay.
- Peer traffic is plaintext HTTP. The fleet HMAC authenticates tunnel
  establishment and control requests but does not encrypt data, so the network
  must provide confidentiality.
- The fleet bucket controls the fleet. Give its credentials access to one fleet
  only. See [Security](security.md).

## Object storage credentials

- The credential methods differ by provider. See
  [Configure object storage](README.md#configure-object-storage).
- Azure identity works only in the public Azure cloud. A managed identity from
  Azure App Service or Azure Container Apps does not work. Use a workload
  identity or a storage account key there.

## WebSockets

- With WebSockets slice 6b: an outbound Durable Object WebSocket keeps its
  cell resident. It closes when the cell moves to another node, so the
  application must store the connection intent and reconnect.
- A node limits the resident cells and outbound WebSockets.
- A sleeping (hibernatable) socket keeps its object on its node: the balancer
  does not move it. A node short of memory, or one that stops, still gives the
  object away and closes such sockets with 1012; their clients must connect
  again (D115 WS-20, WS-21).
- A client that vanishes without closing its socket keeps its object in place
  until the node's line probes find it gone, about a minute
  (`CELLOBJECTS_LINE_VISITOR_PROBE_*`).
- Sockets of facets are refused (D17).

## Waiting

A request whose caller waits has no time limit, as on Cloudflare; work nobody
waits for any more (a handler after its caller left, a plain Worker's
`waitUntil` after its answer) has 10 minutes; a visitor's upload that brings
nothing for 60 s while the Worker reads it gets a 408. The operator sets the
node's numbers (`CELLOBJECTS_LINE_CALLER_WAITS_S`,
`CELLOBJECTS_LINE_NOBODY_WAITS_S`, `CELLOBJECTS_LINE_VISITOR_SILENT_UPLOAD_S`).

- **Lower them for an application** in the Wrangler configuration's `limits`,
  in milliseconds: `wait_ms` (1000 to 86400000), `background_ms` (30000 to
  3600000; 30000 is Cloudflare's `waitUntil`) and `upload_silence_ms` (10000 to
  600000). Cloudflare has no such keys; wrangler's `limits` has `cpu_ms` and
  `subrequests` only.
- They count up to what the node allows: an application that asks for more is
  deployed, runs with the node's number, and the node's log says so
  (`app_limit_lowered`). A node from before these keys refuses such a
  deployment by name (`app-limits-v1`).
- **An object's alarm time**, `alarm_ms` (1000 to 3600000), lowers
  `CELLOBJECTS_ALARM_RUN_S` (15 minutes) for the application's alarm handlers
  (`"alarm_ms": 300000` is 300 s, as on celld). It has a
  feature of its own, `app-limits-alarm-v1`, so a node of the first keys refuses
  it by name too.
- A request cut by `wait_ms` fails as a handler over its budget does
  (`handler exceeded <n> budget`).
- An application whose own deadlines assume that a request ends at 300 s, as
  on celld, can say `"wait_ms": 300000`.

**A body that a Worker asked for and stops reading** (the answer of a
`fetch()`, of another object or of a service, or an R2 object) is given up
after 120 s without a read, with the connection behind it: otherwise paused
downloads could hold any number of connections open. Only the pause counts:

- Every read starts the time again, and a read that waits for the origin has no
  limit.
- A Worker that passes a body on as it reads it, through a stream of its own,
  whole or cut into lines, loses nothing to a slow visitor: while a write waits for the one who takes
  the bytes, the time of the bodies that the same request read lately (at most
  four) does not count. That is so for an answer and for an upload that the
  Worker produces, not for a body it writes to a `connect()` socket.
- The next read of a body that was given up fails with an error that says so.
  Read a body you need before a long pause, and `cancel()` one you don't need.
- Open a body when you need it. Of several that a Worker opens together and
  sends one after another, R2 objects too, the later ones are lost if the
  first takes longer than 120 s. celld had no limit on an R2 object's body
  while its request ran.
- The operator's number is `CELLOBJECTS_LINE_WORKER_NOT_READING_S`, for every
  application alike.

## Calculation

One invocation may calculate for 30 seconds, as on Cloudflare. Only calculation
counts: waiting for a timer, a request or storage is free.

- **Lower it for an application** with `limits.cpu_ms` in the Wrangler
  configuration, from 1 to 300000 ms. It counts up to what the node allows: an
  application that asks for more is deployed, runs with the node's limit, and the
  node's log says so (`cpu_limit_lowered`).
- **Change what a node allows** with `CELLOBJECTS_CPU_LIMIT_MS`, up to 300000 ms.
  It is also the limit of an application that names none. `0` switches it off;
  an application can still declare a limit of its own. On a node with shard
  engines (`--dedicated-apps` with a `shard`) it must be above 0 and below
  `CELLOBJECTS_LINE_ENGINE_SILENT_S`, or the node does not start: code that
  calculates on every worker of an engine that several applications share would
  silence it, and the node would kill it with all of them (alarm step 7, N4).
- **PBKDF2 takes at most 100,000 iterations**, as on Cloudflare:
  `crypto.subtle.deriveBits` and `deriveKey`, and `node:crypto`'s `pbkdf2` and
  `pbkdf2Sync`, refuse more with workerd's `NotSupportedError` ("Pbkdf2 failed:
  iteration counts above 100000 are not supported (requested n)."). One call is
  one native loop, which nothing could end sooner on a shared engine (alarm step
  7, E11).
- **A request to a Worker**, an RPC or a queue batch counts for itself, its
  `waitUntil` work included. Past the limit it fails with `Worker exceeded CPU
  limit of <n> ms`, and nothing else of the Worker.
- **A Durable Object** has one count. Each request, RPC, alarm or WebSocket
  message starts it again, and a tenth of the time between two turns is given
  back, so a small timer never adds up to the limit. Past the limit the object
  is reset, as on Cloudflare: its memory is lost, its saved data stays, an open
  transaction is rolled back, and its other requests under way fail with the
  same error.
- **An alarm** that passes the limit has failed and is retried, six times at
  most. **A cron** is retried without an end.
- **D1, KV and queues** have the node's limit, whatever the application asks for
  itself. A D1 statement past it fails with `D1 DB exceeded its CPU
  time limit and was reset.`; each query, batch or `exec` call counts for
  itself, so only one very long step of a migration needs more.
- The log has `cpu_limit_exceeded`, at most one line a minute for an object, and
  `/state` counts them under `cpu_limit_exceeded`.

## Alarms

- **An alarm's handler may run for 15 minutes**, as on Cloudflare
  (`CELLOBJECTS_ALARM_RUN_S`, 1 to 3600 s, or the application's lower
  `limits.alarm_ms`). The time runs from where the handler begins, after the
  input gate, until its promise settles; work it leaves in `waitUntil` is not
  bounded by it. At the end of its time the object is reset: its memory is gone,
  what it left open in storage is rolled back, its other requests under way fail
  with `Alarm exceeded its allowed execution time`, and the run counts as one of
  the alarm's six retries. A cron, a queue's deliveries and the other objects
  cellobjects supplies keep the handler budget (300 s) instead.
- **A stop, a deploy or a release ends a run within 2 s** (or half the
  operation deadline when that is less), whatever it does: the object is reset
  as above, without counting. Its waits end at once, and its abort listeners run
  within those 2 s. A statement that reads a paged database waits for the one
  page request that is under way besides (30 s at most with a stalled bucket);
  beyond the stop's 25 s without progress the object is then left behind.
- **A run that cannot end** (a native call that never looks, another object's
  endless turn in the same isolate) is reported by the engine once
  (`cut_not_ended`, naming whose turn holds the isolate) and given up by the node
  after its backstop; the next run waits until the first is over, since one
  alarm never runs twice at once.
- **A release that fails** (a swap to a new version that does not go through)
  leaves the object reset in place: its runs were ended before the release was
  tried.
- **What a run had asked outside itself is withdrawn when the run is ended** (an
  alarm's time, the CPU limit, a stop, the object's own reset; every request of
  an object, not only an alarm): a `fetch` to an outside server is cancelled,
  and what the server already did stays done. An object that the run had called
  is not stopped: it is told that its caller has gone (`request.signal` fires
  for a `fetch`), and its method runs on to its end, as on Cloudflare. A handler
  that throws was not ended, and a call of it that has left goes on. But a call
  made right after a save waits in the engine until the save is proven, and a
  handler that throws meanwhile takes it along: it is never sent, where
  Cloudflare sends it (ledger 3.45). `await` the call, or the save
  (`storage.sync()`), before anything that can throw.
- **An engine death during an alarm's run** does not count the first time.
  From the second death in a row, each one counts as one of the alarm's
  retries, so an alarm whose handler keeps killing its engine is given up after
  eight deaths in a row: the first is free, then six count, as Cloudflare's six
  retries. The give-up deletes only the alarm (the log has
  `alarm_given_up_after_engine_deaths`); the object's data stays. Cloudflare
  never counts an internal error as a retry (D99 (7)).
- **This holds only on an engine of one application**: a node of one
  application, or an application of `--dedicated-apps` without `shard` (a
  dedicated or a `quarantine` engine). There a crash can only be the
  application's own code. On a shard engine, a death may be another
  application's doing, and nothing yet moves a crashing application off a shard
  (quarantine, master list 46). So no death counts there, and no alarm there is
  ever given up for engine deaths (D104).
- **After a death the next run waits**, on every engine: 2 s after the first
  death in a row, then 4, 8, ... up to `CELLOBJECTS_ALARM_DEATH_PAUSE_MAX_S`
  (64 s). The log has `alarm_run_paused_after_engine_deaths`. On a shard this
  pause is the only bound: an alarm that keeps crashing a shard engine crashes it
  about once a minute until quarantine catches it.
- **The count is the object's, not one alarm's.** An alarm that a request sets
  again after some deaths inherits them, and a handler that sets its alarm again
  before it crashes is still caught. The count is kept in the node's memory: a
  move of the object to another node, or a restart of the node, starts it again
  at zero.
- **Crons, queue consumers and the other objects that cellobjects itself
  supplies** are never given up for engine deaths. Their runs go on, after the
  same pause.

## Memory of one call

An engine out of memory ends with every object in it, so what one call may
take is limited:

- **`gunzipSync`, `inflateSync` and `inflateRawSync`** of `node:zlib` give at
  most 32 MiB. More is a `RangeError` with the code `ERR_BUFFER_TOO_LARGE`;
  `maxOutputLength` lowers the limit and does not raise it. A
  `DecompressionStream` has no limit on its whole. A chunk that holds more than
  16 MiB comes out in pieces, each made when the reader asks for it, so its
  `write()` and a `close()` after it wait for a reader: begin to read before you
  await them.
- **`HTMLRewriter`** runs at most 128 transforms at once in an isolate and 512
  in an engine, each on a thread of its own; the next `transform()` throws a
  `RangeError`. A transform ends when its response is read to the end or
  cancelled, or with its request. Rewrite many pieces in groups, not all
  together with one `Promise.all`.

The tables in which FTS5 keeps an index cannot be written by SQL. A table of
your own that has such a name, `log_content` beside an FTS5 table `log`, can
only be read too.

## Platforms

- There are no ready-made binaries yet. [Build them from source](../README.md#install).
- A fleet runs on Linux, x86-64 or ARM64.
- macOS is for `cellobjects dev` only. The code has what a Mac needs, but we
  have not tried it on one yet.
- Windows is not supported.
