# Limitations

This version of cellobjects is a beta with these operational limits. See
[Cloudflare compatibility](cloudflare-compat.md) for the supported services,
APIs, and Wrangler configuration.

We are fixing 6 issues at the moment.

## Fleets

- A fleet runs one application, or several on shared nodes
  ([below](#apps-that-share-an-engine)). cellobjects has no account service,
  multi-tenant scheduler, or managed ingress.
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

## Apps that share an engine

On a node with several apps (`--dedicated-apps`) each app has an engine of its
own. If you write the same `shard` beside several apps, they run in one engine.
That saves about 20 MB of memory for each app after the first.

Each app keeps its own settings, variables, data, limits and deployments, in a
shared engine too. What they share is the room and the engine's life:

- **The line to the engine.** Two thousand waiting requests of one app stop the
  others on the same shard: their requests get a 503 until some of those are
  answered. Fewer are enough if they bring bodies of up to 64 KB, 15 MB together:
  then the others wait.
- **The threads that calculate.** Several long calculations of one app at once
  can stop the others until the CPU limit ends them.
- **The buffers for answers in pieces**, 32 MB in all. Many visitors of one app who
  read slowly make the downloads of the others slower.
- **The log.** An app that writes thousands of lines at once loses lines of its own,
  not of the others, and the log says how many.
- **The download of a new version.** The apps of an engine load one after the other.
- **The end of the engine.** An app that ends it, for example with too much
  [memory](#memory), interrupts the others.

So share an engine only between apps that trust each other. **A shard holds the
apps of one customer**: with apps of two, the node does not start, and says which
app it is. If one app disturbs another, take `shard` out of its line in the file and
start the node again.

## Object storage credentials

- The credential methods differ by provider. See
  [Configure object storage](README.md#configure-object-storage).
- Azure identity works only in the public Azure cloud. A managed identity from
  Azure App Service or Azure Container Apps does not work. Use a workload
  identity or a storage account key there.

## WebSockets

- An outbound Durable Object WebSocket keeps its cell resident. It closes when
  the cell moves to another node, so the application must store the connection
  intent and reconnect.
- A node limits the resident cells and outbound WebSockets.
- A sleeping (hibernatable) socket keeps its object on its node: the balancer
  does not move it. A node short of memory, or one that stops, still gives the
  object away and closes such sockets with 1012; their clients must connect
  again.
- A client that vanishes without closing its socket keeps its object in place
  until the node's line probes find it gone, about a minute
  (`CELLOBJECTS_LINE_VISITOR_PROBE_*`).
- **A message whose handler throws ends its socket**: the client gets what the
  handler sent before that, and then the close code 1011 with the reason
  `WebSocket message delivery failed`. On Cloudflare a socket of
  `ctx.acceptWebSocket()` stays open. Catch in the handler what a client's message
  can cause, such as `JSON.parse()` of a broken text. The object goes on, and so
  do its other sockets.
- Sockets of facets are refused.
- A handshake that announces a body is answered with 400, before the Worker
  runs. No browser and no WebSocket client sends one.

## TCP connections

These are the limits of `connect()`. How it behaves is in
[TCP sockets](cloudflare-compat.md#tcp-sockets).

- A request to a Worker holds at most 6 connections at once. A seventh is
  refused; on Cloudflare it waits. All cron expressions of one minute share the
  six.
- A Durable Object holds at most 32 at once, together with its outbound
  WebSockets (`CELLOBJECTS_MAX_OUTBOUND_WEBSOCKETS`), and never more than half of
  `CELLOBJECTS_MAX_CELL_REQUESTS`. A node limits the connections of all its
  Workers, and the objects that such connections keep in memory. All steps that
  one run of a workflow has at work hold together as many as an object.
- At most 16 MiB can wait to be sent, and 128 MiB for all requests and objects of
  an isolate together. Past that the write fails and the
  connection ends: wait for each `write()`. That is no help against the others:
  where they wait with very large writes, a small one fails too. The PostgreSQL
  driver `postgres` does not wait, so one statement of it can carry about 12 MiB;
  `pg` has no such limit.
- A server that takes nothing for 60 seconds counts as gone
  (`CELLOBJECTS_LINE_ORIGIN_SOCKET_STALL_S`).
- `connect()`, like `fetch()`, reaches public addresses only, of the machine's
  own only its websites, and not port 25, until `CELLOBJECTS_EGRESS_ALLOW` names an exception or `CELLOBJECTS_EGRESS` is
  `open`. Neither opens the internal listener of its own node. See
  [security](security.md#where-an-application-may-connect-to).
- The same rule holds for a bucket of `r2_remote_buckets`. If you run your own S3
  store on a private address, add it: `CELLOBJECTS_EGRESS_ALLOW=10.0.0.6:9000`,
  or `s3.internal:9000` if its endpoint is a name. `cellobjects dev` needs no
  entry.
- The machine's own public address is open at ports 80 and 443 and at the node's
  own public port. Several homeservers on one machine that talk to each other at
  port 8448 need an entry for each, such as `matrix.example.com:8448`.

## Facets

- A facet stays open until its object leaves the node, or until it is deleted. An
  object can have 1,000 facets open at once, and an engine 4,000; the next one is
  an error. How many facets *exist* has no limit.
- A facet cannot be created or deleted inside a storage transaction.
- A facet that calculates without end is stopped 2 seconds after its object ends
  it or leaves the node, where it stands: an open `transactionSync()` leaves nothing,
  single `sql.exec()` calls that had returned stay. If other code holds the same
  isolate meanwhile, a facet of another object for example, that takes until the CPU
  limit of that code. And while a facet of the application's own class calculates, its
  object cannot run, so it cannot call `abort()` or `delete()` either, until that limit.

## Storage of an object

- What an object saves with `storage.kv`, `sql.exec()`, `transactionSync()` or
  `setAlarm()` is saved at once. If its code then calls `ctx.abort()` in the same
  turn, the save stays, and nobody sees it before it is proven, as with every save. On Cloudflare
  it is gone, because a turn's saves are one there. What `put()` and `delete()`
  have not saved by then goes with the object on both.

## Start of an application

- The top level of a module may use `await`, but only for work that ends by
  itself, such as `WebAssembly.instantiate(bytes)`. `fetch()` and `connect()`
  fail there at once, with "Disallowed operation called within global scope", as
  on Cloudflare; an application that catches the error starts. An application
  whose top level waits for a timer, or never ends, does not start: a new
  deployment is refused with "Top-level await in module is unsettled", and the
  version before it goes on. (Cloudflare refuses the timer itself. Here one may be
  started, but not waited for.) Until December 2026 such an application was
  served, with its module half done.
- There is no `Atomics.waitAsync`. An isolate has one thread, so nobody could
  wake whoever waits.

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

**What the visitors of a node may hold together** has limits, so that the
node's own work, saving above all, keeps its memory and its files. Each number
is a share of the server unless the operator sets it; `/state` shows under
`visitors` how much is held and how many found no room.

- **Connections**, WebSockets included: 26,214 on a server with 4 GB
  (`CELLOBJECTS_MAX_VISITOR_CONNECTIONS`). It is a quarter of the memory
  threshold at 32 KiB each, and at most half of the files that the process may
  open. Near the limit the node closes connections that rest between two
  requests, and for some seconds each one after its answer; at the limit it closes
  a new one at once.
- **WebSockets** get three quarters of them, so that plain requests go on. One
  more handshake is answered with 429 and `Retry-After`, before the Worker runs.
  An open WebSocket is never closed to make room for another one, also when it
  says nothing for hours. It is closed when it does not take what waits for it
  (below).
- **What has not arrived whole**: 409 MB on a server with 4 GB
  (`CELLOBJECTS_MAX_UNFINISHED_MB`), an eighth of the memory threshold. It counts
  request bodies under 1 MiB until the Worker's engine has them, and WebSocket
  messages until their object has them; also those that an object of yours sends
  to a Worker over a WebSocket. The first 16 KiB of each are
  free, so a login or a chat message always goes through, and the last quarter is
  only for those that hold up to 1 MiB: large ones hardly ever keep out a small
  picture or form. Only bytes that came count, not the length that was announced.
  What waits for one slow Worker, or for an object that is slow or shut
  (`blockConcurrencyWhile`), can use up the room for others meanwhile: first that
  for large messages, then that for bodies and messages over 16 KiB.
- **Uploads** of 1 MiB or more, or of unknown length: 500 at once
  to one engine (`CELLOBJECTS_MAX_UPLOADS`), a quarter of the 2,000 requests that
  an engine works on. Such an upload keeps its place there until it has arrived
  or the answer begins. So uploads never keep out a visitor who sends nothing, or
  little, nor the uploads of an application with an engine of its own. It does
  not matter how long one takes: 1 GiB is fine.

When there is no room for one more in one of the last two, a visitor who brought
less than 64 KiB in ten seconds while the node waited for him gives way
(`CELLOBJECTS_LINE_VISITOR_GIVES_WAY_S`): his request gets a 408, his WebSocket
is closed with 1013, "try again later". If nobody rests, the new one is refused:
429 with `Retry-After`, or 1013. While a quarter of the memory and one place for
an upload are free, nobody is cut, however slow his line is.

- **What waits for WebSocket clients that do not read**: as much again
  (`CELLOBJECTS_MAX_UNREAD_MB`). A phone in a pocket or a tunnel takes nothing,
  and what its room sends meanwhile waits in the node. The first 16 KiB for each
  client are free, so one that keeps up never needs any.

When that is used up, the client that has taken nothing for longest is cut, if
that is ten seconds or more (the node looks every three), and its object hears a
close. If all of them take
something, the one for whom there is no room is closed with 1013. Behind a proxy
that takes everything ahead of a slow client, the node sees the proxy. As long as
there is room each client may have 32 MiB waiting and be silent for a minute, as
before. So send large things to many clients as an address and not as a message:
1 MB to a room of 1,000 needs 1 GB until all have it.

**Objects that wait for the same thing.** Objects of one application can share
a promise through a variable of the module: Room 12 loads a list, and Room 40
waits for it too. When Room 12 is stopped, its load ends, and Room 40 hears an
error that says so (`The operation was ended: the Durable Object that started it
is stopping`). That is no failure of the load: ask again.

- When the node stops both, at a shutdown or at the end of a deploy, Room 40
  cannot save what it makes of that error, so its next owner does not read
  "failed" for work that was only interrupted. That holds however many objects
  end together. What is left is rare, as an object that is just starting when
  the time is over.
- When only Room 12 stops, Room 40 lives on, and may save. A deploy does that: it
  stops an object that has nothing to do at once, and gives a busy one up to a
  minute.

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
- When a request of a plain Worker is over, with its `waitUntil()` work, the
  bodies it neither read to the end nor passed on are given up at once. Another
  request can't read them on: share the text, not the `Response`.
- A function that a request got from a service, and keeps for others, works for
  that request: what it loads ends with it. Cloudflare refuses such a call.
- The next read of a body that was given up fails with an error that says so.
  Read a body you need before a long pause, and `cancel()` one you don't need.
- Open a body when you need it. Of several that a Worker opens together and
  sends one after another, R2 objects too, the later ones are lost if the
  first takes longer than 120 s. celld had no limit on an R2 object's body
  while its request ran.
- The operator's number is `CELLOBJECTS_LINE_WORKER_NOT_READING_S`, for every
  application alike.

**A call holds its place from its start to its answer.** An object has 2,000
places for calls that the node has not answered, all plain Workers of an engine
have 2,000 together, and the whole engine has 16,000: `fetch()`, another object or
service, KV, R2 and `connect()`. More stand in line.
A call whose body is a stream that its Worker makes slowly holds a place for all
that time, so make the bytes first and call then, if many do it at once.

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
  silence it, and the node would kill it with all of them.
- **PBKDF2 takes at most 100,000 iterations**, as on Cloudflare:
  `crypto.subtle.deriveBits` and `deriveKey`, and `node:crypto`'s `pbkdf2` and
  `pbkdf2Sync`, refuse more with workerd's `NotSupportedError` ("Pbkdf2 failed:
  iteration counts above 100000 are not supported (requested n)."). One call is
  one native loop, which nothing could end sooner on a shared engine.
- **A request to a Worker**, an RPC or a queue batch counts for itself, its
  `waitUntil` work included. Past the limit it fails with `Worker exceeded CPU
  limit of <n> ms`, and nothing else of the Worker.
- **A Durable Object** has one count. Each request, RPC, alarm, WebSocket
  message or piece that a TCP connection brings starts it again. A block or a
  transaction does not. A tenth of the time between two turns is given back, so
  a small timer never adds up to the limit. Past the limit the object is reset,
  as on Cloudflare: its memory is lost, its saved data stays, an open
  transaction is rolled back, and its other requests under way fail with the
  same error.
- **An alarm** that passes the limit has failed and is retried, six times at
  most. **A cron** is retried without an end.
- **D1, KV and queues** have the node's limit, whatever the application asks for
  itself. A D1 statement past it fails with `D1 DB exceeded its CPU
  time limit and was reset.`; each query, batch or `exec` call counts for
  itself, so only one very long step of a migration needs more.
- The log has `cpu_limit_exceeded`, at most one line a minute for an object, and
  `/state` counts them under `cpu_limit_exceeded`. A node of several apps counts
  them for each app, in its row of `engines`, and their sum at the top.

## Memory

An isolate may hold 128 MB of JavaScript values, as on Cloudflare
(`CELLOBJECTS_V8_HEAP_LIMIT_MB`). The objects of an application share isolates,
and so they share this memory.

- **Code may go over the limit while it runs**, up to twice the limit. Past that
  it is ended: a request to a Worker fails with `Worker has exceeded memory
  limit.`, and an object is reset with `Durable Object's isolate exceeded its
  memory limit and was reset.`
- **What is kept when the code gives way has to fit.** An isolate that reached
  its limit is cleaned after the turn, or a second after the last time. If more
  than nine tenths of the limit is still in use then, it is replaced, and every
  object in it is reset: what it kept in
  variables is lost, what it saved stays, a socket that it took with `accept()`
  is closed with 1011, and one that can sleep stays open. This also happens when
  no single request did anything wrong, as with a slow leak, or with objects that
  only together keep too much.
- **An alarm whose handler ends for the memory** is tried again. The try counts
  towards the six after which the alarm is given up only if it was in the
  handler's turn that the limit was passed, and the memory in use grew by half of
  the limit since the handler began. So an alarm that needs little is not lost
  because its neighbours keep much; it is tried until there is room. What nobody
  can tell is whose the memory is. Three cases come out wrong:
  - An alarm that needs more than half of the limit is given up also when a
    neighbour keeps the rest.
  - So is one that needs little, if in each of its seven runs a neighbour takes
    half of the limit while the alarm waits for something.
  - One that fills the isolate nearly, so that it is always a neighbour's request
    that passes the limit, is tried without an end, and resets the others each
    time.
- **Objects that do not fit together are spread as they come and go**: an isolate
  that was full takes no new object until half of those it had have left, or ten
  minutes have passed. It takes a few such resets until each object has its place.
- **Objects that are always in use do not leave, and so they are not spread.** If
  they keep too much together, all of them are reset again and again, until some
  are idle and the node puts them away. It does that when its memory is short, or
  after a time that you set (`CELLOBJECTS_IDLE_EVICT_S`; without it, idle objects
  stay). Keep less in each object, or set a higher `CELLOBJECTS_V8_HEAP_LIMIT_MB`.
- **An object that alone keeps more than nine tenths of the limit is reset again
  and again**, and so is every object of an application whose variables outside
  its objects grow as large as that. Nothing gives it up.
- **One request can make the engine take 2 GB for a moment**, whatever the limit
  is. A large list, table or text is one block of memory, up to 1 GB, and a list
  that grows is there twice while it is copied. V8 ends the whole process if a
  block does not fit under its limit. So V8 gets that room, and the code is ended
  after the block. An object with 1.6 million names took the engine to 340 MB,
  `new Array(100_000_000).fill(0)` to 1.4 GB, and the largest list there is, of
  130 million, to 2.2 GB; with `JSON.stringify` of that list it was more than 2.9.
  Code of 30 MB that a Worker Loader loads took 4 GB: nothing bounds V8 there.
- **On a small server such requests take turns.** An engine gives V8 at most
  three quarters of the memory that the machine, or the engine's group, has left.
  If several applications need that room at once, one gets it, and the others
  wait for it, in the order in which they asked. A body of more than 16 MB waits
  before it becomes a text, also when the application does little with it. The
  room is the application's until its code waits for something: code that reads
  such a text and then calculates holds the others up for as long. With 3 GB for
  the engine, eight at once that each escape a text of 50 MB were all answered,
  the last one after 85 s, at 2.7 GB. All requests of other applications go on.
  Those in the same isolate wait too: a neighbour object waited 38 s. If one call
  keeps the room for more than 60 s, the next one goes on with twice its limit;
  if that is too little, the engine ends, and the node starts another one.
  Two engines on one server do not know what the other one gave: give each
  node's unit a `MemoryMax=` of its own, and its engine asks for its own part.
  If Linux ends an engine for memory after all, systemd stops the whole node,
  unless its unit says `OOMPolicy=continue`
  ([The supervisor](guarantees.md#the-supervisor)).
  `CELLOBJECTS_MAX_REQUEST_BODY_BYTES` limits a body where it comes in.
- **An application that keeps that much before its first request does not load**,
  for example a large table that its first lines make. The deploy is refused, and
  so is a call of a loaded Worker. The error begins with `Worker has exceeded
  memory limit.` and says what keeps too much.
- **A long JSON text is read in pieces**: by `JSON.parse`, `request.json()`,
  `response.json()` and for JSON modules, when it has more characters than a 64th
  of the memory limit (2 million at 128 MB). V8 makes the value of a text in one
  call that no limit ends, and some texts become 70 times as large. In pieces the
  code that reads it is ended like any other that takes twice the limit. The value
  is the same.
  Two things differ for such a text. In the `SyntaxError` of a wrong one the
  position is that in the piece, and the words say where the piece begins. And a
  reviver gets no `context.source`: asking for it throws a `RangeError`, because
  code that reads long numbers from it would take the rounded ones without a word.
- **A name in a JSON text can still arrive wrong, if it holds a quote, a backslash
  or a control character.** V8 152.1 takes a name that is written with an escape
  for another one, if that is how it begins and somebody sent it before to the
  same isolate. So names are written without escapes before V8 reads them, but
  these three cannot be. It holds for everything that calls
  `JSON.parse`, the application's own code too.
- **JSON modules that are too much together** keep an application from loading,
  with `Worker has exceeded memory limit.`
- **The bytes of buffers have a limit of their own**, twice the other one: 256 MB,
  for `ArrayBuffer`s and the memory of WebAssembly together. Cloudflare has 128 MB
  for everything. A buffer that does not fit is refused with `RangeError: Array
  buffer allocation failed`, and the code can go on; small ones, under 64 KB, find
  room up to twice as much. An isolate that keeps more than nine tenths of the
  limit after a turn is replaced as above. Code that reads more and more bytes from
  its storage in one turn is ended at twice the limit.
- **What takes many bytes in one turn is not always seen in time.** WebAssembly
  memories and resizable buffers count after the turn: one memory cannot be larger
  than the limit, but code that makes several and fills them at once can take more.
  One memory of more than nine tenths of the limit counts as full, also if nothing
  was written to it, and then each request gets a new isolate.
  A `SharedArrayBuffer` that can grow is not counted at all.
- **A body of 128 MB or more becomes no text.** `text()`, `json()`, `formData()` of
  a form without files, `TextDecoder.decode()`, `Buffer.toString()` and `text()` of
  `node:stream/consumers` throw a `RangeError` with `Invalid string length`, because
  `split()` of such a text could end the engine. A text that the application puts
  together itself is not looked at: from the pieces of a `TextDecoder` with
  `{ stream: true }` or of a `TextDecoderStream`, or with `repeat()`.
  `arrayBuffer()` has the bytes twice for a moment, so it gives a body of up to
  about 125 MB; `body` gives any. On Cloudflare a request body may have 100 MB on
  the Free and Pro plans and 200 MB on Business. A second `arrayBuffer()` of the same
  body fails, as there; a small body, which comes whole (up to 64 KiB), gives its
  bytes again.
- **Two large texts one after the other can be too much**, where one is not: a
  request that escaped two texts of 20 MB, without waiting for anything in
  between, was ended for its memory, and one of 50 MB was answered. V8 gets its
  room once until the code waits.
- **What an application must not do with a large text.** One call that makes very
  many values cannot be ended while it runs. If it needs more memory than the
  engine may take, the engine ends, and with it the requests of every application
  that it serves. These are too much:
  - `replaceAll()` or `replace()` of more than about 50 million places in one text,
    as when code escapes a text of 80 MB that is nearly all `&` or `<`;
  - `split()` or `match()` with a pattern, such as `split(/\r?\n/)`, that finds more
    than 100 million pieces;
  - `flat()` whose list has more than 134 million places, and `Object.keys()` of a
    typed array with more than about 60 million, also without any large text.

  Refuse a body that is larger than you need (`Content-Length`, or count as you
  read), or read it as a stream and treat it piece by piece. workerd has the same
  V8 and nothing against this either.
- **Code that cannot be ended costs every application of the engine a restart.**
  Now and then V8 does not end a loop that it was told to end, and it never ends a
  call into its own code. When an isolate needs more than eight times its limit
  (or than its limit and 1.75 GB, if that is more, or than the machine has left), or code has calculated for two
  more minutes after it was ended, the engine ends itself, and the node starts
  another. Its log says who did it (`engine_ends_itself`).
- **Nothing slows down an application that does this again and again.** The node
  does not count whose code ended the engine, so one bad application interrupts
  all that share its engine for as long as somebody calls it. Give
  an application that you do not trust an engine of its own
  (`--dedicated-apps`).
- **An application whose requests each fill an isolate gets one after the other.**
  A full isolate of a Worker takes no new requests, but it stays for those that it
  has. The next request gets a new isolate, also beyond
  `CELLOBJECTS_MAX_STATELESS_ISOLATES`: that counts a full one only while its code
  runs, and not while its requests wait. At a limit of 64 MB, 16 requests that each
  kept 60 MB and waited had 16 isolates and 1 GB. So what bounds the number of an
  application's isolates is the number of its requests under way. Set
  `CELLOBJECTS_MAX_REQUESTS`; without it there is no bound. In each single isolate
  all requests end when it holds four times the memory limit, and the engine ends
  when it holds eight times.
- **Such requests can also stop the whole engine for a while.** Code that
  calculates holds a thread, and the engine has threads to spare for
  `CELLOBJECTS_MAX_STATELESS_ISOLATES` of them. If more isolates than that begin to
  calculate after a wait, or those of several Workers, or of the old and the new
  version during a deployment, together, everybody waits until the CPU limit ends
  them. That can take several times the limit.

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
- **A run that cannot end** (a native call that never looks or that waits for
  [memory](#memory), another object's endless turn in the same isolate) is
  reported by the engine once (`cut_not_ended`, naming whose turn holds the
  isolate) and given up by the node after its backstop; the next run waits until
  the first is over, since one alarm never runs twice at once.
- **A release that fails** (a swap to a new version that does not go through)
  leaves the object reset in place: its runs were ended before the release was
  tried.
- **What a run had asked outside itself is withdrawn when the run is ended** (an
  alarm's time, the CPU limit, a stop, the object's own reset; every request of
  an object, not only an alarm): a `fetch` to an outside server is cancelled,
  and what the server already did stays done. An object that the run had called
  is not stopped: it is told that its caller has gone (`request.signal` fires
  for a `fetch`), and its method runs on to its end, as on Cloudflare. A handler
  that throws was not ended: what it had begun goes on, as on Cloudflare, also a
  call that still waits until the save before it is proven.
- **An engine death during an alarm's run** does not count the first time.
  From the second death in a row, each one counts as one of the alarm's
  retries, so an alarm whose handler keeps killing its engine is given up after
  eight deaths in a row: the first is free, then six count, as Cloudflare's six
  retries. The give-up deletes only the alarm (the log has
  `alarm_given_up_after_engine_deaths`); the object's data stays. Cloudflare
  never counts an internal error as a retry.
- **This holds only on an engine of one application**: a node of one
  application, or an application of `--dedicated-apps` without `shard` (a
  dedicated or a `quarantine` engine). There a crash can only be the
  application's own code. On a shard engine, a death may be another
  application's doing, and nothing yet moves a crashing application off a shard.
  So no death counts there, and no alarm there is ever given up for engine
  deaths.
- **After a death the next run waits**, on every engine: 2 s after the first
  death in a row, then 4, 8, ... up to `CELLOBJECTS_ALARM_DEATH_PAUSE_MAX_S`
  (64 s). The log has `alarm_run_paused_after_engine_deaths`. On a shard this
  pause is the only bound: an alarm that keeps crashing a shard engine crashes it
  about once a minute, until you give its application an engine of its own.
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
