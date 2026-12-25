# Durable Objects / Cells

A Durable Object is a single-threaded actor with its own SQLite database, and
cellobjects calls each running Durable Object a cell. cellobjects replicates the database
to the fleet. Read the
[Cloudflare Durable Objects documentation](https://developers.cloudflare.com/durable-objects/)
for the standard API.

## Example

The [counter example](../../examples/counter) keeps a counter in the key-value
storage of a Durable Object, and it uses `idFromName()` to give each name a
separate counter.

<!-- cellobjects-example: counter -->

## API

- `env.COUNTER.idFromName(name)` returns an id, and `env.COUNTER.get(id)`
  returns a stub. `getByName(name)` performs both steps.
- `newUniqueId()` and `idFromString()` create and parse a random id.
- `ctx.storage.get()`, `put()`, `delete()`, `list()`, and `deleteAll()` are
  the key-value methods.
- `ctx.storage.sql.exec()` runs SQL on the database of the object. The tables
  in which FTS5 and vec0 keep their own data can be read, not written, as
  FTS5's on Cloudflare.
- `transaction()` and `transactionSync()` group several writes.
- `storage.setAlarm()`, `getAlarm()`, and `deleteAlarm()` manage one alarm per
  object, and cellobjects calls the `alarm(alarmInfo)` handler.
- `ctx.acceptWebSocket()` accepts a hibernatable WebSocket, and cellobjects calls
  `webSocketMessage()` for each frame.
- `blockConcurrencyWhile()` closes the input gate.
- `storage.sync()` waits for the durability of the earlier committed writes.

## Identity and addressing

cellobjects creates the object at the first call on a stub, not at `get()`.

`idFromName()` derives a 64-digit hexadecimal id with HMAC-SHA-256 over the
name, under a key that cellobjects builds from the script name and the class name.
One name therefore reaches one object from every node. `ctx.id.name` holds the
name when it is 1024 UTF-8 bytes or less, as on Cloudflare; a longer name still
routes correctly.

`newUniqueId()` draws random bytes, so keep its `toString()` form to reach the
object again. `idFromString()` verifies the HMAC, so cellobjects refuses an id from a
different namespace.

A rename of the Worker script therefore reaches new, empty objects, and the old
objects keep their storage under the old ids.

## Ownership and the single-threaded model

Exactly one node serves a cell at a time. A node claims a cell with a
conditional write of an ownership record to the fleet bucket. Each activation
advances a fencing epoch that appears in the storage prefix, so a node that
lost the cell writes only into a superseded prefix. The
[guarantees](../guarantees.md) page gives the full mechanism. cellobjects forwards
each stub call to the owner node.

Inside the cell, one synchronous turn runs at a time. An event that awaits can
overlap another event unless `blockConcurrencyWhile()` closes the input gate.

An open `storage.transaction()` holds back everything that does not belong to
it: new events, and also the events that already run, with their storage calls,
their finished operations, their background work, and their abort signals. They
go on when the transaction is over, after the code that called it. So a save
of one request cannot become part of another request's transaction. What the
transaction's own code starts belongs to it. A nested transaction holds back
the rest of the outer one in the same way. The abort signal of the request
that runs the transaction waits as well: when its client leaves, its abort
listeners run after the transaction, as on Cloudflare, and what they save is
not rolled back with it. So a transaction that waits for its own request's
abort waits until its 30-second limit, which resets the object, as on
Cloudflare; here it used to see the abort and commit.

cellobjects holds a response until a durability proof covers every write that the
response can reveal, as the Cloudflare
[output gate](https://developers.cloudflare.com/durable-objects/best-practices/rules-of-durable-objects/)
does, so an application does not have to `await` a `put()`.

The output gate holds each WebSocket frame only for its own proof, so a
`webSocketMessage()` handler that sends and then awaits delivers that frame
while it runs. On one socket, cellobjects starts message handlers in arrival order
but does not wait for one to finish before the next starts, so an incoming
message can cancel work that an earlier handler awaits. A hibernatable socket
delivers frames in send order across WebSocket handlers and RPC methods.

A cell keeps no in-memory state across an eviction, so the constructor runs
again at the next event. Ownership can also move when a node stops or drains,
or when idle rebalancing moves a hibernated cell. A hibernatable WebSocket
survives hibernation on the same node, and it closes when the cell moves, so
the client must reconnect.

## Durable storage and alarms

A class that a `new_sqlite_classes` migration declares can use the key-value
methods and `ctx.storage.sql.exec()`. The `transactionSync()` callback receives
no argument, as in workerd, and a throw rolls it back. A transaction can start
a nested transaction; a failed nested transaction discards only its own
writes, and the enclosing transaction can still commit.

The synchronous `ctx.storage.kv.list()` iterator reads one entry per step and
does not block later writes. Each step resumes after the last returned key, so
it can observe a change to an entry that it has not returned yet. A new call to
`kv.list()` invalidates the previous iterator for that object.

cellobjects captures each write as an LTX segment and replicates it to
`cells/<cell>/ltx/e<epoch>/` in the fleet bucket. In a fleet of two or more
nodes, the owner answers when each of its one or two followers holds the write
on disk, and the bucket upload follows. On a single node, every write waits for the object
store.

cellobjects does not answer a successful `setAlarm()` until a durable wake entry in
the bucket covers the alarm. A hibernated cell fires its alarm on its owner
node. One node holds the waker role, and it wakes only a cell whose owner
stopped.

## Differences from Cloudflare

- cellobjects makes no placement, migration, or jurisdiction promise. A cell runs on
  a node of your fleet, and `newUniqueId({ jurisdiction })` and
  `namespace.jurisdiction()` throw.
- The key of a namespace contains the script name, so a rename of the script
  changes every id that `idFromName()` derives.
- A `migrations` entry accepts `tag` and `new_sqlite_classes` only. A class
  rename, a class delete, and a class transfer stop the deployment.
- A Durable Object event keeps pending I/O active after the handler returns, so
  a timer or a subrequest does not require `ctx.waitUntil()`.
- The imported `waitUntil()` and `ctx.waitUntil()` can add work while previously
  registered background work remains active.
- An RPC stub cannot cross an isolate boundary. See
  [RPC](../cloudflare-compat.md#rpc).
- An outbound WebSocket does not continue after the object moves to another
  node.
- `SqlStorage.Cursor.toArray()` gives a cellobjects-specific error near the V8 heap
  limit.
- `storage.sync()` waits for the object store or the fleet ensemble to hold all
  earlier committed writes. The operation uses the shorter of the 10-second
  `CELLOBJECTS_LTX_DURABILITY_TIMEOUT_SECS` default and the 15-second
  `CELLOBJECTS_OPERATION_DEADLINE_MS` default.
- `storage.sync()` rejects during an open transaction and after an object abort.
  Without an object store, it resolves after the local commit.
- A transaction and `blockConcurrencyWhile()` have a 30-second limit. A timeout
  resets the object and rolls back an open transaction. A transaction that
  awaits work which started outside it, for example a promise that another
  request made and that waits for a `fetch()`, always meets this limit, as on
  Cloudflare, because that work is held back until the transaction is over. The
  error then says so.
- `blockConcurrencyWhile()` without a transaction keeps new events out and lets
  running events go on. Cloudflare holds running events back there as well. A
  transaction or a block that such a running event starts waits until the
  block is over, as it would on Cloudflare, where that event could not run at
  all: only the block's own code starts a transaction or a block inside it,
  and so does a callback that the block's code hands to another object when
  that object calls it back, up to the callback's first `await`. A callback
  made by code beside the block waits for the block, as its maker did. The block then
  ends after that transaction. Its promise waits for it too, where
  Cloudflare resolves the block's promise at once and keeps new events out
  until the transaction is over.
- If the code of an open transaction settles a promise that another request
  waits for, that request continues as part of the transaction, as on
  Cloudflare: if the transaction fails, the save of the other request is rolled
  back with it.
- A failed handler still waits for the durability of any value or write that it
  can expose. A cellobjects-generated failure that exposes no object value returns
  immediately.
- Outside an explicit transaction, a SQL write cursor must finish before a
  response, an outbound effect, or `storage.sync()`. An unfinished `RETURNING`
  cursor holds uncommitted writes, so cellobjects rejects that output with an error.
  A read cursor can remain open.

The [Cloudflare compatibility](../cloudflare-compat.md#services) page
lists the runtime APIs and the unsupported services.
