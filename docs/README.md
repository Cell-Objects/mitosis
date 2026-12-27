# cellobjects

cellobjects is a stateful distributed system. It runs server-side JavaScript on
your machines, and it stores the long-term state in a bucket that you own:
S3-compatible, Google Cloud Storage, or Azure Blob Storage. The JavaScript
API and the configuration follow Cloudflare Workers: Workers, Durable
Objects, KV, Queues, D1, R2, Workflows, Cron Triggers, and static assets.

## Cells and nodes

In Cloudflare terms, a cell is a Durable Object: a small server with a
name and a private SQLite database. You make one cell for each user,
document, chat room, or AI agent. A cell serves HTTP, holds WebSocket
connections, sets alarms, and makes outbound connections. Cells share no
database. Each cell runs on one thread: a second request interleaves only
while the first awaits, and storage operations are synchronous.

You run cellobjects as one process on each machine. That process is a **node**,
and the nodes that share one bucket are a **fleet**. Any node can serve
any cell, so you add capacity by starting another node against the same
bucket.

## Cell lifecycle

A cell has the same states as a Durable Object. A **resident** cell is in
memory: it is **active** while it does work, and **idle** when it waits.
cellobjects removes an idle cell from memory after `CELLOBJECTS_IDLE_EVICT_S` seconds
without work, and earlier under memory pressure or at the residency cap.
Without `CELLOBJECTS_IDLE_EVICT_S`, only pressure or the cap removes an idle
cell, and the instances of [Workflows](services/workflows.md) leave by
themselves. A cell that keeps its hibernatable WebSocket clients on its node is
**hibernated**. A cell that no node holds is **inactive**: it is only an
object in the bucket and costs almost zero. Every cell starts inactive.

The constructor runs again on each activation, because a cell keeps no
memory across these transitions. A hibernated cell wakes like a cold start,
but its WebSocket clients stay connected and it stays on its node.

An activation sends only what the cell writes, and no copy of what is in the bucket
already. The owner puts small packages together and deletes what the cell does not need
any more. See [epoch GC](guarantees.md#epoch-gc).

One 8 GB node holds 1,000 resident cells, so one resident cell costs
approximately $0.05 each month.

## Ownership and durability

Exactly one node serves a cell at a time. A node claims a cell with a
conditional write of a small record to the bucket, so the bucket decides
who wins. There is no leader election and no membership list. The claim
expires unless the node renews it, so a failed machine releases its cells.

cellobjects does not answer a write until the data survives a failure (RPO=0).
`CELLOBJECTS_DURABILITY` selects how cellobjects proves that a write is durable:

- `bucket`: the node answers after the write reaches the bucket. Each write
  costs one object store round trip.
- `fleet` (the default): the node sends each write to one or two other
  nodes, and it answers when they hold it on disk or when the bucket upload
  finishes, whichever comes first.

A single node has no peer, so a one-node fleet in `fleet` mode waits for the
bucket on every write, as `bucket` mode does. Two or more
nodes are faster, because a follower fsync is much faster than an object
store write. Run two or more nodes if write latency
matters. A fleet that loses all but one node falls back to the bucket in the
same way, and it stays correct. Set `bucket` to wait for the bucket on every
write, even when peers are available.

When a node stops, another node takes its cells over, and first collects
the data that the stopped node had not uploaded. See
[what cellobjects guarantees](guarantees.md) for the mechanism and the bucket
requirements.

## Alarms

When an event sets an alarm before its response boundary, cellobjects does not
send a successful response until a durable wake entry covers the alarm. A
later `waitUntil` alarm does not delay the response of another event.

A hibernated cell fires its alarm on the node that owns it. The node keeps a
note of each alarm in a folder of its own in the bucket, and every second it
opens the cells whose notes are due. When a node stops or dies, the next living
node by name takes over its notes within seconds. In case that one did not,
every node looks through all folders once a minute. A node that runs no cells
(`CELLOBJECTS_MAX_RESIDENT_CELLS=0`) takes over none.

A Durable Object runs one copy of its alarm at a time. A handler that runs
past `CELLOBJECTS_OPERATION_DEADLINE_MS`, or past `CELLOBJECTS_ALARM_RUN_S` for
an instance of a workflow, is logged (`alarm_running_long`) and
is not fired again while it runs. Every copy gets an answer: one that outlives
`CELLOBJECTS_HANDLER_BUDGET_S` is aborted again at each deadline, and one
deadline later the node settles it as failed and retries the alarm
(`alarm_answer_lost`). A reset of the object's runtime stops its running copy
(`alarm_abort_on_reset`).

To check this on a running node, read its `alarm_summary` lines. The node logs
one at most every `CELLOBJECTS_ALARM_SUMMARY_S` (default: an hour) while
alarms run, with counts since the process started:

- `single_flight=held`: no copy ever started beside a running copy of the same
  object that nothing had told to stop. `BROKEN`: at least one did, and each
  such start is an `alarm_second_copy` error that names the object.
- `counts={...}` has the totals. `AnswerLost` in it: copies the node had to
  settle itself. `LongestStopMs`: the longest a stopped copy ran on after its
  stop.
- `alarm_copy_beside_stopping` and `alarm_stopped_copy_ended` lines show a copy
  that a reset or a drain stopped. `RUST_LOG=info,cellobjects::alarm_ledger=debug`
  logs the start and end of every copy.

## What do you build with cells

- **Real-time applications.** A multiplayer game, a chat room, or a
  collaborative document is one cell. The room needs no lock and no
  external message bus.
- **Agents.** Each AI agent is one cell with its memory, schedule, and
  inbox in its own SQLite database. An inactive agent costs almost nothing.
- **Sharded web applications.** One cell for each user, tenant, or device
  shards the application from the start, so no shared database exists.

## Contents

- [Cells and nodes](#cells-and-nodes)
- [Cell lifecycle](#cell-lifecycle)
- [Ownership and durability](#ownership-and-durability)
- [Alarms](#alarms)
- [What do you build with cells](#what-do-you-build-with-cells)
- [Install](#install)
- [Configure object storage](#configure-object-storage)
- [Deploy an application](#deploy-an-application)
- [Develop an application locally](#develop-an-application-locally)
- [Operate D1, KV, and R2](#operate-d1-kv-and-r2)
- [Start a node](#start-a-node)
- [Add nodes](#add-nodes)
- [Feed an autoscaler](#feed-an-autoscaler)
- [Shut down and roll out a node](#shut-down-and-roll-out-a-node)
- [Diagnose a fleet](#diagnose-a-fleet)
- [List Durable Objects](#list-durable-objects)
- [Hot-cell overload](#hot-cell-overload)
- [Environment variables](#environment-variables)
- [Services](#services)
- [Cloudflare compatibility](cloudflare-compat.md)
- [What cellobjects guarantees](guarantees.md)
- [Limitations](limitations.md)
- [Security](security.md)
- [Testing](testing.md)
- [WebAssembly](wasm.md)

## Services

Each service page contains a runnable example and the known differences from
the Cloudflare service.

- [Workers](services/workers.md)
- [Durable Objects / Cells](services/durable-objects.md)
- [Durable Object Facets](services/durable-object-facets.md)
- [KV](services/kv.md)
- [Queues](services/queues.md)
- [D1](services/d1.md)
- [R2](services/r2.md)
- [Workflows](services/workflows.md)
- [Cron Triggers](services/cron-triggers.md)
- [Static assets](services/static-assets.md)
- [Service bindings](services/service-bindings.md)
- [Dynamic Workers](services/dynamic-workers.md)

## Install

Mitosis does not publish binaries yet. Build `cellobjects` from source as the
[README](../README.md#install) shows. Replication runs inside the process, so
a node needs no external replicator.

## Configure object storage

The `s3://`, `gs://`, and `az://` scheme names are case-insensitive, and
cellobjects ignores leading and trailing whitespace in `CELLOBJECTS_BUCKET`.

For an S3-compatible bucket, cellobjects uses the standard AWS credential chain,
including an EC2 instance role and Amazon EKS Pod Identity. For Cloudflare
R2, create a bucket and an S3 API token with access to it, and set:

```sh
export AWS_ACCESS_KEY_ID=...
export AWS_SECRET_ACCESS_KEY=...
export AWS_REGION=auto
export S3_ENDPOINT=https://ACCOUNT_ID.r2.cloudflarestorage.com
export CELLOBJECTS_BUCKET=s3://YOUR-BUCKET
```

For Google Cloud Storage, cellobjects uses Application Default Credentials. Run
`gcloud auth application-default login`, or point
`GOOGLE_APPLICATION_CREDENTIALS` at a service-account key. Then set
`CELLOBJECTS_BUCKET=gs://YOUR-BUCKET`. On Compute Engine, the default instance
scope permits only storage reads, so create the instance with the
`cloud-platform` scope.

For Azure Blob Storage, the bucket name is the container:

```sh
export AZURE_STORAGE_ACCOUNT_NAME=YOUR-ACCOUNT
export AZURE_STORAGE_ACCOUNT_KEY=...
export CELLOBJECTS_BUCKET=az://YOUR-CONTAINER
```

You must configure exactly one Azure credential family: an account key, a
managed identity, or a workload identity. A system-assigned managed
identity needs only the account name. A user-assigned managed identity
needs exactly one of `AZURE_CLIENT_ID`, `AZURE_OBJECT_ID`, and
`AZURE_MSI_RESOURCE_ID`. An identity needs the
[`Storage Blob Data Contributor`](https://learn.microsoft.com/azure/role-based-access-control/built-in-roles#storage-blob-data-contributor)
role or equal permissions. A managed identity works on an Azure VM and an
AKS node, but not on App Service or Container Apps; use a workload
identity or an account key there. The AKS workload identity environment
(`AZURE_AUTHORITY_HOST`, `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`,
`AZURE_FEDERATED_TOKEN_FILE`) must use the public authority host,
`https://login.microsoftonline.com`. cellobjects rejects every other recognized
Azure configuration variable, such as another credential source or an
endpoint override. For local development against Azurite, set
`AZURE_STORAGE_USE_EMULATOR=true`. cellobjects does not qualify Azurite for a
fleet.

A `gs://` or `az://` bucket takes no `S3_ENDPOINT` and no `AWS_*`
credentials, and cellobjects ignores the storage region.

The bucket credentials give full control of the fleet, so keep them safe.

A bucket value can add a key prefix, `s3://YOUR-BUCKET/PREFIX`, so two
fleets can share one bucket. Without a prefix, the objects stay at the
bucket root.

The store must provide conditional writes, exact ranged reads, and
read-after-write consistency. Amazon S3, Cloudflare R2, Google Cloud
Storage, Tigris, and Azure Blob Storage qualify; Backblaze B2, Hetzner,
and DigitalOcean Spaces do not. MinIO (community edition) passes the
storage test but is not qualified for production; do not use
RELEASE.2025-09-06T17-38-46Z, which rejects the first deploy
(denoland/celld#162). See [what cellobjects guarantees](guarantees.md).

## Deploy an application

Install `esbuild` on `PATH` if the project contains Worker code. Then run
`cellobjects deploy` in a Wrangler project:

```sh
git clone https://github.com/Cell-Objects/mitosis
cd mitosis/examples/counter
cellobjects deploy . \
  --bucket "$CELLOBJECTS_BUCKET" \
  --endpoint "$S3_ENDPOINT" \
  --region "$AWS_REGION"
```

`cellobjects deploy` accepts module Workers, Durable Object bindings, service
bindings, variables, cron triggers, D1 databases, KV namespaces, Queues,
R2 buckets, Workflows, WebAssembly modules, and static assets. An unknown
Wrangler configuration key stops the deploy. See
[Cloudflare compatibility](cloudflare-compat.md) for the complete boundary.
A node verifies the SHA-256 digest of each module before it builds a
deployment.

A running node does not restart for a new deployment. Each node reads
`deploy/current.json` every `CELLOBJECTS_DEPLOY_POLL_S` seconds (default 30) and
adopts a new deployment in place. `POST /reload` on the internal listener
adopts it now, and also rebuilds an unchanged deployment. A request that
started on the previous deployment finishes on it. A deployment that does
not build leaves the current one serving, and the node reports the error
in its log and in the `/reload` response.

An inactive Durable Object runs the new deployment at its next activation.
A resident one moves at the first moment when no request, alarm handler, or
regular WebSocket is active, and it keeps its storage and its hibernatable
WebSockets. Until then it goes on with the old code, and new requests still
enter it. After `CELLOBJECTS_DEPLOY_MAX_AGE_S` seconds (default 60; 0 forces
at once), cellobjects forces the move: it cancels the running work and closes
regular WebSockets with code 1012, as Cloudflare does. In the last 10 seconds
before that (or the last sixth, if the time is set shorter than a minute) no
new request enters the object, so that none is cancelled that has just
begun. A request that arrives then, or during the move itself, waits for the
new code. An outbound call from a request that already runs in the object
does not wait, so that request can finish on the old code.

So an object that is never quiet, because its requests overlap or a regular
WebSocket stays open, goes on with the old code for 50 to 60 seconds. The time
counts from the first deployment that the object missed. Another deployment
does not begin it again. A node forces 128 objects at a time
(`CELLOBJECTS_RELEASES`). If more are never quiet, the others have to wait for
their turn, with the old code and an open door, and are then cancelled without
those last 10 seconds.

Until every object has moved, a request on the new deployment can call a
Durable Object on the old one, and the other way round. So each version must
accept the calls of the version before it, and if you deploy several times
within a minute, of all versions of that minute. `/state` reports the deployment
of each resident object.

### An application of several scripts

An application can have several scripts, each with its own Wrangler project.
One of them is the **primary** script: visitors reach it.
`deploy/current.json` names all of them, and each command below changes it
with one write, so an application is never half deployed.

A node runs all of them, also one that no other script binds: its queue and
the alarms of its objects work. The scripts call each other through
[service bindings](services/service-bindings.md).

A script that another one uses goes first. For `api`, which visitors reach,
and `mailer` beside it:

```sh
cellobjects deploy mailer --bucket "$CELLOBJECTS_BUCKET"
cellobjects deploy api --primary --bucket "$CELLOBJECTS_BUCKET"
```

`mailer` is the first script in the bucket, so it is the primary one until
the second command. After that, deploy either of them in any order, without
`--primary`:

| command | the application afterwards |
| --- | --- |
| `deploy`, a name it has | That script is new. The primary script stays |
| `deploy`, a new name | One script more. The primary script stays |
| `deploy --primary` | The script is the primary one. The one before stays, as an ordinary script |
| `deploy --rename OLD` | `OLD` has this name now, and keeps its place and all it stored |
| `deploy --replace OLD` | The script takes the place of `OLD`, which leaves |
| `delete NAME` | `NAME` leaves |

A deploy is refused if the scripts cannot be one application: a script binds one
that is not there, two of them export a Durable Object class of one name, two
have a workflow of one name, two consume one queue, or a script that is not the
primary one has cron triggers. It is refused too if a class of the deployed script
cannot name an object (letters, digits, `_` and `$`, at most 190 bytes), or if a D1
database without a `database_id` has the name that is the id of another one. With
`--app` it is refused if a shared node (`--dedicated-apps`) does not run it yet: several
scripts, Workflows, Worker Loaders or cron triggers.

Where the bucket has only applications of a shared node, a deploy without `--app` stops
and names them. `--primary` says that it is to be the fleet's own application beside them.
A script of that one and an application of a shared node cannot have one name, because
their Durable Objects would be the same ones. A deploy never makes two of one name: it
refuses the second one, and says which `deploy/current.json` to delete if the first one is
given up. It never stops one that is there already: it warns, and goes on.

A deploy of one script makes a new version of the whole application. The
objects of the other scripts move to it too, as described above: each at its
first quiet moment, and a visitor waits only while the object starts again,
or in the last seconds before the move is forced.

**A new name.** After a change of `name` in the Wrangler configuration, say which
script it was, once:

```sh
cellobjects deploy chat --rename lobby --bucket "$CELLOBJECTS_BUCKET"
```

`chat` goes on with everything that `lobby` had: its Durable Objects, their alarms
and open WebSockets, its workflows, its schedule and its unfinished R2 uploads.
What `lobby` stored stays under the word `lobby`, so three rules follow:

- No other script can have the name `lobby` from now on. Only `chat` can take it
  back, with `--rename chat`.
- A script that left with `delete` or `--replace` keeps its name in the same way: no
  renamed script can take it.
- A service binding to `lobby` still finds `chat`. See
  [service bindings](services/service-bindings.md#a-script-gets-a-new-name).

Without `--rename`, the deploy is refused if the two have an object class, a
workflow, a queue or cron triggers in common. Otherwise it adds a second script.

Everyone who deploys this application needs a `cellobjects` that knows `--rename`.
An older one refuses to deploy `chat`: "named deployment pointer
deploy/chat/current.json does not identify script". It can still deploy another
script, and then that one is alone in the application. The nodes that run `chat`
refuse this, log `deployment_adoption_failed` with the repair, and go on; a node that
starts then, or that has not seen the rename yet, takes it. The repair is to deploy
the script once under its first name, `lobby`, and then to rename it again. An older
node refuses the application after a rename.
Before you go back to an older version, give each script its first name again.

`deploy --replace OLD` is for another script in the place of `OLD`: it starts empty,
and what `OLD` stored stays in the bucket. While another script binds `OLD`, `OLD`
cannot leave: deploy that one without the binding first. If you meant `--rename`,
put the old one back with `deploy lobby --replace chat`. Its objects are there again,
but it can never be called `chat`, because `chat` counts as a script that left; any
other new name is free.

**A delete.** Nothing the script stored is deleted. Its objects and its
workflows wait in the bucket, and go on when a script of that name is
deployed again. A queue that no script consumes keeps its messages for four
days. The primary script cannot be deleted: another one has to take
its place first. Nor can a script that another one binds.

## Develop an application locally

```sh
cellobjects dev [PROJECT_DIR_OR_CONFIG ...]
```

The command starts a local object store, deploys the application, and runs
one node. It does not need Docker or a cloud bucket. The Worker listener
is `http://127.0.0.1:9876` by default.

An application of several scripts is started with the project of each, for
example `cellobjects dev api mailer`. The first is the one that visitors reach,
and its folder has the local state. A change in any of them builds and restarts
the application.

| flag | effect |
| --- | --- |
| `--port PORT` | The Worker listener port |
| `--host ADDR` | The Worker listener interface. The operator listener stays on loopback. The node believes forwarded headers here ([security](security.md#say-whether-a-proxy-stands-in-front)) |
| `--logs` | Show the node warning and information logs |
| `--clean` | Delete `.cellobjects/dev` before the start |
| `--watch-ignore GLOB` | Ignore one more project-relative glob. Repeatable. Not valid with `--no-watch` |
| `--no-watch` | Disable automatic builds and restarts |

Set `NO_COLOR` to disable color, or `FORCE_COLOR` to enable it when the
output is not a terminal. `NO_COLOR` takes priority.

The command reads `.dev.vars` beside the Wrangler configuration, as
`wrangler dev` does. Without `.dev.vars`, it reads `.env` and then
`.env.local`, which overrides `.env`. Each `NAME=value` entry becomes a
Worker variable and overrides `vars`. A line can start with `export`, and
a quoted value can span lines, for example a PEM key. Comments after a
value and variable references are not supported. In `.env` files, the
command skips, with a warning, an entry that is not a valid binding name
or that collides with another binding; in `.dev.vars` such an entry stops
the build. `cellobjects deploy` does not read these files. Add `.dev.vars`,
`.env`, and `.env.local` to `.gitignore`. `.cellobjects`, where the command keeps
a copy of the values, needs no line there: the command puts a `.gitignore` of its
own into it, so git leaves it out. (Git goes on with a file that was committed
before; `git rm -r --cached .cellobjects` takes it out.)

The command keeps the local state in `.cellobjects/dev`, across restarts and
configuration changes. cellobjects does not migrate stored state, so a stored
value from an earlier configuration can make the application fail with an
error that looks unrelated. Use `--clean` to start from an empty state.
`--clean` deletes nothing else under `.cellobjects`.

The state is always in the project itself: the command does not start while
`.cellobjects` is a symbolic link or has one in it, because a project that you
got from somebody else could otherwise write to your files through it. The state
directory is open to your user alone, as the values of `.dev.vars` are in it.

The command watches the project directory and rebuilds on a source,
configuration, or dotenv change. The current application serves during the
build, and a failed build does not replace it. The watcher ignores
`.cellobjects`, `.git`, `.wrangler`, `node_modules`, and `target` at each depth.
It follows a symbolic link that stands in the project, as the bundler does, and
watches no other file outside the project.

The local object store is not available to a fleet node or an operator
subcommand; they need a supported cloud bucket. The node's operator listener asks
for a token that is new in each run, because a website in your browser can send
requests to your computer too. To use the listener yourself, set
`CELLOBJECTS_OPERATOR_TOKEN` before you start the command.

## Operate D1, KV, and R2

These commands use the fleet bucket. `cellobjects d1` and `cellobjects kv` reach the
database cell through a node.

```sh
cellobjects d1 migrations apply ledger --bucket "$CELLOBJECTS_BUCKET"
cellobjects kv bulk put sessions wrangler-export.json --bucket "$CELLOBJECTS_BUCKET"
```

The `migrations_dir` value must be a relative path inside the project,
without a `..` component. The KV bulk commands use the Wrangler file
format. `cellobjects kv bulk get` streams; a named output file changes only
after the export completes, and a failed stdout export leaves an
incomplete JSON array.

`cellobjects r2` reads and writes the objects of an `r2_buckets` binding under
the reserved `r2/<bucket_name>/` prefix. It needs no running node, so a
release pipeline can publish an artifact before it deploys.

```sh
cellobjects r2 put assets app.zip --path dist/app.zip \
  --content-type application/zip \
  --metadata '{"release":"1.2.3"}' \
  --bucket "$CELLOBJECTS_BUCKET"
```

The first argument is the `bucket_name`, not the binding name. `--metadata`
becomes `customMetadata`, and the content flags become `httpMetadata`. An
object that another tool writes into the prefix is also readable, without
`cacheExpiry` or checksums. `cellobjects r2 get` streams the body to stdout, and
`cellobjects r2 head` prints the stored record; with `--json`, the
`http` and `custom` fields hold `httpMetadata` and `customMetadata`.

`cellobjects kv list` and `cellobjects r2 list` print at most 1000 keys and print the
`--after KEY` that continues the listing on stderr. Pass `--all` for every
key and `--json` for one JSON object per key.

Every cellobjects command writes data to stdout and messages to stderr. A closed
stdout pipe is a successful stop.

A key, a name or a value may hold characters that a terminal obeys, such as a line
break, a tab or a colour code. The commands print those as escapes (`\n`, `\x1b`), on
a terminal and in a pipe alike, so one key is one line. The same goes for the marks
that set the direction of a text, U+200E and U+200F among them, which names in
Hebrew and Arabic may have. A script that needs the exact bytes takes `--json`;
`kv get`, `r2 get` and `kv bulk get` print them as they are. The `--after KEY` of a
listing is quoted for bash and zsh where it has to be, so it can be pasted.

## Start a node

For local development, the default listener is sufficient:

```sh
cellobjects \
  --bucket "$CELLOBJECTS_BUCKET" \
  --endpoint "$S3_ENDPOINT" \
  --region "$AWS_REGION"
```

For a fleet node, bind the public and internal listeners separately:

```sh
cellobjects \
  --bucket "$CELLOBJECTS_BUCKET" \
  --endpoint "$S3_ENDPOINT" \
  --region "$AWS_REGION" \
  --listen 0.0.0.0:8080 \
  --internal-listen 10.0.0.12:8081 \
  --advertise node-a.internal:8081
```

`--advertise` requires an explicit `--internal-listen`, and so does a
non-loopback `--listen`. You must route the advertised address to the
internal listener, not to the public listener; cellobjects cannot verify this.

A node measures its lease on two clocks of the kernel, `CLOCK_BOOTTIME` and
`CLOCK_MONOTONIC_RAW`, and does not start on Linux without them. If a container
refuses them, allow `clock_gettime` in its seccomp profile. gVisor answers the
second one with the clock that the time service corrects, and the node cannot
tell: do not run a fleet of more than one node inside it.

The nodes also vote on the time of day, for the alarms. When their clocks are
more than 100 ms apart at the start, the log says `fleet_clock_rough`. A node
that gets no vote for more than a minute counts on by itself, and its log says
`fleet_clock_alone`.

## Add nodes

Start each node with the same bucket settings and its own reachable
`--advertise` address. The nodes find each other through leases in the
bucket; there is no join command.

**A node may come back at another address:** a node holds writes of other
nodes that the bucket does not have yet, and after a crash they look for it
through its lease. Before its own start recovers anything, a node writes its new
address into its old lease, and the others find it there. Nodes of a version
before this one do not; in a fleet that still runs one, advertise a fixed host
address or a DNS name that follows the node.

**A node's data directory is its disk's identity:** the node draws an id for it
once (the file `place-id`, beside `node-id`). A machine replaced under the old
`CELLOBJECTS_NODE` with an empty directory is another disk, and the others never
take its "I hold nothing" for the old disk's answer. Never put a node's volume
back from a snapshot or a backup: start on an empty one. Never resume a node's
VM from a memory snapshot either: start it afresh. A copy or a restore that
the node notices starts as a new disk, sets the old fragments aside in
`peerlog-of-<old id>`, and logs an Error that says how to go back.

Peer traffic has no TLS. A call between nodes (cell fetch, RPC, WebSocket) is
signed for the node it goes to, but not for which cell it names or what it
carries, and its answer is not signed. The internal listener has an
unauthenticated operator API unless `CELLOBJECTS_OPERATOR_TOKEN` is set. Put the
advertised addresses on a trusted private network or an encrypted overlay
such as WireGuard or Tailscale, and never expose the internal listener to
the internet. See [security](security.md).

A proxy or load balancer in front of a node must let go of a resting
connection before the node closes it, or now and then a request meets the
node's goodbye and the visitor gets a 502. The node keeps one for 65 seconds,
longer than nginx and AWS's load balancers do (60). For a proxy that keeps them
longer, set `CELLOBJECTS_LINE_VISITOR_IDLE_S` above its number.

The node that receives a request activates a new cell, so a load balancer
must include a new node in its rotation. A node at its residency cap or
under memory pressure hands the activation to the least-loaded peer. A
pressure eviction releases the ownership record
(`CELLOBJECTS_PRESSURE_OWNERSHIP=release`, the default), so the cell can move.
An idle eviction keeps the record, so the cell wakes on its own node. An
idle eviction must stop the runtime within `CELLOBJECTS_OPERATION_DEADLINE_MS`,
or the cell stays resident until the next idle period.

A new node also receives idle cells. Every node reads a shared fleet
sample, `fleet/capacity-v1.json`, every `CELLOBJECTS_REBALANCE_INTERVAL_MS`
(default 5000; `0` disables balancing). Each node gets a share of the
owned cells in proportion to `CELLOBJECTS_PLACEMENT_WEIGHT` (default: the CPU
count). The most loaded node hands at most 32 idle cells at a time to the
node furthest below its target, and a receiver fills to 2% below its
target. Only a hibernated cell moves; its hibernatable WebSockets close
with code 1012 so that the clients reconnect. A fleet without
`CELLOBJECTS_IDLE_EVICT_S` therefore balances only the cells that hibernate on
their own. A draining node and a node with a cold-activation backlog
(`restoring`) receive no cells. Nothing moves while a node reports a lease
without a weight.
`POST /rebalance/pause` on any node pauses balancing for the fleet, and
`POST /rebalance/resume` on the same node resumes it.

## Feed an autoscaler

cellobjects does not scale itself. An external system starts and stops the
nodes, and cellobjects hands the cells off.

Each node writes its lease to `nodes/<node>.json` in the bucket. The lease
lives `CELLOBJECTS_TTL_MS` (default 10000) and renews at one third of that. Its
load block, dated by `sampled_ms`, contains `owned_cells`,
`placement_weight`, `resident_cells`, `host_websockets`, `rss_bytes`,
`in_use_bytes`, `cpu_percent_x100`, `open_fds`, `pressured`,
`memory_headroom`, `shed_cells`, and `restoring`. `owned_cells` includes
dormant cells; a restarted node omits it until it has read its ownership
records. `resident_cells` counts only cells in memory. The memory and CPU
values are sampled every second.

`GET /state` on the internal listener reports the live counters. Its
`node_load` object is the lease load block.

| field | meaning |
| --- | --- |
| `capacity_waiting` | Activations queued behind the residency cap. Positive means add a node |
| `activation_waiting`, `restoring` | Cold activations that wait for or hold a permit |
| `owned_cells`, `occupied`, `shedding` | Ownership, residency, and pressure shedding |
| `handed_off`, `rebalanced`, `rebalance_failed` | Cells given to peers, the part balancing moved, and the balancing moves no peer took |
| `remote_route_refreshes` | Cached routes that expired and started a new lookup. Normal lease renewal increases it |
| `allocator` | Rust allocator bytes: `allocated_bytes`, `resident_bytes`, `mapped_bytes`, `retained_bytes`. V8 heaps are not included |
| `libc_malloc` | Linux only: `in_use_bytes` and `free_bytes` of the C allocator that SQLite and V8 use |
| `deployment.isolates`, `deployment.draining` | Per Worker script (`cells`, `stateless`, `services`; under `cells`, `.runtime` is the pool of D1, KV and queues, which no script shares): `live`, `live_empty`, `retiring`, `freed`, `heap_bytes`, `external_bytes` |

A `live_empty` count that persists for more than 30 seconds means that
isolate maintenance does not run. A persistent `retiring` count means that
a turn or a request still holds the heap.

A positive `capacity_waiting` or a `pressured` lease is the signal to add
a node. Scale down only when every remaining node reports
`memory_headroom` and a small `restoring` backlog. A drain into a full
fleet leaves the cells dormant on the survivors, and each later activation
must shed a resident cell.

`/.well-known/cellobjects/health` on the public listener is a boolean. It
reports 503 during a drain and before a joining node settles. In an engine pool
it also answers for the application that the request's host names. One that
sleeps is well when the node can start it: the check starts nothing and reads
nothing from the bucket. So an application that was never deployed is called
well, and its visitors get 503. One whose last deployment failed is ill until
another one is published.

## Shut down and roll out a node

cellobjects shuts down gracefully on SIGTERM or SIGINT. The health path reports
503, new public requests receive 503 with the connection closed, and
accepted requests finish. The node hands its cells off in batches: it
cancels running alarms (the successor retries them), proves the data
durable, publishes a final snapshot, and releases each ownership record to
a peer. The peer keeps the cell dormant until a request arrives. A
database larger than the durability deadline can upload (80 MiB at the
default 10 seconds) hands off without the snapshot. Busy cells move first.
`POST /shutdown` on the internal listener starts the same handoff.

| variable | default | effect |
| --- | --- | --- |
| `CELLOBJECTS_SHUTDOWN_TOTAL_MS` | 40000 | The complete stop bound. The drain-token wait is 3/4 of it (30000) and the handoff no-progress interval is 5/8 (25000) |
| `CELLOBJECTS_RELEASES` | 128 | Concurrent complete handoffs |
| `CELLOBJECTS_ACTIVATIONS` | see [table](#environment-variables) | Demand-driven restores and startup work |
| `CELLOBJECTS_READY_FLEET_GATE_MS` | 120000 | The first-readiness gate deadline; `0` disables the gate |

You must set the orchestrator stop grace (systemd `TimeoutStopSec`,
Kubernetes `terminationGracePeriodSeconds`) above
`CELLOBJECTS_SHUTDOWN_TOTAL_MS`, or SIGKILL can interrupt the handoff. cellobjects
rejects the removed `CELLOBJECTS_SHUTDOWN_DRAIN_MS` and
`CELLOBJECTS_DRAIN_TOKEN_WAIT_MS` at startup.

Under systemd, also set `OOMPolicy=continue`: without it systemd stops the
whole node when memory runs out and Linux kills one engine
([The supervisor](guarantees.md#the-supervisor)). If several nodes share a
server, give each unit a `MemoryMax=` of its own ([Memory](limitations.md#memory)).

Concurrent stops do not flood the survivors: a draining node claims a
fleet drain token, so nodes hand off one at a time. A node that cannot
claim the token within its wait proceeds without it.

A new process does not report healthy until the fleet settles: no node
drains, every node is below its memory low watermark, the restore backlogs
are small, and ownership is balanced. At `CELLOBJECTS_READY_FLEET_GATE_MS`,
cellobjects logs `ready_gate_expired` once, but readiness stays closed, so set
an orchestrator rollout deadline. After the first healthy response, fleet
state does not remove readiness.

A cut handoff can leave the log of the stopped process for its
replacement to recover. Another process can replace a recovery that does
not respond for 30 seconds.

A remote call to a cell that is changing owner waits for the new owner,
for at most `CELLOBJECTS_OPERATION_DEADLINE_MS` (default 15000). cellobjects retries
only an attempt that provably did not start. An application must keep one
stable operation ID when it retries an ambiguous fetch, RPC, D1, or
service operation. A WebSocket client must reconnect.

To roll out a new version, use the rolling update of your orchestrator:
stop each node with SIGTERM, wait for its replacement to report healthy,
and then move to the next node. cellobjects paces the handoffs and readiness
itself. Update the nodes first, and then the `cellobjects` program on the
computers that you work from: `cellobjects d1`, `kv` and `queue` take a result
only from a node that signed it, which nodes from before 26 December 2026 do
not do. The command then says so, and may have run all the same.

A node is two programs of one build: the node and `cellobjects-engine`, which
runs the applications. Put both in place by a rename (write the new file
beside the old one and `mv` it over it, as package managers do), not by
writing over the old file, and then restart the node. Until then the node
keeps the engine that it was started with, also when an engine dies and a new
one starts, so a security fix in the engine does not run before the restart.
The log names the engine that runs (`sha256` in the line `engine_ready`) and
says, once, that its file was replaced (`engine_program_replaced`). Keep the
engine on a local disk: on a network mount such as NFS, a file that another
machine replaces or removes is gone for the node too, and no engine can start
until the node is restarted.

`POST /shutdown?handoff=preserve` prepares a same-node restart that keeps
the ownership records. It cancels cold activations and uploads each
stopped database first. If an upload fails, the next process uses normal
recovery. The internal operator API is alpha and can change in any
release, so keep operator tooling and cellobjects releases together.

## Diagnose a fleet

`cellobjects diagnose` reads the node leases and probes each live peer. It does
not take a lease or change ownership. Use `--peer NODE_ID`, repeatable, to
probe only some nodes.

```sh
cellobjects diagnose \
  --bucket "$CELLOBJECTS_BUCKET" \
  --endpoint "$S3_ENDPOINT" \
  --region "$AWS_REGION"
```

The report shows expired leases, bad advertised addresses, unreachable
peers, authentication failures, and protocol mismatches. Each node line
shows `restoring`, the cold activations in progress. During a rolling
update, wait for `restoring=0` on every node before you restart the next.

### Find the reason of a failed request

A visitor whose request failed reads `Worker failed (request_id 5f0c…)` and no
reason. Take the 32 digits and look for them in the logs of the nodes:

```sh
journalctl -u cellobjects -o cat | grep 5f0c2f6a8b1e4d7793a0c5e2d4b81f60
```

The line has the error's words behind `error=`, on one line whatever is in them:
a line break is written `\n`. It is a warning, so it is missing with `RUST_LOG=error`,
and also when the log's reader is so slow that the node drops lines. The same
`request_id` is in the trace, if it is on. `cellobjects dev` shows the words in the
browser.

What a Worker writes with `console.log` may have several lines, such as a stack
trace or printed JSON. All but the first begin with a tab, so a line that begins at
the left edge is the node's own. This joins them again, one record a line:

```sh
journalctl -u cellobjects -o cat | sed -z 's/\n\t/\\n/g' | grep -E 'cell_console: ((app|engine)="[^"]*" )*ERROR'
```

In a node with several applications or scripts the text is already on one line. The
script stands at its end. The application stands before the text.

In a node with several applications every line says whose it is, as soon as the node
knows its applications: `app="alpha"`, or `engine="shard.one"` for an engine that
several of them share, or `app=""` for what is nobody's, such as the node's lease.
It is the first name in the line, and what an application or a foreign server wrote
comes after it. So this finds the lines of one application, and `app=""` those of
nobody:

```sh
journalctl -u cellobjects -o cat | grep '^[^"]* app="alpha"'
```

What an engine says of an object that it may not have is a line of that engine, and
the object stands behind `claimed=`.

## List Durable Objects

```sh
cellobjects cell list \
  --bucket "$CELLOBJECTS_BUCKET" \
  --endpoint "$S3_ENDPOINT" \
  --region "$AWS_REGION"
```

Each line is a `Class:ID` scope. Give a class name to list only that
class, and pass `--json` for one JSON object per line. An instance appears
after its first event; an ID that is only derived does not appear. D1
databases, KV namespaces, and Workflows are cells in reserved classes whose
names start with `__`. The `--json` output marks them `"reserved": true`:

```sh
cellobjects cell list --all --json --bucket "$CELLOBJECTS_BUCKET" |
  jq -r 'select(.reserved | not) | .scope'
```

The command stops at 1000 instances and prints the continuation on stderr:

```
1000 cells shown; more exist. Continue with --after Room:d99d9174b25e46310694dd931b47fbde70a7460bb7b210b546060651ea2ff6e0
```

Pass that `--after SCOPE` for the next page, `--limit N` for a different
page size, or `--all` for everything (one request per 1000, with progress
on stderr). The listing is not a snapshot, but a sequence of `--after`
commands lists each existing instance once.

`cellobjects cell gc --dry-run` takes the same options and prints, for each cell, the
epochs that hold packages the cell does not need any more, and their bytes. It writes
nothing, and it exits with an error at the end if it could not read a cell. It names a
cell that lacks a package.

```sh
cellobjects cell gc --dry-run --bucket "$CELLOBJECTS_BUCKET"
```

The owner deletes these itself while the cell is active, after it has put packages
together and, if the cell is read page by page, after its local file is complete.
`CELLOBJECTS_LTX_COMPACTION=0` turns both off.

### Look into one object

```sh
cellobjects cell classes --bucket "$CELLOBJECTS_BUCKET"
cellobjects cell show Room "Room 12" --bucket "$CELLOBJECTS_BUCKET"
cellobjects cell show Room "Room 12" --table messages --bucket "$CELLOBJECTS_BUCKET"
```

The first command names the classes of the live version. The second one shows the tables
of an object, its key-value entries and its next alarm; the third one shows 50 rows of a
table, the newest first (key-value entries: by key), and prints on stderr how to go on. An object is named by the name
that the app gave it (`idFromName`, `getByName`) or by its id. Put `--` before a class and
a name that begins with a dash.

`cell show` reads the object's saves in the bucket. It does not open the object, does not
wake it up, and works when its node is off. It cannot change anything. In a fleet of
several nodes the newest saves of an open object reach its place in the bucket later: the
command then says that they may be missing, and `--json` has `"complete": false`.

D1 databases, KV namespaces, queues and workflows are refused: they have commands of
their own.

### An object that cannot start

When a deployment no longer has an object's class, the object cannot start. Every
request for it fails, and its alarm tries again by itself: first a waker tick
later (`CELLOBJECTS_WAKER_TICK_MS`, a minute), then after a pause that doubles at
each failure, up to `CELLOBJECTS_ALARM_LOOK_MAX_MS` (an hour). A new deployment
starts the pause again. The node logs `runtime start failed` with the cell's name
each time.

**What it leaves behind.** Its data stays where it was, in the last epoch that
ran. Each try raises the epoch in the ownership record, `cells/<cell>/own.json`,
and stores nothing else. Nodes built before 2026-12-15 also stored a whole copy
of the object's database at each try, under `cells/<cell>/ltx/e<epoch>/`.

**How to get it back.** Deploy a version that has the class again. The object
starts with the data it had.

**How to clear the old copies.** `cellobjects cell gc --dry-run` lists them. Deploy the
class again and let the object write: its owner then removes them by itself. An object
that never runs again keeps its copies. Do not delete single epochs by hand: a newer
epoch names packages of older ones (see
[epoch-chain restore](guarantees.md#epoch-chain-restore)), and the object would not
open without them.

## Hot-cell overload

cellobjects admits at most 64 unanswered requests at once for one Durable Object
(`CELLOBJECTS_MAX_CELL_REQUESTS`). A Queue broker admits 256 concurrent producer
calls, commits at most 64 in one transaction, and overlaps up to four
transactions.

Over the limit, cellobjects does not start the event. The Worker's call gets a
`503` with `Retry-After: 1` and `X-CellObjects-Overload: cell`. If the Worker
passes that on, or does not catch the error, the visitor gets the same as a
`429`: one object is full, and not the node, which a proxy would leave alone for
a while after a `503`. The Queue response
body is `{"error":"cell admission refused"}`, and a caught Queue producer
error contains `cell overload: admission refused`. A load generator must
count these responses as rejected work. cellobjects logs `cell_overload_refused`
with the cell scope, node, region, in-flight count, and limit.

## Environment variables

For the full list, including advanced tuning switches, run `cellobjects -h`. An
unset variable selects its default. A Boolean variable accepts only `0` or
`1`. cellobjects exits at startup on an invalid value.

| variable | purpose |
| --- | --- |
| `CELLOBJECTS_BUCKET` | The fleet bucket, and an optional key prefix. The same as `--bucket` |
| `S3_ENDPOINT` | The S3-compatible endpoint. The same as `--endpoint` |
| `AWS_REGION`, `AWS_DEFAULT_REGION` | The storage region |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN` | Explicit AWS credentials. The standard AWS credential chain is also available |
| `GOOGLE_APPLICATION_CREDENTIALS`, `GOOGLE_SERVICE_ACCOUNT_KEY` | Google credentials for a `gs://` bucket. Application Default Credentials are also available |
| `AZURE_STORAGE_ACCOUNT_NAME` | The storage account for an `az://` bucket |
| `AZURE_STORAGE_ACCOUNT_KEY` | The storage account key. Do not combine it with an identity selector |
| `AZURE_AUTHORITY_HOST`, `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `AZURE_FEDERATED_TOKEN_FILE` | The AKS workload identity environment. The authority must be the public Azure host |
| `AZURE_STORAGE_USE_EMULATOR` | Set to `true` to develop against Azurite |
| `CELLOBJECTS_ADDR` | The public Worker listener. The same as `--listen` |
| `CELLOBJECTS_INTERNAL_ADDR` | The peer and operator listener. The same as `--internal-listen` |
| `CELLOBJECTS_ADVERTISE` | The internal address that peers can reach. The same as `--advertise` |
| `CELLOBJECTS_UNSAFE_PUBLIC_ADVERTISE` | Set to `1` to permit a literal public IP in `CELLOBJECTS_ADVERTISE`. It does not resolve a DNS name or restrict the internal listener |
| `CELLOBJECTS_OPERATOR_TOKEN` | A bearer token every internal-listener route requires, the same on every node and every operator command (unset: the listener is open; empty: the node refuses to start). See [security](security.md#require-an-operator-token) |
| `CELLOBJECTS_EGRESS` | Where an application may connect to. `public` (default): public addresses only, and of the machine's own only its websites. `open`: everything that the server can reach but the node's own internal listener, and `fetch()` uses `HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY` and `NO_PROXY`. `cellobjects dev` is `open` unless you set this, in the environment or in the settings file. See [security](security.md#where-an-application-may-connect-to) |
| `CELLOBJECTS_EGRESS_ALLOW` | Exceptions to `public`, separated by commas, each host as the application writes it: `localhost:5432` for a database on the same machine, `10.0.0.5:5432` for one on the private network, `10.0.0.0/8` for a whole network, `mail.example.com:25` for `connect()` to a mail server |
| `CELLOBJECTS_NODE` | An explicit node-session ID: 1 to 128 ASCII letters, numbers, dots, dashes, or underscores, but not `.` or `..` |
| `CELLOBJECTS_WATCH` | The local work directory for SQLite and replication |
| `CELLOBJECTS_ESBUILD` | The path of the esbuild executable |
| `CELLOBJECTS_ACTIVATIONS` | Concurrent cold-cell activations (default: 8 per CPU, at least 16, at most 128) |
| `CELLOBJECTS_DEPLOY_POLL_S` | The deployment pointer poll interval in seconds (default: 30) |
| `CELLOBJECTS_DEPLOY_MAX_AGE_S` | Seconds before cellobjects forces a resident Durable Object onto a new deployment (default: 60; 0 forces at once). A busy object lets no new request in for the last 10 of them, or the last sixth if that is shorter |
| `CELLOBJECTS_OPERATION_DEADLINE_MS` | The deadline for a non-restore operation (default: 15000) |
| `CELLOBJECTS_ALARM_SUMMARY_S` | How often, at most, a node logs its `alarm_summary` line while alarms run (default: 3600) |
| `CELLOBJECTS_MAX_CELL_REQUESTS` | Requests that one Durable Object has not answered yet, at once (default: 64) |
| `CELLOBJECTS_MAX_REQUEST_BODY_BYTES` | The body limit for a public Worker request or a direct Durable Object request (default: 1 GiB) |
| `CELLOBJECTS_MAX_RESIDENT_CELLS` | The hard limit for resident cells, enforced at admission |
| `CELLOBJECTS_IDLE_EVICT_S` | Seconds after which an idle cell leaves memory and hibernates (unset: only pressure or the residency cap removes an idle cell) |
| `CELLOBJECTS_PLACEMENT_WEIGHT` | The ownership share of this node, relative to the other nodes (default: the CPU count) |
| `CELLOBJECTS_REBALANCE_INTERVAL_MS` | The fleet sample interval and maximum age (default: 5000; 0 disables balancing) |
| `CELLOBJECTS_MAX_RSS_MB` | The memory threshold for pressure shedding, on the greater of the allocator-adjusted RSS and the active cgroup working set (default: 80% of the available memory; 0 disables the threshold and the absolute cap) |
| `CELLOBJECTS_DURABILITY` | `fleet` (default): the node sends each write to one or two other nodes and answers when they hold it on disk or the bucket upload finishes. A single node has no peer, so every write waits for the bucket. `bucket`: always wait for the bucket |
| `CELLOBJECTS_LOG_PIPELINE` | Fleet log rounds in flight (default: 4) |
| `CELLOBJECTS_LOG_HEDGE_MS` | The wait before a second copy of a slow log append. The default is adaptive: 4 times the slowest recent append, at least 250 ms. `0` disables the copy |
| `CELLOBJECTS_LTX_TRUNCATE_PAGES` | The WAL size, in pages, at which cellobjects truncates the WAL at the next checkpoint (default: 128, 512 KiB). A database larger than 4 MiB waits until the WAL is larger than the database. `0` disables it |
| `CELLOBJECTS_LTX_COMPACTION` | `1` (default) creates additive L1 objects, so a takeover reads tens of objects instead of thousands. `0` turns it off |
| `CELLOBJECTS_LTX_COMPACTION_MIN_TXIDS` | The TXID distance that queues an L1 compaction (default: 256) |
| `CELLOBJECTS_LTX_COMPACTIONS` | Concurrent L1 compactions per node (default: 2) |
| `CELLOBJECTS_LTX_PAGED` | `1` (default): a takeover of a chain of at least `CELLOBJECTS_LTX_PAGED_MIN_MB` reads pages from the bucket on first use instead of a full download. Until the background fill completes, a page fault blocks the cell's isolate, so a large query can take minutes. Set `0` to download every chain |
| `CELLOBJECTS_LTX_PAGED_MIN_MB` | The chain size, in MiB, from which a restore pages (default: 256; `0` pages every chain) |
| `CELLOBJECTS_LTX_HYDRATE_MBPS` | The background fill rate of a paged cell, in MiB per second, one cell at a time per node (default: 16; `0` keeps the cell sparse) |
| `CELLOBJECTS_LTX_DURABILITY_TIMEOUT_SECS` | The budget for one durability proof, and for the final snapshot of a handoff (default: 10). A queued write waits at most six budgets. A slow store can need more |
| `CELLOBJECTS_TOKIO_THREADS` | The engine's worker threads (default: the CPU count, plus the most isolates one Worker may have but not over 64, so that requests that never end leave some). |
| `RUST_LOG` | The runtime log filter |

An L1 compaction merges at most 256 source objects within a 64 MiB buffer.
A larger source object spills to temporary files in the cell's local LTX
directory, so the node needs free disk for the source and the output.

These settings are removed. Remove them from the environment, including an
empty value or the former default:

| removed setting | current behavior |
| --- | --- |
| `CELLOBJECTS_OUTPUT_GATE` | cellobjects always waits for the durability proof before it acknowledges a write |
| `CELLOBJECTS_SHUTDOWN_DRAIN_MS`, `CELLOBJECTS_DRAIN_TOKEN_WAIT_MS` | Rejected at startup. Use `CELLOBJECTS_SHUTDOWN_TOTAL_MS` |
| `CELLOBJECTS_OTEL_SINK` | Remove it. This version sends no telemetry, and a node with `CELLOBJECTS_OTEL` set to anything but `0` does not start |
| `CELLOBJECTS_AI_BINDING`, `CELLOBJECTS_AI_URL` | The AI adapter is removed. Call the provider from application code and remove the AI binding |
| `CELLOBJECTS_CLOUD_RESTART_ON_DEPLOY` | Remove it. A node takes up a new deployment without a restart |
| `CELLOBJECTS_STORAGE_PROBE` | A node always checks the storage contract. A violation prevents startup; an ambiguous transport error produces a warning |
| `CELLOBJECTS_EVICTIONS` | A node runs at most four concurrent evictions |
| `CELLOBJECTS_LOG_CAPTURE_WORKERS` | A node uses at most eight log capture workers |
| `CELLOBJECTS_REBALANCE_BATCH_CELLS` | A balancing batch moves at most 32 idle cells |
| `CELLOBJECTS_PRESENCE_SHADOW` | Remove it. `cellobjects diagnose --read-only` shows the leases |
| `CELLOBJECTS_LOG_BUNDLE` | Fleet durability always bundles uploads |
| `CELLOBJECTS_QUEUE_PRODUCER_GROUP_MS` | A Queue owner groups producer calls with a 4 ms timer |
| `CELLOBJECTS_LOG_GROUP_COMMIT_MS` | A node waits 1 ms before a fleet log capture when Queue writes are pending |
| `CELLOBJECTS_PACED_HANDOFF` | A node always attempts the handoff within `CELLOBJECTS_SHUTDOWN_TOTAL_MS` |
