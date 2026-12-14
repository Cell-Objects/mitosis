# Mitosis

Mitosis is a community-maintained continuation of
[celld](https://github.com/denoland/celld), the self-hosted, distributed
Durable Objects runtime that Deno Land Inc. released under the Apache
License 2.0. Deno removed the celld source on 2026-12-10. Mitosis is
maintained by [CellObjects](https://github.com/Cell-Objects) and is not
affiliated with Deno Land Inc. or Cloudflare, Inc. Durable Objects is a
trademark of Cloudflare, Inc.

Mitosis is human reviewed and runs in production. A person reads and tests
every change before it lands. Its code, celld v0.6.3 with our patches, has
served the Matrix homeservers of refill.chat and cellobjects.com on a
two-node fleet since November 2026. See
[Proven in production](#proven-in-production).

The program is called `cellobjects`, and its settings are `CELLOBJECTS_*`.

- The tag `upstream-v0.6.3` is celld v0.6.3 exactly as Deno released it,
  with every earlier release in the history before it.
- `main` is the same code with celld renamed to cellobjects: the code of
  celld's 14 releases, unchanged apart from the name. The patches we run in
  production come next, one reviewed commit each.

## Moving from celld

- Settings are `CELLOBJECTS_*`, but celld's `CELLD_*` names keep working:
  cellobjects reads each `CELLD_<NAME>` as `CELLOBJECTS_<NAME>` and says so
  once at start. The same setting under both names with two different
  values stops it at start.
- Stop every celld node, then start cellobjects on the same bucket. The
  bucket format has not changed, so cellobjects reads what celld wrote.
  Do not mix celld and cellobjects nodes in one fleet: nodes connect to each
  other under the new names.
- Point health checks at `/.well-known/cellobjects/health` instead of
  `/.well-known/celld/health`. A request to the old path now reaches your
  Worker like any other request, so a check left on it can pass while the
  node is not ready. The overload header is now
  `x-cellobjects-overload`.
- cellobjects reads its configuration from `~/.config/cellobjects`, not
  `~/.config/celld`. `cellobjects dev` keeps its local state in
  `PROJECT/.cellobjects` and starts empty; celld's state stays in
  `PROJECT/.celld`.
- cellobjects does not recognise the containers, Docker networks and network
  bridges that celld created, which carry `celld` names and labels. Remove
  them after the switch.
- Traces and logs report the service name `cellobjects`.
- `cellobjects connect` has no default control plane, where celld's pointed
  at a service of Deno's. Give one with `--control-url` or
  `CELLOBJECTS_CONTROL_URL`.

## What it is

Self-hosted, distributed **Durable Objects**.

cellobjects is an open-source daemon that runs a Cloudflare Workers application
on your own machines: Workers, Durable Objects, KV, Queues, D1, R2,
Workflows, Cron Triggers, and static assets, deployed from the
`wrangler.json` that you already have. Each object is a cell: a named
server with its own SQLite database. cellobjects stores the long-term state in
your S3-compatible, Google Cloud Storage, or Azure Blob Storage bucket.
It needs no serving control plane or consensus service.
An inactive cell costs almost nothing. Read the
[documentation](docs/README.md).

## How it works

A node is one `cellobjects` process, and you run one on each machine. Every
node embeds V8 and executes Wrangler bundles. The nodes that share one
bucket are a fleet, and that bucket holds the deployments, the cell
state, and small ownership records. A conditional bucket write gives a node the
ownership of a cell, so exactly one node owns a cell at a time. The fleet
needs no membership protocol, failure detector, or consensus service. Signed
peer HTTP provides routing and replicated-log transport.

cellobjects captures each committed SQLite write in the LTX replication format.
A single node proves the write durable by uploading that data to the bucket. A fleet of two or more nodes proves it
sooner: the owner sends the data to one or two other nodes, and the write
is durable as soon as they hold it on their disks. cellobjects uploads the data
to the bucket afterwards. A single node has no other node to send to, so
each write waits for the bucket, and those writes are much slower.
Before a takeover restores a cell, cellobjects recovers an open log from the
prior owner, so the bucket holds the long-term state and nodes stay
replaceable. See [what cellobjects guarantees](docs/guarantees.md) for the
complete protocol.

## Proven in production

celld's developers checked its design before release, and we have run its
code in production since.

- **Model-checked.** The coordination protocol is specified in TLA+. Model
  checking found four bugs and a split-brain that lost an acknowledged
  write, and all of them were fixed. See [testing](docs/testing.md).
- **Tested against Cloudflare's runtime.** The same Workers and Durable
  Objects programs ran on workerd and on celld, and the outputs had to
  match. Deterministic simulation and fault injection on live fleets
  covered the rest. celld's own test suite was never published, so Mitosis
  is building a [shared one](https://cellobjects.com/test-suite/).
- **14 releases.** celld shipped v0.0.1 to v0.6.3 between August and
  October 2026, and Mitosis keeps every one of them in its history.
- **In production since November 2026.** celld v0.6.3 with our patches runs
  a two-node fleet behind the Matrix homeservers of refill.chat and
  cellobjects.com, including the
  [community chat](https://cellobjects.com/community/) on cellobjects.com.
- **Fixed where production found problems.** A media download that a client
  read slowly was cut off after 30 to 47 seconds; it now resumes from the
  next byte. A cached route to a cell's owner expired every 20 to 30
  seconds, and renewing it cut slow cross-node D1 reads by about 80%.
  These fixes come to Mitosis one commit each, through the review in
  [Contributions](#contributions).

## What runs on cellobjects

cellobjects runs the programmatic Workers platform: the runtime, and each binding
that Cloudflare builds on Workers and Durable Objects. A KV namespace, a
queue, a D1 database, and a Workflow are each a cell, so
they get the same lease, the same replication, and the same failover as a
Durable Object. R2 bindings read, write, and list objects directly in the
fleet bucket. Each row links to a project that deploys as-is:

| service | example |
| --- | --- |
| Workers: fetch handlers, service bindings, JS RPC, Node.js compat | [`hello`](examples/hello) |
| Durable Objects: SQLite storage, alarms, hibernating WebSockets | [`counter`](examples/counter) |
| KV: list, metadata, expiration, bulk import | [`kv`](examples/kv) |
| Queues: producers, batching consumers, retries, dead letters | [`queues`](examples/queues) |
| D1: SQL databases, batches, migrations | [`d1`](examples/d1) |
| R2: reads, writes, lists, multipart uploads | [`r2`](examples/r2) |
| Workflows: durable steps, sleeps, events, pause and restart | [`workflow`](examples/workflow) |
| Cron Triggers: one run for each occurrence across the fleet | [`cron`](examples/cron) |
| Static assets: asset-only or with a Worker, `_headers`, `_redirects` | [`static-assets`](examples/static-assets) |
| Dynamic Workers: runtime-loaded code and Tail Worker observability | [`dynamic-worker-tails`](examples/dynamic-worker-tails) |
| Containers (experimental): a Durable Object that supervises a container, `@cloudflare/containers` | [`container`](examples/container) |
| Sandboxes: the Cloudflare Sandbox SDK, `@cloudflare/sandbox`, on a container per sandbox | [`sandbox`](examples/sandbox) |

A product that needs the Cloudflare network, a GPU, or a browser farm is out
of scope. The [Cloudflare compatibility](docs/cloudflare-compat.md) page
lists each gap in the services above.

## Install

Mitosis does not publish binaries yet. Build `cellobjects` from source with
stable Rust:

```sh
git clone https://github.com/Cell-Objects/mitosis
cd mitosis
cargo build --release --locked -p cellobjects
install -m 755 target/release/cellobjects ~/.local/bin/
```

Put `~/.local/bin` on your `PATH` if it is not there already.

Worker projects deployed with `cellobjects deploy` need
[esbuild](https://esbuild.github.io) on `PATH`; asset-only projects do not.

## Container

Build the image from this repository. The build runs the test suite first:

```sh
docker build -t cellobjects .
docker run --rm cellobjects --version
```

Persist the runtime's local state and pass the standard AWS credential
environment through:

```sh
docker volume create cellobjects-state
docker run --rm --network host \
  -e AWS_ACCESS_KEY_ID \
  -e AWS_SECRET_ACCESS_KEY \
  -e AWS_SESSION_TOKEN \
  -e CELLOBJECTS_WATCH=/var/lib/cellobjects/state \
  -v cellobjects-state:/var/lib/cellobjects \
  cellobjects \
  --bucket s3://my-cells-bucket \
  --endpoint https://ACCOUNT.r2.cloudflarestorage.com \
  --region auto \
  --listen 0.0.0.0:8080 \
  --internal-listen 10.0.0.12:8081 \
  --advertise node-a.internal:8081
```

Drop `--endpoint` and `--region` for AWS S3. Expose port 8080 through the load
balancer, and keep port 8081 on the private network.

## Run it

Run an application locally without a cloud bucket:

```sh
cellobjects dev
```

The command starts one cellobjects node with a local object store, so it needs
no Docker or cloud bucket. The Worker listener uses
`http://127.0.0.1:9876`. Use `cellobjects dev --port PORT` to select a different
Worker port. Use `cellobjects dev --host IP` to select a different interface. A
non-loopback IP exposes the Worker listener to the network, and the internal
operator listener stays on loopback. The command keeps the application state
in `.cellobjects/dev`, so a later invocation uses the same durable data.

The state also survives a configuration change, and cellobjects does not migrate it,
so an object can keep a value that the new configuration rejects. The failure
then looks unrelated to the change. Use `cellobjects dev --clean` to delete
`.cellobjects/dev` before the server starts and run from an empty local state.

The default display highlights the application URL and hides the node
warning and information logs. Use `cellobjects dev --logs` to show these logs.
The errors remain visible without this flag. Set `NO_COLOR` to disable color,
or set `FORCE_COLOR` to enable color when the output is not a terminal.
`NO_COLOR` always takes priority.

The command watches the project and rebuilds the application after a
source or configuration change. It keeps the current application running
if a build fails, and a successful restart retains the durable state. See
the [documentation](docs/README.md#develop-an-application-locally) for
the complete local-development contract.

cellobjects uses the standard AWS credential chain. On Amazon EKS, cellobjects reads the
Pod Identity credentials from the injected environment variables and the
authorization-token file. Deploy to an S3-compatible bucket, then start cellobjects
against the same bucket:

```sh
cellobjects deploy . \
  --bucket s3://my-cells-bucket

cellobjects \
  --bucket s3://my-cells-bucket \
  --listen 0.0.0.0:8080 \
  --internal-listen 10.0.0.12:8081 \
  --advertise 10.0.0.12:8081
```

One node proves each write through the bucket, so a write costs one storage
round trip. Start a second node against the same bucket, and cellobjects sends each
write to it: the write then finishes as soon as the second node holds the data
on its disk, which is much faster than the round trip.

Run two or more nodes if write latency matters to you. The second node needs
no extra configuration, because a node finds the other nodes through the
bucket.

How much faster depends on how far your bucket is and how loaded the fleet
is. A write to a region-local store takes about 90 ms. One loaded lab fleet
measured about 600 ms against a store that was not region-local, and about
25 ms once a second node held the write. See
[what cellobjects guarantees](docs/guarantees.md#the-ensemble-needs-two-nodes).

Use `--endpoint` for another S3-compatible service and `--region` when it
cannot be inferred. A `gs://` bucket selects Google Cloud Storage: cellobjects then
uses the Cloud Storage XML API with generation preconditions and
authenticates with Application Default Credentials. cellobjects rejects an S3
`--endpoint` for a `gs://` bucket, and it ignores the storage region:

```sh
cellobjects deploy . --bucket gs://my-cells-bucket
cellobjects --bucket gs://my-cells-bucket --listen 0.0.0.0:8080 \
  --internal-listen 10.0.0.12:8081 --advertise 10.0.0.12:8081
```

An `az://` bucket selects Azure Blob Storage, where the NAME is the
container and `AZURE_STORAGE_ACCOUNT_NAME` names the storage account.
cellobjects requires exactly one credential family: a storage account key, a
managed identity, or a workload identity. An AKS workload identity uses
`AZURE_AUTHORITY_HOST`, `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, and
`AZURE_FEDERATED_TOKEN_FILE`, and the authority host must identify the
public Azure cloud. A Microsoft Entra identity needs data-plane permission
to read, write, list, and delete blobs; the `Storage Blob Data Contributor`
role supplies these. cellobjects rejects an S3 `--endpoint` for an `az://` bucket,
and it ignores the storage region. See
[what cellobjects guarantees](docs/guarantees.md) for the qualification:

```sh
export AZURE_STORAGE_ACCOUNT_NAME=myaccount
cellobjects deploy . --bucket az://my-cells-container
cellobjects --bucket az://my-cells-container --listen 0.0.0.0:8080 \
  --internal-listen 10.0.0.12:8081 --advertise 10.0.0.12:8081
```

A fleet runs one application, and every node loads its latest successfully
committed deployment from `deploy/current.json`. `cellobjects deploy` invokes
`esbuild` from `PATH` for Worker code, accepts the supported Wrangler config
subset (including co-deployed or asset-only static assets), and writes the
deployment objects directly, using the documented types in
`crates/cellobjects/protocol.rs`. Every node discovers owners and peers from
bucket leases; there is no account or join service. Run `cellobjects --help` for
the complete command line.

An upgrade from v0.4.1 preserves the existing bucket and node data directories.
Stop all old nodes, then start the new binaries with the same configuration.
Startup upgrades the wake format automatically before a node serves traffic.
Mixed versions cannot share a serving fleet.
The [wake format contract](docs/guarantees.md#start-a-fleet-with-this-format)
describes the startup checks and the boundary for existing fleet data.

Peer HTTP and the operator API use the internal listener. Put every
advertised address on a trusted private network or an encrypted overlay such
as WireGuard or Tailscale, and do not publish the internal port. cellobjects
rejects a literal public IP unless you supply `--unsafe-public-advertise`.
An explicit advertised address requires an explicit internal-listener
address, and you must route the advertised address to the internal
listener, because cellobjects cannot verify a hostname or a translated port. The first
current node creates `fleet/peer-auth.json` in the bucket. Cell fetch and RPC
requests carry a protocol version and depend on the trusted private network.
Peer-control and reserved-cell operator requests use the fleet HMAC. This HMAC
binds each body and supplies a clock limit and replay protection. Treat access
to the bucket and its credentials as fleet administrator access.

## Operate a fleet

`cellobjects diagnose` enumerates every node lease by default, then performs a signed
direct probe of each live peer:

```sh
cellobjects diagnose --bucket s3://my-cells-bucket
```

The report keeps checking after an individual failure and distinguishes
expired records, malformed or unsafe advertise addresses, unreachable peers,
and incompatible protocols. It also prints each node's coarse owned-cell,
resident-cell, WebSocket, RSS, CPU, file-descriptor, pressure, and shedding
sample. Pass one or more `--peer NODE_ID` options to restrict the check.

`cellobjects cell list` lists the Durable Object instances in the fleet bucket:

```sh
cellobjects cell list --bucket s3://my-cells-bucket
```

The command prints one `Class:ID` cell scope per line. Give a class name to
list only the instances of that class, and pass `--json` for one JSON object
per line. An instance appears after the first event reaches it, because its
owner then writes an ownership record to the bucket. An ID that an application
only derives does not appear.

The listing is bounded. One storage request returns at most 1000 instances,
so the command prints at most 1000 and reports on stderr that more exist.
Pass `--after SCOPE` to continue from the last instance printed, or `--all`
to read the whole listing.

`cellobjects d1` runs SQL and migrations against a deployed D1 database. It finds a
node through the same node leases, and that node sends the work to the node
that owns the database:

```sh
cellobjects d1 migrations apply ledger --bucket s3://my-cells-bucket
```

The migration file extension is ASCII case-insensitive, so `.sql` and `.SQL`
files are migrations. The command ignores a file with a different extension.

`cellobjects kv` reads and writes a deployed KV namespace. Its bulk commands use the
Wrangler file format, so a Wrangler export can migrate directly into cellobjects:

```sh
cellobjects kv bulk put sessions wrangler-export.json \
  --bucket s3://my-cells-bucket
```

`cellobjects r2` reads and writes the objects behind an `r2_buckets` binding. The
command reads the fleet bucket directly, so it needs no running node and a
release pipeline can publish an artifact before it deploys the Worker:

```sh
cellobjects r2 put assets app.zip --path dist/app.zip \
  --content-type application/zip \
  --metadata '{"release":"1.2.3"}' \
  --bucket s3://my-cells-bucket
```

`cellobjects queue` inspects and controls a deployed Queue. A queue can continue to
accept messages while delivery is paused:

```sh
cellobjects queue info jobs --bucket s3://my-cells-bucket
cellobjects queue pause jobs --bucket s3://my-cells-bucket
cellobjects queue resume jobs --bucket s3://my-cells-bucket
```

Set a hard resident-cell limit on each loaded node:

```sh
CELLOBJECTS_MAX_RESIDENT_CELLS=1000 \
cellobjects --bucket s3://my-cells-bucket --listen 0.0.0.0:8080 \
  --internal-listen 10.0.0.12:8081 --advertise node-a.internal:8081
```

cellobjects balances ownership across the fleet. Every node reads a shared fleet
sample every five seconds. One node refreshes the sample from the node
leases, so each refresh reads each lease once for the fleet. The node with
the most owned cells per unit of weight hands at most 32 hibernated cells
per sample to the peer that is furthest below its share. A hibernated cell moves as one record write, and
its parked hibernatable WebSockets close with code 1012 so the clients
reconnect to the new owner. A resident cell moves only after idle eviction
hibernates it (`CELLOBJECTS_IDLE_EVICT_S`). Set `CELLOBJECTS_PLACEMENT_WEIGHT` to give a
node a larger or a smaller share than its CPU count, and set
`CELLOBJECTS_REBALANCE_INTERVAL_MS=0` to disable balancing. `POST /rebalance/pause`
on the internal listener of any node pauses the fleet.

cellobjects enables a memory-pressure threshold at 80% of the available memory by
default. Set `CELLOBJECTS_MAX_RSS_MB` to change the threshold, or set it to `0` to
disable memory-pressure shedding. In a Linux cgroup, the threshold uses the
greater of the allocator-adjusted RSS and the active cgroup working set. cellobjects
calculates the working set as `memory.current` less `inactive_file` from
`memory.stat`, then it removes the measured allocator slack. This calculation
includes active kernel charges that process RSS does not report, and it excludes
file pages and allocator pages that cellobjects cannot return by shedding a cell.
Before each sample, cellobjects returns the memory that the C allocator keeps after
a cell stops, so a hibernated cell does not hold its storage cache in RSS. The
`/state` route reports all four input measurements.

A separate absolute cap applies to the complete cgroup charge at 95% of the
available memory. cellobjects uses the process RSS when it cannot read a cgroup
charge. The cap protects the node when shedding cannot return a kernel charge.
The node logs a warning when the cap applies. The cap is a share of the
available memory, not a share of the threshold. Therefore, a
`CELLOBJECTS_MAX_RSS_MB` value at or above 95% makes the cap the effective limit, and
cellobjects reports the decision at startup.
`CELLOBJECTS_MAX_RSS_MB=0` disables the threshold and the cap together. When cellobjects
cannot read the size of the available memory, it applies a cap of 125% of an
explicit threshold.

Under pressure, cellobjects durably replicates and fences the least-recently used
idle cells, publishes them as unowned without resetting their epochs, and
refuses to reacquire new unowned cells. It does not shed a cell with active
work or a live host WebSocket. A spare node receives no assignment; it
acquires a released cell through the same bucket protocol when normal
traffic reaches it. Each limit releases separately. The threshold releases at
80% of its value, and the cap releases at 80% of its value. Therefore, a
crossing of one limit does not hold the node against the other.

Each isolate also has a V8 heap limit, separate from the memory of the node.
The default is 128 MB, and it matches the limit of a Durable Object on
Cloudflare; set `CELLOBJECTS_V8_HEAP_LIMIT_MB` to change it. Each hibernatable
WebSocket client holds state in the heap, so the limit decides how many
clients a cell can carry: approximately 50,000 at the default, and
approximately 512 MB for 100,000.

An isolate above 90% of this limit refuses a new hibernatable WebSocket, and
it accepts again when the use of the heap falls under 90%. An isolate that
reaches the limit also stops the materialization of a SQL result set; both
errors name the heap. cellobjects measures the heap before each event, and the
isolate serves again when the use falls under 75% of the limit. An idle
isolate holds a dead heap until something allocates, so cellobjects forces a
collection when a measurement is above that share. A restart of the process
is not necessary.

## Contributions

Mitosis is human driven. Pull requests are open, and a person reads every one
before it lands. Coding agents make it too easy to send a large, low-context
change that costs a reviewer more time than it saves, so:

- One fix per pull request, with a test or a written reproduction.
- Understand the change you send, whoever or whatever wrote it, and say how
  you tested it.
- Keep it focused: a rename, a reformat or a refactor goes in a pull request
  of its own.
- Check the [issue tracker](https://cellobjects.com/issues-tracker/) first: the
  bug may already be fixed in a fork.

The maintainers' own changes go through the same review.

Report bugs as [issues](https://github.com/Cell-Objects/mitosis/issues). Report security problems privately
with [Report a vulnerability](https://github.com/Cell-Objects/mitosis/security/advisories/new), never as a
public issue; see [SECURITY.md](SECURITY.md).

Contributions are licensed under the Apache License 2.0, as its section 5
describes; there is no contributor license agreement. Sign off each commit
(`git commit -s`) to certify the
[Developer Certificate of Origin](https://developercertificate.org).

Changes made to celld before Mitosis were contributed under Deno Land Inc.'s
own terms; this section covers Mitosis only.

## License

[Apache-2.0](LICENSE)

See the [limitations](docs/limitations.md) and
[security](docs/security.md) pages before operating a public fleet.
