<p align="center">
  <a href="https://cellobjects.com/"><img src="docs/images/logo.png" width="300" alt="A cell divides into two, each with a database of its own"></a>
</p>

<h1 align="center">MitosisJS</h1>

<p align="center"><b>Self-hosted, distributed Durable Objects &amp; Workers, with a human team for dev &amp; review behind it.</b></p>

<p align="center">
  <a href="https://cellobjects.com/">Website</a> ·
  <a href="#whats-new">What's new</a> ·
  <a href="#fixed-in-this-version">Fixed in this version</a> ·
  <a href="#before-you-update">Before you update</a> ·
  <a href="#how-complete-it-is">How complete it is</a> ·
  <a href="#install">Quickstart</a> ·
  <a href="docs/guarantees.md">Guarantees</a> ·
  <a href="docs/limitations.md">Limitations</a> ·
  <a href="https://discord.gg/wDDqhPJJp">Discord</a>
</p>

---

MitosisJS is a community-maintained continuation of
[celld](https://github.com/denoland/celld), the self-hosted, distributed
Durable Objects runtime that Deno Land Inc. released under the Apache
License 2.0. Deno removed the celld source on 2026-12-10. MitosisJS is
maintained by [CellObjects](https://github.com/Cell-Objects) and is not
affiliated with Deno Land Inc. or Cloudflare, Inc. Durable Objects is a
trademark of Cloudflare, Inc.

MitosisJS is human reviewed and runs in production. A person reads and tests
every change before it lands.

This version is a beta. Its node is new and written in Go; the engine that
runs the JavaScript is celld's, in Rust. The version before it, celld v0.6.3
with our patches, is the tag `rust-final`. It has served two Matrix
homeservers on a two-node fleet since November 2026. See
[What was tested](#what-was-tested) and [limitations](docs/limitations.md).

**Free to use, to change and to build on, also for a business.** The one thing you
may not do is offer a product that competes with it, paid or free: a hosting
platform, or a MitosisJS under another name. See [License](#license).

The program is called `cellobjects`, and its settings are `CELLOBJECTS_*`.

## What's new

The engine that runs your JavaScript is still celld's. Everything around it is
new: we wrote the node and the command line again, in Go.

| In numbers | |
| --- | --- |
| **830 bugs fixed** | Found in celld, in its forks and in our own new code. Each has an entry in our bug list. |
| **585 issues read** | Every issue of celld and of seven of its forks, checked one by one against our code. |
| **43 forks searched** | 2,455 commits read, to learn which problems others ran into. |
| **2,100 small commits** | One step at a time, so that each step can be tested by itself. |

- **Workflows, Dynamic Workers, facets and `connect()`.** Four services that the first
  Go version did not have. They are released now, while [the full tests are still
  running](#how-complete-it-is).
- **Several apps on one machine.** On a shared node (`--dedicated-apps`) each app has an
  engine of its own, or shares one with [apps that it
  trusts](docs/limitations.md#apps-that-share-an-engine). The commands take `--app`. Such a
  node does not run Workflows, Dynamic Workers, cron triggers or apps of several Workers yet.
- **Fast when many people come at once.** With a new lifecycle method,
  [`isolateStart`](docs/cloudflare-compat.md#handlers), your app prepares itself before
  a new copy of it takes the first request. In our test, 64 requests arrived together at
  our real chat app after a quiet time. The slowest answer took 79 to 166 ms, against
  499 to 926 ms on celld with our patches.
- **One bad loop no longer freezes the others.** Code that calculates for more than 30
  seconds is stopped, and only its own cell starts again. celld had no such limit
  unless you set one.
- **Long work isn't cut off.** A request has no time limit while its caller waits, and
  an alarm may run for 15 minutes instead of 5.
- **A new core.** The core is the part that decides which machine owns a cell, when
  the cell may answer and when it may sleep. It is written new, and keeps each fact
  in one place, so two copies of a fact can no longer disagree. We tried every order
  of events in small made-up fleets, and played recordings of real nodes to it: in all
  123,550 steps it decided the same as the old core.
- **Alarms that ring on time.** On our two-node test fleet, half of 6,662 alarms rang
  within 2 ms of their time and 99% within 10 ms. None rang early, none rang twice,
  none was missed. Eight rang 4 to 7 s late, because their cell was still busy with
  its previous alarm. Each alarm is also noted in the bucket before your code's answer
  leaves, so another machine can ring it if yours dies.
- **Saves that work like git.** celld copied a cell's whole database again when
  the cell moved, or when it saved something after a sleep. Now each change is stored once, and a small note lists
  the changes that make up the cell. In our test, a cell of 20 MB moves to another
  machine with 0.001 MB sent.
- **Look inside a cell without waking it.** `cellobjects cell show` lists its tables,
  rows and next alarm, even when its machine is off.
- **Large uploads and large cells.** An upload that your code builds is sent piece by
  piece, not held whole in memory first. Filling a large cell no longer gets slower and
  slower as the cell grows.
- **A newer SQLite.** 3.55 instead of 3.45, which has a rare bug that can damage a
  database.
- **WebSockets, written new.** A visitor can connect to any machine and still reach
  their cell, and a cell can sleep while its connections stay open.
- **Problems found elsewhere, solved here too.** celld lives on in many forks. We went
  through what people reported and repaired there, checked it against MitosisJS, and
  fixed what applied to us. Credits are in [NOTICE](NOTICE).

- **One app disturbs the others less.** What visitors hold together has limits, so a
  crowd at one door leaves a machine the memory that it needs to save.
- **An app reaches public addresses only**, until you [name an
  exception](#before-you-update).

## Fixed in this version

About 380 bugs were fixed after the first Go version of 25 December. These are the
ones that you could have noticed.

Several reviews also looked at this version, some of them the way an attacker would.
What they found and we repaired is not listed here, so that nobody can use it against
a server that still runs an older version. Please [update](#before-you-update) soon.

**Workflows.** These faults were found before its release, so no released
version had them.

- Restarting a workflow at a later step could run earlier steps again, even a
  payment.
- A workflow whose steps took more than 5 minutes together stopped for good
  ([celld issue #299](https://cellobjects.com/issues-tracker/denoland--celld/299/)). Now a run
  may take 15 minutes, and it hands over to the next run before its time is up.
- A step that a crash interrupts now counts as a try, so a step with
  `retries: { limit: 0 }` starts at most once.
- After a short pause, part of a workflow could stand still for up to 15
  minutes.
- A workflow with a pause and a step of the same name could fail for good.

**Saves.**

- A cell could tell others about a save before the save was safe. After a
  crash, they knew of something that was gone.
- A cell that cleared something and saved it again at once, without waiting in
  between, could lose the new save.
- A cell stopped in the middle of two saves that belong together could keep
  one without the other.
- With a full disk, a cell that did not wait for its save still answered that
  all was well.
- Deleting everything could delete nothing, without a word, while the cell was
  in the middle of reading.
- After a full disk, a cell could stay broken until it was started again.
- One value that was too large took the other saves of the same moment along,
  and the answer still said that all was well.
- One damaged file of a machine that had died kept all its cells shut, until
  somebody removed the file.
- After a cell was reset, its old connections could go on answering "saved" for
  things that were not.

**Order.**

- Two calls that one request made to the same cell could arrive the wrong way
  round: 27 of 60 pairs did in our test.
- A chat room that passes its messages on to another cell could mix up their
  order.

**Waiting for ever.**

- A request that waited for something that another request had started could
  wait for ever.
- A cell that was stopped in the middle of its own reset never answered again.
- Work that an app gave to `waitUntil()` was lost when the app had called itself.
- `pipeTo()` into a stream that was already closed never ended.

**Memory.**

- An app with a slow memory leak made the cells beside it fail to read their data.
- An app that keeps nearly all its memory from its first lines on never answered.
  Now it does not start, and the message says why.
- An alarm that needs too much memory was tried again and again, and disturbed the
  cells beside it each time.

**Deploys and renames.**

- A deploy could stop a queue for five minutes, and jobs with a single try
  were lost.
- After a deploy, visitors to a busy room waited up to a minute, until
  everybody already in it had finished.
- After an app was renamed, its scheduled jobs could run twice each time.
- Two deploys at the same moment could leave queues and service bindings on the
  new version, and everything else on the old one.
- A cell that always had visitors kept its old code for as long as new versions
  came less than a minute apart.
- A background task that never ended kept the old version in memory after each
  deploy. It has 10 minutes now.
- A job sent to a queue at the moment of a deploy could report a failure although
  it was stored, so a second try did it twice.

**Alarms and uploads.**

- After a machine died, some alarms rang a minute late. In our test with two
  machines it was 1 min 1 s before the repair, and 13 s after.
- On a full disk, a finished alarm ran again many times a second, with every mail
  or payment that it sends.
- With a slow bucket, the uploads of one app could hold up everybody else.
- An upload that broke off half-way looked complete to the other machine,
  which could keep half a file.
- A visitor whose upload was refused early saw a broken connection instead of
  the reason.

**Now works as on Cloudflare.**

- A Worker whose main handler uses `this`.
- An app made of a great many small files.
- An app made of several Workers that call each other, with
  [service bindings](docs/services/service-bindings.md).
- An answer keeps its headers, its cookies too, when one header holds half an emoji.
- `WebAssembly.compile()` and `WebAssembly.instantiate()` with bytes.
- Work that a method gave to `waitUntil()` goes on when the method throws.
- `.assetsignore`, in the format of `.gitignore`.

## Before you update

- **Name what your app calls on the private network.** An app reaches public addresses
  only, until `CELLOBJECTS_EGRESS_ALLOW` [names an
  exception](docs/security.md#where-an-application-may-connect-to), such as
  `localhost:5432`. A server that reaches the internet only through `HTTP_PROXY` needs
  `CELLOBJECTS_EGRESS=open`.
- **If a proxy stands in front**, let it write the visitor into `X-Forwarded-For`, and set
  `CELLOBJECTS_TRUST_FORWARDED_HEADERS=1`. The
  [lines for Caddy and nginx](docs/security.md#say-whether-a-proxy-stands-in-front) are ready
  to copy. Without them every visitor seems to come from the proxy.
- **Look at the first lines of your app.** One that waits there for a timer or the network
  does not start any more. Before, it was served half done.
- **Hidden files of a site stay private.** A file or folder whose name begins with a dot is
  not published at the next deploy, `.well-known` excepted. `.assetsignore` can allow it.
- **Replace the node and the engine together**, on all machines of the fleet in one go, and
  after them the program `cellobjects` on your own computers.

## How complete it is

cellobjects runs the programmatic Workers platform: the runtime, and each binding
that Cloudflare builds on Workers and Durable Objects. A KV namespace, a
queue and a D1 database are each a cell, so
they get the same lease, the same replication, and the same failover as a
Durable Object. R2 bindings read, write, and list objects directly in the
fleet bucket.

| Service | State | Example |
| --- | --- | --- |
| Workers: fetch handlers, service bindings, JS RPC, Node.js compat | Works | [`hello`](examples/hello) |
| Durable Objects: SQLite storage, alarms, hibernating WebSockets | Works | [`counter`](examples/counter) |
| KV: list, metadata, expiration, bulk import | Works | [`kv`](examples/kv) |
| Queues: producers, batching consumers, retries, dead letters | Works | [`queues`](examples/queues) |
| D1: SQL databases, batches, migrations | Works | [`d1`](examples/d1) |
| R2: reads, writes, lists, multipart uploads | Works | [`r2`](examples/r2) |
| Cron Triggers: one run for each occurrence across the fleet | Works | [`cron`](examples/cron) |
| Static assets: asset-only or with a Worker, `_headers`, `_redirects` | Works | [`static-assets`](examples/static-assets) |
| Workflows | New in this version, under human review; full tests running | [`workflow`](examples/workflow) |
| Dynamic Workers, for code that you trust | New in this version; full tests running | [`dynamic-worker-tails`](examples/dynamic-worker-tails) |
| Facets of Durable Objects | New in this version; full tests running | [`facets`](examples/facets) |
| Raw TCP with `connect()` | New in this version; full tests running | |
| Containers, Sandboxes, Python Workers | Not in the new node; `rust-final` has them as experiments | |

A service that is not there is refused when you deploy or when you first use it, with
a message that says so. The [Cloudflare compatibility](docs/cloudflare-compat.md) page
lists each gap in the services that work. A product that needs the Cloudflare network,
a GPU, or a browser farm is out of scope.

**Bugs that are left:** our list still has about 475 open entries, most of them small.
This version is a beta.

## What it is

Self-hosted, distributed **Durable Objects**.

cellobjects is a daemon that runs a Cloudflare Workers application
on your own machines: Workers, Durable Objects, KV, Queues, D1, R2,
Cron Triggers, and static assets, deployed from the
`wrangler.json` that you already have. Each object is a cell: a named
server with its own SQLite database. cellobjects stores the long-term state in
your S3-compatible, Google Cloud Storage, or Azure Blob Storage bucket.
It needs no serving control plane or consensus service.
An inactive cell costs almost nothing. Read the
[documentation](docs/README.md).

<a href="https://cellobjects.com/#what-a-cell-is"><img src="docs/images/cells.png" alt="On the left, everybody waits in one line for one server. On the right, each person has a cell of their own, and everybody is answered"></a>

You make one cell for each user, room or agent, and reach it by its name.
Cloudflare calls it a Durable Object.

## How it works

<a href="https://cellobjects.com/celld/"><img src="docs/images/parts.png" alt="V8 runs your code, SQLite keeps its data, and LTX copies every change into your safe"></a>

The safe in the picture is your storage bucket.

A node is one `cellobjects-node` process with its engine beside it, and you run
one on each machine. The engine embeds V8 and executes Wrangler bundles. The nodes that share one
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

## What was tested

celld's developers checked its design before release, and we have run its
code in production since. These points are about celld and
`rust-final`; what we checked on the new node is in [What's new](#whats-new).

- **Model-checked.** The coordination protocol is specified in TLA+. Model
  checking found four bugs and a split-brain that lost an acknowledged
  write, and all of them were fixed. See [testing](docs/testing.md).
- **Tested against Cloudflare's runtime.** The same Workers and Durable
  Objects programs ran on workerd and on celld, and the outputs had to
  match. Deterministic simulation and fault injection on live fleets
  covered the rest. celld's own test suite was never published, so MitosisJS
  is building a [shared one](https://cellobjects.com/test-suite/).
- **14 releases.** celld shipped v0.0.1 to v0.6.3 between August and
  October 2026, and MitosisJS keeps every one of them in its history.
- **In production since November 2026.** celld v0.6.3 with our patches runs
  a two-node fleet behind two Matrix homeservers, one of them the
  [community chat](https://cellobjects.com/community/) on cellobjects.com.
- **Fixed where production found problems.** A media download that a client
  read slowly was cut off after 30 to 47 seconds; it now resumes from the
  next byte. A cached route to a cell's owner expired every 20 to 30
  seconds, and renewing it cut slow cross-node D1 reads by about 80%.
  These fixes come to MitosisJS one commit each, through the review in
  [Contributions](#contributions).

## What can be built

<table>
  <tr>
    <td width="33%" valign="top">
      <a href="examples/wsecho"><img src="docs/images/room.png" alt="Six people connected to one cell, which sends a message to all of them"></a>
      <br><b>Chat rooms</b><br>
      One cell holds the room. Everyone connects to it, so everyone sees the same messages in the same order.
      <br><a href="examples/wsecho">WebSocket example</a>
    </td>
    <td width="33%" valign="top">
      <a href="examples/pi"><img src="docs/images/agent.png" alt="One cell is awake and works through its tasks; twelve others sleep"></a>
      <br><b>AI agents</b><br>
      One cell per agent, memory included. It wakes when someone writes, and costs almost nothing asleep.
      <br><a href="examples/pi">Agent example</a>
    </td>
    <td width="33%" valign="top">
      <a href="examples/rpc"><img src="docs/images/document.png" alt="Two people edit one page that a cell holds"></a>
      <br><b>Live documents</b><br>
      Every edit goes through the cell that holds the page, one at a time, so nobody's copy drifts.
      <br><a href="examples/rpc">Method call example</a>
    </td>
  </tr>
  <tr>
    <td width="33%" valign="top">
      <a href="examples/queues"><img src="docs/images/job.png" alt="Jobs walk from a queue to a worker; one that failed goes back to try again"></a>
      <br><b>Background jobs</b><br>
      Answer now, do the slow part later. A job that fails goes back in the queue and gets another try.
      <br><a href="examples/queues">Queues example</a>
    </td>
    <td width="33%" valign="top">
      <a href="examples/counter"><img src="docs/images/customer.png" alt="A new cell with a database of its own divides off for a new customer"></a>
      <br><b>A database per customer</b><br>
      New customer, new cell. Each one keeps its own SQLite database, apart from all the others.
      <br><a href="examples/counter">Counter example</a>
    </td>
    <td width="33%" valign="top">
      <a href="examples/static-assets"><img src="docs/images/website.png" alt="A web page with a counter, put online with the command cellobjects deploy"></a>
      <br><b>Websites and APIs</b><br>
      Ship the pages and the API behind them together, from the <code>wrangler.json</code> you already have.
      <br><a href="examples/static-assets">Static site example</a>
    </td>
  </tr>
</table>

## Install

MitosisJS does not publish binaries yet. Build the three programs from source
and put them side by side in one directory on your `PATH`:

- `cellobjects`: the command line (`deploy`, `dev`, `d1`, `kv`, `r2`,
  `queue`, `cell`), in Go;
- `cellobjects-node`: the node, in Go;
- `cellobjects-engine`: the engine that runs the JavaScript (V8) and owns
  each cell's SQLite files, in Rust. The node starts it.

They run on Linux, x86-64 or ARM64. On a Mac they are meant for
`cellobjects dev` only, and we have not tried them on one yet.

You need Go 1.27 and Rust 1.98:

```sh
git clone https://github.com/Cell-Objects/mitosis
cd mitosis
CARGO_TARGET_DIR=target cargo build --release --locked -p cellobjects-engine
(cd go && go build -o ../target/release/ ./cmd/cellobjects ./cmd/cellobjects-node)
install -m 755 target/release/cellobjects target/release/cellobjects-node \
  target/release/cellobjects-engine ~/.local/bin/
```

Put `~/.local/bin` on your `PATH` if it is not there already. The node looks
for `cellobjects-engine` beside itself, then on `PATH`;
`CELLOBJECTS_ENGINE_BIN` names another one. `cellobjects dev` finds
`cellobjects-node` the same way (`CELLOBJECTS_NODE_BIN`). Build the node and
the engine from the same commit and replace them together: they check that
they speak the same protocol.

Worker projects deployed with `cellobjects deploy` need
[esbuild](https://esbuild.github.io) on `PATH`; asset-only projects do not.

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

A fleet runs one application, or several on [shared
nodes](docs/limitations.md#apps-that-share-an-engine), and every node loads the
latest successfully committed deployment from `deploy/current.json`.
`cellobjects deploy` invokes `esbuild` from `PATH` for Worker code, accepts the
supported Wrangler config subset (including co-deployed or asset-only static
assets), and writes the deployment objects directly, using the types in
`go/internal/fleet/protocol`. Every node discovers owners and peers from bucket
leases; there is no account or join service. Run `cellobjects --help` for the
complete command line.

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

An application reaches public addresses only, with `fetch()`, WebSockets and
`connect()` alike. To let it call a database or a helper program on the same
machine or the private network, name it, with the host as the application writes
it:

```sh
CELLOBJECTS_EGRESS_ALLOW=localhost:5432,10.0.0.5:6379
```

A server that reaches the internet only through `HTTP_PROXY` needs
`CELLOBJECTS_EGRESS=open`, which opens everything that the server can reach, and
mail through port 25 needs an entry such as `mail.example.com:25`. `cellobjects
dev` is open, so an application on your own computer calls `localhost` as
before. Read
[where an application may connect to](docs/security.md#where-an-application-may-connect-to).

## Operate a fleet

Start a new fleet with an empty bucket. If yours comes from celld or `rust-final`, read
[Moving from celld](docs/moving-from-celld.md) first: a cell that sleeps there does not
bring its alarm along by itself.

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
approximately 512 MB for 100,000. The bytes of `ArrayBuffer`s and WebAssembly
lie outside the heap and have a limit of their own, twice that of the heap.

An isolate above 90% of this limit refuses a new hibernatable WebSocket, and
it accepts again when the use of the heap falls under 90%. An isolate that
reaches the limit also stops the materialization of a SQL result set; both
errors name the heap. cellobjects measures the heap before each event, and the
isolate serves again when the use falls under 75% of the limit. An idle
isolate holds a dead heap until something allocates, so cellobjects forces a
collection when a measurement is above that share. A restart of the process
is not necessary.

## Versions

- The tag `upstream-v0.6.3` is celld v0.6.3 exactly as Deno released it,
  with every earlier release in the history before it.
- The tag `rust-final` is the same code with celld renamed to cellobjects,
  our patches, and patches borrowed from other forks, one commit each.
- `main` is the version with the new node.

## Contributions

MitosisJS is human driven. Pull requests are open, and a person reads every one
before it lands. Coding agents make it too easy to send a large, low-context
change that costs a reviewer more time than it saves, so:

- One fix per pull request, with a test or a written reproduction.
- Understand the change you send, whoever or whatever wrote it, and say how
  you tested it.
- Keep it focused: a rename, a reformat or a refactor goes in a pull request
  of its own.
- Check the [issue tracker](https://cellobjects.com/issues-tracker/) first: the
  bug may already be fixed in a fork.

Report bugs as [issues](https://github.com/Cell-Objects/mitosis/issues). Report security problems privately
with [Report a vulnerability](https://github.com/Cell-Objects/mitosis/security/advisories/new), never as a
public issue; see [SECURITY.md](SECURITY.md).

You license your contribution to us and to everybody under the Apache License
2.0, and we publish it as a part of MitosisJS, under the licenses of MitosisJS.
There is no contributor license agreement. Sign off each commit
(`git commit -s`) to certify the
[Developer Certificate of Origin](https://developercertificate.org).

Changes made to celld before MitosisJS were contributed under Deno Land Inc.'s
own terms; this section covers MitosisJS only.

## License

MitosisJS is under the [PolyForm Shield License 1.0.0](LICENSE). You may:

- build applications with it and run them on your own machines, on a VPS or in our
  cloud, for paying customers too;
- change it, pass it on, and build products of your own with it, and sell them.

You may not offer a product that competes with MitosisJS or with a product that we
offer with it, whether for money or free of charge. That means a hosting platform
for other people's code, or MitosisJS under another name.

This is a summary; the terms are in [LICENSE](LICENSE). For another license, ask
Reactive Technologies LLC, for now in the
[community chat](https://cellobjects.com/community/) or on
[Discord](https://discord.gg/wDDqhPJJp).

If you change MitosisJS, we would be glad to get the change as a pull request. You do
not have to send it.

The code that comes from celld stays under the Apache License 2.0. It is in
`crates/engine/runtime`, `crates/engine-logic` and `crates/ltx`, where each line
that is new or changed by us ends in `SHIELD` and is under that license only. The
[examples](examples/LICENSE) are under the Apache License 2.0 as a whole, so that
you can copy them. So is every version up to the tag `rust-final`.
[NOTICE](NOTICE) names the authors.

See the [limitations](docs/limitations.md) and
[security](docs/security.md) pages before operating a public fleet.
