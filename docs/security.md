# Security

cellobjects is a beta release. It is not safe for hostile multi-tenant use.
Security fixes go to the newest commit of `main`. There is no numbered release of
this version yet.

## Security boundary

One fleet runs one application, or several on shared nodes (`--dedicated-apps`).
cellobjects trusts the application code, the fleet nodes, and the operators.
Application code can use its configured bindings and can consume shared node
resources. Do not run code from mutually distrusting tenants in one fleet.

The engine's own functions are not a wall between strangers. Strangers do not
share an engine.

[Loaded code](services/dynamic-workers.md) still runs in the process of the
application that loads it. That keeps honest code in its place; it is no wall
against an attacker who knows a fault in V8. Load code that you trust, and no
code from strangers who may want to harm you.

A Worker reaches public addresses only, after each redirect too, and never the
internal listener of its own node
([below](#where-an-application-may-connect-to)). Loaded code is under the same
rule, and its `globalOutbound` can close more. If visitors choose an address that
your code asks for, or if you load code, do two things on every node:

- Leave `CELLOBJECTS_EGRESS` at `public`, and keep `CELLOBJECTS_EGRESS_ALLOW`
  short: a visitor can use what stands there too.
- Set `CELLOBJECTS_OPERATOR_TOKEN`, which closes the operator's routes of the
  internal listener ([below](#require-an-operator-token)).

cellobjects depends on two external boundaries: a trusted private network protects
the internal listener, and object storage credentials control the fleet.

## Separate the listeners

cellobjects opens two HTTP listeners and terminates TLS on neither.

| Listener | Serves | Required protection |
| --- | --- | --- |
| `--listen` (public) | The deployed Worker | Terminate TLS and authenticate users in a proxy or the application. |
| `--internal-listen` (default `127.0.0.1:0`, a free loopback port) | The peer protocol and the operator API | Restrict access to trusted operators and fleet nodes. Never expose it to the public internet. Use an encrypted overlay such as WireGuard or Tailscale when the network does not provide confidentiality. |

`--advertise` gives peers the internal address. cellobjects rejects an explicit
`--advertise` or a non-loopback `--listen` without an explicit
`--internal-listen`. cellobjects cannot verify a hostname or a translated port, so
you must route the advertised address to the internal listener.

The public listener reserves only `/.well-known/cellobjects/health`: 200 with
`{"ok":true}` when healthy, 503 otherwise. The Worker owns every other public
path, including `/health`. The internal listener returns 404 for an unknown
path, so an operator request cannot become an application request.

The internal listener has three request groups, and all three require the
trusted private network:

- Most operator routes have no request authentication unless
  `CELLOBJECTS_OPERATOR_TOKEN` is set (see below).
- `/peer/call/` takes cell fetch, RPC, and WebSocket calls from other nodes.
  Every call carries the fleet HMAC, a clock limit, and a number that is used
  once. The HMAC says which node the call is for. It does not cover which cell
  it names or what it carries, and the answer to a call is not signed. The
  clocks of the two nodes may be 30 seconds apart. A node whose clock is further
  off when it starts is refused with 401 until it has the time from the others.
- The peer-control and reserved-cell routes sign each request and its body with
  the fleet HMAC, a clock limit, and a number that is used once. The node checks
  the signature before it reads the body, and signs its answer. A node or an
  operator command believes no other answer, and follows no redirect.

Every path to a runtime class therefore demands the fleet secret. The HMAC does
not encrypt anything, and it does not protect the content of a call between nodes
or its answer. So the network between the nodes must be private, for example
WireGuard. With more than one node this is a requirement.

## Use the internal operator API

The operator API is an alpha interface. A release can change its paths or
response formats. Unless `CELLOBJECTS_OPERATOR_TOKEN` is set, these routes do
not authenticate the caller:

- `/state` reports node state.
- `/cell/<SCOPE>` resolves or activates a cell.
- `/evict/<SCOPE>` tries to evict a resident cell and reports the result.
- `/do/<ID>` sends a direct request to an ordinary Durable Object. The ID may
  stand alone when the application has one class.
- `POST /shutdown` starts a graceful ownership handoff. `handoff=preserve`
  prepares a same-node reload.

An object comes to be by its first call. These three therefore answer 404 for a
class that the application does not have, with the names of the classes it has,
and make nothing. An object's 64-digit ID may be written in either case: it is
the same object.

`/do/<ID>` refuses every reserved runtime class: D1, Workflows, KV, Queues and
the class of cron triggers, because their protocols can access application data.
Use the HMAC-authenticated `/runtime/<SCOPE>` route for these classes. Cron
triggers have no such route.

`/peer/probe` returns a signed diagnostic response. Do not call the other
reserved peer paths directly.

### Require an operator token

A private network does not stop a process on the same host or network, such as
a sidecar, from reaching the internal listener. The node keeps its own Workers
away from its own internal listener, and by default from those of other nodes on
a loopback or private address; see
[Where an application may connect to](#where-an-application-may-connect-to). Set
`CELLOBJECTS_OPERATOR_TOKEN` to the same value on every node and in the
environment of every operator command, and every internal route, unknown paths
and the recovery routes included,
answers 401 unless the request's first `Authorization` header is exactly
`Bearer <token>`. No route is exempt: probes use the public listener's
`/.well-known/cellobjects/health`. The node drops the header once it accepts
it, so a Durable Object reached through `/do/<ID>` never sees the token. Every
client in cellobjects (peer forwarding, handoff, the log tier, `cellobjects
diagnose`, `cellobjects d1|kv|queue`, `cellobjects dev`) sends the token from
its environment and never through an environment proxy. The token is
compared in constant time and never logged.

A node refuses to start on an empty value, surrounding space or tab, a
control byte, or non-UTF-8. A guarded node logs `operator_token_refused` at
most every 10 seconds with the refusals it saw. Use a value without quotes,
`#` or spaces (for example `openssl rand -hex 32`), because a systemd
`EnvironmentFile=` and a shell read such values differently.

Nodes with different tokens, or a token on some nodes only, fail the peer
calls into the guarded nodes. To switch it on, roll out the binary with the
variable unset, then set it and restart the nodes one after another without
a pause. To rotate, remove the token the same way and then set the new one;
if the token leaked, set the new one directly instead, and cross-node calls
fail in both directions until every node has it. To go back, remove the
variable before you roll back the binary.

### Read an eviction result

An accepted eviction waits for the operation to finish, and a refused one
returns at once. Concurrent callers can join one eviction, so the success
count does not equal the stop count.

A cell that was stopped and a cell that is not here both answer 200 with
`{"ok":true}`. A later request can reactivate the cell before the response
arrives.

A missing cell or a settled `Inactive`, `Dormant`, or `Remote` cell is locally
absent. A pending activation, stop, or ownership transfer prevents that
result. The request does not evict a remote runtime. A dormant cell keeps its
ownership and its hibernated host sockets. The node refuses during
preservation, reload, or local inventory confirmation, or when it lacks
authority.

An error body has this form:

```json
{"ok":false,"error":{"kind":"refused","reason":"cell_active"}}
```

| Status | Kind | Reason | Cause |
| --- | --- | --- | --- |
| 409 | `refused` | `cell_active` | The cell has active work or a socket that requires a runtime. |
| 409 | `refused` | `cell_transitioning` | The cell has another lifecycle transition. |
| 409 | `refused` | `alarm_imminent` | The alarm residency policy retains the cell. |
| 409 | `refused` | `alarm_uncovered` | The alarm coverage is unconfirmed, or a firing alarm blocks eviction during pressure shedding. |
| 503 | `refused` | `node_unavailable` | The node cannot accept the eviction. |
| 503 | `refused` | `eviction_limit` | The node has reached its eviction concurrency limit. |
| 409 | `cancelled` | `new_activity` | A new request cancels an accepted eviction. |
| 409 | `cancelled` | `alarm_activity` | An alarm observation or firing cancels an accepted eviction. |
| 409 | `cancelled` | `node_fenced` | The node loses its authority during the eviction. |
| 503 | `failed` | `actor_unavailable` | The request cannot reach the Actor. |
| 500 | `failed` | `reply_lost` | A delivered request loses its reply, so its outcome is unknown. |
| 500 | `failed` | `durability_failed` | The durability verification fails. |
| 500 | `failed` | `durability_timeout` | The durability verification exceeds its operation deadline. |
| 500 | `failed` | `runtime_stop_failed` | The runtime stop reports a failure. |

A malformed scope returns 400. An error does not prove that the runtime is
still resident. The runtime stop has no overall timeout, so a stop that never
returns keeps the request pending.

## Where an application may connect to

An application reaches public addresses, and nothing else until you open it. The
rule is the same for every way out: `fetch()`, an outbound WebSocket,
`connect()`, and an R2 bucket with an endpoint of its own, whether the
configuration names it (`r2_remote_buckets`) or the application opens it. Such a
bucket stays at its endpoint and follows no redirect. The node's own bucket
(`--bucket`) is yours and not under the rule. The node checks each address at
the moment it connects, so neither a name that leads inside nor a redirect gets
around the rule. Code that the application loads with a
[Worker Loader](services/dynamic-workers.md) is under the same rule.

Closed by default are the machine itself (`127.0.0.1`), private networks
(`10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`), `100.64.0.0/10`, which VPNs
such as Tailscale use, link-local addresses, the addresses where clouds hand out
a server's keys (`169.254.169.254` and others), their IPv6 counterparts, port 25,
and the machine's own public address where none of its websites answers (see
below). What needs one of them stops working until you name it:

| The application calls | Set |
| --- | --- |
| a database, a cache or a helper program on the same machine | `CELLOBJECTS_EGRESS_ALLOW=localhost:5432`, or `127.0.0.1:5432`: the host as the application writes it |
| one on the private network | `CELLOBJECTS_EGRESS_ALLOW=10.0.0.5:5432`, or `db.internal:5432` |
| an S3 store of your own on the private network, as an R2 bucket | `CELLOBJECTS_EGRESS_ALLOW=10.0.0.6:9000`, or `s3.internal:9000` if that is its endpoint |
| another service at the machine's own public address, such as a second Matrix homeserver at port 8448 | `CELLOBJECTS_EGRESS_ALLOW=matrix.example.com:8448` |
| a whole network, on every port but 25 | `CELLOBJECTS_EGRESS_ALLOW=100.64.0.0/10` |
| a mail server on port 25, with `connect()` | `CELLOBJECTS_EGRESS_ALLOW=mail.example.com:25` |
| the internet, from a server that reaches it only through `HTTP_PROXY`, `HTTPS_PROXY` or `ALL_PROXY` | No entry does this. Only `CELLOBJECTS_EGRESS=open` uses the proxy, for `fetch()` alone, and it opens everything else too |

Commas separate several entries. `address:port` and `name:port` open what the
application itself writes in the same words, for every way out: `10.0.0.5:5432`
does not open the name `db.internal`, nor the other way round. A name is open
wherever it leads, so list only names that you control. A public site needs no
entry. A redirect inside the listed service is followed. A redirect of another
site is judged as if the entry were not there, so it does not lead inside;
`http` and `https` are two sites. A request that goes through a service binding
or a Durable Object is a new request at each redirect, so there the entry counts
again. An address or a network without a port is open to every redirect as well,
and to names that lead there. An entry is open to the whole application, so if
it fetches addresses that its visitors give it, a visitor can use the entry too.

The call fails with a text that names the settings, such as `egress policy
refused 10.0.0.5: private addresses are blocked; CELLOBJECTS_EGRESS=public, and
CELLOBJECTS_EGRESS_ALLOW does not name it`. The node logs `worker egress
refused` with the entry to add. It advises none for a redirect, nor for a
link-local address or another one where a cloud hands out the server's keys. A
redirect behind a service binding or a Durable Object looks like a request of
the application's own, so read the address before you open it. At start the node
logs its rule, and warns when a proxy is set that `fetch()` does not use.

The address of a visitor, `CF-Connecting-IP` and `X-Real-IP`, stays with the
application: neither `fetch()` nor an outbound WebSocket sends these headers on.
An application whose backend needs the address writes it into another header.
`X-Forwarded-For` is sent on as it came, and a proxy in front of the node writes
the visitor there: an application that passes requests to other people's servers
takes it out.

`CELLOBJECTS_EGRESS=open` lets the application, and everybody who can make it
fetch an address, reach whatever the server can reach: databases, admin pages,
other nodes, and the address where a cloud hands out the keys of the
server's role. `cellobjects dev` is open, because an application under
development calls `localhost` all the time; run `CELLOBJECTS_EGRESS=public
cellobjects dev` to try the rule. A proxy looks names up itself, so with one the
proxy has to refuse what lies inside, the node's internal listener included.

Two things to know in both modes:

- **Internal listeners.** An application never reaches the internal listener of
  its own node, and no entry opens it. The node does not know the listeners of
  other nodes. Where they are on a loopback or private address, as they should
  be, the default closes them with everything else there. `open` mode opens them,
  and so does an entry that covers them, also those of other nodes on the same
  machine. Set [an operator token](#require-an-operator-token) as well.
- **The machine's own public address.** A connection from the machine to its own
  address never leaves it, so no firewall sees it: a database that listens on all
  addresses (`0.0.0.0`) behind a firewall would answer the application. The
  default therefore opens this address only at ports 80 and 443 and at the port
  of the node's own public listener, so that an application can call its own
  website. Every other port needs an entry, also those of several homeservers on
  one machine that talk to each other at port 8448. If the website's name leads
  to a private address on this machine, as `/etc/hosts` often says, list it. The
  node knows only the addresses that the machine itself has. If a router or a
  cloud gives it a public address from outside, as with a virtual machine or a
  container behind NAT, the node cannot tell, and your router decides whether
  such a connection arrives. `open` mode opens this address too. A systemd unit
  that sets `RestrictAddressFamilies=` has to name `AF_NETLINK`, or the node does
  not learn the machine's addresses; it warns about that at start. Bind to
  `127.0.0.1` what is not for the public.

## What a visitor reads of an error

A request that fails inside gives its visitor a fixed sentence and a number:
`Worker failed (request_id 5f0c…)`. The error's own words may name an address, a
path or a key, so they go to the log, on a line with the same `request_id`. Ask
the visitor for the number, and look it up. A node that is full or stopping
refuses a request without one.

`cellobjects dev` shows the words in the browser, because its visitor is the
developer. An application that writes an error into its own answer decides for
itself what it shows.

## What the log, the trace and a terminal show

A log line and a trace line are made in one place each, and that place decides
what of a text is shown. Who writes a new line need not remember it.

- **A record of the log is one line.** An application, or a visitor through it,
  chooses the words of an error. In the value of a field a line break is written
  `\n`, and so is every other character that a terminal obeys (`\u{1b}`).
  Nobody can write a record there that looks like the node's. A `console.log` of
  several lines keeps them where the node runs one script, and all but the first
  begin with a tab.
- **A command prints a stored text and does not let the terminal obey it.** A key
  or a name with a line break, a colour code or a mark that turns the text's
  direction around is shown with its escape, on one line. The exact bytes come from
  `--json`, `kv get`, `r2 get` and `kv bulk get`.
- **An address has no secrets.** What stands before the `@`, every value after
  the `?` and everything after the `#` reads `[redacted]`:
  `https://[redacted]@api.example/v1?key=[redacted]`. Of an address that the
  application calls with `fetch()`, an error names scheme, host and port, and so
  does the trace, unless `CELLOBJECTS_TRACE` asks for `egress` or `all`: then it
  shows the path and the names in the query too.
- **Not hidden:** what an application writes with `console.log`, a secret in the
  path of a visitor's address, and one that an application's error names in its
  own words. Nobody can recognise those. Nor does the node see an address whose
  form it cannot tell: one with a space in its query, from the space on; one
  without a scheme, such as `user:password@tcp(db:3306)/name` of Go's MySQL
  driver; a password that begins with digits and has a slash in it, which reads
  like a port and a path; and, in the log, a query that is percent-encoded
  (`%3Fkey=…`), which the trace decodes. Treat the log and the trace as private.

## Say whether a proxy stands in front

A visitor writes his own headers. So the node believes none of them about who he
is, and decides once, before anything else looks at the request:

| Question | What the application reads |
|---|---|
| Who asks? | `CF-Connecting-IP`, and the same in `X-Real-IP`: always one address, as on Cloudflare |
| For which site? | the `Host` header, and the same name in `request.url` |
| For which address? | the path and the query of `request.url`; the path begins with `/` |

By default the visitor is whoever holds the connection. If a proxy stands in
front, that is the proxy, the same for everybody, and a limit for each visitor
is then one limit for all. The node cannot know it, but it sees when a request
names another visitor in a header that proxies write, and says so in its log
once, with both addresses (`forwarded_headers_ignored`). A visitor can write such
a header himself: if no proxy stands in front, the line means nothing.

Set `--trust-forwarded-headers` or `CELLOBJECTS_TRUST_FORWARDED_HEADERS=1` only
when nobody can reach the node but through a proxy that writes all three of
these headers itself:

| Header | What the node takes from it |
|---|---|
| `X-Forwarded-For` | the last address in the last line: the visitor. The only place where the node looks for him |
| `X-Forwarded-Host` | the last value: the host in `request.url` |
| `X-Forwarded-Proto` | the last value: `http` or `https` in `request.url` |

The last value is what the nearest proxy wrote; what is before it may be the
visitor's word. In Caddy and in nginx:

```
header_up X-Forwarded-For {client_ip}              # Caddy, in reverse_proxy
proxy_set_header X-Forwarded-For $remote_addr;     # nginx
proxy_set_header X-Forwarded-Host $host;
proxy_set_header X-Forwarded-Proto $scheme;
```

Caddy writes the other two by itself. nginx writes none of the three unless it is
told to, and passes on what the visitor wrote. If one more proxy stands in front
of yours, such as Cloudflare, yours must know its addresses (`trusted_proxies` in
Caddy, `set_real_ip_from` in nginx), or everybody has the address of that one.

**A proxy that wrote the visitor into `CF-Connecting-IP` or `X-Real-IP` must write
him into `X-Forwarded-For`.** What comes in those two is never believed: most
proxies pass on what the visitor wrote there. If one of them names somebody else
than the application reads, the log says so once, with both addresses
(`visitor_named_elsewhere`).

`CF-IPCountry` reaches the application only when forwarded headers are trusted,
and only Cloudflare writes it. If Cloudflare does not stand in front of your
proxy, the proxy must remove it, or the visitor chooses his country:

```
header_up -CF-IPCountry                            # Caddy, in reverse_proxy
proxy_set_header CF-IPCountry "";                  # nginx
```

These headers name a visitor too, on Cloudflare. Nobody here can vouch for them,
so a request never brings them to the application: `CF-Connecting-IPv6`,
`CF-Pseudo-IPv4`, `True-Client-IP` and `Cf-Access-Authenticated-User-Email`. Behind
Cloudflare Access, check the signed `Cf-Access-Jwt-Assertion`. `X-Forwarded-For`
arrives as it came and proves nothing. A Worker that calls another application at
its public address is a visitor there: what it writes into these headers is
replaced or dropped too. Send it in a header of your own, or call through a
service binding, which does not pass this door.

`cellobjects dev` believes forwarded headers: whoever asks there is you, or a
tunnel of yours. So `curl -H "CF-IPCountry: BR"` shows you your page for Brazil.

The name of the site chooses the application on a node with several, and it is
the one that the application reads. In a request with a whole address
(`GET http://site/path`) it is the name in the address, and the `Host` line does
not count, as the standard says (RFC 9112, 3.2.2). `X-Forwarded-Host` never
chooses the application. `request.url` takes a hostname, an IPv4 address or an
IPv6 address in brackets, with or without a port, and says `cellobjects.local`
in place of anything else.

The name is still the visitor's choice. Do not decide by an unchecked name what
somebody may do. Use a trusted proxy, or compare the name with a list in the
Worker.

What nobody here can serve is refused before anything looks at it: an address
longer than 16 KiB (414), one that is not UTF-8 (400), and any method but `GET`,
`HEAD`, `POST`, `PUT`, `DELETE`, `PATCH` and `OPTIONS` (501).

## Limit request bodies

The public listener and `/do/<ID>` limit a request body to 1 GiB by default.
Set `CELLOBJECTS_MAX_REQUEST_BODY_BYTES` to a smaller positive value to lower it.
cellobjects returns 413 for a declared oversized body and when a Worker reads past
the limit.

For a method other than `GET` or `HEAD`, `/do/<ID>` streams a body of unknown
length or of at least 1 MiB. It collects a smaller body before dispatch.

## Limit what visitors hold

The node bounds the connections of all visitors together
([Waiting](limitations.md#waiting)). It does not look at addresses, because
behind a proxy every visitor has the proxy's. One address that opens thousands
of connections takes places from others: limit connections for each address in
the proxy or the firewall in front of the public listener.

## Protect the fleet bucket

The fleet bucket is the root of authority. It stores the deployments, the cell
state, the ownership and node leases, and the shared peer-authentication
secret. A holder of the bucket credentials controls the fleet. Give each
credential access to one fleet bucket only, and rotate it after a suspected
disclosure.

Whoever holds these credentials can also read what every object has stored.
`cellobjects cell show` makes that easy; it needs no node and leaves no line in
the node's log. The database files that it opens were made by the application. It
gives SQLite no other file and no write access, but it runs as you, with your
environment. A service that opens the objects of applications it does not trust
should start it as a user without other rights, with a memory limit and an
environment that has only the bucket's settings.

### Keep the bucket credentials out of the engine

The node holds the bucket credentials, the operator token and the keys of remote
R2 buckets in its environment. The engine, which runs the application code,
gets only the variables it reads (`enginehost.Environment`), so
none of these is in the engine's environment.

On Linux the node also makes itself non-dumpable at start
(`prctl(PR_SET_DUMPABLE, 0)`). Its `/proc/<pid>/environ`, `fd` and `mem` then
belong to root, so a process of the same user, an engine whose code escaped V8
included, cannot read the node's environment or memory. What stays readable:
`stat`, `statm`, `status` and the task list, which the node's own memory
sampler and tools such as `ps` use. The cost:

- the node leaves no core dump;
- reading its environment (`/proc/<pid>/environ`) or attaching a debugger needs
  root or `CAP_SYS_PTRACE`.

The engine itself stays dumpable, and the files its user can read (the dev
store, `~/.aws`, the node's state directory) stay readable to it: the
engine has no sandbox of its own yet.

## Published faults in what we build with

Whoever makes a release first compares the libraries of both Go programs and the
crates of the engine with the public lists of faults. Five parts are in no such
list, and have to be looked up by hand:

- V8, in the security notes of the stable Chrome releases. The version is that of
  the crate `v8` in `Cargo.lock`.
- SQLite in the engine, on <https://sqlite.org/cves.html>. The version is in
  `third_party/libsqlite3-sys/sqlite3/sqlite3.c`.
- The second SQLite, translated to Go, in both programs. The explorer opens the
  database files of applications with it. It is on the same page of SQLite, and the
  release notes of `modernc.org/sqlite` say which SQLite a version in `go/go.mod` is.
- Pyodide, which every Python Worker runs on, with its CPython and its libraries. The
  version is in `go/internal/deploy/pythonruntime.go`.
- JavaScript that we copied, such as `readable-stream` in
  `crates/engine/runtime/js/node_stream.js`, in its own project.

## Cell ownership

Each cell is a SQLite database with one writer. An ownership epoch fences each
cell, so a node that loses its lease cannot modify the current state. This
fencing protects storage consistency. It does not isolate hostile
applications. See [what cellobjects guarantees](guarantees.md) and
[limitations](limitations.md).
