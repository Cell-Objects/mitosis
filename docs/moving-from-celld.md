# Moving from celld

**Not with data yet.** This version does not find the alarms that celld or
`rust-final` wrote: an object that sleeps would miss its alarm until something
opens it. Use this version for a new fleet, and stay on `rust-final` for a
bucket that has data. A node that starts on such a bucket warns of it in its log
and runs. We are planning a tool that carries the alarms over.

- Settings are `CELLOBJECTS_*`, but celld's `CELLD_*` names keep working:
  cellobjects reads each `CELLD_<NAME>` as `CELLOBJECTS_<NAME>` and says so
  once at start. The same setting under both names with two different
  values stops it at start.
- An application reaches public addresses only; under celld it reaches everything
  unless `CELLD_EGRESS=public` is set. If yours calls a database or a helper
  program on the same machine or the private network, name it in
  `CELLOBJECTS_EGRESS_ALLOW`, such as `127.0.0.1:5432`. An entry with a name,
  such as `db.internal:5432`, counts for `fetch()` too; under celld it counts for
  `connect()` and WebSockets only. Another service at the machine's own public
  address needs an entry as well, unless its port is 80 or 443. If the server reaches the
  internet only through `HTTP_PROXY`, set `CELLOBJECTS_EGRESS=open`. See
  [where an application may connect to](security.md#where-an-application-may-connect-to).
- Do not mix celld and cellobjects nodes in one fleet: nodes connect to each
  other under the new names.
- Health checks: cellobjects answers at `/.well-known/cellobjects/health`,
  and at celld's `/.well-known/celld/health` too, so a check written for
  celld keeps working. The overload header is now `x-cellobjects-overload`.
- A visitor whose Durable Object is full gets a 429 with `Retry-After`, where
  celld answers 503. The Worker's own call still reads the 503.
- A WebSocket handshake that finds no room gets a 503 or a 429 with `Retry-After`,
  like a plain request, where celld answers 500.
- `CF-Connecting-IP` and `X-Real-IP` are the visitor's address, written by the
  node. Behind a proxy, set `CELLOBJECTS_TRUST_FORWARDED_HEADERS=1`. A proxy that
  wrote the visitor into one of these two must write him into `X-Forwarded-For`
  now, or every visitor has the proxy's address. The log says so once
  (`visitor_named_elsewhere`); see
  [security](security.md#say-whether-a-proxy-stands-in-front).
- `CF-IPCountry` reaches the Worker only with that setting.
- `fetch(url, request)` sends the visitor's `Host`, `CF-Connecting-IP` and
  `X-Real-IP` to no other server. An application whose backend needs the
  visitor's address writes it into another header.
- cellobjects reads its configuration from `~/.config/cellobjects`, not
  `~/.config/celld`. `cellobjects dev` keeps its local state in
  `PROJECT/.cellobjects` and starts empty; celld's state stays in
  `PROJECT/.celld`.
- This version runs no containers, and does not touch the containers, Docker
  networks and network bridges that celld created. Remove them after the switch.
- The lines of the log carry the name `cellobjects`.
