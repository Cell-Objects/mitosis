# Moving from celld

**Not with data yet.** This version does not find the alarms that celld or
`rust-final` wrote: an object that sleeps would miss its alarm until something
opens it. Use this version for a new fleet, and stay on `rust-final` for a
bucket that has data. We are planning a tool that carries the alarms over.

- Settings are `CELLOBJECTS_*`, but celld's `CELLD_*` names keep working:
  cellobjects reads each `CELLD_<NAME>` as `CELLOBJECTS_<NAME>` and says so
  once at start. The same setting under both names with two different
  values stops it at start.
- Do not mix celld and cellobjects nodes in one fleet: nodes connect to each
  other under the new names.
- Health checks: cellobjects answers at `/.well-known/cellobjects/health`,
  and at celld's `/.well-known/celld/health` too, so a check written for
  celld keeps working. The overload header is now `x-cellobjects-overload`.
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
