# Workflows

A Workflow is a durable function that runs as a named sequence of steps,
sleeps, and events. cellobjects runs each instance as a cell. Read the
[Cloudflare Workflows documentation](https://developers.cloudflare.com/workflows/build/workers-api/)
for the API.

## Example

The [Workflow example](../../examples/workflow) fetches a document and stores
the result of a durable step.

## API

- A class extends `WorkflowEntrypoint` and implements `run(event, step)`.
  `event.payload` holds the parameters, and the return value becomes the
  `output` field of `status()`.
- `step.do(name, callback)` runs a durable step, and it retries the callback on
  failure.
- `step.sleep(name, duration)` and `step.sleepUntil(name, timestamp)` stop the
  instance until a deadline.
- `step.waitForEvent(name, options)` stops the instance until a matching event.
- `env.MY_WORKFLOW.create()`, `createBatch()`, and `get(id)` return an
  instance. `deleteBatch()` deletes several instances.
- An instance has `status()`, `sendEvent()`, `pause()`, `resume()`,
  `restart()`, `terminate()`, and `delete()`.
- `ctx.exports.MyWorkflow` is the same binding under the name of its class.
- Inside a workflow, `this.ctx.exports` has the exports of the script, for example to
  give a [Dynamic Worker](dynamic-workers.md) a tool of the application.

## Replay

Each time an instance makes progress, cellobjects calls `run()` again from the first
line. A finished step returns its stored result and does not run its callback
again. All code outside a step callback therefore runs again on every replay.
Put each subrequest, each side effect, and each value that must stay stable
inside a `step.do()` callback, as the
[rules of Workflows](https://developers.cloudflare.com/workflows/build/rules-of-workflows/)
require.

A step is known by its kind, its name, and its number among the steps of that kind
and name. A new version of the application that gives a finished step another name
runs it again. `restart()` runs every step again, or with `from` that step and those
after it, and it drops the events that no step has taken.

A step that starts and leaves no result was cut: its node lost power, its
engine died, the node was stopped, the node could not reach the bucket for
longer than its lease and ended itself, or a deployment could not wait for the
step. That is a failed attempt, as on Cloudflare. The step's retries decide
whether it runs again, so a callback must tolerate a second attempt. With
`limit: 0` it does not run again: if it is cut, the instance fails with
`WorkflowInternalError`. That error means "unknown". The service that the step
called may have heard it or not, so ask that service before you try again.

A call from a step to another object can fail because the node of that object stops.
Such an error has `durableObjectReset` or `retryable`, and it is no answer. Do not save
it as one: let it out of the step, and the step's retries call again.

There is one case in which a step with `limit: 0` runs again all the same. With
`CELLOBJECTS_DURABILITY=fleet`, the default, the newest writes are for a moment only
on the owner's disk and on those of its followers. If all of them fail together, and
no follower comes back in time, these writes are given up
([guarantees](../guarantees.md#the-takeover-recovery-gate)). A step that had just
begun then runs again, and an event that was accepted just before is lost. If a
payment must not be asked for twice even then, set `CELLOBJECTS_DURABILITY=bucket`,
or give the payment service a key of its own by which it knows a repeated request,
such as the instance's id.

An instance that ends with an error writes one line to the application's
console: `Workflow <name>, instance <id>, failed: <error>`.

## Parallel branches

Branches that `run()` starts together, as with `Promise.all()`, do not wait for
each other. While a step runs in one branch, a sleep, a retry, or an event that
is due in another branch goes on in the same run. When several branches wait for
the same type of event, the one that began to wait first gets the next event. If
no step runs, a new run takes the event, and the branch that `run()` reaches
first gets it. Give each branch a type of its own if that matters.

A step begins beside another one only while its `timeout` still fits into the
run. With the default of 10 minutes, that is in the first 4.5 minutes of a run.
So give short steps beside a long one a short `timeout`.

Within one run, a `Promise.race()` is decided once. A later run finds the
finished steps in the ledger and can decide the race differently. Put a race of
plain functions into one `step.do()`, as Cloudflare advises. A race of steps
cannot stand inside a step, so store its winner in a step right after it:

```js
const first = await Promise.race([
  step.do("pay", () => pay(order)),
  step.sleep("patience", "1 minute").then(() => "late"),
]);
const winner = await step.do("winner", async () => first);
```

The loser of a race of steps goes on waiting. From then on every `await` in
`run()` must be a step, until the loser has ended too: at an `await` of anything
else, such as a `fetch()` between two steps, nothing but the loser is left, so
the run ends, and the next one comes when the loser's time is over. Above that is
a minute later; with a sleep of one day it is a day.

Give the steps of parallel branches names of their own. Steps with one name are
counted in the order in which `run()` comes to them, and in a later run that can
be another branch first: they would get each other's results.

## Time

One run of an instance lasts at most 15 minutes (`CELLOBJECTS_ALARM_RUN_S`),
and it goes on in as many runs as it needs. A run ends between two steps, when
the next step's `timeout` no longer fits into it, so a step is not cut in the
middle. One attempt of a step can last 14.5 minutes, or 13 if other steps came
before it in the run. A longer `timeout` is allowed, but the attempt fails there,
with an error that names the setting.

Each step has the Worker's CPU limit for itself. Parallel steps share it. When
they go past it together, all of them are cut, and a step that was cut twice
gets its next attempt alone. Until that attempt is over, no other step begins.

A callback that goes on after its `timeout` ends with the run at the latest. The
next attempt of its step waits for that end, so two attempts never overlap.

Everything that `run()` started ends with the run, also work that a step did not
wait for. Work given to `ctx.waitUntil()` gets up to 30 seconds more, and the
next run waits for it: a `step.sleep()` of one second can then last 30, and an
event is read so much later. `terminate()` and `restart()` do not wait.

Code outside the steps runs again in every run and counts against its 15
minutes. An instance whose code is cut there again and again fails after more
than six runs and ten minutes. Put long work into a step.

A deployment waits for a step that runs, for up to 60 seconds
(`CELLOBJECTS_DEPLOY_MAX_AGE_S`), and the new version does the next step. A step
that still runs after that time is cut. A node does this to 128 objects at a
time (`CELLOBJECTS_RELEASES`). If more are busy, the last ones get their turn
later, and a step that runs then is cut at once. If somebody asks for the
instance at the moment when its step ends, the old version can do one step more.

Meanwhile `status()`, `sendEvent()`, and `terminate()` of this instance are
answered as always. Only in the last 10 of the 60 seconds they wait. So a step
must not call its own instance: in those seconds it would wait for itself until
it is cut.

A deployment that drops or renames one workflow ends its waiting instances with
an error when they wake.

`run()` can await work that is not a step, but a replay cannot resume that
await. cellobjects fails the instance when such work keeps `run()` pending for 60
seconds while no step runs or waits. When another branch sleeps or waits and no
step runs, the run ends at once, and the work begins again with the next run.

## Sleeps, events, and retries

`step.waitForEvent()` times out after 24 hours by default. An event that
arrives before the instance reaches its wait step is buffered. A sleep, a wait,
and a pending retry each store their deadline, so a crash or a slow replay
cannot move the deadline. `status()` reports `waiting` for all three.

An instance that has ended leaves memory when nobody has asked for it for 10
seconds, whatever `CELLOBJECTS_IDLE_EVICT_S` says. So does a waiting instance
whose next deadline is further away than the near-alarm residency window. That
window is one hour, and `CELLOBJECTS_ALARM_RESIDENT_MS` changes it. A waiting
instance with a nearer deadline stays in memory while the node has room.

Only four objects of a node leave memory at the same time, those that nobody uses
and those that make room included: an application that finishes more instances per
second than can leave still fills the memory. A caller that asks for `status()` less
often than every 10 seconds starts the instance anew each time.

`step.do()` uses the Cloudflare retry defaults when the call supplies no
`retries` object: 5 retries, a delay of 10 seconds, exponential backoff, and a
timeout of 10 minutes for one attempt. With `retries` but without `backoff`, the
delays double too. A `delay` function has 5 seconds to answer.

cellobjects sets no limit on the number of concurrent instances. Fleet memory and the
resident-cell cap bound it.

## Differences from Cloudflare

- cellobjects retains a finished instance for 7 days by default. Each duration in the
  `retention` option can be at most 30 days.
- One attempt of a step ends after 14.5 minutes.
- A class runs one workflow. For two workflows with the same code, export a second
  class that extends the first.
- Workflows of several applications on one shared engine (`--dedicated-apps`) are
  refused.
- A step cannot start another step inside its callback: the outer one fails with an
  error that says so.
- A result that is an object of a class arrives as its fields, without methods and
  without private fields. An error that `run()` catches from a step keeps its name and
  message, and nothing else: no `code`, no `cause`, and `instanceof` knows only the
  kinds that JavaScript has. Both are so in every run, because the code gets what was
  written down.
- `locationHint` accepts the Cloudflare values, but fleet ownership selects the
  cell location.
- Non-step work cannot remain pending for more than 60 seconds. While another
  branch sleeps or waits for an event, it is not waited for at all (see
  [Parallel branches](#parallel-branches)).
- A step result, an event payload, and the workflow parameters each have a
  1 MiB limit.
- An instance has at most 10,000 steps. Sleeps do not count, and Cloudflare's setting
  for more is not there. It saves at most 1 GB. An instance that passes one of the two
  ends as `errored`, and its code cannot catch that.
- At most 10,000 events can wait for a step that takes them. While the instance has
  more than 500 MB, only one of each type can wait, and 100 together. Past that `sendEvent()` throws to the sender, and
  the instance lives on. Cloudflare documents no number for this.
- Rollback, a sensitive step result, and a `ReadableStream` step result are
  unavailable.
- A `workflows` entry cannot carry `schedules`, `limits`, or a `script_name`
  that names another script.
- The Workflows REST API and the `wrangler workflows` commands are
  unavailable. Drive an instance through the binding.

The [Cloudflare compatibility](../cloudflare-compat.md#services) page lists
the runtime APIs and the unsupported services.
