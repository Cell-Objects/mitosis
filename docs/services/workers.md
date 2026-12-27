# Workers

A Worker is a stateless request handler that uses the
[Cloudflare Workers API](https://developers.cloudflare.com/workers/runtime-apis/).
cellobjects runs the deployment in a V8 isolate on every node of the fleet.

## Example

The [hello example](../../examples/hello) returns a text response from a
`fetch` handler.

## API

- `fetch(request, env, ctx)` is the default export. It receives the inbound
  `Request` and returns a `Response`.
- `scheduled` handles a Cron Trigger, and `queue` handles a Queues consumer.
- `env` holds the bindings that the Wrangler configuration declares.
- `ctx.waitUntil(promise)` keeps the isolate alive for the promise after the
  response goes to the client, and also when the handler throws. A method that another Worker calls answers its
  caller first too, and its work goes on. A server that stops waits for the work
  behind a `fetch()` that is answered, or whose client left, for 25 seconds at most
  together with the requests that are open. It does not wait for an answer that is
  still being streamed, nor does `cellobjects dev` wait for such work.
- An upload whose body the Worker makes itself lasts no longer than its request.
  If the Worker answers before the body is whole, the other server sees a broken
  connection: wait for the `fetch()`, or give it to `ctx.waitUntil()`. A Worker
  that returns the answer to that very upload need not: the upload goes on until
  the answer is over.

Read the
[handlers documentation](https://developers.cloudflare.com/workers/runtime-apis/handlers/)
for the complete list.

## The request path

cellobjects serves plain HTTP, so an ingress proxy must terminate TLS. A load
balancer can send a request to any node, because every node holds the current
deployment. That node runs the handler, and it forwards a binding call to the
node that owns the cell. An R2 binding reads and writes the fleet bucket
directly.

![An ingress terminates TLS and sends a request to any cellobjects node, which runs the Worker in a V8 isolate, while a binding call goes to the node that owns the cell or to the fleet bucket](workers-flow.svg)

Each export of the main module must be a handler object or a class, as in
workerd, so a main module that exports a string or a number fails to start.

cellobjects runs many requests in one isolate and retires isolates at any time, so
a Worker must keep its state in a binding, not in module scope.

## Differences from Cloudflare

- cellobjects does not manage a custom domain or terminate TLS.
- `ctx.passThroughOnException()` has no effect, because cellobjects has no CDN.
- A service binding's `props` must be a JSON object; a deploy refuses any other
  JSON value. The keys of `ctx.props` arrive in sorted order, not in the order
  of the configuration (the configuration is read with Go's `encoding/json`, and
  celld sorted them too).
- A visitor's `Host` stays with the visitor's request. When the Worker passes
  that request on to a backend, for example with `fetch(new Request(backend,
  request))`, the backend reads its own name in `Host`, however the Worker copied
  the headers. The usual way to tell the backend which name the visitor asked
  for is `X-Forwarded-Host`. Another `Host` that the Worker writes itself is
  sent with `fetch()`, also by a Durable Object or another script that got the
  request from the Worker. An outbound WebSocket always carries the name in its
  URL.
- `CF-Connecting-IP` and `X-Real-IP`, the visitor's address, do not leave with a
  `fetch()` or an outbound WebSocket: a Worker that passes a request on would tell
  other people's servers who its visitors are, and Cloudflare answers a request
  that brings the first with error 1000. To tell your own backend, write the
  address into another header: `headers.set("x-forwarded-for",
  request.headers.get("cf-connecting-ip"))`.
- The `cf` of a `fetch()` to another script travels as JSON: a `Date` in it
  arrives there as a string.
- Props given to `ctx.exports.X({ props })` are copied when the stub is made,
  and what Cloudflare refuses there throws `DataCloneError`. A service binding
  among them is allowed but not copied yet.
- A Worker may call itself, through a service binding to its own script or
  `ctx.exports`, and another script of the application through a
  [service binding](service-bindings.md): at most 32 calls inside one another,
  and one such call may lead to at most 1,000 more in a minute. The next one
  throws. The calls that the request makes itself do not count there. Calls that
  leave the isolate (to another script, or from loaded code to a tool) have one
  limit more: 256 at once for the whole request, so send a long list in parts.
  With `limits.subrequests` all of them count like other calls.
- cellobjects does not supply a Workers AI binding. The process rejects
  `CELLOBJECTS_AI_BINDING` and `CELLOBJECTS_AI_URL`, and a deployment rejects an `ai`
  declaration.

The [Cloudflare compatibility](../cloudflare-compat.md#services) page lists the
runtime APIs and the unsupported services.
