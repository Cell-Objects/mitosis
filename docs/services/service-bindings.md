# Service bindings

With a service binding a Worker calls another Worker of the same application,
without the network in between: `await env.MAILER.fetch(request)`, or a method,
`await env.POST.send(letter)`. Read the
[Cloudflare service bindings documentation](https://developers.cloudflare.com/workers/runtime-apis/bindings/service-bindings/)
for the API.

## Example

`shop` answers the visitors, and `mailer` writes its mail. Each has a Wrangler
project of its own.

```jsonc
// shop/wrangler.jsonc
{
  "name": "shop",
  "main": "index.js",
  "compatibility_date": "2026-08-18",
  "services": [
    { "binding": "MAILER", "service": "mailer" },
    { "binding": "POST", "service": "mailer", "entrypoint": "Post", "props": { "sender": "shop" } }
  ]
}
```

```jsonc
// mailer/wrangler.jsonc
{
  "name": "mailer",
  "main": "index.js",
  "compatibility_date": "2026-08-18",
  "durable_objects": { "bindings": [{ "name": "BOX", "class_name": "Box" }] },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Box"] }]
}
```

```js
// mailer/index.js
import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";

export class Box extends DurableObject {
  async add(letter) {
    await this.ctx.storage.put(crypto.randomUUID(), letter);
  }
}

export class Post extends WorkerEntrypoint {
  async send(letter) {
    await this.env.BOX.getByName("out").add(`${letter}, from ${this.ctx.props.sender}`);
    return "sent";
  }
}

export default {
  fetch(request) {
    return new Response("hello from mailer");
  },
};
```

```js
// shop/index.js
export default {
  async fetch(request, env) {
    await env.POST.send("a letter");
    return env.MAILER.fetch(request);
  },
};
```

## The first deploy

A script that another one binds goes first, because a deploy refuses a binding
to a script that is not there:

```sh
cellobjects deploy mailer --bucket "$CELLOBJECTS_BUCKET"
cellobjects deploy shop --primary --bucket "$CELLOBJECTS_BUCKET"
```

`--primary` makes `shop` the script that visitors reach. After that, deploy
either of them alone, in any order.

If two scripts bind each other, neither can go first with its bindings. Deploy
one of them without the binding, then the other, then the first one again with
it.

[An application of several scripts](../README.md#an-application-of-several-scripts)
says what `--primary`, `--rename`, `--replace` and `delete` do.

**Every script must build.** The nodes take the scripts of an application as one
set. If a new version of `mailer` does not build, the running nodes go on with
the set they have and log `deployment_adoption_failed`, and no newer version of
`shop` is taken either. A node that starts while the bucket names such a version
serves nothing. Repair the script, or deploy its last good code again. A script
that no other one binds can also be taken out with `cellobjects delete`.

**A script that another one binds cannot leave**, neither by `delete` nor by
`--replace`. Deploy the other one without the binding first.

On your own machine, `cellobjects dev shop mailer` runs both. The first is the
one that visitors reach.

## A script gets a new name

`mailer` becomes `post`, with `cellobjects deploy mailer --rename mailer` after the
change in its configuration. `shop` still says `"service": "mailer"`, and calls
`post`: nobody has to deploy `shop`.

That holds for the **first** name of a script, the one it was first deployed with.
If `post` becomes `letters` later, then `mailer` and `letters` find it, and `post`
finds nothing. While a script binds `post`, the second rename is refused: deploy
that script with `mailer` in its binding first.

Another script cannot get the name `mailer`, so a binding never begins to call
somebody else.

Some lines of the log, and the names of the cells that belong to the script, such as
those of its workflows (`__Workflow.mailer:…`), keep the first name. The line
`script_renamed`, at each start of a node and at each deploy, has both.

## API

- `env.B.fetch(request)` calls the default export of the script, or the class
  that `entrypoint` names. A deploy does not see whether the script has that
  export: if not, each call throws.
- The static files of the script come before its default export, by the same
  rules as for a visitor (`run_worker_first` too), and a script can have nothing
  but files. A call that a script makes to itself goes to its code at once.
- `env.B.method(...)` calls a method of a `WorkerEntrypoint`. Arguments and
  results are copied, dates, maps, bytes, errors and an `AbortSignal` among them.
  An object of a class of your own, or one without a prototype, throws a
  `DataCloneError`, as on Cloudflare: send `{ ...it }`.
  A function, a stub or a stream goes along only inside one script. To another
  script it throws a `DataCloneError`; Cloudflare passes them. Send a stream as
  the body of a `fetch()`.
- The body of a `fetch()` goes along while it is made. Read it before you answer:
  after the answer it is cut off, also in `waitUntil`, as on Cloudflare.
- `props` in the binding arrive as `ctx.props`. The script that is called can
  rely on them: only the configuration of the caller sets them.
- `remote` is accepted and has no effect. `environment` and unknown options are
  refused.

## What a call does

- The script that is called runs on the node of the caller, in an isolate of its
  own, with its own variables, secrets, objects, queues and static files
  (`env.ASSETS`), and its own `limits`.
- **From a Durable Object.** A call leaves an object only when what the object
  wrote before it is safe in the bucket, like every other call. If that cannot
  be proven, the call fails and the other script hears nothing.
- **When the caller gives up.** The signal of a `fetch()` ends the call, and
  `request.signal` fires in the script that is called. A method has no signal of
  its own: pass one as an argument.
- **When the script that is called takes over.** `ctx.waitUntil()` goes on after
  the answer. A node that stops does not wait for it, as with every plain Worker:
  what must not be lost belongs into a queue or an object.
- **During a deploy.** A request stays with the versions it began with, also in
  its calls to other scripts.
- **When the engine ends** in the middle of a call, the visitor gets an error,
  and nothing is called a second time.

## Limits

- Calls go at most 32 deep, one inside another. One call may lead to at most
  1,000 more beneath it in a minute. The next one throws. This ends two scripts
  that call each other without end.
  A loop that goes through an object on another node is not caught.
- A request and all calls beneath it have at most 256 calls to other scripts at
  once. Send a long list in parts.
- A call takes a place in the node's line beside that of its caller. A node that
  gets more visitors than it can serve refuses some of them after `shop` has begun
  its work.
- Only the primary script can have cron triggers.
- Two scripts cannot export a Durable Object class of one name, nor have a
  workflow of one name, and a script
  cannot bind an object or a workflow of another one (`script_name`). Let it call
  a method of that script instead.
- Do not send a WebSocket through a service binding. Only one that an object
  holds passes, and only if that object is open on the same node; every other one
  is refused, or carries nothing if the binding leads back to the same script.
  Let the primary script answer the upgrade.
- A call to `scheduled()` of another script is refused.
- All scripts of an application run in one engine process. A script that fills
  its memory loses its own isolate; the
  [limitations](../limitations.md) say what that means for the others.
- An application of several scripts does not run in the engine pool
  (`--dedicated-apps`).
