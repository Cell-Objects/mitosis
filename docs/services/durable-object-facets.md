# Durable Object Facets

A facet is a child object inside a Durable Object, with a SQLite database of
its own. The object starts it from a class of the application, or from one that a
[Worker Loader](dynamic-workers.md) provides: code that a model or a user wrote gets
durable storage without a Durable Object namespace. The object calls it like another
object, and can stop it or delete it with all its data. Read the
[Cloudflare Durable Object Facets documentation](https://developers.cloudflare.com/dynamic-workers/usage/durable-object-facets/)
for the standard API.

## Example

```js
import { DurableObject } from "cloudflare:workers";

export class Cart extends DurableObject {
  add(item) {
    this.ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS items (name TEXT)");
    this.ctx.storage.sql.exec("INSERT INTO items VALUES (?)", item);
    return this.ctx.storage.sql.exec("SELECT count(*) AS n FROM items").one().n;
  }
}

export class Room extends DurableObject {
  addFor(user, item) {
    const cart = this.ctx.facets.get(user, () => ({ class: this.ctx.exports.Cart }));
    return cart.add(item);
  }
  forget(user) {
    this.ctx.facets.delete(user);
  }
}
```

The [facets example](../../examples/facets) takes the class from a Worker Loader.

## API

- `ctx.facets.get(name, callback)` returns a stub for the named facet. The
  callback returns `{ class, id }`, and cellobjects runs it only to start the facet.
- `ctx.exports.App` supplies the `class`. It may be a class with a storage migration
  too, with a binding or without one; its facets have nothing to do with the objects
  of that class.
- `ctx.exports.App({ props })` creates a class handle with startup properties.
- `ctx.facets.abort(name, reason)` stops a facet and keeps its database.
- `ctx.facets.delete(name)` stops a facet and removes its database.
- `ctx.storage.deleteAll()` deletes the facets of the object too.
- The stub answers `fetch()` and the RPC methods of the class.

## A facet is a part of its root object

A facet is not a cell. It has no ownership record and no fencing epoch of its
own, and it uses those of the root cell, which the
[Durable Objects page](durable-objects.md#ownership-and-the-single-threaded-model)
describes.

A facet runs on the owner node of the root cell. An eviction, a reset, and a
move take the root object and its facets as one group, and the startup
callback runs again at the next call.

As in workerd, a facet write commits in the database of the facet, so a
rollback of a root transaction does not undo a facet call inside it. A facet
and its root object therefore never commit atomically: after a crash a facet may
remember a call that its root object has forgotten. What was confirmed to
somebody outside is there in both. cellobjects holds the reply of a facet call,
and all that a facet sends, until the writes of the facet and those of its root
object that it depends on are safe. If a write of the facet cannot be saved, what
waited for it does not leave. A facet whose own `fetch()` or call waited is then
reset before its code hears of it: the next call finds a new instance, which
reads what was saved before. The root object goes on.

## Starting and addressing a facet

`ctx.facets.get(name, callback)` returns a stub, and cellobjects runs the callback
only when the facet is not already running. The callback returns a `class` and
an optional `id`. A facet runs in the isolate of its root object. If the callback
throws, the next call tries again with the newest callback.

`id` sets `ctx.id` in the facet. A `DurableObjectId` keeps its name, a string
ID stays a string, and an omitted ID inherits the parent ID and its name.

`ctx.exports.App({ props })` creates a class handle with startup properties.
The call copies the properties, so a later change to the object does not
reach `ctx.props`. The properties must support structured cloning. A
loopback class without properties supplies an empty object.

- The name alone selects the database, so a changed `id` still reaches the
  stored data. A name has a limit of 256 bytes.
- A facet can start facets of its own, to a total depth of 4 that counts the
  root object.
- `ctx.facets.abort(name, reason)` stops a facet and keeps its database. A
  call on the stopped stub throws the reason.
- `ctx.facets.delete(name)` stops the facet and removes its database and the
  database of every facet below it. The same name can be used again at once, and
  starts empty.
- A function, an `RpcTarget` or a stub can be an argument of a call. A facet can
  call its root object through one, and may keep it for later.
- The end of the root object, by a reset too, ends its facets. The end of a facet
  does not end its root object.

No name reaches a facet from outside its root object, so external traffic
must go through the supervisor. Use a separate Durable Object, addressed with
[`idFromName()`](durable-objects.md#identity-and-addressing), when children
must run on different nodes.

## Differences from Cloudflare

- Each facet has a separate SQLite database, which cellobjects replicates as a
  separate stream under the bucket prefix of the root Durable Object.
- A facet cannot set an alarm. `storage.setAlarm()` throws inside a facet, so
  the root object must hold the schedule.
- A facet cannot accept or open a WebSocket. The root object can, and can call the
  facet for each message.
- A facet whose class comes from a [Worker Loader](dynamic-workers.md) runs in the
  isolate of the loaded Worker. A call cannot give it a function, an `RpcTarget` or
  a stub there, and gets none back.
- A facet cannot be created or deleted while a storage transaction of its parent is
  open, or while the rows of an SQL write have not all been read. workerd allows
  it, and does not undo it with the transaction. A facet that exists can be called there.
- An idle facet stays open until its root object leaves the node; Cloudflare closes
  it after some seconds. So there is a limit of 1,000 *open* facets for an object and
  4,000 for an engine. A delete makes room, an abort does not.
- A facet stub is not awaitable, and a pipelined property path is unavailable,
  so a call must name one method.
- The `clone()` method is unavailable.

The [Cloudflare compatibility](../cloudflare-compat.md#services)
page lists the runtime APIs and the unsupported services.
