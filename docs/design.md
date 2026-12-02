# Design decisions

Why the library's API looks the way it does. For how to use it, see [consuming.md](consuming.md), [events.md](events.md) and [position-stores.md](position-stores.md).

The examples use the fictional tables of an online store, described in [example-tables.md](example-tables.md).

## Engine vs. user choices

The library does what is the same in every project:

- connect to MariaDB as a replica;
- read the binlog and turn each changed row into an event;
- know where to start: from the saved position, or from the current moment when explicitly asked to;
- save the position at the end of each transaction;
- stop cleanly.

Everything else is the user's choice:

| What | How it looks in the library |
| --- | --- |
| Where to read from | `Host`, `Port`, `User`, `Password` and `ServerID` in `mariadb.Config` |
| Which tables and operations, and what to do with each event | routes registered with `consumer.On(table, op, handler)` |
| Where to keep progress | the `store.PositionStore` interface; when none is given, a local file |
| How to consume | continuous (`Run`) or periodic (`CatchUp`) |

## One package per database, and a generic `store`

| Package | Contents |
| --- | --- |
| `mariadb` | `Config`, `Event`, `Op`, `Handler`, `Consumer` |
| `store` | `Position`, `PositionStore`, `TableStore`, `File`, `Memory` |
| `store/storetest` | contract test for any `PositionStore` |

**A package per database.** In Go the package name shows up on every use, so it should say what it is: `mariadb.New`, `mariadb.Event`, `mariadb.Insert`. Everything that depends on MariaDB (GTID format, server setup, the replication protocol) lives in `mariadb`. Support for another database would be a sibling package (`mysql`, `postgres`) with the same shape, and users would switch by changing the import.

**MariaDB only, for now.** MariaDB and MySQL write GTIDs differently (`0-1-415` vs. `3E11FA47-...:1-415`) and need different server setup. Adding MySQL later is a new package, not a change to `mariadb`.

**`store` is separate.** Saving a position has nothing MariaDB-specific. Keeping it apart lets another database package reuse it, and lets someone write a store (Redis, a table...) without importing go-mysql. It follows the standard library's split between `database/sql`, for applications, and `database/sql/driver`, for driver authors. The dependency goes one way only: `mariadb` imports `store`, never the opposite.

## Routes: handlers per table and operation

Instead of one handler for everything, users register routes, like an HTTP router maps `path → handler`:

```go
func (c *Consumer) On(table string, op Op, h Handler)

type Handler func(ctx context.Context, e Event) error
```

**The table list comes from the routes, not from the config.** The same information is not written in two places, so there is no way to capture a table with no handler, or to have a handler for a table that is not captured.

**One row at a time.** That covers most cases, like publishing to a queue or updating a cache. Anyone who needs to group by transaction can, because all rows of a transaction share the same `GTID`.

**Operations are constants, not strings.** A typo in a string (`"CREATE"` instead of `"INSERT"`) would only show up at run time, or never. With `mariadb.Insert`, `Update`, `Delete` and `AllOps`, the compiler catches it.

**One operation per route, or all.** There is no "insert or update" combination. For the same handler to hear two operations, register two routes. Each route has a single meaning, and there is no second way to say the same thing.

**Every matching route is called, in registration order.** Stopping at the first match would make handlers silently stop being called.

**`On` does not return an error**, to keep registration short. Invalid routes are collected and reported together when `Run` or `CatchUp` starts, before connecting. Calling `On` while the consumer runs panics: it is a programming error, and the table list is built when connecting, so the new route would never receive events. The standard library's `http.ServeMux` follows the same idea.

## No batch delivery

There is no route that receives a list of events. Batches would break the main rule, which is simple today: when the handler returns `nil`, the event is processed, and at commit the position moves forward. With batches, events of a committed transaction could still be waiting, so the position would depend on queues of pending positions, timers for incomplete batches and extra shutdown rules.

Anyone grouping events on their own must only return `nil` once the data is safe at the destination. Returning `nil` and writing later moves the position forward before the write, and a crash in between loses those events.

## The position store is a provider

The library only knows the `store.PositionStore` interface. Each project keeps the position wherever it makes sense, with the client and settings it already has.

**Only `File` and `Memory` ship with the library.** Redis and table stores are examples in [position-stores.md](position-stores.md), ready to copy. That keeps the library free of dependencies beyond go-mysql: nobody downloads a Redis client just to use the consumer.

**The default is a local file named after the consumer.** Without a `PositionStore`, the position goes to `changezilla-position-<Name>.json`, so two consumers in the same directory do not share a file. The name cannot come from the `ServerID`, because a random `ServerID` changes on every start.

In a container without a volume, that file disappears on every deploy. Two safeguards keep this from becoming data loss: a warning is logged whenever the default is in use, and a consumer with no saved position fails instead of starting from "now" (next section).

## Without a saved position, the consumer fails

When there is no saved position, `Run` and `CatchUp` return `mariadb.ErrNoPosition` without reading anything. Having no position happens in two very different situations, and the library cannot tell them apart:

1. **First run:** expected, there is nothing to resume yet.
2. **Lost position:** a file vanished in a deploy, a Redis key was deleted, a path changed. Starting from "now" here would silently lose everything since the last position.

Failing turns case 2 into a visible error. For case 1, `StartFromCurrent: true` starts from the current moment. It only takes effect when there is no position, and is meant for the first run only: left on, it hides case 2 again.

## Two ways to consume

| | Continuous (`Run`) | Periodic (`CatchUp`) |
| --- | --- | --- |
| Latency | milliseconds | up to the interval between calls |
| Process | always up | can start, run and exit |
| Good for | caches, notifications, syncing another system in real time | data warehouse loads, reports, batch integrations |
| Main risk | process down for too long | interval longer than binlog retention |

Handlers and position are the same in both; what changes is when reading ends.

**The library has no interval setting.** The caller decides when to call `CatchUp`: a loop with `time.Tick`, a cron job, a Kubernetes CronJob. A timer inside the library would force a process to always be running, which is what the periodic mode usually wants to avoid.

**Cancelling the context is not an error for `Run`.** Stopping the consumer during a deploy is normal, so `Run` returns `nil`. `CatchUp` has a goal, reaching the stop point, so a cancellation before it returns the context error: the round was incomplete. Nothing is lost either way.

## `ServerID`: fixed or random

To read the binlog, the consumer connects like a MariaDB replica and introduces itself with a `server_id`. The server allows one connection per number, and the number cannot be the server's own.

**Random by default.** With `ServerID` zero, the library draws a number between 100,000 and 999,999, once per `Consumer`. Six digits stay clear of the small numbers servers and replicas use, and collisions between random consumers are rare: about 0.0005% with 3 on the same server, 0.005% with 10. The library does not query the server to check the number, because that would need an extra privilege just for a safety net.

**Fixed where duplicates hurt.** A fixed number gives two protections a random one cannot:

1. **Two instances started by mistake become visible.** With a fixed number, the server drops one connection and the logs show it. With random numbers, both run silently and every event is processed twice.
2. **Identification:** the number tells at a glance which consumer a connection belongs to.

[consuming.md](consuming.md#choosing-a-serverid) has the rules for picking one.

## Server requirements are checked on start

| Setting | Required value | What breaks otherwise |
| --- | --- | --- |
| `log_bin` | `ON` | there is no binlog to read |
| `binlog_format` | `ROW` | the binlog holds SQL statements, not rows |
| `binlog_row_image` | `FULL` | rows arrive with columns missing |

With `MINIMAL`, `NOBLOB` or `FULL_NODUP`, the server leaves columns out of the row images, and they arrive as `nil`: the library could not tell a missing column from a real `NULL`. An UPDATE under `MINIMAL` would arrive with a `null` primary key and `changed` listing columns that did not change, and a handler syncing another system could write `NULL` over real data.

go-mysql checks `binlog_format`, but its `binlog_row_image` check only runs on MySQL. So the library checks it itself, after connecting and before reading any event, and fails with a clear message. Supporting partial row images is possible, but it would weaken the event contract: handlers could no longer rely on the full row.
