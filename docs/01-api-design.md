# Stage 1: API design

Before writing any code, we decide **what users of the library will see**. That is the hardest part to change later. Changing internal code affects no one, but renaming something public or changing a signature breaks every project that already uses the library.

## Starting point

The library was extracted from a CDC program that worked, but had everything hard-coded:

| Part | How it was |
| --- | --- |
| Where to read from | environment variables read inside `main.go` |
| Which tables | a hand-written regex with that project's schema and tables |
| What to do with each row | print JSON to stdout |
| Where to keep progress | a file with a fixed path |

To reuse the consumer in another project, all four parts must stop being fixed.

## Engine vs. user choices

We separate what is **engine**, the same in every project, from what is **the user's choice**.

**Engine, inside the library:**

- connect to MariaDB as a replica;
- read the binlog and turn each changed row into an event;
- know where to start: from the saved position, or from the current moment when explicitly asked to (decision 10);
- save the position at the end of each transaction;
- stop cleanly.

**User's choice:**

| What | How it looks in the library |
| --- | --- |
| Where to read from | `Host`, `Port`, `User`, `Password` and `ServerID` (fixed or random) fields of a `Config` struct |
| Which tables and operations, and what to do with each event | routes registered with `consumer.On(table, op, handler)` |
| Where to keep progress | an interface, `store.PositionStore`; when none is given, a local file |
| How to consume | continuous (`Run`) or periodic (`CatchUp`) |

## Usage

The examples use the fictional tables of an online store, described in [example-tables.md](example-tables.md).

```go
import (
    "github.com/lucasrochagit/changezilla/mariadb"
    "github.com/lucasrochagit/changezilla/store"
)

consumer, err := mariadb.New(mariadb.Config{
    Host:          "127.0.0.1", // optional, defaults to 127.0.0.1
    Port:          3306,        // optional, defaults to 3306
    User:          "cdc",
    Password:      password,
    ServerID:      1001,                                 // optional: 0 picks a random one (decision 6)
    PositionStore: store.NewFile("data/position.json"), // optional (decision 3)
})
if err != nil {
    return err // invalid config
}

consumer.On("shop.customers", mariadb.Delete, onDeleteCustomer)
consumer.On("shop.customers", mariadb.Insert, onUpsertCustomer)
consumer.On("shop.customers", mariadb.Update, onUpsertCustomer)
consumer.On("shop.orders", mariadb.AllOps, onOrder)

err = consumer.Run(ctx) // blocks until ctx is cancelled or something fails
```

Three steps:

1. **`mariadb.New`** takes the config and checks it. It does not connect yet, so a config error shows up right away, before any network call.
2. **`On`** registers a route: for this table and this operation, call this handler. It can be called as many times as needed. Decisions 2 and 9 explain routes.
3. **One of two calls**, depending on how you want to consume:
   - **`Run(ctx)`, continuous:** connects and reads in real time. Returns only when `ctx` is cancelled, which returns `nil`, or when something goes wrong, which returns the error.
   - **`CatchUp(ctx)`, periodic:** reads everything that happened since the last saved position up to the moment of the call, saves the position and returns. Decision 7 explains this mode.

## Decisions and why

### 1. Module `changezilla`, one package per database

The module is `github.com/lucasrochagit/changezilla`. The code is split in packages:

| Package | Import path | Contents |
| --- | --- | --- |
| `mariadb` | `github.com/lucasrochagit/changezilla/mariadb` | `Config`, `Event`, `Op`, `Handler`, `Consumer` |
| `store` | `github.com/lucasrochagit/changezilla/store` | `Position`, `PositionStore`, `TableStore`, `File`, `Memory` |
| `storetest` | `github.com/lucasrochagit/changezilla/store/storetest` | contract test for any `PositionStore` |

**Why a package per database.** In Go the package name shows up on every use, so it should say what it is: `mariadb.New`, `mariadb.Event`, `mariadb.Insert`. Everything that depends on MariaDB (GTID format, server setup, the replication protocol) lives in `mariadb`. If support for another database is added later, it becomes a sibling package (`mysql`, `postgres`) with the same shape, and users switch by changing the import.

**Why `store` is separate.** Saving and loading a position has nothing MariaDB-specific: a position is a GTID string plus a file and offset as fallback. Keeping it outside `mariadb` lets another database package reuse it, and lets someone write a store (Redis, a table...) without importing the MariaDB package and its go-mysql dependency.

### 2. Handlers per table and operation, registered with `On`

Instead of one handler for everything, users register **routes**, like an HTTP router. There it is `path → handler`; here it is `table + operation → handler`:

```go
func (c *Consumer) On(table string, op Op, h Handler)

type Handler func(ctx context.Context, e Event) error
```

- **`table`** is `"schema.table"`. The asterisk is a wildcard: `"shop.*"` matches every table in the `shop` schema.
- **`op`** says which operation to listen to: one, or all. It is a constant, not a string (decision 9).
- **`h`** is the function called for each event that matches the route.

**The table list comes from the routes, not from the config.** The library works out which tables to capture from the registered routes. The same information is not written in two places, so there is no way to capture a table with no handler, or to have a handler for a table that is not captured.

The handler receives **one row at a time**. That covers most cases, like publishing to a queue or updating a cache. Anyone who needs to group by transaction can, because all rows of a transaction share the same `GTID`.

The returned error matters. If a handler returns an error, the consumer **stops without saving the position** of that transaction. On the next run the transaction is read again, and nothing is lost. Stage 5 covers this in detail.

### 3. `PositionStore` is a provider: the library only knows the interface

The library does not know where the position is kept. It only knows the `store.PositionStore` interface, with two methods:

```go
type PositionStore interface {
    // Load returns the saved position, or ok=false if there is none yet.
    Load(ctx context.Context) (p Position, ok bool, err error)
    // Save writes the position. It must be atomic: either the new one is written in full, or the old one is kept.
    Save(ctx context.Context, p Position) error
}
```

Users pick an implementation, the "provider", and pass it in the `PositionStore` field of `Config`. Each project keeps the position wherever it makes sense (Redis, a table...) with the client and settings it already has.

**What ships with the library:**

| Item | Purpose |
| --- | --- |
| `store.PositionStore` | the interface, the provider contract |
| `store.File` | keeps the position in a local JSON file; the default when `PositionStore` is not set |
| `store.Memory` | keeps it in memory only; for tests |
| `storetest` | contract test: checks that an implementation follows the rules the consumer relies on, including stores written in other projects |

Redis and a MariaDB table do **not** become library code. They are full examples in the stage 4 doc, ready to copy and adapt. This keeps the library free of dependencies beyond go-mysql: nobody needs to download a Redis client just to use the consumer.

**Without `PositionStore`, the default is a local file named after the consumer.** `Config.Name` identifies the consumer, for example `"customers"`, and the file is `changezilla-position-customers.json`, in the process's working directory. `Name` is required when `PositionStore` is not set. This default has two risks, each with a safeguard:

1. **Two consumers in the same directory would share the file.** With a fixed name, the consumer of database A would overwrite the position of database B, and one would resume from the other's GTID. Putting the consumer's `Name` in the file name keeps the files apart.

   The name cannot come from the `ServerID`, as it did in the source project: with a random `ServerID` (decision 6) the number changes on every start, so the file would change too, and every restart would find no position.
2. **In a container without a volume, the file disappears on every deploy.** Without the file, the consumer has nowhere to resume from. Two safeguards keep this from turning into data loss:
   - on start, the library logs a warning whenever the default is in use, for example: "using local file changezilla-position-customers.json for the position; in a container, mount a volume or set PositionStore";
   - with no saved position, the consumer fails instead of starting from "now" (decision 10). A lost file becomes a visible error, not a silent gap of missing events.

For another file path, pass `store.NewFile("any/path/you/want.json")`.

**Optional loop protection.** If the position is saved in a table of the same database being captured, a route that captures that table would create a cycle: each `Save` produces an event, which produces another `Save`, forever. A store can optionally say which table it uses:

```go
type TableStore interface {
    PositionTable() string // e.g. "shop.cdc_positions"
}
```

If the store implements this method, `Run` and `CatchUp` refuse to start when a route matches that table. Stores that do not implement it lose nothing; they just do not get the check.

### 4. MariaDB only, for now

MariaDB and MySQL write GTIDs differently: `0-1-415` in MariaDB, `3E11FA47-...:1-415` in MySQL. Supporting both means handling both formats and configuring the server differently. We start with MariaDB only, which is what we have. Thanks to decision 1, adding MySQL later is a new package, not a change to `mariadb`.

### 5. Cancelling the context is not an error

Stopping the consumer, with `Ctrl+C` or during a deploy, is normal. So `Run` returns `nil` in that case, and user code does not need to tell "I stopped because I was asked to" from "I stopped because it broke".

`CatchUp` is different: it has a goal, which is to reach the stop point. If `ctx` is cancelled before that, it returns the context error (`context.Canceled` or `context.DeadlineExceeded`), so the caller knows the round was incomplete. Nothing is lost: the saved position is that of the last finished transaction, and the next call continues from there.

### 6. `ServerID` is optional: fixed by the user, or random

**Why the field exists.** To read the binlog, the consumer uses the same protocol as a MariaDB replica. In that protocol, whoever connects must introduce itself with a number, the `server_id`, and the server uses that number to tell connections apart:

- **Only one connection per number.** If a second connection arrives with the same `server_id`, the server drops the previous one. Two connections with the same number keep knocking each other off: consumption drops, comes back, drops again.
- **The number cannot be the server's own.** The `server_id` also marks where each change in the binlog came from. If the consumer uses the server's number, the protocol treats the changes as if they came from the consumer itself, and behavior becomes unpredictable.

**Two ways to set it:**

```go
mariadb.Config{ServerID: 1001} // fixed: the user picks the number
mariadb.Config{}                // random (default): the library picks one
```

**Random, when `ServerID` is zero.** `New` draws a random number between 100,000 and 999,999 and keeps it for the life of that `Consumer`. `Run` and `CatchUp` log the number in use, so it can be matched in `SHOW REPLICA HOSTS`.

Why this range:

- **Away from other numbers.** Servers and replicas almost always use small numbers (1, 2, 3...), and the convention below suggests 1001 to 1999 for fixed consumer IDs. Six-digit numbers stay clear of both.
- **Collisions are rare.** Since the library does not check the server, the size of the range is the only protection against two random consumers drawing the same number. The chance of at least one collision among *k* random consumers on the same server is about *k²* / (2 × 900,000):

  | Random consumers on the server | Chance of a collision |
  | --- | --- |
  | 3 | ~0.0005% |
  | 10 | ~0.005% |

  A smaller range like 1001 to 1999 would already be around 4% with 10 consumers. A collision is not silent (the server keeps dropping one of the two connections), but it is hard to diagnose.
- **Readable.** A six-digit number is easy to read in logs and in `SHOW REPLICA HOSTS`. A wider range, up to 4,294,967,295, would lower the chance even further at the cost of ten-digit numbers, for no practical gain.

The library does not query the server to check the number. That would need an extra privilege (`REPLICATION MASTER ADMIN`, for `SHOW REPLICA HOSTS`) just for a safety net.

**Fixed, when `ServerID` is set.** The library uses it as is. The user must follow the two rules above:

1. be different from the server's `server_id` (`SELECT @@server_id;`, usually `1` on a single server);
2. be different from every other replica or consumer connected to the same server (`SHOW REPLICA HOSTS;` lists the connected ones).

As a convention, we recommend reserving a range for CDC consumers, for example **1001 to 1999**, giving **one fixed number to each consumer**, and keeping it in the environment config (environment variable, `.env`), writing down which number belongs to which consumer.

**When to prefer a fixed number.** Random is the default because it removes a setting nobody wants to think about at first. But a fixed number gives two protections a random one cannot:

1. **Two instances started by mistake become visible.** Imagine the same consumer started twice, for example in a deploy that brings up the new version before stopping the old one.
   - With a fixed number, the server drops one of the connections. The problem shows up in the logs as drops and reconnects, and someone notices.
   - With random numbers, each instance has its own number, both run silently and **every event is processed twice**: duplicate messages, double e-mails, two instances writing the same position.
2. **Identification.** A fixed number tells at a glance, in `SHOW REPLICA HOSTS` or in an alert, which consumer a connection belongs to. A random number changes on every start; only the log line links it to the consumer.

**For consumers where duplicates hurt, set a fixed `ServerID`.**

**The position does not depend on the number.** It is tied to the consumer's `Name` or to its `PositionStore` (decision 3), so a new random number on each start does not lose the position.

### 7. Two ways to consume: continuous and periodic

Users have two options:

1. **Real time:** on each new change in the binlog, if there is a route for that table and operation, the handler runs and the last read GTID is updated. That is `Run`.
2. **From time to time** (for example, every 5 minutes): read from the last saved GTID up to the newest one. Operations that have a route run in binlog order, and the last GTID read successfully is updated. That is `CatchUp`.

Handlers and position are the same in both. What changes is **when reading ends**.

**The position is saved per transaction, not per operation.** A GTID identifies a whole transaction, and the position is only saved at its commit. Imagine a transaction with three operations where the second one fails:

| Operation | Result |
| --- | --- |
| 1st | handler ran successfully |
| 2nd | handler fails: the consumer stops |
| 3rd | never read |

The saved GTID is still that of the **previous** transaction. On the next run the transaction is read again in full, and the 1st operation goes through the handler again. The binlog does not allow resuming in the middle of a transaction. This is "at least once" delivery, and the event's `ID` lets the handler recognize what it has already processed.

Transactions on tables no route captures also update the GTID: they were "read successfully", they just had nothing to deliver.

**Continuous, with `Run(ctx)`.** The consumer stays connected, and the server sends each transaction as soon as it commits. Latency is milliseconds. Reading only ends when `ctx` is cancelled or an error happens.

**Periodic, with `CatchUp(ctx)`.** Each call does three things:

1. asks the server for its current GTID (`SELECT @@gtid_current_pos`) and keeps it as the **stop point**;
2. connects and reads from the last saved position, calling handlers as usual;
3. when the position reaches the stop point, saves, disconnects and returns.

If nothing changed since the last call, it returns right away. If the database has more than one GTID domain (the first number in `0-1-445`), the stop point is only reached when **every** domain gets to the value read at the start.

Transactions on uncaptured tables also move the position forward. That is what lets `CatchUp` recognize the stop point even when the last transaction in the database was on a table nobody listens to. This go-mysql behavior is confirmed with a real test in stage 5.

**Who schedules the calls.** The library has no "interval" setting: the user decides when to call `CatchUp`. In a long-running process, three lines are enough:

```go
for range time.Tick(5 * time.Minute) {
    if err := consumer.CatchUp(ctx); err != nil {
        log.Error("catch up", "error", err)
    }
}
```

There can also be no long-running process at all: a cron job or a Kubernetes CronJob starts the program, runs `CatchUp` and exits. A timer inside the library would force a process to always be running, which is exactly what the periodic mode usually wants to avoid.

**When to use each:**

| | Continuous (`Run`) | Periodic (`CatchUp`) |
| --- | --- | --- |
| Latency | milliseconds | up to the interval between calls |
| Process | always up | can start, run and exit |
| Good for | caches, notifications, syncing another system in real time | data warehouse loads, reports, batch integrations |
| Main risk | process down for too long | interval longer than binlog retention |

**Care points for periodic mode:**

- **Binlog retention.** The interval between calls must be well below how long the server keeps binlogs. If the file holding the saved position has already been purged, the call fails and the missed range cannot be recovered. In continuous mode, the server does not purge a file a connected replica is reading. In periodic mode, between calls the consumer is disconnected, and nothing protects that file.
- **Load spikes.** Each call processes everything accumulated since the previous one. Events are still read and delivered one by one, without loading everything into memory, but a call after a busy day can take a while.
- **Concurrent calls.** In the same process, `Run` and `CatchUp` never run at the same time. A second call while another is in progress returns immediately with `mariadb.ErrAlreadyRunning`, without waiting and without connecting. The caller decides what to do: log it, skip this round, or try later. Across processes, like two pods or two cron jobs, the library cannot know. There only a fixed `ServerID` protects (decision 6): the server drops one of the connections, and the dropped call returns an error. With a random `ServerID`, both processes run.

### 8. No batch delivery

The source project once had a second kind of route, `OnBatch`, where the handler received a list of events instead of one at a time. The idea was to make handlers that write in bulk cheaper, like a multi-row `INSERT` into a data warehouse. It was **removed**, for two reasons.

**1. It does not fit the two-mode model** (decision 7). In both modes each operation is delivered in binlog order and the GTID moves forward at each finished transaction. Batches create a third behavior, where events wait for the batch to fill up.

**2. It complicates exactly the most delicate part: when to save the position.** With batches, at a transaction's commit some of its events may still be held, not delivered. The position can no longer be saved at commit, and starts depending on:

- a queue of pending positions;
- timers to deliver incomplete batches;
- a second mutex so the timers do not run handlers in parallel;
- extra rules for shutdown.

That is a lot of machinery for one specific case, and the main rule would stop being simple. Today it is: when the handler returns `nil`, the event is processed, and at commit the position moves forward.

A warning for anyone who wants to group events on their own, keeping them in a list and writing later: the handler must only return `nil` once the data is safe at the destination. If it returns `nil` and writes later, the position moves forward before the write, and a crash in between loses those events.

### 9. One operation per route, or all

Operations are package constants, not strings like `"DELETE"`:

```go
mariadb.Insert
mariadb.Update
mariadb.Delete
mariadb.AllOps // every operation
```

With strings, a typo or a wrong name (`CREATE` instead of `INSERT`) only shows up at run time, or never: the route is just never called. With constants, the compiler catches the mistake before running, and the editor suggests the valid names.

**Each route picks one operation or all of them.** There is no combination like "insert or update". For the same handler to hear two operations, register two routes:

```go
consumer.On("shop.customers", mariadb.Insert, onUpsertCustomer)
consumer.On("shop.customers", mariadb.Update, onUpsertCustomer)
```

Each route has a single meaning, and there is no third way to say the same thing. The route list gets longer, but each line reads without decoding operators.

**`AllOps` only exists in routes.** An event always has a concrete operation: `Insert`, `Update` or `Delete`. `AllOps` only makes sense in a route, to say "I want all of them". The rule to decide whether a route wants an event is:

```
the route wants the event if route.op == AllOps or route.op == event.op
```

In JSON and logs, the operation shows up as text: `"insert"`, `"update"` or `"delete"`.

**Route rules:**

1. **An event that matches several routes calls all of them, in registration order.** With the routes below, a DELETE on `shop.customers` calls `onDeleteCustomer`, then `onCustomer`, then `audit`:
   ```go
   consumer.On("shop.customers", mariadb.Delete, onDeleteCustomer)
   consumer.On("shop.customers", mariadb.AllOps, onCustomer)
   consumer.On("shop.*", mariadb.AllOps, audit)
   ```
   The alternative would be stopping at the first matching route, but then handlers would silently stop being called.
2. **If a handler fails, the whole transaction is read again on the next run.** It goes through **all** handlers again, including the ones that had already succeeded. So every handler must tolerate receiving the same event more than once. The event's `ID` is there for that.
3. **One handler at a time, in binlog order.** Handlers never run in parallel. This guarantees, for example, that a row's `update` never arrives before its `insert`.
4. **Filtering operations does not save network.** The server sends the whole binlog to any replica; table and operation filtering happens in the consumer. Listening only to DELETE reduces handler work, not traffic.
5. **Routes are registered before `Run` or `CatchUp`.**
   - **Invalid route:** `"shop"` with no table, or an operation that is not one of the four constants. `On` does not return an error, to keep registration short. It records the problem, and `Run` or `CatchUp` return every route error at once, before connecting.
   - **No routes:** `Run` and `CatchUp` also refuse to start.
   - **`On` while the consumer is running:** panics. This is a programming error, not a runtime situation. The captured table list is built when connecting, so a new route in the middle of reading would never receive events, and failing loudly keeps that from going unnoticed. The standard library's `http.ServeMux` follows the same idea: registering a conflicting route panics.

### 10. Without a saved position, the consumer fails

When the `PositionStore` has no saved position, `Run` and `CatchUp` **do not start on their own**. They return `mariadb.ErrNoPosition`, without connecting and without reading anything.

Having no position happens in two very different situations, and the library cannot tell them apart:

1. **First run:** expected, there is nothing to resume yet.
2. **Lost position:** the file vanished in a deploy without a volume, the Redis key was deleted, someone changed the file path. Starting from "now" here means **silently losing everything that happened since the last position**.

If the library started from "now" whenever there was no position, situation 2 would go unnoticed. Failing turns a silent loss into a visible error someone investigates.

**How to do the first run.** By deliberately turning on `StartFromCurrent` in `Config`:

```go
consumer, err := mariadb.New(mariadb.Config{
    // ...
    StartFromCurrent: true, // only when there is no saved position: start from now
})
```

- The option only takes effect when there is no saved position. If there is one, reading continues from it as usual.
- When the option is used, the library logs a warning with the GTID it started from. That records the moment the consumer started following the database.
- The recommendation is to turn it on **only for the first run**, for example through an environment variable passed once, and not leave it on forever in the config. Left on, it hides situation 2 again.

**The error message says what to do.** Whoever hits the error needs to know what happened and how to get out of it without reading the code:

```
no saved position in changezilla-position-customers.json: if this is the first run,
turn on StartFromCurrent to start from the current moment; if a position should
exist, check the store first, because starting from the current moment skips
everything that happened since the last read
```

Callers can also handle the case in code, with `errors.Is(err, mariadb.ErrNoPosition)`.

### 11. Server requirements are checked on start

The consumer only works if the server writes the binlog the way it expects:

| Setting | Required value | What breaks otherwise |
| --- | --- | --- |
| `log_bin` | `ON` | there is no binlog to read |
| `binlog_format` | `ROW` | the binlog holds SQL statements, not rows |
| `binlog_row_image` | `FULL` | rows arrive with columns missing (see below) |

With `MINIMAL`, `NOBLOB` or `FULL_NODUP`, the server leaves some columns out of the "before" or "after" image. go-mysql hands those positions over as `nil`, and the library cannot tell a missing column from a real `NULL`. An UPDATE under `MINIMAL` would arrive with `pk` as `{"id": null}` (the key is only in the "before" image), `before` and `after` full of false `null`s, and `changed` listing columns that did not change. A handler syncing another system could write `NULL` over real data.

go-mysql already checks `binlog_format` when connecting, but nothing checks `binlog_row_image` (go-mysql's `CheckBinlogRowImage` only queries MySQL servers; on MariaDB it does nothing). So `Run` and `CatchUp` check it before reading any event, and fail with a clear message, for example:

```
binlog_row_image is MINIMAL; changezilla requires FULL
```

This follows the same idea as decision 10: a wrong setting becomes a visible error instead of silently wrong events.

Supporting `MINIMAL` or `NOBLOB` would be possible (go-mysql reports which columns were skipped in each row, so they could be left out instead of sent as `null`), but it weakens the event contract: handlers could no longer rely on the full row. It is left out until there is a real need.

**Privileges.** The database user needs `REPLICATION SLAVE` and `BINLOG MONITOR`, and `SELECT` on the captured tables.

## Changes from the source project

| Topic | Source (`cdc_consumer`) | changezilla |
| --- | --- | --- |
| Packages | one package `cdc` + `store` | `mariadb` + generic `store` (decision 1) |
| Language | Portuguese | English (code, messages, docs) |
| Default position file | `cdc-position-<ServerID>.json` | `changezilla-position-<Name>.json`, with a new `Config.Name` field (decision 3) |
| `ServerID` | required, non-zero | optional: fixed by the user, or random (the default) (decision 6) |
| `binlog_row_image` | `FULL` required in the docs only | checked on start; anything else is an error (decision 11) |
| Logger | `*slog.Logger`, `nil` = `slog.Default()` | same; any logger with a `slog.Handler` adapter (zap, zerolog...) plugs in. Stage 2 shows how |

## What this stage produces

Only the [mariadb/doc.go](../mariadb/doc.go) file, with the package description (the text shown by `go doc`). The `Config`, `Event`, `PositionStore`, `Handler` and `Consumer` types are created in the next stages, one at a time.

## Next stage

[Stage 2: Config and validation](02-config.md). The config fields, how to validate everything at once, and how `"shop.customers"` becomes the table filter.
