# Consuming changes

How to configure a consumer, register routes, run it, and what to expect when things go wrong. The examples use the fictional tables in [example-tables.md](example-tables.md).

## Overview

```go
consumer, err := mariadb.New(mariadb.Config{
    User:          "cdc",
    Password:      os.Getenv("CDC_DB_PASSWORD"),
    PositionStore: store.NewFile("data/position.json"),
})
if err != nil {
    return err // invalid config
}

consumer.On("shop.customers", mariadb.Delete, onDeleteCustomer)
consumer.On("shop.orders", mariadb.AllOps, onOrder)

err = consumer.Run(ctx) // or consumer.CatchUp(ctx)
```

1. **`mariadb.New`** checks the config and fills in defaults. It does not connect, so a config error shows up right away.
2. **`On`** registers a route: for this table and this operation, call this handler.
3. **`Run` or `CatchUp`** connects and reads.

## Server setup

| Setting | Value |
| --- | --- |
| `log_bin` | `ON` |
| `binlog_format` | `ROW` |
| `binlog_row_image` | `FULL` (checked on start) |

The database user needs `REPLICATION SLAVE`, `BINLOG MONITOR` and `SELECT` on the captured tables. [design.md](design.md#server-requirements-are-checked-on-start) explains why `FULL` is required.

## Config

```go
type Config struct {
    Host     string
    Port     uint16
    User     string
    Password string
    ServerID uint32

    Name          string
    PositionStore store.PositionStore

    StartFromCurrent bool
    Logger           *slog.Logger
}
```

| Field | Required | Default and notes |
| --- | --- | --- |
| `Host` | no | `127.0.0.1` (`mariadb.DefaultHost`). An IP, a name or an IPv6 address without brackets |
| `Port` | no | `3306` (`mariadb.DefaultPort`) |
| `User` | yes | see the privileges above |
| `Password` | no | may be empty if the user has none |
| `ServerID` | no | `0` draws a random six-digit number; see [Choosing a ServerID](#choosing-a-serverid) |
| `Name` | when `PositionStore` is nil | names the default position file, `changezilla-position-<Name>.json`; letters, digits, `_` and `-` |
| `PositionStore` | no | where the position is kept; see [position-stores.md](position-stores.md) |
| `StartFromCurrent` | no | with no saved position, start from now instead of failing; for the first run only |
| `Logger` | no | `slog.Default()` |

The default host is `127.0.0.1` rather than `localhost` because on many machines `localhost` resolves to IPv6 first, and a MariaDB listening only on IPv4 would refuse the connection.

**Validation reports everything at once**, before any network call:

```
invalid config: User is required
Name is required when PositionStore is not set: it names the default position file
```

The error wraps `mariadb.ErrInvalidConfig`. Retrying is pointless until the config is fixed:

```go
if errors.Is(err, mariadb.ErrInvalidConfig) {
    // do not restart in a loop
}
```

Host and port are not checked: a wrong address fails when connecting.

### Logger

`Logger` takes a `*slog.Logger`, so the library logs to the same place and format as the rest of the application. Other logging libraries plug in through a `slog.Handler` adapter. For zap:

```go
import "go.uber.org/zap/exp/zapslog"

mariadb.Config{
    // ...
    Logger: slog.New(zapslog.NewHandler(zapLogger.Core())),
}
```

go-mysql's own messages (connection details, carrying `component=go-mysql`) only pass at `warn` and above, unless the `Logger` is at `debug`.

### Choosing a ServerID

The consumer connects as a replica and introduces itself with a `server_id`. By default the library draws a random number between 100,000 and 999,999 (`mariadb.RandomServerIDMin` and `RandomServerIDMax`) and logs it on each start.

**Set a fixed one where duplicate processing hurts.** With a fixed number, two instances started by mistake knock each other off the server, and the logs show it. With random numbers, both run and every event is processed twice. A fixed number must be:

1. different from the server's own (`SELECT @@server_id;`, usually `1`);
2. different from every other replica or consumer on the same server (`SHOW REPLICA HOSTS;`).

A good convention is to reserve a range for CDC consumers, for example 1001 to 1999, and give each consumer its own number in its environment config. The saved position does not depend on the number, so changing it loses nothing.

## Routes

```go
func (c *Consumer) On(table string, op Op, h Handler)

type Handler func(ctx context.Context, e Event) error
```

**Table names** are `"schema.table"`, and `*` is a wildcard:

| Name | Matches |
| --- | --- |
| `shop.customers` | only `shop.customers` (not `shop.customers_old` or `myshop.customers`) |
| `shop.*` | every table in the `shop` schema |
| `shop.order*` | `shop.orders`, `shop.order_items`... |
| `*.customers` | the `customers` table of any schema |

Each part accepts letters, digits, `_`, `$` and `*`. A regex, a name without a schema or a name with spaces is rejected. Names that only exist between backticks, like `` `my-table` ``, are not supported.

**Operations:** `mariadb.Insert`, `Update`, `Delete`, or `AllOps` for all of them. For the same handler to hear two operations, register two routes:

```go
consumer.On("shop.customers", mariadb.Insert, onUpsertCustomer)
consumer.On("shop.customers", mariadb.Update, onUpsertCustomer)
```

**Rules:**

1. **An event that matches several routes calls all of them, in registration order.** With the routes below, a DELETE on `shop.customers` calls `onDeleteCustomer`, then `onCustomer`, then `audit`:
   ```go
   consumer.On("shop.customers", mariadb.Delete, onDeleteCustomer)
   consumer.On("shop.customers", mariadb.AllOps, onCustomer)
   consumer.On("shop.*", mariadb.AllOps, audit)
   ```
2. **One handler at a time, in binlog order.** Handlers never run in parallel, so a row's `update` never arrives before its `insert`.
3. **Register routes before `Run` or `CatchUp`.** Invalid routes (a malformed table, an operation outside the four constants, a `nil` handler) are reported together when `Run` or `CatchUp` starts, before connecting. So is a consumer with no routes, and a route that captures the position store's own table ([`TableStore`](position-stores.md#tablestore-loop-protection)). Calling `On` while the consumer runs panics.
4. **Filtering does not save network.** The server sends the whole binlog to any replica; filtering happens in the consumer.

## Delivery guarantee: at least once

The position is saved at the end of each transaction, after every row of it has gone through the routes. If a handler returns an error, the consumer stops without saving that transaction, and the next run reads it again **in full**:

| Operation in the transaction | Result |
| --- | --- |
| 1st | handler succeeded |
| 2nd | handler fails: the consumer stops |
| 3rd | never read |
| next run | the 1st, 2nd and 3rd are delivered again |

The binlog does not allow resuming in the middle of a transaction. So every handler must tolerate receiving the same event more than once; `Event.ID` stays the same and is there to discard duplicates.

A handler must only return `nil` once its work is safe. Returning `nil` and finishing later moves the position forward before the work is done, and a crash in between loses those events.

Transactions on tables no route captures also move the position forward: they were read, they just had nothing to deliver.

## The first run

Without a saved position, `Run` and `CatchUp` return `mariadb.ErrNoPosition` without reading anything:

```
no saved position in changezilla-position-customers.json: if this is the first run, turn on
StartFromCurrent to start from the current moment; if a position should exist, check the store
first, because starting from the current moment skips everything that happened since the last read
```

On the first run, turn on `StartFromCurrent`. The consumer takes the server's current GTID, saves it before reading, logs a warning with it, and starts from there. Turn it on for that run only, for example through an environment variable: left on, a lost position would silently become a fresh start. [design.md](design.md#without-a-saved-position-the-consumer-fails) explains why.

## `Run`: continuous

```go
err := consumer.Run(ctx)
```

Connects and reads in real time, until `ctx` is cancelled or something fails.

| Situation | Return |
| --- | --- |
| `ctx` cancelled | `nil` |
| a handler or the position store failed | that error |
| anything else, like a lost connection | go-mysql's error |

Each start logs the address and the `ServerID`:

```
INFO starting addr=127.0.0.1:3306 server_id=231802 server_id_random=true
```

## `CatchUp`: periodic

```go
err := consumer.CatchUp(ctx)
```

Each call reads the server's current GTID as the stop point, reads from the saved position up to it, and returns. If nothing changed since the last call, it returns right away without reading. With more than one GTID domain, the stop point is only reached when every domain gets there. Transactions that arrive while it reads may also be delivered.

| Situation | Return |
| --- | --- |
| reached the stop point, or nothing new | `nil` |
| a handler or the position store failed | that error |
| `ctx` cancelled before the end | `ctx.Err()`: the round was incomplete; the next call continues |
| the saved position has no GTID | an error: `CatchUp` needs a GTID to compare with the stop point |

The caller decides when to call it:

```go
for range time.Tick(5 * time.Minute) {
    if err := consumer.CatchUp(ctx); err != nil {
        log.Error("catch up", "error", err)
    }
}
```

Or a cron job runs a program that calls `CatchUp` once and exits.

**Care points:**

- **Binlog retention.** The interval between calls must be well below how long the server keeps binlogs. Between calls nothing protects the file holding the saved position from being purged, and if it is, the call fails and the missed range cannot be recovered.
- **Load spikes.** Each call processes everything since the previous one. Events are still delivered one by one, without loading everything into memory, but a call after a busy day can take a while.

## Running twice

In one process, `Run` and `CatchUp` never run at the same time: a second call returns `mariadb.ErrAlreadyRunning` right away, without connecting. Across processes, like two pods or two cron jobs, the library cannot know. Only a fixed `ServerID` protects there: the server drops one of the connections, and the dropped call returns an error.

## Logs to expect

- **A warning while the default position file is in use**, since it disappears in a container without a volume:
  ```
  WARN using local file for the position; in a container, mount a volume or set PositionStore file=changezilla-position-customers.json
  ```
- **A handler error shows up twice.** go-mysql logs callback errors on its own, as `ERROR` with a stack trace (`handle rows event` and `canal start sync binlog err`), besides the error `Run` or `CatchUp` return. The library cannot hide that without also hiding real go-mysql errors.
- **RDS for MariaDB.** go-mysql cannot parse the `SET STATEMENT ... FOR INSERT` heartbeat RDS writes to `mysql.rds_heartbeat2` every few seconds, and skips it. The skip is harmless, so the library lowers that error to `debug`. Other parse errors stay errors, because a skipped DDL would leave go-mysql's table structure out of date.
