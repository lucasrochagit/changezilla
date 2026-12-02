# Stage 5: Routes, translator and `Consumer`

This is the stage that ties everything together. The previous ones built the pieces: config, event, row conversion and position. Here they start working together, connected to go-mysql, which is what actually reads the binlog.

Files:

| File | Contents |
| --- | --- |
| [mariadb/route.go](../mariadb/route.go) | `Handler`, `On` and the route checks |
| [mariadb/translator.go](../mariadb/translator.go) | the bridge to go-mysql: turns what it reads into `Event`s, calls the routes and saves the position |
| [mariadb/consumer.go](../mariadb/consumer.go) | `Consumer`, `New`, `Run`, `CatchUp`, the startup checks, the choice of starting point and the go-mysql config |
| tests | [mariadb/consumer_test.go](../mariadb/consumer_test.go) and [mariadb/translator_test.go](../mariadb/translator_test.go) |

## The full path of a change

```
application runs UPDATE on shop.customers and COMMIT
        │
        ▼
MariaDB writes to the binlog:  GTID 0-1-52 │ rows (before/after) │ COMMIT
        │
        ▼  replication protocol
go-mysql (canal) reads and calls the translator, in order:
        │
        ├─ OnGTID("0-1-52")        → keeps the GTID, resets the row counter
        ├─ OnRow(rows)             → splitRows → newEvent → fills in ID, GTID, TS, Binlog
        │                            → calls each route that wants the event, in registration order
        └─ OnPosSynced("0-1-52")   → every row has gone through the routes: saves the position
```

## `Handler` and `On`: registering routes

```go
type Handler func(ctx context.Context, e Event) error

func (c *Consumer) On(table string, op Op, h Handler)
```

Each call to `On` becomes a `route`:

```go
type route struct {
    table   string         // as registered, e.g. "shop.*"
    re      *regexp.Regexp // the same table converted by compileTable (stage 2)
    op      Op
    handler Handler
}
```

And the question "does this route want this event?" is answered by a single method:

```go
func (r route) wants(e Event) bool {
    return r.op.matches(e.Op) && r.re.MatchString(e.Schema+"."+e.Table)
}
```

These are two pieces from earlier stages put together: `Op.matches` (stage 3) decides the operation, and the regex from `compileTable` (stage 2) decides the table.

**Route errors are collected.** `On` does not return an error, to keep registration short (decision 9). An invalid route is recorded in a list:

- malformed table;
- an operation outside the four constants, like `Op(0)` or `Op(9)`;
- a `nil` handler.

At the start of `Run` or `CatchUp`, `checkedRoutes` checks everything and returns **all** the problems together, marked with `ErrInvalidConfig`, **before connecting**. It also refuses to start in two cases:

- **no routes registered;**
- **a route that captures the store's table.** If the `PositionStore` implements `store.TableStore` (stage 4) and a route matches its table, that would create a cycle: each `Save` would produce an event, which would produce another `Save`.

**`On` while the consumer is running panics.** The list of captured tables is built when connecting, so a new route in the middle of reading would never receive events.

**The table list comes from the routes.** `tablePatterns` gathers the routes' regexes, without repeats, and that list is what go-mysql receives. Two routes on `shop.customers`, one for `Insert` and one for `Update`, become a single pattern.

## `New`: creating is not connecting

```go
func New(cfg Config) (*Consumer, error)
```

`New` only validates the config (stages 2 and 4) and fills in the defaults. It does not open a connection. A config error shows up here, right away, and routes are registered afterwards with `On`.

`New` also records two facts used in the logs:

- whether `PositionStore` was empty. In that case, `Run` and `CatchUp` log the warning agreed in stage 1:

  ```
  WARN using local file for the position; in a container, mount a volume or set PositionStore file=changezilla-position-customers.json
  ```

- whether `ServerID` was drawn at random (decision 6). The random number is drawn here, once, and kept for the life of the consumer. Each `Run` and `CatchUp` logs it:

  ```
  INFO starting addr=127.0.0.1:3306 server_id=231802 server_id_random=true
  ```

## Configuring go-mysql

`canalConfig` translates the library's `Config` into go-mysql's config:

| go-mysql option | Value | Why |
| --- | --- | --- |
| `Addr`, `User`, `Password`, `ServerID` | from `Config` | where to connect and how to identify as a replica |
| `Flavor` | `mariadb` | the package is MariaDB only (decision 4) |
| `IncludeTableRegex` | `tablePatterns(routes)` | which tables become `OnRow` calls |
| `Dump.ExecutionPath` | empty | turns off the initial `mysqldump` load: only changes from the starting point on |
| `ParseTime` | `true` | `DATETIME` and `TIMESTAMP` as `time.Time` |
| `FillZeroLogPos` | `true` | MariaDB 11.4+ sends some events with position 0; this makes go-mysql work out the right position |
| `Logger` | filtered (below) | less noise |

**The log filter.** go-mysql logs every connection detail as `info`. To keep users' logs clean, `canalLogger` wraps the `Config`'s `Logger` in a `slog.Handler` of its own, `minLevel`, which drops messages below `warn`. If the user's `Logger` is at `debug`, everything passes: that is a sign the person wants the details. go-mysql's messages carry `component=go-mysql`.

**The RDS heartbeat.** On RDS for MariaDB, the server writes to `mysql.rds_heartbeat2` every few seconds with `SET STATEMENT max_statement_time=60 FOR INSERT ...`. go-mysql's SQL parser does not understand `SET STATEMENT`, logs an `ERROR` and skips the event, on every heartbeat. Skipping is harmless (go-mysql only parses query events to detect DDL, and a write to the `mysql` schema is not DDL on a captured table), so `minLevel` downgrades that specific error to `debug`. Any other parse error stays an error, because a skipped DDL would leave go-mysql's cached table structure out of date.

## Startup check: `binlog_row_image` (decision 11)

go-mysql refuses a binlog that is not in `ROW` format when connecting. It also has a `CheckBinlogRowImage` method, but reading its code shows it **only checks MySQL servers**: on MariaDB it returns `nil` without querying anything. So the library does the check itself, right after connecting and before reading any event:

```go
rowImage, err := serverVariable(cn, "binlog_row_image") // SHOW GLOBAL VARIABLES LIKE 'binlog_row_image'
if err := rowImageError(rowImage); err != nil {
    return err
}
```

Two small functions, split on purpose:

- **`serverVariable`** runs the query. It needs a real server, so it is checked against MariaDB (see "Checked against a real database").
- **`rowImageError`** decides: `FULL` (any case) passes; anything else, including an empty value, is an error that names the value found and says how to fix it:

  ```
  binlog_row_image is MINIMAL; changezilla requires FULL: with any other value rows
  arrive with columns missing (set binlog_row_image=FULL on the server)
  ```

  It is a pure function, tested without a database.

## The `translator`: the bridge to go-mysql

go-mysql works with **callbacks**. It reads the binlog and, for each thing it finds, calls a method of an object we hand it, the `EventHandler`. The `translator` is that object.

```go
type translator struct {
    canal.DummyEventHandler // implements, doing nothing, the methods we do not use
    ctx    context.Context
    routes []route
    store  store.PositionStore
    log    *slog.Logger

    file string // current binlog file
    gtid string // GTID of the current transaction
    seq  int    // row index within the transaction
    ...
}
```

`canal.DummyEventHandler` is a go-mysql type with every method empty. By **embedding** it (putting it in the struct without a field name), the `translator` inherits those methods and only needs to write the ones that matter. It is Go's way of "implementing part of an interface".

### The methods, in the order they are called

**`OnRotate`:** the server started writing to another binlog file. Keeps the name, used in the events' `Binlog` field.

**`OnGTID`:** start of a transaction. Keeps the GTID (`0-1-52`) and resets `seq`.

**`OnRow`:** changed rows on a captured table. For each row:

1. `splitRows` separates the rows (the update pairs), as in stage 3;
2. `newEvent` builds `Op`, `PK`, `Before`, `After` and `Changed`, also from stage 3;
3. the translator fills in what only it knows:
   - `ID = "<gtid>/<seq>"`, like `0-1-52/0`, `0-1-52/1`;
   - `GTID`;
   - `TS`, the transaction's time in the binlog, in UTC;
   - `Binlog = "<file>:<position>"`;
4. calls each route that `wants` the event, in registration order.

`seq` counts the rows **of captured tables** within the transaction. Since only captured tables reach `OnRow`, changing the routes may change an event's index on a re-read. For the same set of routes, the `ID` is always the same, and that is what allows discarding duplicates.

**`OnPosSynced`:** end of the transaction. At this point every row has gone through the routes, so saving the position is safe. That is exactly what gives **at-least-once** delivery:

| If the process dies... | What happens |
| --- | --- |
| before `OnPosSynced` | the position is still the previous transaction's; the whole transaction is read again and the routes receive the events again |
| after `OnPosSynced` | the transaction is not read again |

The position never moves forward without the events having gone through the routes, so nothing is lost. The price is that an event may arrive twice.

### Four details that came from reading go-mysql's code

**1. `OnPosSynced` is called for every transaction, even those no route captures.** go-mysql's table filter only affects `OnRow`; the end of a transaction (`XIDEvent`) always passes. So the position moves forward even when the database only touches tables nobody cares about. That is what lets `CatchUp` recognize the stop point. Checked against a real MariaDB, with the last transaction on a table without a route.

**2. `OnPosSynced` is also called when the connection closes, from another goroutine.** go-mysql's `Close()` saves the position one last time. Since `Close` is usually called by whoever is shutting the consumer down, that call can happen at the same time as reading. That is why the translator has a `sync.Mutex` protecting the kept error and the `CatchUp` state. Without it, two goroutines could write to `store.File` at the same time, using the same temporary file.

**3. After a failure, nothing else is saved.** When a handler returns an error, the translator keeps that error and ignores the following `OnPosSynced` calls, including the one from `Close`. The position stays at the last transaction that succeeded, and the failed transaction is read again on the next run. Checked against a real database: the failed event arrives again, **with the same `ID`**, once the handler is fixed.

**4. The position of MariaDB's artificial rotate is not saved.** When the connection starts from a GTID, MariaDB first sends a rotate event marked as artificial (`LOG_EVENT_ARTIFICIAL_F`). Its offset is where the server starts scanning the file for that GTID, not where the GTID is. go-mysql passes that offset to `OnPosSynced` together with the starting GTID, so saving it would pair the GTID with the wrong address:

| Call | file:pos go-mysql reports | Real position of the GTID |
| --- | --- | --- |
| artificial rotate, starting from `0-1-1161` | `mysql-bin.000002:65685` | `116852` |
| commit of the next transaction | `116623`, `116852`... | the same |

After each commit the offset is exact; only this first call is wrong. The translator does not save it, nor the `Close` call while the position is still that one (a `Run` stopped before any transaction). The `CatchUp` stop point is still checked on it. Resuming was never affected, because it uses the GTID; what changed is that the saved file and offset no longer drift behind the GTID. Found while checking against a real MariaDB 11.8: a `Run` stopped before any transaction replaced `131914` with `131397`.

**`Save` uses `context.WithoutCancel(ctx)`.** During shutdown, the caller's `ctx` is already cancelled. A store that honors cancellation, like a Redis one, would refuse to write exactly the last position. `WithoutCancel` creates a context that inherits the original's values but is never cancelled.

## Where to start: `startPoint`

```
saved position with a GTID?          → start from the saved GTID
saved position with only a file?     → start from the file and offset
no position and StartFromCurrent?    → take the server's current GTID, SAVE it, and start from it
no position and no StartFromCurrent  → ErrNoPosition
```

**With `StartFromCurrent`, the starting point is saved before reading.** If the process dies before the first event, the next run already has a position and does not need `StartFromCurrent` again. It also does not lose what happened between the two runs. The library logs a warning with the starting GTID, as agreed in stage 1.

**The `ErrNoPosition` message says where the position should be and what to do:**

```
no saved position in changezilla-position-customers.json: if this is the first run, turn on
StartFromCurrent to start from the current moment; if a position should exist, check the store
first, because starting from the current moment skips everything that happened since the last read
```

For a `store.File`, it shows the file path. For a custom store, it uses the store's `String()` method if it has one, or the type name.

**Testable without a database.** `startPoint` does not take go-mysql directly, but a small interface with only the four methods it uses:

```go
type binlogSource interface {
    StartFromGTID(mysql.GTIDSet) error
    RunFrom(mysql.Position) error
    GetMasterGTIDSet() (mysql.GTIDSet, error)
    GetMasterPos() (mysql.Position, error)
}
```

go-mysql (`*canal.Canal`) already has these methods, so it fits without an adapter. In tests, a few-line `fakeSource` pretends to be the server. That allows testing every path in the table above without a database.

## `Run`: continuous mode

```go
func (c *Consumer) Run(ctx context.Context) error
```

In order:

1. **Marks "running"** with an `atomic.Bool`. If it was already running, returns `ErrAlreadyRunning` right away. `atomic` does the check and the mark in a single operation, with no chance of two goroutines getting through together.
2. **Checks the routes** (`checkedRoutes`), still without network.
3. **Logs the start**, with the address and the `ServerID`, and the default-file warning if it applies.
4. **Connects** (`canal.NewCanal`). Here go-mysql refuses a binlog that is not `ROW`.
5. **Checks `binlog_row_image`** (decision 11).
6. **Chooses the starting point** (`startPoint`).
7. **Wires cancellation:** `context.AfterFunc(ctx, cn.Close)` registers "when `ctx` is cancelled, close the connection". Closing the connection makes reading end on its own.
8. **Reads**, until the end.
9. **Decides what to return:**
   - a handler or `Save` failed: returns that error;
   - `ctx` was cancelled: returns `nil` (decision 5);
   - otherwise: returns go-mysql's error, like a lost connection.

## `CatchUp`: periodic mode

Same path as `Run`, with three differences:

**1. Before reading, it takes the stop point.** `GetMasterGTIDSet()` reads the server's current GTID (`@@gtid_current_pos`).

**2. If the saved position already includes the stop point, it returns right away without reading anything.** "Includes" because a GTID with several domains is only reached when **every** domain gets there. go-mysql already has that comparison: `Contain`. Against the real database, a `CatchUp` with nothing new took about 4 ms.

**3. When it reaches the stop point, it closes the connection.** On each `OnPosSynced`, the translator checks whether the position already includes the stop point and, when it does, calls `cn.Close()` **in a separate goroutine** (`go t.stop()`). There are two ways to stop reading from inside a callback, and this was the chosen one:

| Way | Problem |
| --- | --- |
| return a special error from `OnPosSynced` | go-mysql logs any callback error as `ERROR`, with a stack trace. A normal `CatchUp` would dirty the log every round |
| **close the connection from another goroutine** | none: for go-mysql, it is the same as a requested shutdown |

In another goroutine because `Close` also calls `OnPosSynced`, which locks the mutex that is already locked at that moment. Calling it on the same goroutine would hang the program forever.

The consequence is that, between reaching the point and the connection closing, one or two new transactions may still be delivered. That is documented on `CatchUp` ("transactions that arrive while it reads may also be delivered").

**What `CatchUp` returns:**

| Situation | Return |
| --- | --- |
| reached the stop point, or there was nothing new | `nil` |
| a handler or `Save` failed | that error |
| `ctx` was cancelled before the end | `ctx.Err()`: incomplete round (decision 5) |
| the saved position has no GTID | error: `CatchUp` needs a GTID to compare with the stop point |

## Tests

**Unit tests, without a database** ([consumer_test.go](../mariadb/consumer_test.go) and [translator_test.go](../mariadb/translator_test.go)):

| Test | What it guarantees |
| --- | --- |
| `TestNewValidates` | `New` rejects an invalid config and applies the defaults |
| `TestNewDrawsRandomServerIDOnce` | with `ServerID` zero, `New` draws one in range, keeps it, and does not change the caller's `Config` |
| `TestRowImageError` | `FULL` (any case) passes; `MINIMAL`, `NOBLOB`, `FULL_NODUP` and empty fail with a message saying `FULL` is required |
| `TestOnCollectsRouteErrors` | malformed table, `Op(0)`, `Op(9)` and a `nil` handler are reported together |
| `TestNoRoutes` | without routes, it does not start |
| `TestRunRejectsBadRoutesBeforeConnecting` | an invalid route is rejected **before** trying the network (the test's host does not even exist) |
| `TestLoopProtection` | a route that captures the store's table is rejected; a store in another schema is accepted |
| `TestOnWhileRunningPanics`, `TestAlreadyRunning` | `On` while running panics; `Run` or `CatchUp` in parallel return `ErrAlreadyRunning` |
| `TestTablePatternsDeduplicates` | two routes on the same table become a single pattern |
| `TestStartPoint` | the paths of `startPoint`: saved GTID, file and offset, no position, `StartFromCurrent` (which saves before starting and is ignored when there is a position) |
| `TestNoPositionMessage` | the `ErrNoPosition` message has the file path and what to do |
| `TestCanalLoggerFiltersInfo` | go-mysql `info` logs are dropped, `warn` passes; with a debug logger, everything passes |
| `TestCanalLoggerDowngradesSystemSchemaParseErrors` | the RDS heartbeat parse error is hidden (or debug), while a DDL parse error and unrelated errors stay errors |
| `TestTranslatorFillsEventFields` | `ID`, `GTID`, `TS`, `Binlog` and `Changed` are filled in |
| `TestTranslatorEventIDRestartsPerTransaction` | the index goes back to 0 on each transaction |
| `TestTranslatorRouting` | the exact call order with four routes: an event calls only the routes that want it, in registration order |
| `TestTranslatorSavesPositionOnCommit` | the commit saves GTID, file and offset |
| `TestTranslatorSkipsArtificialRotate` | neither the artificial rotate nor a `Close` right after it replaces the exact position; a commit afterwards is saved as usual |
| `TestTranslatorArtificialRotateReachesTarget` | a `CatchUp` whose stop point is already in the start ends on the artificial rotate, without saving it |
| `TestTranslatorHandlerErrorStopsSaving` | a failing handler stops the following routes, the error names the route and the event, and nothing is saved afterwards, not even by `Close` |
| `TestTranslatorSaveErrorStops` | an error in `Save` stops reading |
| `TestTranslatorCatchUpTarget`, `...SeveralDomains` | the stop point is only reached when every domain gets to it |
| `TestTranslatorBadUpdateRowsStops` | broken update rows stop reading with the table in the error |

### Checked against a real database

The tests above do not use a database. While building this stage, the library was also checked against the local MariaDB 11.8, with an integration test and two temporary tables created and dropped right after. That test now lives in the repository, behind a build tag (see [Integration test](#integration-test) below).

What was checked:

- **Startup:** the `binlog_row_image` query reads `FULL` from the real server and the consumer starts; the log shows `server_id_random=true` with a six-digit number.
- **Stage 3 normalization, on a real binlog:**
  - `TEXT` arrives as a string (`"café"`), `JSON` as its text;
  - `ENUM` and `SET` arrive as names (`"blocked"`, `"a,c"`);
  - `BLOB` arrives as bytes;
  - `DECIMAL` arrives as text (`"12.50"`);
  - `DATE` and `TIME` arrive as `"1990-05-17"` and `"13:45:00"`;
  - `DATETIME` and `TIMESTAMP` arrive as `time.Time`.
- **A finding: `TIMESTAMP` came in the machine's local time zone.** The row written as `15:04:05` UTC came back as `12:04:05 -03:00`: the same instant, but the JSON would change with the machine's time zone. `normalize` (stage 3) now converts `TIMESTAMP` to UTC, and the re-run shows `15:04:05 UTC`. `DATETIME`, which has no time zone, is unchanged.
- **Transactions:** two rows in one transaction produce `/0` and `/1` with the same GTID; the update has `changed`; the delete has `before` and no `after`.
- **Stopping `Run`:** cancelling `ctx` makes `Run` return `nil`, and the saved position includes the last transaction.
- **`CatchUp`:**
  - it delivers what happened and stops even with the last transaction on a table without a route (about 14 ms);
  - the next call returns right away, with no events (about 4 ms).
- **Failing handler:** `CatchUp` returns the error and the position does not move. With the handler fixed, the same event arrives with the same `ID`.
- **No position and no `StartFromCurrent`:** `ErrNoPosition`.

### Integration test

The check against a real MariaDB lives in the repository: [mariadb/integration_test.go](../mariadb/integration_test.go).

**Behind a build tag.** The file starts with `//go:build integration`, so `go test ./...` never compiles it and never needs a database. To run it:

```bash
go test -tags integration -run Integration -v ./mariadb/
```

**Self-contained.** It creates two tables (`changezilla_it_types` and `changezilla_it_other`) in the configured schema and drops them at the end. It adds no dependency: test data is written with go-mysql's own client, which the module already uses. Without the user variables, it is skipped.

| Variable | Default | |
| --- | --- | --- |
| `CHANGEZILLA_TEST_CDC_USER`, `_CDC_PASSWORD` | (required) | the consumer: `REPLICATION SLAVE`, `BINLOG MONITOR`, `SELECT` on the schema |
| `CHANGEZILLA_TEST_ADMIN_USER`, `_ADMIN_PASSWORD` | (required) | writes the test data: `CREATE`, `DROP`, `INSERT`, `UPDATE`, `DELETE` on the schema |
| `CHANGEZILLA_TEST_HOST`, `_PORT` | `127.0.0.1`, `3306` | |
| `CHANGEZILLA_TEST_SCHEMA` | `app` | where the test tables are created |

| Case | What it checks |
| --- | --- |
| no position fails with `ErrNoPosition` | decision 10 against the real server |
| `Run`: column types, transactions, cancel returns nil | TEXT, ENUM, SET, BLOB, DECIMAL, DATE, TIME, TIMESTAMP (in UTC), DATETIME and JSON; two rows in one transaction share the GTID with IDs `/0` and `/1`; `Changed` on update; delete with `Before` only; cancelling returns `nil` and the saved GTID includes the last transaction |
| `CatchUp` stops even when the last transaction is unrouted | the stop point is reached through a transaction no route captures |
| `CatchUp` with nothing new returns right away | |
| `Run` stopped before any transaction keeps the exact file:pos | the artificial rotate does not replace the file and offset saved at the last commit |
| failing handler keeps the position | the position does not move, and the next run delivers the event with the **same `ID`** |
| logs | random `ServerID`, `StartFromCurrent`, the two `CatchUp` endings |

**Result** against the local MariaDB 11.8, with `-race`: all seven cases pass, in about a second.

## Known behavior: a handler error shows up twice in the log

When a handler fails, go-mysql logs the error on its own, as `ERROR` and with a stack trace, before returning it. The error reaches the log twice through it (`handle rows event` and `canal start sync binlog err`), besides being returned by `Run` or `CatchUp`. The library cannot prevent that without also hiding real go-mysql errors. It is noted here so it does not surprise anyone.

## Next stage

[Stage 6: example program and end-to-end validation](06-validation.md). A runnable program that uses the library and prints each event as a JSON line, validated end to end against the local MariaDB with the traffic simulator.
