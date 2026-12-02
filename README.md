<p align="center"><img src="assets/changezilla.png" width="350"></p>

---

![Go 1.27+](https://img.shields.io/badge/Go-1.27%2B-00ADD8?logo=go&logoColor=white)
![License: Apache 2.0](https://img.shields.io/badge/license-Apache%202.0-blue)

Go library to make CDC (change data capture) implementations.

## Quick start

```go
import (
    "github.com/lucasrochagit/changezilla/mariadb"
    "github.com/lucasrochagit/changezilla/store"
)

consumer, err := mariadb.New(mariadb.Config{
    Host:          "127.0.0.1", // optional, defaults to 127.0.0.1
    Port:          3306,        // optional, defaults to 3306
    User:          "cdc",
    Password:      os.Getenv("CDC_DB_PASSWORD"),
    ServerID:      1001,                                 // optional: 0 draws a random one
    PositionStore: store.NewFile("data/position.json"), // optional: defaults to changezilla-position-<Name>.json
})
if err != nil {
    return err
}

consumer.On("shop.customers", mariadb.Delete, onDeleteCustomer)
consumer.On("shop.orders", mariadb.AllOps, onOrder)

// option 1, real time: read each change as it happens, until ctx is cancelled
err = consumer.Run(ctx)

// option 2, from time to time: read from the last saved GTID up to now, then return
for range time.Tick(5 * time.Minute) {
    err = consumer.CatchUp(ctx)
}
```

In both modes, events with a route go through their handlers in binlog order, and the last read GTID is saved after each finished transaction. A handler error stops reading without saving the current transaction, which is read again, in full, on the next run.

Each handler receives a `mariadb.Event` per changed row:

```go
func onDeleteCustomer(ctx context.Context, e mariadb.Event) error {
    // e.ID (to discard duplicates), e.Op, e.Table, e.PK, e.Before, e.After, e.Changed
    return nil // return an error to stop without saving the position: the transaction is read again
}
```

**First run.** Without a saved position, `Run` and `CatchUp` return `mariadb.ErrNoPosition` instead of starting on their own. On the first run, turn on `StartFromCurrent: true` to start from the current moment. [Why](docs/design.md#without-a-saved-position-the-consumer-fails).

**Guarantee:** at-least-once delivery, in binlog order. Use `Event.ID` to discard duplicates.

**Server requirements:** MariaDB with `log_bin` on, `binlog_format=ROW` and `binlog_row_image=FULL` (checked on start). The user needs `REPLICATION SLAVE`, `BINLOG MONITOR` and `SELECT` on the captured tables.

A full program using the library is in [`examples/stdout`](examples/stdout). It prints each event as a JSON line.

## Documentation

| Guide | What it covers |
| --- | --- |
| [Consuming changes](docs/consuming.md) | config, routes, `Run` and `CatchUp`, the delivery guarantee, the first run, errors and logs |
| [Events](docs/events.md) | the `Event` fields, operations, the Go type of each column |
| [Position stores](docs/position-stores.md) | `store.File`, `store.Memory`, writing your own store, Redis and MariaDB examples |
| [Design decisions](docs/design.md) | why the API looks the way it does |

The API reference is on [pkg.go.dev](https://pkg.go.dev/github.com/lucasrochagit/changezilla).

## Layout

```
changezilla/
├── mariadb/          package mariadb: Config, Event, routes (On), Consumer (Run, CatchUp)
├── store/            package store: Position, PositionStore, File, Memory
│   └── storetest/    contract test any PositionStore must pass
├── docs/             guides
└── examples/         runnable example program
```

`store` has nothing MariaDB-specific, so other databases can reuse it later.

## Tests

`go test ./...` needs no database.

The integration test runs against a real MariaDB (with `binlog_format=ROW` and `binlog_row_image=FULL`), behind a build tag. It creates two `changezilla_it_*` tables in the schema and drops them at the end; without the user variables, it is skipped.

```bash
go test -tags integration -run Integration -v ./mariadb/
```

| Variable | Default | |
| --- | --- | --- |
| `CHANGEZILLA_TEST_CDC_USER`, `CHANGEZILLA_TEST_CDC_PASSWORD` | (required) | the consumer: `REPLICATION SLAVE`, `BINLOG MONITOR`, `SELECT` on the schema |
| `CHANGEZILLA_TEST_ADMIN_USER`, `CHANGEZILLA_TEST_ADMIN_PASSWORD` | (required) | writes the test data: `CREATE`, `DROP`, `INSERT`, `UPDATE`, `DELETE` on the schema |
| `CHANGEZILLA_TEST_HOST`, `CHANGEZILLA_TEST_PORT` | `127.0.0.1`, `3306` | |
| `CHANGEZILLA_TEST_SCHEMA` | `app` | where the test tables are created |

## License

[Apache 2.0](LICENSE)
