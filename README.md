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

**First run.** Without a saved position, `Run` and `CatchUp` return `mariadb.ErrNoPosition` instead of starting on their own. On the first run, turn on `StartFromCurrent: true` to start from the current moment. [Decision 10](docs/01-api-design.md#10-without-a-saved-position-the-consumer-fails) explains why.

**Guarantee:** at-least-once delivery, in binlog order. Use `Event.ID` to discard duplicates.

**Server requirements:** MariaDB with `log_bin` on, `binlog_format=ROW` and `binlog_row_image=FULL` (checked on start). The user needs `REPLICATION SLAVE`, `BINLOG MONITOR` and `SELECT` on the captured tables.

A full program using the library is in [`examples/stdout`](examples/stdout). It prints each event as a JSON line.

## Layout

```
changezilla/
├── mariadb/          package mariadb: Config, Event, routes (On), Consumer (Run, CatchUp)
├── store/            package store: Position, PositionStore, File, Memory
│   └── storetest/    contract test any PositionStore must pass
├── docs/             one document per build stage
└── examples/         runnable example program
```

`store` has nothing MariaDB-specific, so other databases can reuse it later.

## Build stages

| Stage | Document | Status |
| --- | --- | --- |
| 1 | [API design](docs/01-api-design.md) | done |
| 2 | [Config and validation](docs/02-config.md) | done |
| 3 | [Event and row conversion](docs/03-event.md) | done |
| 4 | [Position: `store` package](docs/04-position.md) | done |
| 5 | [Routes, translator and `Consumer` (`Run` and `CatchUp`)](docs/05-consumer.md) | done |
| 6 | [Example program and end-to-end validation](docs/06-validation.md) | done |

**Tests.** `go test ./...` needs no database. The integration test runs against a real MariaDB, behind a build tag; [stage 5](docs/05-consumer.md#integration-test) lists its variables:

```bash
go test -tags integration -run Integration -v ./mariadb/
```

## License

[Apache 2.0](LICENSE)
