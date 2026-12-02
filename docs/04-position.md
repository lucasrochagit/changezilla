# Stage 4: Position

This stage gives the library a **memory**: a way to remember how far it has read the binlog, so it can continue from there after a restart. Four pieces:

| Piece | What it is |
| --- | --- |
| `Position` | the "bookmark": GTID, file and offset |
| `PositionStore` | the interface that saves and loads the bookmark (the "provider") |
| `store.File` and `store.Memory` | the two implementations that ship with the library |
| contract test | checks that an implementation follows the rules the consumer relies on |

Plus two full examples to copy and adapt: Redis and a MariaDB table. And two new `Config` fields: `PositionStore` and `Name`.

## A package of its own: `store`

Everything about keeping the position lives in `github.com/lucasrochagit/changezilla/store`:

```
changezilla/
├── mariadb/
│   └── config.go               Name and PositionStore fields of Config
└── store/
    ├── store.go                Position, PositionStore, TableStore
    ├── file.go                 File
    ├── file_test.go            store.File tests
    ├── memory.go               Memory
    ├── memory_test.go          store.Memory tests
    ├── position_store_test.go  runs the contract on both stores
    └── storetest/
        └── storetest.go        the contract: storetest.Run
```

Users import both packages:

```go
import (
    "github.com/lucasrochagit/changezilla/mariadb"
    "github.com/lucasrochagit/changezilla/store"
)

consumer, err := mariadb.New(mariadb.Config{
    // ...
    PositionStore: store.NewFile("data/position.json"),
})
```

**Why `store.File` and not `store.FileStore`.** In Go the package name is part of every use: whoever reads `store.File` already knows it is a store. `store.FileStore` would repeat the word ("store store"), which the Go style guide advises against. Same logic as `http.Server` (not `http.HTTPServer`) and `bytes.Buffer` (not `bytes.BytesBuffer`). So the constructors are `store.NewFile` and `store.NewMemory`.

**Why a separate package.** The library has two audiences, and each package serves one:

| Who | What they need | Package |
| --- | --- | --- |
| whoever **uses** the consumer | `Config`, `On`, `Run`, `Event` | `mariadb` |
| whoever **implements** a store (Redis, a table...) | `Position`, `PositionStore`, the rules and the contract | `store` and `store/storetest` |

The standard library splits the same way: applications use `database/sql`, and driver authors implement the interfaces in `database/sql/driver`. Whoever writes a store does not need to know go-mysql or the rest of the library. A tool that only reads or fixes the saved position can use `store` without the consumer.

In changezilla the package sits at the module root, not under `mariadb/` (decision 1): nothing in it is MariaDB-specific, so a future `mysql` or `postgres` package can reuse it as is.

**Why the interface lives in `store` too.** The `mariadb` package must create a `store.File` when the field is empty (the default), so `mariadb` imports `store`. If the `PositionStore` interface lived in `mariadb`, `store.File` would have to import `mariadb` to implement it. The two packages would import each other, and Go does not allow import cycles. With the interface next to its implementations, the dependency goes one way only:

```
mariadb ──imports──▶ store
```

The `store` package does not know `mariadb` exists.

## `Position`: the bookmark

```go
type Position struct {
    GTID    string    `json:"gtid"`     // "0-1-415"
    File    string    `json:"file"`     // "mysql-bin.000001"
    Pos     uint32    `json:"pos"`      // 98123
    SavedAt time.Time `json:"saved_at"` // informational only
}
```

The position points to the **last transaction processed in full**, that is, the one whose events have all gone through the handlers. After a restart, reading continues at the next transaction.

There are two ways to say "where I stopped":

- **GTID** (`0-1-415`) is a transaction number the server assigns on each commit, in the `domain-server-sequence` format. It does not depend on which binlog file the transaction is in. If the server switches files, or a replica is promoted to primary, the GTID is still valid. That is why it is the **preferred** way to resume.
- **File and offset** (`mysql-bin.000001:98123`) are the physical address in the binlog. They are the fallback for when the server reports no GTID. In MariaDB the GTID is always on together with the binlog, so in practice the fallback is almost never used. Both are always saved together, and the file and offset always belong to the GTID next to them ([stage 5](05-consumer.md#four-details-that-came-from-reading-go-mysqls-code) explains the one case go-mysql gets wrong).

With more than one GTID domain, the field holds all of them, comma-separated: `0-1-415,1-2-30`. For the library it is just text. The server is the one that interprets it.

`IsZero()` reports whether the position is empty (neither GTID nor file). That is how the library knows "there is no position", which, by decision 10, makes the consumer fail instead of starting from "now".

The JSON format is the same one `cdc_consumer` and the program it came from already write. Their position files keep being read, and there is a test for that.

## `PositionStore`: the interface

```go
type PositionStore interface {
    Load(ctx context.Context) (p Position, ok bool, err error)
    Save(ctx context.Context, p Position) error
}
```

This is the only thing the library knows about storage (decision 3 of stage 1). It calls:

- `Load` **once**, on start, to know where to continue;
- `Save` **after each** processed transaction.

Both calls always come from the same goroutine, one at a time. Implementers do not need to worry about parallel calls.

### The three rules for implementers

**1. "No position" and "could not read" are different things.**

| Situation | Return |
| --- | --- |
| nothing saved yet | `ok=false`, `err=nil` |
| position saved | `ok=true`, `err=nil` |
| network error, corrupted file, permission... | `err` set |

This is the most important rule. If a store returned `ok=false` on a read error, for example with Redis down, the library would understand "first run". With `StartFromCurrent` on, it would start from "now" and skip everything since the last position.

**2. `Save` is atomic.** Either the new position is written in full, or the previous one is kept. There can never be half a position, like a new GTID with an old file, or half a JSON document.

**3. The position does not expire.** A Redis key with a TTL, for example, would make the consumer "forget" where it was after some time stopped.

### `ok` separate from the error

The `(Position, bool, error)` signature follows a Go pattern: the `bool` says whether the value exists and the `error` says whether something went wrong. It is the same pattern as `value, ok := m[key]`, with an error added. The alternative would be a special error, like `ErrNotFound`, for "no position". But then every implementation would have to remember to return exactly that error, and a generic `return nil, err` would turn into "first run" by mistake. With the `bool`, the normal case ("nothing saved") never goes through an error.

## `store.File`: the default

Keeps the position in a JSON file:

```json
{
  "gtid": "0-1-415",
  "file": "mysql-bin.000001",
  "pos": 98123,
  "saved_at": "2026-11-30T14:02:11.482Z"
}
```

For any path:

```go
PositionStore: store.NewFile("/var/lib/my-app/position.json"),
```

### The default, and the new `Name` field

When `PositionStore` is nil, `withDefaults` creates a `store.File` named after the consumer:

```go
mariadb.Config{
    User: "cdc",
    Name: "customers", // → changezilla-position-customers.json, in the working directory
}
```

| Field | Required | Notes |
| --- | --- | --- |
| `Name` | when `PositionStore` is nil | letters, digits, `_` and `-` |
| `PositionStore` | no | nil uses `store.File` at `changezilla-position-<Name>.json` |

**Why a name, and not the `ServerID` as in the source project.** The name keeps two consumers in the same directory from sharing a file. The source used the `ServerID` for that, but a random `ServerID` (decision 6) changes on every start: the file name would change too, and every restart would find no position.

**Why only those characters.** The name goes into a file name. Rejecting `/`, `..` and spaces keeps a config mistake from writing the file somewhere else (`"../customers"`), and keeps the name valid on any operating system.

**Validation.** Two new checks join `validate`, and a `Config{}` now reports every problem at once, as stage 2 promised:

```
invalid config: User is required
Name is required when PositionStore is not set: it names the default position file
```

With a `PositionStore` set, `Name` is optional. If it is set anyway, its format is still checked, so a bad value does not wait to surface until someone removes the store.

Stage 5 logs a warning whenever the default file is in use, because in a container without a volume it disappears on every deploy.

### How `Save` is atomic

Writing straight into the final file is not safe: if the process dies mid-write, the file is left half-written and the position is lost. So `Save` takes three steps:

```
1. write everything to changezilla-position-customers.json.tmp
2. Sync: force the operating system to write the .tmp to disk
3. Rename: replace the final file with the .tmp
```

- **Rename is atomic on the file system.** Whoever opens the file sees the whole old content or the whole new one, never a mix. If the process dies before the rename, only a stray `.tmp` is left, and the final file still has the previous position.
- **`Sync` before the rename** exists because the operating system keeps writes in memory and flushes them to disk later. Without `Sync`, a power loss right after the rename could leave the renamed file empty.

### `Load`: a corrupted file is an error

| Situation | Result |
| --- | --- |
| file does not exist | `ok=false`: nothing saved yet |
| file with valid JSON | the position, `ok=true` |
| file with broken JSON | **error**: `position file ... is corrupted` |

The third case follows rule 1: a file that exists but cannot be read is not a "first run". Someone needs to look.

**Known limitation:** after the rename, `store.File` does not force the **directory** to disk (an `fsync` of the directory). On a power loss at exactly that moment, some file systems may "undo" the rename. The result is going back to the previous position and reprocessing one transaction, which at-least-once delivery already covers.

## `store.Memory`: for tests

Keeps the position in a variable. It is lost when the process exits. It is for tests and for trying the library without creating files. It uses a `sync.Mutex`, which makes sure only one goroutine touches the variable at a time. The library does not call the store in parallel, but a test may want to read the position while the consumer runs.

## `TableStore`: optional loop protection

```go
type TableStore interface {
    PositionTable() string // "schema.table"
}
```

If the position is saved in a table **of the same database being captured**, a route that captures that table creates a cycle. Each `Save` writes a row, that write becomes an event, the event triggers another `Save`, and so on forever.

A store that writes to a table can implement this method. In stage 5, the consumer checks on start whether any route matches that table and, if so, refuses to start. It is **optional**: Go finds out at run time whether the store has the method, with `s.(store.TableStore)`. Stores that do not implement it lose nothing; they just do not get the check.

## The contract test: `storetest`

The rules above apply to any store, including ones not written yet, inside or outside the library. Instead of each store rewriting the same tests, the [store/storetest](../store/storetest/storetest.go) package ships the contract:

```go
func Run(t *testing.T, newStore func(t *testing.T) store.PositionStore)
```

In the library, [store/position_store_test.go](../store/position_store_test.go) runs the contract on both ready stores:

```go
func TestFileContract(t *testing.T) {
    storetest.Run(t, func(t *testing.T) store.PositionStore {
        return store.NewFile(filepath.Join(t.TempDir(), "position.json"))
    })
}

func TestMemoryContract(t *testing.T) {
    storetest.Run(t, func(t *testing.T) store.PositionStore {
        return store.NewMemory()
    })
}
```

In a project that writes its own store, usage is the same:

```go
func TestRedisStoreContract(t *testing.T) {
    storetest.Run(t, func(t *testing.T) store.PositionStore {
        return positions.NewRedisStore(rdb, "test:"+t.Name())
    })
}
```

`newStore` returns a **new, empty** store on every call, so one case does not interfere with another. `t.TempDir()` creates a temporary directory Go deletes at the end of the test.

| Case | What it checks |
| --- | --- |
| `empty store returns ok=false` | rule 1: empty returns `ok=false` **without an error** |
| `save then load` | what was saved comes back the same |
| `second save replaces the first` | the second `Save` replaces the first instead of being ignored |
| `gtid with several domains` | a long GTID with commas is not cut or changed |
| `file and pos without gtid` | the fallback position (file and offset, no GTID) also works |

`SavedAt` is not compared, because each store may fill it in its own way.

**The contract catches real bugs.** To check, `storetest.Run` was run against two stores broken on purpose:

- **One that ignored the second `Save`:** the `second save replaces the first` case failed.
- **One that returned an error when there was no position:** the `empty store returns ok=false` case failed.

**Why `storetest` is a package and not a `_test.go` file.** Go never lets a package import another package's `_test.go` files. If the contract lived only in `position_store_test.go`, a store written in another project could not use it. As a regular package, any test can import it.

It sits in its own package, not inside `store`, because it imports `testing`. Whoever uses only `store` in production does not carry test code along. The standard library does the same with `testing/fstest`, which checks implementations of `fs.FS`.

**`_test.go` files and the `store_test` package.** The tests in `store/` declare `package store_test`, not `package store`. The `_test` suffix creates a separate package that only sees what `store` exports and uses the library from the outside, like any user would. So the tests also prove the public API is enough.

## Examples: Redis and a MariaDB table

These two stores **are not part of the library** (decision 3): they would bring dependencies, like the Redis client, to everyone. They are here as full examples, ready to copy into your project.

Both were compiled against the library as written here and passed `storetest.Run` against real servers: a local Redis 8 and MariaDB 11.8, in a test table created and dropped right after. The MariaDB store also rejected an invalid table name (`app.x; DROP TABLE y`) and reported its table through `PositionTable()`.

### Redis

Uses `github.com/redis/go-redis/v9`.

```go
package positions

import (
    "context"
    "encoding/json"
    "errors"
    "fmt"

    "github.com/lucasrochagit/changezilla/store"
    "github.com/redis/go-redis/v9"
)

// RedisStore keeps the position as JSON in a Redis key.
type RedisStore struct {
    client redis.UniversalClient
    key    string
}

var _ store.PositionStore = (*RedisStore)(nil)

// NewRedisStore takes an already configured client and the key,
// e.g. "changezilla:customers:position".
func NewRedisStore(client redis.UniversalClient, key string) *RedisStore {
    return &RedisStore{client: client, key: key}
}

func (s *RedisStore) Load(ctx context.Context) (store.Position, bool, error) {
    data, err := s.client.Get(ctx, s.key).Bytes()
    if errors.Is(err, redis.Nil) { // the key does not exist: no position yet
        return store.Position{}, false, nil
    }
    if err != nil {
        return store.Position{}, false, err
    }
    var p store.Position
    if err := json.Unmarshal(data, &p); err != nil {
        return store.Position{}, false, fmt.Errorf("corrupted position in key %s: %w", s.key, err)
    }
    return p, !p.IsZero(), nil
}

func (s *RedisStore) Save(ctx context.Context, p store.Position) error {
    data, err := json.Marshal(p)
    if err != nil {
        return err
    }
    return s.client.Set(ctx, s.key, data, 0).Err() // 0 = no expiration
}
```

Usage:

```go
rdb := redis.NewClient(&redis.Options{Addr: "redis:6379"})
consumer, err := mariadb.New(mariadb.Config{
    // ...
    PositionStore: positions.NewRedisStore(rdb, "changezilla:customers:position"),
})
```

Design notes:

- **`var _ store.PositionStore = (*RedisStore)(nil)`** does nothing at run time. It is a compile-time check: if the type stops having both methods, the code does not compile.
- **The store takes a ready client**, not an address and a password. TLS, Cluster, Sentinel and connection pooling stay with the application, which probably already has a Redis client. `redis.UniversalClient` accepts a plain, cluster or sentinel client.
- **`redis.Nil`** is how go-redis says "the key does not exist". It is the only case that becomes `ok=false` (rule 1).
- **`SET` is atomic** (rule 2), and the `0` in the last argument means no expiration (rule 3).
- **Operations:** Redis needs persistence on (AOF or RDB). Without it, a Redis restart wipes the position. By decision 10 that becomes a visible error on the next start, but it still needs someone to step in.

### MariaDB table

Uses `database/sql` with the `github.com/go-sql-driver/mysql` driver.

The table has one row per consumer, so several consumers can share it:

```sql
CREATE TABLE shop.cdc_positions (
  consumer VARCHAR(100)  NOT NULL PRIMARY KEY,  -- consumer name
  gtid     VARCHAR(1024) NOT NULL DEFAULT '',   -- may hold several domains
  file     VARCHAR(255)  NOT NULL DEFAULT '',
  pos      INT UNSIGNED  NOT NULL DEFAULT 0,
  saved_at TIMESTAMP(6)  NOT NULL
);
```

```go
package positions

import (
    "context"
    "database/sql"
    "errors"
    "fmt"
    "regexp"

    "github.com/lucasrochagit/changezilla/store"
)

// MariaDBStore keeps the position in a row of a MariaDB table.
// One row per consumer, so several consumers share the table.
type MariaDBStore struct {
    db       *sql.DB
    table    string // "schema.table"
    consumer string
}

var (
    _ store.PositionStore = (*MariaDBStore)(nil)
    _ store.TableStore    = (*MariaDBStore)(nil) // turns on the loop protection
)

var tableName = regexp.MustCompile(`^[A-Za-z0-9_]+\.[A-Za-z0-9_]+$`)

// NewMariaDBStore takes an open connection, the table ("schema.table")
// and the name of this consumer inside it.
func NewMariaDBStore(db *sql.DB, table, consumer string) (*MariaDBStore, error) {
    // the table name goes into the SQL as text, so only letters, digits
    // and _ are accepted (prevents SQL injection through config)
    if !tableName.MatchString(table) {
        return nil, fmt.Errorf(`table %q: use "schema.table"`, table)
    }
    return &MariaDBStore{db: db, table: table, consumer: consumer}, nil
}

func (s *MariaDBStore) PositionTable() string { return s.table }

func (s *MariaDBStore) Load(ctx context.Context) (store.Position, bool, error) {
    var p store.Position
    err := s.db.QueryRowContext(ctx,
        "SELECT gtid, file, pos, saved_at FROM "+s.table+" WHERE consumer = ?", s.consumer,
    ).Scan(&p.GTID, &p.File, &p.Pos, &p.SavedAt)
    if errors.Is(err, sql.ErrNoRows) { // no row: no position yet
        return store.Position{}, false, nil
    }
    if err != nil {
        return store.Position{}, false, err
    }
    return p, !p.IsZero(), nil
}

// Save is a single statement: it inserts the first time and updates after.
// A single statement is already atomic, no transaction needed.
func (s *MariaDBStore) Save(ctx context.Context, p store.Position) error {
    _, err := s.db.ExecContext(ctx,
        "INSERT INTO "+s.table+" (consumer, gtid, file, pos, saved_at) "+
            "VALUES (?, ?, ?, ?, UTC_TIMESTAMP(6)) "+
            "ON DUPLICATE KEY UPDATE gtid = VALUES(gtid), file = VALUES(file), "+
            "pos = VALUES(pos), saved_at = VALUES(saved_at)",
        s.consumer, p.GTID, p.File, p.Pos)
    return err
}
```

Usage:

```go
db, err := sql.Open("mysql", "writer:password@tcp(db:3306)/shop?parseTime=true")
posStore, err := positions.NewMariaDBStore(db, "shop.cdc_positions", "customers")
consumer, err := mariadb.New(mariadb.Config{
    // ...
    PositionStore: posStore,
})
```

Design notes:

- **A different connection from the consumer's.** The `cdc` user only has read permissions, and the store needs to write. The `*sql.DB` comes ready from the application, like the Redis client.
- **`?parseTime=true` in the connection** makes the driver return `TIMESTAMP` as `time.Time`. Without it, scanning `saved_at` fails.
- **`ON DUPLICATE KEY UPDATE`** is an *upsert*. The first time it inserts the row; after that, since `consumer` is the primary key, it updates the same row. It is a single statement, so atomic (rule 2).
- **`sql.ErrNoRows`** is the only case that becomes `ok=false` (rule 1).
- **The table name is validated.** It goes into the SQL as text, because table names cannot be passed as `?`. Accepting only letters, digits and `_` keeps a wrong or malicious config from injecting SQL.
- **The table is not created automatically.** The `CREATE TABLE` runs as a migration. Creating it on the fly would need the `CREATE` privilege and would hide a schema change.
- **`PositionTable()`** turns on the loop protection. With the store in `shop.cdc_positions`, a route `On("shop.*", ...)` would make the consumer refuse to start, which is exactly the dangerous case.
- **If the table is on the captured server**, each `Save` is also a transaction in the binlog. The number of transactions doubles, which is acceptable, but worth knowing.

## Tests

| File | Test | What it guarantees |
| --- | --- | --- |
| `position_store_test.go` | `TestFileContract` | `store.File` follows the contract |
| | `TestMemoryContract` | `store.Memory` follows the contract |
| `file_test.go` | `TestFileSurvivesReopen` | a new `store.File` on the same path reads what the previous one saved (as after a restart), creates missing directories, fills in `SavedAt` and leaves no `.tmp` behind |
| | `TestFileCorruptedIsError` | broken JSON is an error, not "no position" |
| | `TestFileReadsExistingFormat` | a file in the format written by `cdc_consumer` is still read |
| | `TestFileSaveFailsOnBadPath` | if the directory cannot be created, `Save` returns the error instead of swallowing it |
| `memory_test.go` | `TestMemorySetsSavedAt` | `SavedAt` is filled in on `Save` |
| | `TestMemoryConcurrentAccess` | 50 `Save` and 50 `Load` in parallel, with no data race |
| `mariadb/config_test.go` | `TestValidate` | `Name` is required without a `PositionStore`, optional with one, and rejects `/` and spaces; an empty `Config` lists every problem |
| | `TestWithDefaults` | without `PositionStore`, the default is `store.File` at `changezilla-position-customers.json`; a store that is set is kept |

The concurrent access test only proves something with Go's **race detector** on. It watches memory accesses during the test and fails if two goroutines touch the same variable without protection:

```bash
go test -race ./...
```

## Next stage

[Stage 5: routes, translator and `Consumer`](05-consumer.md). The stage that ties everything together:

- `New` and the `On` routes;
- the bridge to go-mysql, which reads the binlog and fills in `ID`, `GTID`, `TS` and `Binlog` in each event;
- the startup checks (`binlog_row_image`, the `TableStore` loop);
- where to start (saved position, `ErrNoPosition` or `StartFromCurrent`);
- `Run`, `CatchUp` and a clean shutdown.
