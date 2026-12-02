# Position stores

The consumer remembers how far it has read the binlog through a **position store**, so it can continue from there after a restart. The library ships two stores and an interface for writing your own.

## `Position`

```go
type Position struct {
    GTID    string    `json:"gtid"`     // "0-1-415"
    File    string    `json:"file"`     // "mysql-bin.000001"
    Pos     uint32    `json:"pos"`      // 98123
    SavedAt time.Time `json:"saved_at"` // informational only
}
```

The position points to the **last transaction processed in full**, the one whose events have all gone through the handlers. After a restart, reading continues at the next transaction.

- **GTID** (`0-1-415`) is a transaction number the server assigns on each commit, in the `domain-server-sequence` format. It does not depend on which binlog file the transaction is in, so it stays valid when the server switches files or a replica is promoted. It is the way the consumer resumes. With more than one GTID domain, the field holds all of them, comma-separated: `0-1-415,1-2-30`.
- **File and offset** (`mysql-bin.000001:98123`) are the physical address in the binlog, saved together with the GTID and always matching it. They are the fallback when the server reports no GTID, which on MariaDB practically never happens.

`IsZero()` reports whether the position is empty (neither GTID nor file).

## Choosing a store

| Store | Where the position lives | Use for |
| --- | --- | --- |
| `store.File` | a local JSON file | the default; a process with a persistent disk or volume |
| `store.Memory` | a variable, lost when the process exits | tests, trying the library |
| your own | Redis, a table, anything | containers without a volume, several instances, central storage |

### `store.File`

```go
PositionStore: store.NewFile("/var/lib/my-app/position.json"),
```

```json
{
  "gtid": "0-1-415",
  "file": "mysql-bin.000001",
  "pos": 98123,
  "saved_at": "2026-11-30T14:02:11.482Z"
}
```

**The default.** When `Config.PositionStore` is nil, the consumer uses a `store.File` named after `Config.Name`, in the working directory:

```go
mariadb.Config{
    User: "cdc",
    Name: "customers", // → changezilla-position-customers.json
}
```

`Name` is then required, and accepts letters, digits, `_` and `-`, so it cannot point the file somewhere else (`"../customers"`). Each start logs a warning while the default is in use: in a container without a volume, the file disappears on every deploy.

**`Save` is atomic.** It writes to a `.tmp` file, calls `Sync` to force it to disk, then renames it over the final file. Rename is atomic on the file system, so whoever opens the file sees the whole old position or the whole new one. If the process dies before the rename, the final file keeps the previous position.

**A corrupted file is an error**, never "no position": someone needs to look. A missing file is "nothing saved yet".

Known limitation: after the rename, the directory is not synced to disk. A power loss at exactly that moment may, on some file systems, undo the rename. The consumer then goes back one position and reads one transaction again, which at-least-once delivery already covers.

### `store.Memory`

Keeps the position in memory, protected by a mutex, so a test can read it while the consumer runs.

## Writing your own store

```go
type PositionStore interface {
    Load(ctx context.Context) (p Position, ok bool, err error)
    Save(ctx context.Context, p Position) error
}
```

The consumer calls `Load` once, on start, and `Save` after each processed transaction, always from the same goroutine, one call at a time. `Save` gets a context that is never cancelled, so the last position is saved even while the consumer shuts down.

### The three rules

**1. "No position" and "could not read" are different things.**

| Situation | Return |
| --- | --- |
| nothing saved yet | `ok=false`, `err=nil` |
| position saved | `ok=true`, `err=nil` |
| network error, corrupted data, permission... | `err` set |

This is the most important rule. A store that returned `ok=false` with Redis down would look like a first run, and with `StartFromCurrent` on, the consumer would skip everything since the last position. The `bool` keeps the normal case ("nothing saved") out of the error path, so a generic `return ..., err` cannot turn into "first run" by mistake.

**2. `Save` is atomic.** Either the new position is written in full, or the previous one is kept. Never a new GTID with an old file, or half a JSON document.

**3. The position does not expire.** A Redis key with a TTL would make the consumer forget where it was after some time stopped.

### Check it with `storetest`

The `store/storetest` package runs the rules against any store:

```go
func TestMyStoreContract(t *testing.T) {
    storetest.Run(t, func(t *testing.T) store.PositionStore {
        return newMyStore(t) // a new, empty store on every call
    })
}
```

| Case | What it checks |
| --- | --- |
| empty store returns ok=false | rule 1: empty returns `ok=false` without an error |
| save then load | what was saved comes back the same |
| second save replaces the first | the second `Save` is not ignored |
| gtid with several domains | a long GTID with commas is not cut or changed |
| file and pos without gtid | the fallback position also works |

`SavedAt` is not compared, because each store may fill it in its own way. The library's own stores run the same contract. It follows the standard library's `testing/fstest`, which checks implementations of `fs.FS`.

### `TableStore`: loop protection

If the position is saved in a table of the same database being captured, a route that captures that table creates a cycle: each `Save` writes a row, the write becomes an event, the event triggers another `Save`, forever. A store that writes to a table can say which one:

```go
type TableStore interface {
    PositionTable() string // "schema.table"
}
```

`Run` and `CatchUp` then refuse to start if a route matches that table. It is optional: stores that do not implement it just do not get the check.

## Examples: Redis and a MariaDB table

These stores are not part of the library, so it does not pull their dependencies into every project. Copy them into your project and adapt. Both pass `storetest.Run` against a real Redis 8 and MariaDB 11.8.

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
- **Operations:** Redis needs persistence on (AOF or RDB). Without it, a Redis restart wipes the position. The consumer then fails with `ErrNoPosition` on the next start instead of skipping events, but someone still needs to step in.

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
