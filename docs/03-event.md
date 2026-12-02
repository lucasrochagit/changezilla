# Stage 3: Event and row conversion

This stage defines **what handlers receive**: the `Event` type, the operation constants, and the conversion of a binlog row into a readable event.

Files: [mariadb/event.go](../mariadb/event.go) and [mariadb/event_test.go](../mariadb/event_test.go).

This is the first stage that imports go-mysql (`github.com/go-mysql-org/go-mysql`, v1.17.0), for its table structure (`schema.Table`) and its action names (`canal.InsertAction`...).

## The path from a row to an event

The binlog stores neither SQL nor column names. For each changed row it stores **only the values, in the table's column order**. An UPDATE that changes a customer's e-mail in `shop.customers` (from the [example database](example-tables.md)) arrives roughly like this:

```
action: update
rows:   [ [15, "Ana Lima", "ana@old.com", "+55 21 9...", 1, ...],   ← before
          [15, "Ana Lima", "ana@new.com", "+55 21 9...", 1, ...] ]  ← after
```

Note the `1` in the `status` position: it is an `ENUM`, and the binlog stores the option's number, not its name. The section on `normalize` explains.

This stage turns that into:

```json
{
  "op": "update",
  "schema": "shop",
  "table": "customers",
  "pk": {"id": 15},
  "before":  {"id": 15, "email": "ana@old.com", "status": "active", "...": "..."},
  "after":   {"id": 15, "email": "ana@new.com", "status": "active", "...": "..."},
  "changed": ["email"]
}
```

Two functions, one after the other:

```
raw binlog rows ──splitRows──▶ individual changes ──newEvent──▶ Event
```

The fields that depend on **where** the row is in the binlog (`ID`, `GTID`, `TS` and `Binlog`) stay empty here. The binlog reader fills them in stage 5, because only it knows which transaction it is in.

## Operations: `Op`

```go
type Op uint8

const (
    Insert Op = iota + 1 // 1
    Update               // 2
    Delete               // 3

    AllOps // 4: only valid in routes, "every operation"
)
```

**`iota + 1`.** `iota` is a counter Go increments on each line of a `const` block: 0, 1, 2, 3. Adding 1 makes the constants 1, 2, 3 and 4. Zero is left out on purpose: it is the value an `Op` has when nobody filled it in. That way a route registered with a forgotten operation is not mistaken for `Insert`.

**One operation per route, or all** (decision 9 of stage 1). There are no combinations. Two internal functions apply this rule:

```go
// does the route want this event?
func (o Op) matches(e Op) bool { return o == AllOps || o == e }

// can the value be used in a route? (Insert, Update, Delete or AllOps)
func (o Op) validRoute() bool { return o >= Insert && o <= AllOps }
```

In stage 5, `matches` decides which routes receive each event, and `validRoute` rejects routes registered with a value that is not one of the four constants, like `mariadb.Op(9)`.

**`AllOps` never appears in an event.** An event always has a concrete operation. `AllOps` is only a way for a route to say "I want all of them".

**As text.** In logs and JSON, the operation shows up by name, not by number:

| Value | `String()` | In JSON |
| --- | --- | --- |
| `Insert`, `Update`, `Delete` | `insert`, `update`, `delete` | `"insert"`, `"update"`, `"delete"` |
| `AllOps` | `all` | `"all"` (only if someone serializes a route) |
| `0` or another number | `Op(0)`, `Op(9)` | error when building the JSON |

This comes from two methods with special names: `MarshalText` and `UnmarshalText`. The `encoding/json` package looks for them and, if present, uses them to turn the value into text and back. So the event's JSON has `"op": "update"`, and whoever receives that JSON in Go can read it back into an `Op`.

## `Event`

```go
type Event struct {
    ID      string         `json:"id"`     // "<gtid>/<index>", to discard duplicates
    GTID    string         `json:"gtid"`
    Op      Op             `json:"op"`
    Schema  string         `json:"schema"`
    Table   string         `json:"table"`
    TS      time.Time      `json:"ts"`
    Binlog  string         `json:"binlog"`
    PK      map[string]any `json:"pk"`
    Before  map[string]any `json:"before,omitempty"`
    After   map[string]any `json:"after,omitempty"`
    Changed []string       `json:"changed,omitempty"`
}
```

The fields and JSON tags are **the same** as in the source project (`cdc_consumer`) and the program it was extracted from. That is on purpose: the example program in stage 6 prints the same JSON, so anything that already consumes that output keeps working.

Details:

- **`omitempty`** leaves the field out of the JSON when it is empty. An insert has no `before`, so the field does not even show up.
- **`PK` has no `omitempty`.** A table without a primary key shows `"pk": {}`. Consumers see explicitly that the key is empty, instead of thinking the field was forgotten.
- **`map[string]any`.** A row can have any column, of any type, so the map uses `any`, Go's "any type". The type table below says what to expect for each column.

## `splitRows`: one change per row

go-mysql delivers a binlog event with **several rows at once**: a three-row `INSERT` arrives as a single event with three rows. For UPDATE, the list comes in pairs:

```
insert: [row1, row2, ...]
delete: [row1, row2, ...]
update: [before1, after1, before2, after2, ...]
```

`splitRows` undoes that and returns one change per row, each with the operation, the "before" and the "after":

```go
type rowChange struct {
    op     Op
    before []any // nil on insert
    after  []any // nil on delete
}
```

**Two cases are errors:**

- **UPDATE with an odd number of rows.** The pairs would be broken. The original program just ignored the leftover row. Now it is an error, because it would mean a corrupted event, and going on silently could deliver one row's "before" with another row's "after".
- **Unknown action.** go-mysql only produces `insert`, `update` and `delete`. Anything else means something unexpected, and stopping beats guessing.

An error here stops the consumer without saving the position, like any handler error.

## `newEvent`: from a list of values to the event

```go
func newEvent(t *schema.Table, c rowChange) Event
```

It takes the table's structure (`schema.Table`, which go-mysql reads with `SHOW COLUMNS` and keeps cached) and a change. From there:

| Field | Where it comes from |
| --- | --- |
| `Before`, `After` | `rowToMap`: the value at position `i` gets the name of column `i` |
| `PK` | `primaryKey`: only the primary key columns. Uses the "after" or, on delete, the "before" |
| `Changed` | `changedColumns`: compares before and after column by column; update only |

**Column without a name: `col_N`.** go-mysql names columns using the table's **current** structure. If the consumer is behind and a column was dropped after the event, the binlog row has more values than the table has columns. The extra value shows up as `col_3`, `col_4`... instead of crashing the consumer. This is a known limitation of binlog-based CDC, not only of this library.

## `normalize`: types the binlog stores poorly

The binlog stores some types in a format meant for the database, not for readers. `normalize` fixes five cases:

| Column | How it arrives from the binlog | How it is in the event | Why |
| --- | --- | --- | --- |
| `TEXT`, `JSON` | `[]byte` | `string` | `[]byte` in JSON becomes base64: `"Y2Fmw6k="` instead of `"café"` |
| `ENUM` | the option's number (`2`) | the option's name (`"blocked"`) | the number means nothing to consumers |
| `SET` | a number where each bit is an option (`5` = `101`) | comma-separated names (`"a,c"`) | same reason |
| `BLOB`, `BINARY` | `[]byte` | `[]byte`, **copied** | see below |
| `TIMESTAMP` | `time.Time` in the machine's local time zone | `time.Time` in UTC | the same instant, but the output no longer depends on where the consumer runs |

**How the library knows it is TEXT.** go-mysql classifies `VARCHAR`, `TEXT` and `BLOB` all as `TYPE_STRING`. The column's original type (`RawType`, like `"text"` or `"blob"`) is what separates text from binary. In MariaDB a `JSON` column is really a `LONGTEXT`, so it becomes a string too.

**ENUM and SET.**
- An ENUM stores the option's position starting at 1. Zero is the special value MariaDB uses when an invalid option was written, and becomes `""`.
- A SET uses one bit per option. With options `[a b c]`, the value `5` in binary is `101`: bit 0 (`a`) and bit 2 (`c`) are set, so the result is `"a,c"`.

**`TIMESTAMP` vs `DATETIME`.** MariaDB stores a `TIMESTAMP` as an instant (seconds since 1970, in UTC), and go-mysql hands it over in the time zone of the machine running the consumer. The same row would print `2026-12-02T12:04:05-03:00` on one machine and `2026-12-02T15:04:05Z` on another. Both are the same instant, but consumers comparing text would see two different values. `normalize` converts it to UTC. A `DATETIME` is different: it stores a wall clock with no time zone. go-mysql hands it over labeled UTC, and `normalize` leaves it alone, since there is no time zone to convert from. This was found while checking stage 5 against a real MariaDB.

**Why copy the BLOB.** The `[]byte` go-mysql hands over points to the memory area where it read the event, and that area is reused for the next one. A handler that kept the value to use later, for example in a list, could find different content there. `bytes.Clone` makes a copy owned by the event. With TEXT this already happens naturally: converting `[]byte` to `string` always copies.

### Type of each column in the event

| Column type | Go type |
| --- | --- |
| `TINYINT` to `BIGINT`, `YEAR`, `BIT` | `int8` ... `int64`, `uint8` ... `uint64` |
| `FLOAT`, `DOUBLE` | `float32`, `float64` |
| `DECIMAL` | `string`, to keep precision (`"-22.9068467"`) |
| `CHAR`, `VARCHAR`, `TEXT`, `JSON` | `string` |
| `ENUM`, `SET` | `string` with the name or names |
| `DATETIME` | `time.Time`: the stored wall clock, labeled UTC |
| `TIMESTAMP` | `time.Time` in UTC |
| `DATE`, `TIME` | `string` (`"2026-11-30"`, `"13:45:00"`) |
| `BINARY`, `VARBINARY`, `BLOB` | `[]byte` |
| `NULL` | `nil` |

This table is also in the `Event` type's comment, so it shows up in `go doc`.

## Tests

| Test | What it guarantees |
| --- | --- |
| `TestOpString` | name of each operation, of `AllOps` and of invalid values |
| `TestOpMatches` | `AllOps` matches everything; each operation matches only itself |
| `TestOpValidRoute` | the four constants are accepted in routes; 0 and other numbers are not |
| `TestOpJSON` | `"update"` in JSON, reading `"delete"` back, errors for unknown names, for combinations like `"insert\|update"` and for `Op(0)` |
| `TestSplitRows` | insert and delete row by row, update in pairs, error on an odd count and on an unknown action |
| `TestNewEvent` | PK, before, after and `changed` for each operation; delete takes the key from "before"; an extra column becomes `col_3` |
| `TestNewEventWithoutPrimaryKey` | a table without a key produces an empty `PK`, not `nil` |
| `TestNormalize` | TEXT and JSON become strings, BLOB and BINARY stay bytes, ENUM and SET become names (including the 0 case), TIMESTAMP becomes UTC, DATETIME and numbers do not change |
| `TestNormalizeCopiesBytes` | changing the original memory afterwards does not affect the event's value |
| `TestEventJSON` | the final JSON has `"op":"update"`, `"pk":{"id":1}` and `"changed":["email"]` |

These tests use hand-built tables, with no database. Normalization is also checked against a real MariaDB in stage 5, with a test table holding TEXT, ENUM, SET and BLOB.

```bash
go test ./...
```

## Next stage

[Stage 4: Position](04-position.md). The `store` package with the `PositionStore` interface, `store.File` (the default, named after the consumer's `Name`), `store.Memory`, the contract test, and the Redis and MariaDB examples.
