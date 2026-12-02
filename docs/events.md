# Events

Each changed row reaches a handler as a `mariadb.Event`. A transaction that touches several rows produces several events, all with the same `GTID`.

## An example

An UPDATE that changes a customer's e-mail in `shop.customers` (from the [example tables](example-tables.md)), as JSON:

```json
{
  "id": "0-1-52/0",
  "gtid": "0-1-52",
  "op": "update",
  "schema": "shop",
  "table": "customers",
  "ts": "2026-12-02T14:03:11Z",
  "binlog": "mysql-bin.000002:18776",
  "pk": {"id": 15},
  "before": {"id": 15, "email": "ana@old.com", "status": "active", "...": "..."},
  "after":  {"id": 15, "email": "ana@new.com", "status": "active", "...": "..."},
  "changed": ["email"]
}
```

## Fields

| Field | JSON | Contents |
| --- | --- | --- |
| `ID` | `id` | `"<gtid>/<row index in the transaction>"`. Unique, and the same if the event is delivered again: use it to discard duplicates |
| `GTID` | `gtid` | the transaction on the server, e.g. `"0-1-52"` |
| `Op` | `op` | `Insert`, `Update` or `Delete` |
| `Schema`, `Table` | `schema`, `table` | where the row is |
| `TS` | `ts` | when the transaction was written to the binlog, in UTC, second precision |
| `Binlog` | `binlog` | the event's `"file:position"`, useful for debugging |
| `PK` | `pk` | only the primary key columns; `{}` if the table has none |
| `Before` | `before` | the row before the change (update and delete) |
| `After` | `after` | the row after the change (insert and update) |
| `Changed` | `changed` | the columns whose value changed (update only) |

| Operation | `Before` | `After` | `Changed` |
| --- | --- | --- | --- |
| insert | — | yes | — |
| update | yes | yes | yes |
| delete | yes | — | — |

Empty fields are left out of the JSON, except `pk`: a table without a primary key shows `"pk": {}`, so consumers see that the key is empty instead of thinking it was forgotten.

**About the `ID`.** The index counts the rows of captured tables within the transaction. For the same set of routes, an event always gets the same `ID`. Changing the routes, and so the captured tables, may change the index of an event read again.

## Operations

```go
mariadb.Insert
mariadb.Update
mariadb.Delete
mariadb.AllOps // routes only: "every operation"
```

An event always has one of the first three. `AllOps` only exists for routes. In JSON and logs, operations show up as text (`"insert"`, `"update"`, `"delete"`), and `Op` can be read back from that text with `json.Unmarshal`. The zero value is not a valid operation, so a route registered with a forgotten operation is not mistaken for `Insert`.

## Column types

The binlog stores neither SQL nor column names, only the values in column order. The library names them using the table's structure, and the values arrive with these Go types:

| Column type | Go type |
| --- | --- |
| `TINYINT` to `BIGINT`, `YEAR`, `BIT` | `int8` ... `int64`, `uint8` ... `uint64` |
| `FLOAT`, `DOUBLE` | `float32`, `float64` |
| `DECIMAL` | `string`, to keep precision (`"-22.9068467"`) |
| `CHAR`, `VARCHAR`, `TEXT`, `JSON` | `string` |
| `ENUM`, `SET` | `string` with the name or names (`"active"`, `"a,c"`) |
| `DATETIME` | `time.Time`: the stored wall clock, labeled UTC |
| `TIMESTAMP` | `time.Time` in UTC |
| `DATE`, `TIME` | `string` (`"2026-11-30"`, `"13:45:00"`) |
| `BINARY`, `VARBINARY`, `BLOB` | `[]byte` |
| `NULL` | `nil` |

Some of these are converted from the format the binlog uses:

| Column | In the binlog | In the event | Why |
| --- | --- | --- | --- |
| `TEXT`, `JSON` | `[]byte` | `string` | `[]byte` in JSON becomes base64: `"Y2Fmw6k="` instead of `"café"` |
| `ENUM` | the option's number (`2`) | the option's name (`"blocked"`) | the number means nothing to consumers; `0`, MariaDB's value for an invalid option, becomes `""` |
| `SET` | one bit per option (`5` = `101`) | comma-separated names (`"a,c"`) | same reason |
| `BLOB`, `BINARY` | `[]byte` | `[]byte`, copied | go-mysql reuses the memory it read the event into; a handler that keeps the value would see it change |
| `TIMESTAMP` | `time.Time` in the consumer machine's time zone | `time.Time` in UTC | the same instant, but the output no longer depends on where the consumer runs |

**`TIMESTAMP` vs. `DATETIME`.** A `TIMESTAMP` is an instant, so it is converted to UTC. A `DATETIME` is a wall clock with no time zone: it arrives labeled UTC and is left as stored, since there is no time zone to convert from.

## Limitations

**Columns are named by the table's current structure.** go-mysql reads each table's columns from the server as they are now. If the consumer is behind and a column was dropped after an event, the binlog row has more values than the table has columns: the extra values show up as `col_3`, `col_4`... instead of crashing the consumer. A column added or dropped in the middle shifts the names of the following ones in older events. If a captured table no longer exists, reading its older events fails with `table is not exist`. This is a limitation of binlog-based CDC, not only of this library.

**Broken rows stop the consumer.** An UPDATE with an odd number of row images, or an unknown action, means a corrupted event. Reading stops with an error and the position is not saved, as with a handler error.
