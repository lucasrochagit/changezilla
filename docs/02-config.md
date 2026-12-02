# Stage 2: Config and validation

This stage creates the `Config` struct, which tells the consumer **which database to read from and how to behave**. With it come three internal functions:

- **`validate`**, which checks the config before any connection;
- **`withDefaults`**, which fills in what was left empty, including a random `ServerID`;
- **`compileTable`**, which turns a name like `"shop.customers"` into the table filter.

Files: [mariadb/config.go](../mariadb/config.go) and [mariadb/config_test.go](../mariadb/config_test.go).

## The fields

```go
type Config struct {
    Host     string // default: 127.0.0.1
    Port     uint16 // default: 3306
    User     string
    Password string
    ServerID uint32 // identity of this consumer as a replica; 0 = random (decision 6)

    StartFromCurrent bool // with no saved position, start from now instead of failing (decision 10)

    Logger *slog.Logger // nil = slog.Default()
}
```

| Field | Required | Notes |
| --- | --- | --- |
| `Host` | no | IP, name (`db.internal`) or IPv6 (`::1`, without brackets). Empty uses `127.0.0.1` |
| `Port` | no | zero uses `3306` |
| `User` | yes | needs `REPLICATION SLAVE`, `BINLOG MONITOR` and `SELECT` on the tables |
| `Password` | no | may be empty if the database user has no password |
| `ServerID` | no | zero draws a random number; set a fixed one where duplicates hurt |
| `StartFromCurrent` | no | turn on for the first run only |
| `Logger` | no | without a logger, the library uses the program's default (`slog.Default()`) |

**What is not here, and why:**

- **The tables.** They come from the routes registered with `On` (decision 2). The library builds the list from them in stage 5.
- **`PositionStore` and `Name`.** `PositionStore` depends on the `store.PositionStore` interface, which only exists in stage 4, and `Name` only matters for the default position file. Both join `Config` there, together with the local-file default. This way each stage compiles on its own and only brings what can already be used.

## Host and port: separate, with defaults

The database address comes in two fields, `Host` and `Port`, and both are optional:

```go
mariadb.Config{User: "cdc"}                                // 127.0.0.1:3306
mariadb.Config{Host: "db.internal", User: "cdc"}           // db.internal:3306
mariadb.Config{Host: "db.internal", Port: 3307, User: "cdc"}
```

**Why separate.** In most applications host and port already arrive separately, in variables like `DB_HOST` and `DB_PORT`. With two fields, nobody needs to build the `"host:port"` text before calling the library, or worry about IPv6, which needs brackets (`[::1]:3306`). The library joins them with `net.JoinHostPort`, which adds the brackets when needed.

**The defaults** are public constants, so users can refer to them:

```go
const (
    DefaultHost = "127.0.0.1"
    DefaultPort = 3306
)
```

The default is `127.0.0.1`, not `localhost`, on purpose. On many machines `localhost` resolves first to the IPv6 address `::1`. If MariaDB listens only on IPv4, as in many containers, connecting to `localhost` fails even with the database up. `127.0.0.1` is always IPv4 and avoids that trap.

**Why the port is a `uint16`.** A port goes from 0 to 65535, exactly what fits in a `uint16`. That type makes the compiler reject impossible values like 99999 or -1, so the library does not need to check the range. Zero, the default value of any number in Go, means "not set" and becomes 3306.

**Host and port are not validated.** A host that does not exist or a wrong port produce an error when connecting, and it is up to the user to configure the address correctly. The library only fills in the defaults when the fields are empty.

## ServerID: fixed or random

Decision 6 made `ServerID` optional. `withDefaults` is where the random number comes from:

```go
const (
    RandomServerIDMin uint32 = 100_000
    RandomServerIDMax uint32 = 999_999
)

func randomServerID() uint32 {
    return RandomServerIDMin + rand.Uint32N(RandomServerIDMax-RandomServerIDMin+1)
}
```

- `rand.Uint32N(n)` returns a number from `0` to `n-1`. With `n` equal to the size of the range, adding `RandomServerIDMin` gives a number from `RandomServerIDMin` to `RandomServerIDMax`, both included.
- `math/rand/v2` is the standard library's random package. It is seeded automatically, so two processes started at the same time do not draw the same sequence. It is not meant for cryptography, which is fine here: the number only has to be unlikely to collide, not hard to guess.
- The range bounds are public constants, so users can recognize a random ID in `SHOW REPLICA HOSTS` (any six-digit number) and keep their fixed IDs out of that range. Decision 6 explains why six digits: rare collisions, readable numbers.

The number is drawn once, when the consumer is created (`New` calls `withDefaults` in stage 5), and kept for the life of that consumer. Stage 5 also logs it on each `Run` and `CatchUp`, so it can be matched to the consumer.

## Logger: `*slog.Logger`

`slog` is the standard library's logging package. Taking a `*slog.Logger` lets the library write to the same place and in the same format as the rest of the application, whether that is text, JSON or a log collector, without forcing a logging library of its own.

Applications that use another logging library plug it in through a `slog.Handler` adapter, which most of them have. For zap, for example:

```go
import "go.uber.org/zap/exp/zapslog"

mariadb.Config{
    // ...
    Logger: slog.New(zapslog.NewHandler(zapLogger.Core())),
}
```

## Validation: everything at once, before connecting

```go
func (c Config) validate() error
```

**Before connecting.** An empty user is a config error. There is no point finding it out after trying to open a network connection, with timeouts and protocol messages in between. Validation runs first and is fast.

**All problems together.** Instead of stopping at the first error, the function collects them all and returns a single message:

```
invalid config: User is required
```

Today `User` is the only required field, so the list has one item. Stage 4 adds a second check (`Name` when the default position file is used), and the message then lists both. Whoever configures fixes everything in one round, without the "fix, run, find the next error" cycle.

How this is done in Go:

```go
var errs []error
// ... each check appends its error to errs ...
return fmt.Errorf("%w: %w", ErrInvalidConfig, errors.Join(errs...))
```

- `errors.Join` joins several errors into one, one per line.
- `%w` "wraps" an error inside another without losing the reference. With two `%w`, the final message carries both `ErrInvalidConfig` and the list of problems.

**`ErrInvalidConfig`: for code, not for people.** The message is for whoever reads the log. For the program to know what kind of error happened, there is a fixed value:

```go
var ErrInvalidConfig = errors.New("invalid config")
```

Callers can test it with `errors.Is`, which looks for the value inside the wrapping:

```go
if errors.Is(err, mariadb.ErrInvalidConfig) {
    // config error: retrying is pointless, it must be fixed
}
```

This is useful, for example, to avoid restarting in a loop a process whose config is wrong.

**What validation checks:** `User` is not empty. `ServerID` is no longer checked, since zero now means "draw one" instead of "forgot to fill in".

## Defaults without side effects

```go
func (c Config) withDefaults() Config
```

Fills in what was left empty: `Host`, `Port`, `ServerID` and `Logger`. The `PositionStore` default comes in stage 4.

The important detail is the receiver `(c Config)`, **by value**. The function gets a copy of the struct, changes the copy and returns it. The caller's `Config` stays exactly as it was. That matters more now: if `withDefaults` wrote the random `ServerID` into the caller's `Config`, reusing that `Config` for a second consumer would give both the **same** "random" number.

## From `"shop.customers"` to the table filter

```go
func compileTable(name string) (*regexp.Regexp, error)
```

go-mysql filters tables with a **regular expression** (regex) applied to the `"schema.table"` text. Users of the library do not write regexes: they write `"shop.customers"` or `"shop.*"`, and the library converts them. The tables are from the [example database](example-tables.md).

| Name | Generated regex | Matches |
| --- | --- | --- |
| `shop.customers` | `^shop\.customers$` | only `shop.customers` |
| `shop.*` | `^shop\..*$` | every table in the `shop` schema |
| `shop.order*` | `^shop\.order.*$` | `shop.orders`, `shop.order_items`... |
| `*.customers` | `^.*\.customers$` | the `customers` table of any schema |

The same regex has two uses: telling go-mysql which tables to capture and, in stage 5, deciding which routes to call for each event.

### Three cares in the conversion

**1. Anchors (`^` and `$`).** A regex without anchors matches any text that *contains* the pattern. `shop\.customers` alone would match `shop.customers_old`, `myshop.customers` and `shop.customers_backup`. go-mysql does not anchor the regex, and in the original program one had to remember to write `^...$` in the config. Now the library always adds the anchors.

**2. Escaping special characters.** In a regex, `.` means "any character" and `$` means "end of text". Without escaping, `shop.customers` would also match `shopXcustomers`. `regexp.QuoteMeta` turns every special character into a literal (`.` becomes `\.`). Then only the asterisk gets a special meaning back: `\*` is replaced by `.*`, "any sequence".

**3. Only known characters.** Each part of the name accepts letters, digits, `_`, `$` and `*`. That covers schema and table names MariaDB accepts without backticks, and rejects common mistakes before running:

| Input | Why it fails |
| --- | --- |
| `customers` | no schema |
| `shop.customers.old` | extra dot |
| `^shop\.(customers\|orders)$` | it is a regex, not a name (the original program's format) |
| `shop.order items` | space |

Without this check, a regex like that would be accepted and turned into a filter that matches nothing. The consumer would run without errors and never deliver an event. Rejecting it right away beats a filter that fails silently.

The limitation: names that only exist between backticks, like a table called `` `my-table` ``, are not supported. That is rare, and it is documented.

## Tests

[config_test.go](../mariadb/config_test.go) uses **table-driven tests**, the most common format in Go: a list of cases, each with input and expected result, and a single loop that runs them all. Adding a case is one new line in the list.

| Test | What it guarantees |
| --- | --- |
| `TestValidate` | a missing `User` produces its error, which always carries `ErrInvalidConfig`; empty password, host, port and `ServerID` are accepted |
| `TestWithDefaults` | the host, port, `ServerID` and `Logger` defaults are filled in, set values are kept, and the original `Config` does not change |
| `TestRandomServerID` | 1000 draws all fall inside the range and are (almost) all different |
| `TestAddr` | host and port become `"host:port"`, defaults included, and IPv6 gets brackets |
| `TestCompileTable` | each pattern matches what it should and does **not** match the near misses (`shop.customers_old`, `myshop.customers`, `shopXcustomers`) |
| `TestCompileTableInvalid` | malformed names, a regex instead of a name and odd characters are rejected |

The "does not match" cases are the most important. They are what proves the anchors and the escaping work.

```bash
go test ./...
```

## Next stage

[Stage 3: Event and row conversion](03-event.md). The shape of the event handed to handlers, the `Insert`, `Update`, `Delete` and `AllOps` constants, and how a binlog row, which is just a list of values, becomes a map keyed by column name.
