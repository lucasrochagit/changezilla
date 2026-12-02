# stdout example

A small program that uses changezilla to read row changes from the MariaDB binlog and print **one JSON line per changed row** to stdout. Logs go to stderr, so the output can be piped:

```bash
make run | jq 'select(.op == "delete")'
```

It is the program the library was extracted from, rewritten on top of it: everything left here is what belongs to the program (reading the environment, printing each event, handling `Ctrl+C`).

## Running

```bash
cp .env.example .env   # fill CDC_DB_PASSWORD
make run-from-now      # first run only: no saved position yet, start from now
make run               # later runs: resume from data/position.json (Ctrl+C to stop)
make catch-up          # read everything since the saved position up to now, then exit
```

Without a saved position, `make run` stops with `ErrNoPosition` and a hint to use `make run-from-now`. That is on purpose ([why](../../docs/design.md#without-a-saved-position-the-consumer-fails)): a lost position file becomes a visible error instead of a silent gap.

## Variables

| Variable | Default | Notes |
| --- | --- | --- |
| `CDC_DB_PASSWORD` | (required) | |
| `CDC_DB_USER` | `cdc` | needs `REPLICATION SLAVE`, `BINLOG MONITOR` and `SELECT` on the tables |
| `CDC_DB_HOST`, `CDC_DB_PORT` | `127.0.0.1`, `3306` | the library's defaults |
| `CDC_SERVER_ID` | empty: random | set a fixed number (e.g. `1001`) where running twice by mistake must be noticed |
| `CDC_TABLES` | `app.users,app.user_addresses` | comma-separated `schema.table`; `*` is a wildcard |
| `CDC_POSITION_FILE` | `data/position.json` | |
| `CDC_MODE` | `run` | `run`: real time until `Ctrl+C`; `catchup`: up to now, then exit |
| `CDC_START_FROM_CURRENT` | `false` | prefer `make run-from-now` over leaving it on |
| `LOG_LEVEL` | `info` | `debug` also shows go-mysql's connection details |

The variable names are the same as in the `cdc-consumer` program from the source project, so its `.env` and its position file keep working.

## Output

One line per changed row (pretty-printed here):

```json
{
  "id": "0-1-954/0",
  "gtid": "0-1-954",
  "op": "update",
  "schema": "app",
  "table": "user_addresses",
  "ts": "2026-12-02T19:22:56Z",
  "binlog": "mysql-bin.000002:18776",
  "pk": {"id": 110},
  "before": {"suite": "Bloco B, Apto 701", "...": "..."},
  "after": {"suite": "Bloco C, Apto 1004", "...": "..."},
  "changed": ["suite"]
}
```

[docs/events.md](../../docs/events.md) describes every field and the Go type of each column.
