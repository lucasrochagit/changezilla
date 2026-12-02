# .env is sourced by the shell (not by make), so values with $ or () work when quoted.
LOAD_ENV = set -a; [ -f .env ] && . ./.env; set +a;
BIN := bin/stdout

.PHONY: run run-from-now catch-up build test reset-position

## run: read changes from the binlog in real time and print JSON lines (Ctrl+C to stop)
run:
	@$(LOAD_ENV) go run .

## run-from-now: first run only - no saved position yet, start from the current moment
run-from-now:
	@$(LOAD_ENV) CDC_START_FROM_CURRENT=true go run .

## catch-up: read everything since the saved position up to now, then exit
catch-up:
	@$(LOAD_ENV) CDC_MODE=catchup go run .

## build: compile to bin/stdout
build:
	go build -o $(BIN) .

## test: run unit tests
test:
	go test ./...

## reset-position: forget the saved position; the next start needs make run-from-now
reset-position:
	rm -f data/position.json
