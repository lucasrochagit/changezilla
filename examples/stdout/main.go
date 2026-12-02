// Command stdout reads row changes from the MariaDB binlog and prints one
// JSON line per changed row to stdout. Logs go to stderr.
//
// All the CDC work happens in the changezilla library; this program only
// reads its config from the environment and decides what to do with each
// event. See README.md for the variables and how to run it.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"github.com/lucasrochagit/changezilla/mariadb"
	"github.com/lucasrochagit/changezilla/store"
)

type config struct {
	cdc          mariadb.Config
	tables       []string
	positionFile string
	catchUp      bool // CDC_MODE=catchup: one CatchUp, then exit
}

func loadConfig() (config, error) {
	var c config
	var errs []error

	port, err := strconv.ParseUint(env("CDC_DB_PORT", "0"), 10, 16)
	if err != nil {
		errs = append(errs, fmt.Errorf("CDC_DB_PORT: %w", err))
	}
	serverID, err := strconv.ParseUint(env("CDC_SERVER_ID", "0"), 10, 32)
	if err != nil {
		errs = append(errs, fmt.Errorf("CDC_SERVER_ID: %w", err))
	}
	fromCurrent, err := strconv.ParseBool(env("CDC_START_FROM_CURRENT", "false"))
	if err != nil {
		errs = append(errs, fmt.Errorf("CDC_START_FROM_CURRENT: %w", err))
	}
	switch mode := env("CDC_MODE", "run"); mode {
	case "run":
	case "catchup":
		c.catchUp = true
	default:
		errs = append(errs, fmt.Errorf("CDC_MODE: %q, use run or catchup", mode))
	}
	var level slog.Level
	if err := level.UnmarshalText([]byte(env("LOG_LEVEL", "info"))); err != nil {
		errs = append(errs, fmt.Errorf("LOG_LEVEL: %w", err))
	}
	password := os.Getenv("CDC_DB_PASSWORD")
	if password == "" {
		errs = append(errs, errors.New("CDC_DB_PASSWORD is required"))
	}
	if len(errs) > 0 {
		return c, errors.Join(errs...)
	}

	c.positionFile = env("CDC_POSITION_FILE", "data/position.json")
	c.tables = splitList(env("CDC_TABLES", "app.users,app.user_addresses"))
	c.cdc = mariadb.Config{
		Host:             os.Getenv("CDC_DB_HOST"), // empty: library default (127.0.0.1)
		Port:             uint16(port),             // 0: library default (3306)
		User:             env("CDC_DB_USER", "cdc"),
		Password:         password,
		ServerID:         uint32(serverID), // 0: random, drawn by the library
		PositionStore:    store.NewFile(c.positionFile),
		StartFromCurrent: fromCurrent,
		Logger:           slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level})),
	}
	return c, nil
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// splitList reads "a, b,c" as [a b c], ignoring spaces and empty items.
func splitList(s string) []string {
	var out []string
	for _, part := range strings.Split(s, ",") {
		if p := strings.TrimSpace(part); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func main() {
	if err := run(); err != nil {
		slog.Error("stopped with an error", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	log := cfg.cdc.Logger
	slog.SetDefault(log)

	consumer, err := mariadb.New(cfg.cdc)
	if err != nil {
		return err
	}

	// One route per table, every operation: each event becomes a JSON line.
	out := json.NewEncoder(os.Stdout)
	printEvent := func(_ context.Context, e mariadb.Event) error {
		return out.Encode(e)
	}
	for _, table := range cfg.tables {
		consumer.On(table, mariadb.AllOps, printEvent)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	log.Info("started", "tables", cfg.tables, "catch_up", cfg.catchUp, "position_file", cfg.positionFile)
	if cfg.catchUp {
		err = consumer.CatchUp(ctx)
	} else {
		err = consumer.Run(ctx)
	}
	if errors.Is(err, mariadb.ErrNoPosition) {
		return fmt.Errorf("%w\n(on the first run, use: make run-from-now)", err)
	}
	if err != nil {
		return err
	}
	log.Info("stopped")
	return nil
}
