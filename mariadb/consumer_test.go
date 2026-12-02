package mariadb

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-mysql-org/go-mysql/mysql"

	"github.com/lucasrochagit/changezilla/store"
)

func noop(context.Context, Event) error { return nil }

func newTestConsumer(t *testing.T, change func(*Config)) *Consumer {
	t.Helper()
	cfg := validConfig()
	cfg.PositionStore = store.NewMemory()
	cfg.Logger = slog.New(slog.DiscardHandler)
	if change != nil {
		change(&cfg)
	}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestNewValidates(t *testing.T) {
	if _, err := New(Config{}); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("New(Config{}) = %v, want ErrInvalidConfig", err)
	}
	c, err := New(Config{User: "cdc", ServerID: 1001, Name: "customers"})
	if err != nil {
		t.Fatal(err)
	}
	if !c.defaultStore || c.cfg.Host != "127.0.0.1" || c.randomServerID {
		t.Errorf("defaults not applied: %+v", c.cfg)
	}
}

func TestNewDrawsRandomServerIDOnce(t *testing.T) {
	cfg := Config{User: "cdc", PositionStore: store.NewMemory()}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	id := c.cfg.ServerID
	if !c.randomServerID || id < RandomServerIDMin || id > RandomServerIDMax {
		t.Errorf("ServerID = %d random=%v, want a random ID in range", id, c.randomServerID)
	}
	if cfg.ServerID != 0 {
		t.Error("New changed the caller's Config")
	}
	if c.cfg.ServerID != id {
		t.Error("the random ServerID must stay the same for the life of the consumer")
	}
}

func TestRowImageError(t *testing.T) {
	for _, ok := range []string{"FULL", "full"} {
		if err := rowImageError(ok); err != nil {
			t.Errorf("rowImageError(%q) = %v, want nil", ok, err)
		}
	}
	for _, bad := range []string{"MINIMAL", "NOBLOB", "FULL_NODUP", ""} {
		err := rowImageError(bad)
		if err == nil {
			t.Errorf("rowImageError(%q) should fail", bad)
			continue
		}
		if !strings.Contains(err.Error(), "requires FULL") {
			t.Errorf("error should say FULL is required: %v", err)
		}
	}
}

func TestOnCollectsRouteErrors(t *testing.T) {
	c := newTestConsumer(t, nil)
	c.On("shop.customers", AllOps, noop) // valid
	c.On("customers", AllOps, noop)      // no schema
	c.On("shop.orders", Op(0), noop)     // empty operation
	c.On("shop.orders", Op(9), noop)     // unknown operation
	c.On("shop.orders", Insert, nil)     // no handler

	_, err := c.checkedRoutes()
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("err = %v", err)
	}
	for _, want := range []string{`"customers"`, "Op(0)", "Op(9)", "nil handler"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error does not mention %s:\n%v", want, err)
		}
	}
}

func TestNoRoutes(t *testing.T) {
	_, err := newTestConsumer(t, nil).checkedRoutes()
	if !errors.Is(err, ErrInvalidConfig) || !strings.Contains(err.Error(), "no routes") {
		t.Errorf("err = %v", err)
	}
}

func TestRunRejectsBadRoutesBeforeConnecting(t *testing.T) {
	// Invalid host on purpose: if Run tried to connect, the error would be a different one.
	c := newTestConsumer(t, func(c *Config) { c.Host = "host.invalid" })
	c.On("not a table", AllOps, noop)
	if err := c.Run(context.Background()); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("Run = %v, want ErrInvalidConfig", err)
	}
}

// tableStore is a store.Memory that claims to write to a table.
type tableStore struct {
	store.Memory
	table string
}

func (s *tableStore) PositionTable() string { return s.table }

func TestLoopProtection(t *testing.T) {
	c := newTestConsumer(t, func(c *Config) { c.PositionStore = &tableStore{table: "shop.cdc_positions"} })
	c.On("shop.customers", AllOps, noop)
	c.On("shop.*", AllOps, noop) // captures shop.cdc_positions
	_, err := c.checkedRoutes()
	if !errors.Is(err, ErrInvalidConfig) || !strings.Contains(err.Error(), `route "shop.*" captures shop.cdc_positions`) {
		t.Errorf("err = %v", err)
	}

	ok := newTestConsumer(t, func(c *Config) { c.PositionStore = &tableStore{table: "ops.cdc_positions"} })
	ok.On("shop.*", AllOps, noop)
	if _, err := ok.checkedRoutes(); err != nil {
		t.Errorf("store in another schema should be allowed: %v", err)
	}
}

func TestOnWhileRunningPanics(t *testing.T) {
	c := newTestConsumer(t, nil)
	c.running.Store(true)
	defer func() {
		if recover() == nil {
			t.Error("On while running should panic")
		}
	}()
	c.On("shop.customers", AllOps, noop)
}

func TestAlreadyRunning(t *testing.T) {
	c := newTestConsumer(t, nil)
	c.running.Store(true)
	if err := c.Run(context.Background()); !errors.Is(err, ErrAlreadyRunning) {
		t.Errorf("Run = %v", err)
	}
	if err := c.CatchUp(context.Background()); !errors.Is(err, ErrAlreadyRunning) {
		t.Errorf("CatchUp = %v", err)
	}
}

func TestTablePatternsDeduplicates(t *testing.T) {
	c := newTestConsumer(t, nil)
	c.On("shop.customers", Insert, noop)
	c.On("shop.customers", Update, noop)
	c.On("shop.order*", AllOps, noop)
	routes, err := c.checkedRoutes()
	if err != nil {
		t.Fatal(err)
	}
	got := tablePatterns(routes)
	want := []string{`^shop\.customers$`, `^shop\.order.*$`}
	if strings.Join(got, " ") != strings.Join(want, " ") {
		t.Errorf("patterns = %v, want %v", got, want)
	}
}

// fakeSource simulates go-mysql to test startPoint without a database.
type fakeSource struct {
	current    string // server's current GTID
	startedAt  string // GTID or "file:pos" where reading started
	currentPos mysql.Position
}

func (f *fakeSource) StartFromGTID(set mysql.GTIDSet) error { f.startedAt = set.String(); return nil }
func (f *fakeSource) RunFrom(p mysql.Position) error        { f.startedAt = p.String(); return nil }
func (f *fakeSource) GetMasterGTIDSet() (mysql.GTIDSet, error) {
	return mysql.ParseMariadbGTIDSet(f.current)
}
func (f *fakeSource) GetMasterPos() (mysql.Position, error) { return f.currentPos, nil }

func TestStartPoint(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		name         string
		saved        *store.Position
		fromCurrent  bool
		current      string
		wantStart    string
		wantErr      error
		wantSavedNow string // GTID saved before starting (StartFromCurrent)
	}{
		{name: "saved gtid", saved: &store.Position{GTID: "0-1-415", File: "mysql-bin.000001", Pos: 9}, current: "0-1-500", wantStart: "0-1-415"},
		{name: "saved file and pos", saved: &store.Position{File: "mysql-bin.000003", Pos: 77}, wantStart: "(mysql-bin.000003, 77)"},
		{name: "no position fails", wantErr: ErrNoPosition},
		{name: "no position with StartFromCurrent", fromCurrent: true, current: "0-1-500", wantStart: "0-1-500", wantSavedNow: "0-1-500"},
		{name: "StartFromCurrent is ignored when there is a position", saved: &store.Position{GTID: "0-1-415"}, fromCurrent: true, current: "0-1-500", wantStart: "0-1-415"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mem := store.NewMemory()
			if tt.saved != nil {
				mem.Save(ctx, *tt.saved)
			}
			c := newTestConsumer(t, func(c *Config) { c.PositionStore = mem; c.StartFromCurrent = tt.fromCurrent })
			src := &fakeSource{current: tt.current}

			start, _, err := c.startPoint(ctx, src)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			if err != nil {
				return
			}
			if tt.wantSavedNow != "" {
				p, _, _ := mem.Load(ctx)
				if p.GTID != tt.wantSavedNow {
					t.Errorf("saved before start = %q, want %q", p.GTID, tt.wantSavedNow)
				}
			}
			start()
			if src.startedAt != tt.wantStart {
				t.Errorf("started at %q, want %q", src.startedAt, tt.wantStart)
			}
		})
	}
}

func TestNoPositionMessage(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pos.json")
	c := newTestConsumer(t, func(c *Config) { c.PositionStore = store.NewFile(path) })
	_, _, err := c.startPoint(context.Background(), &fakeSource{})
	if !errors.Is(err, ErrNoPosition) {
		t.Fatalf("err = %v", err)
	}
	for _, want := range []string{path, "StartFromCurrent", "check the store"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("message does not mention %q: %v", want, err)
		}
	}
}

func TestCanalLoggerFiltersInfo(t *testing.T) {
	var buf bytes.Buffer
	base := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	l := canalLogger(base)
	l.Info("noisy connection detail")
	l.Warn("something odd")
	out := buf.String()
	if strings.Contains(out, "noisy") || !strings.Contains(out, "something odd") || !strings.Contains(out, "component=go-mysql") {
		t.Errorf("log output = %q", out)
	}

	buf.Reset()
	debug := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	canalLogger(debug).Info("noisy connection detail")
	if !strings.Contains(buf.String(), "noisy") {
		t.Error("with a debug logger, go-mysql info logs should pass")
	}
}

func TestCanalLoggerDowngradesSystemSchemaParseErrors(t *testing.T) {
	logParseError := func(l *slog.Logger, query string) {
		l.Error(canalParseErrorMsg, slog.String("query", query), slog.Any("error", errors.New("line 1 column 32")))
	}
	heartbeat := "SET STATEMENT max_statement_time=60 FOR INSERT INTO mysql.rds_heartbeat2(id, value) values (1,1796059724611) ON DUPLICATE KEY UPDATE value = 1796059724611"

	var buf bytes.Buffer
	info := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	l := canalLogger(info)

	for _, q := range []string{
		heartbeat,
		"SET STATEMENT max_statement_time=60 FOR REPLACE INTO `mysql`.`rds_heartbeat2` VALUES (1,1)",
		"SET STATEMENT max_statement_time=60 FOR update mysql.rds_sysinfo set value = 1",
		"SET STATEMENT max_statement_time=60 FOR DELETE FROM mysql.rds_history WHERE 1",
	} {
		logParseError(l, q)
		if buf.Len() != 0 {
			t.Errorf("parse error for %q should be hidden at info level, got %q", q, buf.String())
			buf.Reset()
		}
	}

	// A DDL the parser does not understand stays an error: skipping that event
	// leaves the cached schema out of date.
	for _, q := range []string{
		"SET STATEMENT max_statement_time=60 FOR ALTER TABLE shop.customers ADD COLUMN x INT",
		"SET STATEMENT max_statement_time=60 FOR INSERT INTO shop.mysql_logs VALUES (1)",
	} {
		logParseError(l, q)
		if !strings.Contains(buf.String(), "level=ERROR") {
			t.Errorf("parse error for %q should stay an error, got %q", q, buf.String())
		}
		buf.Reset()
	}

	// Other go-mysql error messages are not affected.
	l.Error("connection lost", slog.String("query", heartbeat))
	if !strings.Contains(buf.String(), "level=ERROR") {
		t.Errorf("unrelated error should pass, got %q", buf.String())
	}

	buf.Reset()
	debug := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	logParseError(canalLogger(debug), heartbeat)
	if out := buf.String(); !strings.Contains(out, "level=DEBUG") || !strings.Contains(out, "rds_heartbeat2") {
		t.Errorf("with a debug logger the heartbeat should appear as debug, got %q", out)
	}
}
