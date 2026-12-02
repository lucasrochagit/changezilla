//go:build integration

// Integration test against a real MariaDB. It is behind the "integration"
// build tag, so "go test ./..." never needs a database:
//
//	go test -tags integration -run Integration -v ./mariadb/
//
// The server needs binlog_format=ROW and binlog_row_image=FULL. Two users:
//
//   - CHANGEZILLA_TEST_CDC_USER / _PASSWORD: the consumer's user
//     (REPLICATION SLAVE, BINLOG MONITOR, SELECT on the schema);
//   - CHANGEZILLA_TEST_ADMIN_USER / _PASSWORD: writes the test data
//     (CREATE, DROP, INSERT, UPDATE, DELETE on the schema).
//
// Optional: CHANGEZILLA_TEST_HOST (127.0.0.1), CHANGEZILLA_TEST_PORT (3306),
// CHANGEZILLA_TEST_SCHEMA (app). The test creates two tables named
// changezilla_it_* in that schema and drops them at the end. Without the
// users' variables it is skipped.
package mariadb_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/client"
	gmysql "github.com/go-mysql-org/go-mysql/mysql"

	"github.com/lucasrochagit/changezilla/mariadb"
	"github.com/lucasrochagit/changezilla/store"
)

type itEnv struct {
	host             string
	port             uint16
	schema           string
	cdcUser, cdcPw   string
	adminUser, admPw string
}

func loadITEnv(t *testing.T) itEnv {
	t.Helper()
	get := func(k, def string) string {
		if v := os.Getenv("CHANGEZILLA_TEST_" + k); v != "" {
			return v
		}
		return def
	}
	e := itEnv{
		host:      get("HOST", "127.0.0.1"),
		schema:    get("SCHEMA", "app"),
		cdcUser:   get("CDC_USER", ""),
		cdcPw:     get("CDC_PASSWORD", ""),
		adminUser: get("ADMIN_USER", ""),
		admPw:     get("ADMIN_PASSWORD", ""),
	}
	if e.cdcUser == "" || e.adminUser == "" {
		t.Skip("set CHANGEZILLA_TEST_CDC_USER and CHANGEZILLA_TEST_ADMIN_USER (and their _PASSWORD) to run")
	}
	port, err := strconv.ParseUint(get("PORT", "3306"), 10, 16)
	if err != nil {
		t.Fatalf("CHANGEZILLA_TEST_PORT: %v", err)
	}
	e.port = uint16(port)
	return e
}

// sink collects the events a handler receives.
type sink struct {
	mu     sync.Mutex
	events []mariadb.Event
	fail   error
	failed string // ID of the last event the handler failed on
}

func (s *sink) handle(_ context.Context, e mariadb.Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail != nil {
		s.failed = e.ID
		return s.fail
	}
	s.events = append(s.events, e)
	return nil
}

func (s *sink) take() []mariadb.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.events
	s.events = nil
	return out
}

func (s *sink) waitFor(t *testing.T, n int) []mariadb.Event {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		got := len(s.events)
		s.mu.Unlock()
		if got >= n {
			return s.take()
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d events", n)
	return nil
}

// gtidContains reports whether the GTID set includes the transaction gtid.
func gtidContains(t *testing.T, set, gtid string) bool {
	t.Helper()
	a, err := gmysql.ParseMariadbGTIDSet(set)
	if err != nil {
		t.Fatal(err)
	}
	b, err := gmysql.ParseMariadbGTIDSet(gtid)
	if err != nil {
		t.Fatal(err)
	}
	return a.Contain(b)
}

func TestIntegration(t *testing.T) {
	env := loadITEnv(t)
	ctx := context.Background()
	typesTable := env.schema + ".changezilla_it_types"
	otherTable := env.schema + ".changezilla_it_other" // no route captures it

	admin, err := client.Connect(net.JoinHostPort(env.host, strconv.Itoa(int(env.port))), env.adminUser, env.admPw, env.schema)
	if err != nil {
		t.Fatalf("connect as admin: %v", err)
	}
	defer admin.Close()
	exec := func(q string) {
		t.Helper()
		if _, err := admin.Execute(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	exec("DROP TABLE IF EXISTS " + typesTable)
	exec("DROP TABLE IF EXISTS " + otherTable)
	exec(`CREATE TABLE ` + typesTable + ` (
		id    INT PRIMARY KEY,
		bio   TEXT,
		state ENUM('active','blocked'),
		tags  SET('a','b','c'),
		photo BLOB,
		total DECIMAL(12,2),
		born  DATE,
		at    TIME,
		ts    TIMESTAMP NULL,
		dt    DATETIME NULL,
		doc   JSON)`)
	exec(`CREATE TABLE ` + otherTable + ` (id INT PRIMARY KEY)`)
	t.Cleanup(func() {
		admin.Execute("DROP TABLE IF EXISTS " + typesTable)
		admin.Execute("DROP TABLE IF EXISTS " + otherTable)
	})

	var logs bytes.Buffer
	newConsumer := func(t *testing.T, ps store.PositionStore, fromCurrent bool, s *sink) *mariadb.Consumer {
		t.Helper()
		c, err := mariadb.New(mariadb.Config{
			Host:             env.host,
			Port:             env.port,
			User:             env.cdcUser,
			Password:         env.cdcPw,
			PositionStore:    ps,
			StartFromCurrent: fromCurrent,
			Logger:           slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelInfo})),
		})
		if err != nil {
			t.Fatal(err)
		}
		c.On(typesTable, mariadb.AllOps, s.handle)
		return c
	}
	savedGTID := func(t *testing.T, ps store.PositionStore) string {
		t.Helper()
		p, ok, err := ps.Load(ctx)
		if err != nil || !ok {
			t.Fatalf("no saved position: ok=%v err=%v", ok, err)
		}
		return p.GTID
	}

	positions := store.NewMemory()
	s := &sink{}

	t.Run("no position fails with ErrNoPosition", func(t *testing.T) {
		err := newConsumer(t, positions, false, s).CatchUp(ctx)
		if !errors.Is(err, mariadb.ErrNoPosition) {
			t.Fatalf("err = %v, want ErrNoPosition", err)
		}
	})

	t.Run("Run: column types, transactions, cancel returns nil", func(t *testing.T) {
		c := newConsumer(t, positions, true, s)
		runCtx, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- c.Run(runCtx) }()
		for range 200 { // StartFromCurrent saves the start point before reading
			if _, ok, _ := positions.Load(ctx); ok {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		time.Sleep(300 * time.Millisecond) // let the binlog dump start

		exec(`INSERT INTO ` + typesTable + ` VALUES (1, 'café', 'blocked', 'a,c', 0xFF00, 12.50,
			'1990-05-17', '13:45:00', '2026-12-02 15:04:05', '2026-12-02 15:04:05', '{"k": 1}')`)
		if err := admin.Begin(); err != nil {
			t.Fatal(err)
		}
		exec(`INSERT INTO ` + typesTable + ` (id, bio) VALUES (2, 'x'), (3, 'y')`)
		if err := admin.Commit(); err != nil {
			t.Fatal(err)
		}
		exec(`UPDATE ` + typesTable + ` SET bio = 'z' WHERE id = 2`)
		exec(`DELETE FROM ` + typesTable + ` WHERE id = 3`)

		ev := s.waitFor(t, 5)
		first := ev[0].After
		want := map[string]any{"bio": "café", "state": "blocked", "tags": "a,c", "total": "12.50",
			"born": "1990-05-17", "at": "13:45:00", "doc": `{"k": 1}`}
		for col, w := range want {
			if first[col] != w {
				t.Errorf("%s = %#v (%T), want %#v", col, first[col], first[col], w)
			}
		}
		if b, ok := first["photo"].([]byte); !ok || !bytes.Equal(b, []byte{0xFF, 0x00}) {
			t.Errorf("photo = %#v", first["photo"])
		}
		if ts, ok := first["ts"].(time.Time); !ok || ts.Location() != time.UTC {
			t.Errorf("ts = %#v, want time.Time in UTC", first["ts"])
		}
		if _, ok := first["dt"].(time.Time); !ok {
			t.Errorf("dt = %T, want time.Time", first["dt"])
		}
		if ev[1].GTID != ev[2].GTID || !strings.HasSuffix(ev[1].ID, "/0") || !strings.HasSuffix(ev[2].ID, "/1") {
			t.Errorf("one transaction, two rows: ids %s %s", ev[1].ID, ev[2].ID)
		}
		if ev[3].Op != mariadb.Update || len(ev[3].Changed) != 1 || ev[3].Changed[0] != "bio" {
			t.Errorf("update: %+v", ev[3])
		}
		if ev[4].Op != mariadb.Delete || ev[4].Before == nil || ev[4].After != nil || ev[4].PK["id"] != int32(3) {
			t.Errorf("delete: %+v", ev[4])
		}

		time.Sleep(200 * time.Millisecond)
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("Run after cancel = %v, want nil", err)
		}
		if got := savedGTID(t, positions); !gtidContains(t, got, ev[4].GTID) {
			t.Errorf("saved %s does not include the last transaction %s", got, ev[4].GTID)
		}
	})

	t.Run("CatchUp stops even when the last transaction is unrouted", func(t *testing.T) {
		exec(`INSERT INTO ` + typesTable + ` (id) VALUES (10)`)
		exec(`INSERT INTO ` + otherTable + ` VALUES (1)`)
		if err := newConsumer(t, positions, false, s).CatchUp(ctx); err != nil {
			t.Fatal(err)
		}
		if ev := s.take(); len(ev) != 1 || ev[0].PK["id"] != int32(10) {
			t.Errorf("events = %+v", ev)
		}
	})

	t.Run("CatchUp with nothing new returns right away", func(t *testing.T) {
		start := time.Now()
		if err := newConsumer(t, positions, false, s).CatchUp(ctx); err != nil {
			t.Fatal(err)
		}
		if ev := s.take(); len(ev) != 0 {
			t.Errorf("events = %+v", ev)
		}
		if d := time.Since(start); d > 5*time.Second {
			t.Errorf("took %v", d)
		}
	})

	t.Run("Run stopped before any transaction keeps the exact file:pos", func(t *testing.T) {
		// MariaDB's artificial rotate at connection start carries the offset
		// where the server starts scanning, not the GTID's position. It must
		// not replace the exact file:pos saved at the last commit.
		before, _, _ := positions.Load(ctx)
		if before.File == "" || before.Pos <= 4 {
			t.Fatalf("expected an exact file:pos from the previous commit, got %+v", before)
		}
		runCtx, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- newConsumer(t, positions, false, s).Run(runCtx) }()
		time.Sleep(500 * time.Millisecond) // connected, nothing new to read
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		after, _, _ := positions.Load(ctx)
		if after.GTID != before.GTID || after.File != before.File || after.Pos != before.Pos {
			t.Errorf("position changed from %s %s:%d to %s %s:%d",
				before.GTID, before.File, before.Pos, after.GTID, after.File, after.Pos)
		}
	})

	t.Run("failing handler keeps the position; the next run gets the same ID", func(t *testing.T) {
		before := savedGTID(t, positions)
		exec(`INSERT INTO ` + typesTable + ` (id) VALUES (20)`)
		failing := &sink{fail: errors.New("boom")}
		err := newConsumer(t, positions, false, failing).CatchUp(ctx)
		if err == nil || !strings.Contains(err.Error(), "boom") {
			t.Fatalf("CatchUp = %v, want boom", err)
		}
		if after := savedGTID(t, positions); after != before {
			t.Errorf("position moved after a failure: %s -> %s", before, after)
		}
		if err := newConsumer(t, positions, false, s).CatchUp(ctx); err != nil {
			t.Fatal(err)
		}
		ev := s.take()
		if len(ev) != 1 || ev[0].PK["id"] != int32(20) || ev[0].ID != failing.failed {
			t.Errorf("redelivered %v, want the failed ID %s", ids(ev), failing.failed)
		}
	})

	t.Run("logs", func(t *testing.T) {
		out := logs.String()
		for _, want := range []string{"server_id_random=true", "StartFromCurrent is on",
			"catch up: stop point reached", "catch up: nothing new"} {
			if !strings.Contains(out, want) {
				t.Errorf("logs do not contain %q", want)
			}
		}
	})
}

func ids(events []mariadb.Event) []string {
	var out []string
	for _, e := range events {
		out = append(out, e.ID)
	}
	return out
}
