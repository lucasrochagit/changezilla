package mariadb

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"

	"github.com/lucasrochagit/changezilla/store"
)

// translator is the bridge between go-mysql and the library. go-mysql (the
// canal package) reads the binlog and calls a method for each thing it
// finds; the translator turns that into Events, calls the routes and saves
// the position.
//
// The order of calls within a transaction is always:
//
//	OnGTID       start of the transaction: keeps the GTID and resets the row counter
//	OnRow ...    one or more times: each row becomes an Event and goes to the routes
//	OnPosSynced  end of the transaction (commit): saves the position
type translator struct {
	canal.DummyEventHandler // implements the methods we do not use

	ctx    context.Context
	routes []route
	store  store.PositionStore
	log    *slog.Logger

	file string // current binlog file (OnRotate)
	gtid string // GTID of the current transaction (OnGTID)
	seq  int    // row index within the transaction

	// stop closes the connection to the server, so reading ends.
	stop func()

	// mu protects the fields below. go-mysql also calls OnPosSynced when
	// closing the connection, from another goroutine.
	mu  sync.Mutex
	err error // first error (handler or Save); after it, nothing else is saved

	// startPos is the file:pos of MariaDB's artificial rotate at the start of
	// the connection, which is not saved (see OnPosSynced).
	startPos mysql.Position

	// CatchUp only: the stop point.
	target  mysql.GTIDSet
	reached bool
}

var _ canal.EventHandler = (*translator)(nil)

func newTranslator(ctx context.Context, routes []route, s store.PositionStore, log *slog.Logger) *translator {
	return &translator{ctx: ctx, routes: routes, store: s, log: log}
}

func (t *translator) String() string { return "changezilla" }

// OnRotate: the server started writing to another binlog file.
func (t *translator) OnRotate(_ *replication.EventHeader, e *replication.RotateEvent) error {
	t.file = string(e.NextLogName)
	return nil
}

// OnGTID marks the start of a transaction.
func (t *translator) OnGTID(_ *replication.EventHeader, e mysql.BinlogGTIDEvent) error {
	t.gtid = ""
	if g, ok := e.(*replication.MariadbGTIDEvent); ok {
		t.gtid = g.GTID.String()
	}
	t.seq = 0
	return nil
}

// OnRow receives the changed rows of a captured table. Each row becomes an
// Event, which goes through every route that wants it, in registration
// order. An error here stops reading before the commit, so this
// transaction's position is not saved and it is read again on the next run.
func (t *translator) OnRow(e *canal.RowsEvent) error {
	changes, err := splitRows(e.Action, e.Rows)
	if err != nil {
		return t.fail(fmt.Errorf("%s.%s: %w", e.Table.Schema, e.Table.Name, err))
	}
	for _, change := range changes {
		ev := newEvent(e.Table, change)
		ev.ID = t.eventID(e.Header)
		ev.GTID = t.gtid
		ev.TS = time.Unix(int64(e.Header.Timestamp), 0).UTC()
		ev.Binlog = fmt.Sprintf("%s:%d", t.file, e.Header.LogPos)
		t.seq++

		for _, r := range t.routes {
			if !r.wants(ev) {
				continue
			}
			if err := r.handler(t.ctx, ev); err != nil {
				return t.fail(fmt.Errorf("handler of route %q (%v) failed on event %s: %w", r.table, r.op, ev.ID, err))
			}
		}
	}
	return nil
}

// eventID: "<gtid>/<index>". Without a GTID, "<file>:<pos>/<index>".
func (t *translator) eventID(h *replication.EventHeader) string {
	if t.gtid != "" {
		return fmt.Sprintf("%s/%d", t.gtid, t.seq)
	}
	return fmt.Sprintf("%s:%d/%d", t.file, h.LogPos, t.seq)
}

// OnPosSynced is called after each commit (and also on file rotation and
// DDL). At this point every row of the transaction has gone through the
// routes, so saving is safe: this gives at-least-once delivery.
//
// go-mysql calls this method for every transaction, including those on
// tables no route captures. That is what keeps the position moving.
//
// Two calls are not saved, because their file:pos does not belong to the
// GTID next to it:
//
//   - the artificial rotate MariaDB sends when the connection starts from a
//     GTID. Its offset is where the server starts scanning for that GTID,
//     not where the GTID is (65685 while the GTID is at 116852, for
//     example). Nothing was read yet, so the saved position is still right;
//   - go-mysql's call when closing (nil header) while the position is still
//     that artificial one, that is, when no event moved it.
//
// The CatchUp stop point is still checked on the artificial rotate: it is
// how a CatchUp with nothing new ends right away.
func (t *translator) OnPosSynced(h *replication.EventHeader, pos mysql.Position, set mysql.GTIDSet, _ bool) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.err != nil {
		return nil // after a failure, the position stays where it was
	}

	switch {
	case h != nil && h.Flags&replication.LOG_EVENT_ARTIFICIAL_F != 0:
		t.startPos = pos
		t.checkTarget(set)
		return nil
	case h == nil && pos == t.startPos:
		return nil
	}

	p := store.Position{File: pos.Name, Pos: pos.Pos}
	if set != nil {
		p.GTID = set.String()
	}
	if p.IsZero() {
		return nil
	}
	// WithoutCancel: the position must be saved even during shutdown.
	if err := t.store.Save(context.WithoutCancel(t.ctx), p); err != nil {
		t.err = fmt.Errorf("save position %s: %w", p.GTID, err)
		return t.err
	}
	t.checkTarget(set)
	return nil
}

// checkTarget: in CatchUp, once the stop point is reached, close the
// connection. In another goroutine, because closing calls OnPosSynced, which
// needs t.mu (held by the caller).
func (t *translator) checkTarget(set mysql.GTIDSet) {
	if t.target != nil && !t.reached && set != nil && set.Contain(t.target) {
		t.reached = true
		if t.stop != nil {
			go t.stop()
		}
	}
}

func (t *translator) OnTableChanged(_ *replication.EventHeader, schema, table string) error {
	t.log.Info("table structure changed; reloading columns", "table", schema+"."+table)
	return nil
}

func (t *translator) OnDDL(_ *replication.EventHeader, _ mysql.Position, e *replication.QueryEvent) error {
	t.log.Info("ddl", "schema", string(e.Schema), "query", string(e.Query))
	return nil
}

// fail keeps the first error and returns it so go-mysql stops reading.
func (t *translator) fail(err error) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.err == nil {
		t.err = err
	}
	return t.err
}

// failure returns the kept error, if any.
func (t *translator) failure() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.err
}

// targetReached reports whether CatchUp reached the stop point.
func (t *translator) targetReached() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.reached
}
