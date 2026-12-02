package mariadb

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/go-mysql-org/go-mysql/schema"

	"github.com/lucasrochagit/changezilla/store"
)

var ordersTable = &schema.Table{
	Schema:    "shop",
	Name:      "orders",
	Columns:   []schema.TableColumn{{Name: "id"}, {Name: "status"}},
	PKColumns: []int{0},
}

// recorder keeps the events a handler received.
type recorder struct {
	name string
	log  *[]string
}

func (r recorder) handle(_ context.Context, e Event) error {
	*r.log = append(*r.log, r.name+" "+e.Op.String()+" "+e.Table+" "+e.ID)
	return nil
}

func mustRoute(t *testing.T, table string, op Op, h Handler) route {
	t.Helper()
	re, err := compileTable(table)
	if err != nil {
		t.Fatal(err)
	}
	return route{table: table, re: re, op: op, handler: h}
}

func newTestTranslator(routes []route, s store.PositionStore) *translator {
	tr := newTranslator(context.Background(), routes, s, slog.New(slog.NewTextHandler(io.Discard, nil)))
	tr.file = "mysql-bin.000001"
	return tr
}

// commitHeader marks an OnPosSynced call that comes from a commit. go-mysql
// uses a nil header only when closing the connection.
var commitHeader = &replication.EventHeader{}

func gtidEvent(seq uint64) *replication.MariadbGTIDEvent {
	return &replication.MariadbGTIDEvent{GTID: mysql.MariadbGTID{DomainID: 0, ServerID: 1, SequenceNumber: seq}}
}

func rows(table *schema.Table, action string, r ...[]any) *canal.RowsEvent {
	return &canal.RowsEvent{Table: table, Action: action, Rows: r, Header: &replication.EventHeader{Timestamp: 1764000000, LogPos: 900}}
}

func TestTranslatorFillsEventFields(t *testing.T) {
	var got []Event
	tr := newTestTranslator([]route{mustRoute(t, "shop.*", AllOps, func(_ context.Context, e Event) error {
		got = append(got, e)
		return nil
	})}, store.NewMemory())

	tr.OnGTID(nil, gtidEvent(7))
	if err := tr.OnRow(rows(customersTable, canal.UpdateAction,
		[]any{int64(1), "a@x.com", nil}, []any{int64(1), "b@x.com", nil},
		[]any{int64(2), "c@x.com", nil}, []any{int64(2), "c@x.com", "222"},
	)); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("got %d events, want 2", len(got))
	}
	for i, e := range got {
		wantID := []string{"0-1-7/0", "0-1-7/1"}[i]
		if e.ID != wantID || e.GTID != "0-1-7" || e.Binlog != "mysql-bin.000001:900" || e.TS.Unix() != 1764000000 || e.Op != Update {
			t.Errorf("event %d = %+v", i, e)
		}
	}
	if got[0].Changed[0] != "email" || got[1].Changed[0] != "phone" {
		t.Errorf("changed = %v, %v", got[0].Changed, got[1].Changed)
	}
}

func TestTranslatorEventIDRestartsPerTransaction(t *testing.T) {
	var ids []string
	tr := newTestTranslator([]route{mustRoute(t, "shop.customers", AllOps, func(_ context.Context, e Event) error {
		ids = append(ids, e.ID)
		return nil
	})}, store.NewMemory())

	for _, seq := range []uint64{10, 11} {
		tr.OnGTID(nil, gtidEvent(seq))
		tr.OnRow(rows(customersTable, canal.InsertAction, []any{int64(1), "a", nil}, []any{int64(2), "b", nil}))
	}
	want := []string{"0-1-10/0", "0-1-10/1", "0-1-11/0", "0-1-11/1"}
	if strings.Join(ids, ",") != strings.Join(want, ",") {
		t.Errorf("ids = %v, want %v", ids, want)
	}
}

func TestTranslatorRouting(t *testing.T) {
	var log []string
	tr := newTestTranslator([]route{
		mustRoute(t, "shop.customers", Delete, recorder{"onDeleteCustomer", &log}.handle),
		mustRoute(t, "shop.customers", AllOps, recorder{"onCustomer", &log}.handle),
		mustRoute(t, "shop.*", AllOps, recorder{"audit", &log}.handle),
		mustRoute(t, "shop.orders", Insert, recorder{"onNewOrder", &log}.handle),
	}, store.NewMemory())

	tr.OnGTID(nil, gtidEvent(1))
	tr.OnRow(rows(customersTable, canal.InsertAction, []any{int64(1), "a", nil}))
	tr.OnRow(rows(customersTable, canal.DeleteAction, []any{int64(1), "a", nil}))
	tr.OnRow(rows(ordersTable, canal.UpdateAction, []any{int64(5), "new"}, []any{int64(5), "paid"}))
	tr.OnRow(rows(ordersTable, canal.InsertAction, []any{int64(6), "new"}))

	want := []string{
		// insert on customers: AllOps routes, in registration order
		"onCustomer insert customers 0-1-1/0",
		"audit insert customers 0-1-1/0",
		// delete on customers: the three matching routes, in registration order
		"onDeleteCustomer delete customers 0-1-1/1",
		"onCustomer delete customers 0-1-1/1",
		"audit delete customers 0-1-1/1",
		// update on orders: audit only (onNewOrder only wants insert)
		"audit update orders 0-1-1/2",
		// insert on orders
		"audit insert orders 0-1-1/3",
		"onNewOrder insert orders 0-1-1/3",
	}
	if strings.Join(log, "\n") != strings.Join(want, "\n") {
		t.Errorf("calls:\n%s\nwant:\n%s", strings.Join(log, "\n"), strings.Join(want, "\n"))
	}
}

func TestTranslatorSavesPositionOnCommit(t *testing.T) {
	mem := store.NewMemory()
	tr := newTestTranslator(nil, mem)
	set, _ := mysql.ParseMariadbGTIDSet("0-1-42")
	if err := tr.OnPosSynced(commitHeader, mysql.Position{Name: "mysql-bin.000002", Pos: 1234}, set, false); err != nil {
		t.Fatal(err)
	}
	p, ok, _ := mem.Load(context.Background())
	if !ok || p.GTID != "0-1-42" || p.File != "mysql-bin.000002" || p.Pos != 1234 {
		t.Errorf("saved = %+v ok=%v", p, ok)
	}
}

// artificialRotate is the header of the rotate MariaDB sends when a
// connection starts from a GTID.
var artificialRotate = &replication.EventHeader{EventType: replication.ROTATE_EVENT, Flags: replication.LOG_EVENT_ARTIFICIAL_F}

func TestTranslatorSkipsArtificialRotate(t *testing.T) {
	ctx := context.Background()
	mem := store.NewMemory()
	exact := store.Position{GTID: "0-1-1161", File: "mysql-bin.000002", Pos: 116852}
	mem.Save(ctx, exact) // saved by the previous run
	tr := newTestTranslator(nil, mem)
	start, _ := mysql.ParseMariadbGTIDSet("0-1-1161")
	scan := mysql.Position{Name: "mysql-bin.000002", Pos: 65685} // values seen on MariaDB 11.8

	if err := tr.OnPosSynced(artificialRotate, scan, start, true); err != nil {
		t.Fatal(err)
	}
	// go-mysql's Close with the position still at the artificial rotate
	if err := tr.OnPosSynced(nil, scan, start, true); err != nil {
		t.Fatal(err)
	}
	if p, _, _ := mem.Load(ctx); p.Pos != exact.Pos {
		t.Fatalf("pos = %d, want the previous exact %d", p.Pos, exact.Pos)
	}

	// after a real commit, the position is saved as usual, and Close saves it too
	next, _ := mysql.ParseMariadbGTIDSet("0-1-1162")
	committed := mysql.Position{Name: "mysql-bin.000002", Pos: 117023}
	tr.OnPosSynced(commitHeader, committed, next, false)
	tr.OnPosSynced(nil, committed, next, true)
	if p, _, _ := mem.Load(ctx); p.GTID != "0-1-1162" || p.Pos != 117023 {
		t.Fatalf("after a commit: %+v", p)
	}
}

func TestTranslatorArtificialRotateReachesTarget(t *testing.T) {
	// CatchUp with nothing new: the start already contains the stop point,
	// and only the artificial rotate arrives
	mem := store.NewMemory()
	tr := newTestTranslator(nil, mem)
	tr.target, _ = mysql.ParseMariadbGTIDSet("0-1-50")
	reached := make(chan struct{})
	tr.stop = func() { close(reached) }

	start, _ := mysql.ParseMariadbGTIDSet("0-1-50")
	tr.OnPosSynced(artificialRotate, mysql.Position{Name: "f", Pos: 4}, start, true)
	<-reached
	if _, ok, _ := mem.Load(context.Background()); ok {
		t.Error("the artificial rotate was saved")
	}
}

func TestTranslatorHandlerErrorStopsSaving(t *testing.T) {
	mem := store.NewMemory()
	boom := errors.New("boom")
	calls := 0
	tr := newTestTranslator([]route{
		mustRoute(t, "shop.customers", AllOps, func(context.Context, Event) error { return boom }),
		mustRoute(t, "shop.customers", AllOps, func(context.Context, Event) error { calls++; return nil }),
	}, mem)

	tr.OnGTID(nil, gtidEvent(9))
	err := tr.OnRow(rows(customersTable, canal.InsertAction, []any{int64(1), "a", nil}))
	if !errors.Is(err, boom) {
		t.Fatalf("OnRow err = %v, want boom", err)
	}
	if !strings.Contains(err.Error(), `route "shop.customers"`) || !strings.Contains(err.Error(), "0-1-9/0") {
		t.Errorf("error should name the route and the event: %v", err)
	}
	if calls != 0 {
		t.Error("routes after the failing one should not run")
	}

	// The commit (or go-mysql's Close) arrives afterwards: nothing may be saved.
	set, _ := mysql.ParseMariadbGTIDSet("0-1-9")
	tr.OnPosSynced(commitHeader, mysql.Position{Name: "mysql-bin.000001", Pos: 2000}, set, true)
	if _, ok, _ := mem.Load(context.Background()); ok {
		t.Error("position was saved after a handler failure")
	}
	if !errors.Is(tr.failure(), boom) {
		t.Errorf("failure() = %v", tr.failure())
	}
}

type failingStore struct{ store.Memory }

func (*failingStore) Save(context.Context, store.Position) error { return errors.New("disk full") }

func TestTranslatorSaveErrorStops(t *testing.T) {
	tr := newTestTranslator(nil, &failingStore{})
	set, _ := mysql.ParseMariadbGTIDSet("0-1-1")
	err := tr.OnPosSynced(commitHeader, mysql.Position{Name: "f", Pos: 1}, set, false)
	if err == nil || !strings.Contains(err.Error(), "disk full") {
		t.Fatalf("err = %v", err)
	}
}

func TestTranslatorCatchUpTarget(t *testing.T) {
	tr := newTestTranslator(nil, store.NewMemory())
	tr.target, _ = mysql.ParseMariadbGTIDSet("0-1-50")
	reached := make(chan struct{})
	tr.stop = func() { close(reached) }

	before, _ := mysql.ParseMariadbGTIDSet("0-1-49")
	tr.OnPosSynced(commitHeader, mysql.Position{Name: "f", Pos: 1}, before, false)
	if tr.targetReached() {
		t.Fatal("target reached too early")
	}
	at, _ := mysql.ParseMariadbGTIDSet("0-1-50")
	tr.OnPosSynced(commitHeader, mysql.Position{Name: "f", Pos: 2}, at, false)
	<-reached // stop runs in another goroutine
	if !tr.targetReached() {
		t.Error("target not reached")
	}
}

func TestTranslatorCatchUpTargetSeveralDomains(t *testing.T) {
	tr := newTestTranslator(nil, store.NewMemory())
	tr.target, _ = mysql.ParseMariadbGTIDSet("0-1-50,1-2-10")

	partial, _ := mysql.ParseMariadbGTIDSet("0-1-60,1-2-9") // domain 1 still behind
	tr.OnPosSynced(commitHeader, mysql.Position{Name: "f", Pos: 1}, partial, false)
	if tr.targetReached() {
		t.Fatal("target reached with domain 1 behind")
	}
	all, _ := mysql.ParseMariadbGTIDSet("0-1-60,1-2-10")
	tr.OnPosSynced(commitHeader, mysql.Position{Name: "f", Pos: 2}, all, false)
	if !tr.targetReached() {
		t.Error("target not reached with every domain at the target")
	}
}

func TestTranslatorBadUpdateRowsStops(t *testing.T) {
	tr := newTestTranslator([]route{mustRoute(t, "shop.*", AllOps, func(context.Context, Event) error { return nil })}, store.NewMemory())
	err := tr.OnRow(rows(customersTable, canal.UpdateAction, []any{int64(1), "a", nil}))
	if err == nil || !strings.Contains(err.Error(), "shop.customers") {
		t.Errorf("err = %v", err)
	}
}
