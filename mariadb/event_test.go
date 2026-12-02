package mariadb

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/go-mysql-org/go-mysql/schema"
)

// customersTable is a reduced version of shop.customers (docs/example-tables.md).
var customersTable = &schema.Table{
	Schema:    "shop",
	Name:      "customers",
	Columns:   []schema.TableColumn{{Name: "id"}, {Name: "email"}, {Name: "phone"}},
	PKColumns: []int{0},
}

func TestOpString(t *testing.T) {
	tests := map[Op]string{
		Insert: "insert",
		Update: "update",
		Delete: "delete",
		AllOps: "all",
		0:      "Op(0)",
		9:      "Op(9)",
	}
	for op, want := range tests {
		if got := op.String(); got != want {
			t.Errorf("Op(%d).String() = %q, want %q", uint8(op), got, want)
		}
	}
}

func TestOpMatches(t *testing.T) {
	events := []Op{Insert, Update, Delete}
	for _, e := range events {
		if !AllOps.matches(e) {
			t.Errorf("AllOps should match %s", e)
		}
		for _, route := range events {
			if got, want := route.matches(e), route == e; got != want {
				t.Errorf("route %s matches %s = %v, want %v", route, e, got, want)
			}
		}
	}
}

func TestOpValidRoute(t *testing.T) {
	for _, op := range []Op{Insert, Update, Delete, AllOps} {
		if !op.validRoute() {
			t.Errorf("%s should be a valid route", op)
		}
	}
	for _, op := range []Op{0, 5, 255} {
		if op.validRoute() {
			t.Errorf("Op(%d) should not be a valid route", uint8(op))
		}
	}
}

func TestOpJSON(t *testing.T) {
	data, err := json.Marshal(struct{ Op Op }{Update})
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != `{"Op":"update"}` {
		t.Errorf("json = %s", data)
	}

	var back struct{ Op Op }
	if err := json.Unmarshal([]byte(`{"Op":"delete"}`), &back); err != nil {
		t.Fatal(err)
	}
	if back.Op != Delete {
		t.Errorf("unmarshal = %v", back.Op)
	}
	for _, bad := range []string{`{"Op":"create"}`, `{"Op":"insert|update"}`} {
		if err := json.Unmarshal([]byte(bad), &back); err == nil {
			t.Errorf("%s should fail", bad)
		}
	}
	if _, err := json.Marshal(struct{ Op Op }{0}); err == nil {
		t.Error("marshal of Op(0) should fail")
	}
}

func TestSplitRows(t *testing.T) {
	a, b, c, d := []any{1}, []any{2}, []any{3}, []any{4}
	tests := []struct {
		name   string
		action string
		rows   [][]any
		want   []rowChange
	}{
		{"insert", canal.InsertAction, [][]any{a, b}, []rowChange{{op: Insert, after: a}, {op: Insert, after: b}}},
		{"delete", canal.DeleteAction, [][]any{a}, []rowChange{{op: Delete, before: a}}},
		{"update pairs", canal.UpdateAction, [][]any{a, b, c, d}, []rowChange{
			{op: Update, before: a, after: b},
			{op: Update, before: c, after: d},
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := splitRows(tt.action, tt.rows)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("got %+v, want %+v", got, tt.want)
			}
		})
	}

	if _, err := splitRows(canal.UpdateAction, [][]any{a, b, c}); err == nil {
		t.Error("odd number of update rows should fail")
	}
	if _, err := splitRows("truncate", [][]any{a}); err == nil {
		t.Error("unknown action should fail")
	}
}

func TestNewEvent(t *testing.T) {
	tests := []struct {
		name   string
		change rowChange
		want   Event
	}{
		{
			name:   "insert",
			change: rowChange{op: Insert, after: []any{int64(1), "a@x.com", nil}},
			want: Event{
				Op: Insert, Schema: "shop", Table: "customers",
				PK:    map[string]any{"id": int64(1)},
				After: map[string]any{"id": int64(1), "email": "a@x.com", "phone": nil},
			},
		},
		{
			name:   "update with changed columns",
			change: rowChange{op: Update, before: []any{int64(1), "a@x.com", "111"}, after: []any{int64(1), "b@x.com", "111"}},
			want: Event{
				Op: Update, Schema: "shop", Table: "customers",
				PK:      map[string]any{"id": int64(1)},
				Before:  map[string]any{"id": int64(1), "email": "a@x.com", "phone": "111"},
				After:   map[string]any{"id": int64(1), "email": "b@x.com", "phone": "111"},
				Changed: []string{"email"},
			},
		},
		{
			name:   "delete takes the key from before",
			change: rowChange{op: Delete, before: []any{int64(3), "d@x.com", nil}},
			want: Event{
				Op: Delete, Schema: "shop", Table: "customers",
				PK:     map[string]any{"id": int64(3)},
				Before: map[string]any{"id": int64(3), "email": "d@x.com", "phone": nil},
			},
		},
		{
			name:   "extra column falls back to col_N",
			change: rowChange{op: Insert, after: []any{int64(1), "a@x.com", nil, "extra"}},
			want: Event{
				Op: Insert, Schema: "shop", Table: "customers",
				PK:    map[string]any{"id": int64(1)},
				After: map[string]any{"id": int64(1), "email": "a@x.com", "phone": nil, "col_3": "extra"},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := newEvent(customersTable, tt.change); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("got  %+v\nwant %+v", got, tt.want)
			}
		})
	}
}

func TestNewEventWithoutPrimaryKey(t *testing.T) {
	auditLog := &schema.Table{Schema: "shop", Name: "audit_log", Columns: []schema.TableColumn{{Name: "message"}}}
	e := newEvent(auditLog, rowChange{op: Insert, after: []any{"hi"}})
	if e.PK == nil || len(e.PK) != 0 {
		t.Errorf("PK = %#v, want empty map", e.PK)
	}
}

func TestNormalize(t *testing.T) {
	table := &schema.Table{Columns: []schema.TableColumn{
		{Name: "bio", Type: schema.TYPE_STRING, RawType: "text"},
		{Name: "doc", Type: schema.TYPE_STRING, RawType: "longtext"}, // JSON in MariaDB
		{Name: "photo", Type: schema.TYPE_STRING, RawType: "blob"},
		{Name: "hash", Type: schema.TYPE_BINARY, RawType: "varbinary(32)"},
		{Name: "status", Type: schema.TYPE_ENUM, EnumValues: []string{"active", "blocked"}},
		{Name: "tags", Type: schema.TYPE_SET, SetValues: []string{"a", "b", "c"}},
		{Name: "age", Type: schema.TYPE_NUMBER},
		{Name: "ts", Type: schema.TYPE_TIMESTAMP},
		{Name: "dt", Type: schema.TYPE_DATETIME},
	}}
	saoPaulo := time.FixedZone("-03", -3*60*60)
	local := time.Date(2026, 12, 2, 12, 4, 5, 0, saoPaulo)
	wall := time.Date(2026, 12, 2, 15, 4, 5, 0, time.UTC)
	tests := []struct {
		col  int
		in   any
		want any
	}{
		{0, []byte("café"), "café"},
		{1, []byte(`{"k":1}`), `{"k":1}`},
		{2, []byte{0xff, 0x00}, []byte{0xff, 0x00}},
		{3, []byte{0x01}, []byte{0x01}},
		{4, int64(2), "blocked"},
		{4, int64(0), ""}, // invalid option in MariaDB
		{5, int64(0b101), "a,c"},
		{5, int64(0), ""},
		{6, int64(42), int64(42)}, // a plain number does not change
		{0, nil, nil},
		{7, local, time.Date(2026, 12, 2, 15, 4, 5, 0, time.UTC)}, // same instant, in UTC
		{8, wall, wall},                                           // DATETIME has no time zone: unchanged
	}
	for _, tt := range tests {
		got := normalize(table, tt.col, tt.in)
		if !reflect.DeepEqual(got, tt.want) {
			t.Errorf("normalize(%s, %#v) = %#v, want %#v", table.Columns[tt.col].Name, tt.in, got, tt.want)
		}
	}
}

func TestNormalizeCopiesBytes(t *testing.T) {
	table := &schema.Table{Columns: []schema.TableColumn{{Name: "photo", Type: schema.TYPE_STRING, RawType: "blob"}}}
	original := []byte{1, 2, 3}
	got := normalize(table, 0, original).([]byte)
	original[0] = 9 // simulates go-mysql reusing the buffer
	if got[0] != 1 {
		t.Error("BLOB value was not copied")
	}
}

func TestEventJSON(t *testing.T) {
	e := newEvent(customersTable, rowChange{op: Update, before: []any{int64(1), "a", nil}, after: []any{int64(1), "b", nil}})
	data, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"op":"update"`, `"pk":{"id":1}`, `"changed":["email"]`} {
		if !strings.Contains(string(data), want) {
			t.Errorf("json %s does not contain %s", data, want)
		}
	}
}
