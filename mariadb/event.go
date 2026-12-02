package mariadb

import (
	"bytes"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/go-mysql-org/go-mysql/schema"
)

// Op is the kind of change. A route picks a single operation (Insert, Update
// or Delete) or all of them (AllOps). Combinations like "insert or update" do
// not exist: for the same handler to hear two operations, register two
// routes.
type Op uint8

const (
	Insert Op = iota + 1 // 1
	Update               // 2
	Delete               // 3

	// AllOps is only valid in routes: "every operation". An Event never has
	// AllOps; it always has one of the three above.
	AllOps // 4
)

// Zero is left out on purpose: it is the value of an Op nobody filled in, so
// a forgotten operation is never mistaken for a real one.

var opNames = map[Op]string{Insert: "insert", Update: "update", Delete: "delete", AllOps: "all"}

// String returns "insert", "update", "delete" or "all".
func (o Op) String() string {
	if name, ok := opNames[o]; ok {
		return name
	}
	return fmt.Sprintf("Op(%d)", uint8(o))
}

// MarshalText makes JSON show the operation as text ("insert") instead of a
// number (1).
func (o Op) MarshalText() ([]byte, error) {
	if _, ok := opNames[o]; !ok {
		return nil, fmt.Errorf("invalid operation: %d", uint8(o))
	}
	return []byte(o.String()), nil
}

// UnmarshalText is the way back: it reads "insert" into an Op. Useful for
// whoever receives the events as JSON.
func (o *Op) UnmarshalText(text []byte) error {
	for op, name := range opNames {
		if string(text) == name {
			*o = op
			return nil
		}
	}
	return fmt.Errorf("unknown operation: %q", text)
}

// validRoute reports whether the value can be used in a route: one of the
// three operations or AllOps.
func (o Op) validRoute() bool { return o >= Insert && o <= AllOps }

// matches reports whether a route with this operation wants an event with
// operation e.
func (o Op) matches(e Op) bool { return o == AllOps || o == e }

// Event is one changed row. A transaction that touches several rows produces
// several events, all with the same GTID.
//
// Column values arrive with these types:
//
//	integers (TINYINT to BIGINT, YEAR, BIT)  int8 ... int64, uint8 ... uint64
//	FLOAT, DOUBLE                            float32, float64
//	DECIMAL                                  string (to keep precision)
//	CHAR, VARCHAR, TEXT, JSON                string
//	ENUM, SET                                string with the name(s), e.g. "active", "a,b"
//	DATETIME                                 time.Time, the stored wall clock, labeled UTC
//	TIMESTAMP                                time.Time in UTC
//	DATE, TIME                               string, e.g. "2026-11-30", "13:45:00"
//	BINARY, VARBINARY, BLOB                  []byte
//	NULL                                     nil
type Event struct {
	// ID is unique, and stays the same if the event is delivered again:
	// "<gtid>/<row index in the transaction>". Use it to discard duplicates.
	ID string `json:"id"`

	// GTID identifies the transaction on the server, e.g. "0-1-52".
	GTID string `json:"gtid"`

	Op     Op     `json:"op"`
	Schema string `json:"schema"`
	Table  string `json:"table"`

	// TS is when the transaction was written to the binlog (second precision).
	TS time.Time `json:"ts"`

	// Binlog is the event's "file:position", useful for debugging.
	Binlog string `json:"binlog"`

	// PK has only the primary key columns. It is empty if the table has none.
	PK map[string]any `json:"pk"`

	// Before is the row before the change (update and delete).
	Before map[string]any `json:"before,omitempty"`

	// After is the row after the change (insert and update).
	After map[string]any `json:"after,omitempty"`

	// Changed lists the columns whose value changed (update only).
	Changed []string `json:"changed,omitempty"`
}

// rowChange is a changed row before it becomes an Event: the operation and
// the raw values, in the table's column order.
type rowChange struct {
	op     Op
	before []any // nil on insert
	after  []any // nil on delete
}

// splitRows splits the rows of a binlog event into individual changes.
// go-mysql delivers one event with several rows at once:
//
//	insert: [row1, row2, ...]
//	delete: [row1, row2, ...]
//	update: [before1, after1, before2, after2, ...]  (always in pairs)
func splitRows(action string, rows [][]any) ([]rowChange, error) {
	var changes []rowChange
	switch action {
	case canal.InsertAction:
		for _, row := range rows {
			changes = append(changes, rowChange{op: Insert, after: row})
		}
	case canal.DeleteAction:
		for _, row := range rows {
			changes = append(changes, rowChange{op: Delete, before: row})
		}
	case canal.UpdateAction:
		if len(rows)%2 != 0 {
			return nil, fmt.Errorf("update with %d rows: expected before/after pairs", len(rows))
		}
		for i := 0; i < len(rows); i += 2 {
			changes = append(changes, rowChange{op: Update, before: rows[i], after: rows[i+1]})
		}
	default:
		return nil, fmt.Errorf("unknown binlog action: %q", action)
	}
	return changes, nil
}

// newEvent builds the Event of a change: operation, table, primary key,
// row before/after and changed columns. The fields that depend on the binlog
// position (ID, GTID, TS, Binlog) are filled in by the binlog reader.
func newEvent(t *schema.Table, c rowChange) Event {
	e := Event{
		Op:     c.op,
		Schema: t.Schema,
		Table:  t.Name,
		Before: rowToMap(t, c.before),
		After:  rowToMap(t, c.after),
	}
	key := c.after
	if key == nil {
		key = c.before
	}
	e.PK = primaryKey(t, key)
	if c.before != nil && c.after != nil {
		e.Changed = changedColumns(t, c.before, c.after)
	}
	return e
}

// rowToMap turns the list of values ([]any, in column order) into a map
// keyed by column name.
func rowToMap(t *schema.Table, row []any) map[string]any {
	if row == nil {
		return nil
	}
	m := make(map[string]any, len(row))
	for i, v := range row {
		m[columnName(t, i)] = normalize(t, i, v)
	}
	return m
}

// primaryKey takes only the primary key columns.
func primaryKey(t *schema.Table, row []any) map[string]any {
	pk := make(map[string]any, len(t.PKColumns))
	for _, i := range t.PKColumns {
		if i < len(row) {
			pk[columnName(t, i)] = normalize(t, i, row[i])
		}
	}
	return pk
}

// changedColumns compares before and after, column by column.
func changedColumns(t *schema.Table, before, after []any) []string {
	var changed []string
	for i := 0; i < len(before) && i < len(after); i++ {
		if !reflect.DeepEqual(before[i], after[i]) {
			changed = append(changed, columnName(t, i))
		}
	}
	return changed
}

// columnName falls back to "col_N" when the binlog row has more columns than
// the table's current structure (e.g. a column was dropped after the event).
func columnName(t *schema.Table, i int) string {
	if i < len(t.Columns) {
		return t.Columns[i].Name
	}
	return fmt.Sprintf("col_%d", i)
}

// normalize fixes values the binlog stores in a format that is not useful to
// readers:
//
//   - TEXT and JSON arrive as []byte; they become string;
//   - ENUM arrives as the option's number (1, 2...); it becomes the option's
//     name;
//   - SET arrives as a number where each bit is an option; it becomes "a,b";
//   - BLOB and BINARY stay []byte, but copied: the original points to
//     go-mysql's read buffer, which is reused afterwards;
//   - TIMESTAMP arrives in the machine's local time zone; it becomes UTC
//     (the same instant), so the output does not depend on where the
//     consumer runs.
//
// Everything else passes through unchanged.
func normalize(t *schema.Table, i int, v any) any {
	if i >= len(t.Columns) || v == nil {
		return v
	}
	col := t.Columns[i]
	switch val := v.(type) {
	case []byte:
		if isText(col) {
			return string(val)
		}
		return bytes.Clone(val)
	case int64:
		switch col.Type {
		case schema.TYPE_ENUM:
			return enumName(col.EnumValues, val)
		case schema.TYPE_SET:
			return setNames(col.SetValues, val)
		}
	case time.Time:
		if col.Type == schema.TYPE_TIMESTAMP {
			return val.UTC()
		}
	}
	return v
}

// isText reports whether the column holds text. go-mysql classifies TEXT,
// BLOB and VARCHAR all as TYPE_STRING; the original type (RawType) tells
// BLOB apart.
func isText(col schema.TableColumn) bool {
	switch col.Type {
	case schema.TYPE_JSON:
		return true
	case schema.TYPE_STRING:
		return !strings.Contains(col.RawType, "blob")
	}
	return false
}

// enumName: an ENUM stores the option's position, starting at 1. Zero is the
// special "" value MariaDB uses for invalid options.
func enumName(values []string, index int64) string {
	if index < 1 || int(index) > len(values) {
		return ""
	}
	return values[index-1]
}

// setNames: a SET stores one bit per selected option. 0b101 with options
// [a b c] means "a,c".
func setNames(values []string, bits int64) string {
	var names []string
	for i, name := range values {
		if bits&(1<<i) != 0 {
			names = append(names, name)
		}
	}
	return strings.Join(names, ",")
}
