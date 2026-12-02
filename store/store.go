// Package store defines how a consumer keeps track of how far it has read:
// the Position (the "bookmark") and the PositionStore interface (the storage
// "provider"). It also ships two ready implementations: File, the default,
// and Memory, for tests.
//
// Nothing here depends on a specific database, so any consumer package
// (mariadb today) can use it, and a store can be written without importing
// one.
package store

import (
	"context"
	"time"
)

// Position is the last point of the log processed in full, that is, the last
// transaction whose events have all gone through the handlers.
type Position struct {
	// GTID is the set of transactions already read, in the server's format,
	// e.g. "0-1-415" on MariaDB. With more than one domain the parts are
	// comma-separated: "0-1-415,1-2-30". It is the preferred way to resume.
	GTID string `json:"gtid"`

	// File and Pos are the binlog file and the offset inside it. They are the
	// fallback when the server does not report a GTID.
	File string `json:"file"`
	Pos  uint32 `json:"pos"`

	// SavedAt is when the position was saved. Informational only: the library
	// does not use it to decide anything.
	SavedAt time.Time `json:"saved_at"`
}

// IsZero reports whether the position is empty, that is, points nowhere.
func (p Position) IsZero() bool { return p.GTID == "" && p.File == "" }

// PositionStore saves and loads the position. It is the storage "provider":
// the library only knows this interface, and the user chooses where the
// position lives (a file, Redis, a table...).
//
// The library calls Load once, on start, and Save after each processed
// transaction, always from the same goroutine (never in parallel).
//
// Rules for implementers (store/storetest checks all of them):
//
//   - Load with nothing saved returns ok=false and a nil error. A read error
//     or corrupted data returns an error, never ok=false: "could not read"
//     must not be mistaken for "there is no position".
//   - Save is atomic: either the new position is written in full, or the
//     previous one is kept.
//   - The position does not expire on its own.
type PositionStore interface {
	Load(ctx context.Context) (p Position, ok bool, err error)
	Save(ctx context.Context, p Position) error
}

// TableStore is optional. A PositionStore that writes to a database table
// can implement it to say which table that is ("schema.table"). On start,
// the consumer refuses to run if a route captures that table, which would
// create a cycle: each Save would produce an event, which would produce
// another Save.
type TableStore interface {
	PositionTable() string
}
