// Package storetest checks that an implementation of store.PositionStore
// follows the rules the consumer relies on (see the store.PositionStore
// documentation).
//
// The library's stores run this contract, and a store written in another
// project (Redis, a table...) runs the same one:
//
//	func TestMyStoreContract(t *testing.T) {
//		storetest.Run(t, func(t *testing.T) store.PositionStore {
//			return newMyStore(t) // a new, empty store on every call
//		})
//	}
//
// It follows the same model as the standard library's testing/fstest, which
// checks implementations of fs.FS.
package storetest

import (
	"context"
	"testing"

	"github.com/lucasrochagit/changezilla/store"
)

// Run executes every case of the contract. newStore must return a new, empty
// store on every call, so one case does not interfere with another.
func Run(t *testing.T, newStore func(t *testing.T) store.PositionStore) {
	t.Helper()
	ctx := context.Background()

	t.Run("empty store returns ok=false", func(t *testing.T) {
		p, ok, err := newStore(t).Load(ctx)
		if err != nil {
			t.Fatalf("Load on empty store: %v", err)
		}
		if ok || !p.IsZero() {
			t.Fatalf("Load on empty store = %+v, ok=%v; want zero position and ok=false", p, ok)
		}
	})

	t.Run("save then load", func(t *testing.T) {
		s := newStore(t)
		want := store.Position{GTID: "0-1-42", File: "mysql-bin.000002", Pos: 1234}
		mustSave(t, s, want)
		assertLoad(t, s, want)
	})

	t.Run("second save replaces the first", func(t *testing.T) {
		s := newStore(t)
		mustSave(t, s, store.Position{GTID: "0-1-10", File: "mysql-bin.000001", Pos: 100})
		want := store.Position{GTID: "0-1-11", File: "mysql-bin.000001", Pos: 200}
		mustSave(t, s, want)
		assertLoad(t, s, want)
	})

	t.Run("gtid with several domains", func(t *testing.T) {
		s := newStore(t)
		want := store.Position{GTID: "0-1-445,1-2-30,7-9-1000000", File: "mysql-bin.000010", Pos: 4}
		mustSave(t, s, want)
		assertLoad(t, s, want)
	})

	t.Run("file and pos without gtid", func(t *testing.T) {
		s := newStore(t)
		want := store.Position{File: "mysql-bin.000003", Pos: 98765}
		mustSave(t, s, want)
		assertLoad(t, s, want)
	})
}

func mustSave(t *testing.T, s store.PositionStore, p store.Position) {
	t.Helper()
	if err := s.Save(context.Background(), p); err != nil {
		t.Fatalf("Save(%+v): %v", p, err)
	}
}

// assertLoad compares only GTID, File and Pos: SavedAt is informational and
// each store may fill it in (or not) its own way.
func assertLoad(t *testing.T, s store.PositionStore, want store.Position) {
	t.Helper()
	got, ok, err := s.Load(context.Background())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if !ok {
		t.Fatalf("Load returned ok=false after Save(%+v)", want)
	}
	if got.GTID != want.GTID || got.File != want.File || got.Pos != want.Pos {
		t.Fatalf("Load = {GTID:%q File:%q Pos:%d}, want {GTID:%q File:%q Pos:%d}",
			got.GTID, got.File, got.Pos, want.GTID, want.File, want.Pos)
	}
}
