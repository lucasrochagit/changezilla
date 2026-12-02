// Contract tests: check that each PositionStore in the library follows the
// rules the consumer relies on. The rules live in storetest.Run, which
// stores written outside the library can use too.
//
// Tests specific to each store are in file_test.go and memory_test.go.
package store_test

import (
	"path/filepath"
	"testing"

	"github.com/lucasrochagit/changezilla/store"
	"github.com/lucasrochagit/changezilla/store/storetest"
)

func TestFileContract(t *testing.T) {
	storetest.Run(t, func(t *testing.T) store.PositionStore {
		return store.NewFile(filepath.Join(t.TempDir(), "position.json"))
	})
}

func TestMemoryContract(t *testing.T) {
	storetest.Run(t, func(t *testing.T) store.PositionStore {
		return store.NewMemory()
	})
}
