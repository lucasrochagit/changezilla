package store_test

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/lucasrochagit/changezilla/store"
)

func TestMemorySetsSavedAt(t *testing.T) {
	s := store.NewMemory()
	ctx := context.Background()
	if err := s.Save(ctx, store.Position{GTID: "0-1-1"}); err != nil {
		t.Fatal(err)
	}
	p, _, _ := s.Load(ctx)
	if p.SavedAt.IsZero() {
		t.Error("SavedAt was not filled")
	}
}

// Run with "go test -race" so the race detector checks the mutex.
func TestMemoryConcurrentAccess(t *testing.T) {
	s := store.NewMemory()
	ctx := context.Background()
	var wg sync.WaitGroup
	for i := range 50 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			s.Save(ctx, store.Position{GTID: fmt.Sprintf("0-1-%d", i)})
		}()
		go func() {
			defer wg.Done()
			s.Load(ctx)
		}()
	}
	wg.Wait()
	if _, ok, _ := s.Load(ctx); !ok {
		t.Error("no position after concurrent saves")
	}
}
