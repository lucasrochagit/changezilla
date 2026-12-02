package store

import (
	"context"
	"sync"
	"time"
)

// Memory keeps the position in memory only: it is lost when the process
// exits. Useful in tests.
type Memory struct {
	mu  sync.Mutex
	pos Position
}

var _ PositionStore = (*Memory)(nil)

// NewMemory creates an empty Memory.
func NewMemory() *Memory { return &Memory{} }

// Load returns the position saved last, or ok=false if there is none.
func (s *Memory) Load(context.Context) (Position, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pos, !s.pos.IsZero(), nil
}

// Save replaces the position and fills in SavedAt.
func (s *Memory) Save(_ context.Context, p Position) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	p.SavedAt = time.Now().UTC()
	s.pos = p
	return nil
}
