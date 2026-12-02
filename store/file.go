package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"
)

// File keeps the position in a small local JSON file.
type File struct {
	path string
}

var _ PositionStore = (*File)(nil)

// NewFile creates a File at the given path. Missing directories are created
// on the first Save.
func NewFile(path string) *File {
	return &File{path: path}
}

// Path returns the file's path. Useful for logs.
func (s *File) Path() string { return s.path }

// Load reads the file. A missing file means "no position"; an unreadable or
// corrupted file is an error.
func (s *File) Load(context.Context) (Position, bool, error) {
	data, err := os.ReadFile(s.path)
	if errors.Is(err, fs.ErrNotExist) {
		return Position{}, false, nil
	}
	if err != nil {
		return Position{}, false, err
	}
	var p Position
	if err := json.Unmarshal(data, &p); err != nil {
		return Position{}, false, fmt.Errorf("position file %s is corrupted: %w", s.path, err)
	}
	return p, !p.IsZero(), nil
}

// Save writes to a temporary file and then renames it over the final one.
// Renaming is atomic on the file system: a reader sees the whole old file or
// the whole new one, never a piece of each.
func (s *File) Save(_ context.Context, p Position) error {
	if err := os.MkdirAll(filepath.Dir(s.path), 0o755); err != nil {
		return err
	}
	p.SavedAt = time.Now().UTC()
	data, err := json.MarshalIndent(p, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write(append(data, '\n')); err != nil {
		f.Close()
		return err
	}
	// Sync forces the data to disk before the rename. Without it, a power
	// loss right after could leave the renamed file empty.
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, s.path)
}
