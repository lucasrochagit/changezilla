package store_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lucasrochagit/changezilla/store"
)

func TestFileSurvivesReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nested", "dir", "position.json") // directories created on Save
	ctx := context.Background()
	if err := store.NewFile(path).Save(ctx, store.Position{GTID: "0-1-7"}); err != nil {
		t.Fatal(err)
	}
	// a new store on the same path, as after restarting the process
	p, ok, err := store.NewFile(path).Load(ctx)
	if err != nil || !ok || p.GTID != "0-1-7" || p.SavedAt.IsZero() {
		t.Fatalf("after reopen: %+v ok=%v err=%v", p, ok, err)
	}
	if _, err := os.Stat(path + ".tmp"); !os.IsNotExist(err) {
		t.Error("temporary file was left behind")
	}
}

func TestFileCorruptedIsError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "position.json")
	if err := os.WriteFile(path, []byte(`{"gtid": "0-1-`), 0o644); err != nil {
		t.Fatal(err)
	}
	_, ok, err := store.NewFile(path).Load(context.Background())
	if err == nil || ok {
		t.Fatalf("corrupted file: ok=%v err=%v, want an error", ok, err)
	}
	if !strings.Contains(err.Error(), "corrupted") {
		t.Errorf("error %q should say the file is corrupted", err)
	}
}

func TestFileReadsExistingFormat(t *testing.T) {
	// format written by cdc_consumer and the program it came from: their position files keep working
	path := filepath.Join(t.TempDir(), "position.json")
	old := `{
  "gtid": "0-1-415",
  "file": "mysql-bin.000001",
  "pos": 98123,
  "saved_at": "2026-11-27T19:25:01.123Z"
}`
	if err := os.WriteFile(path, []byte(old), 0o644); err != nil {
		t.Fatal(err)
	}
	p, ok, err := store.NewFile(path).Load(context.Background())
	if err != nil || !ok || p.GTID != "0-1-415" || p.File != "mysql-bin.000001" || p.Pos != 98123 {
		t.Fatalf("existing format: %+v ok=%v err=%v", p, ok, err)
	}
}

func TestFileSaveFailsOnBadPath(t *testing.T) {
	// the "directory" is a regular file: MkdirAll fails and the error reaches the caller
	dir := t.TempDir()
	blocker := filepath.Join(dir, "not-a-dir")
	if err := os.WriteFile(blocker, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	s := store.NewFile(filepath.Join(blocker, "position.json"))
	if err := s.Save(context.Background(), store.Position{GTID: "0-1-1"}); err == nil {
		t.Error("Save should fail when the directory cannot be created")
	}
}
