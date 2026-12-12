package config

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestSaveConfigPreserveCommentsFromSnapshot(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	source := []byte("# original\nrequest-retry: 1\n")
	cfg, err := ParseConfigSnapshot(source)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, []byte("# another editor\nrequest-retry: 2\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err = SaveConfigPreserveCommentsFromSnapshot(path, cfg, source); !errors.Is(err, ErrConfigSourceChanged) {
		t.Fatalf("wrong precondition: %v", err)
	}
	current, err := LoadConfig(path)
	if err != nil || current.RequestRetry != 2 {
		t.Fatal("stale draft overwritten")
	}
}
