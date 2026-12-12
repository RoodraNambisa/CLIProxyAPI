package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestConfigSourceETagTracksKeyRewriteAndDraft(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	plain := []byte("# fixture\nremote-management:\n  secret-key: synthetic-fixture\n")
	if err := os.WriteFile(path, plain, 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	source, err := os.ReadFile(path)
	if err != nil || bytes.Equal(source, plain) || cfg.SourceETag != SourceETag(source) {
		t.Fatal("management key rewrite lost its source version")
	}
	draft, err := Clone(cfg)
	if err != nil || draft.SourceETag != cfg.SourceETag {
		t.Fatal("clone lost source version")
	}
	draft.RequestRetry = 5
	if err = SaveConfigPreserveCommentsFromSnapshot(path, draft, source); err != nil {
		t.Fatal(err)
	}
	next, err := os.ReadFile(path)
	if err != nil || draft.SourceETag != SourceETag(next) || cfg.SourceETag != SourceETag(source) {
		t.Fatal("only the saved draft should advance")
	}
	if err = SaveConfigPreserveCommentsFromSnapshot(path, cfg, next); !errors.Is(err, ErrConfigSourceChanged) {
		t.Fatal("stale config accepted a fresh source")
	}
	encoded, err := json.Marshal(draft)
	if err != nil || bytes.Contains(encoded, []byte("SourceETag")) || bytes.Contains(next, []byte("sourceetag")) {
		t.Fatal("source metadata was serialized")
	}
}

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
