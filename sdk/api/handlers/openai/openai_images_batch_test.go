package openai

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func TestWebImageBatchRejectsDuplicateSpoolAndOverbudget(t *testing.T) {
	dir := t.TempDir()
	accepted, duplicate := filepath.Join(dir, "accepted"), filepath.Join(dir, "duplicate")
	for _, path := range []string{accepted, duplicate} {
		if err := os.WriteFile(path, nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	b := webImageBatch{slots: []webImageAggregationSlot{{generated: true, result: parallelWebImageResult{path: accepted}}}, snapshot: core.ChatGPTWebImageConfigSnapshot{MaxImageResponseBytes: 11}}
	if !b.reserve(7) || b.reserve(-1) || b.reserve(5) || !b.reserve(4) || b.retained.Load() != 11 {
		t.Fatal("accepted results exceeded the batch budget")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, path := range []string{accepted, duplicate} {
		if err := b.acceptEvent(ctx, nil, nil, parallelWebImageEvent{path: path}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := os.Stat(accepted); err != nil || b.slots[0].result.path != accepted {
		t.Fatal("an extra event replaced or removed the accepted file")
	}
	if _, err := os.Stat(duplicate); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("duplicate spool not reclaimed")
	}
}
