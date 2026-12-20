package store

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestGitAuthLocksReleaseOnPartialAcquisition(t *testing.T) {
	dir := t.TempDir()
	root, errOpen := os.OpenRoot(dir)
	if errOpen != nil {
		t.Fatal(errOpen)
	}
	t.Cleanup(func() {
		if err := root.Close(); err != nil {
			t.Error(err)
		}
	})
	paths := []string{filepath.Join(dir, "a.json"), filepath.Join(dir, "b.json")}
	// A file at the parent path forces the second persistent target to fail.
	if errWrite := root.WriteFile("blocked", nil, 0o600); errWrite != nil {
		t.Fatal(errWrite)
	}
	if unlock, errLock := lockGitAuthFiles(t.Context(), root, paths, []string{"a.json", filepath.Join("blocked", "b.json")}); errLock == nil || unlock != nil {
		t.Fatalf("expected failed lock with no ownership, got err=%v, unlock=%v", errLock, unlock != nil)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	unlock, errLock := lockGitAuthFiles(ctx, root, paths, []string{"a.json", "b.json"})
	if errLock != nil {
		t.Fatal(errLock)
	}
	if errUnlock := unlock(); errUnlock != nil {
		t.Error(errUnlock)
	}
}
