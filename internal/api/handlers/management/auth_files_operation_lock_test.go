package management

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"testing/synctest"
	"time"
)

// The upload target need not exist yet. Two handlers pointing at the same
// directory must serialize the whole operation, including rollback.
func TestManagedAuthOperationLocksDirectoryAliases(t *testing.T) {
	root := t.TempDir()
	real := filepath.Join(root, "credentials")
	alias := filepath.Join(root, "alias")
	if err := os.Mkdir(real, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(real, alias); err != nil {
		if runtime.GOOS == "windows" {
			t.Skip("directory symlinks are unavailable")
		}
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		release, err := lockManagedAuthFileOperationContext(t.Context(), filepath.Join(real, "entry.json"))
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		unlock, err := lockManagedAuthFileOperationContext(ctx, filepath.Join(alias, "entry.json"))
		if unlock != nil {
			unlock()
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("second operation bypassed the original path: %v", err)
		}
		other, err := lockManagedAuthFileOperationContext(t.Context(), filepath.Join(alias, "other.json"))
		if err != nil {
			t.Fatal(err)
		}
		other()
		release()
		same, err := lockManagedAuthFileOperationContext(t.Context(), filepath.Join(alias, "entry.json"))
		if err != nil {
			t.Fatal(err)
		}
		same()
	})
}
