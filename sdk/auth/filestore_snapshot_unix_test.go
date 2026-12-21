//go:build unix

package auth

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// Recreate the same file name with identical bytes, permissions and mtime.
// Neither the wall clock nor the allocator's inode reuse policy is a test input.
func snapshotReplacement(t *testing.T, data []byte) (string, func() error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "auth.json")
	stamp := time.Unix(1700000000, 0)
	write := func() error {
		if errWrite := os.WriteFile(path, data, 0o600); errWrite != nil {
			return errWrite
		}
		return os.Chtimes(path, stamp, stamp)
	}
	if errWrite := write(); errWrite != nil {
		t.Fatal(errWrite)
	}
	return path, func() error {
		if errRemove := os.Remove(path); errRemove != nil {
			return errRemove
		}
		return write()
	}
}

func TestFileTokenSnapshotPinsOnlyForComparison(t *testing.T) {
	path, replace := snapshotReplacement(t, []byte(`{"type":"codex"}`))
	root, errOpen := os.OpenRoot(filepath.Dir(path))
	if errOpen != nil {
		t.Fatal(errOpen)
	}
	defer closeFileTokenRoot(root)
	name := filepath.Base(path)
	expected, errSnapshot := captureFileTokenSnapshot(root, name)
	if errSnapshot != nil {
		t.Fatal(errSnapshot)
	}
	defer expected.release()
	pin := expected.pin
	if pin == nil {
		t.Fatal("expected an open handle during validation")
	}
	if errValidate := expected.validate(root, name, path); errValidate != nil {
		t.Fatalf("unchanged file rejected: %v", errValidate)
	}
	if errReplace := replace(); errReplace != nil {
		t.Fatal(errReplace)
	}
	original, errStat := pin.Stat()
	if errStat != nil || !os.SameFile(original, expected.info) {
		t.Fatalf("original identity lost: %v", errStat)
	}
	current, errRead := readFileTokenSnapshot(root, name)
	if errRead != nil || current.pin != nil {
		t.Fatalf("one-shot read retained a handle or failed: %v", errRead)
	}
	if os.SameFile(original, current.info) || !original.ModTime().Equal(current.info.ModTime()) {
		t.Fatal("expected different files with the same timestamp")
	}
	if errValidate := expected.validate(root, name, path); !errors.Is(errValidate, authfileguard.ErrPersistGenerationStale) {
		t.Fatalf("replacement accepted: %v", errValidate)
	}
	if errClose := expected.close(); errClose != nil {
		t.Fatal(errClose)
	}
	if _, errStat = pin.Stat(); !errors.Is(errStat, os.ErrClosed) {
		t.Fatalf("expected a closed handle: %v", errStat)
	}
	if errClose := expected.close(); errClose != nil {
		t.Fatalf("second close: %v", errClose)
	}
}

type replacingSnapshotStorage struct {
	staticMarshaledTokenStorage
	replace func() error
}

func (s *replacingSnapshotStorage) MarshalTokenData() ([]byte, error) {
	if errReplace := s.replace(); errReplace != nil {
		return nil, errReplace
	}
	return []byte(`{"type":"codex","version":"updated"}`), nil
}

func TestFileTokenStorePreservesRecreatedFileDuringSaveAndDeletion(t *testing.T) {
	for _, op := range []string{"save", "delete"} {
		t.Run(op, func(t *testing.T) {
			data := []byte(`{"type":"codex","version":"original"}`)
			path, replace := snapshotReplacement(t, data)
			dir, name := filepath.Dir(path), filepath.Base(path)
			store := NewFileTokenStore()
			store.SetBaseDir(dir)
			var errOperation error
			switch op {
			case "save":
				_, errOperation = store.Save(t.Context(), &cliproxyauth.Auth{
					ID: name, FileName: name, Provider: "codex", Storage: &replacingSnapshotStorage{replace: replace},
				})
			case "delete":
				root, errOpen := os.OpenRoot(dir)
				if errOpen != nil {
					t.Fatal(errOpen)
				}
				defer closeFileTokenRoot(root)
				errOperation = store.DeleteAuthFileAtRootPrepared(dir, root, name, func(string, []byte) error { return replace() })
			}
			if !errors.Is(errOperation, authfileguard.ErrPersistGenerationStale) {
				t.Fatalf("expected stale generation: %v", errOperation)
			}
			if got, errRead := os.ReadFile(path); errRead != nil || !bytes.Equal(data, got) {
				t.Fatalf("replacement did not survive %s: %v", op, errRead)
			}
		})
	}
}

func TestFileTokenStoreIgnoresDiscoveryAfterSameContentReplacement(t *testing.T) {
	path, replace := snapshotReplacement(t, []byte(`{"type":"antigravity","access_token":"example"}`))
	old := fetchAntigravityProjectID
	t.Cleanup(func() { fetchAntigravityProjectID = old })
	called := false
	fetchAntigravityProjectID = func(context.Context, string, *http.Client) (string, error) {
		called = true
		if errReplace := replace(); errReplace != nil {
			t.Fatal(errReplace)
		}
		return "outdated-project", nil
	}
	store := NewFileTokenStore()
	entry, errRead := store.readAuthFile(t.Context(), path, filepath.Dir(path))
	if !called || errRead != nil || entry != nil {
		t.Fatalf("stale discovery result, called=%t entry=%t err=%v", called, entry != nil, errRead)
	}
}
