package store

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func mirrorFixture(t *testing.T, original []byte) *mirrorSave {
	t.Helper()
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if errClose := root.Close(); errClose != nil {
			t.Error(errClose)
		}
	})
	path := filepath.Join(dir, "fixture.json")
	if original != nil {
		if errWrite := os.WriteFile(path, original, 0600); errWrite != nil {
			t.Fatal(errWrite)
		}
	}
	auth := &cliproxyauth.Auth{ID: "fixture", Metadata: map[string]any{"state": "new"}, Attributes: map[string]string{"before": "unchanged"}}
	return &mirrorSave{store: "fixture", root: root, relative: "fixture.json", path: path, auth: auth}
}

func TestMirrorSaveRechecksNoOpGeneration(t *testing.T) {
	raw := []byte(`{"disabled":false,"state":"new"}`)
	tx := mirrorFixture(t, raw)
	original, err := captureAuthFileSnapshot(tx.root, tx.relative)
	if err != nil {
		t.Fatal(err)
	}
	tx.original = original
	// Same bytes, different owner. A semantic match must not skip the version check.
	if errRename := os.Rename(tx.path, tx.path+".old"); errRename != nil {
		t.Fatal(errRename)
	}
	if errWrite := os.WriteFile(tx.path, raw, 0600); errWrite != nil {
		t.Fatal(errWrite)
	}
	if errInstall := tx.install(t.Context()); !errors.Is(errInstall, authfileguard.ErrPersistGenerationStale) {
		t.Fatalf("stale file accepted: %v", errInstall)
	}
}

func TestMirrorSaveCompensation(t *testing.T) {
	original := []byte(`{ "state":"before" }`)
	for _, test := range []struct {
		name       string
		concurrent bool
	}{{"restore", false}, {"preserve newer file", true}} {
		t.Run(test.name, func(t *testing.T) {
			tx := mirrorFixture(t, original)
			if err := tx.stage(t.Context(), false, cliproxyauth.SourceHashFromBytes(original)); err != nil {
				t.Fatal(err)
			}
			expected, outcome := original, cliproxyauth.SaveOutcomeRolledBack
			if test.concurrent {
				expected = []byte(`{"state":"other"}`)
				if err := os.WriteFile(tx.path, expected, 0600); err != nil {
					t.Fatal(err)
				}
				outcome = cliproxyauth.SaveOutcomeUncertain
			}
			cause := errors.New("test remote not written")
			result := tx.abort(t.Context(), cause, "test")
			if got, ok := cliproxyauth.SaveOutcomeFromError(result); !ok || got != outcome || !errors.Is(result, cause) {
				t.Fatalf("unexpected outcome: %v", result)
			}
			if got, err := os.ReadFile(tx.path); err != nil || !bytes.Equal(expected, got) {
				t.Fatalf("wrong file after compensation: %v", err)
			}
			if tx.auth.FileName != "" || len(tx.auth.Attributes) != 1 || tx.auth.Attributes["before"] != "unchanged" {
				t.Fatal("stale runtime metadata after compensation")
			}
		})
	}
}
