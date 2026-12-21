package auth

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

type orderFileStore struct {
	*FileTokenStore
	after func()
	lists int
}

func (s *orderFileStore) List(ctx context.Context) ([]*cliproxyauth.Auth, error) {
	s.lists++
	return s.FileTokenStore.List(ctx)
}

func (s *orderFileStore) Save(ctx context.Context, a *cliproxyauth.Auth) (string, error) {
	path, err := s.FileTokenStore.Save(ctx, a)
	if err == nil && s.after != nil {
		s.after()
	}
	return path, err
}

func TestFillOrderFailureRestoresOnlyTheFileActuallyReplaced(t *testing.T) {
	for _, tc := range []struct {
		name              string
		existed, replaced bool
	}{
		{"new", false, false}, {"existing", true, false}, {"later change", true, true}, {"new with later change", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := t.TempDir()
			path := filepath.Join(base, "test.json")
			original := []byte("{\n  \"type\": \"fixture\", \"serial\": 9007199254740993\n}\n")
			later := []byte(`{"type":"fixture","serial":42}`)
			store := &orderFileStore{FileTokenStore: NewFileTokenStore()}
			store.SetBaseDir(base)
			m := cliproxyauth.NewManager(store, nil, nil)
			if err := m.Load(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := m.ConfigureFillOrder(filepath.Join(base, "config.yaml")); err != nil {
				t.Fatal(err)
			}
			if err := m.InitializeFillOrder(); err != nil {
				t.Fatal(err)
			}
			if err := m.CloseFillOrder(); err != nil {
				t.Fatal(err)
			}
			// The directory was scanned before a separate writer added this file.
			if tc.existed {
				if err := os.WriteFile(path, original, 0600); err != nil {
					t.Fatal(err)
				}
			}
			if tc.replaced {
				store.after = func() {
					if err := os.WriteFile(path, later, 0600); err != nil {
						t.Fatal(err)
					}
				}
			}
			_, err := m.Register(t.Context(), &cliproxyauth.Auth{ID: "test.json", Provider: "fixture", Metadata: map[string]any{"type": "fixture", "serial": 7}})
			outcome, known := cliproxyauth.SaveOutcomeFromError(err)
			if !known {
				t.Fatalf("missing order failure: %v", err)
			}
			if store.lists != 0 {
				t.Fatal("reloaded all credentials on a single-file update")
			}
			got, readErr := os.ReadFile(path)
			switch {
			case tc.replaced:
				if !bytes.Equal(got, later) || outcome != cliproxyauth.SaveOutcomeUncertain || !errors.Is(err, authfileguard.ErrPersistGenerationStale) {
					t.Errorf("late write lost or mislabeled: %v, %v", readErr, err)
				}
			case tc.existed:
				if !bytes.Equal(got, original) || outcome != cliproxyauth.SaveOutcomeRolledBack {
					t.Errorf("original file lost or rewritten: %v, %v", readErr, err)
				}
			default:
				if !errors.Is(readErr, os.ErrNotExist) || outcome != cliproxyauth.SaveOutcomeRolledBack {
					t.Errorf("failed create left a file: %v, %v", readErr, err)
				}
			}
			if _, ok := m.GetByID("test.json"); ok {
				t.Fatal("failed credentials were published")
			}
		})
	}
}
