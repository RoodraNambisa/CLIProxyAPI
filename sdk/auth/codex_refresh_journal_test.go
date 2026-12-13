package auth

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

type unavailableCodexStore struct{}

func (unavailableCodexStore) RefreshJournalFor(*coreauth.Auth) (codex.RefreshJournal, error) {
	return nil, errors.New("secret-storage-config")
}

func TestCodexRefreshJournalStoreBinding(t *testing.T) {
	dir := t.TempDir()
	base := filepath.Join(dir, "new")
	configured := filepath.Join(dir, "mirror")
	store := NewFileTokenStore()
	store.SetBaseDir(base)
	auth := &coreauth.Auth{ID: "credential.json"}
	ctx := codex.WithRefreshStore(t.Context(), store)
	journal, errJournal := CodexRefreshJournalFor(ctx, auth, configured)
	if errJournal != nil {
		t.Fatal(errJournal)
	}
	store.SetBaseDir(configured)
	if journal.(*codex.FileRefreshJournal).Dir != base {
		t.Fatal("manager binding changed during exchange")
	}
	if _, errStat := os.Stat(base); !errors.Is(errStat, os.ErrNotExist) {
		t.Fatal("resolution created files")
	}
	ctx = codex.WithRefreshStore(t.Context(), unavailableCodexStore{})
	if fallback, errBind := CodexRefreshJournalFor(ctx, auth, configured); fallback != nil || !codex.IsRefreshPreSendError(errBind) || strings.Contains(errBind.Error(), "secret") {
		t.Fatalf("unavailable store: %v", errBind)
	}
	explicit := codex.WithRefreshJournal(ctx, journal)
	if got, errBind := CodexRefreshJournalFor(explicit, auth, configured); errBind != nil || got != journal {
		t.Fatal("explicit binding lost", errBind)
	}
}

func TestCodexRefreshJournalExplicitPathAndAlias(t *testing.T) {
	dir := t.TempDir()
	name := filepath.Join(dir, "credential.json")
	if errWrite := os.WriteFile(name, []byte("{}"), 0o600); errWrite != nil {
		t.Fatal(errWrite)
	}
	alias := filepath.Join(t.TempDir(), "alias.json")
	if errLink := os.Symlink(name, alias); errLink != nil {
		t.Skip("symlinks unavailable")
	}
	store := NewFileTokenStore()
	key := strings.Repeat("d", 64)
	for idx, auth := range []*coreauth.Auth{{ID: name}, {FileName: alias}, {Attributes: map[string]string{"path": alias}}} {
		journal, errBind := store.RefreshJournalFor(auth)
		if errBind != nil {
			t.Fatal(errBind)
		}
		ok, errClaim := journal.RefreshClaim(t.Context(), key)
		if ok != (idx == 0) || errClaim != nil {
			t.Fatalf("alias claim %d: %v", idx, errClaim)
		}
	}
	if journal, errBind := CodexRefreshJournalFor(context.Background(), &coreauth.Auth{ID: "runtime"}, ""); errBind != nil || journal != nil {
		t.Fatal("unexpected file journal for runtime-only credential")
	}
}

func TestCodexRefreshJournalNilStoreIsAnExplicitBinding(t *testing.T) {
	ctx := codex.WithRefreshStore(t.Context(), unavailableCodexStore{})
	ctx = codex.WithRefreshStore(ctx, nil)
	store, bound := codex.RefreshStoreBinding(ctx)
	if store != nil || !bound {
		t.Fatalf("explicit nil store lost")
	}
	if journal, errBind := CodexRefreshJournalFor(ctx, &coreauth.Auth{ID: "runtime"}, ""); journal != nil || errBind != nil {
		t.Fatal("unexpected inherited binding", errBind)
	}
}

func TestCodexRefreshJournalRejectsUnrecognizedStoresAndNilProviders(t *testing.T) {
	dir := t.TempDir()
	mirror := filepath.Join(dir, "mirror")
	for _, store := range []any{struct{}{}, (*unavailableCodexStore)(nil), (*codex.FileRefreshJournal)(nil)} {
		ctx := codex.WithRefreshStore(t.Context(), store)
		bound, err := CodexRefreshJournalFor(ctx, &coreauth.Auth{ID: "fixture.json"}, mirror)
		if bound != nil || !codex.IsRefreshPreSendError(err) {
			t.Fatalf("unexpected fallback for %T", store)
		}
	}
	if _, err := os.Stat(mirror); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("mirror was accessed")
	}
}
