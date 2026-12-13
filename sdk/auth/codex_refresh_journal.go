package auth

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// CodexRefreshJournalFor resolves the actual credential store at refresh time.
// A remote store must never silently downgrade to its local credential mirror.
func CodexRefreshJournalFor(ctx context.Context, auth *coreauth.Auth, configuredDir string) (codex.RefreshJournal, error) {
	if journal := codex.RefreshJournalFromContext(ctx); journal != nil {
		return journal, nil
	}
	store, explicit := codex.RefreshStoreBinding(ctx)
	if !explicit {
		store = GetTokenStore()
	}
	switch s := store.(type) {
	case *FileTokenStore:
		if s == nil {
			return nil, &codex.RefreshPreSendError{Stage: "claim"}
		}
		// A direct executor with a configured directory is independent of
		// unrelated SDK file stores registered in the same process.
		if base := s.baseDirSnapshot(); base != "" && (explicit || strings.TrimSpace(configuredDir) == "") {
			configuredDir = base
		}
	case nil:
		// Explicitly in-memory managers can still have an executor directory.
	default:
		return coreauth.CodexStoreRefreshJournal(store, auth)
	}
	return codexFileJournal(auth, configuredDir)
}

// RefreshJournalFor supports SDK file stores with no configured base directory
// and credentials loaded by absolute path.
func (s *FileTokenStore) RefreshJournalFor(auth *coreauth.Auth) (codex.RefreshJournal, error) {
	if s == nil {
		return nil, &codex.RefreshPreSendError{Stage: "claim"}
	}
	return codexFileJournal(auth, s.baseDirSnapshot())
}

func codexFileJournal(auth *coreauth.Auth, dir string) (codex.RefreshJournal, error) {
	dir = strings.TrimSpace(dir)
	if dir == "" && auth != nil {
		for _, candidate := range []string{auth.Attributes["path"], auth.FileName, auth.ID} {
			path := strings.TrimSpace(candidate)
			if !filepath.IsAbs(path) {
				continue
			}
			if canonical, errCanonical := filepath.EvalSymlinks(path); errCanonical == nil {
				path = canonical
			} else if !errors.Is(errCanonical, os.ErrNotExist) {
				return nil, &codex.RefreshPreSendError{Stage: "claim"}
			}
			dir = filepath.Dir(path)
			break
		}
	}
	if dir == "" {
		// In-memory SDK credentials still use the process-wide journal.
		return nil, nil
	}
	absolute, errAbs := filepath.Abs(dir)
	if errAbs != nil {
		return nil, &codex.RefreshPreSendError{Stage: "claim"}
	}
	return &codex.FileRefreshJournal{Dir: absolute}, nil
}
