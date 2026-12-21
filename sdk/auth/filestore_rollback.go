package auth

import (
	"bytes"
	"context"
	"errors"
	"sync/atomic"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

type fileUndoKey struct{}

// fileUndo retains the bytes already read under the file lock, never the
// open file or the credential supplied by the caller.
type fileUndo struct {
	store   *FileTokenStore
	path    string
	before  []byte
	existed bool
	written []byte
	started atomic.Bool
	ready   atomic.Bool
}

// WithSaveRollback binds one save to a compensating action. It keeps the
// normal Save / SaveIfAbsent entry points so store decorators still run.
func (s *FileTokenStore) WithSaveRollback(ctx context.Context) (context.Context, func(context.Context) error) {
	if ctx == nil {
		ctx = context.Background()
	}
	undo := &fileUndo{store: s}
	return context.WithValue(ctx, fileUndoKey{}, undo), undo.rollback
}

func (u *fileUndo) rollback(ctx context.Context) error {
	if !u.ready.CompareAndSwap(true, false) {
		return errors.New("auth filestore: no observed save to roll back")
	}
	if u.written == nil { // A disabled missing file or a semantic no-op.
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ctx = context.WithValue(ctx, fileUndoKey{}, nil)
	hash := cliproxyauth.SourceHashFromBytes(u.written)
	if !u.existed {
		err := u.store.DeleteIfSourceHashMatches(ctx, u.path, hash)
		if outcome, ok := cliproxyauth.DeleteOutcomeFromError(err); ok && outcome == cliproxyauth.DeleteOutcomeCommitted {
			return nil
		}
		return err
	}
	// Use the same guarded path resolution, target locks, and exchange checks
	// as Save. Never normalize a previous generation through JSON decoding.
	target := &cliproxyauth.Auth{ID: u.path, Attributes: map[string]string{"path": u.path}}
	_, err := u.store.save(ctx, target, false, hash, u)
	if fileTokenSaveCommitted(err) {
		return nil
	}
	return err
}

func (u *fileUndo) restore(ctx context.Context, w *fileTokenWrite) (string, error) {
	if w.path != u.path || !bytes.Equal(w.before.data, u.written) {
		return "", authfileguard.ErrPersistGenerationStale
	}
	warning, err := w.replace(ctx, u.before, "restore auth generation")
	if err != nil {
		return "", err
	}
	authfileguard.ClearManagerPersistedGeneration(w.path)
	return w.persistedPath, warning
}
