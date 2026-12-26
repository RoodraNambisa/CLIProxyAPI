package management

import (
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
)

// Constructors and lazy readers materialize the same initial draft.
// No runtime has been replaced, so existing routing readers retain their
// generation. Subsequent changes go through publishRuntimeSnapshot.
func (store *configurationStore) initialize() error {
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.published.Load() != nil {
		return nil
	}
	snapshot, err := config.Clone(store.draft)
	if err != nil {
		return err
	}
	store.bindConfigSource(snapshot)
	store.published.Store(snapshot)
	return nil
}

// All publication and capture starts share the configuration lock. Revoke
// sensitive data before a caller can observe a stricter policy or a new root.
func (h *Handler) publishRuntimeSnapshot(next *config.Config) {
	old := h.settings.published.Load()
	if invalidatesCapture(old, next) {
		h.captures.Reset()
	}
	// A direct embedder can admit work before the first configuration
	// exists. Bind a new root and retire its predecessor together, even
	// on the first transition from an empty root to an explicit one.
	if credentialRootChanged(old, next) {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.credentialResources().resetDirectory()
		h.oauth.cancelPending(false)
	}
	h.settings.published.Store(next)
}

func credentialRootChanged(old, next *config.Config) bool {
	if old == nil {
		return next != nil && next.AuthDir != ""
	}
	return next == nil || old.AuthDir != next.AuthDir
}

func invalidatesCapture(old, next *config.Config) bool {
	if next == nil {
		return true
	}
	if old == nil {
		return false
	}
	if old.AuthDir != next.AuthDir {
		return true
	}
	a, b := old.RemoteManagement, next.RemoteManagement
	x, y := a.RequestCapture.Resolved(), b.RequestCapture.Resolved()
	tighter := func(before, after int) bool { return after > 0 && (before == 0 || after < before) }
	// The Gin access path is fixed at boot. Persisted edits are staged until
	// restart and alternate with the active path on subsequent reloads.
	return a.SecretKey != b.SecretKey || a.AllowRemote != b.AllowRemote ||
		!y.Enabled() || x.MaxMemoryMiB > y.MaxMemoryMiB || x.MaxDurationSeconds > y.MaxDurationSeconds ||
		x.MaxRetentionSeconds > y.MaxRetentionSeconds || x.MaxRecords > y.MaxRecords ||
		tighter(x.MaxRecordKiB, y.MaxRecordKiB) || tighter(x.MaxInFlight, y.MaxInFlight)
}

func (h *Handler) beginCapture(snapshot *config.Config, key string, options requestcapture.Options) error {
	if snapshot == nil {
		return requestcapture.ErrForbidden
	}
	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	if h.settings.published.Load() != snapshot {
		return requestcapture.ErrConflict
	}
	_, err := h.captures.Start(key, options, snapshot.RemoteManagement.RequestCapture)
	return err
}
