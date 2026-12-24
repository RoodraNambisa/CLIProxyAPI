package management

import (
	"context"
	"errors"
	"time"

	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// The caller holds the credential mutation lock. Project the new grant with the
// retained policy before persistence so the watcher and live manager agree.
func (h *Handler) commitAccountLogin(ctx context.Context, manager *auth.Manager, current, record *auth.Auth) (string, error) {
	if err := h.prepareTokenRecord(ctx, record); err != nil {
		return "", err
	}
	if err := h.validateLoginOwner(ctx); err != nil {
		return "", err
	}
	dir := h.configuredAuthDirSnapshot()
	record.Metadata = auth.MetadataWithDisabled(record)
	if record.Prefix != "" {
		record.Metadata["prefix"] = record.Prefix
	}
	if record.ProxyURL != "" {
		record.Metadata["proxy_url"] = record.ProxyURL
	}
	if err := auth.ApplyFileAuthProjection(record, auth.FileAuthProjectionOptions{
		Config: h.currentConfig(), AuthDir: dir, Path: record.FileName, Now: time.Now(),
	}); err != nil {
		return "", err
	}
	_, existingFile := auth.SourceHashSavePrecondition(ctx)
	// Standalone handlers and managers without a persistent store still use
	// the configured token store. Publish only after a successful write.
	if manager == nil || !manager.SupportsSourceConditionalSave() || current != nil && !existingFile {
		var saved string
		owned, _ := manager.CredentialStoreSnapshot()
		err := h.tokenDestination().use(owned, func(store auth.Store) error {
			if err := h.validateLoginOwner(ctx); err != nil {
				return err
			}
			if err := setFallbackStoreDirectory(store, owned, dir); err != nil {
				return err
			}
			var err error
			if creator, ok := store.(auth.ConditionalCreateStore); ok && !existingFile {
				saved, err = creator.SaveIfAbsent(ctx, record)
			} else {
				saved, err = store.Save(ctx, record)
			}
			return err
		})
		if err != nil || manager == nil {
			return saved, err
		}
		ctx = auth.WithSkipPersist(ctx)
	}
	var installed *auth.Auth
	var err error
	switch {
	case current != nil:
		var matched bool
		installed, matched, err = manager.UpdateIfCurrent(auth.WithForceRuntimeReplacement(ctx), current, record)
		if err == nil && !matched {
			return "", errors.New("credential changed during login")
		}
	case existingFile:
		// The source hash guards this disk-only replacement.
		installed, err = manager.Register(ctx, record)
	default:
		installed, err = manager.RegisterIfAbsent(ctx, record)
	}
	if err != nil {
		return "", err
	}
	return installed.Attributes["path"], nil
}
