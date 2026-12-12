package management

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"

	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// Devin and Meta reuse account filenames. Keep the operator's controls, but
// never copy old grants, minted keys, subscription state or quota snapshots.
func (h *Handler) saveChannelOAuthRecord(ctx context.Context, record *auth.Auth) (string, error) {
	if record == nil || record.ID == "" || record.Metadata == nil || (record.Provider != "devin" && record.Provider != "meta") {
		return "", errors.New("invalid channel login record")
	}
	manager := h.coreAuthRuntimeManager()
	var previous *auth.Auth
	if manager != nil {
		locked, unlock, err := manager.LockAuthMutation(ctx, record)
		if err != nil {
			return "", err
		}
		defer unlock()
		ctx = locked
		previous, _ = manager.GetByID(record.ID)
	}

	// A file may already exist before the watcher has published it.
	if previous == nil && h.configuredAuthDirSnapshot() != "" {
		raw, _, _, err := h.readManagedAuthFile(record.ID)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		if err == nil {
			var meta map[string]any
			if err := json.Unmarshal(raw, &meta); err != nil {
				return "", err
			}
			provider, _ := meta["type"].(string)
			disabled, _ := meta["disabled"].(bool)
			proxy, _ := meta["proxy_url"].(string)
			prefix, _ := meta["prefix"].(string)
			previous = &auth.Auth{Provider: provider, Disabled: disabled, ProxyURL: proxy, Prefix: prefix, Metadata: meta}
			auth.SetSourceHashAttribute(previous, raw)
		}
	}
	if previous != nil {
		if previous.Provider != record.Provider || previous.Attributes["config_id"] != "" || !sameChannelAccount(previous, record) {
			return "", errors.New("conflicting channel login identity")
		}
		for _, key := range []string{
			"prefix", "priority", "weight", "note", "excluded_models", "disable_cooling", "headers",
			"request_retry", "request-retry", "request_scoped_errors", "request-scoped-errors",
			"proxy_url", "proxy_region", auth.ProxyBindingMemoryKey, auth.RoutingAliasMetadataKey,
		} {
			if value, exists := previous.Metadata[key]; exists {
				record.Metadata[key] = value
			}
		}
		record.ProxyURL, record.Prefix = previous.ProxyURL, previous.Prefix
		record.Disabled = previous.Disabled || previous.Status == auth.StatusDisabled
		if record.Disabled {
			record.Status = auth.StatusDisabled
		}
		if hash := previous.Attributes[auth.SourceHashAttributeKey]; hash != "" {
			ctx = auth.WithSourceHashSavePrecondition(ctx, hash)
		}
	}
	// The selected login proxy overrides the saved route only on explicit opt-in.
	return h.saveTokenRecord(ctx, record)
}

func sameChannelAccount(old, next *auth.Auth) bool {
	if next.Provider == "devin" {
		a, _ := old.Metadata["user_id"].(string)
		b, _ := next.Metadata["user_id"].(string)
		if a != "" && b != "" {
			return a == b
		}
	}
	a, _ := old.Metadata["email"].(string)
	b, _ := next.Metadata["email"].(string)
	return a == "" || b == "" || strings.EqualFold(strings.TrimSpace(a), strings.TrimSpace(b))
}
