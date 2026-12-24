package management

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"

	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

var errChannelLoginIdentity = errors.New("conflicting channel login identity")

func channelUsesAccountID(provider string) bool {
	return provider == "google-ultra" || provider == "copilot"
}

// These providers reuse account filenames. Keep the operator's controls, but
// never copy old grants, minted keys, subscription state or quota snapshots.
func (h *Handler) saveChannelOAuthRecord(ctx context.Context, record *auth.Auth) (string, error) {
	if record == nil || record.ID == "" || record.Metadata == nil {
		return "", errors.New("invalid channel login record")
	}
	stableAccount := channelUsesAccountID(record.Provider)
	if !stableAccount && record.Provider != "devin" && record.Provider != "meta" {
		return "", errors.New("invalid channel login record")
	}
	manager := h.coreAuthRuntimeManager()
	if err := h.validateLoginOwner(ctx); err != nil {
		return "", err
	}
	var previous *auth.Auth
	if manager != nil {
		locked, unlock, err := manager.LockAuthMutation(ctx, record)
		if err != nil {
			return "", err
		}
		defer unlock()
		ctx = locked
		if err := h.validateLoginOwner(ctx); err != nil {
			return "", err
		}
		previous, _ = manager.GetByID(record.ID)
	}

	current := previous
	// A file may already exist before the watcher has published it.
	if (previous == nil || stableAccount && previous.Attributes[auth.SourceHashAttributeKey] == "") && h.configuredAuthDirSnapshot() != "" {
		raw, _, _, err := h.credentialFiles().readManagedAuthFile(record.ID)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		if err == nil {
			if previous != nil {
				// An unversioned runtime import may contain typed aliases. Compare
				// canonical JSON, then guard the write with the exact file hash.
				diskHash, errHash := auth.CanonicalSourceHashFromBytes(raw)
				canonical, err := auth.CanonicalMetadataBytes(previous)
				if errHash != nil || err != nil || !auth.SourceHashMatchesBytes(diskHash, canonical) {
					return "", errors.New("credential changed before login")
				}
			} else {
				var meta map[string]any
				if err := json.Unmarshal(raw, &meta); err != nil {
					return "", err
				}
				provider, _ := meta["type"].(string)
				disabled, _ := meta["disabled"].(bool)
				proxy, _ := meta["proxy_url"].(string)
				prefix, _ := meta["prefix"].(string)
				previous = &auth.Auth{ID: record.ID, Provider: provider, Disabled: disabled, ProxyURL: proxy, Prefix: prefix, Metadata: meta}
			}
			ctx = auth.WithSourceHashSavePrecondition(ctx, auth.SourceHashFromBytes(raw))
		}
	}
	if previous != nil {
		if previous.Provider != record.Provider || previous.Attributes["config_id"] != "" || !sameChannelAccount(previous, record) {
			return "", errChannelLoginIdentity
		}
		for _, key := range []string{
			"prefix", "priority", "weight", "note", "excluded_models", "disable_cooling", "headers",
			"label", "model_aliases", "model-aliases", "excluded-models", "disable-cooling",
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
	if stableAccount {
		return h.commitAccountLogin(ctx, manager, current, record)
	}
	// The selected login proxy overrides the saved route only on explicit opt-in.
	return h.saveTokenRecord(ctx, record)
}

func sameChannelAccount(old, next *auth.Auth) bool {
	if channelUsesAccountID(next.Provider) {
		a, _ := old.Metadata["account_id"].(string)
		b, _ := next.Metadata["account_id"].(string)
		return strings.TrimSpace(a) != "" && a == b
	}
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
