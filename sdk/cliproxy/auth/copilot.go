package auth

import (
	"context"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"maps"
	"slices"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/copilot"
)

func (a *Auth) CopilotTokenValid(now time.Time) bool {
	if a == nil || a.Provider != copilot.Provider || authAccessToken(a) == "" || !copilot.TrustedAPI(authMetadataString(a, "base_url")) {
		return false
	}
	expires, ok := a.ExpirationTime()
	return !ok || now.Before(expires)
}

func (a *Auth) ActiveCopilotCatalog(now time.Time) *copilot.Catalog {
	if a == nil || a.Disabled || a.Status == StatusDisabled || !a.CopilotTokenValid(now) {
		return nil
	}
	if a.CopilotCatalog != nil {
		return a.CopilotCatalog.Active(now)
	}
	return copilot.PresetCatalog
}

func (a *Auth) inheritCopilotCatalog(old *Auth) {
	if old == nil || old.Provider != copilot.Provider {
		return
	}
	for _, key := range []string{"base_url", "account_id", "refresh_token"} {
		if authMetadataString(old, key) != authMetadataString(a, key) {
			a.CopilotCatalog = copilot.UnavailableCatalog
			return
		}
	}
	if a.CopilotCatalog == nil {
		a.CopilotCatalog = old.CopilotCatalog
	}
}

// PublishCopilotCatalog changes only the immutable in-memory directory. A slow
// response may never replace refreshed credentials or a newer installation.
func (m *Manager) PublishCopilotCatalog(expected *Auth, catalog *copilot.Catalog) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	current := m.auths[expected.ID]
	if current == nil || current.Provider != copilot.Provider || current.Disabled || current.Status == StatusDisabled ||
		current.installationID != expected.installationID || current.CopilotCatalog != expected.CopilotCatalog ||
		authAccessToken(current) != authAccessToken(expected) || authMetadataString(current, "base_url") != authMetadataString(expected, "base_url") {
		return false
	}
	current.CopilotCatalog = catalog
	return true
}

// WithAuthTransport applies the same per-installation transport as inference.
func (m *Manager) WithAuthTransport(ctx context.Context, a *Auth) context.Context {
	if rt := m.roundTripperFor(a); rt != nil {
		return context.WithValue(ctx, "cliproxy.roundtripper", rt)
	}
	return ctx
}

// Bind a Fusion continuation before selection so retries cannot move private
// tool state across accounts. Explicit client and credential pins keep priority.
func (m *Manager) copilotRequestOptions(ctx context.Context, providers []string, req core.Request, opts core.Options) (core.Options, error) {
	if !slices.Contains(providers, copilot.Provider) {
		return opts, nil
	}
	identity := captureAffinityIdentityWithHistoryPolicy(ctx, req, opts, false, false)
	opts.Metadata = maps.Clone(opts.Metadata)
	if opts.Metadata == nil {
		opts.Metadata = make(map[string]any)
	}
	if identity.scope != "" {
		opts.Metadata[core.CallerScopeMetadataKey] = identity.scope
	}
	if identity.identity.SessionID != "" {
		opts.Metadata["canonical_session_id"] = identity.identity.SessionID
	}
	if authenticatedModelTarget(ctx, opts) != "" || pinnedAuthIDFromMetadata(opts.Metadata) != "" {
		return opts, nil
	}
	exec, _ := m.Executor(copilot.Provider)
	if resolver, ok := exec.(interface {
		ContinuationAuth(context.Context, core.Request, core.Options) (string, error)
	}); ok {
		owner, err := resolver.ContinuationAuth(ctx, req, opts)
		if err != nil {
			return opts, err
		}
		if owner != "" {
			opts.Metadata[core.PinnedAuthMetadataKey] = owner
		}
	}
	return opts, nil
}
