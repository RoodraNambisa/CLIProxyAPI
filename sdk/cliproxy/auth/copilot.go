package auth

import (
	"context"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/copilot"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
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
	current := m.credentials.get(expected.ID)
	if current == nil || current.Provider != copilot.Provider || current.Disabled || current.Status == StatusDisabled ||
		current.installationID != expected.installationID || current.CopilotCatalog != expected.CopilotCatalog ||
		authAccessToken(current) != authAccessToken(expected) || authMetadataString(current, "base_url") != authMetadataString(expected, "base_url") {
		m.mu.Unlock()
		return false
	}
	current.CopilotCatalog = catalog
	m.mu.Unlock()

	// Model changes refresh the scheduler after registry publication. An
	// identical directory skips publication, but its expiry still advances.
	if expected.CopilotCatalog != catalog && expected.CopilotCatalog.SameModels(catalog) {
		m.RefreshSchedulerEntry(expected.ID)
	}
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

func copilotSource(models protocolModels, a *Auth, model string) (string, bool) {
	base := canonicalModelKey(model)
	source, decisions := models.ClientRoute(a.ID, base)
	if source == "" && a.Prefix != "" {
		source, decisions = models.ClientRoute(a.ID, a.Prefix+"/"+base)
	}
	return source, decisions
}

// A public alias can mean different protocols for two credentials. The
// credential's own published source wins over global alias table ordering.
func credentialSupportsModelFormat(models protocolModels, a *Auth, format translator.Format, model string) bool {
	switch format {
	case codexWebRTC, codexWebSocket:
		if !SupportsCodexLive(a) {
			return false
		}
		_, err := nativeRealtimeModel(models, a.ID, model, format)
		return err == nil
	case openAILiveFormat, translator.FormatCodexLive:
		return credentialSupportsExecutionFormat(models, a, format)
	default:
		if a != nil && models.ClientUsesRealtime(a.ID, model) {
			return false
		}
	}
	if a == nil || a.Provider != copilot.Provider {
		return format != translator.FormatOpenAIDecisions && credentialSupportsExecutionFormat(models, a, format)
	}
	if !credentialSupportsExecutionFormat(models, a, format) {
		return false
	}
	source, decisions := copilotSource(models, a, model)
	if decisions != (format == translator.FormatOpenAIDecisions) {
		return false
	}
	if !decisions {
		return !copilot.IsDecisionsModel(strings.TrimPrefix(source, copilot.ModelPrefix))
	}
	return a.ActiveCopilotCatalog(time.Now()).AdvertisesDecisions(strings.TrimPrefix(source, copilot.ModelPrefix))
}

// DecisionsModels limits the capability lookup to this caller's account set.
// Cooldown and request slots are evaluated during scheduling, not discovery.
func (m *Manager) DecisionsModels(ctx context.Context, target string) map[string]string {
	if m == nil {
		return nil
	}
	clients, scoped := m.ClientAPIKeyCatalogClients(ctx)
	var allowed map[string]bool
	if scoped {
		allowed = make(map[string]bool, len(clients))
		for _, id := range clients {
			allowed[id] = true
		}
	}
	now := time.Now()
	m.mu.RLock()
	var out map[string]string
	for id := range m.credentials.providerIDs(copilot.Provider) {
		if target != "" && id != target || scoped && !allowed[id] {
			continue
		}
		a := m.credentials.get(id)
		if a == nil || a.CopilotCatalog == nil {
			continue
		}
		catalog := a.ActiveCopilotCatalog(now)
		if catalog == nil {
			continue
		}
		for name, source := range m.models.ClientDecisionsRoutes(id) {
			if !catalog.AdvertisesDecisions(strings.TrimPrefix(source, copilot.ModelPrefix)) {
				continue
			}
			if out == nil {
				out = make(map[string]string)
			}
			out[strings.ToLower(name)] = name
		}
	}
	m.mu.RUnlock()
	return out
}
