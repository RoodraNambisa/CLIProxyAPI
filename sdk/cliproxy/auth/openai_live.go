package auth

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	sdkaccess "github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

// OpenAILiveModel is the public WebRTC route, independent of Codex Live.
const OpenAILiveModel = "gpt-live-1.2"
const openAILiveFormat translator.Format = "openai-live-sessions"

type openAILiveRoute struct {
	cfg                *config.Config
	providers          []string
	target, delegation string
}

// Keep the selector's 429 and retry hints intact. Only the Live response
// writer uses the client status captured with this selection's configuration.
type openAILiveCooldown struct {
	*modelCooldownError
	selection    error
	clientStatus int
}

func (e *openAILiveCooldown) Unwrap() error               { return e.selection }
func (e *openAILiveCooldown) LiveCooldownStatusCode() int { return e.clientStatus }

// AcquireOpenAILiveSession selects one registered compatibility credential.
// The caller restricts providers to the authenticated client's allowed set.
func (m *Manager) AcquireOpenAILiveSession(ctx, lifetime context.Context, providers []string, delegation string, body []byte) (*CodexLiveLease, error) {
	if lifetime == nil {
		return nil, &Error{Code: "invalid_request", Message: "live session lifetime is required", HTTPStatus: http.StatusBadRequest}
	}
	route := &openAILiveRoute{cfg: m.currentConfig(), providers: providers, target: sdkaccess.CredentialTargetAuthID(ctx), delegation: delegation}
	lease, err := m.acquireLive(ctx, lifetime, OpenAILiveModel, core.Options{OriginalRequest: body}, route)
	var cooldown *modelCooldownError
	if err != nil && errors.As(err, &cooldown) && statusCodeFromError(err) == http.StatusTooManyRequests {
		policy := config.SDKConfig{CooldownStatusCode: route.cfg.Routing.Cooldown.StatusCode}
		return nil, &openAILiveCooldown{cooldown, err, policy.EffectiveCooldownStatusCode()}
	}
	return lease, err
}

func supportsOpenAILive(a *Auth) bool {
	if !isOpenAICompatAPIKeyAuth(a) || strings.TrimSpace(a.Attributes["api_key"]) == "" || a.ExecutionProvider() == "codex" || strings.EqualFold(a.Provider, "codex") {
		return false
	}
	if kind := a.Attributes["config_kind"]; kind != "" && kind != "openai" {
		return false
	}
	for _, key := range []string{"auth_mode", "authMode"} {
		if mode, present := a.Metadata[key]; present && mode != "api_key" && mode != "apikey" {
			return false
		}
	}
	return a.Metadata["access_token"] == nil && a.Metadata["refresh_token"] == nil
}

// Check the effective per-key model policy as well as the registry. A stale
// registration, an OAuth model alias or a fixed target cannot grant access.
func (r *openAILiveRoute) models(a *Auth) []config.OpenAICompatibilityModel {
	if !supportsOpenAILive(a) || (r.target != "" && a.ID != r.target) || !slices.Contains(r.providers, a.ExecutionProvider()) {
		return nil
	}
	id := a.Attributes["config_id"]
	var parent *config.OpenAICompatibility
	var key *config.OpenAICompatibilityAPIKey
	secret := strings.TrimSpace(a.Attributes["api_key"])
	if ref, ok := r.cfg.APICredentialByID(id); ok {
		parent = ref.Parent
		key, _ = ref.Value.(*config.OpenAICompatibilityAPIKey)
	} else {
		parent = resolveOpenAICompatConfig(r.cfg, a.Attributes["provider_key"], a.Attributes["compat_name"], a.Provider)
		if parent == nil {
			return nil
		}
		for i := range parent.APIKeyEntries {
			candidate := &parent.APIKeyEntries[i]
			if id != "" && candidate.CredentialID == id {
				key = candidate
				break
			}
			// Prefer an exact ID over an unmanaged entry sharing the old key.
			if key == nil && (id == "" || candidate.CredentialID == "") && strings.TrimSpace(candidate.APIKey) == secret {
				key = candidate
			}
		}
	}
	// A durable ID survives key rotation. Until the watcher catches up, the
	// old runtime credential must not inherit the replacement's model policy.
	if parent == nil || key == nil || strings.TrimSpace(key.APIKey) != secret {
		return nil
	}
	entry := config.EffectiveOpenAIEntry(parent, key)
	if entry.Disabled || strings.TrimSpace(entry.BaseURL) == "" || strings.TrimSpace(entry.BaseURL) != strings.TrimSpace(a.Attributes["base_url"]) {
		return nil
	}
	if name := strings.TrimSpace(a.Attributes["compat_name"]); name != "" && !strings.EqualFold(name, strings.TrimSpace(entry.Name)) {
		return nil
	}
	return entry.Models
}

func (r *openAILiveRoute) allows(a *Auth) bool {
	models := r.models(a)
	if !slices.ContainsFunc(models, func(model config.OpenAICompatibilityModel) bool {
		return model.Alias == OpenAILiveModel || model.Alias == "" && model.Name == OpenAILiveModel
	}) {
		return false
	}
	if r.delegation == "" {
		return true
	}
	// The upstream executes delegation on this same project. Only an
	// explicitly published, available native model can be sent unchanged.
	reg := registry.GetGlobalRegistry()
	if !reg.ClientSupportsModel(a.ID, r.delegation) || !reg.ClientModelAvailable(a.ID, r.delegation) {
		return false
	}
	if blocked, _, _ := isAuthBlockedForModel(a, r.delegation, time.Now()); blocked {
		return false
	}
	for _, model := range models {
		if model.Name == r.delegation && (model.Alias == "" || model.Alias == model.Name) {
			return true
		}
	}
	return false
}

func (r *openAILiveRoute) supportsModel(a *Auth, upstream string) bool {
	return slices.Contains(resolveModelAliasPoolFromConfigModels(OpenAILiveModel, r.models(a)), upstream)
}
