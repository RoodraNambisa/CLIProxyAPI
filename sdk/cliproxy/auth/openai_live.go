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

// OpenAILiveModel is the project WebRTC and primary WebSocket model, independent of Codex OAuth.
const OpenAILiveModel = "gpt-live-1.2"
const OpenAILiveVoiceModel = "gpt-live-1.1"

func IsProjectLiveModel(model string) bool {
	return model == OpenAILiveModel || model == OpenAILiveVoiceModel
}

const openAILiveFormat translator.Format = "openai-live-sessions"

type openAILiveRoute struct {
	catalog                   schedulingModels
	cfg                       *config.Config
	providers                 []string
	target, delegation, model string
	instance                  string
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

// AcquireOpenAILiveSession selects one registered project API credential.
// The caller restricts providers to the authenticated client's allowed set.
func (m *Manager) AcquireOpenAILiveSession(ctx, lifetime context.Context, providers []string, delegation string, body []byte) (*CodexLiveLease, error) {
	return m.acquireProjectMedia(ctx, lifetime, providers, ProjectMediaRequest{Model: OpenAILiveModel, Delegation: delegation, Body: body})
}

// ProjectMediaRequest names an explicitly selected upstream surface. A
// continuation can additionally pin the credential and its runtime instance.
type ProjectMediaRequest struct {
	Model, Delegation, AuthID, Instance string
	Body                                []byte
}

func (m *Manager) AcquireProjectMedia(ctx, lifetime context.Context, providers []string, request ProjectMediaRequest) (*CodexLiveLease, error) {
	if !projectModelEnabled(m.currentConfig(), request.Model) {
		return nil, &Error{Code: "project_media_disabled", Message: "Project media is not enabled for this model", HTTPStatus: http.StatusNotFound}
	}
	return m.acquireProjectMedia(ctx, lifetime, providers, request)
}

func (m *Manager) acquireProjectMedia(ctx, lifetime context.Context, providers []string, request ProjectMediaRequest) (*CodexLiveLease, error) {
	if lifetime == nil {
		return nil, &Error{Code: "invalid_request", Message: "live session lifetime is required", HTTPStatus: http.StatusBadRequest}
	}
	route := &openAILiveRoute{catalog: m.models, cfg: m.currentConfig(), providers: providers, target: sdkaccess.CredentialTargetAuthID(ctx), delegation: request.Delegation, model: request.Model, instance: request.Instance}
	if request.AuthID != "" {
		if route.target != "" && route.target != request.AuthID {
			return nil, &Error{Code: "project_mismatch", Message: "Project credential mismatch", HTTPStatus: http.StatusForbidden}
		}
		route.target = request.AuthID
	}
	lease, err := m.acquireLive(ctx, lifetime, request.Model, core.Options{OriginalRequest: request.Body}, route, openAILiveFormat)
	var cooldown *modelCooldownError
	if err != nil && errors.As(err, &cooldown) && statusCodeFromError(err) == http.StatusTooManyRequests {
		policy := config.SDKConfig{CooldownStatusCode: route.cfg.Routing.Cooldown.StatusCode}
		return nil, &openAILiveCooldown{cooldown, err, policy.EffectiveCooldownStatusCode()}
	}
	return lease, err
}

func supportsOpenAILive(a *Auth) bool {
	if a == nil || strings.TrimSpace(a.Attributes["api_key"]) == "" {
		return false
	}
	kind := a.Attributes["config_kind"]
	if a.ExecutionProvider() == "codex" || strings.EqualFold(a.Provider, "codex") {
		if kind != "codex" || a.Provider != "codex" || a.ExecutionProvider() != "codex" || a.Attributes["compat_name"] != "" {
			return false
		}
	} else if !isOpenAICompatAPIKeyAuth(a) || (kind != "" && kind != "openai") {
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
	if !supportsOpenAILive(a) || (r.instance != "" && a.RuntimeInstanceID() != r.instance) || (r.target != "" && a.ID != r.target) || !slices.Contains(r.providers, a.ExecutionProvider()) {
		return false
	}
	// Delegation runs on the same project. It must be available by its original name.
	if r.delegation != "" {
		reg := r.catalog
		if !reg.ClientSupportsModel(a.ID, r.delegation) || !reg.ClientModelAvailable(a.ID, r.delegation) {
			return false
		}
		if blocked, _, _ := isAuthBlockedForModel(a, r.delegation, time.Now()); blocked {
			return false
		}
	}
	if a.Provider == "codex" {
		key := codexProjectKey(r.cfg, a)
		if !projectModelEnabled(r.cfg, r.model) || key == nil || !codexProjectDeclares(key, r.model) {
			return false
		}
		reg := r.catalog
		if source, _ := reg.ClientRoute(a.ID, r.model); source != r.model || !reg.ClientModelAvailable(a.ID, r.model) {
			return false
		}
		if r.delegation == "" {
			return true
		}
		source, _ := reg.ClientRoute(a.ID, r.delegation)
		return source == r.delegation && codexProjectDeclares(key, r.delegation)
	}
	models := r.models(a)
	if !IsProjectLiveModel(r.model) {
		// Media models on dedicated endpoints must be authorized by their exact
		// wire name, even when another text model shares the same public alias.
		if !projectModelEnabled(r.cfg, r.model) || !slices.ContainsFunc(models, func(m config.OpenAICompatibilityModel) bool {
			return m.Name == r.model && (m.Alias == "" || m.Alias == m.Name)
		}) {
			return false
		}
	}
	if !slices.ContainsFunc(models, func(model config.OpenAICompatibilityModel) bool {
		return model.Alias == r.model || model.Alias == "" && model.Name == r.model
	}) {
		return false
	}
	return r.delegation == "" || slices.ContainsFunc(models, func(model config.OpenAICompatibilityModel) bool {
		return model.Name == r.delegation && (model.Alias == "" || model.Alias == model.Name)
	})
}

func (r *openAILiveRoute) supportsModel(a *Auth, upstream string) bool {
	if a.Provider == "codex" || !IsProjectLiveModel(r.model) {
		return upstream == r.model
	}
	return slices.Contains(resolveModelAliasPoolFromConfigModels(r.model, r.models(a)), upstream)
}

// CodexProjectLiveEnabled is shared by registration and selection. Neither a
// Responses WebSocket flag nor an OAuth catalog authorizes project traffic.
func CodexProjectLiveEnabled(cfg *config.Config, a *Auth) bool {
	return CodexProjectModelEnabled(cfg, a, OpenAILiveModel)
}

func projectModelEnabled(cfg *config.Config, model string) bool {
	if cfg == nil {
		return false
	}
	if IsProjectLiveModel(model) {
		return cfg.Multimedia.LiveSessions
	}
	cap := registry.ProjectMediaModel(model)
	return cfg.Multimedia.Realtime && cap.Realtime != "" || cfg.Multimedia.Audio && cap.Audio()
}

func CodexProjectModelEnabled(cfg *config.Config, a *Auth, model string) bool {
	if !projectModelEnabled(cfg, model) {
		return false
	}
	if !supportsOpenAILive(a) || a.Provider != "codex" {
		return false
	}
	key := codexProjectKey(cfg, a)
	return key != nil && codexProjectDeclares(key, model)
}

func codexProjectKey(cfg *config.Config, a *Auth) *config.CodexKey {
	if cfg == nil {
		return nil
	}
	id := a.Attributes["config_id"]
	var key *config.CodexKey
	if ref, ok := cfg.APICredentialByID(id); ok {
		key, _ = ref.Value.(*config.CodexKey)
	} else {
		key = resolveAPIKeyConfigExact(cfg.CodexKey, a)
	}
	// Fail closed while a key, base URL, prefix or channel identity is rotating.
	if key == nil || key.Disabled || (key.CredentialID != "" && key.CredentialID != id) ||
		strings.TrimSpace(key.APIKey) != a.Attributes["api_key"] ||
		strings.TrimSpace(key.BaseURL) == "" || strings.TrimSpace(key.BaseURL) != a.Attributes["base_url"] ||
		strings.TrimSpace(key.Prefix) != a.Prefix || !projectHeadersMatch(key.Headers, a.Attributes) {
		return nil
	}
	return key
}

func codexProjectDeclares(key *config.CodexKey, name string) bool {
	declared := false
	for _, model := range key.Models {
		source, alias := strings.TrimSpace(model.Name), strings.TrimSpace(model.Alias)
		if alias == "" {
			alias = source
		}
		if !strings.EqualFold(alias, name) {
			continue
		}
		if alias != name || source != name {
			return false
		}
		declared = true
	}
	if !declared {
		return false
	}
	for _, pattern := range key.ExcludedModels {
		if MatchModelWildcard(strings.ToLower(strings.TrimSpace(pattern)), strings.ToLower(name)) {
			return false
		}
	}
	return true
}

// Project and organization headers can change without rotating the secret.
// The synthesizer stores normalized headers as header:<name> attributes.
func projectHeadersMatch(headers, attrs map[string]string) bool {
	n := 0
	for name, value := range attrs {
		if field, ok := strings.CutPrefix(name, "header:"); ok {
			if headers[field] != value {
				return false
			}
			n++
		}
	}
	return n == len(headers)
}

// ProjectMediaAllowed revalidates the existing credential without picking a
// replacement or reserving a second admission slot on a control connection.
func (m *Manager) ProjectMediaAllowed(ctx context.Context, lease *CodexLiveLease, model, delegation string) bool {
	if m == nil || lease == nil || lease.Context().Err() != nil {
		return false
	}
	a := lease.CloneAuth()
	cfg := m.currentConfig()
	if !projectModelEnabled(cfg, model) {
		return false
	}
	r := openAILiveRoute{catalog: m.models, cfg: cfg, providers: []string{a.ExecutionProvider()}, target: sdkaccess.CredentialTargetAuthID(ctx), model: model, delegation: delegation}
	return r.allows(a) && r.supportsModel(a, lease.Model())
}

// ProjectTranscriptionAllowed validates optional input transcription on the
// same live project. It neither reserves another slot nor borrows a grant.
func (m *Manager) ProjectTranscriptionAllowed(ctx context.Context, lease *CodexLiveLease, model string) bool {
	if m == nil || lease == nil || lease.Context().Err() != nil || registry.ProjectMediaModel(model).Realtime != registry.RealtimeTranscription {
		return false
	}
	cfg := m.currentConfig()
	if cfg == nil || !cfg.Multimedia.Realtime {
		return false
	}
	a := lease.CloneAuth()
	r := openAILiveRoute{catalog: m.models, cfg: cfg, providers: []string{a.ExecutionProvider()}, target: sdkaccess.CredentialTargetAuthID(ctx), model: model}
	return m.models.ClientSupportsModel(a.ID, model) && m.models.ClientModelAvailable(a.ID, model) && r.allows(a) && r.supportsModel(a, model)
}
