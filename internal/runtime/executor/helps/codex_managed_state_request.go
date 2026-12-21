package helps

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/codexstate"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
)

// One application owns the mutable headers and its diagnostic provenance.
// Credential selections stay in the existing request-scoped retry cache.
type managedStateRequest struct {
	state               codexstate.Runtime
	headers             http.Header
	mode, source        string
	targetRespectsState bool
}

func (r *managedStateRequest) setState(value string) {
	for name := range r.headers {
		if strings.EqualFold(name, "X-Codex-Turn-State") {
			delete(r.headers, name)
		}
	}
	if value != "" {
		r.headers.Set("X-Codex-Turn-State", value)
	}
}

func (r *managedStateRequest) applyAcquired(ctx context.Context, cfg *config.Config, a *auth.Auth, model string) error {
	r.source = "unavailable"
	if cfg == nil || !StateCredentialAvailable(a) {
		return errors.New("no valid manually acquired State is available for this credential and upstream model")
	}
	c := StateCredential(a, model)
	policy, _ := codexstate.DiagnosticPolicy(cfg.Codex.ManagedStateConfig(), c)
	choice := core.RefreshCodexStateForRequest(ctx, "diagnostic:"+codexStateRequestKey(c), func(previous core.CodexStateChoice) bool {
		return r.state.Diagnostic.StateSelectionValid(c, previous.Value, previous.Version, previous.ExpiresAt, time.Now(), policy)
	}, func() core.CodexStateChoice {
		value, missing, version, eligible := r.state.Diagnostic.PickVersionForPolicy(c, "", time.Now(), policy)
		return core.CodexStateChoice{Value: value, Policy: missing, Version: version, Eligible: eligible, ExpiresAt: r.state.Diagnostic.StateExpiry(c, version), Observation: stateObservationPolicy(policy)}
	})
	if !choice.Eligible || choice.Value == "" {
		return errors.New("no valid manually acquired State is available for this credential and upstream model")
	}
	r.setState(choice.Value)
	r.source = "acquired"
	return nil
}

func (r *managedStateRequest) missingManaged() error {
	if r.mode != "managed" {
		return nil
	}
	r.source = "unavailable"
	return errors.New("no valid managed State is available for this credential and upstream model")
}

func (r *managedStateRequest) inScope(cfg *config.Config, a *auth.Auth, c codexstate.Credential) bool {
	for _, allowed := range ManagedStateModels(cfg, a) {
		if allowed.Model == c.Model {
			return true
		}
	}
	if (r.mode != "managed" && !r.targetRespectsState) || !ManagedStateCredentialEligible(cfg, a) || !ManagedStatePairAllowed(cfg, c) {
		return false
	}
	// Fixed tests may request unregistered models. Opt-in State rules still
	// apply to the matching credential/model without registering it for routing.
	return r.mode == "managed" && r.state.Managed.HasManual(c) || r.targetRespectsState && StateTextModel(c.Model)
}

func managedStatePolicy(cfg *config.Config, c codexstate.Credential) config.CodexStateOverrideConfig {
	settings := cfg.Codex.ManagedStateConfig()
	if cfg.Codex.StateOverride.Rules == nil {
		// Legacy scope was already checked against the exact registered alias.
		// Do not recheck its spelling after resolving the upstream model.
		return settings.ApplyResponseAcceptance(c.Scope(), cfg.Codex.StateOverride.ForCredential(c.Plan, c.Model))
	}
	resolved, _, _ := settings.PolicyFor(c.Scope())
	return resolved
}

func (r *managedStateRequest) applyCookie(ctx context.Context, cfg *config.Config, c codexstate.Credential, targetURL string, resolved config.CodexStateOverrideConfig) error {
	headers := r.headers
	if cfg.Codex.AutoCookie {
		return errors.New("Cookie-only management conflicts with codex.auto-cookie")
	}
	r.setState("")
	if d, ok := ctx.Value(cookieDiagnosticKey{}).(cookieDiagnostic); ok && d.mode == "none" {
		r.source = "none"
		return nil
	}
	codexstate.StripManagedCookies(headers)
	choice := core.RefreshCodexStateForRequest(ctx, codexStateRequestKey(c), func(previous core.CodexStateChoice) bool {
		return previous.Cookie != nil && previous.Cookie.URL == targetURL && r.state.Managed.CookieSelectionValid(c, *previous.Cookie, time.Now(), resolved)
	}, func() core.CodexStateChoice {
		selection, missing, eligible := r.state.Managed.PickCookie(c, targetURL, time.Now(), resolved)
		return core.CodexStateChoice{Policy: missing, Eligible: eligible, Version: selection.Version, Cookie: &selection, Observation: stateObservationPolicy(resolved)}
	})
	if choice.Cookie != nil && choice.Cookie.Header != "" {
		existing := headers.Get("Cookie")
		if existing != "" {
			existing += "; "
		}
		headers.Set("Cookie", existing+choice.Cookie.Header)
		r.source = "cookie"
		observeCookieSelection(ctx, "managed", *choice.Cookie)
		return nil
	}
	r.source = "unavailable"
	if r.mode == "managed" {
		return errors.New("no valid managed Cookie is available for this credential")
	}
	if r.mode == "auto" {
		return nil
	}
	if choice.Policy == "error" || choice.Policy == "hide" {
		body, _ := json.Marshal(map[string]any{"error": map[string]string{"type": resolved.ErrorType, "code": resolved.ErrorCode, "message": resolved.ErrorMessage}})
		if choice.Policy == "hide" && r.targetRespectsState {
			body = []byte(`{"error":{"type":"service_unavailable_error","code":"auth_unavailable","message":"Selected credential has no valid Cookie"}}`)
			return stateUnavailableError{body: string(body), status: 503}
		}
		return stateUnavailableError{body: string(body)}
	}
	return nil
}

func (r *managedStateRequest) applyState(ctx context.Context, a *auth.Auth, c codexstate.Credential, resolved config.CodexStateOverrideConfig) error {
	headers := r.headers
	key := codexStateRequestKey(c)
	// A retry may reuse its mutable header map. Remove a retired managed value
	// before the missing-only mode considers it an explicit client value.
	if previous, ok := core.CodexStateChoiceForRequest(ctx, key); ok && previous.Version != 0 && previous.Value != "" && headers.Get("X-Codex-Turn-State") == previous.Value && !r.state.Managed.StateSelectionValid(c, previous.Value, previous.Version, previous.ExpiresAt, time.Now(), resolved) {
		r.setState("")
	}
	choice := core.RefreshCodexStateForRequest(ctx, key, func(previous core.CodexStateChoice) bool {
		return r.state.Managed.StateSelectionValid(c, previous.Value, previous.Version, previous.ExpiresAt, time.Now(), resolved)
	}, func() core.CodexStateChoice {
		clientState := headers.Get("X-Codex-Turn-State")
		if r.mode == "managed" {
			clientState = ""
		}
		value, policy, version, eligible := r.state.Managed.PickVersionForPolicy(c, clientState, time.Now(), resolved)
		return core.CodexStateChoice{Value: value, Policy: policy, Version: version, Eligible: eligible, ExpiresAt: r.state.Managed.StateExpiry(c, version), Observation: stateObservationPolicy(resolved)}
	})
	state, policy, eligible := choice.Value, choice.Policy, choice.Eligible
	if !eligible && r.targetRespectsState {
		// Pausing acquisition must not bypass an explicitly requested admission check.
		policy, eligible = resolved.MissingPolicy, true
	}
	if !eligible {
		return r.missingManaged()
	}
	if state != "" {
		r.setState(state)
		r.source = "managed"
		return nil
	}
	if r.mode == "managed" {
		return r.missingManaged()
	}
	if policy == "" {
		return nil
	}
	if r.mode == "auto" {
		return nil
	}
	log.WithFields(log.Fields{"auth_id": a.ID, "model": c.Model, "reason": "codex_state_unavailable", "action": policy}).Warn("Codex request has no valid managed state")
	if policy != "error" && policy != "hide" {
		return nil
	}
	r.source = "unavailable"
	if policy == "hide" && r.targetRespectsState {
		body, _ := json.Marshal(map[string]any{"error": map[string]string{"type": "service_unavailable_error", "code": "auth_unavailable", "message": "Selected credential has no valid State for model " + c.Model}})
		return stateUnavailableError{body: string(body), status: http.StatusServiceUnavailable}
	}
	body, _ := json.Marshal(map[string]any{"error": map[string]string{"type": resolved.ErrorType, "code": resolved.ErrorCode, "message": resolved.ErrorMessage}})
	return stateUnavailableError{body: string(body)}
}
