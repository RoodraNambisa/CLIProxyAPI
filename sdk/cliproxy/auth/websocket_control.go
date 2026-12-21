package auth

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// During a managed-key reload, configuration can be published before the
// corresponding credential. Do not combine rules from different revisions.
func websocketImageSettingsCurrent(cfg *config.Config, a *Auth) bool {
	if !managedAPIAuth(a) || a.Attributes["config_kind"] != "codex" {
		return true
	}
	ref, ok := cfg.APICredentialByID(a.Attributes["config_id"])
	key, codex := ref.Value.(*config.CodexKey)
	if !ok || !codex || key == nil || key.Disabled || !key.Websockets ||
		strings.TrimSpace(key.APIKey) != a.Attributes["api_key"] || key.Priority != authPriority(a) {
		return false
	}
	var mode config.DisableImageGenerationMode
	if key.DisableImageGeneration != nil {
		mode = *key.DisableImageGeneration
	}
	return string(mode) == a.Attributes[CodexImageGenerationAttributeKey]
}

func websocketSteerConflict() error {
	return &Error{HTTPStatus: http.StatusConflict, Code: "steering_policy_changed", Message: "websocket credential or policy changed during steering"}
}

// PrepareWebsocketSteer applies current policy to the original connection's
// credential only. Never select a replacement or retain the manager lock while
// inspecting the frame. Admission still runs separately after preparation.
func PrepareWebsocketSteer(ctx context.Context, bound *Auth, fallback *config.Config, prepare func(CodexImageToolPolicy) ([]byte, error)) ([]byte, error) {
	if bound == nil || bound.Disabled || bound.Status == StatusDisabled || bound.RuntimeInstanceRetired() || prepare == nil {
		return nil, core.ErrNoActiveResponse
	}
	routing := routingPolicyFromContext(ctx)
	if routing == nil {
		// Standalone executors have no live manager.
		return prepare(ResolveCodexImageToolPolicy(fallback, bound))
	}
	if routing.owner == nil {
		return nil, websocketSteerConflict()
	}
	m := routing.owner.live.Value()
	if m == nil {
		return nil, websocketSteerConflict()
	}
	m.mu.RLock()
	current := m.credentials.get(bound.ID)
	if current == nil || current.instanceID == "" || current.instanceID != bound.instanceID ||
		current.Disabled || current.Status == StatusDisabled || !isCodexProvider(current, "") ||
		m.credentials.selectionBlockedLocked(bound.ID) || !authWebsocketsEnabled(current) {
		m.mu.RUnlock()
		return nil, &Error{HTTPStatus: http.StatusForbidden, Code: "credential_not_allowed", Message: "websocket credential is no longer available"}
	}
	cfg := m.currentConfig()
	a := current.Clone()
	m.mu.RUnlock()
	if cfg == nil || !cfg.Codex.ResponseSteering {
		return nil, &Error{HTTPStatus: http.StatusForbidden, Code: "steering_disabled", Message: "response steering is disabled; reconnect"}
	}
	if !websocketImageSettingsCurrent(cfg, a) {
		return nil, websocketSteerConflict()
	}
	payload, err := prepare(ResolveCodexImageToolPolicy(cfg, a))
	if err != nil {
		return nil, err
	}
	m.mu.RLock()
	current = m.credentials.get(bound.ID)
	unchanged := current != nil && current.installationID == a.installationID && m.currentConfig() == cfg && !m.credentials.selectionBlockedLocked(bound.ID)
	m.mu.RUnlock()
	if !unchanged {
		return nil, websocketSteerConflict()
	}
	return payload, nil
}

// AuthorizeWebsocketControl rechecks a live binding without selecting another
// credential. Steering shares the stream's concurrency lease and consumes a
// request-window slot. Interrupts only stop work and never spend a slot.
func (m *Manager) AuthorizeWebsocketControl(ctx context.Context, binding core.WebsocketBinding, steer bool) error {
	a, ok := m.GetByID(binding.AuthID)
	if !ok || a == nil || a.Disabled || a.Status == StatusDisabled || a.RuntimeInstanceID() != binding.InstanceID || !m.ClientAPIKeyAllowsCredential(ctx, a) {
		return &Error{HTTPStatus: http.StatusForbidden, Code: "credential_not_allowed", Message: "websocket credential is no longer available"}
	}
	if !steer {
		return nil
	}
	// Handler and manager snapshots can change at different points in a reload.
	if cfg := m.currentConfig(); cfg == nil || !cfg.Codex.ResponseSteering {
		return &Error{HTTPStatus: http.StatusForbidden, Code: "steering_disabled", Message: "response steering is disabled; reconnect"}
	}
	if access.CredentialTargetAuthID(ctx) != "" && !access.CredentialTargetRespectsRequestLimit(ctx) {
		return nil
	}
	now := time.Now()
	if blocked, _, _ := isAuthBlockedForModel(a, binding.Model, now); blocked {
		return &Error{HTTPStatus: http.StatusTooManyRequests, Code: "auth_unavailable", Message: "websocket credential is temporarily unavailable"}
	}
	policy := m.routingAuthRequestLimitPolicyForAuth(a)
	if policy.limit > 0 {
		if ok, block := m.authRequestLimiter().tryAcquireAt(a.ID, policy, now); !ok {
			if block.stalePolicy {
				return &Error{HTTPStatus: http.StatusTooManyRequests, Code: "auth_unavailable", Message: "websocket admission policy changed"}
			}
			return newAuthRequestLimitedError(block)
		}
	} else if priority := authPriority(a); m.routingStrategyForPriority(priority, ctx) == schedulerStrategyFillFirst {
		if rpm := m.routingFillFirstPerAuthRPMForPriority(priority, ctx); rpm > 0 && !m.fillFirstLimiter().tryAcquireAt(a.ID, rpm, now) {
			return newAuthRPMLimitedError(fillFirstRPMRetryAfterAt(m.fillFirstLimiter(), now), priority)
		}
	}
	return nil
}
