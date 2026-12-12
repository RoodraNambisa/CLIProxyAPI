package auth

import (
	"context"
	"net/http"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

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
