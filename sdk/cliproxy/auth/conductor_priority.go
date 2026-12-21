package auth

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func selectionArgForSelector(selector Selector, routeModel string) string {
	if isBuiltInSelector(selector) {
		return ""
	}
	return routeModel
}

func (m *Manager) routingFillFirstRangeForPriority(priority int, contexts ...context.Context) int {
	return m.priorityPolicy(contexts...).rangeForPriority(priority)
}
func (m *Manager) routingFillFirstPerAuthRPMForPriority(priority int, contexts ...context.Context) int {
	return m.priorityPolicy(contexts...).rpmForPriority(priority)
}

func (m *Manager) fillFirstLimiter() *fillFirstMinuteLimiter {
	if m == nil || m.scheduler == nil {
		return nil
	}
	return m.scheduler.fillFirstLimiter
}

func (m *Manager) routingAuthRequestLimitPolicyForPriority(priority int) authRequestLimitPolicy {
	if m == nil {
		return normalizeAuthRequestLimitPolicy(authRequestLimitPolicy{})
	}
	if m.scheduler != nil {
		return m.scheduler.requestLimitPolicyForPriority(priority)
	}
	cfg, _ := m.runtimeConfig.Load().(*internalconfig.Config)
	if cfg == nil {
		return normalizeAuthRequestLimitPolicy(authRequestLimitPolicy{})
	}
	return authRequestLimitPolicyForRouting(cfg.Routing, priority)
}

func (m *Manager) routingAuthRequestLimitPolicyForAuth(auth *Auth) authRequestLimitPolicy {
	if m == nil {
		return normalizeAuthRequestLimitPolicy(authRequestLimitPolicy{})
	}
	if m.scheduler != nil {
		return m.scheduler.requestLimitPolicyForAuth(auth)
	}
	cfg, _ := m.runtimeConfig.Load().(*internalconfig.Config)
	if cfg == nil {
		return normalizeAuthRequestLimitPolicy(authRequestLimitPolicy{})
	}
	return authRequestLimitPolicyForRoutingAuth(cfg.Routing, auth)
}

func (m *Manager) authRequestLimiter() *authRequestWindowLimiter {
	if m == nil || m.scheduler == nil {
		return nil
	}
	return m.scheduler.requestLimiter
}

func preferAuthRequestLimitError(err error, block authRequestLimitBlock) error {
	if !block.limited() {
		return err
	}
	if resetIn, isAvailabilityBlocker := availabilityBlockerResetIn(err); isAvailabilityBlocker {
		if resetIn <= block.resetIn {
			return err
		}
		return newAuthRequestLimitedError(block)
	}
	var authErr *Error
	if err == nil || (errors.As(err, &authErr) && authErr != nil && (authErr.Code == "auth_not_found" || authErr.Code == "auth_unavailable" || authErr.Code == "session_bound_auth_unavailable")) {
		return newAuthRequestLimitedError(block)
	}
	return err
}

func availabilityBlockerResetIn(err error) (time.Duration, bool) {
	var requestLimitErr *authRequestLimitedError
	if errors.As(err, &requestLimitErr) && requestLimitErr != nil {
		return requestLimitErr.resetIn, true
	}
	var cooldownErr *modelCooldownError
	if errors.As(err, &cooldownErr) && cooldownErr != nil {
		return cooldownErr.resetIn, true
	}
	var rpmLimitErr *authRPMLimitedError
	if errors.As(err, &rpmLimitErr) && rpmLimitErr != nil {
		return rpmLimitErr.resetIn, true
	}
	if statusCodeFromError(err) == http.StatusTooManyRequests {
		if retryAfter := retryAfterFromError(err); retryAfter != nil && *retryAfter > 0 {
			return *retryAfter, true
		}
	}
	return 0, false
}

func earlierAvailabilityBlocker(current, candidate error) error {
	candidateReset, candidateOK := availabilityBlockerResetIn(candidate)
	if !candidateOK {
		return current
	}
	currentReset, currentOK := availabilityBlockerResetIn(current)
	if !currentOK || candidateReset < currentReset {
		return candidate
	}
	return current
}

func (m *Manager) preferEarlierRoundAvailabilityError(selectionErr error, roundState *requestRoundState) error {
	if roundState == nil || roundState.lastErr == nil {
		return selectionErr
	}
	if roundState.lastErrAuthID != "" {
		auth, ok := m.GetByID(roundState.lastErrAuthID)
		if !ok || auth == nil {
			return selectionErr
		}
		limiter := m.authRequestLimiter()
		if limiter != nil {
			now := limiter.nowTime()
			policy := m.routingAuthRequestLimitPolicyForAuth(auth)
			if available, _ := limiter.availableAt(auth.ID, policy, now); !available {
				return selectionErr
			}
		}
	}
	if isAuthRequestLimitedError(selectionErr) {
		if _, isAvailabilityBlocker := availabilityBlockerResetIn(roundState.lastErr); !isAvailabilityBlocker {
			return roundState.lastErr
		}
	}
	return earlierAvailabilityBlocker(selectionErr, roundState.lastErr)
}

func (m *Manager) routingStrategyForPriority(priority int, contexts ...context.Context) schedulerStrategy {
	return m.priorityPolicy(contexts...).strategyForPriority(priority)
}

func authFromListByID(auths []*Auth, authID string) *Auth {
	if authID == "" {
		return nil
	}
	for _, auth := range auths {
		if auth != nil && auth.ID == authID {
			return auth
		}
	}
	return nil
}

func setSelectionAttemptMetadata(opts cliproxyexecutor.Options, selectionAttempt int) cliproxyexecutor.Options {
	if selectionAttempt < 0 {
		selectionAttempt = 0
	}
	if len(opts.Metadata) == 0 {
		opts.Metadata = map[string]any{cliproxyexecutor.SelectionAttemptMetadataKey: selectionAttempt}
		return opts
	}
	meta := make(map[string]any, len(opts.Metadata)+1)
	for key, value := range opts.Metadata {
		meta[key] = value
	}
	meta[cliproxyexecutor.SelectionAttemptMetadataKey] = selectionAttempt
	opts.Metadata = meta
	return opts
}

// AuthSupportsRouteModel checks declared model capability, including local
// prefixes and OAuth aliases. It does not select, reserve or authorize a request.
func (m *Manager) AuthSupportsRouteModel(auth *Auth, routeModel string) bool {
	return m != nil && auth != nil && strings.TrimSpace(routeModel) != "" &&
		m.authSupportsRouteModel(auth, routeModel)
}

func (m *Manager) authSupportsRouteModel(auth *Auth, routeModel string) bool {
	if m == nil || m.models == nil || auth == nil {
		return false
	}
	return supportsModelKeys(m.models, auth.ID, canonicalModelKey(routeModel), m.modelResolver().selectionModelKeyForAuth(auth, routeModel))
}

// routeKey is the requested public model and selected is its resolved alias.
func supportsModelKeys(models modelMembership, id, routeKey, selected string) bool {
	return routeKey == "" || models.ClientSupportsModel(id, routeKey) ||
		selected != "" && selected != routeKey && models.ClientSupportsModel(id, selected)
}
