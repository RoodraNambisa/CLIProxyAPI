package auth

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/admission"
	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func (policy *routingRequestPolicy) maxRetryCredentialsForPriority(priority int, globalMaxRetryCredentials int) int {
	if policy != nil {
		if value, exists := policy.priorityMaxRetries[priority]; exists {
			return value
		}
	}
	return globalMaxRetryCredentials
}

func (m *Manager) roundPickAllowed(roundState *requestRoundState, globalMaxRetryCredentials int, contexts ...context.Context) func(*Auth) bool {
	return m.selectionPolicy(contexts...).roundPickAllowed(roundState, globalMaxRetryCredentials)
}

func (p *routingRequestPolicy) roundPickAllowed(roundState *requestRoundState, globalMaxRetryCredentials int) func(*Auth) bool {
	return func(auth *Auth) bool {
		if auth == nil || auth.RuntimeInstanceRetired() {
			return false
		}
		if roundState.providerBlocked(auth.Provider) {
			return false
		}
		priority := authPriority(auth)
		maxRetryCredentials := p.maxRetryCredentialsForPriority(priority, globalMaxRetryCredentials)
		if maxRetryCredentials <= 0 {
			return true
		}
		if _, attempted := roundState.attempted[auth.ID]; attempted {
			return true
		}
		return roundState.attemptedCountAtPriority(priority) < maxRetryCredentials
	}
}

// WithRequestRetryBudget returns a context carrying bootstrap retry budget for stream recovery.
func (m *Manager) WithRequestRetryBudget(ctx context.Context, bootstrapRetries int) context.Context {
	return m.withRequestRetryBudget(ctx, nil, bootstrapRetries)
}

// WithRequestRetryBudgetForProviders returns a context carrying bootstrap retry budget for stream recovery.
func (m *Manager) WithRequestRetryBudgetForProviders(ctx context.Context, providers []string, bootstrapRetries int) context.Context {
	return m.withRequestRetryBudget(ctx, providers, bootstrapRetries)
}

// ConsumeRequestRetryBudget spends one bootstrap retry from the context budget.
func ConsumeRequestRetryBudget(ctx context.Context) bool {
	if ctx != nil && ctx.Err() != nil {
		return false
	}
	if ctrl := cliproxyexecutor.RequestBodyReleaseControllerFromContext(ctx); ctrl != nil && !ctrl.Replayable() {
		return false
	}
	budget := requestRetryBudgetFromContext(ctx)
	if budget == nil {
		return true
	}
	return budget.consume()
}

func requestBodyReplayable(ctx context.Context, opts cliproxyexecutor.Options) bool {
	if ctrl := cliproxyexecutor.RequestBodyReleaseControllerFromOptions(opts); ctrl != nil {
		return ctrl.Replayable()
	}
	if ctrl := cliproxyexecutor.RequestBodyReleaseControllerFromContext(ctx); ctrl != nil {
		return ctrl.Replayable()
	}
	return true
}

func registerRequestBodyReleaseCallback(ctx context.Context, opts cliproxyexecutor.Options, callback func([]byte)) func() {
	return cliproxyexecutor.RegisterRequestBodyReleaseCallback(ctx, opts, callback)
}

func (m *Manager) withRequestRetryBudget(ctx context.Context, providers []string, bootstrapRetries int) context.Context {
	_ = providers
	if ctx == nil {
		ctx = context.Background()
	}
	if bootstrapRetries < 0 {
		bootstrapRetries = 0
	}
	// Nested setup shares the original budget, including an exhausted one.
	if existing := requestRetryBudgetFromContext(ctx); existing != nil {
		return ctx
	}
	return context.WithValue(ctx, requestRetryBudgetContextKey{}, newRequestRetryBudget(bootstrapRetries))
}

func (m *Manager) maxRequestRetryForProviders(providers []string, capturedDefault ...int) int {
	defaultRetry, _, _ := m.retrySettings()
	if len(capturedDefault) > 0 {
		defaultRetry = capturedDefault[0]
	}
	if defaultRetry < 0 {
		defaultRetry = 0
	}
	if m == nil || len(providers) == 0 {
		return defaultRetry
	}
	providerSet := make(map[string]struct{}, len(providers))
	for _, provider := range providers {
		key := strings.TrimSpace(strings.ToLower(provider))
		if key == "" {
			continue
		}
		providerSet[key] = struct{}{}
	}
	if len(providerSet) == 0 {
		return defaultRetry
	}

	maxRetry := 0
	m.mu.RLock()
	for provider := range providerSet {
		aggregate := m.credentials.retryAggregate(provider)
		effectiveRetry := defaultRetry
		if aggregate != nil && aggregate.authCount > 0 {
			effectiveRetry = aggregate.maxOverride
			if aggregate.defaultCount > 0 && defaultRetry > effectiveRetry {
				effectiveRetry = defaultRetry
			}
		}
		if effectiveRetry > maxRetry {
			maxRetry = effectiveRetry
		}
	}
	m.mu.RUnlock()
	return maxRetry
}

func requestRetryBudgetFromContext(ctx context.Context) *requestRetryBudget {
	if ctx == nil {
		return nil
	}
	raw := ctx.Value(requestRetryBudgetContextKey{})
	budget, _ := raw.(*requestRetryBudget)
	return budget
}

func newRequestRetryBudget(total int) *requestRetryBudget {
	if total < 0 {
		total = 0
	}
	budget := &requestRetryBudget{}
	budget.remaining.Store(int64(total))
	return budget
}

func (b *requestRetryBudget) consume() bool {
	if b == nil {
		return true
	}
	for {
		remaining := b.remaining.Load()
		if remaining <= 0 {
			return false
		}
		if b.remaining.CompareAndSwap(remaining, remaining-1) {
			return true
		}
	}
}

func shouldRetryRequestRound(err error, rules []internalconfig.NonRetryableErrorRule) bool {
	if err == nil {
		return false
	}
	if retryOtherAuthForError(err) {
		return false
	}
	if isAuthRequestLimitedError(err) {
		return false
	}
	var busy *admission.Busy
	if errors.As(err, &busy) {
		return false
	}
	status := statusCodeFromError(err)
	if status == http.StatusOK {
		return false
	}
	if isRequestInvalidErrorWithRules(err, rules) {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	return true
}

func (m *Manager) isRequestInvalidError(err error, contexts ...context.Context) bool {
	return isRequestInvalidErrorWithRules(err, m.requestNonRetryableErrorRules(contexts...))
}

func finalAuthSelectionError(err error) error {
	if err == nil {
		return nil
	}
	var cooldownErr *modelCooldownError
	if errors.As(err, &cooldownErr) {
		converted := WithStoredAuthFailure(&Error{Code: "auth_unavailable", Message: "no auth available", modelCooldown: true}, StoredAuthFailureOf(err))
		converted = WithResponseHeaders(converted, cooldownErr.Headers())
		if source, ok := cliproxyexecutor.ErrorResponseSourceOf(err); ok {
			converted = cliproxyexecutor.WithErrorResponseSource(converted, source)
		}
		return converted
	}
	return err
}

func isModelCooldownError(err error) bool {
	var cooldownErr *modelCooldownError
	return errors.As(err, &cooldownErr)
}

func isAuthRequestLimitedError(err error) bool {
	var limitErr *authRequestLimitedError
	return errors.As(err, &limitErr)
}

func cooldownWaitFromError(err error, maxWait time.Duration) (time.Duration, bool) {
	if maxWait <= 0 {
		return 0, false
	}
	var wait time.Duration
	var imageRateLimitErr *chatGPTWebImageRateLimitError
	if errors.As(err, &imageRateLimitErr) && imageRateLimitErr != nil {
		if !imageRateLimitErr.retryKnown || imageRateLimitErr.cooldown == nil {
			return 0, false
		}
		wait = imageRateLimitErr.cooldown.resetIn
	} else {
		var cooldownErr *modelCooldownError
		if !errors.As(err, &cooldownErr) || cooldownErr == nil {
			return 0, false
		}
		wait = cooldownErr.resetIn
	}
	if wait <= 0 || wait > maxWait {
		return 0, false
	}
	return wait, true
}

func retryAfterWaitFromError(err error, maxWait time.Duration) (time.Duration, bool) {
	if maxWait <= 0 || statusCodeFromError(err) != http.StatusTooManyRequests {
		return 0, false
	}
	retryAfter := retryAfterFromError(err)
	if retryAfter == nil || *retryAfter <= 0 || *retryAfter > maxWait {
		return 0, false
	}
	return *retryAfter, true
}

func waitForCooldown(ctx context.Context, wait time.Duration) error {
	if wait <= 0 {
		return nil
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
