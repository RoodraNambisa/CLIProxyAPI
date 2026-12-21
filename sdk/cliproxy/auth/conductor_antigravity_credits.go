package auth

import (
	"context"
	"errors"
	"net/http"
	"sort"
	"strings"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

type creditsCandidateEntry struct {
	auth     *Auth
	executor ProviderExecutor
	provider string
	known    bool
	eligible bool
}

func (m *Manager) findAllAntigravityCreditsCandidateAuths(routeModel string, opts cliproxyexecutor.Options) []creditsCandidateEntry {
	entries := m.collectAntigravityCreditsCandidateAuths(routeModel, opts)
	candidates := make([]creditsCandidateEntry, 0, len(entries))
	for _, entry := range entries {
		if entry.eligible {
			candidates = append(candidates, entry)
		}
	}
	return candidates
}

func (m *Manager) collectAntigravityCreditsCandidateAuths(routeModel string, opts cliproxyexecutor.Options) []creditsCandidateEntry {
	if m == nil {
		return nil
	}
	if !strings.Contains(strings.ToLower(strings.TrimSpace(routeModel)), "claude") {
		return nil
	}
	pinnedAuthID := pinnedAuthIDFromMetadata(opts.Metadata)
	now := time.Now()
	m.mu.RLock()
	defer m.mu.RUnlock()
	entries := make([]creditsCandidateEntry, 0)
	for _, auth := range m.credentials.all {
		if auth == nil || auth.Disabled || auth.Status == StatusDisabled || m.authSelectionBlockedLocked(auth.ID) {
			continue
		}
		if pinnedAuthID != "" && auth.ID != pinnedAuthID {
			continue
		}
		if !strings.EqualFold(strings.TrimSpace(auth.Provider), "antigravity") {
			continue
		}
		providerKey := strings.TrimSpace(strings.ToLower(auth.Provider))
		executor, ok := m.executors[providerKey]
		if !ok {
			continue
		}
		checkModel := m.selectionModelForAuth(auth, routeModel)
		eligible := true
		if blocked, _, _ := isAuthBlockedForModel(auth, checkModel, now); blocked && !antigravityCreditsQuotaCooldown(auth, checkModel, now) {
			eligible = false
		}
		known := false
		hint, okHint := GetAntigravityCreditsHint(auth.ID)
		if okHint && hint.MatchesAuth(auth) && (hint.IsFresh(now) || hint.BlocksRouting(now)) {
			known = true
			if !hint.Available {
				eligible = false
			}
		}
		entries = append(entries, creditsCandidateEntry{auth: auth.Clone(), executor: executor, provider: providerKey, known: known, eligible: eligible})
	}
	sort.Slice(entries, func(i, j int) bool {
		leftPriority := authPriority(entries[i].auth)
		rightPriority := authPriority(entries[j].auth)
		if leftPriority != rightPriority {
			return leftPriority > rightPriority
		}
		if entries[i].known != entries[j].known {
			return entries[i].known
		}
		return entries[i].auth.ID < entries[j].auth.ID
	})
	return entries
}

func antigravityCreditsQuotaCooldown(auth *Auth, model string, now time.Time) bool {
	if auth == nil {
		return false
	}
	hasQuotaBlocker := false
	if auth.Unavailable && auth.CooldownScope == cooldownScopeAuth && auth.NextRetryAfter.After(now) {
		if !auth.Quota.Exceeded {
			return false
		}
		hasQuotaBlocker = true
	}
	if model == "" {
		if auth.Unavailable && auth.NextRetryAfter.After(now) && auth.CooldownScope != cooldownScopeAuth {
			if !auth.Quota.Exceeded {
				return false
			}
			hasQuotaBlocker = true
		}
		return hasQuotaBlocker
	}
	modelKey := canonicalModelKey(model)
	for stateModel, state := range auth.ModelStates {
		if state == nil || canonicalModelKey(stateModel) != modelKey {
			continue
		}
		if state.Status == StatusDisabled {
			return false
		}
		if state.Unavailable && state.NextRetryAfter.After(now) {
			if !state.Quota.Exceeded {
				return false
			}
			hasQuotaBlocker = true
		}
	}
	return hasQuotaBlocker
}

func antigravityCreditsRoutingAuth(auth *Auth) *Auth {
	clone := auth.Clone()
	if clone == nil {
		return nil
	}
	if clone.Unavailable && clone.Quota.Exceeded {
		clone.Unavailable = false
		clone.NextRetryAfter = time.Time{}
		clone.CooldownScope = ""
		clone.Quota.Exceeded = false
		clone.Quota.NextRecoverAt = time.Time{}
	}
	return clone
}

func (m *Manager) pickAntigravityCreditsAtPriority(ctx context.Context, opts cliproxyexecutor.Options, priority int, entries []creditsCandidateEntry, pickAllowed func(*Auth) bool) (*creditsCandidateEntry, error) {
	if len(entries) == 0 {
		return nil, nil
	}
	auths := make([]*Auth, 0, len(entries))
	entryByID := make(map[string]*creditsCandidateEntry, len(entries))
	for index := range entries {
		routingAuth := antigravityCreditsRoutingAuth(entries[index].auth)
		if routingAuth == nil {
			continue
		}
		auths = append(auths, routingAuth)
		entryByID[routingAuth.ID] = &entries[index]
	}
	if len(auths) == 0 {
		return nil, nil
	}
	opts = setSelectionAttemptMetadata(opts, 0)
	strategy := m.routingStrategyForPriority(priority, ctx)
	requestLimiter := m.authRequestLimiter()
	requestBlocked := authRequestLimitBlock{}
	dynamicallyLimited := make(map[string]struct{})
	for {
		now := requestLimiter.nowTime()
		reservation := weightedRequestReservation{manager: m, options: opts, now: now, blocked: &requestBlocked, rejected: dynamicallyLimited}
		combinedAllowed := func(auth *Auth) bool {
			if auth == nil || (pickAllowed != nil && !pickAllowed(auth)) {
				return false
			}
			if strategy == schedulerStrategyWeightedRoundRobin && authWeight(auth) <= 0 {
				return false
			}
			if _, limited := dynamicallyLimited[auth.ID]; limited {
				return false
			}
			requestPolicy := m.routingAuthRequestLimitPolicyForAuth(auth)
			available, block := requestLimiter.availableAt(auth.ID, requestPolicy, now)
			if !available {
				requestBlocked = earlierAuthRequestLimitBlock(requestBlocked, block)
			}
			return available
		}
		var selected *Auth
		var errPick error
		if strategy == schedulerStrategyFillFirst {
			fillFirstRange := m.routingFillFirstRangeForPriority(priority, ctx)
			fillFirstRPM := m.routingFillFirstPerAuthRPMForPriority(priority, ctx)
			selected, errPick = selectFillFirstAuthsForContextWithPolicy(ctx, auths, "antigravity", "", now, 0, func(int) int {
				return fillFirstRange
			}, func(int) int {
				return fillFirstRPM
			}, m.fillFirstLimiter(), func(auth *Auth) bool {
				return m.routingAuthRequestLimitPolicyForAuth(auth).limit > 0
			}, nil, combinedAllowed)
		} else {
			filtered := make([]*Auth, 0, len(auths))
			for _, auth := range auths {
				if combinedAllowed(auth) {
					filtered = append(filtered, auth)
				}
			}
			if len(filtered) == 0 {
				return nil, preferAuthRequestLimitError(nil, requestBlocked)
			}
			selector := baseSelector(m.selectorForContext(ctx))
			if strategy != schedulerStrategyCustom {
				selector = m.legacyPrioritySelector(priority, strategy, m.routingFillFirstRangeForPriority(priority, ctx), ctx)
			}
			if selector == nil {
				selector = &RoundRobinSelector{}
			}
			if weighted, ok := selector.(*WeightedRoundRobinSelector); ok {
				selected, errPick = weighted.pickAccepted(ctx, "antigravity", "", opts, filtered, reservation.acquire)
			} else {
				selected, errPick = selector.Pick(ctx, "antigravity", "", opts, filtered)
			}
			if errPick == nil && selected != nil {
				selected = authFromListByID(filtered, selected.ID)
				if selected == nil {
					return nil, &Error{Code: "auth_not_found", Message: "selector returned unavailable auth"}
				}
			}
		}
		if reservation.stalePolicy {
			requestBlocked = authRequestLimitBlock{}
			clear(dynamicallyLimited)
			continue
		}
		if errPick != nil {
			return nil, preferAuthRequestLimitError(errPick, requestBlocked)
		}
		if selected == nil {
			return nil, preferAuthRequestLimitError(nil, requestBlocked)
		}
		if !reservation.acquire(selected) {
			if reservation.stalePolicy {
				requestBlocked = authRequestLimitBlock{}
				clear(dynamicallyLimited)
				continue
			}
			continue
		}
		return entryByID[selected.ID], nil
	}
}

func (m *Manager) pickAntigravityCreditsCandidate(ctx context.Context, routeModel string, opts cliproxyexecutor.Options, roundState *requestRoundState, maxRetryCredentials int) (*creditsCandidateEntry, error) {
	roundState = roundState.ensure()
	candidates := m.collectAntigravityCreditsCandidateAuths(routeModel, opts)
	pickAllowed := clientKeyPriorityFilter(ctx, m.roundPickAllowed(roundState, maxRetryCredentials, ctx))
	var lastPickErr error
	var earliestBlocker error
	for start := 0; start < len(candidates); {
		priority := authPriority(candidates[start].auth)
		end := start + 1
		for end < len(candidates) && authPriority(candidates[end].auth) == priority {
			end++
		}
		for _, known := range []bool{true, false} {
			entries := make([]creditsCandidateEntry, 0, end-start)
			allowedByID := make(map[string]struct{}, end-start)
			for index := start; index < end; index++ {
				candidate := candidates[index]
				if candidate.known != known {
					continue
				}
				entries = append(entries, candidate)
				if _, tried := roundState.tried[candidate.auth.ID]; !tried && candidate.eligible && pickAllowed(candidate.auth) {
					allowedByID[candidate.auth.ID] = struct{}{}
				}
			}
			if len(allowedByID) == 0 {
				continue
			}
			selected, errPick := m.pickAntigravityCreditsAtPriority(ctx, opts, priority, entries, func(auth *Auth) bool {
				_, allowed := allowedByID[auth.ID]
				return allowed
			})
			if errPick != nil {
				if _, isBlocker := availabilityBlockerResetIn(errPick); isBlocker {
					earliestBlocker = earlierAvailabilityBlocker(earliestBlocker, errPick)
				} else {
					lastPickErr = errPick
				}
				continue
			}
			if selected != nil {
				return selected, nil
			}
		}
		start = end
	}
	if lastPickErr != nil {
		return nil, lastPickErr
	}
	return nil, earliestBlocker
}

func shouldAttemptAntigravityCreditsFallback(m *Manager, lastErr error, providers []string) bool {
	if m == nil || lastErr == nil {
		return false
	}
	if isAuthRequestLimitedError(lastErr) {
		return false
	}
	hasAntigravity := len(providers) == 0
	for _, p := range providers {
		if strings.EqualFold(strings.TrimSpace(p), "antigravity") {
			hasAntigravity = true
			break
		}
	}
	if !hasAntigravity {
		return false
	}
	cfg, _ := m.runtimeConfig.Load().(*internalconfig.Config)
	if cfg == nil || !cfg.QuotaExceeded.AntigravityCredits {
		return false
	}
	switch statusCodeFromError(lastErr) {
	case http.StatusTooManyRequests, http.StatusServiceUnavailable:
		return true
	case 0:
		var authErr *Error
		if errors.As(lastErr, &authErr) && authErr != nil {
			return strings.EqualFold(authErr.Code, "auth_not_found")
		}
		return false
	default:
		return false
	}
}

func (m *Manager) tryAntigravityCreditsExecute(ctx context.Context, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (cliproxyexecutor.Response, bool, error) {
	if !requestBodyReplayable(ctx, opts) {
		return cliproxyexecutor.Response{}, false, nil
	}
	opts.AuthRequestSlot = newAuthRequestSlot(opts.ExecutionDiagnostics, opts.ExecutionMetrics)
	defer opts.AuthRequestSlot.AbandonReservation()
	routeModel := req.Model
	_, maxRetryCredentials, _ := m.retrySettings(ctx)
	roundState := newRequestRoundState()
	var lastPrepareErr error
	for {
		if ctx.Err() != nil || !requestBodyReplayable(ctx, opts) {
			return cliproxyexecutor.Response{}, false, ctx.Err()
		}
		candidate, errPick := m.pickAntigravityCreditsCandidate(ctx, routeModel, opts, roundState, maxRetryCredentials)
		if candidate == nil {
			if lastPrepareErr != nil {
				return cliproxyexecutor.Response{}, false, lastPrepareErr
			}
			return cliproxyexecutor.Response{}, false, errPick
		}
		c := *candidate
		commitImmediateAuthRequestReservation(c.executor, opts.AuthRequestSlot)
		roundState.tried[c.auth.ID] = struct{}{}
		roundState.markAttempted(c.auth)
		resolvedAuth, errProxy := m.ResolveProxyAuth(ctx, c.auth)
		if errProxy != nil {
			lastPrepareErr = withAuthErrorResponseSource(errProxy, c.auth, c.provider)
			continue
		}
		c.auth = resolvedAuth
		creditsCtx := WithAntigravityCredits(ctx)
		if rt := m.roundTripperFor(c.auth); rt != nil {
			creditsCtx = context.WithValue(creditsCtx, roundTripperContextKey{}, rt)
			creditsCtx = context.WithValue(creditsCtx, "cliproxy.roundtripper", rt)
		}
		creditsOpts := ensureRequestedModelMetadata(opts, routeModel)
		preparedAuth, _, errPrepare := m.prepareRequestAuthWithUnauthorizedRefresh(creditsCtx, c.executor, c.auth)
		if errPrepare != nil {
			if errCtx := creditsCtx.Err(); errCtx != nil {
				return cliproxyexecutor.Response{}, false, errCtx
			}
			if !isRuntimeAuthInstanceRetiredError(errPrepare) {
				errPrepare = m.reportProxyFailure(creditsCtx, c.auth, errPrepare)
				result := resultForAuth(c.auth, c.provider, routeModel, false)
				result.Error = executionResultError(c.auth, errPrepare)
				result.RetryAfter = retryAfterFromError(errPrepare)
				if !skipAuthResultForError(errPrepare) {
					m.markExecutionResult(creditsCtx, result)
				}
				lastPrepareErr = withAuthErrorResponseSource(errPrepare, c.auth, c.provider)
			} else {
				roundState.forgetRetiredAttempt(c.auth)
			}
			continue
		}
		carryRuntimeProxy(c.auth, preparedAuth)
		c.auth = preparedAuth
		publishSelectedAuthMetadata(creditsCtx, creditsOpts.Metadata, c.auth, c.provider)
		creditsOpts = withSelectedAuthInstanceMetadata(creditsOpts, c.auth)
		models := m.executionModelCandidates(c.auth, routeModel)
		if len(models) == 0 {
			continue
		}
		pooled := len(models) > 1
		for modelIndex, upstreamModel := range models {
			if !requestBodyReplayable(creditsCtx, creditsOpts) {
				return cliproxyexecutor.Response{}, false, nil
			}
			if modelIndex > 0 {
				if errLimit := m.acquireAdditionalAuthRequest(c.auth, c.executor, creditsOpts.AuthRequestSlot); errLimit != nil {
					return cliproxyexecutor.Response{}, false, errLimit
				}
			}
			resultModel := m.stateModelForExecution(c.auth, routeModel, upstreamModel, pooled)
			execReq := req
			execReq.Model = upstreamModel
			c.auth.bindExecutorOwner(c.executor)
			runtimeCtx, releaseExecution, active := c.auth.BeginRuntimeExecution(creditsCtx)
			if !active {
				break
			}
			lastPrepareErr = nil
			runtimeCtx = cliproxyexecutor.WithUpstreamAttemptSlot(runtimeCtx, creditsOpts.AuthRequestSlot)
			resp, errExec := executeProviderRequest(runtimeCtx, c.executor, c.auth, execReq, creditsOpts)
			retiredDuringExecution := releaseExecution()
			if !retiredDuringExecution {
				errExec = recordExecutionAttemptError(runtimeCtx, c.auth, c.provider, errExec)
			}
			if errExec == nil {
				if !retiredDuringExecution {
					m.markExecutionResult(creditsCtx, resultForAuth(c.auth, c.provider, resultModel, true))
				}
				m.rewriteClientResponseModel(creditsCtx, c.auth, creditsOpts, &resp, OAuthModelAliasResult{})
				return resp, true, nil
			}
			if retiredDuringExecution {
				break
			}
			errExec = m.reportProxyFailure(creditsCtx, c.auth, errExec)
			result := resultForAuth(c.auth, c.provider, resultModel, false)
			result.Error = executionResultError(c.auth, errExec)
			if se, ok := errors.AsType[cliproxyexecutor.StatusError](errExec); ok && se != nil {
				result.Error.HTTPStatus = se.StatusCode()
			}
			if ra := retryAfterFromError(errExec); ra != nil {
				result.RetryAfter = ra
			}
			m.markExecutionResult(creditsCtx, result)
			continue
		}
	}
}

func (m *Manager) tryAntigravityCreditsExecuteStream(ctx context.Context, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, bool, error) {
	if !requestBodyReplayable(ctx, opts) {
		return nil, false, nil
	}
	opts.AuthRequestSlot = newAuthRequestSlot(opts.ExecutionDiagnostics, opts.ExecutionMetrics)
	defer opts.AuthRequestSlot.AbandonReservation()
	routeModel := req.Model
	_, maxRetryCredentials, _ := m.retrySettings(ctx)
	roundState := newRequestRoundState()
	var lastPrepareErr error
	for {
		if ctx.Err() != nil || !requestBodyReplayable(ctx, opts) {
			return nil, false, ctx.Err()
		}
		candidate, errPick := m.pickAntigravityCreditsCandidate(ctx, routeModel, opts, roundState, maxRetryCredentials)
		if candidate == nil {
			if lastPrepareErr != nil {
				return nil, false, lastPrepareErr
			}
			return nil, false, errPick
		}
		c := *candidate
		commitImmediateAuthRequestReservation(c.executor, opts.AuthRequestSlot)
		roundState.tried[c.auth.ID] = struct{}{}
		roundState.markAttempted(c.auth)
		resolvedAuth, errProxy := m.ResolveProxyAuth(ctx, c.auth)
		if errProxy != nil {
			lastPrepareErr = withAuthErrorResponseSource(errProxy, c.auth, c.provider)
			continue
		}
		c.auth = resolvedAuth
		creditsCtx := WithAntigravityCredits(ctx)
		if rt := m.roundTripperFor(c.auth); rt != nil {
			creditsCtx = context.WithValue(creditsCtx, roundTripperContextKey{}, rt)
			creditsCtx = context.WithValue(creditsCtx, "cliproxy.roundtripper", rt)
		}
		creditsOpts := ensureRequestedModelMetadata(opts, routeModel)
		preparedAuth, _, errPrepare := m.prepareRequestAuthWithUnauthorizedRefresh(creditsCtx, c.executor, c.auth)
		if errPrepare != nil {
			if errCtx := creditsCtx.Err(); errCtx != nil {
				return nil, false, errCtx
			}
			if !isRuntimeAuthInstanceRetiredError(errPrepare) {
				errPrepare = m.reportProxyFailure(creditsCtx, c.auth, errPrepare)
				result := resultForAuth(c.auth, c.provider, routeModel, false)
				result.Error = executionResultError(c.auth, errPrepare)
				result.RetryAfter = retryAfterFromError(errPrepare)
				if !skipAuthResultForError(errPrepare) {
					m.markExecutionResult(creditsCtx, result)
				}
				lastPrepareErr = withAuthErrorResponseSource(errPrepare, c.auth, c.provider)
			} else {
				roundState.forgetRetiredAttempt(c.auth)
			}
			continue
		}
		carryRuntimeProxy(c.auth, preparedAuth)
		c.auth = preparedAuth
		publishSelectedAuthMetadata(creditsCtx, creditsOpts.Metadata, c.auth, c.provider)
		creditsOpts = withSelectedAuthInstanceMetadata(creditsOpts, c.auth)
		models := m.executionModelCandidates(c.auth, routeModel)
		if len(models) == 0 {
			continue
		}
		aliasResult := m.resolveExecutionAliasResult(c.auth, effectiveExecutionRouteModel(routeModel, creditsOpts))
		c.auth.bindExecutorOwner(c.executor)
		runtimeCtx, releaseExecution, active := c.auth.BeginRuntimeExecution(creditsCtx)
		if !active {
			continue
		}
		lastPrepareErr = nil
		result, errStream := m.executeStreamWithModelPool(runtimeCtx, creditsCtx, c.executor, c.auth, []string{c.provider}, c.provider, req, creditsOpts, routeModel, models, len(models) > 1, aliasResult, releaseExecution)
		if errStream != nil {
			releaseExecution()
			continue
		}
		return result, true, nil
	}
}
