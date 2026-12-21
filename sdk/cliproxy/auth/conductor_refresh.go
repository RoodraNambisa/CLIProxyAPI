package auth

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"sync"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	log "github.com/sirupsen/logrus"
)

// StartAutoRefresh launches a background loop that evaluates auth freshness
// every few seconds and triggers refresh operations when required.
// Only one loop is kept alive; starting a new one cancels the previous run.
func (m *Manager) StartAutoRefresh(parent context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = refreshCheckInterval
	}

	m.mu.Lock()
	cancelPrev := m.refreshCancel
	loopPrev := m.refreshLoop
	m.refreshCancel = nil
	m.refreshLoop = nil
	m.mu.Unlock()
	if cancelPrev != nil {
		cancelPrev()
	}
	if loopPrev != nil && !loopPrev.wait(refreshShutdownTimeout) {
		log.Warn("auth refresh loop did not stop before replacement")
	}

	ctx, cancelCtx := context.WithCancel(parent)
	workers := refreshMaxConcurrency
	if cfg, ok := m.runtimeConfig.Load().(*internalconfig.Config); ok && cfg != nil && cfg.AuthAutoRefreshWorkers > 0 {
		workers = cfg.AuthAutoRefreshWorkers
	}
	loop := newAuthAutoRefreshLoop(m, interval, workers)

	m.mu.Lock()
	m.refreshCancel = cancelCtx
	m.refreshLoop = loop
	m.mu.Unlock()

	loop.rebuild(time.Now())
	go loop.run(ctx)
}

// StopAutoRefresh cancels the background refresh loop, if running.
// It also stops the selector if it implements StoppableSelector.
func (m *Manager) StopAutoRefresh() {
	m.mu.Lock()
	cancel := m.refreshCancel
	loop := m.refreshLoop
	m.refreshCancel = nil
	m.refreshLoop = nil
	m.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if loop != nil && !loop.wait(refreshShutdownTimeout) {
		log.Warn("auth refresh loop did not stop before shutdown")
	}
	// Stop selector if it implements StoppableSelector (e.g., SessionAffinitySelector)
	if stoppable, ok := m.selectorForContext().(StoppableSelector); ok {
		stoppable.Stop()
	}
}

func (m *Manager) queueRefreshReschedule(authID string) {
	if m == nil || authID == "" {
		return
	}
	m.mu.RLock()
	loop := m.refreshLoop
	m.mu.RUnlock()
	if loop == nil {
		return
	}
	loop.queueReschedule(authID)
}

// A running queue may have omitted credentials that the new executor can
// refresh. Only revisit records whose local grant requirement changed.
func (m *Manager) rescheduleCodexRefreshes(previous, next ProviderExecutor) {
	_, oldLocal := previous.(codexLocalRefresh)
	_, newLocal := next.(codexLocalRefresh)
	if previous != nil && next != nil && oldLocal == newLocal {
		return
	}
	m.mu.RLock()
	loop := m.refreshLoop
	var changed []string
	if loop != nil {
		for id, item := range m.credentials.all {
			if item != nil && item.Provider == "codex" && item.codexGrantMissing(previous) != item.codexGrantMissing(next) {
				changed = append(changed, id)
			}
		}
	}
	m.mu.RUnlock()
	for _, id := range changed {
		loop.queueReschedule(id)
	}
}

func (m *Manager) shouldRefresh(a *Auth, now time.Time) bool {
	var executor ProviderExecutor
	if a != nil && strings.EqualFold(a.Provider, "codex") {
		executor, _ = m.Executor(a.Provider)
	}
	return shouldRefreshForExecutor(a, now, executor)
}

func shouldRefreshForExecutor(a *Auth, now time.Time, executor ProviderExecutor) bool {
	if a == nil || a.Disabled || a.codexGrantMissing(executor) || !a.LifecycleRefreshable() {
		return false
	}
	if !a.NextRefreshAfter.IsZero() && now.Before(a.NextRefreshAfter) {
		return false
	}
	if evaluator, ok := a.Runtime.(RefreshEvaluator); ok && evaluator != nil {
		return evaluator.ShouldRefresh(now, a)
	}

	lastRefresh := a.LastRefreshedAt
	if lastRefresh.IsZero() {
		if ts, ok := authLastRefreshTimestamp(a); ok {
			lastRefresh = ts
		}
	}

	expiry, hasExpiry := a.ExpirationTime()

	if interval := authPreferredInterval(a); interval > 0 {
		if hasExpiry && !expiry.IsZero() {
			if !expiry.After(now) {
				return true
			}
			if expiry.Sub(now) <= interval {
				return true
			}
		}
		if lastRefresh.IsZero() {
			return true
		}
		return now.Sub(lastRefresh) >= interval
	}

	provider := strings.ToLower(a.Provider)
	lead := ProviderRefreshLead(provider, a.Runtime)
	if lead == nil {
		return false
	}
	if *lead <= 0 {
		if hasExpiry && !expiry.IsZero() {
			return now.After(expiry)
		}
		return false
	}
	if hasExpiry && !expiry.IsZero() {
		return time.Until(expiry) <= *lead
	}
	if !lastRefresh.IsZero() {
		return now.Sub(lastRefresh) >= *lead
	}
	return true
}

func authPreferredInterval(a *Auth) time.Duration {
	if a == nil {
		return 0
	}
	if d := durationFromMetadata(a.Metadata, "refresh_interval_seconds", "refreshIntervalSeconds", "refresh_interval", "refreshInterval"); d > 0 {
		return d
	}
	if d := durationFromAttributes(a.Attributes, "refresh_interval_seconds", "refreshIntervalSeconds", "refresh_interval", "refreshInterval"); d > 0 {
		return d
	}
	return 0
}

func durationFromMetadata(meta map[string]any, keys ...string) time.Duration {
	if len(meta) == 0 {
		return 0
	}
	for _, key := range keys {
		if val, ok := meta[key]; ok {
			if dur := parseDurationValue(val); dur > 0 {
				return dur
			}
		}
	}
	return 0
}

func durationFromAttributes(attrs map[string]string, keys ...string) time.Duration {
	if len(attrs) == 0 {
		return 0
	}
	for _, key := range keys {
		if val, ok := attrs[key]; ok {
			if dur := parseDurationString(val); dur > 0 {
				return dur
			}
		}
	}
	return 0
}

func parseDurationValue(val any) time.Duration {
	switch v := val.(type) {
	case time.Duration:
		if v <= 0 {
			return 0
		}
		return v
	case int:
		if v <= 0 {
			return 0
		}
		return time.Duration(v) * time.Second
	case int32:
		if v <= 0 {
			return 0
		}
		return time.Duration(v) * time.Second
	case int64:
		if v <= 0 {
			return 0
		}
		return time.Duration(v) * time.Second
	case uint:
		if v == 0 {
			return 0
		}
		return time.Duration(v) * time.Second
	case uint32:
		if v == 0 {
			return 0
		}
		return time.Duration(v) * time.Second
	case uint64:
		if v == 0 {
			return 0
		}
		return time.Duration(v) * time.Second
	case float32:
		if v <= 0 {
			return 0
		}
		return time.Duration(float64(v) * float64(time.Second))
	case float64:
		if v <= 0 {
			return 0
		}
		return time.Duration(v * float64(time.Second))
	case json.Number:
		if i, err := v.Int64(); err == nil {
			if i <= 0 {
				return 0
			}
			return time.Duration(i) * time.Second
		}
		if f, err := v.Float64(); err == nil && f > 0 {
			return time.Duration(f * float64(time.Second))
		}
	case string:
		return parseDurationString(v)
	}
	return 0
}

func parseDurationString(raw string) time.Duration {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0
	}
	if dur, err := time.ParseDuration(s); err == nil && dur > 0 {
		return dur
	}
	if secs, err := strconv.ParseFloat(s, 64); err == nil && secs > 0 {
		return time.Duration(secs * float64(time.Second))
	}
	return 0
}

func authLastRefreshTimestamp(a *Auth) (time.Time, bool) {
	if a == nil {
		return time.Time{}, false
	}
	if a.Metadata != nil {
		if ts, ok := lookupMetadataTime(a.Metadata, "last_refresh", "lastRefresh", "last_refreshed_at", "lastRefreshedAt"); ok {
			return ts, true
		}
	}
	if a.Attributes != nil {
		for _, key := range []string{"last_refresh", "lastRefresh", "last_refreshed_at", "lastRefreshedAt"} {
			if val := strings.TrimSpace(a.Attributes[key]); val != "" {
				if ts, ok := parseTimeValue(val); ok {
					return ts, true
				}
			}
		}
	}
	return time.Time{}, false
}

func lookupMetadataTime(meta map[string]any, keys ...string) (time.Time, bool) {
	for _, key := range keys {
		if val, ok := meta[key]; ok {
			if ts, ok1 := parseTimeValue(val); ok1 {
				return ts, true
			}
		}
	}
	return time.Time{}, false
}

func (m *Manager) markRefreshPending(id string, now time.Time) (authRefreshJob, bool) {
	m.mu.Lock()
	auth, ok := m.credentials.lookup(id)
	if !ok || auth == nil || auth.Disabled || auth.codexRefreshBlocked() || auth.codexGrantMissing(m.executors[auth.Provider]) || m.authSelectionBlockedLocked(id) {
		m.mu.Unlock()
		return authRefreshJob{}, false
	}
	if !auth.NextRefreshAfter.IsZero() && now.Before(auth.NextRefreshAfter) {
		m.mu.Unlock()
		return authRefreshJob{}, false
	}
	pendingUntil := now.Add(refreshPendingBackoff)
	auth.NextRefreshAfter = pendingUntil
	m.installAuthLocked(id, auth)
	job := authRefreshJob{authID: id, expected: auth, pendingUntil: pendingUntil}
	m.mu.Unlock()

	m.queueRefreshReschedule(id)
	return job, true
}

func (m *Manager) refreshAuth(ctx context.Context, id string) {
	m.refreshAuthExpected(ctx, id, nil, time.Time{})
}

func (m *Manager) refreshAuthJob(ctx context.Context, job authRefreshJob) {
	if job.expected == nil || !strings.EqualFold(strings.TrimSpace(job.expected.Provider), "chatgpt-web") {
		m.refreshAuthExpected(ctx, job.authID, job.expected, job.pendingUntil)
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if errContext := ctx.Err(); errContext != nil {
		m.clearRefreshPendingJob(job)
		return
	}
	releaseFlight, errFlight := m.beginRequestRefreshFlight()
	if errFlight != nil {
		m.clearRefreshPendingJob(job)
		return
	}
	defer releaseFlight()
	workerCtx, cancelWorker := context.WithTimeout(context.WithoutCancel(ctx), chatGPTWebRefreshFlightTimeout)
	defer cancelWorker()
	m.refreshAuthExpected(workerCtx, job.authID, job.expected, job.pendingUntil)
}

// beginRefreshExecutionLocked acquires the auth instance lease and registers it
// with cleanup while m.mu is held.
func (m *Manager) beginRefreshExecutionLocked(ctx context.Context, auth *Auth) (context.Context, func() bool, bool) {
	runtimeCtx, releaseExecution, active := auth.BeginRuntimeExecution(ctx)
	if !active || auth.instanceState == nil {
		return runtimeCtx, releaseExecution, active
	}
	done := make(chan struct{})
	tracked := m.refreshExecutions[auth.instanceState]
	if tracked == nil {
		tracked = make(map[chan struct{}]struct{})
		m.refreshExecutions[auth.instanceState] = tracked
	}
	tracked[done] = struct{}{}

	var once sync.Once
	retiredAtRelease := false
	release := func() bool {
		once.Do(func() {
			retiredAtRelease = releaseExecution()
			m.mu.Lock()
			delete(m.refreshExecutions[auth.instanceState], done)
			if len(m.refreshExecutions[auth.instanceState]) == 0 {
				delete(m.refreshExecutions, auth.instanceState)
			}
			close(done)
			m.mu.Unlock()
		})
		return retiredAtRelease
	}
	return runtimeCtx, release, true
}

func (m *Manager) refreshAuthExpected(ctx context.Context, id string, expected *Auth, pendingUntil time.Time) {
	if ctx == nil {
		ctx = context.Background()
	}
	if expected != nil && !pendingUntil.IsZero() {
		defer func() {
			if ctx.Err() != nil {
				m.clearRefreshPendingJob(authRefreshJob{authID: id, expected: expected, pendingUntil: pendingUntil})
			}
		}()
	}
	var (
		auth                *Auth
		lockedCtx           context.Context
		releaseRequestLocks func()
	)
	for {
		m.mu.RLock()
		lockIDs := authRequestRefreshLockIDs(m.credentials.get(id), id)
		m.mu.RUnlock()
		var errLock error
		lockedCtx, releaseRequestLocks, errLock = m.lockCredentialRefreshesContext(ctx, lockIDs)
		if errLock != nil {
			return
		}
		m.mu.Lock()
		auth = m.credentials.get(id)
		if sameAuthRequestRefreshLockIDs(lockIDs, authRequestRefreshLockIDs(auth, id)) {
			break
		}
		m.mu.Unlock()
		releaseRequestLocks()
		if errContext := ctx.Err(); errContext != nil {
			return
		}
	}
	defer releaseRequestLocks()
	ctx = lockedCtx

	job := authRefreshJob{authID: id, expected: expected, pendingUntil: pendingUntil}
	ctx, refreshCtx, attempt, clearedPending := m.prepareScheduledRefreshLocked(ctx, auth, job)
	m.mu.Unlock()
	if clearedPending {
		m.queueRefreshReschedule(id)
	}
	if attempt == nil {
		return
	}
	defer attempt.release()
	m.runScheduledRefresh(ctx, refreshCtx, job, attempt)
}

func (m *Manager) prepareScheduledRefreshLocked(ctx context.Context, auth *Auth, job authRefreshJob) (context.Context, context.Context, *credentialRefresh, bool) {
	if auth == nil {
		return ctx, nil, nil, false
	}
	exec := m.executors[auth.Provider]
	if (job.expected != nil && auth != job.expected) || auth.Disabled || auth.Status == StatusDisabled || auth.codexRefreshBlocked() || auth.codexGrantMissing(exec) || m.authExecutionBlockedLocked(ctx, auth) || exec == nil {
		return ctx, nil, nil, job.expected != nil && clearRefreshPendingMarker(auth, job.pendingUntil)
	}
	auth.bindExecutorOwner(exec)
	persist, execution, attempt := m.beginCredentialRefreshLocked(ctx, auth, exec)
	return persist, execution, attempt, attempt == nil && clearRefreshPendingMarker(auth, job.pendingUntil)
}

func (m *Manager) runScheduledRefresh(ctx, refreshCtx context.Context, job authRefreshJob, attempt *credentialRefresh) {
	id, pendingUntil := job.authID, job.pendingUntil
	auth, exec, refreshBaseline, refreshInput := attempt.current, attempt.executor, attempt.baseline, attempt.input
	if strings.EqualFold(strings.TrimSpace(auth.Provider), "chatgpt-web") {
		priority := RefreshPersistencePriorityMaintenance
		if ChatGPTWebImportIntent(auth, ChatGPTWebImportSessionIntent) {
			priority = RefreshPersistencePriorityImport
		}
		reservation, errReserve := m.refreshPersistence.Load().acquireContext(ctx, priority, auth.ID)
		if errReserve != nil {
			var authErr *Error
			if errors.As(errReserve, &authErr) && authErr != nil && authErr.Code == "refresh_persist_backpressure" {
				m.markChatGPTWebRefreshBackpressure(auth, pendingUntil, authErr)
			} else {
				m.clearRefreshPendingJob(authRefreshJob{authID: id, expected: auth, pendingUntil: pendingUntil})
			}
			return
		}
		defer reservation.release()
		ctx = reservation.context(ctx)
	}
	if ChatGPTWebImportIntent(auth, ChatGPTWebImportSessionIntent) {
		ctx = WithChatGPTWebImportPolicy(ctx, ChatGPTWebImportPolicy{
			ValidateModels: ChatGPTWebImportIntent(auth, ChatGPTWebImportModelsIntent),
		})
	}
	resolvedRefreshInput, errProxy := m.ResolveProxyAuth(refreshCtx, refreshInput)
	if errProxy != nil {
		m.deferRefreshAfterProxyFailure(id, auth, pendingUntil, errProxy)
		return
	}
	refreshInput = resolvedRefreshInput
	updated, err := refreshExecutorCredential(refreshCtx, exec, refreshInput, refreshBaseline)
	refreshErr := err
	if err != nil {
		err = m.reportProxyFailure(refreshCtx, refreshInput, err)
	}
	retiredDuringRefresh := attempt.release()
	if retiredDuringRefresh || runtimeAuthInstanceRetiredContext(refreshCtx) {
		m.clearRefreshPendingJob(authRefreshJob{authID: id, expected: auth, pendingUntil: pendingUntil})
		log.Debugf("discarded stale refresh for %s, %s", auth.Provider, auth.ID)
		return
	}
	if refreshErr != nil && IsCodexOAuthCredential(refreshBaseline) {
		if !m.recordCodexRefreshFailure(ctx, refreshBaseline, refreshErr) {
			m.clearRefreshPendingJob(authRefreshJob{authID: id, expected: auth, pendingUntil: pendingUntil})
		}
		return
	}
	if err != nil && errors.Is(err, context.Canceled) {
		m.clearRefreshPendingJob(authRefreshJob{authID: id, expected: auth, pendingUntil: pendingUntil})
		log.Debugf("refresh canceled for %s, %s", auth.Provider, auth.ID)
		return
	}
	log.Debugf("refreshed %s, %s, %v", auth.Provider, auth.ID, err)
	now := time.Now()

	if err != nil {
		m.handleScheduledRefreshFailure(ctx, job, attempt, updated, err, now)
		return
	}
	if errResult := m.checkCodexRefreshResult(ctx, refreshBaseline, updated); errResult != nil {
		m.clearRefreshPendingJob(authRefreshJob{authID: id, expected: auth, pendingUntil: pendingUntil})
		return
	}
	if updated == nil {
		updated = refreshInput
	}
	m.stampSuccessfulRefresh(updated, refreshBaseline, now)
	if m.refreshApplyObserved != nil {
		m.refreshApplyObserved(auth.ID)
	}
	if _, errUpdate := m.applyRefreshedAuthDurably(ctx, auth.Provider, auth, refreshBaseline, updated, pendingUntil); errUpdate != nil {
		if IsCodexOAuthCredential(refreshBaseline) {
			m.recordCodexRefreshFailure(ctx, refreshBaseline, errCodexRefreshPersistence)
			logEntryWithRequestID(ctx).WithField("auth_id", updated.ID).Warn("failed to persist refreshed Codex credential")
		} else {
			logEntryWithRequestID(ctx).WithField("auth_id", updated.ID).Warnf("failed to persist refreshed auth state: %v", errUpdate)
		}
	}
}

func (m *Manager) handleScheduledRefreshFailure(ctx context.Context, job authRefreshJob, attempt *credentialRefresh, updated *Auth, err error, now time.Time) {
	id, pendingUntil := job.authID, job.pendingUntil
	auth, refreshBaseline := attempt.current, attempt.baseline
	if updated != nil && persistAuthUpdateForError(err) {
		updated.NextRefreshAfter = time.Time{}
		updated.UpdatedAt = now
		if m.refreshApplyObserved != nil {
			m.refreshApplyObserved(auth.ID)
		}
		if _, errUpdate := m.applyRefreshedAuthDurably(ctx, auth.Provider, auth, refreshBaseline, updated, pendingUntil); errUpdate != nil {
			logEntryWithRequestID(ctx).WithField("auth_id", updated.ID).Warnf("failed to persist auth state after refresh error: %v", errUpdate)
		}
		return
	}
	if skipAuthResultForError(err) {
		m.deferRefreshAfterProxyFailure(id, auth, pendingUntil, err)
		return
	}
	shouldReschedule := false
	m.mu.Lock()
	if current := m.credentials.get(id); runtimeMetadataMutationMatchesCurrent(current, auth) {
		current.NextRefreshAfter = now.Add(refreshFailureBackoff)
		if expiry, ok := routingAccessTokenExpiration(current); ok && expiry.After(now) && expiry.Before(current.NextRefreshAfter) {
			current.NextRefreshAfter = expiry
		}
		current.LastError = executionResultError(current, err)
		m.installAuthLocked(id, current)
		shouldReschedule = true
		if m.scheduler != nil {
			m.scheduler.upsertAuthState(current.Clone())
		}
	} else if job.expected != nil {
		shouldReschedule = clearRefreshPendingMarker(current, pendingUntil)
	}
	m.mu.Unlock()
	if shouldReschedule {
		m.queueRefreshReschedule(id)
	}
}
