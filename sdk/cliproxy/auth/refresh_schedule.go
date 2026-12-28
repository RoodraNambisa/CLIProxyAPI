package auth

import (
	"context"
	"time"
)

// The timer queue owns ids, deadlines and delivery. It has no access to
// credential maps, executor storage or transaction locks.
type refreshScheduleSource interface {
	refreshCandidateIDs() []string
	scheduleRefresh(id string, now time.Time, interval time.Duration, due bool) refreshDecision
	refreshAuthJob(context.Context, authRefreshJob)
	clearRefreshPendingJob(authRefreshJob)
}

type refreshDecision struct {
	next time.Time
	job  authRefreshJob
}

type refreshTiming struct {
	missing                 bool
	provider                string
	runtime                 any
	notBefore, last, expiry time.Time
	preferred               time.Duration
}

func expirationTiming(a *Auth, expiry time.Time) refreshTiming {
	if a.Provider == "codex" && a.CodexRefreshGrant() != "" && authAccessToken(a) == "" {
		return refreshTiming{missing: true}
	}
	last := a.refreshTime()
	return refreshTiming{provider: a.Provider, runtime: a.Runtime, last: last, expiry: expiry, preferred: authPreferredInterval(a)}
}

// Read credential state while protected. Only callback execution requires
// entering provider code, which must happen after the lock has been released.
func scheduleTiming(a *Auth, exec ProviderExecutor, now time.Time, interval time.Duration) (refreshTiming, bool) {
	if a == nil || a.Disabled || a.codexGrantMissing(exec) || !a.LifecycleRefreshable() {
		return refreshTiming{}, false
	}
	if kind, _ := a.AccountInfo(); kind == "api_key" {
		return refreshTiming{}, false
	}
	if a.NextRefreshAfter.After(now) {
		return refreshTiming{notBefore: a.NextRefreshAfter}, true
	}
	if evaluator, ok := a.Runtime.(RefreshEvaluator); ok && evaluator != nil {
		if interval <= 0 {
			interval = refreshCheckInterval
		}
		return refreshTiming{notBefore: now.Add(interval), runtime: evaluator}, true
	}
	expiry, _ := a.ExpirationTime()
	return expirationTiming(a, expiry), true
}

// If the token was already inside its lead window at the last successful
// refresh, the server may have capped expiry. Try halfway to expiry, with
// a minimum interval bounded by both the lead and remaining lifetime.
func (t refreshTiming) expiryDue(lead time.Duration) time.Time {
	normal := t.expiry.Add(-lead)
	if lead <= 0 || t.last.IsZero() || normal.After(t.last) || !t.last.Before(t.expiry) {
		return normal
	}
	left := t.expiry.Sub(t.last)
	return t.last.Add(min(left, max(left/2, min(lead, refreshIneffectiveBackoff))))
}

// Evaluate the provider's lead exactly once using the scheduler's clock.
func (t refreshTiming) next(now time.Time) (time.Time, bool) {
	if !t.notBefore.IsZero() {
		return t.notBefore, true
	}
	// Imported metadata can contain a clock from a different machine.
	if t.last.After(now) {
		t.last = time.Time{}
	}
	if t.missing {
		return now, true
	}
	var due time.Time
	if t.preferred > 0 {
		if t.last.IsZero() {
			return now, true
		}
		due = t.last.Add(t.preferred)
		if !t.expiry.IsZero() {
			if candidate := t.expiryDue(t.preferred); candidate.Before(due) {
				due = candidate
			}
		}
	} else {
		lead := ProviderRefreshLead(t.provider, t.runtime)
		if lead == nil {
			return time.Time{}, false
		}
		if !t.expiry.IsZero() {
			due = t.expiryDue(*lead)
		} else if !t.last.IsZero() {
			due = t.last.Add(*lead)
		}
	}
	if !due.After(now) {
		return now, true
	}
	return due, true
}

func nextRefreshForExpiration(now time.Time, a *Auth, expiry time.Time) (time.Time, bool) {
	return expirationTiming(a, expiry).next(now)
}

func (m *Manager) refreshCandidateIDs() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ids := make([]string, 0, m.credentials.count())
	for id := range m.credentials.all {
		ids = append(ids, id)
	}
	return ids
}

func (m *Manager) scheduleRefresh(id string, now time.Time, interval time.Duration, due bool) refreshDecision {
	m.mu.RLock()
	a := m.credentials.get(id)
	if a == nil || m.credentials.sessionCleanupPendingLocked(id) {
		m.mu.RUnlock()
		return refreshDecision{}
	}
	exec := m.executors.lookup(a.Provider)
	timing, ok := scheduleTiming(a, exec, now, interval)
	var evaluation *Auth
	evaluator, _ := timing.runtime.(RefreshEvaluator)
	if ok && due && evaluator != nil {
		evaluation = a.Clone()
		for key, value := range evaluation.Metadata {
			evaluation.Metadata[key] = cloneMetadataValue(value)
		}
	}
	m.mu.RUnlock()
	if !ok {
		return refreshDecision{}
	}
	next, scheduled := timing.next(now)
	if !scheduled {
		return refreshDecision{}
	}
	if !due {
		return refreshDecision{next: next}
	}
	ready := !next.After(now)
	if evaluation != nil {
		ready = evaluator.ShouldRefresh(now, evaluation)
	}
	if !ready {
		return refreshDecision{next: next}
	}
	if exec == nil {
		return refreshDecision{next: now.Add(interval)}
	}
	// A callback can re-enter the SDK, refresh or replace even the same ID.
	// Use pointer identity only, never access the live credential outside m.mu.
	if job, marked := m.claimRefresh(id, now, a); marked {
		return refreshDecision{job: job}
	}
	return m.scheduleRefresh(id, now, interval, false)
}
