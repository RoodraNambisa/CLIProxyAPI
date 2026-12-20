package auth

import (
	"context"
	"math/rand/v2"
	"sort"
	"sync"
	"time"

	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// Pick selects the first fill group with available auths, then randomly selects within that group.
func (s *FillFirstSelector) Pick(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, auths []*Auth) (*Auth, error) {
	now := time.Now()
	fillFirstRange := normalizeFillFirstRangeValue(s.Range)
	if fillFirstRange > 1 {
		return selectFillFirstRangeAuthsForContext(ctx, auths, provider, model, now, selectionAttemptFromMetadata(opts.Metadata), fillFirstRange, nil, nil)
	}
	available, err := getAvailableAuthsForContext(ctx, auths, provider, model, now, selectionAttemptFromMetadata(opts.Metadata))
	if err != nil {
		return nil, err
	}
	first := available[0]
	for _, a := range available[1:] {
		if fillOrderLess(a, first) {
			first = a
		}
	}
	return first, nil
}

func normalizeFillFirstRangeValue(value int) int {
	if value < 1 {
		return 1
	}
	return value
}

func normalizeFillFirstPerAuthRPMValue(value int) int {
	if value < 0 {
		return 0
	}
	return value
}

type fillFirstMinuteLimiter struct {
	mu     sync.Mutex
	now    func() time.Time
	window int64
	counts map[string]int
}

func newFillFirstMinuteLimiter() *fillFirstMinuteLimiter {
	return &fillFirstMinuteLimiter{
		counts: make(map[string]int),
	}
}

func (l *fillFirstMinuteLimiter) nowTime() time.Time {
	if l != nil && l.now != nil {
		return l.now()
	}
	return time.Now()
}

func fillFirstMinuteWindow(now time.Time) int64 {
	return now.UTC().Unix() / 60
}

func (l *fillFirstMinuteLimiter) resetWindowLocked(window int64) {
	if l.window == window {
		return
	}
	l.window = window
	clear(l.counts)
}

func (l *fillFirstMinuteLimiter) tryAcquireAt(authID string, limit int, now time.Time) bool {
	if l == nil || authID == "" || normalizeFillFirstPerAuthRPMValue(limit) == 0 {
		return true
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.resetWindowLocked(fillFirstMinuteWindow(now))
	if l.counts == nil {
		l.counts = make(map[string]int)
	}
	if l.counts[authID] >= limit {
		return false
	}
	l.counts[authID]++
	return true
}

func (l *fillFirstMinuteLimiter) retryAfterAt(now time.Time) time.Duration {
	if now.IsZero() {
		now = l.nowTime()
	}
	next := now.Truncate(time.Minute).Add(time.Minute)
	if !next.After(now) {
		next = next.Add(time.Minute)
	}
	return next.Sub(now)
}

func selectFillFirstRangeAuthsForContext(ctx context.Context, auths []*Auth, provider, model string, now time.Time, selectionAttempt int, fillFirstRange int, modelForAuth func(*Auth) string, pickAllowed func(*Auth) bool) (*Auth, error) {
	return selectFillFirstAuthsForContext(ctx, auths, provider, model, now, selectionAttempt, fillFirstRange, 0, nil, modelForAuth, pickAllowed)
}

func selectFillFirstAuthsForContext(ctx context.Context, auths []*Auth, provider, model string, now time.Time, selectionAttempt int, fillFirstRange int, fillFirstPerAuthRPM int, rpmLimiter *fillFirstMinuteLimiter, modelForAuth func(*Auth) string, pickAllowed func(*Auth) bool) (*Auth, error) {
	return selectFillFirstAuthsForContextWithPolicy(ctx, auths, provider, model, now, selectionAttempt, func(int) int {
		return fillFirstRange
	}, func(int) int {
		return fillFirstPerAuthRPM
	}, rpmLimiter, nil, modelForAuth, pickAllowed)
}

func selectFillFirstAuthsForContextWithPolicy(ctx context.Context, auths []*Auth, provider, model string, now time.Time, selectionAttempt int, fillFirstRangeForPriority func(int) int, fillFirstPerAuthRPMForPriority func(int) int, rpmLimiter *fillFirstMinuteLimiter, genericRequestLimitForAuth func(*Auth) bool, modelForAuth func(*Auth) string, pickAllowed func(*Auth) bool) (*Auth, error) {
	if shouldPreferCodexWebsocket(ctx, provider) {
		websocketAuths := make([]*Auth, 0, len(auths))
		hasReadyWebsocket := false
		for _, auth := range auths {
			if !authWebsocketsEnabled(auth) {
				continue
			}
			websocketAuths = append(websocketAuths, auth)
			checkModel := model
			if modelForAuth != nil {
				checkModel = modelForAuth(auth)
			}
			blocked, _, _ := isAuthBlockedForModel(auth, checkModel, now)
			if !blocked && (pickAllowed == nil || pickAllowed(auth)) {
				hasReadyWebsocket = true
			}
		}
		if hasReadyWebsocket {
			picked, errPick := selectFillFirstAuthsForAttemptWithPolicy(websocketAuths, provider, model, now, selectionAttempt, fillFirstRangeForPriority, fillFirstPerAuthRPMForPriority, rpmLimiter, genericRequestLimitForAuth, modelForAuth, pickAllowed)
			if picked != nil || !shouldFallbackFromWebsocketFillFirstError(errPick) {
				return picked, errPick
			}
		}
	}
	return selectFillFirstAuthsForAttemptWithPolicy(auths, provider, model, now, selectionAttempt, fillFirstRangeForPriority, fillFirstPerAuthRPMForPriority, rpmLimiter, genericRequestLimitForAuth, modelForAuth, pickAllowed)
}

func selectFillFirstRangeAuthsForAttempt(auths []*Auth, provider, model string, now time.Time, selectionAttempt int, fillFirstRange int, modelForAuth func(*Auth) string, pickAllowed func(*Auth) bool) (*Auth, error) {
	return selectFillFirstAuthsForAttempt(auths, provider, model, now, selectionAttempt, fillFirstRange, 0, nil, modelForAuth, pickAllowed)
}

func selectFillFirstAuthsForAttempt(auths []*Auth, provider, model string, now time.Time, selectionAttempt int, fillFirstRange int, fillFirstPerAuthRPM int, rpmLimiter *fillFirstMinuteLimiter, modelForAuth func(*Auth) string, pickAllowed func(*Auth) bool) (*Auth, error) {
	return selectFillFirstAuthsForAttemptWithPolicy(auths, provider, model, now, selectionAttempt, func(int) int {
		return fillFirstRange
	}, func(int) int {
		return fillFirstPerAuthRPM
	}, rpmLimiter, nil, modelForAuth, pickAllowed)
}

func selectFillFirstAuthsForAttemptWithPolicy(auths []*Auth, provider, model string, now time.Time, selectionAttempt int, fillFirstRangeForPriority func(int) int, fillFirstPerAuthRPMForPriority func(int) int, rpmLimiter *fillFirstMinuteLimiter, genericRequestLimitForAuth func(*Auth) bool, modelForAuth func(*Auth) string, pickAllowed func(*Auth) bool) (*Auth, error) {
	if len(auths) == 0 {
		return nil, &Error{Code: "auth_not_found", Message: "no auth candidates"}
	}
	membersByPriority := make(map[int][]*Auth)
	readyByPriority := make(map[int]map[string]*Auth)
	blockedByPriority := make(map[int]priorityBlockInfo)
	prioritySet := make(map[int]struct{})
	var unrankedFailures candidateFailureChoice
	for _, candidate := range auths {
		if candidate == nil {
			continue
		}
		priority := authPriority(candidate)
		checkModel := model
		if modelForAuth != nil {
			checkModel = modelForAuth(candidate)
		}
		blocked, reason, next := isAuthBlockedForModel(candidate, checkModel, now)
		allowed := pickAllowed == nil || pickAllowed(candidate)
		if !blocked {
			prioritySet[priority] = struct{}{}
			membersByPriority[priority] = append(membersByPriority[priority], candidate)
			if allowed {
				if readyByPriority[priority] == nil {
					readyByPriority[priority] = make(map[string]*Auth)
				}
				readyByPriority[priority][candidate.ID] = candidate
			}
			continue
		}
		if allowed && reason != blockReasonDisabled {
			info := blockedByPriority[priority]
			info.failures.observe(candidate, checkModel)
			blockedByPriority[priority] = info
			if next.IsZero() {
				unrankedFailures.merge(info.failures)
			}
		}
		if reason == blockReasonDisabled || next.IsZero() {
			continue
		}
		prioritySet[priority] = struct{}{}
		membersByPriority[priority] = append(membersByPriority[priority], candidate)
		if allowed {
			info := blockedByPriority[priority]
			if info.earliest.IsZero() || next.Before(info.earliest) {
				info.earliest = next
				blockedByPriority[priority] = info
			}
		}
	}
	if len(prioritySet) == 0 {
		return nil, WithStoredAuthFailure(&Error{Code: "auth_unavailable", Message: "no auth available"}, unrankedFailures.latest())
	}
	priorities := make([]int, 0, len(prioritySet))
	for priority := range prioritySet {
		priorities = append(priorities, priority)
	}
	sort.Slice(priorities, func(i, j int) bool { return priorities[i] > priorities[j] })
	var earliest time.Time
	var failures candidateFailureChoice
	rpmLimited := false
	for _, priority := range selectionPrioritiesForAttempt(priorities, selectionAttempt) {
		failures.merge(blockedByPriority[priority].failures)
		members := append([]*Auth(nil), membersByPriority[priority]...)
		if len(members) == 0 {
			continue
		}
		sort.Slice(members, func(i, j int) bool { return fillOrderLess(members[i], members[j]) })
		readyByID := readyByPriority[priority]
		fillFirstRange := 1
		if fillFirstRangeForPriority != nil {
			fillFirstRange = fillFirstRangeForPriority(priority)
		}
		fillFirstRange = normalizeFillFirstRangeValue(fillFirstRange)
		fillFirstPerAuthRPM := 0
		if fillFirstPerAuthRPMForPriority != nil {
			fillFirstPerAuthRPM = fillFirstPerAuthRPMForPriority(priority)
		}
		fillFirstPerAuthRPM = normalizeFillFirstPerAuthRPMValue(fillFirstPerAuthRPM)
		if fillFirstPerAuthRPM > 0 {
			for _, member := range members {
				ready := readyByID[member.ID]
				if ready == nil {
					continue
				}
				if genericRequestLimitForAuth != nil && genericRequestLimitForAuth(ready) {
					return ready, nil
				}
				if rpmLimiter != nil && !rpmLimiter.tryAcquireAt(ready.ID, fillFirstPerAuthRPM, now) {
					rpmLimited = true
					continue
				}
				return ready, nil
			}
			if info, ok := blockedByPriority[priority]; ok && !info.earliest.IsZero() && (earliest.IsZero() || info.earliest.Before(earliest)) {
				earliest = info.earliest
			}
			continue
		}
		for start := 0; start < len(members); start += fillFirstRange {
			end := start + fillFirstRange
			if end > len(members) {
				end = len(members)
			}
			candidates := make([]*Auth, 0, end-start)
			for _, member := range members[start:end] {
				if ready := readyByID[member.ID]; ready != nil {
					candidates = append(candidates, ready)
				}
			}
			if len(candidates) == 1 {
				return candidates[0], nil
			}
			if len(candidates) > 1 {
				return candidates[rand.IntN(len(candidates))], nil
			}
		}
		if info, ok := blockedByPriority[priority]; ok && !info.earliest.IsZero() && (earliest.IsZero() || info.earliest.Before(earliest)) {
			earliest = info.earliest
		}
	}
	if rpmLimited {
		rpmRetryAfter := fillFirstRPMRetryAfterAt(rpmLimiter, now)
		if cooldownBeforeRPMReset(earliest, rpmRetryAfter, now) {
			return nil, WithStoredAuthFailure(newModelCooldownErrorUntil(model, provider, earliest, now), failures.latest())
		}
		return nil, newAuthRPMLimitedError(rpmRetryAfter, priorities...)
	}
	if !earliest.IsZero() {
		return nil, WithStoredAuthFailure(newModelCooldownErrorUntil(model, provider, earliest, now), failures.latest())
	}
	return nil, WithStoredAuthFailure(&Error{Code: "auth_unavailable", Message: "no auth available"}, failures.latest())
}
