package auth

import (
	"sort"
	"strings"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
)

// RoutingDiagnosticsSnapshot summarizes credential availability for one provider/model shard.
type RoutingDiagnosticsSnapshot struct {
	Provider   string                       `json:"provider"`
	Model      string                       `json:"model"`
	Priorities []RoutingPriorityDiagnostics `json:"priorities"`
}

// RoutingPriorityDiagnostics summarizes one priority tier without exposing credential material.
type RoutingPriorityDiagnostics struct {
	Priority                    int                               `json:"priority"`
	Total                       int                               `json:"total"`
	QuotaExhausted              int                               `json:"quota_exhausted"`
	Cooldown                    int                               `json:"cooldown"`
	Unavailable                 int                               `json:"unavailable"`
	ConcurrencyLimited          int                               `json:"concurrency_limited,omitempty"`
	ReadyBeforeRequestLimit     int                               `json:"ready_before_request_limit"`
	RequestLimited              int                               `json:"request_limited"`
	EligibleNow                 int                               `json:"eligible_now"`
	EarliestRequestLimitResetAt *time.Time                        `json:"earliest_request_limit_reset_at"`
	RequestCapacity             RoutingRequestCapacityDiagnostics `json:"request_capacity"`
	// Primary reasons are disjoint. The overlap is a subset of RequestLimited.
	RequestAndConcurrencyLimited int `json:"request_and_concurrency_limited,omitempty"`
}

// RoutingRequestCapacityDiagnostics describes the configured fixed-window
// capacity without treating unlimited credentials as zero-capacity entries.
type RoutingRequestCapacityDiagnostics struct {
	Mode                    string     `json:"mode"`
	LimitedCredentials      int        `json:"limited_credentials"`
	UnlimitedCredentials    int        `json:"unlimited_credentials"`
	ConfiguredSlots         *int64     `json:"configured_slots"`
	RemainingSlots          *int64     `json:"remaining_slots"`
	ConfiguredRPM           *float64   `json:"configured_rpm"`
	EarliestConsumedResetAt *time.Time `json:"earliest_consumed_reset_at"`
}

type routingPriorityDiagnosticsAccumulator struct {
	diagnostics                 RoutingPriorityDiagnostics
	earliestRequestLimitResetAt time.Time
	configuredSlots             int64
	remainingSlots              int64
	configuredRPM               float64
	earliestConsumedResetAt     time.Time
}

// Read the same fixed window or legacy fill-first minute used in the preview.
// Never rotate the window or reserve a slot while observing capacity.
func (s *authScheduler) requestUsageForDiagnosticsLocked(id string, policy authRequestLimitPolicy, now time.Time) authRequestLimitUsage {
	rpm := s.fallbackFillFirstRPMLocked(policy)
	if rpm == 0 {
		return s.requestLimiter.usageAt(id, policy, now)
	}
	used := 0
	if limiter := s.fillFirstLimiter; limiter != nil {
		limiter.mu.Lock()
		if limiter.window == fillFirstMinuteWindow(now) {
			used = limiter.counts[id]
		}
		limiter.mu.Unlock()
	}
	return authRequestLimitUsage{
		configured: true, limit: rpm, remaining: max(0, rpm-used), windowMinutes: 1,
		resetAt: now.Truncate(time.Minute).Add(time.Minute),
	}
}

func (a *routingPriorityDiagnosticsAccumulator) recordReady(usage authRequestLimitUsage, busy bool) {
	a.diagnostics.ReadyBeforeRequestLimit++
	if usage.configured {
		a.diagnostics.RequestCapacity.LimitedCredentials++
		a.configuredSlots += int64(usage.limit)
		a.remainingSlots += int64(usage.remaining)
		a.configuredRPM += float64(usage.limit) / float64(usage.windowMinutes)
		if usage.remaining < usage.limit && (a.earliestConsumedResetAt.IsZero() || usage.resetAt.Before(a.earliestConsumedResetAt)) {
			a.earliestConsumedResetAt = usage.resetAt
		}
	} else {
		a.diagnostics.RequestCapacity.UnlimitedCredentials++
	}
	// reserveAt checks the request window before acquiring concurrency.
	// Keep both observations without counting a blocked credential twice.
	switch {
	case usage.configured && usage.remaining == 0:
		a.diagnostics.RequestLimited++
		if busy {
			a.diagnostics.RequestAndConcurrencyLimited++
		}
		if a.earliestRequestLimitResetAt.IsZero() || usage.resetAt.Before(a.earliestRequestLimitResetAt) {
			a.earliestRequestLimitResetAt = usage.resetAt
		}
	case busy:
		a.diagnostics.ConcurrencyLimited++
	default:
		a.diagnostics.EligibleNow++
	}
}

// RoutingDiagnostics returns a read-only availability snapshot for one provider/model shard.
func (s *authScheduler) RoutingDiagnostics(provider, model string, now time.Time) RoutingDiagnosticsSnapshot {
	providerKey := strings.ToLower(strings.TrimSpace(provider))
	modelKey := canonicalModelKey(model)
	snapshot := RoutingDiagnosticsSnapshot{
		Provider:   providerKey,
		Model:      modelKey,
		Priorities: make([]RoutingPriorityDiagnostics, 0),
	}
	if s == nil || providerKey == "" {
		return snapshot
	}
	if now.IsZero() {
		now = time.Now()
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	providerState := s.providers[providerKey]
	if providerState == nil {
		return snapshot
	}
	providerState.mu.Lock()
	defer providerState.mu.Unlock()
	shard := providerState.modelShards[modelKey]
	entries := make([]*scheduledAuth, 0)
	if shard != nil {
		entries = make([]*scheduledAuth, 0, len(shard.entries))
		for _, storedEntry := range shard.entries {
			if storedEntry == nil || storedEntry.meta == nil {
				continue
			}
			entries = append(entries, buildScheduledAuth(storedEntry.meta, modelKey, now))
		}
	} else {
		entries = make([]*scheduledAuth, 0, len(providerState.auths))
		for _, meta := range providerState.auths {
			if meta == nil || !meta.supportsModel(modelKey) {
				continue
			}
			entries = append(entries, buildScheduledAuth(meta, modelKey, now))
		}
	}

	byPriority := make(map[int]*routingPriorityDiagnosticsAccumulator)
	for _, entry := range entries {
		if entry == nil || entry.auth == nil || entry.meta == nil {
			continue
		}
		priority := entry.meta.priority
		accumulator := byPriority[priority]
		if accumulator == nil {
			accumulator = &routingPriorityDiagnosticsAccumulator{
				diagnostics: RoutingPriorityDiagnostics{Priority: priority},
			}
			byPriority[priority] = accumulator
		}
		accumulator.diagnostics.Total++

		if entry.state == scheduledStateCooldown && chatGPTWebImageQuotaExhaustedForRoutingDiagnostics(entry.auth, modelKey, now) {
			accumulator.diagnostics.QuotaExhausted++
			continue
		}

		switch entry.state {
		case scheduledStateReady:
			policy := s.requestLimitPolicyForAuthLocked(entry.auth)
			usage := s.requestUsageForDiagnosticsLocked(entry.auth.ID, policy, now)
			busy := false
			if policy.concurrency > 0 && s.requestLimiter != nil && s.requestLimiter.traffic != nil {
				busy = s.requestLimiter.traffic.Traffic.Lookup("credential", entry.auth.ID).Snapshot(now).Active >= policy.concurrency
			}
			accumulator.recordReady(usage, busy)
		case scheduledStateCooldown:
			accumulator.diagnostics.Cooldown++
		case scheduledStateBlocked, scheduledStateDisabled:
			accumulator.diagnostics.Unavailable++
		}
	}

	priorities := make([]int, 0, len(byPriority))
	for priority := range byPriority {
		priorities = append(priorities, priority)
	}
	sort.Sort(sort.Reverse(sort.IntSlice(priorities)))
	for _, priority := range priorities {
		accumulator := byPriority[priority]
		capacity := &accumulator.diagnostics.RequestCapacity
		switch {
		case capacity.UnlimitedCredentials > 0 && capacity.LimitedCredentials > 0:
			capacity.Mode = "mixed"
		case capacity.UnlimitedCredentials > 0:
			capacity.Mode = "unlimited"
		case capacity.LimitedCredentials > 0:
			capacity.Mode = "limited"
		default:
			capacity.Mode = "none"
		}
		if capacity.LimitedCredentials > 0 {
			configuredSlots := accumulator.configuredSlots
			remainingSlots := accumulator.remainingSlots
			configuredRPM := accumulator.configuredRPM
			capacity.ConfiguredSlots = &configuredSlots
			capacity.RemainingSlots = &remainingSlots
			capacity.ConfiguredRPM = &configuredRPM
		}
		if !accumulator.earliestConsumedResetAt.IsZero() {
			resetAt := accumulator.earliestConsumedResetAt
			capacity.EarliestConsumedResetAt = &resetAt
		}
		if !accumulator.earliestRequestLimitResetAt.IsZero() {
			resetAt := accumulator.earliestRequestLimitResetAt
			accumulator.diagnostics.EarliestRequestLimitResetAt = &resetAt
		}
		snapshot.Priorities = append(snapshot.Priorities, accumulator.diagnostics)
	}
	return snapshot
}

// authIDsSupportingModel returns the scheduler entries whose cached registry
// snapshot already includes model. It intentionally copies IDs only; callers
// use it to repair stale model membership without cloning credential material.
func (s *authScheduler) authIDsSupportingModel(providers []string, model string) map[string]struct{} {
	supported := make(map[string]struct{})
	if s == nil {
		return supported
	}
	providerKeys := normalizeProviderKeys(providers)
	modelKey := canonicalModelKey(model)
	if len(providerKeys) == 0 || modelKey == "" {
		return supported
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, providerKey := range providerKeys {
		providerState := s.providers[providerKey]
		if providerState == nil {
			continue
		}
		providerState.mu.Lock()
		for authID, meta := range providerState.auths {
			if meta != nil && meta.supportsModel(modelKey) {
				supported[authID] = struct{}{}
			}
		}
		providerState.mu.Unlock()
	}
	return supported
}

func chatGPTWebImageQuotaExhaustedForRoutingDiagnostics(auth *Auth, model string, now time.Time) bool {
	if auth == nil || !strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) {
		return false
	}
	imageModels := ChatGPTWebImageModelIDs(auth)
	if !chatGPTWebImageModelProjectionForModels(auth, model, imageModels) {
		return false
	}
	return chatGPTWebImageCapabilityStateForAuthWithModels(auth, now, imageModels).confirmedExhausted
}
