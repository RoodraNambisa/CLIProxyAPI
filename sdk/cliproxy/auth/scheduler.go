package auth

import (
	"container/heap"
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// schedulerStrategy identifies which built-in routing semantics the scheduler should apply.
type schedulerStrategy int

const (
	schedulerStrategyCustom schedulerStrategy = iota
	schedulerStrategyRoundRobin
	schedulerStrategyFillFirst
	schedulerStrategyRandom
	schedulerStrategyWeightedRoundRobin
)

// scheduledState describes how an auth currently participates in a model shard.
type scheduledState int

const (
	scheduledStateReady scheduledState = iota
	scheduledStateCooldown
	scheduledStateBlocked
	scheduledStateDisabled
)

// authScheduler keeps the incremental provider/model scheduling state used by Manager.
type authScheduler struct {
	globalConcurrency         int
	priorityConcurrency       map[int]int
	mu                        sync.RWMutex
	strategy                  schedulerStrategy
	globalFillFirstRange      int
	globalFillFirstPerAuthRPM int
	globalPerAuthRequestLimit int
	globalRequestWindow       int
	priorityRules             map[int]schedulerStrategy
	priorityFillFirstRanges   map[int]int
	priorityFillFirstRPMs     map[int]int
	priorityRequestLimits     map[int]int
	priorityRequestWindows    map[int]int
	prioritySubscriptionRules map[int]*subscriptionIndex
	requestLimitGeneration    uint64
	providers                 map[string]*providerScheduler
	authProviders             map[string]string
	remappedProviders         map[string]int
	blockedAuths              map[string]struct{}
	// requestRefreshBlocks keeps credentials out of routing while a request-triggered
	// credential refresh is in flight, independently of configured cooldown policy.
	requestRefreshBlocks map[string]int
	fillFirstLimiter     *fillFirstMinuteLimiter
	requestLimiter       *authRequestWindowLimiter
	mixedCursorMu        sync.Mutex
	mixedCursors         map[string]int
	mixedWeightedStates  map[string]*smoothWeightedState
}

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

// providerScheduler stores auth metadata and model shards for a single provider.
type providerScheduler struct {
	mu          sync.Mutex
	providerKey string
	auths       map[string]*scheduledAuthMeta
	modelShards map[string]*modelScheduler
}

// scheduledAuthMeta stores the immutable scheduling fields derived from an auth snapshot.
type scheduledAuthMeta struct {
	auth                 *Auth
	providerKey          string
	priority             int
	websocketEnabled     bool
	supportedModelSet    map[string]struct{}
	accessTokenExpiresAt time.Time
	hasAccessTokenExpiry bool
	uploadCooldownUntil  time.Time
}

// modelScheduler tracks ready and blocked auths for one provider/model combination.
type modelScheduler struct {
	fillMembers             map[int][]*scheduledAuth
	fillMembersWS           map[int][]*scheduledAuth
	modelKey                string
	sessionCatalogVersion   uint64
	requiresUpload          bool
	uploadBlockedByPriority map[int][]*scheduledAuth
	entries                 map[string]*scheduledAuth
	priorityOrder           []int
	readyByPriority         map[int]*readyBucket
	blocked                 cooldownQueue
	expiring                tokenExpiryQueue
}

// scheduledAuth stores the runtime scheduling state for a single auth inside a model shard.
type scheduledAuth struct {
	meta        *scheduledAuthMeta
	auth        *Auth
	state       scheduledState
	nextRetryAt time.Time
	expiryIndex int
}

// readyBucket keeps the ready views for one priority level.
type readyBucket struct {
	fill   readyView
	fillWS readyView
	all    readyView
	ws     readyView
}

// readyView holds the selection order for selection traversal.
type readyView struct {
	fillRPM      *fillRPMIndex
	flat         []*scheduledAuth
	lastPicked   string
	lastPosition int
	weighted     smoothWeightedState
	limited      *requestLimitReadyIndex
}

// cooldownQueue is the blocked auth collection ordered by next retry time during rebuilds.
type cooldownQueue []*scheduledAuth

type readyViewCursorState struct {
	lastPicked string
	weighted   smoothWeightedState
}

type readyBucketCursorState struct {
	all readyViewCursorState
	ws  readyViewCursorState
}

func snapshotReadyViewCursors(view readyView) readyViewCursorState {
	return readyViewCursorState{lastPicked: view.lastPicked, weighted: view.weighted.clone()}
}

func restoreReadyViewCursors(view *readyView, state readyViewCursorState) {
	if view == nil {
		return
	}
	view.lastPicked = state.lastPicked
	view.weighted = state.weighted.clone()
}

// newAuthScheduler constructs an empty scheduler configured for the supplied selector strategy.
func newAuthScheduler(selector Selector) *authScheduler {
	return &authScheduler{
		strategy:                  selectorStrategy(selector),
		globalFillFirstRange:      fillFirstRangeFromSelector(selector),
		globalFillFirstPerAuthRPM: 0,
		priorityRules:             make(map[int]schedulerStrategy),
		priorityFillFirstRanges:   make(map[int]int),
		priorityFillFirstRPMs:     make(map[int]int),
		priorityRequestLimits:     make(map[int]int),
		priorityRequestWindows:    make(map[int]int),
		requestLimitGeneration:    1,
		providers:                 make(map[string]*providerScheduler),
		authProviders:             make(map[string]string),
		blockedAuths:              make(map[string]struct{}),
		requestRefreshBlocks:      make(map[string]int),
		fillFirstLimiter:          newFillFirstMinuteLimiter(),
		requestLimiter:            newAuthRequestWindowLimiter(),
		mixedCursors:              make(map[string]int),
	}
}

// selectorStrategy maps a selector implementation to the scheduler semantics it should emulate.
func selectorStrategy(selector Selector) schedulerStrategy {
	selector = baseSelector(selector)
	switch selector.(type) {
	case *FillFirstSelector:
		return schedulerStrategyFillFirst
	case *RandomSelector:
		return schedulerStrategyRandom
	case *WeightedRoundRobinSelector:
		return schedulerStrategyWeightedRoundRobin
	case nil, *RoundRobinSelector:
		return schedulerStrategyRoundRobin
	default:
		return schedulerStrategyCustom
	}
}

func baseSelector(selector Selector) Selector {
	if sessionSelector, ok := selector.(*SessionAffinitySelector); ok && sessionSelector != nil {
		return sessionSelector.fallback
	}
	return selector
}

func fillFirstRangeFromSelector(selector Selector) int {
	selector = baseSelector(selector)
	if selector, ok := selector.(*FillFirstSelector); ok && selector != nil {
		return normalizeFillFirstRangeValue(selector.Range)
	}
	return 1
}

func schedulerStrategyFromName(strategy string) (schedulerStrategy, bool) {
	normalized, ok := internalconfig.NormalizeRoutingStrategy(strategy)
	if !ok {
		return schedulerStrategyRoundRobin, false
	}
	switch normalized {
	case "fill-first":
		return schedulerStrategyFillFirst, true
	case "random":
		return schedulerStrategyRandom, true
	case "weighted-round-robin":
		return schedulerStrategyWeightedRoundRobin, true
	default:
		return schedulerStrategyRoundRobin, true
	}
}

func (s *authScheduler) setRoutingPriorityOverrides(overrides []internalconfig.RoutingPriorityOverride) {
	s.setRoutingConfig(internalconfig.RoutingConfig{FillFirstRange: 1, PriorityOverrides: overrides})
}

func (s *authScheduler) setRoutingConfig(routing internalconfig.RoutingConfig) {
	if s == nil {
		return
	}
	concurrencies := make(map[int]int, len(routing.PriorityOverrides))
	for _, override := range routing.PriorityOverrides {
		if override.PerAuthConcurrency != nil {
			concurrencies[override.Priority] = *override.PerAuthConcurrency
		}
	}
	rules := make(map[int]schedulerStrategy, len(routing.PriorityOverrides))
	ranges := make(map[int]int, len(routing.PriorityOverrides))
	rpms := make(map[int]int, len(routing.PriorityOverrides))
	requestLimits := make(map[int]int, len(routing.PriorityOverrides))
	requestWindows := make(map[int]int, len(routing.PriorityOverrides))
	s.mu.RLock()
	previousSubscriptions := s.prioritySubscriptionRules
	s.mu.RUnlock()
	subscriptionRules := make(map[int]*subscriptionIndex, len(routing.PriorityOverrides))
	for _, override := range routing.PriorityOverrides {
		if len(override.SubscriptionOverrides) > 0 {
			subscriptionRules[override.Priority] = previousSubscriptions[override.Priority].withRules(override.SubscriptionOverrides)
		}
		if strings.TrimSpace(override.Strategy) == "" {
			if override.FillFirstRange != nil {
				ranges[override.Priority] = normalizeFillFirstRangeValue(*override.FillFirstRange)
			}
			if override.FillFirstPerAuthRPM != nil {
				rpms[override.Priority] = normalizeFillFirstPerAuthRPMValue(*override.FillFirstPerAuthRPM)
			}
			if override.PerAuthRequestLimit != nil {
				requestLimits[override.Priority] = internalconfig.NormalizePerAuthRequestLimit(*override.PerAuthRequestLimit)
			}
			if override.PerAuthRequestWindowMinutes != nil {
				requestWindows[override.Priority] = internalconfig.NormalizePerAuthRequestWindowMinutes(*override.PerAuthRequestWindowMinutes)
			}
			continue
		}
		if strategy, ok := schedulerStrategyFromName(override.Strategy); ok {
			rules[override.Priority] = strategy
		}
		if override.FillFirstRange != nil {
			ranges[override.Priority] = normalizeFillFirstRangeValue(*override.FillFirstRange)
		}
		if override.FillFirstPerAuthRPM != nil {
			rpms[override.Priority] = normalizeFillFirstPerAuthRPMValue(*override.FillFirstPerAuthRPM)
		}
		if override.PerAuthRequestLimit != nil {
			requestLimits[override.Priority] = internalconfig.NormalizePerAuthRequestLimit(*override.PerAuthRequestLimit)
		}
		if override.PerAuthRequestWindowMinutes != nil {
			requestWindows[override.Priority] = internalconfig.NormalizePerAuthRequestWindowMinutes(*override.PerAuthRequestWindowMinutes)
		}
	}
	globalRequestLimit := internalconfig.NormalizePerAuthRequestLimit(routing.PerAuthRequestLimit)
	globalRequestWindow := internalconfig.NormalizePerAuthRequestWindowMinutes(routing.PerAuthRequestWindowMinutes)
	s.mu.Lock()
	resetRequestLimiter := s.globalConcurrency != routing.PerAuthConcurrency || !equalIntMap(s.priorityConcurrency, concurrencies) || s.globalPerAuthRequestLimit != globalRequestLimit ||
		s.globalRequestWindow != globalRequestWindow ||
		!equalIntMap(s.priorityRequestLimits, requestLimits) ||
		!equalIntMap(s.priorityRequestWindows, requestWindows) ||
		!equalSubscriptionIndexes(s.prioritySubscriptionRules, subscriptionRules, previousSubscriptions)
	s.globalFillFirstRange = normalizeFillFirstRangeValue(routing.FillFirstRange)
	s.globalFillFirstPerAuthRPM = normalizeFillFirstPerAuthRPMValue(routing.FillFirstPerAuthRPM)
	s.globalConcurrency = routing.PerAuthConcurrency
	s.priorityConcurrency = concurrencies
	s.globalPerAuthRequestLimit = globalRequestLimit
	s.globalRequestWindow = globalRequestWindow
	s.priorityRules = rules
	s.priorityFillFirstRanges = ranges
	s.priorityFillFirstRPMs = rpms
	s.priorityRequestLimits = requestLimits
	s.priorityRequestWindows = requestWindows
	s.prioritySubscriptionRules = subscriptionRules
	if resetRequestLimiter && s.requestLimiter != nil {
		s.requestLimitGeneration++
		if s.requestLimitGeneration == 0 {
			s.requestLimitGeneration = 1
		}
		s.requestLimiter.reset(s.requestLimitGeneration)
	}
	s.mu.Unlock()
}

func equalIntMap(left, right map[int]int) bool {
	if len(left) != len(right) {
		return false
	}
	for key, value := range left {
		if rightValue, ok := right[key]; !ok || rightValue != value {
			return false
		}
	}
	return true
}

func (s *authScheduler) strategyForPriorityLocked(priority int) schedulerStrategy {
	if s == nil {
		return schedulerStrategyRoundRobin
	}
	if strategy, ok := s.priorityRules[priority]; ok {
		return strategy
	}
	return s.strategy
}

func (s *authScheduler) fillFirstRangeForPriorityLocked(priority int) int {
	if s == nil {
		return 1
	}
	if value, ok := s.priorityFillFirstRanges[priority]; ok {
		return normalizeFillFirstRangeValue(value)
	}
	return normalizeFillFirstRangeValue(s.globalFillFirstRange)
}

func (s *authScheduler) fillFirstPerAuthRPMForPriorityLocked(priority int) int {
	if s == nil {
		return 0
	}
	if value, ok := s.priorityFillFirstRPMs[priority]; ok {
		return normalizeFillFirstPerAuthRPMValue(value)
	}
	return normalizeFillFirstPerAuthRPMValue(s.globalFillFirstPerAuthRPM)
}

func (s *authScheduler) requestLimitPolicyForPriorityLocked(priority int) authRequestLimitPolicy {
	if s == nil {
		return normalizeAuthRequestLimitPolicy(authRequestLimitPolicy{})
	}
	policy := authRequestLimitPolicy{concurrency: s.globalConcurrency, priority: priority,
		limit:         s.globalPerAuthRequestLimit,
		windowMinutes: s.globalRequestWindow,
		generation:    s.requestLimitGeneration,
	}
	if value, ok := s.priorityConcurrency[priority]; ok {
		policy.concurrency = value
	}
	if value, ok := s.priorityRequestLimits[priority]; ok {
		policy.limit = value
	}
	if value, ok := s.priorityRequestWindows[priority]; ok {
		policy.windowMinutes = value
	}
	return normalizeAuthRequestLimitPolicy(policy)
}

func (s *authScheduler) requestLimitPolicyForPriority(priority int) authRequestLimitPolicy {
	if s == nil {
		return normalizeAuthRequestLimitPolicy(authRequestLimitPolicy{})
	}
	s.mu.RLock()
	policy := s.requestLimitPolicyForPriorityLocked(priority)
	s.mu.RUnlock()
	return policy
}

func (s *authScheduler) requestLimitPolicyForAuthLocked(auth *Auth) authRequestLimitPolicy {
	policy, _ := s.resolveRequestLimitsLocked(auth, authPriority(auth))
	return policy
}

// resolveRequestLimitsLocked resolves policy and source positions from one snapshot.
func (s *authScheduler) resolveRequestLimitsLocked(auth *Auth, priority int) (authRequestLimitPolicy, [2]int) {
	policy := s.requestLimitPolicyForPriorityLocked(priority)
	index := s.prioritySubscriptionRules[priority]
	if index == nil {
		return policy, [2]int{-1, -1}
	}
	matches := index.match(auth)
	return applyRoutingSubscriptionRequestLimitPolicy(policy, index.rules, matches), matches
}

func (s *authScheduler) requestLimitPolicyForAuth(auth *Auth) authRequestLimitPolicy {
	if s == nil {
		return normalizeAuthRequestLimitPolicy(authRequestLimitPolicy{})
	}
	s.mu.RLock()
	policy := s.requestLimitPolicyForAuthLocked(auth)
	s.mu.RUnlock()
	return policy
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

// setSelector updates the active built-in strategy and resets mixed-provider cursors.
func (s *authScheduler) setSelector(selector Selector) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.strategy = selectorStrategy(selector)
	s.globalFillFirstRange = fillFirstRangeFromSelector(selector)
	s.mu.Unlock()
	s.mixedCursorMu.Lock()
	defer s.mixedCursorMu.Unlock()
	clear(s.mixedCursors)
	clear(s.mixedWeightedStates)
}

// rebuild recreates the complete scheduler state from an auth snapshot.
func (s *authScheduler) rebuild(auths []*Auth) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.providers = make(map[string]*providerScheduler)
	s.authProviders = make(map[string]string)
	s.remappedProviders = nil
	s.mixedCursorMu.Lock()
	s.mixedCursors = make(map[string]int)
	s.mixedWeightedStates = make(map[string]*smoothWeightedState)
	s.mixedCursorMu.Unlock()
	now := time.Now()
	for _, auth := range auths {
		s.upsertAuthLocked(auth, now, true)
	}
}

// upsertAuth incrementally synchronizes one auth into the scheduler.
func (s *authScheduler) upsertAuth(auth *Auth) {
	s.upsertAuthWithModelRefresh(auth, true)
}

// upsertAuthState incrementally synchronizes auth runtime state without
// rebuilding the registered supported model set from the global registry.
func (s *authScheduler) upsertAuthState(auth *Auth) {
	s.upsertAuthWithModelRefresh(auth, false)
}

func (s *authScheduler) upsertAuthWithModelRefresh(auth *Auth, refreshSupportedModels bool) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.upsertAuthLocked(auth, time.Now(), refreshSupportedModels)
}

// removeAuth deletes one auth from every scheduler shard that references it.
func (s *authScheduler) removeAuth(authID string) {
	if s == nil {
		return
	}
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.removeAuthLocked(authID)
	if s.requestLimiter != nil {
		s.requestLimiter.remove(authID)
	}
}

func (s *authScheduler) blockAuth(authID string) {
	if s == nil {
		return
	}
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return
	}
	s.mu.Lock()
	if s.blockedAuths == nil {
		s.blockedAuths = make(map[string]struct{})
	}
	s.blockedAuths[authID] = struct{}{}
	s.removeAuthLocked(authID)
	s.mu.Unlock()
}

func (s *authScheduler) unblockAuth(authID string, auth *Auth) {
	if s == nil {
		return
	}
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return
	}
	s.mu.Lock()
	delete(s.blockedAuths, authID)
	if auth != nil {
		s.upsertAuthLocked(auth, time.Now(), true)
	}
	s.mu.Unlock()
}

func (s *authScheduler) blockAuthRequestRefresh(authID string) {
	if s == nil {
		return
	}
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return
	}
	s.mu.Lock()
	if s.requestRefreshBlocks == nil {
		s.requestRefreshBlocks = make(map[string]int)
	}
	s.requestRefreshBlocks[authID]++
	s.removeAuthLocked(authID)
	s.mu.Unlock()
}

func (s *authScheduler) unblockAuthRequestRefresh(authID string, auth *Auth) {
	if s == nil {
		return
	}
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return
	}
	s.mu.Lock()
	blocks := s.requestRefreshBlocks[authID]
	if blocks <= 0 {
		s.mu.Unlock()
		return
	}
	remaining := blocks - 1
	if remaining > 0 {
		s.requestRefreshBlocks[authID] = remaining
		s.mu.Unlock()
		return
	}
	delete(s.requestRefreshBlocks, authID)
	if auth != nil {
		s.upsertAuthLocked(auth, time.Now(), true)
	}
	s.mu.Unlock()
}

func schedulerContextError(ctx context.Context) error {
	if ctx != nil {
		return ctx.Err()
	}
	return nil
}

// pickSingle returns the next auth for a single provider/model request using scheduler state.
func (s *authScheduler) pickSingle(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, tried map[string]struct{}, authAllowed ...func(*Auth) bool) (*Auth, error) {
	return s.pickSingleWithSession(ctx, provider, model, opts, tried, nil, authAllowed...)
}

func (s *authScheduler) pickSingleWithSession(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, tried map[string]struct{}, session *indexedSession, authAllowed ...func(*Auth) bool) (*Auth, error) {
	if err := schedulerContextError(ctx); err != nil {
		return nil, err
	}
	if s == nil {
		return nil, &Error{Code: "auth_not_found", Message: "no auth available"}
	}
	providerKey := strings.ToLower(strings.TrimSpace(provider))
	modelKey := canonicalModelKey(model)
	pinnedAuthID := pinnedAuthIDFromMetadata(opts.Metadata)
	preferWebsocket := shouldPreferCodexWebsocket(ctx, providerKey) && pinnedAuthID == ""
	selectionAttempt := 0
	lockStarted := time.Now()
	s.mu.RLock()
	observeSelectionTime(&selectionRuntime.schedulerLockWait, lockStarted)
	defer s.mu.RUnlock()
	providerState := s.providers[providerKey]
	if err := schedulerContextError(ctx); err != nil {
		return nil, err
	}
	strategyForPriority := s.strategyForPriorityLocked
	fillFirstRangeForPriority := s.fillFirstRangeForPriorityLocked
	fillFirstPerAuthRPMForPriority := s.fillFirstPerAuthRPMForPriorityLocked
	if policy := routingPolicyFromContext(ctx); policy != nil && policy.manager.scheduler == s {
		strategyForPriority = policy.strategyForPriority
		fillFirstRangeForPriority = policy.rangeForPriority
		fillFirstPerAuthRPMForPriority = policy.rpmForPriority
	}
	baseRequestLimitForAuth := s.requestLimitPolicyForAuthLocked
	requestLimitForAuth := func(auth *Auth) authRequestLimitPolicy {
		policy := baseRequestLimitForAuth(auth)
		policy.checkBusyFirst = session != nil
		policy.requestSlot = opts.AuthRequestSlot
		return policy
	}
	fillFirstLimiter := s.fillFirstLimiter
	requestLimiter := s.requestLimiter
	selectionAttempt = selectionAttemptFromMetadata(opts.Metadata)
	if providerState == nil {
		return nil, &Error{Code: "auth_not_found", Message: "no auth available"}
	}
	lockStarted = time.Now()
	providerState.mu.Lock()
	observeSelectionTime(&selectionRuntime.providerLockWait, lockStarted)
	defer providerState.mu.Unlock()
	if err := schedulerContextError(ctx); err != nil {
		return nil, err
	}
	shard := providerState.ensureModelLocked(modelKey, time.Now(), cliproxyexecutor.ChatGPTWebUploadRequired(opts))
	if shard == nil {
		return nil, &Error{Code: "auth_not_found", Message: "no auth available"}
	}
	priorityPredicate := func(entry *scheduledAuth) bool {
		if entry == nil || entry.auth == nil {
			return false
		}
		if !credentialSupportsModelFormat(entry.auth, opts.SourceFormat, modelKey) || !clientKeyPriorityAllowed(ctx, entry.auth) || !registry.GetGlobalRegistry().ClientModelAvailable(entry.auth.ID, modelKey) {
			return false
		}
		if strategyForPriority(authPriority(entry.auth)) == schedulerStrategyWeightedRoundRobin && authWeight(entry.auth) <= 0 {
			return false
		}
		if pinnedAuthID != "" && entry.auth.ID != pinnedAuthID {
			return false
		}
		return true
	}
	pickPredicate := func(entry *scheduledAuth) bool {
		if !priorityPredicate(entry) {
			return false
		}
		if len(tried) > 0 {
			if _, ok := tried[entry.auth.ID]; ok {
				return false
			}
		}
		if len(authAllowed) > 0 && authAllowed[0] != nil && !authAllowed[0](entry.auth) {
			return false
		}
		return true
	}
	if pinnedAuthID != "" {
		if selected, err, ok := shard.tryPinnedLocked(pinnedAuthID, priorityPredicate, pickPredicate, strategyForPriority, fillFirstRangeForPriority, fillFirstPerAuthRPMForPriority, requestLimitForAuth, requestLimiter); ok {
			return selected, err
		}
	}
	if session != nil {
		if s.remappedProviders[providerKey] > 0 || !providerState.sessionCatalogMatches(shard) {
			return nil, nil
		}
		return session.pickLocked(ctx, shard, preferWebsocket, pickPredicate, requestLimitForAuth, requestLimiter)
	}
	if picked, errPick := shard.pickReadyLocked(preferWebsocket, strategyForPriority, fillFirstRangeForPriority, fillFirstPerAuthRPMForPriority, fillFirstLimiter, requestLimitForAuth, requestLimiter, selectionAttempt, priorityPredicate, pickPredicate, provider, model, realtimeFillMember(opts.SourceFormat, modelKey, authAllowed)); errPick != nil {
		return nil, errPick
	} else if picked != nil {
		return picked, nil
	}
	return nil, shard.unavailableErrorForAttemptLocked(provider, model, preferWebsocket, selectionAttempt, priorityPredicate, pickPredicate)
}

// pickMixed returns the next auth and provider for a mixed-provider request.
func (s *authScheduler) pickMixed(ctx context.Context, providers []string, model string, opts cliproxyexecutor.Options, tried map[string]struct{}, authAllowed ...func(*Auth) bool) (*Auth, string, error) {
	if err := schedulerContextError(ctx); err != nil {
		return nil, "", err
	}
	if s == nil {
		return nil, "", &Error{Code: "auth_not_found", Message: "no auth available"}
	}
	normalized := normalizeProviderKeys(providers)
	if len(normalized) == 0 {
		return nil, "", &Error{Code: "provider_not_found", Message: "no provider supplied"}
	}
	if len(normalized) == 1 {
		// When a single provider is eligible, reuse pickSingle so provider-specific preferences
		// (for example Codex websocket transport) are applied consistently.
		providerKey := normalized[0]
		picked, errPick := s.pickSingle(ctx, providerKey, model, opts, tried, authAllowed...)
		if errPick != nil {
			return nil, "", errPick
		}
		if picked == nil {
			return nil, "", &Error{Code: "auth_not_found", Message: "no auth available"}
		}
		return picked, providerKey, nil
	}
	pinnedAuthID := pinnedAuthIDFromMetadata(opts.Metadata)
	modelKey := canonicalModelKey(model)
	selectionAttempt := 0
	lockStarted := time.Now()
	s.mu.RLock()
	observeSelectionTime(&selectionRuntime.schedulerLockWait, lockStarted)
	defer s.mu.RUnlock()
	strategyForPriority := s.strategyForPriorityLocked
	if err := schedulerContextError(ctx); err != nil {
		return nil, "", err
	}
	fillFirstRangeForPriority := s.fillFirstRangeForPriorityLocked
	fillFirstPerAuthRPMForPriority := s.fillFirstPerAuthRPMForPriorityLocked
	if policy := routingPolicyFromContext(ctx); policy != nil && policy.manager.scheduler == s {
		strategyForPriority = policy.strategyForPriority
		fillFirstRangeForPriority = policy.rangeForPriority
		fillFirstPerAuthRPMForPriority = policy.rpmForPriority
	}
	baseRequestLimitForAuth := s.requestLimitPolicyForAuthLocked
	requestLimitForAuth := func(auth *Auth) authRequestLimitPolicy {
		policy := baseRequestLimitForAuth(auth)
		policy.requestSlot = opts.AuthRequestSlot
		return policy
	}
	fillFirstLimiter := s.fillFirstLimiter
	requestLimiter := s.requestLimiter
	selectionAttempt = selectionAttemptFromMetadata(opts.Metadata)
	if pinnedAuthID != "" {
		providerKey := s.authProviders[pinnedAuthID]
		providerState := s.providers[providerKey]
		if providerKey == "" || !containsProvider(normalized, providerKey) {
			return nil, "", &Error{Code: "auth_not_found", Message: "no auth available"}
		}
		if providerState == nil {
			return nil, "", &Error{Code: "auth_not_found", Message: "no auth available"}
		}
		lockStarted = time.Now()
		providerState.mu.Lock()
		observeSelectionTime(&selectionRuntime.providerLockWait, lockStarted)
		defer providerState.mu.Unlock()
		if err := schedulerContextError(ctx); err != nil {
			return nil, "", err
		}
		shard := providerState.ensureModelLocked(modelKey, time.Now(), cliproxyexecutor.ChatGPTWebUploadRequired(opts))
		priorityPredicate := func(entry *scheduledAuth) bool {
			if entry == nil || entry.auth == nil {
				return false
			}
			return entry.auth.ID == pinnedAuthID && clientKeyPriorityAllowed(ctx, entry.auth) && registry.GetGlobalRegistry().ClientModelAvailable(entry.auth.ID, modelKey) && credentialSupportsModelFormat(entry.auth, opts.SourceFormat, modelKey) && (strategyForPriority(authPriority(entry.auth)) != schedulerStrategyWeightedRoundRobin || authWeight(entry.auth) > 0)
		}
		pickPredicate := func(entry *scheduledAuth) bool {
			if !priorityPredicate(entry) {
				return false
			}
			if len(tried) == 0 {
				return len(authAllowed) == 0 || authAllowed[0] == nil || authAllowed[0](entry.auth)
			}
			_, ok := tried[pinnedAuthID]
			if ok {
				return false
			}
			return len(authAllowed) == 0 || authAllowed[0] == nil || authAllowed[0](entry.auth)
		}
		if selected, err, ok := shard.tryPinnedLocked(pinnedAuthID, priorityPredicate, pickPredicate, strategyForPriority, fillFirstRangeForPriority, fillFirstPerAuthRPMForPriority, requestLimitForAuth, requestLimiter); ok {
			if err != nil {
				return nil, "", err
			}
			return selected, providerKey, nil
		}
		if picked, errPick := shard.pickReadyLocked(false, strategyForPriority, fillFirstRangeForPriority, fillFirstPerAuthRPMForPriority, fillFirstLimiter, requestLimitForAuth, requestLimiter, selectionAttempt, priorityPredicate, pickPredicate, "mixed", model, realtimeFillMember(opts.SourceFormat, modelKey, authAllowed)); errPick != nil {
			return nil, "", errPick
		} else if picked != nil {
			return picked, providerKey, nil
		}
		return nil, "", shard.unavailableErrorForAttemptLocked("mixed", model, false, selectionAttempt, priorityPredicate, pickPredicate)
	}
	providerStates := make(map[string]*providerScheduler, len(normalized))
	for _, providerKey := range normalized {
		if providerState := s.providers[providerKey]; providerState != nil {
			providerStates[providerKey] = providerState
		}
	}

	priorityPredicate := func(entry *scheduledAuth) bool {
		return entry != nil && entry.auth != nil && clientKeyPriorityAllowed(ctx, entry.auth) && registry.GetGlobalRegistry().ClientModelAvailable(entry.auth.ID, modelKey) && credentialSupportsModelFormat(entry.auth, opts.SourceFormat, modelKey) && (strategyForPriority(authPriority(entry.auth)) != schedulerStrategyWeightedRoundRobin || authWeight(entry.auth) > 0)
	}
	basePickPredicate := triedPredicate(tried, authAllowed...)
	pickPredicate := func(entry *scheduledAuth) bool {
		return priorityPredicate(entry) && basePickPredicate(entry)
	}
	candidateShards := make([]*modelScheduler, len(normalized))
	prioritySet := make(map[int]struct{})
	now := time.Now()
	lockStarted = time.Now()
	lockedProviders := lockProviderSchedulers(providerStates)
	observeSelectionTime(&selectionRuntime.providerLockWait, lockStarted)
	defer unlockProviderSchedulers(lockedProviders)
	if err := schedulerContextError(ctx); err != nil {
		return nil, "", err
	}
	for providerIndex, providerKey := range normalized {
		providerState := providerStates[providerKey]
		if providerState == nil {
			continue
		}
		shard := providerState.ensureModelLocked(modelKey, now, cliproxyexecutor.ChatGPTWebUploadRequired(opts))
		candidateShards[providerIndex] = shard
		if shard == nil {
			continue
		}
		for _, priority := range shard.candidatePrioritiesLocked(false, priorityPredicate) {
			prioritySet[priority] = struct{}{}
		}
	}
	if len(prioritySet) == 0 {
		return nil, "", mixedUnavailableErrorFromShardsWithPredicate(normalized, candidateShards, model, pickPredicate)
	}

	priorities := make([]int, 0, len(prioritySet))
	for priority := range prioritySet {
		priorities = append(priorities, priority)
	}
	sort.Slice(priorities, func(i, j int) bool {
		return priorities[i] > priorities[j]
	})
	prioritiesToTry := selectionPrioritiesForAttempt(priorities, selectionAttempt)
	if len(prioritiesToTry) == 0 {
		return nil, "", mixedUnavailableErrorFromShardsWithPredicate(normalized, candidateShards, model, pickPredicate)
	}

	cursorKey := strings.Join(normalized, ",") + ":" + modelKey
	rpmLimited := false
	requestLimited := authRequestLimitBlock{}
	for _, targetPriority := range prioritiesToTry {
		switch strategyForPriority(targetPriority) {
		case schedulerStrategyWeightedRoundRobin:
			candidates := make([]*Auth, 0)
			owners := make(map[string]string)
			for providerIndex, providerKey := range normalized {
				shard := candidateShards[providerIndex]
				if shard == nil {
					continue
				}
				ready, blocked := shard.readyEntriesAtPriorityLocked(false, targetPriority, pickPredicate)
				requestLimited = earlierAuthRequestLimitBlock(requestLimited, blocked)
				for _, entry := range ready {
					if entry != nil && entry.auth != nil && authWeight(entry.auth) > 0 {
						candidates = append(candidates, entry.auth)
						owners[entry.auth.ID] = providerKey
					}
				}
			}
			orderWeightedCandidates(candidates)
			s.mixedCursorMu.Lock()
			if err := schedulerContextError(ctx); err != nil {
				s.mixedCursorMu.Unlock()
				return nil, "", err
			}
			if s.mixedWeightedStates == nil {
				s.mixedWeightedStates = make(map[string]*smoothWeightedState)
			}
			stateKey := cursorKey + ":" + fmt.Sprint(targetPriority)
			if s.mixedWeightedStates[stateKey] == nil {
				if len(s.mixedWeightedStates) >= 4096 {
					clear(s.mixedWeightedStates)
				}
				s.mixedWeightedStates[stateKey] = &smoothWeightedState{}
			}
			state := s.mixedWeightedStates[stateKey]
			picked := state.pickAccepted(candidates, func(candidate *Auth) bool {
				policy := requestLimitForAuth(candidate)
				acquired, block := requestLimiter.tryAcquireAt(candidate.ID, policy, requestLimiter.nowTime())
				requestLimited = earlierAuthRequestLimitBlock(requestLimited, block)
				if !acquired && block.limited() {
					for providerIndex, providerKey := range normalized {
						if providerKey != owners[candidate.ID] {
							continue
						}
						shard := candidateShards[providerIndex]
						if bucket := shard.readyByPriority[targetPriority]; bucket != nil {
							bucket.all.requestLimitIndex(requestLimiter, requestLimiter.nowTime()).exclude(shard.entries[candidate.ID], block, requestLimiter.nowTime())
						}
						break
					}
				}
				return acquired
			})
			s.mixedCursorMu.Unlock()
			if picked != nil {
				return picked, owners[picked.ID], nil
			}
		case schedulerStrategyRandom:
			views := make([]mixedRandomReadyView, 0, len(normalized))
			for providerIndex, providerKey := range normalized {
				shard := candidateShards[providerIndex]
				if shard == nil {
					continue
				}
				if bucket := shard.readyByPriority[targetPriority]; bucket != nil {
					views = append(views, mixedRandomReadyView{provider: providerKey, view: &bucket.all})
				}
			}
			picked, providerKey, block := pickMixedRandomWithRequestLimits(views, pickPredicate, requestLimitForAuth, requestLimiter)
			if picked != nil {
				return picked, providerKey, nil
			}
			requestLimited = earlierAuthRequestLimitBlock(requestLimited, block)
		case schedulerStrategyFillFirst:
			fillFirstRPM := fillFirstPerAuthRPMForPriority(targetPriority)
			picked, providerKey, limited, requestBlock := pickMixedFillFirstAtPriorityLocked(normalized, candidateShards, targetPriority, fillFirstRangeForPriority(targetPriority), fillFirstRPM, fillFirstLimiter, requestLimitForAuth, requestLimiter, priorityPredicate, pickPredicate, realtimeFillMember(opts.SourceFormat, modelKey, authAllowed))
			if picked != nil {
				return picked, providerKey, nil
			}
			rpmLimited = rpmLimited || limited
			requestLimited = earlierAuthRequestLimitBlock(requestLimited, requestBlock)
		default:
			weights := make([]int, len(normalized))
			segmentStarts := make([]int, len(normalized))
			segmentEnds := make([]int, len(normalized))
			totalWeight := 0
			for providerIndex, shard := range candidateShards {
				segmentStarts[providerIndex] = totalWeight
				if shard != nil {
					if bucket := shard.readyByPriority[targetPriority]; bucket != nil && bucket.all.limited != nil {
						index := bucket.all.requestLimitIndex(requestLimiter, requestLimiter.nowTime())
						requestLimited = earlierAuthRequestLimitBlock(requestLimited, index.earliestBlock(pickPredicate, requestLimiter.nowTime()))
						for _, entry := range index.available {
							if pickPredicate == nil || pickPredicate(entry) {
								weights[providerIndex]++
							}
						}
					} else {
						weights[providerIndex] = shard.readyCountAtPriorityLocked(false, targetPriority, pickPredicate)
					}
				}
				totalWeight += weights[providerIndex]
				segmentEnds[providerIndex] = totalWeight
			}
			if totalWeight == 0 {
				continue
			}

			s.mixedCursorMu.Lock()
			startSlot := s.mixedCursors[cursorKey] % totalWeight
			startProviderIndex := -1
			for providerIndex := range normalized {
				if weights[providerIndex] == 0 {
					continue
				}
				if startSlot < segmentEnds[providerIndex] {
					startProviderIndex = providerIndex
					break
				}
			}
			if startProviderIndex < 0 {
				s.mixedCursorMu.Unlock()
				continue
			}

			slot := startSlot
			for offset := 0; offset < len(normalized); offset++ {
				providerIndex := (startProviderIndex + offset) % len(normalized)
				if weights[providerIndex] == 0 {
					continue
				}
				if providerIndex != startProviderIndex {
					slot = segmentStarts[providerIndex]
				}
				providerKey := normalized[providerIndex]
				shard := candidateShards[providerIndex]
				if shard == nil {
					continue
				}
				picked, _, requestBlock := shard.pickReadyAtPriorityLocked(false, targetPriority, schedulerStrategyRoundRobin, 1, 0, nil, requestLimitForAuth, requestLimiter, pickPredicate, pickPredicate)
				requestLimited = earlierAuthRequestLimitBlock(requestLimited, requestBlock)
				if picked == nil {
					continue
				}
				s.mixedCursors[cursorKey] = slot + 1
				s.mixedCursorMu.Unlock()
				return picked, providerKey, nil
			}
			s.mixedCursorMu.Unlock()
		}
	}
	if requestLimited.limited() {
		requestNow := requestLimiter.nowTime()
		if rpmLimited {
			rpmRetryAfter := fillFirstRPMRetryAfterAt(fillFirstLimiter, requestNow)
			if rpmRetryAfter < requestLimited.resetIn {
				if earliest := mixedBlockedEarliestAtPrioritiesLocked(candidateShards, prioritiesToTry, pickPredicate); cooldownBeforeRPMReset(earliest, rpmRetryAfter, requestNow) {
					return nil, "", WithStoredAuthFailure(newModelCooldownErrorUntil(model, "", earliest, requestNow), mixedCandidateFailuresLocked(candidateShards, prioritiesToTry, pickPredicate).latest())
				}
				return nil, "", newAuthRPMLimitedError(rpmRetryAfter, prioritiesToTry...)
			}
		}
		if earliest := mixedBlockedEarliestAtPrioritiesLocked(candidateShards, prioritiesToTry, pickPredicate); cooldownBeforeRPMReset(earliest, requestLimited.resetIn, requestNow) {
			return nil, "", WithStoredAuthFailure(newModelCooldownErrorUntil(model, "", earliest, requestNow), mixedCandidateFailuresLocked(candidateShards, prioritiesToTry, pickPredicate).latest())
		}
		return nil, "", newAuthRequestLimitedError(requestLimited)
	}
	if rpmLimited {
		rpmNow := fillFirstLimiterNow(fillFirstLimiter)
		rpmRetryAfter := fillFirstRPMRetryAfterAt(fillFirstLimiter, rpmNow)
		if earliest := mixedBlockedEarliestAtPrioritiesLocked(candidateShards, prioritiesToTry, pickPredicate); cooldownBeforeRPMReset(earliest, rpmRetryAfter, rpmNow) {
			return nil, "", WithStoredAuthFailure(newModelCooldownErrorUntil(model, "", earliest, rpmNow), mixedCandidateFailuresLocked(candidateShards, prioritiesToTry, pickPredicate).latest())
		}
		return nil, "", newAuthRPMLimitedError(rpmRetryAfter, prioritiesToTry...)
	}
	return nil, "", mixedUnavailableErrorFromShardsForAttempt(normalized, candidateShards, model, priorityPredicate, pickPredicate, selectionAttempt)
}

type mixedFillFirstEntry struct {
	entry       *scheduledAuth
	providerKey string
}

func pickMixedFillFirstAtPriorityLocked(providers []string, candidateShards []*modelScheduler, priority int, fillFirstRange int, fillFirstPerAuthRPM int, rpmLimiter *fillFirstMinuteLimiter, requestLimitForAuth func(*Auth) authRequestLimitPolicy, requestLimiter *authRequestWindowLimiter, membershipPredicate func(*scheduledAuth) bool, pickPredicate func(*scheduledAuth) bool, groupMember ...func(*scheduledAuth) bool) (*Auth, string, bool, authRequestLimitBlock) {
	if normalizeFillFirstRangeValue(fillFirstRange) == 1 && normalizeFillFirstPerAuthRPMValue(fillFirstPerAuthRPM) == 0 {
		return pickMixedOrderedFillHead(providers, candidateShards, priority, requestLimitForAuth, requestLimiter, membershipPredicate, pickPredicate)
	}
	return pickOrderedFillGroup(providers, candidateShards, priority, false, fillFirstRange, fillFirstPerAuthRPM, rpmLimiter, requestLimitForAuth, requestLimiter, membershipPredicate, pickPredicate, groupMember...)
}

func mixedBlockedEarliestAtPrioritiesLocked(candidateShards []*modelScheduler, priorities []int, predicate func(*scheduledAuth) bool) time.Time {
	var earliest time.Time
	for _, priority := range priorities {
		for _, shard := range candidateShards {
			if shard == nil {
				continue
			}
			if next, okNext := shard.blockedEarliestAtPriorityLocked(false, priority, predicate); okNext && (earliest.IsZero() || next.Before(earliest)) {
				earliest = next
			}
		}
	}
	return earliest
}

// mixedUnavailableErrorFromShards synthesizes the mixed-provider cooldown or unavailable error.
func mixedUnavailableErrorFromShards(providers []string, candidateShards []*modelScheduler, model string, tried map[string]struct{}) error {
	return mixedUnavailableErrorFromShardsWithPredicate(providers, candidateShards, model, triedPredicate(tried))
}

func mixedUnavailableErrorFromShardsWithPredicate(providers []string, candidateShards []*modelScheduler, model string, predicate func(*scheduledAuth) bool) error {
	now := time.Now()
	total := 0
	cooldownCount := 0
	earliest := time.Time{}
	for providerIndex, providerKey := range providers {
		_ = providerKey
		var shard *modelScheduler
		if providerIndex < len(candidateShards) {
			shard = candidateShards[providerIndex]
		}
		if shard == nil {
			continue
		}
		localTotal, localCooldownCount, localEarliest := shard.availabilitySummaryLocked(predicate)
		total += localTotal
		cooldownCount += localCooldownCount
		if !localEarliest.IsZero() && (earliest.IsZero() || localEarliest.Before(earliest)) {
			earliest = localEarliest
		}
	}
	if total == 0 {
		return &Error{Code: "auth_not_found", Message: "no auth available"}
	}
	failures := mixedCandidateFailuresLocked(candidateShards, nil, predicate)
	if cooldownCount == total && !earliest.IsZero() {
		resetIn := earliest.Sub(now)
		if resetIn < 0 {
			resetIn = 0
		}
		return WithStoredAuthFailure(newModelCooldownError(model, "", resetIn), failures.latest())
	}
	return WithStoredAuthFailure(&Error{Code: "auth_unavailable", Message: "no auth available"}, failures.latest())
}

func mixedUnavailableErrorFromShardsForAttempt(providers []string, candidateShards []*modelScheduler, model string, priorityPredicate func(*scheduledAuth) bool, pickPredicate func(*scheduledAuth) bool, selectionAttempt int) error {
	prioritySet := make(map[int]struct{})
	for _, shard := range candidateShards {
		if shard == nil {
			continue
		}
		for _, priority := range shard.candidatePrioritiesLocked(false, priorityPredicate) {
			prioritySet[priority] = struct{}{}
		}
	}
	if len(prioritySet) == 0 {
		return mixedUnavailableErrorFromShardsWithPredicate(providers, candidateShards, model, pickPredicate)
	}
	priorities := make([]int, 0, len(prioritySet))
	for priority := range prioritySet {
		priorities = append(priorities, priority)
	}
	sort.Slice(priorities, func(i, j int) bool {
		return priorities[i] > priorities[j]
	})
	prioritiesToTry := selectionPrioritiesForAttempt(priorities, selectionAttempt)
	if len(prioritiesToTry) == 0 {
		return mixedUnavailableErrorFromShardsWithPredicate(providers, candidateShards, model, pickPredicate)
	}
	failures := mixedCandidateFailuresLocked(candidateShards, prioritiesToTry, pickPredicate)
	now := time.Now()
	var earliest time.Time
	for _, priority := range prioritiesToTry {
		for _, shard := range candidateShards {
			if shard == nil {
				continue
			}
			if next, okNext := shard.blockedEarliestAtPriorityLocked(false, priority, pickPredicate); okNext && (earliest.IsZero() || next.Before(earliest)) {
				earliest = next
			}
		}
	}
	if !earliest.IsZero() {
		resetIn := earliest.Sub(now)
		if resetIn < 0 {
			resetIn = 0
		}
		return WithStoredAuthFailure(newModelCooldownError(model, "", resetIn), failures.latest())
	}
	return WithStoredAuthFailure(&Error{Code: "auth_unavailable", Message: "no auth available"}, failures.latest())
}

// triedPredicate builds a filter that excludes auths already attempted for the current request.
func triedPredicate(tried map[string]struct{}, authAllowed ...func(*Auth) bool) func(*scheduledAuth) bool {
	allowed := func(auth *Auth) bool {
		return len(authAllowed) == 0 || authAllowed[0] == nil || authAllowed[0](auth)
	}
	if len(tried) == 0 {
		return func(entry *scheduledAuth) bool { return entry != nil && entry.auth != nil && allowed(entry.auth) }
	}
	return func(entry *scheduledAuth) bool {
		if entry == nil || entry.auth == nil {
			return false
		}
		_, ok := tried[entry.auth.ID]
		return !ok && allowed(entry.auth)
	}
}

// normalizeProviderKeys lowercases, trims, and de-duplicates provider keys while preserving order.
func normalizeProviderKeys(providers []string) []string {
	seen := make(map[string]struct{}, len(providers))
	out := make([]string, 0, len(providers))
	for _, provider := range providers {
		providerKey := strings.ToLower(strings.TrimSpace(provider))
		if providerKey == "" {
			continue
		}
		if _, ok := seen[providerKey]; ok {
			continue
		}
		seen[providerKey] = struct{}{}
		out = append(out, providerKey)
	}
	return out
}

// containsProvider reports whether provider is present in the normalized provider list.
func containsProvider(providers []string, provider string) bool {
	for _, candidate := range providers {
		if candidate == provider {
			return true
		}
	}
	return false
}

// upsertAuthLocked updates one auth in-place while the scheduler mutex is held.
func (s *authScheduler) upsertAuthLocked(auth *Auth, now time.Time, refreshSupportedModels bool) {
	if auth == nil {
		return
	}
	authID := strings.TrimSpace(auth.ID)
	providerKey := strings.ToLower(strings.TrimSpace(auth.Provider))
	_, blocked := s.blockedAuths[authID]
	if blocked || s.requestRefreshBlocks[authID] > 0 {
		s.removeAuthLocked(authID)
		return
	}
	if authID == "" || providerKey == "" || auth.Disabled {
		s.removeAuthLocked(authID)
		return
	}
	var preservedModelSet map[string]struct{}
	preservedSupportedModels := false
	if previousProvider := s.authProviders[authID]; previousProvider != "" {
		if previousState := s.providers[previousProvider]; previousState != nil {
			previousState.mu.Lock()
			if existing := previousState.auths[authID]; existing != nil {
				s.recordProviderMapping(existing.auth, -1)
				preservedModelSet = existing.supportedModelSet
				preservedSupportedModels = true
			}
			if previousProvider != providerKey {
				previousState.removeAuthLocked(authID)
			}
			previousState.mu.Unlock()
		}
	}
	s.recordProviderMapping(auth, 1)
	s.authProviders[authID] = providerKey
	providerState := s.ensureProviderLocked(providerKey)
	providerState.mu.Lock()
	defer providerState.mu.Unlock()
	if !preservedSupportedModels {
		if existing := providerState.auths[authID]; existing != nil {
			preservedModelSet = existing.supportedModelSet
			preservedSupportedModels = true
		}
	}
	supportedModelSet := preservedModelSet
	if refreshSupportedModels || !preservedSupportedModels {
		supportedModelSet = supportedModelSetForAuth(authID)
	}
	meta := buildScheduledAuthMetaWithSupportedModels(auth, supportedModelSet)
	providerState.upsertAuthLocked(meta, now)
}

// removeAuthLocked removes one auth from the scheduler while the scheduler mutex is held.
func (s *authScheduler) removeAuthLocked(authID string) {
	if authID == "" {
		return
	}
	if providerKey := s.authProviders[authID]; providerKey != "" {
		if providerState := s.providers[providerKey]; providerState != nil {
			providerState.mu.Lock()
			if previous := providerState.auths[authID]; previous != nil {
				s.recordProviderMapping(previous.auth, -1)
			}
			providerState.removeAuthLocked(authID)
			providerState.mu.Unlock()
		}
		delete(s.authProviders, authID)
	}
}

// ensureProviderLocked returns the provider scheduler for providerKey, creating it when needed.
func (s *authScheduler) ensureProviderLocked(providerKey string) *providerScheduler {
	if s.providers == nil {
		s.providers = make(map[string]*providerScheduler)
	}
	providerState := s.providers[providerKey]
	if providerState == nil {
		providerState = &providerScheduler{
			providerKey: providerKey,
			auths:       make(map[string]*scheduledAuthMeta),
			modelShards: make(map[string]*modelScheduler),
		}
		s.providers[providerKey] = providerState
	}
	return providerState
}

func lockProviderSchedulers(providerStates map[string]*providerScheduler) []*providerScheduler {
	if len(providerStates) == 0 {
		return nil
	}
	ordered := make([]*providerScheduler, 0, len(providerStates))
	for _, providerState := range providerStates {
		if providerState != nil {
			ordered = append(ordered, providerState)
		}
	}
	sort.Slice(ordered, func(i, j int) bool {
		return ordered[i].providerKey < ordered[j].providerKey
	})
	for _, providerState := range ordered {
		providerState.mu.Lock()
	}
	return ordered
}

func unlockProviderSchedulers(providerStates []*providerScheduler) {
	for index := len(providerStates) - 1; index >= 0; index-- {
		providerStates[index].mu.Unlock()
	}
}

// buildScheduledAuthMeta extracts the scheduling metadata needed for shard bookkeeping.
func buildScheduledAuthMeta(auth *Auth) *scheduledAuthMeta {
	return buildScheduledAuthMetaWithSupportedModels(auth, supportedModelSetForAuth(auth.ID))
}

func buildScheduledAuthMetaWithSupportedModels(auth *Auth, supportedModelSet map[string]struct{}) *scheduledAuthMeta {
	providerKey := strings.ToLower(strings.TrimSpace(auth.Provider))
	expires, hasExpiry := routingAccessTokenExpiration(auth)
	return &scheduledAuthMeta{
		auth:                 auth,
		providerKey:          providerKey,
		priority:             authPriority(auth),
		websocketEnabled:     authWebsocketsEnabled(auth),
		supportedModelSet:    supportedModelSet,
		accessTokenExpiresAt: expires,
		hasAccessTokenExpiry: hasExpiry,
		uploadCooldownUntil:  ChatGPTWebUploadCooldownUntil(auth),
	}
}

// supportedModelSetForAuth snapshots the registry models currently registered for an auth.
func supportedModelSetForAuth(authID string) map[string]struct{} {
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return nil
	}
	models := registry.GetGlobalRegistry().GetModelsForClient(authID)
	if len(models) == 0 {
		return nil
	}
	set := make(map[string]struct{}, len(models))
	for _, model := range models {
		if model == nil {
			continue
		}
		modelKey := canonicalModelKey(model.ID)
		if modelKey == "" {
			continue
		}
		set[modelKey] = struct{}{}
	}
	return set
}

// upsertAuthLocked updates every existing model shard that can reference the auth metadata.
func (p *providerScheduler) upsertAuthLocked(meta *scheduledAuthMeta, now time.Time) {
	if p == nil || meta == nil || meta.auth == nil {
		return
	}
	added := p.auths[meta.auth.ID] == nil
	p.auths[meta.auth.ID] = meta
	for _, shard := range p.modelShards {
		if shard == nil {
			continue
		}
		if !meta.supportsModel(shard.modelKey) {
			if (added || shard.entries[meta.auth.ID] != nil) && shard.sessionCatalogVersion != 0 && registry.GetGlobalRegistry().ClientSupportsModel(meta.auth.ID, shard.modelKey) {
				shard.sessionCatalogVersion = 0
			}
			shard.removeEntryLocked(meta.auth.ID)
			continue
		}
		shard.upsertEntryLocked(meta, now)
	}
}

// removeAuthLocked removes an auth from all model shards owned by the provider scheduler.
func (p *providerScheduler) removeAuthLocked(authID string) {
	if p == nil || authID == "" {
		return
	}
	delete(p.auths, authID)
	for _, shard := range p.modelShards {
		if shard != nil {
			shard.removeEntryLocked(authID)
		}
	}
}

// ensureModelLocked returns the shard for modelKey, building it lazily from provider auths.
func (p *providerScheduler) ensureModelLocked(modelKey string, now time.Time, upload ...bool) *modelScheduler {
	if p == nil {
		return nil
	}
	modelKey = canonicalModelKey(modelKey)
	requiresUpload := p.providerKey == "chatgpt-web" && len(upload) > 0 && upload[0]
	shardKey := modelKey
	if requiresUpload {
		shardKey = "\x00upload:" + modelKey
	}
	if shard, ok := p.modelShards[shardKey]; ok && shard != nil {
		shard.promoteExpiredLocked(now)
		return shard
	}
	shard := &modelScheduler{
		modelKey:        modelKey,
		requiresUpload:  requiresUpload,
		entries:         make(map[string]*scheduledAuth),
		readyByPriority: make(map[int]*readyBucket),
	}
	for _, meta := range p.auths {
		if meta == nil || !meta.supportsModel(modelKey) {
			continue
		}
		if entry := buildScheduledAuth(meta, modelKey, now, requiresUpload); entry != nil && entry.auth != nil {
			shard.entries[entry.auth.ID] = entry
		}
	}
	if len(shard.entries) > 0 {
		shard.rebuildIndexesLocked()
	}
	p.modelShards[shardKey] = shard
	return shard
}

// supportsModel reports whether the auth metadata currently supports modelKey.
func (m *scheduledAuthMeta) supportsModel(modelKey string) bool {
	modelKey = canonicalModelKey(modelKey)
	if modelKey == "" {
		return true
	}
	if len(m.supportedModelSet) == 0 {
		return false
	}
	_, ok := m.supportedModelSet[modelKey]
	return ok
}

// upsertEntryLocked updates or inserts one auth entry and rebuilds indexes when ordering changes.
func (m *modelScheduler) upsertEntryLocked(meta *scheduledAuthMeta, now time.Time) {
	if m == nil || meta == nil || meta.auth == nil {
		return
	}
	entry, ok := m.entries[meta.auth.ID]
	if !ok || entry == nil {
		entry = &scheduledAuth{}
		m.entries[meta.auth.ID] = entry
	}
	previous := *entry
	previousState := entry.state
	previousNextRetryAt := entry.nextRetryAt
	previousPriority := 0
	previousWebsocketEnabled := false
	var previousExpiry time.Time
	previousHasExpiry := false
	if entry.meta != nil {
		previousPriority = entry.meta.priority
		previousWebsocketEnabled = entry.meta.websocketEnabled
		previousExpiry = entry.meta.accessTokenExpiresAt
		previousHasExpiry = entry.meta.hasAccessTokenExpiry
	}

	entry.applyMeta(meta, m.modelKey, now, m.requiresUpload)

	stableOrder := ok && previousPriority == meta.priority && previousWebsocketEnabled == meta.websocketEnabled && sameFillRank(previous.auth, entry.auth)
	if stableOrder && previousState == entry.state && previousNextRetryAt.Equal(entry.nextRetryAt) {
		if bucket := m.readyByPriority[meta.priority]; bucket != nil {
			bucket.all.invalidateRequestLimit(meta.auth.ID)
			bucket.ws.invalidateRequestLimit(meta.auth.ID)
			bucket.fill.invalidateRequestLimit(meta.auth.ID)
			bucket.fillWS.invalidateRequestLimit(meta.auth.ID)
		}
		if previousHasExpiry != meta.hasAccessTokenExpiry || !previousExpiry.Equal(meta.accessTokenExpiresAt) {
			m.updateTokenExpiryLocked(entry)
		}
		return
	}
	if stableOrder && m.updateTimedBlockLocked(previous, entry) {
		return
	}
	m.rebuildIndexesLocked()
}

func buildScheduledAuth(meta *scheduledAuthMeta, modelKey string, now time.Time, upload ...bool) *scheduledAuth {
	if meta == nil || meta.auth == nil {
		return nil
	}
	entry := &scheduledAuth{}
	entry.applyMeta(meta, modelKey, now, len(upload) > 0 && upload[0])
	return entry
}

func (e *scheduledAuth) applyMeta(meta *scheduledAuthMeta, modelKey string, now time.Time, upload ...bool) {
	if e == nil || meta == nil || meta.auth == nil {
		return
	}
	e.meta = meta
	e.auth = meta.auth
	e.nextRetryAt = time.Time{}
	blocked, reason, next := isAuthBlockedForModelWithExpiry(meta.auth, modelKey, now, meta.accessTokenExpiresAt, meta.hasAccessTokenExpiry)
	if len(upload) > 0 && upload[0] {
		blocked, reason, next = withChatGPTWebUploadBlock(blocked, reason, next, meta.uploadCooldownUntil, now)
	}
	switch {
	case !blocked:
		e.state = scheduledStateReady
	case reason == blockReasonCooldown:
		e.state = scheduledStateCooldown
		e.nextRetryAt = next
	case reason == blockReasonDisabled:
		e.state = scheduledStateDisabled
	default:
		e.state = scheduledStateBlocked
		e.nextRetryAt = next
	}
}

// removeEntryLocked deletes one auth entry and rebuilds the shard indexes if needed.
func (m *modelScheduler) removeEntryLocked(authID string) {
	if m == nil || authID == "" {
		return
	}
	if _, ok := m.entries[authID]; !ok {
		return
	}
	delete(m.entries, authID)
	m.rebuildIndexesLocked()
}

// promoteExpiredLocked checks only due tokens and cooldowns. With no due work,
// expiry maintenance is constant time regardless of the credential count.
func (m *modelScheduler) promoteExpiredLocked(now time.Time) {
	if m == nil {
		return
	}
	changed := false
	for len(m.expiring) > 0 && !m.expiring[0].meta.accessTokenExpiresAt.After(now) {
		entry := heap.Pop(&m.expiring).(*scheduledAuth)
		entry.state = scheduledStateBlocked
		entry.nextRetryAt = time.Time{}
		changed = true
	}
	// One timer firing is the common case. Keep batch expiry on one
	// rebuild rather than repeatedly shifting an entire tier.
	if !changed && len(m.blocked) > 0 && blockDue(m.blocked[0], now) &&
		(len(m.blocked) == 1 || !blockDue(m.blocked[1], now)) {
		entry := m.blocked[0]
		previous := *entry
		entry.applyMeta(entry.meta, m.modelKey, now, m.requiresUpload)
		if !m.updateTimedBlockLocked(previous, entry) {
			m.rebuildIndexesLocked()
		}
		return
	}
	for _, entry := range m.blocked {
		if entry == nil || entry.auth == nil {
			continue
		}
		if entry.nextRetryAt.IsZero() || entry.nextRetryAt.After(now) {
			break
		}
		entry.applyMeta(entry.meta, m.modelKey, now, m.requiresUpload)
		changed = true
	}
	if changed {
		m.rebuildIndexesLocked()
	}
}

// pickReadyLocked selects the next ready auth from the target priority bucket for the request attempt.
func (m *modelScheduler) pickReadyLocked(preferWebsocket bool, strategyForPriority func(int) schedulerStrategy, fillFirstRangeForPriority func(int) int, fillFirstPerAuthRPMForPriority func(int) int, rpmLimiter *fillFirstMinuteLimiter, requestLimitForAuth func(*Auth) authRequestLimitPolicy, requestLimiter *authRequestWindowLimiter, selectionAttempt int, priorityPredicate func(*scheduledAuth) bool, pickPredicate func(*scheduledAuth) bool, provider, model string, groupMember ...func(*scheduledAuth) bool) (*Auth, error) {
	if m == nil {
		return nil, nil
	}
	now := time.Now()
	m.promoteExpiredLocked(now)
	priorities, restrictWebsocket := m.candidatePrioritiesAndWebsocketRestrictionLocked(preferWebsocket, priorityPredicate, pickPredicate)
	if len(priorities) == 0 {
		return nil, nil
	}
	pickFromPriorities := func(candidatePriorities []int, onlyWebsocket bool) (*Auth, bool, authRequestLimitBlock) {
		rpmLimited := false
		requestLimited := authRequestLimitBlock{}
		for _, priorityReady := range selectionPrioritiesForAttempt(candidatePriorities, selectionAttempt) {
			strategy := schedulerStrategyRoundRobin
			if strategyForPriority != nil {
				strategy = strategyForPriority(priorityReady)
			}
			fillFirstRange := 1
			if fillFirstRangeForPriority != nil {
				fillFirstRange = fillFirstRangeForPriority(priorityReady)
			}
			fillFirstPerAuthRPM := 0
			if fillFirstPerAuthRPMForPriority != nil {
				fillFirstPerAuthRPM = fillFirstPerAuthRPMForPriority(priorityReady)
			}
			picked, limited, requestBlock := m.pickReadyAtPriorityLocked(onlyWebsocket, priorityReady, strategy, fillFirstRange, fillFirstPerAuthRPM, rpmLimiter, requestLimitForAuth, requestLimiter, priorityPredicate, pickPredicate, groupMember...)
			if picked != nil {
				return picked, false, authRequestLimitBlock{}
			}
			rpmLimited = rpmLimited || limited
			requestLimited = earlierAuthRequestLimitBlock(requestLimited, requestBlock)
		}
		return nil, rpmLimited, requestLimited
	}
	picked, rpmLimited, requestLimited := pickFromPriorities(priorities, restrictWebsocket)
	if picked != nil {
		return picked, nil
	}
	if restrictWebsocket && (rpmLimited || requestLimited.limited()) {
		fallbackPriorities := m.candidatePrioritiesForAllLocked(priorityPredicate)
		picked, fallbackRPMLimited, fallbackRequestLimited := pickFromPriorities(fallbackPriorities, false)
		if picked != nil {
			return picked, nil
		}
		priorities = fallbackPriorities
		restrictWebsocket = false
		rpmLimited = rpmLimited || fallbackRPMLimited
		requestLimited = earlierAuthRequestLimitBlock(requestLimited, fallbackRequestLimited)
	}
	if requestLimited.limited() {
		requestNow := requestLimiter.nowTime()
		if rpmLimited {
			rpmRetryAfter := fillFirstRPMRetryAfterAt(rpmLimiter, requestNow)
			if rpmRetryAfter < requestLimited.resetIn {
				if earliest := m.blockedEarliestForAttemptLocked(restrictWebsocket, priorities, selectionAttempt, pickPredicate); cooldownBeforeRPMReset(earliest, rpmRetryAfter, requestNow) {
					return nil, WithStoredAuthFailure(newModelCooldownErrorUntil(model, provider, earliest, requestNow), m.candidateFailuresLocked(restrictWebsocket, selectionPrioritiesForAttempt(priorities, selectionAttempt), pickPredicate).latest())
				}
				return nil, newAuthRPMLimitedError(rpmRetryAfter, priorities...)
			}
		}
		if earliest := m.blockedEarliestForAttemptLocked(restrictWebsocket, priorities, selectionAttempt, pickPredicate); cooldownBeforeRPMReset(earliest, requestLimited.resetIn, requestNow) {
			return nil, WithStoredAuthFailure(newModelCooldownErrorUntil(model, provider, earliest, requestNow), m.candidateFailuresLocked(restrictWebsocket, selectionPrioritiesForAttempt(priorities, selectionAttempt), pickPredicate).latest())
		}
		return nil, newAuthRequestLimitedError(requestLimited)
	}
	if rpmLimited {
		rpmNow := fillFirstLimiterNow(rpmLimiter)
		rpmRetryAfter := fillFirstRPMRetryAfterAt(rpmLimiter, rpmNow)
		if earliest := m.blockedEarliestForAttemptLocked(restrictWebsocket, priorities, selectionAttempt, pickPredicate); cooldownBeforeRPMReset(earliest, rpmRetryAfter, rpmNow) {
			return nil, WithStoredAuthFailure(newModelCooldownErrorUntil(model, provider, earliest, rpmNow), m.candidateFailuresLocked(restrictWebsocket, selectionPrioritiesForAttempt(priorities, selectionAttempt), pickPredicate).latest())
		}
		return nil, newAuthRPMLimitedError(rpmRetryAfter, priorities...)
	}
	return nil, nil
}

func (m *modelScheduler) readyPrioritiesLocked(preferWebsocket bool, predicate func(*scheduledAuth) bool) []int {
	if m == nil {
		return nil
	}
	if preferWebsocket {
		priorities := make([]int, 0, len(m.priorityOrder))
		// When downstream is websocket and Codex supports websocket transport, prefer websocket-enabled
		// credentials even if they are in a lower priority tier than HTTP-only credentials.
		for _, priority := range m.priorityOrder {
			bucket := m.readyByPriority[priority]
			if bucket == nil {
				continue
			}
			if bucket.ws.pickFirst(predicate) != nil {
				priorities = append(priorities, priority)
			}
		}
		if len(priorities) > 0 {
			return priorities
		}
	}
	priorities := make([]int, 0, len(m.priorityOrder))
	for _, priority := range m.priorityOrder {
		bucket := m.readyByPriority[priority]
		if bucket == nil {
			continue
		}
		if bucket.all.pickFirst(predicate) != nil {
			priorities = append(priorities, priority)
		}
	}
	return priorities
}

func (m *modelScheduler) candidatePrioritiesLocked(preferWebsocket bool, predicate func(*scheduledAuth) bool) []int {
	priorities, _ := m.candidatePrioritiesAndWebsocketRestrictionLocked(preferWebsocket, predicate, predicate)
	return priorities
}

func (m *modelScheduler) candidatePrioritiesAndWebsocketRestrictionLocked(preferWebsocket bool, priorityPredicate func(*scheduledAuth) bool, pickPredicate func(*scheduledAuth) bool) ([]int, bool) {
	if m == nil {
		return nil, false
	}
	if preferWebsocket {
		if readyPriorities := m.readyWebsocketPrioritiesLocked(pickPredicate); len(readyPriorities) > 0 {
			priorities := m.candidatePrioritiesForWebsocketLocked(pickPredicate)
			if len(priorities) > 0 {
				return priorities, true
			}
		}
	}
	return m.candidatePrioritiesForAllLocked(priorityPredicate), false
}

func (m *modelScheduler) readyWebsocketPrioritiesLocked(predicate func(*scheduledAuth) bool) []int {
	if m == nil {
		return nil
	}
	prioritySet := make(map[int]struct{})
	for priority, bucket := range m.readyByPriority {
		if bucket != nil && bucket.ws.pickFirst(predicate) != nil {
			prioritySet[priority] = struct{}{}
		}
	}
	return sortedPrioritySet(prioritySet)
}

func (m *modelScheduler) candidatePrioritiesForWebsocketLocked(predicate func(*scheduledAuth) bool) []int {
	return m.candidatePrioritiesFromIndexesLocked(true, predicate)
}

func (m *modelScheduler) candidatePrioritiesForAllLocked(predicate func(*scheduledAuth) bool) []int {
	return m.candidatePrioritiesFromIndexesLocked(false, predicate)
}

func (m *modelScheduler) candidatePrioritiesFromIndexesLocked(websocket bool, predicate func(*scheduledAuth) bool) []int {
	prioritySet := make(map[int]struct{})
	for priority, bucket := range m.readyByPriority {
		if bucket == nil {
			continue
		}
		view := &bucket.all
		if websocket {
			view = &bucket.ws
		}
		if view.pickFirst(predicate) != nil {
			prioritySet[priority] = struct{}{}
		}
	}
	// Timed blocks still define retry tiers, but permanent/expired blocks at
	// the end of this sorted queue cannot contribute any candidate priority.
	if m.requiresUpload {
		// Reuse the capability index instead of walking a large upload-limited
		// pool when an eligible credential already exists at that priority.
		for priority, entries := range m.uploadBlockedByPriority {
			if _, found := prioritySet[priority]; found {
				continue
			}
			for _, entry := range entries {
				if websocket && !entry.meta.websocketEnabled {
					continue
				}
				if entryCandidateForPriority(entry, predicate) {
					prioritySet[priority] = struct{}{}
					break
				}
			}
		}
		return sortedPrioritySet(prioritySet)
	}
	for _, entry := range m.blocked {
		if entry.nextRetryAt.IsZero() {
			break
		}
		if _, found := prioritySet[entry.meta.priority]; found || websocket && !entry.meta.websocketEnabled {
			continue
		}
		if !entryCandidateForPriority(entry, predicate) {
			continue
		}
		prioritySet[entry.meta.priority] = struct{}{}
	}
	return sortedPrioritySet(prioritySet)
}

func entryCandidateForPriority(entry *scheduledAuth, predicate func(*scheduledAuth) bool) bool {
	if entry == nil || entry.auth == nil || entry.meta == nil {
		return false
	}
	if predicate != nil && !predicate(entry) {
		return false
	}
	switch entry.state {
	case scheduledStateReady:
		return true
	case scheduledStateCooldown, scheduledStateBlocked:
		return !entry.nextRetryAt.IsZero()
	default:
		return false
	}
}

func sortedPrioritySet(prioritySet map[int]struct{}) []int {
	if len(prioritySet) == 0 {
		return nil
	}
	priorities := make([]int, 0, len(prioritySet))
	for priority := range prioritySet {
		priorities = append(priorities, priority)
	}
	sort.Slice(priorities, func(i, j int) bool {
		return priorities[i] > priorities[j]
	})
	return priorities
}

// pickReadyAtPriorityLocked selects the next ready auth from a specific priority bucket.
// The caller must ensure expired entries are already promoted when needed.
func (m *modelScheduler) pickReadyAtPriorityLocked(preferWebsocket bool, priority int, strategy schedulerStrategy, fillFirstRange int, fillFirstPerAuthRPM int, rpmLimiter *fillFirstMinuteLimiter, requestLimitForAuth func(*Auth) authRequestLimitPolicy, requestLimiter *authRequestWindowLimiter, membershipPredicate func(*scheduledAuth) bool, pickPredicate func(*scheduledAuth) bool, groupMember ...func(*scheduledAuth) bool) (*Auth, bool, authRequestLimitBlock) {
	if m == nil {
		return nil, false, authRequestLimitBlock{}
	}
	if strategy == schedulerStrategyFillFirst &&
		(normalizeFillFirstRangeValue(fillFirstRange) > 1 ||
			normalizeFillFirstPerAuthRPMValue(fillFirstPerAuthRPM) > 0) {
		return m.pickFillFirstAtPriorityLocked(preferWebsocket, priority, fillFirstRange, fillFirstPerAuthRPM, rpmLimiter, requestLimitForAuth, requestLimiter, membershipPredicate, pickPredicate, groupMember...)
	}
	bucket := m.readyByPriority[priority]
	if bucket == nil {
		return nil, false, authRequestLimitBlock{}
	}
	view := &bucket.all
	if preferWebsocket {
		view = &bucket.ws
	}
	if strategy == schedulerStrategyFillFirst {
		view = &bucket.fill
		if preferWebsocket {
			view = &bucket.fillWS
		}
	}
	picked, requestBlock := view.pickWithRequestLimit(strategy, pickPredicate, requestLimitForAuth, requestLimiter)
	if picked == nil || picked.auth == nil {
		return nil, false, requestBlock
	}
	return picked.auth, false, authRequestLimitBlock{}
}

func (m *modelScheduler) pickFillFirstAtPriorityLocked(preferWebsocket bool, priority int, fillFirstRange int, fillFirstPerAuthRPM int, rpmLimiter *fillFirstMinuteLimiter, requestLimitForAuth func(*Auth) authRequestLimitPolicy, requestLimiter *authRequestWindowLimiter, membershipPredicate func(*scheduledAuth) bool, pickPredicate func(*scheduledAuth) bool, groupMember ...func(*scheduledAuth) bool) (*Auth, bool, authRequestLimitBlock) {
	if m == nil {
		return nil, false, authRequestLimitBlock{}
	}
	var capacityView *readyView
	if bucket := m.readyByPriority[priority]; bucket != nil {
		capacityView = &bucket.fill
		if preferWebsocket {
			capacityView = &bucket.fillWS
		}
		if capacityView.limited != nil {
			index := capacityView.requestLimitIndex(requestLimiter, requestLimiter.nowTime())
			if len(index.available) == 0 {
				return nil, false, index.earliestBlock(pickPredicate, requestLimiter.nowTime())
			}
		}
	}
	if capacityView != nil && normalizeFillFirstRangeValue(fillFirstRange) == 1 && normalizeFillFirstPerAuthRPMValue(fillFirstPerAuthRPM) == 0 {
		entry, block := capacityView.pickWithRequestLimit(schedulerStrategyFillFirst, pickPredicate, requestLimitForAuth, requestLimiter)
		if entry != nil {
			return entry.auth, false, authRequestLimitBlock{}
		}
		return nil, false, block
	}
	a, _, rpmLimited, block := pickOrderedFillGroup([]string{""}, []*modelScheduler{m}, priority, preferWebsocket, fillFirstRange, fillFirstPerAuthRPM, rpmLimiter, requestLimitForAuth, requestLimiter, membershipPredicate, pickPredicate, groupMember...)
	return a, rpmLimited, block
}

func (m *modelScheduler) readyCountAtPriorityLocked(preferWebsocket bool, priority int, predicate func(*scheduledAuth) bool) int {
	if m == nil {
		return 0
	}
	bucket := m.readyByPriority[priority]
	if bucket == nil {
		return 0
	}
	view := &bucket.all
	if preferWebsocket {
		view = &bucket.ws
	}
	count := 0
	for _, entry := range view.flat {
		if predicate == nil || predicate(entry) {
			count++
		}
	}
	return count
}

func (m *modelScheduler) readyEntriesAtPriorityLocked(preferWebsocket bool, priority int, predicate func(*scheduledAuth) bool) ([]*scheduledAuth, authRequestLimitBlock) {
	if m == nil {
		return nil, authRequestLimitBlock{}
	}
	bucket := m.readyByPriority[priority]
	if bucket == nil {
		return nil, authRequestLimitBlock{}
	}
	view := &bucket.all
	if preferWebsocket {
		view = &bucket.ws
	}
	eligible := view.flat
	var blocked authRequestLimitBlock
	if view.limited != nil {
		now := view.limited.limiter.nowTime()
		index := view.requestLimitIndex(view.limited.limiter, now)
		eligible = index.available
		blocked = index.earliestBlock(predicate, now)
	}
	out := make([]*scheduledAuth, 0, len(eligible))
	for _, entry := range eligible {
		if predicate != nil && !predicate(entry) {
			continue
		}
		out = append(out, entry)
	}
	return out, blocked
}

// unavailableErrorLocked returns the correct unavailable or cooldown error for the shard.
func (m *modelScheduler) unavailableErrorLocked(provider, model string, predicate func(*scheduledAuth) bool) error {
	now := time.Now()
	total, cooldownCount, earliest := m.availabilitySummaryLocked(predicate)
	if total == 0 {
		return &Error{Code: "auth_not_found", Message: "no auth available"}
	}
	failures := m.candidateFailuresLocked(false, nil, predicate)
	if cooldownCount == total && !earliest.IsZero() {
		providerForError := provider
		if providerForError == "mixed" {
			providerForError = ""
		}
		resetIn := earliest.Sub(now)
		if resetIn < 0 {
			resetIn = 0
		}
		return WithStoredAuthFailure(newModelCooldownError(model, providerForError, resetIn), failures.latest())
	}
	return WithStoredAuthFailure(&Error{Code: "auth_unavailable", Message: "no auth available"}, failures.latest())
}

func (m *modelScheduler) unavailableErrorForAttemptLocked(provider, model string, preferWebsocket bool, selectionAttempt int, priorityPredicate func(*scheduledAuth) bool, pickPredicate func(*scheduledAuth) bool) error {
	now := time.Now()
	priorities, restrictWebsocket := m.candidatePrioritiesAndWebsocketRestrictionLocked(preferWebsocket, priorityPredicate, pickPredicate)
	if len(priorities) == 0 {
		return m.unavailableErrorLocked(provider, model, pickPredicate)
	}
	failures := m.candidateFailuresLocked(restrictWebsocket, selectionPrioritiesForAttempt(priorities, selectionAttempt), pickPredicate)
	earliest := m.blockedEarliestForAttemptLocked(restrictWebsocket, priorities, selectionAttempt, pickPredicate)
	if !earliest.IsZero() {
		return WithStoredAuthFailure(newModelCooldownErrorUntil(model, provider, earliest, now), failures.latest())
	}
	return WithStoredAuthFailure(&Error{Code: "auth_unavailable", Message: "no auth available"}, failures.latest())
}

func (m *modelScheduler) blockedEarliestForAttemptLocked(preferWebsocket bool, priorities []int, selectionAttempt int, predicate func(*scheduledAuth) bool) time.Time {
	var earliest time.Time
	for _, priority := range selectionPrioritiesForAttempt(priorities, selectionAttempt) {
		if next, okNext := m.blockedEarliestAtPriorityLocked(preferWebsocket, priority, predicate); okNext && (earliest.IsZero() || next.Before(earliest)) {
			earliest = next
		}
	}
	return earliest
}

func (m *modelScheduler) blockedEarliestAtPriorityLocked(preferWebsocket bool, priority int, predicate func(*scheduledAuth) bool) (time.Time, bool) {
	if m == nil {
		return time.Time{}, false
	}
	// The blocked queue is already ordered by retry time with permanent
	// exclusions last. Ready credentials cannot contribute a recovery time.
	for _, entry := range m.blocked {
		if entry == nil || entry.auth == nil || entry.meta == nil {
			continue
		}
		if entry.nextRetryAt.IsZero() {
			break
		}
		if entry.meta.priority != priority {
			continue
		}
		if preferWebsocket && !entry.meta.websocketEnabled {
			continue
		}
		if predicate != nil && !predicate(entry) {
			continue
		}
		if entry.state != scheduledStateCooldown && entry.state != scheduledStateBlocked {
			continue
		}
		return entry.nextRetryAt, true
	}
	return time.Time{}, false
}

// availabilitySummaryLocked summarizes total candidates, cooldown count, and earliest retry time.
func (m *modelScheduler) availabilitySummaryLocked(predicate func(*scheduledAuth) bool) (int, int, time.Time) {
	if m == nil {
		return 0, 0, time.Time{}
	}
	total := 0
	cooldownCount := 0
	earliest := time.Time{}
	for _, entry := range m.entries {
		if predicate != nil && !predicate(entry) {
			continue
		}
		total++
		if entry == nil || entry.auth == nil {
			continue
		}
		if entry.state != scheduledStateCooldown {
			continue
		}
		cooldownCount++
		if !entry.nextRetryAt.IsZero() && (earliest.IsZero() || entry.nextRetryAt.Before(earliest)) {
			earliest = entry.nextRetryAt
		}
	}
	return total, cooldownCount, earliest
}

// rebuildIndexesLocked reconstructs ready and blocked views from the current entry map.
func (m *modelScheduler) rebuildIndexesLocked() {
	cursorStates := make(map[int]readyBucketCursorState, len(m.readyByPriority))
	for priority, bucket := range m.readyByPriority {
		if bucket == nil {
			continue
		}
		cursorStates[priority] = readyBucketCursorState{
			all: snapshotReadyViewCursors(bucket.all),
			ws:  snapshotReadyViewCursors(bucket.ws),
		}
	}

	m.readyByPriority = make(map[int]*readyBucket)
	m.priorityOrder = m.priorityOrder[:0]
	m.blocked = m.blocked[:0]
	clear(m.expiring)
	m.expiring = m.expiring[:0]
	priorityBuckets := make(map[int][]*scheduledAuth)
	m.fillMembers = make(map[int][]*scheduledAuth)
	m.fillMembersWS = make(map[int][]*scheduledAuth)
	for _, entry := range m.entries {
		if entry == nil || entry.auth == nil {
			continue
		}
		if entryCandidateForPriority(entry, nil) {
			m.fillMembers[entry.meta.priority] = append(m.fillMembers[entry.meta.priority], entry)
		}
		entry.expiryIndex = -1
		switch entry.state {
		case scheduledStateReady:
			if entry.meta.hasAccessTokenExpiry {
				entry.expiryIndex = len(m.expiring)
				m.expiring = append(m.expiring, entry)
			}
			priority := entry.meta.priority
			priorityBuckets[priority] = append(priorityBuckets[priority], entry)
		case scheduledStateCooldown, scheduledStateBlocked:
			m.blocked = append(m.blocked, entry)
		}
	}
	for priority, entries := range m.fillMembers {
		sort.Slice(entries, func(i, j int) bool { return fillOrderLess(entries[i].auth, entries[j].auth) })
		for _, entry := range entries {
			if entry.meta.websocketEnabled {
				m.fillMembersWS[priority] = append(m.fillMembersWS[priority], entry)
			}
		}
	}
	heap.Init(&m.expiring)
	for priority, entries := range priorityBuckets {
		sort.Slice(entries, func(i, j int) bool {
			return entries[i].auth.ID < entries[j].auth.ID
		})
		bucket := buildReadyBucket(entries)
		if cursorState, ok := cursorStates[priority]; ok && bucket != nil {
			restoreReadyViewCursors(&bucket.all, cursorState.all)
			restoreReadyViewCursors(&bucket.ws, cursorState.ws)
		}
		m.readyByPriority[priority] = bucket
		m.priorityOrder = append(m.priorityOrder, priority)
	}
	sort.Slice(m.priorityOrder, func(i, j int) bool {
		return m.priorityOrder[i] > m.priorityOrder[j]
	})
	sort.Slice(m.blocked, func(i, j int) bool { return cooldownBefore(m.blocked[i], m.blocked[j]) })
	if m.requiresUpload {
		m.uploadBlockedByPriority = make(map[int][]*scheduledAuth)
		for _, entry := range m.blocked {
			if entry.nextRetryAt.IsZero() {
				break
			}
			priority := entry.meta.priority
			m.uploadBlockedByPriority[priority] = append(m.uploadBlockedByPriority[priority], entry)
		}
	}
}

// buildReadyBucket prepares the general and websocket-only ready views for one priority bucket.
func buildReadyBucket(entries []*scheduledAuth) *readyBucket {
	bucket := &readyBucket{}
	bucket.all = buildReadyView(entries)
	wsEntries := make([]*scheduledAuth, 0, len(entries))
	for _, entry := range entries {
		if entry != nil && entry.meta != nil && entry.meta.websocketEnabled {
			wsEntries = append(wsEntries, entry)
		}
	}
	bucket.ws = buildReadyView(wsEntries)
	fill := append([]*scheduledAuth(nil), entries...)
	sort.Slice(fill, func(i, j int) bool { return fillOrderLess(fill[i].auth, fill[j].auth) })
	bucket.fill = buildReadyView(fill)
	fillWS := append([]*scheduledAuth(nil), wsEntries...)
	sort.Slice(fillWS, func(i, j int) bool { return fillOrderLess(fillWS[i].auth, fillWS[j].auth) })
	bucket.fillWS = buildReadyView(fillWS)
	return bucket
}

// buildReadyView creates a flat selection view.
func buildReadyView(entries []*scheduledAuth) readyView {
	return readyView{flat: append([]*scheduledAuth(nil), entries...)}
}

// pickFirst returns the first ready entry that satisfies predicate without advancing cursors.
func (v *readyView) pickFirst(predicate func(*scheduledAuth) bool) *scheduledAuth {
	for _, entry := range v.flat {
		if predicate == nil || predicate(entry) {
			return entry
		}
	}
	return nil
}

// pickRoundRobin returns the next ready entry using flat round-robin traversal.
func (v *readyView) pickRoundRobin(predicate func(*scheduledAuth) bool) *scheduledAuth {
	if len(v.flat) == 0 {
		return nil
	}
	start := v.successorIndex()
	for offset := 0; offset < len(v.flat); offset++ {
		index := (start + offset) % len(v.flat)
		entry := v.flat[index]
		if predicate != nil && !predicate(entry) {
			continue
		}
		v.lastPicked, v.lastPosition = entry.auth.ID, index
		return entry
	}
	return nil
}

// Positions are only a hint. After a rebuild, a cooldown edit or an explicit
// selection the previous ID still determines the correct successor.
func (v *readyView) successorIndex() int {
	if v.lastPicked != "" && v.lastPosition >= 0 && v.lastPosition < len(v.flat) && v.flat[v.lastPosition].auth.ID == v.lastPicked {
		return (v.lastPosition + 1) % len(v.flat)
	}
	return scheduledSuccessorIndex(v.flat, v.lastPicked)
}

func scheduledSuccessorIndex(entries []*scheduledAuth, lastID string) int {
	if lastID == "" {
		return 0
	}
	index := sort.Search(len(entries), func(i int) bool { return entries[i].auth.ID > lastID })
	if index == len(entries) {
		return 0
	}
	return index
}

func (v *readyView) pickRandom(predicate func(*scheduledAuth) bool) *scheduledAuth {
	if len(v.flat) == 0 {
		return nil
	}
	candidates := make([]*scheduledAuth, 0, len(v.flat))
	for _, entry := range v.flat {
		if predicate != nil && !predicate(entry) {
			continue
		}
		candidates = append(candidates, entry)
	}
	if len(candidates) == 0 {
		return nil
	}
	return candidates[rand.IntN(len(candidates))]
}

func (v *readyView) pickWithRequestLimit(strategy schedulerStrategy, predicate func(*scheduledAuth) bool, requestLimitForAuth func(*Auth) authRequestLimitPolicy, limiter *authRequestWindowLimiter) (*scheduledAuth, authRequestLimitBlock) {
	if v == nil || len(v.flat) == 0 {
		return nil, authRequestLimitBlock{}
	}
	started := time.Now()
	now := started
	if limiter != nil && limiter.now != nil {
		now = limiter.now()
	}
	defer observeSelectionTime(&selectionRuntime.candidateNanos, started)
	requestLimited := authRequestLimitBlock{}
	var index *requestLimitReadyIndex
	if v.limited != nil {
		index = v.requestLimitIndex(limiter, now)
	}
	if index != nil && len(index.available) == 0 {
		return nil, index.earliestBlock(predicate, now)
	}
	tryEntry := func(entry *scheduledAuth) bool {
		selectionRuntime.candidates.Add(1)
		if entry == nil || entry.auth == nil || (predicate != nil && !predicate(entry)) {
			return false
		}
		policy := authRequestLimitPolicy{}
		if requestLimitForAuth != nil {
			policy = requestLimitForAuth(entry.auth)
		}
		acquired, block, exhaustedUntil := limiter.tryAcquireIndexedAt(entry.auth.ID, policy, now)
		if !acquired {
			requestLimited = earlierAuthRequestLimitBlock(requestLimited, block)
			if block.limited() {
				if index == nil {
					index = v.requestLimitIndex(limiter, now)
				}
				index.exclude(entry, block, now)
			}
		} else if !exhaustedUntil.IsZero() {
			if index == nil {
				index = v.requestLimitIndex(limiter, now)
			}
			index.exclude(entry, limiter.requestBlock(entry.auth.ID, policy, exhaustedUntil.Sub(now)), now)
		}
		return acquired
	}
	switch strategy {
	case schedulerStrategyWeightedRoundRobin:
		if picked := v.pickWeightedCandidate(index, predicate, tryEntry); picked != nil {
			return picked, authRequestLimitBlock{}
		}
	case schedulerStrategyFillFirst:
		for position := 0; position < len(v.flat); {
			if index != nil {
				position = index.nextOrdered(position, false)
				if position < 0 {
					break
				}
			}
			entry := v.flat[position]
			position++
			if tryEntry(entry) {
				return entry, authRequestLimitBlock{}
			}
		}
	case schedulerStrategyRandom:
		// Rejection sampling stays uniform and avoids copying a large ready
		// pool for the common case. The bounded fallback handles sparse pools.
		for attemptsWithoutExclusion := 0; attemptsWithoutExclusion < 8; {
			available := v.flat
			if index != nil {
				available = index.available
			}
			if len(available) == 0 {
				break
			}
			entry := available[rand.IntN(len(available))]
			if tryEntry(entry) {
				return entry, authRequestLimitBlock{}
			}
			// An authoritative exclusion makes progress without copying the
			// remaining pool. Only request-local rejection needs a fallback.
			if index == nil || len(index.available) >= len(available) {
				attemptsWithoutExclusion++
			}
		}
		available := v.flat
		if index != nil {
			available = index.available
		}
		candidates := make([]*scheduledAuth, 0, len(available))
		for _, entry := range available {
			if entry != nil && entry.auth != nil && (predicate == nil || predicate(entry)) {
				candidates = append(candidates, entry)
			}
		}
		for len(candidates) > 0 {
			index := rand.IntN(len(candidates))
			entry := candidates[index]
			if tryEntry(entry) {
				return entry, authRequestLimitBlock{}
			}
			candidates[index] = candidates[len(candidates)-1]
			candidates = candidates[:len(candidates)-1]
		}
		requestLimited = earlierAuthRequestLimitBlock(requestLimited, index.earliestBlock(predicate, now))
	default:
		start := v.successorIndex()
		count := len(v.flat)
		if index != nil {
			count = len(index.available)
		}
		for attempt, position := 0, start; attempt < count; attempt++ {
			if index != nil {
				position = index.nextOrdered(position, true)
				if position < 0 {
					break
				}
			}
			entry := v.flat[position]
			if tryEntry(entry) {
				v.lastPicked, v.lastPosition = entry.auth.ID, position
				return entry, authRequestLimitBlock{}
			}
			position = (position + 1) % len(v.flat)
		}
	}
	return nil, earlierAuthRequestLimitBlock(requestLimited, index.earliestBlock(predicate, now))
}

// Equal scores use ID order even when capacity changes have swapped available
// entries. Only sort the private candidate slice, preserving index positions.
func orderWeightedCandidates(candidates []*Auth) {
	byID := func(a, b *Auth) int { return strings.Compare(a.ID, b.ID) }
	if !slices.IsSortedFunc(candidates, byID) {
		slices.SortFunc(candidates, byID)
	}
}

// Keep weighted candidate construction off the stack of the common selectors.
func (v *readyView) pickWeightedCandidate(index *requestLimitReadyIndex, predicate func(*scheduledAuth) bool, tryEntry func(*scheduledAuth) bool) *scheduledAuth {
	eligible := v.flat
	if index != nil {
		eligible = index.available
	}
	candidates := make([]*Auth, 0, len(eligible))
	entries := make(map[string]*scheduledAuth, len(eligible))
	for _, entry := range eligible {
		if entry != nil && entry.auth != nil && authWeight(entry.auth) > 0 && (predicate == nil || predicate(entry)) {
			candidates = append(candidates, entry.auth)
			entries[entry.auth.ID] = entry
		}
	}
	if index != nil {
		orderWeightedCandidates(candidates)
	}
	if picked := v.weighted.pickAccepted(candidates, func(candidate *Auth) bool { return tryEntry(entries[candidate.ID]) }); picked != nil {
		return entries[picked.ID]
	}
	return nil
}
