package auth

import (
	"encoding/json"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/admission"
	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

type authRequestLimitPolicy struct {
	checkBusyFirst bool
	debit          *weightedDebit
	concurrency    int
	priority       int
	limit          int
	windowMinutes  int
	generation     uint64
	requestSlot    *cliproxyexecutor.AuthRequestSlot
}

func normalizeAuthRequestLimitPolicy(policy authRequestLimitPolicy) authRequestLimitPolicy {
	policy.limit = internalconfig.NormalizePerAuthRequestLimit(policy.limit)
	policy.windowMinutes = internalconfig.NormalizePerAuthRequestWindowMinutes(policy.windowMinutes)
	return policy
}

func authRequestLimitPolicyForRouting(routing internalconfig.RoutingConfig, priority int) authRequestLimitPolicy {
	policy := authRequestLimitPolicy{
		concurrency: routing.PerAuthConcurrency, priority: priority,
		limit:         internalconfig.NormalizePerAuthRequestLimit(routing.PerAuthRequestLimit),
		windowMinutes: internalconfig.NormalizePerAuthRequestWindowMinutes(routing.PerAuthRequestWindowMinutes),
	}
	for _, override := range routing.PriorityOverrides {
		if override.Priority != priority {
			continue
		}
		if override.PerAuthConcurrency != nil {
			policy.concurrency = *override.PerAuthConcurrency
		}
		if override.PerAuthRequestLimit != nil {
			policy.limit = internalconfig.NormalizePerAuthRequestLimit(*override.PerAuthRequestLimit)
		}
		if override.PerAuthRequestWindowMinutes != nil {
			policy.windowMinutes = internalconfig.NormalizePerAuthRequestWindowMinutes(*override.PerAuthRequestWindowMinutes)
		}
		break
	}
	return normalizeAuthRequestLimitPolicy(policy)
}

func routingAuthPlanType(auth *Auth) string {
	return routingAuthPlanUsing(auth, internalconfig.NormalizeRoutingPlanType)
}

func routingAuthPlanUsing(auth *Auth, normalize func(string) string) string {
	if auth == nil {
		return ""
	}
	if auth.Attributes != nil {
		if planType := normalize(auth.Attributes["plan_type"]); planType != "" {
			return planType
		}
	}
	for _, key := range []string{"plan_type", "planType", "account_type", "accountType", "chatgpt_plan_type"} {
		if value, ok := auth.Metadata[key].(string); ok {
			if planType := normalize(value); planType != "" {
				return planType
			}
		}
	}
	return ""
}

func routingSubscriptionOverrideMatches(override internalconfig.RoutingSubscriptionOverride, auth *Auth, planType string) bool {
	if auth == nil || len(override.PlanTypes) == 0 && len(override.Providers) == 0 && len(override.Credentials) == 0 {
		return false
	}
	if len(override.Credentials) > 0 && !slices.ContainsFunc(override.Credentials, func(value string) bool {
		value = strings.TrimSpace(value)
		return value != "" && (value == auth.ID || value == auth.Index || value == auth.FileName)
	}) {
		return false
	}
	planMatched := len(override.PlanTypes) == 0
	for _, candidate := range override.PlanTypes {
		if internalconfig.NormalizeRoutingPlanType(candidate) == planType {
			planMatched = true
			break
		}
	}
	if !planMatched {
		return false
	}
	if len(override.Providers) == 0 {
		return true
	}
	provider := subscriptionProvider(auth.Provider)
	for _, candidate := range override.Providers {
		if subscriptionProvider(candidate) == provider {
			return true
		}
	}
	return false
}

// routingSubscriptionMatchIndexes handles raw configurations without a scheduler.
// Published configurations use the immutable index for the same two layers.
func routingSubscriptionMatchIndexes(overrides []internalconfig.RoutingSubscriptionOverride, auth *Auth) [2]int {
	indexes := [2]int{-1, -1}
	if len(overrides) == 0 || auth == nil {
		return indexes
	}
	planType := routingAuthPlanType(auth)
	for index, rule := range overrides {
		layer := 0
		if len(rule.Credentials) > 0 {
			layer = 1
		}
		if indexes[layer] < 0 && routingSubscriptionOverrideMatches(rule, auth, planType) {
			indexes[layer] = index
		}
		if indexes[0] >= 0 && indexes[1] >= 0 {
			break
		}
	}
	return indexes
}

// Apply the generic rule before the credential rule, regardless of their
// original positions. An omitted field inherits the preceding layer's value.
func applyRoutingSubscriptionRequestLimitPolicy(policy authRequestLimitPolicy, overrides []internalconfig.RoutingSubscriptionOverride, matches [2]int) authRequestLimitPolicy {
	for _, index := range matches {
		if index < 0 {
			continue
		}
		override := overrides[index]
		if override.PerAuthConcurrency != nil {
			policy.concurrency = *override.PerAuthConcurrency
		}
		if override.PerAuthRequestLimit != nil {
			policy.limit = internalconfig.NormalizePerAuthRequestLimit(*override.PerAuthRequestLimit)
		}
		if override.PerAuthRequestWindowMinutes != nil {
			policy.windowMinutes = internalconfig.NormalizePerAuthRequestWindowMinutes(*override.PerAuthRequestWindowMinutes)
		}
	}
	return normalizeAuthRequestLimitPolicy(policy)
}

func authRequestLimitPolicyForRoutingAuth(routing internalconfig.RoutingConfig, auth *Auth) authRequestLimitPolicy {
	priority := authPriority(auth)
	policy := authRequestLimitPolicyForRouting(routing, priority)
	for _, override := range routing.PriorityOverrides {
		if override.Priority == priority {
			matches := routingSubscriptionMatchIndexes(override.SubscriptionOverrides, auth)
			return applyRoutingSubscriptionRequestLimitPolicy(policy, override.SubscriptionOverrides, matches)
		}
	}
	return policy
}

type authRequestWindowCount struct {
	window        int64
	windowMinutes int
	limit         int
	count         int
	version       uint64
}

type authRequestWindowLimiter struct {
	selections       *selectionCounters
	traffic          *admission.Controller
	mu               sync.Mutex
	now              func() time.Time
	generation       uint64
	generationAtomic atomic.Uint64
	nextVersion      uint64
	counts           map[string]authRequestWindowCount
	changeSequence   atomic.Uint64
	changes          [requestLimitChangeHistory]requestLimitChange
}

type authRequestLimitUsage struct {
	configured    bool
	limit         int
	remaining     int
	windowMinutes int
	resetAt       time.Time
}

const (
	authRequestReservationReserved uint32 = iota
	authRequestReservationCommitted
	authRequestReservationReleased
)

type authRequestReservation struct {
	debit          *weightedDebit
	streamOwned    atomic.Bool
	entity         *admission.Entity
	priority       int
	finish         sync.Once
	limiter        *authRequestWindowLimiter
	authID         string
	generation     uint64
	window         int64
	windowMinutes  int
	limit          int
	entryVersion   uint64
	exhaustedUntil time.Time
	noOp           bool
	state          atomic.Uint32
}

func (r *authRequestReservation) Commit() bool {
	if r == nil || !r.state.CompareAndSwap(authRequestReservationReserved, authRequestReservationCommitted) {
		return false
	}
	if r.entity != nil {
		r.entity.Start(time.Now())
	}
	return true
}

func (r *authRequestReservation) Release() bool {
	if r == nil || !r.state.CompareAndSwap(authRequestReservationReserved, authRequestReservationReleased) {
		return false
	}
	defer r.Finish()
	r.debit.refund()
	if r.noOp || r.limiter == nil || r.authID == "" {
		return true
	}
	r.limiter.mu.Lock()
	defer r.limiter.mu.Unlock()

	entry, ok := r.limiter.counts[r.authID]
	if !ok || entry.window != r.window || entry.windowMinutes != r.windowMinutes || entry.version != r.entryVersion {
		return true
	}
	if entry.count >= entry.limit {
		r.limiter.changedLocked(r.authID)
	}
	if entry.count <= 1 {
		delete(r.limiter.counts, r.authID)
		return true
	}
	entry.count--
	r.limiter.counts[r.authID] = entry
	return true
}

func (r *authRequestReservation) Reserved() bool {
	return r != nil && r.state.Load() == authRequestReservationReserved
}

func (r *authRequestReservation) Committed() bool {
	return r != nil && r.state.Load() == authRequestReservationCommitted
}

func (r *authRequestReservation) Consumed() bool {
	return r != nil && !r.noOp
}

func newAuthRequestWindowLimiter() *authRequestWindowLimiter {
	l := &authRequestWindowLimiter{selections: newSelectionCounters(), generation: 1, counts: make(map[string]authRequestWindowCount)}
	l.generationAtomic.Store(1)
	return l
}

func (l *authRequestWindowLimiter) nowTime() time.Time {
	if l != nil && l.now != nil {
		return l.now()
	}
	return time.Now()
}

func authRequestWindowAt(now time.Time, windowMinutes int) (int64, time.Time) {
	windowMinutes = internalconfig.NormalizePerAuthRequestWindowMinutes(windowMinutes)
	windowSeconds := int64(windowMinutes) * int64(time.Minute/time.Second)
	if windowSeconds <= 0 {
		windowSeconds = int64(time.Minute / time.Second)
	}
	now = now.UTC()
	unixSeconds := now.Unix()
	window := unixSeconds / windowSeconds
	remainder := unixSeconds % windowSeconds
	if remainder < 0 {
		remainder += windowSeconds
		window--
	}
	resetIn := time.Duration(windowSeconds-remainder)*time.Second - time.Duration(now.Nanosecond())
	return window, now.Add(resetIn)
}

func (l *authRequestWindowLimiter) reset(generation uint64) {
	if l == nil {
		return
	}
	if generation == 0 {
		generation = 1
	}
	l.mu.Lock()
	l.generation = generation
	l.generationAtomic.Store(generation)
	l.changedLocked("")
	l.mu.Unlock()
}

func (l *authRequestWindowLimiter) remove(authID string) {
	if l == nil || authID == "" {
		return
	}
	l.mu.Lock()
	delete(l.counts, authID)
	if l.traffic != nil {
		l.traffic.Traffic.Retire("credential", authID)
	}
	l.changedLocked(authID)
	l.mu.Unlock()
}

func (l *authRequestWindowLimiter) availableAt(authID string, policy authRequestLimitPolicy, now time.Time) (bool, authRequestLimitBlock) {
	policy = normalizeAuthRequestLimitPolicy(policy)
	if l == nil || authID == "" {
		return true, authRequestLimitBlock{}
	}
	if l.traffic != nil && l.traffic.Traffic.Lookup("credential", authID).Busy(policy.concurrency) {
		return false, authRequestLimitBlock{concurrency: policy.concurrency, priority: policy.priority, resetIn: 24 * time.Hour}
	}
	var window int64
	var resetAt time.Time
	if policy.limit > 0 {
		window, resetAt = authRequestWindowAt(now, policy.windowMinutes)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if policy.generation != 0 && policy.generation != l.generation {
		return true, authRequestLimitBlock{}
	}
	if policy.limit == 0 {
		return true, authRequestLimitBlock{}
	}
	entry := l.counts[authID]
	if entry.window != window || entry.windowMinutes != policy.windowMinutes || entry.count < policy.limit {
		return true, authRequestLimitBlock{}
	}
	return false, newAuthRequestLimitBlock(policy, resetAt.Sub(now))
}

type requestWindowSample struct {
	generation uint64
	entry      authRequestWindowCount
}

func (l *authRequestWindowLimiter) sample(id string) requestWindowSample {
	if l == nil || id == "" {
		return requestWindowSample{}
	}
	l.mu.Lock()
	snapshot := requestWindowSample{generation: l.generation, entry: l.counts[id]}
	l.mu.Unlock()
	return snapshot
}

func (s requestWindowSample) usageAt(policy authRequestLimitPolicy, now time.Time) authRequestLimitUsage {
	policy = normalizeAuthRequestLimitPolicy(policy)
	usage := authRequestLimitUsage{configured: policy.limit > 0, limit: policy.limit, remaining: policy.limit, windowMinutes: policy.windowMinutes}
	if policy.limit == 0 {
		return usage
	}
	window, resetAt := authRequestWindowAt(now, policy.windowMinutes)
	usage.resetAt = resetAt
	if (policy.generation == 0 || policy.generation == s.generation) && s.entry.window == window && s.entry.windowMinutes == policy.windowMinutes {
		usage.remaining -= max(0, min(s.entry.count, policy.limit))
	}
	return usage
}

func (l *authRequestWindowLimiter) usageAt(authID string, policy authRequestLimitPolicy, now time.Time) authRequestLimitUsage {
	var snapshot requestWindowSample
	if policy.limit > 0 {
		snapshot = l.sample(authID)
	}
	return snapshot.usageAt(policy, now)
}

func (l *authRequestWindowLimiter) tryAcquireAt(authID string, policy authRequestLimitPolicy, now time.Time) (bool, authRequestLimitBlock) {
	acquired, block, _ := l.tryAcquireIndexedAt(authID, policy, now)
	return acquired, block
}

func (l *authRequestWindowLimiter) tryAcquireIndexedAt(authID string, policy authRequestLimitPolicy, now time.Time) (bool, authRequestLimitBlock, time.Time) {
	started := time.Now()
	l.counters().reservations.Add(1)
	defer observeSelectionTime(&l.counters().reservationNanos, started)
	reservation, acquired, block := l.reserveAt(authID, policy, now)
	if policy.requestSlot != nil {
		policy.requestSlot.RecordReservationDuration(time.Since(started))
	}
	if !acquired {
		return false, block, time.Time{}
	}
	if policy.requestSlot != nil {
		reservation.debit = policy.debit
		policy.requestSlot.BindCredential(reservation, authID)
		return true, authRequestLimitBlock{}, reservation.exhaustedUntil
	}
	reservation.Commit()
	return true, authRequestLimitBlock{}, reservation.exhaustedUntil
}

func (l *authRequestWindowLimiter) reserveAt(authID string, policy authRequestLimitPolicy, now time.Time) (*authRequestReservation, bool, authRequestLimitBlock) {
	policy = normalizeAuthRequestLimitPolicy(policy)
	if l == nil || authID == "" {
		return &authRequestReservation{authID: authID, noOp: true}, true, authRequestLimitBlock{}
	}
	if policy.limit == 0 {
		generation := l.generationAtomic.Load()
		if policy.generation != 0 && policy.generation != generation {
			return nil, false, authRequestLimitBlock{stalePolicy: true}
		}
		var entity *admission.Entity
		if l.traffic != nil && policy.requestSlot != nil {
			var ok bool
			entity, ok = l.traffic.Traffic.Acquire("credential", authID, policy.concurrency)
			if !ok {
				return nil, false, authRequestLimitBlock{concurrency: policy.concurrency, priority: policy.priority, resetIn: 24 * time.Hour}
			}
		}
		return &authRequestReservation{entity: entity, priority: policy.priority, limiter: l, authID: authID, generation: generation, noOp: true}, true, authRequestLimitBlock{}
	}
	var window int64
	var resetAt time.Time
	if policy.limit > 0 {
		window, resetAt = authRequestWindowAt(now, policy.windowMinutes)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if policy.generation != 0 && policy.generation != l.generation {
		return nil, false, authRequestLimitBlock{stalePolicy: true}
	}
	if l.counts == nil {
		l.counts = make(map[string]authRequestWindowCount)
	}
	entry := l.counts[authID]
	if entry.window != window || entry.windowMinutes != policy.windowMinutes {
		l.nextVersion++
		entry = authRequestWindowCount{window: window, windowMinutes: policy.windowMinutes, limit: policy.limit, version: l.nextVersion}
	}
	entry.limit = policy.limit
	if entry.count >= policy.limit {
		return nil, false, l.requestBlock(authID, policy, resetAt.Sub(now))
	}
	var entity *admission.Entity
	if l.traffic != nil && policy.requestSlot != nil {
		var ok bool
		entity, ok = l.traffic.Traffic.Acquire("credential", authID, policy.concurrency)
		if !ok {
			return nil, false, authRequestLimitBlock{concurrency: policy.concurrency, priority: policy.priority, resetIn: 24 * time.Hour}
		}
	}
	entry.count++
	l.counts[authID] = entry
	var exhaustedUntil time.Time
	if entry.count >= policy.limit {
		exhaustedUntil = resetAt
	}
	return &authRequestReservation{entity: entity, priority: policy.priority,
		limiter:        l,
		authID:         authID,
		generation:     l.generation,
		window:         window,
		windowMinutes:  policy.windowMinutes,
		limit:          policy.limit,
		entryVersion:   entry.version,
		exhaustedUntil: exhaustedUntil,
	}, true, authRequestLimitBlock{}
}

func (m *Manager) acquireAdditionalAuthRequest(auth *Auth, executor ProviderExecutor, requestSlot *cliproxyexecutor.AuthRequestSlot) error {
	if m == nil || auth == nil {
		return nil
	}
	if requestSlot != nil {
		requestSlot.FinishReservation()()
	}
	limiter := m.authRequestLimiter()
	if limiter == nil {
		return nil
	}
	for {
		policy := m.routingAuthRequestLimitPolicyForAuth(auth)
		policy.requestSlot = requestSlot
		acquired, block := limiter.tryAcquireAt(auth.ID, policy, limiter.nowTime())
		if acquired {
			commitImmediateAuthRequestReservation(executor, requestSlot)
			return nil
		}
		if block.stalePolicy {
			continue
		}
		return newAuthRequestLimitedError(block)
	}
}

func commitImmediateAuthRequestReservation(executor ProviderExecutor, requestSlot *cliproxyexecutor.AuthRequestSlot) {
	if requestSlot == nil {
		return
	}
	if deferred, ok := executor.(DeferredAuthRequestCommitter); ok && deferred.DeferAuthRequestCommitUntilUpstream() {
		return
	}
	requestSlot.CommitAtSelection()
}

type authRequestLimitBlock struct {
	concurrency   int
	priority      int
	limit         int
	windowMinutes int
	resetIn       time.Duration
	stalePolicy   bool
}

// The session selector checks concurrency before the fixed window. Preserve
// that ordering even for an exclusion cached on the last window reservation.
// Releasing the slot restores the index and reveals any remaining RPM block.
func (l *authRequestWindowLimiter) requestBlock(id string, p authRequestLimitPolicy, resetIn time.Duration) authRequestLimitBlock {
	if p.checkBusyFirst && p.concurrency > 0 && l.traffic != nil && l.traffic.Traffic.Lookup("credential", id).Busy(p.concurrency) {
		return authRequestLimitBlock{concurrency: p.concurrency, priority: p.priority, resetIn: 24 * time.Hour}
	}
	return newAuthRequestLimitBlock(p, resetIn)
}

func newAuthRequestLimitBlock(policy authRequestLimitPolicy, resetIn time.Duration) authRequestLimitBlock {
	if resetIn < 0 {
		resetIn = 0
	}
	policy = normalizeAuthRequestLimitPolicy(policy)
	return authRequestLimitBlock{priority: policy.priority, limit: policy.limit, windowMinutes: policy.windowMinutes, resetIn: resetIn}
}

func (b authRequestLimitBlock) limited() bool {
	return b.limit > 0 || b.concurrency > 0
}

func earlierAuthRequestLimitBlock(current, candidate authRequestLimitBlock) authRequestLimitBlock {
	if !candidate.limited() {
		return current
	}
	if !current.limited() || candidate.resetIn < current.resetIn {
		return candidate
	}
	return current
}

type authRequestLimitedError struct {
	authRequestLimitBlock
}

func newAuthRequestLimitedError(block authRequestLimitBlock) *authRequestLimitedError {
	return &authRequestLimitedError{authRequestLimitBlock: block}
}

func (e *authRequestLimitedError) Error() string {
	if e.concurrency > 0 {
		return `{"error":{"type":"rate_limit_error","code":"rate_limit_exceeded","message":"All available credentials reached their concurrent request limit"}}`
	}
	resetSeconds := int64(math.Ceil(e.resetIn.Seconds()))
	if resetSeconds < 0 {
		resetSeconds = 0
	}
	payload := map[string]any{
		"error": map[string]any{
			"code":           "auth_request_limited",
			"message":        "All available credentials reached their request limit",
			"limit":          e.limit,
			"window_minutes": e.windowMinutes,
			"reset_seconds":  resetSeconds,
		},
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return `{"error":{"code":"auth_request_limited","message":"All available credentials reached their request limit"}}`
	}
	return string(data)
}

func (*authRequestLimitedError) SkipAuthResult() bool { return true }

func (e *authRequestLimitedError) StatusCode() int {
	return http.StatusTooManyRequests
}

func (e *authRequestLimitedError) Headers() http.Header {
	headers := make(http.Header)
	headers.Set("Content-Type", "application/json")
	if e.concurrency > 0 {
		return headers
	}
	resetSeconds := int64(math.Ceil(e.resetIn.Seconds()))
	if resetSeconds < 0 {
		resetSeconds = 0
	}
	headers.Set("Retry-After", strconv.FormatInt(resetSeconds, 10))
	return headers
}

func (r *authRequestReservation) Finish() {
	if r == nil {
		return
	}
	r.finish.Do(func() {
		if r.entity == nil {
			return
		}
		freed := r.entity.Release()
		if r.Committed() {
			r.entity.Complete(time.Now())
		}
		if r.limiter != nil && (freed || !r.Committed()) {
			r.limiter.mu.Lock()
			r.limiter.changedLocked(r.authID)
			r.limiter.mu.Unlock()
			if r.limiter.traffic != nil {
				r.limiter.traffic.Queue.NotifyRoutes()
			}
		}
	})
}

func (r *authRequestReservation) Transfer()        { r.streamOwned.Store(true) }
func (r *authRequestReservation) CanAbandon() bool { return !r.streamOwned.Load() }
