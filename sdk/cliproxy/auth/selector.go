package auth

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	identitycache "github.com/router-for-me/CLIProxyAPI/v6/internal/cache"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/session"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
)

// RoundRobinSelector provides a simple provider scoped round-robin selection strategy.
type RoundRobinSelector struct {
	mu      sync.Mutex
	cursors map[string]string
	maxKeys int
}

// FillFirstSelector selects the first available credential (deterministic ordering).
// This "burns" one account before moving to the next, which can help stagger
// rolling-window subscription caps (e.g. chat message limits).
type FillFirstSelector struct {
	Range int
}

// RandomSelector selects a random credential from the active priority tier.
// Retry attempts can opt into lower-priority tiers via selection metadata.
type RandomSelector struct {
	mu  sync.Mutex
	rnd *rand.Rand
}

type blockReason int

const (
	blockReasonNone blockReason = iota
	blockReasonCooldown
	blockReasonDisabled
	blockReasonOther
)

type priorityBlockInfo struct {
	earliest time.Time
	failures candidateFailureChoice
}

type modelCooldownError struct {
	model    string
	resetIn  time.Duration
	provider string
	cause    error
}

func newModelCooldownError(model, provider string, resetIn time.Duration) *modelCooldownError {
	if resetIn < 0 {
		resetIn = 0
	}
	return &modelCooldownError{
		model:    model,
		provider: provider,
		resetIn:  resetIn,
	}
}

func cooldownProviderForError(provider string) string {
	if provider == "mixed" {
		return ""
	}
	return provider
}

func newModelCooldownErrorUntil(model, provider string, earliest, now time.Time) *modelCooldownError {
	if now.IsZero() {
		now = time.Now()
	}
	return newModelCooldownError(model, cooldownProviderForError(provider), earliest.Sub(now))
}

func (e *modelCooldownError) Error() string {
	modelName := e.model
	if modelName == "" {
		modelName = "requested model"
	}
	message := fmt.Sprintf("All credentials for model %s are cooling down", modelName)
	if e.provider != "" {
		message = fmt.Sprintf("%s via provider %s", message, e.provider)
	}
	resetSeconds := int(math.Ceil(e.resetIn.Seconds()))
	if resetSeconds < 0 {
		resetSeconds = 0
	}
	displayDuration := e.resetIn
	if displayDuration > 0 && displayDuration < time.Second {
		displayDuration = time.Second
	} else {
		displayDuration = displayDuration.Round(time.Second)
	}
	errorBody := map[string]any{
		"code":          "model_cooldown",
		"message":       message,
		"model":         e.model,
		"reset_time":    displayDuration.String(),
		"reset_seconds": resetSeconds,
	}
	if e.provider != "" {
		errorBody["provider"] = e.provider
	}
	payload := map[string]any{"error": errorBody}
	data, err := json.Marshal(payload)
	if err != nil {
		return fmt.Sprintf(`{"error":{"code":"model_cooldown","message":"%s"}}`, message)
	}
	return string(data)
}

func (e *modelCooldownError) StatusCode() int {
	return http.StatusTooManyRequests
}

func (e *modelCooldownError) Headers() http.Header {
	headers := make(http.Header)
	headers.Set("Content-Type", "application/json")
	resetSeconds := int(math.Ceil(e.resetIn.Seconds()))
	if resetSeconds < 0 {
		resetSeconds = 0
	}
	headers.Set("Retry-After", strconv.Itoa(resetSeconds))
	return headers
}

type authRPMLimitedError struct {
	priority int
	resetIn  time.Duration
}

func newAuthRPMLimitedError(resetIn time.Duration, priorities ...int) *authRPMLimitedError {
	priority := 0
	if len(priorities) > 0 {
		priority = priorities[0]
	}
	if resetIn < 0 {
		resetIn = 0
	}
	return &authRPMLimitedError{resetIn: resetIn, priority: priority}
}

func fillFirstRPMRetryAfterAt(rpmLimiter *fillFirstMinuteLimiter, now time.Time) time.Duration {
	if rpmLimiter != nil {
		return rpmLimiter.retryAfterAt(now)
	}
	if now.IsZero() {
		now = time.Now()
	}
	next := now.Truncate(time.Minute).Add(time.Minute)
	if !next.After(now) {
		next = next.Add(time.Minute)
	}
	return next.Sub(now)
}

func fillFirstLimiterNow(rpmLimiter *fillFirstMinuteLimiter) time.Time {
	if rpmLimiter != nil {
		return rpmLimiter.nowTime()
	}
	return time.Now()
}

func cooldownBeforeRPMReset(earliest time.Time, rpmRetryAfter time.Duration, now time.Time) bool {
	if earliest.IsZero() {
		return false
	}
	if now.IsZero() {
		now = time.Now()
	}
	return !earliest.After(now.Add(rpmRetryAfter))
}

func isAuthRPMLimitedError(err error) bool {
	_, ok := err.(*authRPMLimitedError)
	return ok
}

func shouldFallbackFromWebsocketFillFirstError(err error) bool {
	if isAuthRPMLimitedError(err) {
		return true
	}
	return isModelCooldownError(err)
}

func (e *authRPMLimitedError) Error() string {
	resetSeconds := int(math.Ceil(e.resetIn.Seconds()))
	if resetSeconds < 0 {
		resetSeconds = 0
	}
	payload := map[string]any{
		"error": map[string]any{
			"code":          "auth_rpm_limited",
			"message":       "All fill-first credentials reached their per-minute request limit",
			"reset_seconds": resetSeconds,
		},
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return `{"error":{"code":"auth_rpm_limited","message":"All fill-first credentials reached their per-minute request limit"}}`
	}
	return string(data)
}

func (e *authRPMLimitedError) StatusCode() int {
	return http.StatusTooManyRequests
}

func (e *authRPMLimitedError) Headers() http.Header {
	headers := make(http.Header)
	headers.Set("Content-Type", "application/json")
	resetSeconds := int(math.Ceil(e.resetIn.Seconds()))
	if resetSeconds < 0 {
		resetSeconds = 0
	}
	headers.Set("Retry-After", strconv.Itoa(resetSeconds))
	return headers
}

func authPriority(auth *Auth) int {
	if auth == nil || auth.Attributes == nil {
		return 0
	}
	raw := strings.TrimSpace(auth.Attributes["priority"])
	if raw == "" {
		return 0
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil {
		return 0
	}
	return parsed
}

func canonicalModelKey(model string) string {
	model = strings.TrimSpace(model)
	if model == "" {
		return ""
	}
	parsed := thinking.ParseSuffix(model)
	modelName := strings.TrimSpace(parsed.ModelName)
	if modelName == "" {
		return model
	}
	return modelName
}

func authWebsocketsEnabled(auth *Auth) bool {
	if auth == nil {
		return false
	}
	if len(auth.Attributes) > 0 {
		if raw := strings.TrimSpace(auth.Attributes["websockets"]); raw != "" {
			parsed, errParse := strconv.ParseBool(raw)
			if errParse == nil {
				return parsed
			}
		}
	}
	if len(auth.Metadata) == 0 {
		return false
	}
	raw, ok := auth.Metadata["websockets"]
	if !ok || raw == nil {
		return false
	}
	switch v := raw.(type) {
	case bool:
		return v
	case string:
		parsed, errParse := strconv.ParseBool(strings.TrimSpace(v))
		if errParse == nil {
			return parsed
		}
	default:
	}
	return false
}

func shouldPreferCodexWebsocket(ctx context.Context, provider string) bool {
	if !cliproxyexecutor.DownstreamWebsocket(ctx) {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(provider)) {
	case "codex", "xai":
		return true
	default:
		return false
	}
}

func hasReadyCodexWebsocketAuth(auths []*Auth, model string, now time.Time) bool {
	for _, auth := range auths {
		if !authWebsocketsEnabled(auth) {
			continue
		}
		blocked, _, _ := isAuthBlockedForModel(auth, model, now)
		if !blocked {
			return true
		}
	}
	return false
}

func selectionAttemptFromMetadata(meta map[string]any) int {
	if len(meta) == 0 {
		return 0
	}
	raw, ok := meta[cliproxyexecutor.SelectionAttemptMetadataKey]
	if !ok || raw == nil {
		return 0
	}
	switch value := raw.(type) {
	case int:
		if value < 0 {
			return 0
		}
		return value
	case int8:
		if value < 0 {
			return 0
		}
		return int(value)
	case int16:
		if value < 0 {
			return 0
		}
		return int(value)
	case int32:
		if value < 0 {
			return 0
		}
		return int(value)
	case int64:
		if value < 0 {
			return 0
		}
		return int(value)
	case uint:
		return int(value)
	case uint8:
		return int(value)
	case uint16:
		return int(value)
	case uint32:
		return int(value)
	case uint64:
		return int(value)
	case float32:
		if value < 0 {
			return 0
		}
		return int(value)
	case float64:
		if value < 0 {
			return 0
		}
		return int(value)
	case string:
		parsed, err := strconv.Atoi(strings.TrimSpace(value))
		if err != nil || parsed < 0 {
			return 0
		}
		return parsed
	default:
		return 0
	}
}

func selectionPriorityForAttempt(priorities []int, attempt int) (int, bool) {
	if len(priorities) == 0 {
		return 0, false
	}
	if attempt < 0 {
		attempt = 0
	}
	if attempt >= len(priorities) {
		attempt = len(priorities) - 1
	}
	return priorities[attempt], true
}

func selectionPrioritiesForAttempt(priorities []int, attempt int) []int {
	if len(priorities) == 0 {
		return nil
	}
	if attempt < 0 {
		attempt = 0
	}
	if attempt >= len(priorities) {
		attempt = len(priorities) - 1
	}
	return priorities[attempt:]
}

func availableAuthsForAttempt(availableByPriority map[int][]*Auth, selectionAttempt int) ([]*Auth, bool) {
	if len(availableByPriority) == 0 {
		return nil, false
	}
	priorities := make([]int, 0, len(availableByPriority))
	for priority := range availableByPriority {
		priorities = append(priorities, priority)
	}
	sort.Slice(priorities, func(i, j int) bool {
		return priorities[i] > priorities[j]
	})
	for _, priority := range selectionPrioritiesForAttempt(priorities, selectionAttempt) {
		available := append([]*Auth(nil), availableByPriority[priority]...)
		if len(available) == 0 {
			continue
		}
		if len(available) > 1 {
			sort.Slice(available, func(i, j int) bool { return available[i].ID < available[j].ID })
		}
		return available, true
	}
	return nil, false
}

func getAvailableAuths(auths []*Auth, provider, model string, now time.Time, selectionAttempt int) ([]*Auth, error) {
	return selectAvailableAuthsForAttempt(auths, provider, model, now, selectionAttempt, nil)
}

func getAvailableAuthsForContext(ctx context.Context, auths []*Auth, provider, model string, now time.Time, selectionAttempt int) ([]*Auth, error) {
	return getAvailableAuthsForContextWithPreference(ctx, auths, provider, model, now, selectionAttempt, "")
}

func getAvailableAuthsForContextWithPreference(ctx context.Context, auths []*Auth, provider, model string, now time.Time, selectionAttempt int, preferredAuthID string) ([]*Auth, error) {
	if shouldPreferCodexWebsocket(ctx, provider) && hasReadyCodexWebsocketAuth(auths, model, now) {
		websocketAuths := make([]*Auth, 0, len(auths))
		for _, auth := range auths {
			if authWebsocketsEnabled(auth) {
				websocketAuths = append(websocketAuths, auth)
			}
		}
		return selectAvailableAuthsForAttemptFilteredWithPriority(websocketAuths, provider, model, now, selectionAttempt, nil, nil, true, preferredAuthID)
	}
	return selectAvailableAuthsForAttemptFilteredWithPriority(auths, provider, model, now, selectionAttempt, nil, nil, true, preferredAuthID)
}

func selectAvailableAuthsForAttempt(auths []*Auth, provider, model string, now time.Time, selectionAttempt int, modelForAuth func(*Auth) string) ([]*Auth, error) {
	return selectAvailableAuthsForAttemptFiltered(auths, provider, model, now, selectionAttempt, modelForAuth, nil)
}

func selectAvailableAuthsForAttemptFiltered(auths []*Auth, provider, model string, now time.Time, selectionAttempt int, modelForAuth func(*Auth) string, pickAllowed func(*Auth) bool) ([]*Auth, error) {
	return selectAvailableAuthsForAttemptFilteredWithPriority(auths, provider, model, now, selectionAttempt, modelForAuth, pickAllowed, true, "")
}

func selectAvailableAuthsForAttemptFilteredWithPickablePriority(auths []*Auth, provider, model string, now time.Time, selectionAttempt int, modelForAuth func(*Auth) string, pickAllowed func(*Auth) bool) ([]*Auth, error) {
	return selectAvailableAuthsForAttemptFilteredWithPriority(auths, provider, model, now, selectionAttempt, modelForAuth, pickAllowed, false, "")
}

func selectAvailableAuthsForAttemptFilteredWithPriority(auths []*Auth, provider, model string, now time.Time, selectionAttempt int, modelForAuth func(*Auth) string, pickAllowed func(*Auth) bool, preserveFilteredPriority bool, preferredAuthID string) ([]*Auth, error) {
	if len(auths) == 0 {
		return nil, &Error{Code: "auth_not_found", Message: "no auth candidates"}
	}

	availableByPriority := make(map[int][]*Auth)
	blockedByPriority := make(map[int]priorityBlockInfo)
	prioritySet := make(map[int]struct{})
	var unrankedFailures candidateFailureChoice
	for _, candidate := range auths {
		priority := authPriority(candidate)
		checkModel := model
		if modelForAuth != nil {
			checkModel = modelForAuth(candidate)
		}
		blocked, reason, next := isAuthBlockedForModel(candidate, checkModel, now)
		allowed := pickAllowed == nil || pickAllowed(candidate)
		if !blocked {
			if preserveFilteredPriority || allowed {
				prioritySet[priority] = struct{}{}
			}
			if allowed {
				availableByPriority[priority] = append(availableByPriority[priority], candidate)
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
		if preserveFilteredPriority || allowed {
			prioritySet[priority] = struct{}{}
		}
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
	sort.Slice(priorities, func(i, j int) bool {
		return priorities[i] > priorities[j]
	})
	eligiblePriorities := selectionPrioritiesForAttempt(priorities, selectionAttempt)
	// A binding can precede priority only after availability and capacity filters.
	// Keep the retry's eligible priority range intact and reuse this single scan.
	if preferredAuthID != "" {
		for _, priority := range eligiblePriorities {
			for _, candidate := range availableByPriority[priority] {
				if candidate.ID == preferredAuthID {
					return []*Auth{candidate}, nil
				}
			}
		}
	}
	var earliest time.Time
	var failures candidateFailureChoice
	for _, priority := range eligiblePriorities {
		failures.merge(blockedByPriority[priority].failures)
		available := append([]*Auth(nil), availableByPriority[priority]...)
		if len(available) == 0 {
			if info, ok := blockedByPriority[priority]; ok && !info.earliest.IsZero() && (earliest.IsZero() || info.earliest.Before(earliest)) {
				earliest = info.earliest
			}
			continue
		}
		if len(available) > 1 {
			sort.Slice(available, func(i, j int) bool { return available[i].ID < available[j].ID })
		}
		return available, nil
	}
	if !earliest.IsZero() {
		providerForError := provider
		if providerForError == "mixed" {
			providerForError = ""
		}
		resetIn := earliest.Sub(now)
		if resetIn < 0 {
			resetIn = 0
		}
		return nil, WithStoredAuthFailure(newModelCooldownError(model, providerForError, resetIn), failures.latest())
	}
	return nil, WithStoredAuthFailure(&Error{Code: "auth_unavailable", Message: "no auth available"}, failures.latest())
}

// Pick selects the next available auth for the provider in a round-robin manner.
func (s *RoundRobinSelector) Pick(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, auths []*Auth) (*Auth, error) {
	now := time.Now()
	available, err := getAvailableAuthsForContext(ctx, auths, provider, model, now, selectionAttemptFromMetadata(opts.Metadata))
	if err != nil {
		return nil, err
	}
	selected := s.pickWithCursor(provider+":"+canonicalModelKey(model), func(last string) *Auth {
		return available[authSuccessorIndex(available, last)]
	})
	return selected, nil
}

// Both indexed and compatibility selection advance the same per-model cursor.
func (s *RoundRobinSelector) pickWithCursor(key string, choose func(string) *Auth) *Auth {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cursors == nil {
		s.cursors = make(map[string]string)
	}
	limit := s.maxKeys
	if limit <= 0 {
		limit = 4096
	}

	picked := choose(s.cursors[key])
	if picked != nil {
		s.ensureCursorKey(key, limit)
		s.cursors[key] = picked.ID
	}
	return picked
}

// Selection candidates are sorted by ID. Retaining the last identity instead of
// an offset keeps rotation stable when a retry or cooldown removes candidates.
func authSuccessorIndex(available []*Auth, lastID string) int {
	if lastID == "" {
		return 0
	}
	index := sort.Search(len(available), func(i int) bool { return available[i].ID > lastID })
	if index == len(available) {
		return 0
	}
	return index
}

// ensureCursorKey ensures the cursor map has capacity for the given key.
// Must be called with s.mu held.
func (s *RoundRobinSelector) ensureCursorKey(key string, limit int) {
	if _, ok := s.cursors[key]; !ok && len(s.cursors) >= limit {
		s.cursors = make(map[string]string)
	}
}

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

func (s *RandomSelector) Pick(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, auths []*Auth) (*Auth, error) {
	now := time.Now()
	available, err := getAvailableAuthsForContext(ctx, auths, provider, model, now, selectionAttemptFromMetadata(opts.Metadata))
	if err != nil {
		return nil, err
	}
	if len(available) == 0 {
		return nil, &Error{Code: "auth_not_found", Message: "no auth available"}
	}
	if len(available) == 1 {
		return available[0], nil
	}
	return available[s.intN(len(available))], nil
}

func (s *RandomSelector) intN(limit int) int {
	if limit <= 1 {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.rnd == nil {
		s.rnd = rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
	}
	return s.rnd.IntN(limit)
}

func isAuthBlockedForModel(auth *Auth, model string, now time.Time) (bool, blockReason, time.Time) {
	expires, known := routingAccessTokenExpiration(auth)
	blocked, reason, next := isAuthBlockedForModelWithExpiry(auth, model, now, expires, known)
	if auth != nil && auth.selectionUploadRequired {
		return withChatGPTWebUploadBlock(blocked, reason, next, ChatGPTWebUploadCooldownUntil(auth), now)
	}
	return blocked, reason, next
}

// Indexed scheduling reuses expiry evidence parsed at credential update time.
func isAuthBlockedForModelWithExpiry(auth *Auth, model string, now, expires time.Time, hasExpiry bool) (bool, blockReason, time.Time) {
	if auth == nil {
		return true, blockReasonOther, time.Time{}
	}
	if auth.Disabled || auth.Status == StatusDisabled {
		return true, blockReasonDisabled, time.Time{}
	}
	if !auth.LifecycleSelectable() {
		return true, blockReasonOther, time.Time{}
	}
	if hasExpiry && !expires.After(now) {
		return true, blockReasonOther, time.Time{}
	}
	if auth.Unavailable && auth.CooldownScope == cooldownScopeAuth && auth.NextRetryAfter.After(now) {
		next := auth.NextRetryAfter
		if !auth.Quota.NextRecoverAt.IsZero() && auth.Quota.NextRecoverAt.After(now) {
			next = auth.Quota.NextRecoverAt
		}
		if next.Before(now) {
			next = now
		}
		if auth.Quota.Exceeded {
			return true, blockReasonCooldown, next
		}
		return true, blockReasonOther, next
	}
	if model != "" {
		if exhausted, resetAt := chatGPTWebImageQuotaBlocksModel(auth, model, now); exhausted {
			return true, blockReasonCooldown, resetAt
		}
		if len(auth.ModelStates) > 0 {
			return modelStatesBlock(auth.ModelStates, model, now)
		}
		return false, blockReasonNone, time.Time{}
	}
	if auth.Unavailable && auth.NextRetryAfter.After(now) {
		next := auth.NextRetryAfter
		if !auth.Quota.NextRecoverAt.IsZero() && auth.Quota.NextRecoverAt.After(now) {
			next = auth.Quota.NextRecoverAt
		}
		if next.Before(now) {
			next = now
		}
		if auth.Quota.Exceeded {
			return true, blockReasonCooldown, next
		}
		return true, blockReasonOther, next
	}
	return false, blockReasonNone, time.Time{}
}

// sessionPattern matches Claude Code user_id format:
// user_{hash}_account__session_{uuid}
var sessionPattern = regexp.MustCompile(`_session_([a-f0-9-]+)$`)

// SessionAffinitySelector wraps another selector with session-sticky behavior.
// It extracts session ID from multiple sources and maintains session-to-auth
// mappings with automatic failover when the bound auth becomes unavailable.
type SessionAffinitySelector struct {
	bindingPrefix        string
	manualMu             sync.RWMutex
	manualHistoryVersion uint64
	fallback             Selector
	cache                *SessionCache
	failover             bool
	acrossPriorities     bool
	subagents            bool
	disableHistory       bool
	lcp                  bool
	historyMatcher       *session.HistoryMatcher
}

// SessionAffinityConfig configures the session affinity selector.
type SessionAffinityConfig struct {
	Fallback Selector
	TTL      time.Duration
	Failover *bool
	// AcrossPriorities keeps eligible bindings ahead of priority. Default: false.
	AcrossPriorities bool
	// Subagents permits explicit child/fork inheritance. Default: false.
	Subagents bool
	// UseHistory permits message hashes and LCP inference. Nil defaults to true.
	UseHistory *bool
	// LCP enables bounded shared-prefix preferences. Default: false.
	LCP bool
}

// NewSessionAffinitySelector creates a new session-aware selector.
func NewSessionAffinitySelector(fallback Selector) *SessionAffinitySelector {
	return NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{
		Fallback: fallback,
		TTL:      time.Hour,
	})
}

// NewSessionAffinitySelectorWithConfig creates a selector with custom configuration.
func NewSessionAffinitySelectorWithConfig(cfg SessionAffinityConfig) *SessionAffinitySelector {
	if cfg.Fallback == nil {
		cfg.Fallback = &RoundRobinSelector{}
	}
	if cfg.TTL <= 0 {
		cfg.TTL = time.Hour
	}
	failover := true
	if cfg.Failover != nil {
		failover = *cfg.Failover
	}
	useHistory := cfg.UseHistory == nil || *cfg.UseHistory
	var historyMatcher *session.HistoryMatcher
	if cfg.LCP && useHistory {
		historyMatcher = session.NewHistoryMatcher(cfg.TTL)
	}
	return &SessionAffinitySelector{
		bindingPrefix:    newBindingPrefix(),
		fallback:         cfg.Fallback,
		cache:            NewSessionCache(cfg.TTL),
		failover:         failover,
		acrossPriorities: cfg.AcrossPriorities,
		subagents:        cfg.Subagents,
		disableHistory:   !useHistory,
		lcp:              cfg.LCP,
		historyMatcher:   historyMatcher,
	}
}

// Pick selects an auth with session affinity when possible.
// Priority for session ID extraction:
//  1. metadata.user_id (Claude Code format) - highest priority
//  2. X-Session-ID header
//  3. Session-Id / Session_id header (Codex)
//  4. X-Client-Request-Id header (PI)
//  5. metadata.user_id (non-Claude Code format)
//  6. conversation_id field
//  7. Explicit prompt_cache_key
//  8. Hash-based fallback from messages
//
// Note: The cache key includes provider, session ID, and model to handle cases where
// a session uses multiple models (e.g., gemini-2.5-pro and gemini-3-flash-preview)
// that may be supported by different auth credentials, and to avoid cross-provider conflicts.
func (s *SessionAffinitySelector) Pick(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, auths []*Auth) (*Auth, error) {
	return s.pickWithFallback(ctx, provider, model, opts, auths, s.fallback)
}

func (s *SessionAffinitySelector) cachedAuthID(provider, model string, opts cliproxyexecutor.Options, contexts ...context.Context) string {
	if s == nil || s.cache == nil {
		return ""
	}
	var ctx context.Context
	if len(contexts) > 0 {
		ctx = contexts[0]
	}
	primaryID, fallbackID := s.sessionIDs(ctx, opts)
	if primaryID == "" {
		return s.historyPreferredAuth(ctx, provider, model, opts)
	}
	if authID, ok := s.cache.GetAndRefresh(provider + "::" + primaryID + "::" + canonicalModelKey(model)); ok {
		return authID
	}
	if fallbackID != "" && fallbackID != primaryID {
		if authID, ok := s.cache.GetAndRefresh(provider + "::" + fallbackID + "::" + canonicalModelKey(model)); ok {
			return authID
		}
	}
	return ""
}

func (s *SessionAffinitySelector) pickWithFallback(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, auths []*Auth, fallback Selector) (*Auth, error) {
	if weighted, ok := fallback.(*WeightedRoundRobinSelector); ok {
		return s.pickWeighted(ctx, provider, model, opts, auths, weighted)
	}
	auth, bind, err := s.pickWithFallbackDeferredBinding(ctx, provider, model, opts, auths, fallback)
	if err == nil && bind != nil {
		bind()
	}
	return auth, err
}

func (s *SessionAffinitySelector) pickWithFallbackDeferredBinding(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, auths []*Auth, fallback Selector) (*Auth, func(), error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
	}
	if fallback == nil {
		fallback = s.fallback
	}
	if fallback == nil {
		fallback = &RoundRobinSelector{}
	}
	if _, weighted := fallback.(*WeightedRoundRobinSelector); weighted {
		auths = positiveWeightAuths(auths)
	}
	primaryID, fallbackID := s.sessionIDs(ctx, opts)
	if primaryID == "" {
		if auth, handled, err := s.pickHistoryPreference(ctx, provider, model, opts, auths, false); handled {
			return auth, nil, err
		}
		if log.IsLevelEnabled(log.DebugLevel) {
			selectorLogEntry(ctx).Debugf("session-affinity: no session ID extracted, falling back to default selector | provider=%s model=%s", provider, model)
		}
		auth, err := fallback.Pick(ctx, provider, model, opts, auths)
		return auth, nil, err
	}

	now := time.Now()
	cacheKey := provider + "::" + primaryID + "::" + canonicalModelKey(model)
	preferred := ""
	if s.acrossPriorities {
		preferred, _ = s.cache.Get(cacheKey)
		if preferred == "" && fallbackID != "" && fallbackID != primaryID {
			preferred, _ = s.cache.Get(provider + "::" + fallbackID + "::" + canonicalModelKey(model))
		}
	}
	available, err := getAvailableAuthsForContextWithPreference(ctx, auths, provider, model, now, selectionAttemptFromMetadata(opts.Metadata), preferred)
	if err != nil {
		return nil, nil, err
	}

	if cachedAuthID, ok := s.cache.GetAndRefresh(cacheKey); ok {
		for _, auth := range available {
			if auth.ID == cachedAuthID {
				logAffinitySelection(ctx, true, primaryID, auth.ID, provider, model)
				return auth, nil, nil
			}
		}
		// Cached auth not available, reselect via fallback selector for even distribution
		if !s.failover {
			err := &Error{
				Code:       "session_bound_auth_unavailable",
				Message:    fmt.Sprintf("session is bound to unavailable auth %s", cachedAuthID),
				HTTPStatus: http.StatusServiceUnavailable,
			}
			selectorLogEntry(ctx).Infof("session-affinity: cache hit but auth unavailable, strict failover disabled | session=%s auth=%s provider=%s model=%s", truncateSessionID(primaryID), cachedAuthID, provider, model)
			return nil, nil, err
		}
		auth, err := fallback.Pick(ctx, provider, model, opts, available)
		if err != nil || auth == nil {
			return nil, nil, err
		}
		bind := s.deferSelectionBinding(cacheKey, auth.ID, opts)
		selectorLogEntry(ctx).Infof("session-affinity: cache hit but auth unavailable, selected fallback | session=%s auth=%s provider=%s model=%s", truncateSessionID(primaryID), auth.ID, provider, model)
		return auth, bind, nil
	}

	if fallbackID != "" && fallbackID != primaryID {
		fallbackKey := provider + "::" + fallbackID + "::" + canonicalModelKey(model)
		if cachedAuthID, ok := s.cache.Get(fallbackKey); ok {
			for _, auth := range available {
				if auth.ID == cachedAuthID {
					bind := s.deferSelectionBinding(cacheKey, auth.ID, opts)
					selectorLogEntry(ctx).Infof("session-affinity: fallback cache hit | session=%s fallback=%s auth=%s provider=%s model=%s", truncateSessionID(primaryID), truncateSessionID(fallbackID), auth.ID, provider, model)
					return auth, bind, nil
				}
			}
		}
	}

	auth, err := fallback.Pick(ctx, provider, model, opts, available)
	if err != nil || auth == nil {
		return nil, nil, err
	}
	bind := s.deferSelectionBinding(cacheKey, auth.ID, opts)
	logAffinitySelection(ctx, false, primaryID, auth.ID, provider, model)
	return auth, bind, nil
}

func (s *SessionAffinitySelector) pickWithPreparedFallback(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, available []*Auth, pickFallback func() (*Auth, error)) (*Auth, error) {
	auth, bind, err := s.pickWithPreparedFallbackDeferredBinding(ctx, provider, model, opts, available, pickFallback)
	if err == nil && bind != nil {
		bind()
	}
	return auth, err
}

func (s *SessionAffinitySelector) pickWithPreparedFallbackDeferredBinding(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, available []*Auth, pickFallback func() (*Auth, error)) (*Auth, func(), error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
	}
	if pickFallback == nil {
		return nil, nil, &Error{Code: "auth_not_found", Message: "no auth available"}
	}
	primaryID, fallbackID := s.sessionIDs(ctx, opts)
	if primaryID == "" {
		if auth, handled, err := s.pickHistoryPreference(ctx, provider, model, opts, available, true); handled {
			return auth, nil, err
		}
		if log.IsLevelEnabled(log.DebugLevel) {
			selectorLogEntry(ctx).Debugf("session-affinity: no session ID extracted, falling back to default selector | provider=%s model=%s", provider, model)
		}
		auth, err := pickFallback()
		return auth, nil, err
	}

	cacheKey := provider + "::" + primaryID + "::" + canonicalModelKey(model)
	if cachedAuthID, ok := s.cache.GetAndRefresh(cacheKey); ok {
		for _, auth := range available {
			if auth.ID == cachedAuthID {
				logAffinitySelection(ctx, true, primaryID, auth.ID, provider, model)
				return auth, nil, nil
			}
		}
		if !s.failover {
			err := &Error{
				Code:       "session_bound_auth_unavailable",
				Message:    fmt.Sprintf("session is bound to unavailable auth %s", cachedAuthID),
				HTTPStatus: http.StatusServiceUnavailable,
			}
			selectorLogEntry(ctx).Infof("session-affinity: cache hit but auth unavailable, strict failover disabled | session=%s auth=%s provider=%s model=%s", truncateSessionID(primaryID), cachedAuthID, provider, model)
			return nil, nil, err
		}
		auth, err := pickFallback()
		if err != nil || auth == nil {
			return nil, nil, err
		}
		bind := s.deferSelectionBinding(cacheKey, auth.ID, opts)
		selectorLogEntry(ctx).Infof("session-affinity: cache hit but auth unavailable, selected fallback | session=%s auth=%s provider=%s model=%s", truncateSessionID(primaryID), auth.ID, provider, model)
		return auth, bind, nil
	}

	if fallbackID != "" && fallbackID != primaryID {
		fallbackKey := provider + "::" + fallbackID + "::" + canonicalModelKey(model)
		if cachedAuthID, ok := s.cache.Get(fallbackKey); ok {
			for _, auth := range available {
				if auth.ID == cachedAuthID {
					bind := s.deferSelectionBinding(cacheKey, auth.ID, opts)
					selectorLogEntry(ctx).Infof("session-affinity: fallback cache hit | session=%s fallback=%s auth=%s provider=%s model=%s", truncateSessionID(primaryID), truncateSessionID(fallbackID), auth.ID, provider, model)
					return auth, bind, nil
				}
			}
		}
	}

	auth, err := pickFallback()
	if err != nil || auth == nil {
		return nil, nil, err
	}
	bind := s.deferSelectionBinding(cacheKey, auth.ID, opts)
	logAffinitySelection(ctx, false, primaryID, auth.ID, provider, model)
	return auth, bind, nil
}

func (s *SessionAffinitySelector) deferSelectionBinding(cacheKey, authID string, opts cliproxyexecutor.Options) func() {
	if s == nil || s.cache == nil || cacheKey == "" || authID == "" {
		return nil
	}
	if snapshot := sessionBindingSnapshotFromOptions(opts, s.cache); snapshot != nil && snapshot.key == cacheKey {
		return func() { snapshot.bind(authID) }
	}
	return func() {
		s.cache.Set(cacheKey, authID)
	}
}

// BindSession records the successful auth for the extracted session ID.
func (s *SessionAffinitySelector) BindSession(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, authID string) {
	s.BindSessionWithRollback(ctx, provider, model, opts, authID)
}

// BindSessionWithRollback records a binding and returns a conditional rollback
// for callers that detect auth retirement after the bind completes.
func (s *SessionAffinitySelector) BindSessionWithRollback(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, authID string) func() {
	if s == nil || s.cache == nil || authID == "" {
		return nil
	}
	if snapshot := sessionBindingSnapshotFromOptions(opts, s.cache); snapshot != nil && snapshot.provider == provider && snapshot.model == canonicalModelKey(model) {
		mutation := snapshot.bind(authID)
		return func() { s.cache.rollback(snapshot.key, mutation) }
	}
	entry := selectorLogEntry(ctx)
	primaryID, _ := s.sessionIDs(ctx, opts)
	if primaryID == "" {
		if namespace, history, ok := s.historyRequest(ctx, provider, model, opts); ok {
			s.manualMu.RLock()
			defer s.manualMu.RUnlock()
			if capture, ok := opts.Metadata[affinityIdentityMetadataKey].(affinityRequestIdentity); ok && capture.manualHistoryVersion != s.manualHistoryVersion {
				return nil
			}
			if turn := cliproxyexecutor.WebsocketTurnFromContext(ctx); turn != nil {
				if turn.Affinity.Load().Revoked() {
					return nil
				}
				rollback, signal := s.historyMatcher.BindSocket(namespace, *history, authID)
				if signal != nil {
					turn.Affinity.Store(signal)
				}
				return rollback
			}
			return s.historyMatcher.BindWithRollback(namespace, *history, authID)
		}
		return nil
	}
	cacheKey := provider + "::" + primaryID + "::" + canonicalModelKey(model)
	mutation := s.cache.setWithRollback(cacheKey, authID)
	entry.Infof("session-affinity: bound on success | session=%s auth=%s provider=%s model=%s", truncateSessionID(primaryID), authID, provider, model)
	return func() {
		s.cache.rollback(cacheKey, mutation)
	}
}

func (s *SessionAffinitySelector) bindSessionWithRollback(ctx context.Context, provider, model string, opts cliproxyexecutor.Options, authID string) func() {
	return s.BindSessionWithRollback(ctx, provider, model, opts, authID)
}

// Successful lookup traces can dominate console I/O at high request rates.
// Keep them under debug in commercial mode. Failovers remain at info.
func logAffinitySelection(ctx context.Context, hit bool, session, authID, provider, model string) {
	level := log.InfoLevel
	if policy := routingPolicyFromContext(ctx); policy != nil && policy.commercialMode {
		level = log.DebugLevel
	}
	if log.IsLevelEnabled(level) {
		event := "cache hit"
		if !hit {
			event = "cache miss, selected auth"
		}
		selectorLogEntry(ctx).Logf(level, "session-affinity: %s | session=%s auth=%s provider=%s model=%s", event, truncateSessionID(session), authID, provider, model)
	}
}

func selectorLogEntry(ctx context.Context) *log.Entry {
	if ctx == nil {
		return log.NewEntry(log.StandardLogger())
	}
	if reqID := logging.GetRequestID(ctx); reqID != "" {
		return log.WithField("request_id", reqID)
	}
	return log.NewEntry(log.StandardLogger())
}

// truncateSessionID returns a stable diagnostic digest. A session identity can
// equal the caller's cache key, including short values that truncation exposed.
func truncateSessionID(id string) string {
	if id == "" {
		return ""
	}
	digest := sha256.Sum256([]byte(id))
	return fmt.Sprintf("sha256:%x", digest[:8])
}

// Stop releases resources held by the selector.
func (s *SessionAffinitySelector) Stop() {
	if s.cache != nil {
		s.cache.Stop()
	}
}

// InvalidateAuth removes all session bindings for a specific auth.
// Called when an auth becomes rate-limited or unavailable.
func (s *SessionAffinitySelector) InvalidateAuth(authID string) {
	if s.cache != nil {
		s.cache.InvalidateAuth(authID)
	}
	if s.historyMatcher != nil {
		s.historyMatcher.InvalidateAuth(authID)
	}
}

// ExtractSessionID extracts session identifier from multiple sources.
// Priority order:
//  1. metadata.user_id (Claude Code format with _session_{uuid}) - highest priority for Claude Code clients
//  2. X-Session-ID header
//  3. Session-Id / Session_id header (Codex)
//  4. X-Client-Request-Id header (PI)
//  5. metadata.user_id (non-Claude Code format)
//  6. conversation_id field in request body
//  7. Explicit prompt_cache_key
//  8. Stable hash from first few messages content (fallback)
func ExtractSessionID(headers http.Header, payload []byte, metadata map[string]any) string {
	primary, _ := extractSessionIDs(headers, payload, metadata)
	return primary
}

// extractSessionIDs returns (primaryID, fallbackID) for session affinity.
// primaryID: full hash including assistant response (stable after first turn)
// fallbackID: short hash without assistant (used to inherit binding from first turn)
func extractSessionIDs(headers http.Header, payload []byte, metadata map[string]any) (string, string) {
	return extractSessionIDsWithHistory(headers, payload, metadata, true)
}

func extractSessionIDsWithHistory(headers http.Header, payload []byte, metadata map[string]any, useHistory bool) (string, string) {
	if grok, _ := metadata[grokSessionIdentityMetadataKey].(bool); grok {
		if identity, ok := session.ExtractGrokExplicitIdentity(headers, payload, ""); ok {
			return identity.SessionID, ""
		}
		if !useHistory {
			return "", ""
		}
		return extractMessageHashIDs(payload)
	}
	if sid := strings.TrimSpace(headers.Get("X-Grok-Session-Id")); sid != "" {
		return "grok:" + sid, ""
	}
	// 1. metadata.user_id with Claude Code session format (highest priority)
	userID := affinityBodyField(payload, "metadata.user_id").String()
	if len(payload) > 0 {
		if userID != "" {
			// Old format: user_{hash}_account__session_{uuid}
			if matches := sessionPattern.FindStringSubmatch(userID); len(matches) >= 2 {
				id := "claude:" + matches[1]
				return id, ""
			}
			// New format: JSON object with session_id field
			// e.g. {"device_id":"...","account_uuid":"...","session_id":"uuid"}
			if len(userID) > 0 && userID[0] == '{' {
				if sid := gjson.Get(userID, "session_id").String(); sid != "" {
					return "claude:" + sid, ""
				}
			}
		}
	}

	// 2. X-Session-ID header
	if headers != nil {
		if sid := headers.Get("X-Session-ID"); sid != "" {
			return "header:" + sid, ""
		}
	}

	// 3. Session-Id / Session_id header (Codex)
	if headers != nil {
		if sid := headers.Get("Session-Id"); sid != "" {
			return "codex:" + identitycache.CanonicalCodexSessionAlias(sid), ""
		}
		if sid := headers.Get("Session_id"); sid != "" {
			return "codex:" + identitycache.CanonicalCodexSessionAlias(sid), ""
		}
	}

	// 4. X-Client-Request-Id header (PI)
	if headers != nil {
		if rid := headers.Get("X-Client-Request-Id"); rid != "" {
			return "clientreq:" + rid, ""
		}
	}

	if len(payload) == 0 {
		if sid := strings.TrimSpace(headers.Get("X-Grok-Conv-Id")); sid != "" {
			return "grok:" + sid, ""
		}
		return "", ""
	}

	// 5. metadata.user_id (non-Claude Code format)
	if userID != "" {
		return "user:" + userID, ""
	}

	// 6. conversation_id field
	if convID := affinityBodyField(payload, "conversation_id").String(); convID != "" {
		return "conv:" + convID, ""
	}

	// 7. Preserve explicit conversation identifiers ahead of the cache key.
	if util.JSONMayContainAnyField(payload, "prompt_cache_key") {
		if id := session.PromptCacheIdentity(payload); id != "" {
			return id, ""
		}
	}

	if sid := strings.TrimSpace(headers.Get("X-Grok-Conv-Id")); sid != "" {
		return "grok:" + sid, ""
	}
	// 8. Hash-based fallback from message content
	if !useHistory {
		return "", ""
	}
	return extractMessageHashIDs(payload)
}

func affinityBodyField(payload []byte, path string) gjson.Result {
	field, _, _ := strings.Cut(path, ".")
	if !util.JSONMayContainAnyField(payload, field) {
		return gjson.Result{}
	}
	return gjson.GetBytes(payload, path)
}

func extractMessageHashIDs(payload []byte) (primaryID, fallbackID string) {
	var systemPrompt, firstUserMsg, firstAssistantMsg string

	// OpenAI/Claude messages format
	messages := affinityBodyField(payload, "messages")
	if messages.Exists() && messages.IsArray() {
		messages.ForEach(func(_, msg gjson.Result) bool {
			role := msg.Get("role").String()
			content := extractMessageContent(msg.Get("content"))
			if content == "" {
				return true
			}

			switch role {
			case "system":
				if systemPrompt == "" {
					systemPrompt = content
				}
			case "user":
				if firstUserMsg == "" {
					firstUserMsg = content
				}
			case "assistant":
				if firstAssistantMsg == "" {
					firstAssistantMsg = content
				}
			}

			if systemPrompt != "" && firstUserMsg != "" && firstAssistantMsg != "" {
				return false
			}
			return true
		})
	}

	// Claude API: top-level "system" field (array or string)
	if systemPrompt == "" {
		topSystem := affinityBodyField(payload, "system")
		if topSystem.Exists() {
			if topSystem.IsArray() {
				topSystem.ForEach(func(_, part gjson.Result) bool {
					if text := part.Get("text").String(); text != "" && systemPrompt == "" {
						systemPrompt = text
						return false
					}
					return true
				})
			} else if topSystem.Type == gjson.String {
				systemPrompt = topSystem.String()
			}
		}
	}

	// Gemini format
	if systemPrompt == "" && firstUserMsg == "" {
		sysInstr := affinityBodyField(payload, "systemInstruction.parts")
		if sysInstr.Exists() && sysInstr.IsArray() {
			sysInstr.ForEach(func(_, part gjson.Result) bool {
				if text := part.Get("text").String(); text != "" && systemPrompt == "" {
					systemPrompt = text
					return false
				}
				return true
			})
		}

		contents := affinityBodyField(payload, "contents")
		if contents.Exists() && contents.IsArray() {
			contents.ForEach(func(_, msg gjson.Result) bool {
				role := msg.Get("role").String()
				msg.Get("parts").ForEach(func(_, part gjson.Result) bool {
					text := part.Get("text").String()
					if text == "" {
						return true
					}
					switch role {
					case "user":
						if firstUserMsg == "" {
							firstUserMsg = text
						}
					case "model":
						if firstAssistantMsg == "" {
							firstAssistantMsg = text
						}
					}
					return false
				})
				if firstUserMsg != "" && firstAssistantMsg != "" {
					return false
				}
				return true
			})
		}
	}

	// OpenAI Responses API format (v1/responses)
	if systemPrompt == "" && firstUserMsg == "" {
		if instr := affinityBodyField(payload, "instructions").String(); instr != "" {
			systemPrompt = instr
		}

		input := affinityBodyField(payload, "input")
		if input.Type == gjson.String {
			firstUserMsg = input.Str
		} else if input.IsArray() {
			input.ForEach(func(_, item gjson.Result) bool {
				itemType := item.Get("type").String()
				if itemType == "reasoning" {
					return true
				}
				// Skip non-message typed items (function_call, function_call_output, etc.)
				// but allow items with no type that have a role (inline message format).
				if itemType != "" && itemType != "message" {
					return true
				}

				role := item.Get("role").String()
				if itemType == "" && role == "" {
					return true
				}

				// Handle both string content and array content (multimodal).
				content := item.Get("content")
				var text string
				if content.Type == gjson.String {
					text = content.String()
				} else {
					text = extractResponsesAPIContent(content)
				}
				if text == "" {
					return true
				}

				switch role {
				case "developer", "system":
					if systemPrompt == "" {
						systemPrompt = text
					}
				case "user":
					if firstUserMsg == "" {
						firstUserMsg = text
					}
				case "assistant":
					if firstAssistantMsg == "" {
						firstAssistantMsg = text
					}
				}

				if firstUserMsg != "" && firstAssistantMsg != "" {
					return false
				}
				return true
			})
		}
	}

	// Shared templates alone do not identify a conversation.
	if firstUserMsg == "" {
		return "", ""
	}

	return messageHashIDs(systemPrompt, firstUserMsg, firstAssistantMsg)
}

func messageHashIDs(systemPrompt, userMsg, assistantMsg string) (string, string) {
	// Fixed role slots and presence bits prevent text from forging a role
	// boundary. Hash each complete initial message once without concatenating
	// large strings, and reuse the first-turn digest for binding inheritance.
	var framed [1 + 3*sha256.Size]byte
	for role, text := range [...]string{systemPrompt, userMsg} {
		if text != "" {
			framed[0] |= 1 << role
			digest := messageTextDigest(text)
			copy(framed[1+role*sha256.Size:], digest[:])
		}
	}
	shortHash := fmt.Sprintf("msg:%x", sha256.Sum256(framed[:]))
	if assistantMsg == "" {
		return shortHash, ""
	}
	framed[0] |= 1 << 2
	digest := messageTextDigest(assistantMsg)
	copy(framed[1+2*sha256.Size:], digest[:])
	return fmt.Sprintf("msg:%x", sha256.Sum256(framed[:])), shortHash
}

func messageTextDigest(text string) (digest [sha256.Size]byte) {
	// Converting an entire long string to []byte for sha256.Sum256 allocates a
	// second copy. A bounded scratch buffer keeps that cost independent of size.
	hasher := sha256.New()
	var scratch [4096]byte
	for len(text) > 0 {
		n := copy(scratch[:], text)
		_, _ = hasher.Write(scratch[:n])
		text = text[n:]
	}
	hasher.Sum(digest[:0])
	return digest
}

// extractMessageContent extracts text content from a message content field.
// Handles both string content and array content (multimodal messages).
// For array content, extracts text from all text-type elements.
func extractMessageContent(content gjson.Result) string {
	// String content: "Hello world"
	if content.Type == gjson.String {
		return content.String()
	}

	// Array content: [{"type":"text","text":"Hello"},{"type":"image",...}]
	if content.IsArray() {
		var texts []string
		content.ForEach(func(_, part gjson.Result) bool {
			// Handle Claude format: {"type":"text","text":"content"}
			if part.Get("type").String() == "text" {
				if text := part.Get("text").String(); text != "" {
					texts = append(texts, text)
				}
			}
			// Handle OpenAI format: {"type":"text","text":"content"}
			// Same structure as Claude, already handled above
			return true
		})
		if len(texts) > 0 {
			return strings.Join(texts, " ")
		}
	}

	return ""
}

func extractResponsesAPIContent(content gjson.Result) string {
	if !content.IsArray() {
		return ""
	}
	var texts []string
	content.ForEach(func(_, part gjson.Result) bool {
		partType := part.Get("type").String()
		if partType == "input_text" || partType == "output_text" || partType == "text" {
			if text := part.Get("text").String(); text != "" {
				texts = append(texts, text)
			}
		}
		return true
	})
	if len(texts) > 0 {
		return strings.Join(texts, " ")
	}
	return ""
}

// extractSessionID is kept for backward compatibility.
// Deprecated: Use ExtractSessionID instead.
func extractSessionID(payload []byte) string {
	return ExtractSessionID(nil, payload, nil)
}
