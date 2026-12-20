package auth

import (
	"context"
	"math/rand/v2"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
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
