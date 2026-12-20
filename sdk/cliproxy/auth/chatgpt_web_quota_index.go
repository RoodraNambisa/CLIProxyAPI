package auth

import (
	"container/heap"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func (m *Manager) removeChatGPTWebImageQuotaCheckLocked(authID string) {
	if m == nil || strings.TrimSpace(authID) == "" {
		return
	}
	delete(m.chatGPTWebImageQuotaChecks, strings.TrimSpace(authID))
}

func (m *Manager) setChatGPTWebImageQuotaCheckLocked(authID, instanceID string, dueAt time.Time) {
	if m == nil || strings.TrimSpace(authID) == "" || dueAt.IsZero() {
		return
	}
	if m.chatGPTWebImageQuotaChecks == nil {
		m.chatGPTWebImageQuotaChecks = make(map[string]chatGPTWebImageQuotaCheck)
	}
	authID = strings.TrimSpace(authID)
	if current, ok := m.chatGPTWebImageQuotaChecks[authID]; ok &&
		current.instanceID == instanceID && current.dueAt.Equal(dueAt) {
		return
	}
	m.chatGPTWebQuotaGeneration++
	check := chatGPTWebImageQuotaCheck{
		authID:     authID,
		instanceID: instanceID,
		dueAt:      dueAt,
		generation: m.chatGPTWebQuotaGeneration,
	}
	m.chatGPTWebImageQuotaChecks[authID] = check
	heap.Push(&m.chatGPTWebImageQuotaHeap, check)
	if len(m.chatGPTWebImageQuotaHeap) > len(m.chatGPTWebImageQuotaChecks)*4+1024 {
		m.compactChatGPTWebImageQuotaChecksLocked()
	}
}

func (m *Manager) compactChatGPTWebImageQuotaChecksLocked() {
	if m == nil {
		return
	}
	compacted := make(chatGPTWebImageQuotaCheckHeap, 0, len(m.chatGPTWebImageQuotaChecks))
	for _, check := range m.chatGPTWebImageQuotaChecks {
		compacted = append(compacted, check)
	}
	heap.Init(&compacted)
	m.chatGPTWebImageQuotaHeap = compacted
}

func (m *Manager) refreshChatGPTWebImageQuotaCheckLocked(auth *Auth, now time.Time) {
	if m == nil || auth == nil || strings.TrimSpace(auth.ID) == "" {
		return
	}
	authID := strings.TrimSpace(auth.ID)
	m.refreshChatGPTWebImageBlockedIndexLocked(auth, now)
	if m.sessionCleanupPendingLocked(authID) {
		delete(m.chatGPTWebImageBlockedIDs, authID)
		m.removeChatGPTWebImageQuotaCheckLocked(authID)
		return
	}
	dueAt, ok := chatGPTWebImageQuotaRefreshDueAt(auth, now)
	if !ok {
		m.removeChatGPTWebImageQuotaCheckLocked(authID)
		return
	}
	m.setChatGPTWebImageQuotaCheckLocked(authID, auth.RuntimeInstanceID(), dueAt)
}

func (m *Manager) refreshChatGPTWebImageBlockedIndexLocked(auth *Auth, now time.Time) {
	if m == nil || auth == nil {
		return
	}
	authID := strings.TrimSpace(auth.ID)
	if authID == "" {
		return
	}
	if m.chatGPTWebImageBlockedIDs == nil {
		m.chatGPTWebImageBlockedIDs = make(map[string]string)
	}
	if !strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) ||
		!chatGPTWebImageMayBeBlocked(auth, now) {
		delete(m.chatGPTWebImageBlockedIDs, authID)
		return
	}
	m.chatGPTWebImageBlockedIDs[authID] = auth.RuntimeInstanceID()
}

func chatGPTWebImageMayBeBlocked(auth *Auth, now time.Time) bool {
	if auth == nil || !strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) {
		return false
	}
	if auth.Unavailable &&
		strings.EqualFold(strings.TrimSpace(auth.CooldownScope), cooldownScopeAuth) &&
		auth.NextRetryAfter.After(now) {
		return true
	}
	if exhausted, _ := chatGPTWebImageQuotaExhausted(auth); exhausted {
		return true
	}
	for _, state := range auth.ModelStates {
		if state == nil {
			continue
		}
		if state.Status == StatusDisabled || state.Quota.Exceeded {
			return true
		}
		if state.Unavailable && state.NextRetryAfter.After(now) {
			return true
		}
	}
	return false
}

func (m *Manager) claimDueChatGPTWebImageQuotaChecks(now time.Time, pinnedAuthID string) []*Auth {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if pinnedAuthID = strings.TrimSpace(pinnedAuthID); pinnedAuthID != "" {
		check, ok := m.chatGPTWebImageQuotaChecks[pinnedAuthID]
		if !ok || check.dueAt.After(now) {
			return nil
		}
		current := m.auths[pinnedAuthID]
		if current == nil || current.RuntimeInstanceID() != check.instanceID {
			delete(m.chatGPTWebImageQuotaChecks, pinnedAuthID)
			return nil
		}
		m.setChatGPTWebImageQuotaCheckLocked(
			pinnedAuthID,
			check.instanceID,
			now.Add(chatGPTWebQuotaTriggerRetryDelay),
		)
		return []*Auth{current.Clone()}
	}

	claimed := make([]*Auth, 0, chatGPTWebQuotaClaimLimit)
	for len(m.chatGPTWebImageQuotaHeap) > 0 && len(claimed) < chatGPTWebQuotaClaimLimit {
		check := m.chatGPTWebImageQuotaHeap[0]
		currentCheck, ok := m.chatGPTWebImageQuotaChecks[check.authID]
		if !ok || currentCheck.generation != check.generation {
			heap.Pop(&m.chatGPTWebImageQuotaHeap)
			continue
		}
		if check.dueAt.After(now) {
			break
		}
		heap.Pop(&m.chatGPTWebImageQuotaHeap)
		current := m.auths[check.authID]
		if current == nil || current.RuntimeInstanceID() != check.instanceID {
			delete(m.chatGPTWebImageQuotaChecks, check.authID)
			continue
		}
		m.setChatGPTWebImageQuotaCheckLocked(
			check.authID,
			check.instanceID,
			now.Add(chatGPTWebQuotaTriggerRetryDelay),
		)
		claimed = append(claimed, current.Clone())
	}
	return claimed
}

func (m *Manager) requeueChatGPTWebImageQuotaCheck(auth *Auth, notBefore time.Time) {
	if m == nil || auth == nil || strings.TrimSpace(auth.ID) == "" {
		return
	}
	now := time.Now()
	m.mu.Lock()
	defer m.mu.Unlock()
	current := m.auths[auth.ID]
	if current == nil || current.RuntimeInstanceID() != auth.RuntimeInstanceID() {
		return
	}
	dueAt, ok := chatGPTWebImageQuotaRefreshDueAt(current, now)
	if !ok {
		m.removeChatGPTWebImageQuotaCheckLocked(auth.ID)
		return
	}
	if notBefore.After(dueAt) {
		dueAt = notBefore
	}
	m.setChatGPTWebImageQuotaCheckLocked(auth.ID, current.RuntimeInstanceID(), dueAt)
}

func metadataString(value any) string {
	switch typed := value.(type) {
	case string:
		return typed
	case fmt.Stringer:
		return typed.String()
	case json.Number:
		return typed.String()
	default:
		return ""
	}
}

func metadataInt(value any) *int {
	var parsed int64
	switch typed := value.(type) {
	case int:
		result := typed
		return &result
	case int64:
		parsed = typed
	case float64:
		if math.Trunc(typed) != typed || typed < math.MinInt64 || typed > math.MaxInt64 {
			return nil
		}
		parsed = int64(typed)
	case json.Number:
		value, errParse := typed.Int64()
		if errParse != nil {
			return nil
		}
		parsed = value
	case string:
		value, errParse := strconv.ParseInt(strings.TrimSpace(typed), 10, 64)
		if errParse != nil {
			return nil
		}
		parsed = value
	default:
		return nil
	}
	result := int(parsed)
	if int64(result) != parsed {
		return nil
	}
	return &result
}

func metadataTime(value any) time.Time {
	switch typed := value.(type) {
	case time.Time:
		return typed
	case *time.Time:
		if typed != nil {
			return *typed
		}
	case string:
		parsed, errParse := time.Parse(time.RFC3339Nano, strings.TrimSpace(typed))
		if errParse == nil {
			return parsed
		}
	}
	return time.Time{}
}

func chatGPTWebImageSelectionErrorEligible(err error) bool {
	if err == nil {
		return false
	}
	if isModelCooldownError(err) {
		return true
	}
	var authErr *Error
	if !errors.As(err, &authErr) || authErr == nil {
		return false
	}
	return authErr.Code == "auth_unavailable" || authErr.Code == "auth_not_found"
}

func (m *Manager) preferChatGPTWebImageQuotaError(
	err error,
	providers []string,
	model string,
	opts cliproxyexecutor.Options,
	tried map[string]struct{},
	pickAllowed func(*Auth) bool,
) error {
	if m == nil || !chatGPTWebImageSelectionErrorEligible(err) {
		return err
	}
	return m.preferChatGPTWebImageQuotaErrorForCandidates(err, providers, model, opts, tried, pickAllowed, false)
}
