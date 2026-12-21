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

func (idx *imageQuotaSchedule) unschedule(authID string) {
	if idx == nil || strings.TrimSpace(authID) == "" {
		return
	}
	id := strings.TrimSpace(authID)
	if _, ok := idx.checks[id]; !ok {
		return
	}
	delete(idx.checks, id)
	if len(idx.checks) == 0 {
		idx.queue = nil
	} else if len(idx.queue) > len(idx.checks)*4+1024 {
		idx.compact()
	}
}

func (idx *imageQuotaSchedule) schedule(authID, instanceID string, dueAt time.Time) {
	if idx == nil || strings.TrimSpace(authID) == "" || dueAt.IsZero() {
		return
	}
	if idx.checks == nil {
		idx.checks = make(map[string]chatGPTWebImageQuotaCheck)
	}
	authID = strings.TrimSpace(authID)
	if current, ok := idx.checks[authID]; ok &&
		current.instanceID == instanceID && current.dueAt.Equal(dueAt) {
		return
	}
	idx.generation++
	check := chatGPTWebImageQuotaCheck{
		authID:     authID,
		instanceID: instanceID,
		dueAt:      dueAt,
		generation: idx.generation,
	}
	idx.checks[authID] = check
	heap.Push(&idx.queue, check)
	if len(idx.queue) > len(idx.checks)*4+1024 {
		idx.compact()
	}
}

func (idx *imageQuotaSchedule) compact() {
	if idx == nil {
		return
	}
	compacted := make(chatGPTWebImageQuotaCheckHeap, 0, len(idx.checks))
	for _, check := range idx.checks {
		compacted = append(compacted, check)
	}
	heap.Init(&compacted)
	idx.queue = compacted
}

func (d *credentialDirectory) refreshChatGPTWebImageQuotaCheckLocked(auth *Auth, now time.Time) {
	if d == nil || auth == nil {
		return
	}
	d.indexes.images.refresh(auth, now, d.sessionCleanupPendingLocked(auth.ID))
}

func (idx *imageQuotaSchedule) drop(id string) {
	delete(idx.blocked, id)
	idx.unschedule(id)
}

func (idx *imageQuotaSchedule) refresh(auth *Auth, now time.Time, cleaning bool) {
	if idx == nil || auth == nil || strings.TrimSpace(auth.ID) == "" {
		return
	}
	authID := strings.TrimSpace(auth.ID)
	if cleaning {
		idx.drop(authID)
		return
	}
	idx.updateBlocked(auth, now)
	dueAt, ok := chatGPTWebImageQuotaRefreshDueAt(auth, now)
	if !ok {
		idx.unschedule(authID)
		return
	}
	idx.schedule(authID, auth.RuntimeInstanceID(), dueAt)
}

func (idx *imageQuotaSchedule) updateBlocked(auth *Auth, now time.Time) {
	if idx == nil || auth == nil {
		return
	}
	authID := strings.TrimSpace(auth.ID)
	if authID == "" {
		return
	}
	if idx.blocked == nil {
		idx.blocked = make(map[string]string)
	}
	if !strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) ||
		!chatGPTWebImageMayBeBlocked(auth, now) {
		delete(idx.blocked, authID)
		return
	}
	idx.blocked[authID] = auth.RuntimeInstanceID()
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

func (view credentialWriter) claimDueChatGPTWebImageQuotaChecks(now time.Time, pinnedAuthID string) []*Auth {
	if view.directory == nil {
		return nil
	}
	view.guard.Lock()
	defer view.guard.Unlock()
	return view.directory.claimImageChecksLocked(now, strings.TrimSpace(pinnedAuthID))
}

// Both pinned and pooled requests reserve the exact installed instance until
// its next retry. A replacement must never satisfy a stale heap entry.
func (idx *imageQuotaSchedule) reserve(check chatGPTWebImageQuotaCheck, now time.Time, auths map[string]*Auth) *Auth {
	current := auths[check.authID]
	if current == nil || current.RuntimeInstanceID() != check.instanceID {
		idx.unschedule(check.authID)
		return nil
	}
	idx.schedule(check.authID, check.instanceID, now.Add(chatGPTWebQuotaTriggerRetryDelay))
	return current.Clone()
}

func (idx *imageQuotaSchedule) claim(now time.Time, pinnedAuthID string, auths map[string]*Auth) []*Auth {
	if pinnedAuthID != "" {
		check, ok := idx.checks[pinnedAuthID]
		if !ok || check.dueAt.After(now) {
			return nil
		}
		if current := idx.reserve(check, now, auths); current != nil {
			return []*Auth{current}
		}
		return nil
	}

	var claimed []*Auth
	for len(idx.queue) > 0 && len(claimed) < chatGPTWebQuotaClaimLimit {
		check := idx.queue[0]
		if current, ok := idx.checks[check.authID]; !ok || current.generation != check.generation {
			heap.Pop(&idx.queue)
			continue
		}
		if check.dueAt.After(now) {
			break
		}
		heap.Pop(&idx.queue)
		if current := idx.reserve(check, now, auths); current != nil {
			if claimed == nil {
				claimed = make([]*Auth, 0, chatGPTWebQuotaClaimLimit)
			}
			claimed = append(claimed, current)
		}
	}
	return claimed
}

func (view credentialWriter) requeueChatGPTWebImageQuotaCheck(auth *Auth, notBefore time.Time) {
	if view.directory == nil || auth == nil || strings.TrimSpace(auth.ID) == "" {
		return
	}
	view.guard.Lock()
	defer view.guard.Unlock()
	now := time.Now()
	view.directory.requeueImageCheckLocked(auth, notBefore, now)
}

func (d *credentialDirectory) requeueImageCheckLocked(auth *Auth, notBefore, now time.Time) {
	current := d.get(auth.ID)
	if current == nil || current.RuntimeInstanceID() != auth.RuntimeInstanceID() || d.sessionCleanupPendingLocked(auth.ID) {
		return
	}
	dueAt, ok := chatGPTWebImageQuotaRefreshDueAt(current, now)
	if !ok {
		d.indexes.images.unschedule(auth.ID)
		return
	}
	if notBefore.After(dueAt) {
		dueAt = notBefore
	}
	d.indexes.images.schedule(auth.ID, current.RuntimeInstanceID(), dueAt)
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
