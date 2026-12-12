package auth

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	log "github.com/sirupsen/logrus"
)

func (m *Manager) handleRetiredAuth(ctx context.Context, auth, expected *Auth) (*Auth, error) {
	if m == nil || auth == nil || auth.ID == "" {
		return nil, nil
	}
	WarnRetiredGeminiCLIAuthIgnored()
	unlockPersist, errLock := m.lockAuthIDMutationContext(ctx, auth.ID)
	if errLock != nil {
		return nil, errLock
	}
	auth.EnsureIndex()
	m.mu.Lock()
	current := m.auths[auth.ID]
	if expected != nil && current != expected {
		m.mu.Unlock()
		unlockPersist()
		return nil, nil
	}
	if current != nil && authIsRuntimeOnly(current) {
		m.mu.Unlock()
		unlockPersist()
		return auth.Clone(), nil
	}
	var removed *Auth
	if current != nil {
		m.beginAuthInstanceCleanupLocked(auth.ID)
		removed = current.Clone()
		m.removeAuthLocked(auth.ID)
	}
	m.mu.Unlock()
	if removed != nil {
		m.cleanupRemovedAuthRuntimeStateAfterQuarantine(auth.ID)
	}
	result := auth.Clone()
	unlockPersist()
	if removed != nil {
		m.finishAuthSessionCleanup(auth.ID, removed, "auth_retired", nil)
	}
	return result, nil
}

func (m *Manager) cleanupRemovedAuthRuntimeStateAfterQuarantine(id string) {
	if m == nil || id == "" {
		return
	}
	registry.GetGlobalRegistry().UnregisterClient(id)
	if m.scheduler != nil {
		m.scheduler.removeAuth(id)
	}
	m.queueRefreshReschedule(id)
}

func (m *Manager) invalidateSessionAffinity(id string) {
	if m == nil || id == "" {
		return
	}
	m.mu.RLock()
	selector, ok := m.selectorForContext().(sessionAffinityInvalidator)
	m.mu.RUnlock()
	if ok && selector != nil {
		selector.InvalidateAuth(id)
	}
}

func (m *Manager) finishAuthSessionCleanup(id string, removed *Auth, reason string, afterClose func()) {
	if m == nil || id == "" {
		return
	}
	defer m.endSessionCleanup(id)
	if removed != nil {
		removed.retireInstance()
		m.waitForRefreshExecutions(removed)
	}
	m.closeRuntimeAuthSessions(removed, reason, false)
	m.runSessionCleanupCallback(id, reason, "session_affinity", func() {
		m.invalidateSessionAffinity(id)
	})
	m.runSessionCleanupCallback(id, reason, "auth_hook", afterClose)
}

func (m *Manager) authInstallationCurrent(installed *Auth) bool {
	if m == nil || installed == nil || installed.ID == "" {
		return false
	}
	m.mu.RLock()
	current := m.auths[installed.ID]
	m.mu.RUnlock()
	if current == nil {
		return false
	}
	if installed.installationID != "" {
		return current.installationID == installed.installationID
	}
	return current == installed
}

// CurrentAuthInstallation returns the current auth only when expected still
// identifies the installed generation for its auth ID.
func (m *Manager) CurrentAuthInstallation(expected *Auth) (*Auth, bool) {
	if m == nil || expected == nil || expected.ID == "" {
		return nil, false
	}
	m.mu.RLock()
	current := m.auths[expected.ID]
	if current == nil ||
		(expected.installationID != "" && current.installationID != expected.installationID) ||
		(expected.installationID == "" && expected.instanceID != "" && current.instanceID != expected.instanceID) {
		m.mu.RUnlock()
		return nil, false
	}
	snapshot := current.Clone()
	m.mu.RUnlock()
	return snapshot, true
}

func (m *Manager) waitForRefreshExecutions(auth *Auth) {
	if m == nil || auth == nil || auth.instanceState == nil {
		return
	}
	waitTimeout := m.refreshCleanupWait
	if waitTimeout <= 0 {
		waitTimeout = refreshShutdownTimeout
	}
	timer := time.NewTimer(waitTimeout)
	defer timer.Stop()
	for {
		m.mu.RLock()
		tracked := m.refreshExecutions[auth.instanceState]
		wait := make([]<-chan struct{}, 0, len(tracked))
		for done := range tracked {
			wait = append(wait, done)
		}
		m.mu.RUnlock()
		if len(wait) == 0 {
			return
		}
		for _, done := range wait {
			select {
			case <-done:
			case <-timer.C:
				log.WithField("auth_id", auth.ID).Warn("timed out waiting for retired auth refresh cleanup")
				return
			}
		}
	}
}

func (m *Manager) runSessionCleanupCallback(id, reason, component string, callback func()) {
	if callback == nil {
		return
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			log.WithFields(log.Fields{
				"auth_id":   id,
				"reason":    reason,
				"component": component,
			}).Errorf("auth session cleanup callback panicked: %v", recovered)
		}
	}()
	callback()
}

func (m *Manager) beginSessionCleanup(id string) {
	m.mu.Lock()
	m.beginSessionCleanupLocked(id)
	m.mu.Unlock()
}

func (m *Manager) beginAuthInstanceCleanupLocked(id string) {
	current := m.auths[id]
	m.beginSessionCleanupLocked(id)
	if current == nil {
		return
	}
	if current.instanceState != nil {
		if m.sessionCleanupInstances == nil {
			m.sessionCleanupInstances = make(map[string]map[*authInstanceState]struct{})
		}
		instances := m.sessionCleanupInstances[id]
		if instances == nil {
			instances = make(map[*authInstanceState]struct{})
			m.sessionCleanupInstances[id] = instances
		}
		instances[current.instanceState] = struct{}{}
	}
	current.retireInstance()
}

func (m *Manager) beginSessionCleanupLocked(id string) {
	if m.sessionCleanups == nil {
		m.sessionCleanups = make(map[string]int)
	}
	m.sessionCleanups[id]++
	if m.scheduler != nil {
		m.scheduler.blockAuth(id)
	}
}

func (m *Manager) endSessionCleanup(id string) {
	var (
		current            *Auth
		completedInstances map[*authInstanceState]struct{}
	)
	m.mu.Lock()
	remaining := m.sessionCleanups[id] - 1
	if remaining > 0 {
		m.sessionCleanups[id] = remaining
		m.mu.Unlock()
		return
	}
	delete(m.sessionCleanups, id)
	completedInstances = m.sessionCleanupInstances[id]
	delete(m.sessionCleanupInstances, id)
	if auth := m.auths[id]; auth != nil {
		current = auth.Clone()
	}
	if m.scheduler != nil && m.maintenanceAuths[id] == nil {
		m.scheduler.unblockAuth(id, current)
	}
	m.mu.Unlock()
	for instance := range completedInstances {
		instance.completeCleanup()
	}
	if current != nil {
		m.queueRefreshReschedule(id)
	} else {
		m.evictRoundTripperForAuth(id)
	}
}

func (m *Manager) sessionCleanupPendingLocked(id string) bool {
	return m != nil && m.sessionCleanups[id] > 0
}

func carryForwardAuthModelStates(existing *Auth, next *Auth) {
	if !authStateCarryForwardAllowed(existing, next) {
		return
	}
	if len(next.ModelStates) == 0 && len(existing.ModelStates) > 0 {
		next.ModelStates = cloneAuthModelStates(existing.ModelStates)
	}
}

func carryForwardAuthRuntimeState(existing *Auth, next *Auth) {
	if !authStateCarryForwardAllowed(existing, next) {
		return
	}
	if existing.Unavailable && !next.Unavailable {
		next.Unavailable = true
	}
	if (next.Status == "" || next.Status == StatusActive) && existing.Status != "" && existing.Status != StatusActive {
		next.Status = existing.Status
	}
	if next.LastError == nil && existing.LastError != nil {
		next.LastError = cloneError(existing.LastError)
	}
	if next.StatusMessage == "" && existing.StatusMessage != "" {
		next.StatusMessage = existing.StatusMessage
	}
	if next.NextRetryAfter.IsZero() && !existing.NextRetryAfter.IsZero() {
		next.NextRetryAfter = existing.NextRetryAfter
		next.fixedCooldown = existing.fixedCooldown
	}
	if next.CooldownScope == "" && existing.CooldownScope != "" && !next.NextRetryAfter.IsZero() {
		next.CooldownScope = existing.CooldownScope
	}
	if quotaStateEmpty(next.Quota) && !quotaStateEmpty(existing.Quota) {
		next.Quota = existing.Quota
	}
}

func prepareAuthReplacement(existing *Auth, next *Auth, skipStateCarryForward bool) {
	if next == nil {
		return
	}
	carryForwardXAIConfigIdentity(existing, next)
	normalizeChatGPTWebDependencyState(next)
	if existing != nil && !next.indexAssigned && next.Index == "" {
		next.Index = existing.Index
		next.indexAssigned = existing.indexAssigned
	}
	if existing != nil && !skipStateCarryForward && authStateCarryForwardAllowed(existing, next) {
		carryForwardAuthRuntimeState(existing, next)
		carryForwardAuthModelStates(existing, next)
	}
	next.EnsureIndex()
}

func authStateCarryForwardAllowed(existing *Auth, next *Auth) bool {
	if existing == nil || next == nil {
		return false
	}
	if existing.Disabled || existing.Status == StatusDisabled || next.Disabled || next.Status == StatusDisabled {
		return false
	}
	if managedAPIAuth(existing) && managedAPIAuth(next) {
		return managedAPIExecutionEquivalent(existing, next)
	}
	existingHash := authSourceHash(existing)
	nextHash := authSourceHash(next)
	if existingHash == "" || nextHash == "" {
		return false
	}
	if existingHash != nextHash {
		return false
	}
	return true
}

func authRuntimeInstanceEquivalent(existing *Auth, next *Auth) bool {
	if existing == nil || next == nil {
		return false
	}
	if existing.Disabled || existing.Status == StatusDisabled || next.Disabled || next.Status == StatusDisabled {
		return false
	}
	if managedAPIAuth(existing) && managedAPIAuth(next) {
		return managedAPIExecutionEquivalent(existing, next)
	}
	existingHash := authSourceHash(existing)
	nextHash := authSourceHash(next)
	if existingHash != "" || nextHash != "" {
		return existingHash != "" && existingHash == nextHash
	}
	if !hashlessConfigAuth(existing) || !hashlessConfigAuth(next) {
		return false
	}
	return existing.ID == next.ID &&
		strings.EqualFold(strings.TrimSpace(existing.Provider), strings.TrimSpace(next.Provider)) &&
		existing.Prefix == next.Prefix &&
		existing.Label == next.Label &&
		existing.FileName == next.FileName &&
		existing.ProxyURL == next.ProxyURL &&
		reflect.DeepEqual(existing.Attributes, next.Attributes) &&
		reflect.DeepEqual(existing.Metadata, next.Metadata)
}

type loadAuthInstanceSummary struct {
	id            string
	provider      string
	prefix        string
	label         string
	fileName      string
	proxyURL      string
	disabled      bool
	status        Status
	sourceHash    string
	hashless      bool
	attributes    map[string]string
	metadata      map[string]any
	instanceID    string
	instanceState *authInstanceState
}

func snapshotLoadAuthInstance(auth *Auth) loadAuthInstanceSummary {
	if auth == nil {
		return loadAuthInstanceSummary{}
	}
	summary := loadAuthInstanceSummary{
		id:            auth.ID,
		provider:      auth.Provider,
		prefix:        auth.Prefix,
		label:         auth.Label,
		fileName:      auth.FileName,
		proxyURL:      auth.ProxyURL,
		disabled:      auth.Disabled,
		status:        auth.Status,
		sourceHash:    authSourceHash(auth),
		hashless:      hashlessConfigAuth(auth),
		instanceID:    auth.instanceID,
		instanceState: auth.instanceState,
	}
	if summary.hashless {
		if len(auth.Attributes) > 0 {
			summary.attributes = make(map[string]string, len(auth.Attributes))
			for key, value := range auth.Attributes {
				summary.attributes[key] = value
			}
		}
		if len(auth.Metadata) > 0 {
			summary.metadata = make(map[string]any, len(auth.Metadata))
			for key, value := range auth.Metadata {
				summary.metadata[key] = value
			}
		}
	}
	return summary
}

func (s loadAuthInstanceSummary) equivalent(next *Auth) bool {
	if next == nil || s.id == "" || s.disabled || s.status == StatusDisabled || next.Disabled || next.Status == StatusDisabled {
		return false
	}
	nextHash := authSourceHash(next)
	if s.sourceHash != "" || nextHash != "" {
		return s.sourceHash != "" && s.sourceHash == nextHash
	}
	if !s.hashless || !hashlessConfigAuth(next) {
		return false
	}
	return s.id == next.ID &&
		strings.EqualFold(strings.TrimSpace(s.provider), strings.TrimSpace(next.Provider)) &&
		s.prefix == next.Prefix &&
		s.label == next.Label &&
		s.fileName == next.FileName &&
		s.proxyURL == next.ProxyURL &&
		reflect.DeepEqual(s.attributes, next.Attributes) &&
		reflect.DeepEqual(s.metadata, next.Metadata)
}

func hashlessConfigAuth(auth *Auth) bool {
	if auth == nil || strings.TrimSpace(auth.FileName) != "" {
		return false
	}
	source := ""
	authKind := ""
	apiKey := ""
	if auth.Attributes != nil {
		source = strings.ToLower(strings.TrimSpace(auth.Attributes["source"]))
		authKind = strings.ToLower(strings.TrimSpace(auth.Attributes["auth_kind"]))
		apiKey = strings.TrimSpace(auth.Attributes["api_key"])
	}
	return strings.HasPrefix(source, "config:") || authKind == "apikey" || apiKey != ""
}

func authSourceHash(auth *Auth) string {
	if auth == nil || auth.Attributes == nil {
		return ""
	}
	return strings.TrimSpace(auth.Attributes[SourceHashAttributeKey])
}

func cloneAuthModelStates(states map[string]*ModelState) map[string]*ModelState {
	if len(states) == 0 {
		return nil
	}
	cloned := make(map[string]*ModelState, len(states))
	for key, state := range states {
		cloned[key] = state.Clone()
	}
	return cloned
}

func quotaStateEmpty(state QuotaState) bool {
	return !state.Exceeded &&
		state.Reason == "" &&
		state.NextRecoverAt.IsZero() &&
		state.BackoffLevel == 0 &&
		state.StrikeCount == 0
}

func persistedAuthIndexConflict(err error) bool {
	return errors.Is(err, ErrAuthAlreadyExists) ||
		errors.Is(err, ErrChatGPTWebEmailAlreadyExists) ||
		errors.Is(err, authfileguard.ErrPersistGenerationStale)
}
