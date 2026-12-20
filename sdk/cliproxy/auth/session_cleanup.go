package auth

import "time"

// A manager may be retiring multiple installations of the same credential.
// All operations run under Manager.mu; notifications happen after releasing it.
type sessionCleanups map[string]cleanupState

type cleanupState struct {
	active  int
	retired map[*authInstanceState]struct{}
}

func (s *sessionCleanups) start(id string, instance *authInstanceState) {
	if *s == nil {
		*s = make(sessionCleanups)
	}
	entry := (*s)[id]
	entry.active++
	if instance != nil {
		if entry.retired == nil {
			entry.retired = make(map[*authInstanceState]struct{})
		}
		entry.retired[instance] = struct{}{}
	}
	(*s)[id] = entry
}

func (s sessionCleanups) finish(id string) (map[*authInstanceState]struct{}, bool) {
	entry, ok := s[id]
	if !ok {
		return nil, false
	}
	entry.active--
	if entry.active > 0 {
		s[id] = entry
		return nil, false
	}
	delete(s, id)
	return entry.retired, true
}

func (m *Manager) beginSessionCleanup(id string) {
	m.mu.Lock()
	m.beginSessionCleanupLocked(id)
	m.mu.Unlock()
}

func (m *Manager) beginAuthInstanceCleanupLocked(id string) {
	current := m.auths[id]
	if current == nil {
		m.beginSessionCleanupLocked(id)
		return
	}
	m.quarantineLocked(id, current.instanceState)
	current.retireInstance()
}

func (m *Manager) beginSessionCleanupLocked(id string) {
	m.quarantineLocked(id, nil)
}

func (m *Manager) quarantineLocked(id string, instance *authInstanceState) {
	m.cleanups.start(id, instance)
	m.indexes.images.drop(id)
	if m.scheduler != nil {
		m.scheduler.blockAuth(id)
	}
}

func (m *Manager) endSessionCleanup(id string) {
	m.mu.Lock()
	completedInstances, ready := m.cleanups.finish(id)
	if !ready {
		m.mu.Unlock()
		return
	}
	var current *Auth
	if auth := m.auths[id]; auth != nil {
		current = auth.Clone()
		m.indexes.images.refresh(auth, time.Now(), false)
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
	return m != nil && m.cleanups[id].active > 0
}
