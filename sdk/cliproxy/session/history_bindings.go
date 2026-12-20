package session

import "time"

// HistoryBinding intentionally exposes no caller scope, prefix or request data.
type HistoryBinding struct {
	AuthID   string
	Revision uint64
	Expires  time.Time
}

func (m *HistoryMatcher) Bindings() []HistoryBinding {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	rows := make([]HistoryBinding, 0, len(m.groups))
	for _, entry := range m.groups {
		if entry.expires.After(now) {
			rows = append(rows, HistoryBinding{entry.authID, entry.version, entry.expires})
		}
	}
	return rows
}

// Unbind removes exactly one revision or all groups for one credential.
func (m *HistoryMatcher) Unbind(authID string, revision uint64) int {
	if m == nil || (authID == "") == (revision == 0) {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	count := 0
	now := m.now()
	for _, entry := range m.groups {
		if revision != 0 && entry.version == revision || authID != "" && entry.authID == authID {
			if entry.expires.After(now) {
				count++
			}
			entry.signal.Revoke()
			m.invalidations++
			m.removeLocked(entry)
		}
	}
	return count
}
