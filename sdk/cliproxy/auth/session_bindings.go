package auth

import (
	"crypto/rand"
	"sort"
	"strconv"
	"strings"
	"time"
)

// SessionBinding uses a selector-local revision handle, never the caller's session ID.
type SessionBinding struct {
	SessionID string    `json:"session_id"`
	AuthIndex string    `json:"auth_index"`
	Provider  string    `json:"provider"`
	Model     string    `json:"model"`
	Kind      string    `json:"kind"`
	ExpiresAt time.Time `json:"expires_at"`
}

func newBindingPrefix() string { return rand.Text() + "." }

func (m *Manager) SessionBindings(index string) ([]SessionBinding, bool) {
	rows := make([]SessionBinding, 0)
	if m == nil {
		return rows, false
	}
	selector, ok := m.selectorForContext().(*SessionAffinitySelector)
	if !ok || selector == nil || selector.cache == nil {
		return rows, false
	}
	type entry struct {
		key, id  string
		revision uint64
		expires  time.Time
	}
	cache := selector.cache
	now := time.Now()
	cache.mu.RLock()
	entries := make([]entry, 0, len(cache.entries))
	for key, e := range cache.entries {
		if e.expiresAt.After(now) && e.authGeneration == cache.authGenerations[e.authID].generation {
			entries = append(entries, entry{key, e.authID, e.bindingVersion, e.expiresAt})
		}
	}
	cache.mu.RUnlock()
	// Keep sorting, formatting and manager lookups outside the hot cache lock.
	appendRow := func(id, kind, provider, model string, version uint64, expires time.Time) {
		m.mu.RLock()
		authIndex := m.credentials.indexFor(id)
		m.mu.RUnlock()
		if index != "" && index != authIndex {
			return
		}
		handle := selector.bindingPrefix + kind + "." + strconv.FormatUint(version, 16)
		rows = append(rows, SessionBinding{handle, authIndex, provider, model, kind, expires.UTC()})
	}
	for _, e := range entries {
		provider, remaining, found := strings.Cut(e.key, "::")
		end := strings.LastIndex(remaining, "::")
		if found && end >= 0 {
			appendRow(e.id, "session", provider, remaining[end+2:], e.revision, e.expires)
		}
	}
	for _, e := range selector.historyMatcher.Bindings() {
		appendRow(e.AuthID, "history", "", "", e.Revision, e.Expires)
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].SessionID < rows[j].SessionID })
	return rows, true
}

// UnbindSession targets the current selector without disturbing active transports.
func (m *Manager) UnbindSession(handle, index string) int {
	if m == nil || (handle == "") == (index == "") {
		return 0
	}
	selector, ok := m.selectorForContext().(*SessionAffinitySelector)
	if !ok || selector == nil || selector.cache == nil {
		return 0
	}
	var id, kind string
	var revision uint64
	if index != "" {
		m.mu.RLock()
		if a := m.credentials.uniqueAuthLocked(index); a != nil {
			id = a.ID
		}
		m.mu.RUnlock()
		if id == "" {
			return 0
		}
	} else {
		rest, found := strings.CutPrefix(handle, selector.bindingPrefix)
		if !found {
			return 0
		}
		var raw string
		kind, raw, found = strings.Cut(rest, ".")
		if !found || kind != "session" && kind != "history" {
			return 0
		}
		value, err := strconv.ParseUint(raw, 16, 64)
		if err != nil || value == 0 {
			return 0
		}
		revision = value
	}
	removed := 0
	if kind != "history" {
		cache := selector.cache
		cache.mu.Lock()
		now := time.Now()
		if id != "" {
			state := cache.authGenerations[id]
			state.generation++
			state.expiresAt = now.Add(cache.ttl)
			cache.authGenerations[id] = state
		}
		for key, e := range cache.entries {
			if revision != 0 && e.bindingVersion == revision || id != "" && e.authID == id {
				if e.expiresAt.After(now) {
					removed++
				}
				e.signal.Revoke()
				delete(cache.entries, key)
			}
		}
		cache.mu.Unlock()
	}
	if kind != "session" && selector.historyMatcher != nil {
		selector.manualMu.Lock()
		count := selector.historyMatcher.Unbind(id, revision)
		if count > 0 {
			selector.manualHistoryVersion++
		}
		selector.manualMu.Unlock()
		removed += count
	}
	return removed
}
