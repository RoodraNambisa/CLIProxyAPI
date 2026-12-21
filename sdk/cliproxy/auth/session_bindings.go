package auth

import (
	"crypto/rand"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/session"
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

// bindingRecord stays local. Cache keys can carry caller identifiers, so
// management rows contain only provider, model and a selector-local handle.
type bindingRecord struct {
	key, id  string
	revision uint64
	expires  time.Time
}

func (s *SessionAffinitySelector) sessionRecords(owners map[string]struct{}) []bindingRecord {
	cache := s.cache
	cache.mu.RLock()
	defer cache.mu.RUnlock()
	now := time.Now()
	var records []bindingRecord
	if owners == nil {
		records = make([]bindingRecord, 0, len(cache.entries))
	}
	for key, e := range cache.entries {
		if owners != nil {
			if _, ok := owners[e.authID]; !ok {
				continue
			}
		}
		if e.expiresAt.After(now) && e.authGeneration == cache.authGenerations[e.authID].generation {
			records = append(records, bindingRecord{key, e.authID, e.bindingVersion, e.expiresAt})
		}
	}
	return records
}

// Resolve the owner set before entering the session cache. An empty filter
// must stay distinct from a filter that matches no credential.
func (v credentialReader) bindingOwners(index string) map[string]struct{} {
	v.guard.RLock()
	defer v.guard.RUnlock()
	return maps.Clone(v.directory.owners(index))
}

func (v credentialReader) bindIndexes(rows []SessionBinding, entries []bindingRecord, history []session.HistoryBinding) {
	v.guard.RLock()
	defer v.guard.RUnlock()
	for i := range entries {
		rows[i].AuthIndex = v.directory.indexFor(entries[i].id)
	}
	for i := range history {
		rows[len(entries)+i].AuthIndex = v.directory.indexFor(history[i].AuthID)
	}
}

func (m *Manager) SessionBindings(index string) ([]SessionBinding, bool) {
	if m == nil {
		return []SessionBinding{}, false
	}
	selector, ok := m.selectorForContext().(*SessionAffinitySelector)
	if !ok || selector == nil || selector.cache == nil {
		return []SessionBinding{}, false
	}
	return selector.bindingRows(m.readCredentials(), index), true
}

func (selector *SessionAffinitySelector) bindingRows(view credentialReader, index string) []SessionBinding {
	var owners map[string]struct{}
	if index != "" {
		owners = view.bindingOwners(index)
		if len(owners) == 0 {
			return []SessionBinding{}
		}
	}
	entries := selector.sessionRecords(owners)
	history := selector.historyMatcher.Bindings()
	if owners != nil {
		history = slices.DeleteFunc(history, func(e session.HistoryBinding) bool { _, keep := owners[e.AuthID]; return !keep })
	}
	rows := make([]SessionBinding, len(entries)+len(history))
	// The owner filter bounds the snapshot. Recheck every retained identity
	// against the same directory revision after releasing both cache locks.
	view.bindIndexes(rows, entries, history)
	// Both locks are released before formatting or sorting the result.
	out := rows[:0]
	for i, e := range entries {
		provider, remaining, found := strings.Cut(e.key, "::")
		end := strings.LastIndex(remaining, "::")
		if !found || end < 0 {
			continue
		}
		authIndex := rows[i].AuthIndex
		if index != "" && index != authIndex {
			continue
		}
		out = append(out, selector.bindingRow("session", authIndex, provider, remaining[end+2:], e.revision, e.expires))
	}
	for i, e := range history {
		authIndex := rows[len(entries)+i].AuthIndex
		if index != "" && index != authIndex {
			continue
		}
		out = append(out, selector.bindingRow("history", authIndex, "", "", e.Revision, e.Expires))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].SessionID < out[j].SessionID })
	return out
}

func (s *SessionAffinitySelector) bindingRow(kind, index, provider, model string, revision uint64, expires time.Time) SessionBinding {
	var digits [16]byte
	var key strings.Builder
	key.Grow(len(s.bindingPrefix) + len(kind) + 1 + len(digits))
	key.WriteString(s.bindingPrefix)
	key.WriteString(kind)
	key.WriteByte('.')
	key.Write(strconv.AppendUint(digits[:0], revision, 16))
	return SessionBinding{key.String(), index, provider, model, kind, expires.UTC()}
}

func (v credentialReader) uniqueBindingID(index string) string {
	v.guard.RLock()
	defer v.guard.RUnlock()
	if a := v.directory.uniqueAuthLocked(index); a != nil {
		return a.ID
	}
	return ""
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
		id = m.readCredentials().uniqueBindingID(index)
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
