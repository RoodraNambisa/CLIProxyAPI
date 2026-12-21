package auth

import (
	"maps"
	"strconv"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/admission"
)

// CredentialTrafficSnapshot adds passive quota information to credential reads only.
// The version is opaque to clients and is scoped to the requested credential index.
type CredentialTrafficSnapshot struct {
	admission.Snapshot
	QuotaUnchanged   bool                   `json:"quota_unchanged,omitempty"`
	QuotaEnabled     *bool                  `json:"quota_observation_enabled,omitempty"`
	QuotaVersion     string                 `json:"quota_observation_version,omitempty"`
	QuotaObservation *CodexQuotaObservation `json:"quota_observation,omitempty"`
}

// CodexQuotaVersion binds the listing to one runtime credential, even when
// an account replacement reuses the same traffic index.
func (a *Auth) CodexQuotaVersion(enabled bool) string {
	if suffix := a.codexQuotaRevision(enabled); suffix != "" {
		return a.instanceID + "/" + suffix
	}
	return ""
}

func (a *Auth) codexQuotaRevision(enabled bool) string {
	if a == nil || a.instanceID == "" || a.RuntimeInstanceRetired() || !strings.EqualFold(strings.TrimSpace(a.Provider), "codex") {
		return ""
	}
	if !enabled {
		return "off"
	}
	if a.codexQuotaObservation == nil {
		return "0"
	}
	return strconv.FormatUint(a.codexQuotaObservation.version, 10)
}

// CredentialTraffic returns local traffic counters for the requested indexes.
func (m *Manager) CredentialTraffic(indexes []string, now time.Time) []admission.Snapshot {
	out := make([]admission.Snapshot, 0, len(indexes))
	for _, index := range indexes {
		if item, ok := m.credentialTrafficAt(index, now, false, ""); ok {
			out = append(out, item.Snapshot)
		}
	}
	return out
}

// CredentialTrafficWithQuota reuses the traffic lookup without polling providers.
// Clients with a matching version retain their existing observation.
func (m *Manager) CredentialTrafficWithQuota(indexes []string, now time.Time, enabled bool, known map[string]string) []CredentialTrafficSnapshot {
	out := make([]CredentialTrafficSnapshot, 0, len(indexes))
	for _, index := range indexes {
		if item, ok := m.credentialTrafficAt(index, now, enabled, known[index]); ok {
			out = append(out, item)
		}
	}
	return out
}

func (m *Manager) credentialTrafficAt(index string, now time.Time, enabled bool, known string) (CredentialTrafficSnapshot, bool) {
	m.mu.RLock()
	ids := m.credentials.owners(index)
	unique := len(ids) == 1
	var a Auth
	found := false
	for id := range ids {
		if current := m.credentials.get(id); current != nil {
			// Passive snapshots are immutable after publication. Only copy
			// the displayed fields of changed snapshots after unlocking.
			a = *current
			found = true
			break
		}
	}
	m.mu.RUnlock()
	if !found {
		return CredentialTrafficSnapshot{}, false
	}
	v := m.admission.Traffic.Lookup("credential", a.ID).Snapshot(now)
	v.ID = index
	summary, p := m.authRequestLimits(&a)
	v.Limit = p.concurrency
	v.RPMLimit = p.limit
	v.WindowMinutes = p.windowMinutes
	u := m.authRequestLimiter().usageAt(a.ID, p, now)
	v.WindowUsed = u.limit - u.remaining
	v.Source = summary.Source
	if p.limit == 0 {
		v.WindowUsed, v.WindowMinutes = int(v.CurrentMinute), 1
		if summary.Source == "fill_first" {
			v.RPMLimit = summary.Limit
			limiter := m.fillFirstLimiter()
			limiter.mu.Lock()
			if limiter.window == fillFirstMinuteWindow(now) {
				v.WindowUsed = limiter.counts[a.ID]
			} else {
				v.WindowUsed = 0
			}
			limiter.mu.Unlock()
		}
	}
	v.ConcurrencySource = summary.ConcurrencySource
	v.QueueScope = admissionRouteGroup(p.priority)
	v.Queued, _ = m.admission.Queue.Counts(v.QueueScope)
	item := CredentialTrafficSnapshot{Snapshot: v}
	if unique && known != "" {
		item.addQuota(&a, enabled, known)
	}
	return item, true
}

func (item *CredentialTrafficSnapshot) addQuota(a *Auth, enabled bool, known string) {
	scope, previous, ok := strings.Cut(known, "/")
	if !ok || scope != a.instanceID {
		return
	}
	revision := a.codexQuotaRevision(enabled)
	if revision == "" {
		return
	}
	if revision == previous {
		item.QuotaUnchanged = true
		return
	}
	item.QuotaEnabled = new(enabled)
	item.QuotaVersion = a.instanceID + "/" + revision
	if enabled && a.codexQuotaObservation != nil {
		item.QuotaObservation = a.codexQuotaObservation.trafficSummary()
	}
}

// Pool signals already contain just the two window measurements. Keep only
// displayed metadata and API balances at the root, without duplicating windows.
func (q *CodexQuotaObservation) trafficSummary() *CodexQuotaObservation {
	out := &CodexQuotaObservation{ObservedAt: q.ObservedAt, Source: q.Source, Signals: make(map[string]string)}
	for key, value := range q.Signals {
		switch key {
		case "X-Codex-Plan-Type", "X-Codex-Active-Limit", "X-Codex-Allowed", "X-Codex-Limit-Reached",
			"X-Codex-Credits-Has-Credits", "X-Codex-Credits-Unlimited", "X-Codex-Credits-Balance",
			"X-Ratelimit-Remaining-Requests", "X-Ratelimit-Remaining-Tokens",
			"X-Ratelimit-Reset-Requests", "X-Ratelimit-Reset-Tokens", "Retry-After":
			out.Signals[key] = value
		}
	}
	if len(out.Signals) == 0 && len(q.Pools) == 0 {
		return nil
	}
	out.Pools = make([]CodexQuotaPool, len(q.Pools))
	for i, pool := range q.Pools {
		out.Pools[i] = pool
		out.Pools[i].Signals = maps.Clone(pool.Signals)
	}
	return out
}
