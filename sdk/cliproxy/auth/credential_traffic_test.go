package auth

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func registerTrafficFixture(t testing.TB, m *Manager, name, provider string) *Auth {
	t.Helper()
	a, err := m.Register(t.Context(), &Auth{ID: name, Provider: provider, Attributes: map[string]string{"runtime_only": "true"}})
	if err != nil {
		t.Fatal(err)
	}
	a.EnsureIndex()
	return a
}

func TestCredentialTrafficQuotaUsesScopedVersions(t *testing.T) {
	m := NewManager(nil, nil, nil)
	defer m.TrafficController().Close()
	a := registerTrafficFixture(t, m, "first", "codex")
	b := registerTrafficFixture(t, m, "second", "codex")
	other := registerTrafficFixture(t, m, "other", "claude")
	now := time.Now()
	ids := []string{a.Index, "unknown", b.Index, other.Index}
	plain := m.CredentialTraffic(ids, now)
	baseline := map[string]string{a.Index: a.CodexQuotaVersion(true), b.Index: b.CodexQuotaVersion(true), other.Index: "invalid"}
	first := m.CredentialTrafficWithQuota(ids, now, true, baseline)
	if len(first) != 3 || len(plain) != 3 || !first[0].QuotaUnchanged ||
		first[0].QuotaObservation != nil || first[0].QuotaVersion != "" || first[2].QuotaEnabled != nil {
		t.Fatalf("idle or non-Codex snapshot: %+v", first)
	}
	for i, row := range first {
		if row.Snapshot != plain[i] {
			t.Fatal("traffic fields changed")
		}
	}
	publish := func(auth *Auth, at time.Time, source string, headers http.Header) {
		t.Helper()
		if !m.recordCodexQuotaObservation(auth.ID, auth.RuntimeInstanceID(), source, headers, at) {
			t.Fatal("observation rejected")
		}
	}
	publish(a, now, "http", http.Header{
		"X-Codex-Secondary-Used-Percent": {"0"}, "X-Codex-Secondary-Window-Minutes": {"10080"},
		"X-RateLimit-Extra": {"private-fixture"}, "Set-Cookie": {"private-fixture"},
	})
	publish(b, now, "http", http.Header{
		"X-RateLimit-Remaining-Requests": {"22"}, "X-RateLimit-Reset-Requests": {"10s"},
		"X-RateLimit-Remaining-Tokens": {"0"}, "X-RateLimit-Reset-Tokens": {"21ms"},
	})
	rows := m.CredentialTrafficWithQuota(ids, now, true, baseline)
	q := rows[0].QuotaObservation
	if q == nil || len(q.Signals) != 0 || len(q.Pools) != 1 || q.Pools[0].Signals["X-Codex-Secondary-Used-Percent"] != "0" ||
		rows[0].QuotaVersion == "" || rows[1].QuotaVersion == "" || rows[1].QuotaObservation == nil || len(rows[1].QuotaObservation.Signals) != 4 {
		t.Fatalf("missing scoped observations: %+v, %+v", q, rows[1].QuotaObservation)
	}
	encoded, err := json.Marshal(rows)
	if err != nil || strings.Contains(string(encoded), "private-fixture") || strings.Count(string(encoded), "X-Codex-Secondary-Used-Percent") != 1 {
		t.Fatal("summary exposed extra or duplicated signals")
	}
	known := map[string]string{a.Index: rows[0].QuotaVersion, b.Index: rows[1].QuotaVersion}
	q.Pools[0].Signals["X-Codex-Secondary-Used-Percent"] = "bad"
	rows[1].QuotaObservation.Signals["X-Ratelimit-Remaining-Tokens"] = "bad"
	unchanged := m.CredentialTrafficWithQuota([]string{b.Index, a.Index}, now, true, known)
	for _, item := range unchanged {
		if item.QuotaObservation != nil || !item.QuotaUnchanged || item.QuotaVersion != "" {
			t.Fatal("unchanged observation transferred twice")
		}
	}
	// A late WebSocket update can add a second pool without moving the top-level clock.
	publish(a, now.Add(-time.Second), "websocket", http.Header{"X-Codex-Code-Review-Primary-Used-Percent": {"19"}})
	fresh := m.CredentialTrafficWithQuota(ids, now, true, known)
	q = fresh[0].QuotaObservation
	if fresh[0].QuotaVersion == known[a.Index] || fresh[1].QuotaObservation != nil || q == nil || len(q.Pools) != 2 ||
		!q.ObservedAt.Equal(now) || q.Pools[1].Source != "websocket" || q.Pools[0].Signals["X-Codex-Secondary-Used-Percent"] != "0" {
		t.Fatalf("out-of-order pool update or detached copy failed: %+v", q)
	}
	onlyB := m.CredentialTrafficWithQuota([]string{b.Index}, now, true, baseline)
	if len(onlyB) != 1 || onlyB[0].QuotaObservation.Signals["X-Ratelimit-Remaining-Tokens"] != "0" {
		t.Fatal("API signals not detached")
	}
	off := m.CredentialTrafficWithQuota(ids, now, false, known)
	if off[0].QuotaEnabled == nil || *off[0].QuotaEnabled || off[0].QuotaObservation != nil || off[0].QuotaVersion != a.CodexQuotaVersion(false) {
		t.Fatal("disabled observation exposed cached data")
	}
	replaced, err := m.Register(t.Context(), a.CloneWithoutRuntimeInstance())
	if err != nil || replaced.EnsureIndex() != a.Index {
		t.Fatal("failed to replace same-index credential")
	}
	current := m.CredentialTrafficWithQuota(ids, now, true, known)
	if current[0].QuotaObservation != nil || current[0].QuotaVersion != "" {
		t.Fatal("new credential instance inherited stale balance")
	}
	newBaseline := map[string]string{a.Index: replaced.CodexQuotaVersion(true)}
	publish(replaced, now, "http", http.Header{"X-Codex-Secondary-Used-Percent": {"99"}})
	if wrong := m.CredentialTrafficWithQuota(ids, now, true, known)[0]; wrong.QuotaObservation != nil || wrong.QuotaUnchanged || wrong.QuotaVersion != "" {
		t.Fatal("old page received quota from a new account using the same index")
	}
	if m.CredentialTrafficWithQuota(ids, now, true, newBaseline)[0].QuotaObservation == nil {
		t.Fatal("replacement reused a previous version")
	}
	publish(b, now.Add(time.Second), "http", http.Header{"X-Ratelimit-Limit-Requests": {"10"}})
	empty := m.CredentialTrafficWithQuota(ids, now, true, known)[1]
	if empty.QuotaObservation != nil || empty.QuotaVersion == "" || empty.QuotaUnchanged {
		t.Fatal("non-displayable observation did not clear prior balances")
	}
	known[b.Index] = empty.QuotaVersion
	if !m.CredentialTrafficWithQuota(ids, now, true, known)[1].QuotaUnchanged {
		t.Fatal("empty summary retransmitted")
	}

}

func TestCredentialTrafficQuotaIgnoresAmbiguousIndex(t *testing.T) {
	m := NewManager(nil, nil, nil)
	defer m.TrafficController().Close()
	known := map[string]string{}
	for _, id := range []string{"one", "two"} {
		a, err := m.Register(t.Context(), &Auth{ID: id, Provider: "codex", Attributes: map[string]string{"config_usage_index": "shared"}})
		if err != nil {
			t.Fatal(err)
		}
		if a.EnsureIndex() != "shared" {
			t.Fatal("test credentials must share the same index")
		}
		known["shared"] = a.CodexQuotaVersion(true)
		m.recordCodexQuotaObservation(a.ID, a.RuntimeInstanceID(), "http", http.Header{"X-Codex-Primary-Used-Percent": {"10"}}, time.Now())
	}
	rows := m.CredentialTrafficWithQuota([]string{"shared"}, time.Now(), true, known)
	if len(rows) != 1 || rows[0].QuotaObservation != nil || rows[0].QuotaEnabled != nil || rows[0].QuotaVersion != "" || rows[0].QuotaUnchanged {
		t.Fatal("ambiguous index must only expose existing traffic fields")
	}
}

func TestCredentialTrafficQuotaConcurrentReaders(t *testing.T) {
	m := NewManager(nil, nil, nil)
	defer m.TrafficController().Close()
	a := registerTrafficFixture(t, m, "live", "codex")
	base := time.Now()
	ids := []string{a.Index}
	var wg sync.WaitGroup
	for worker := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			known := map[string]string{a.Index: a.CodexQuotaVersion(true)}
			for n := range 40 {
				if worker%2 == 0 {
					m.recordCodexQuotaObservation(a.ID, a.RuntimeInstanceID(), "http", http.Header{"X-Codex-Primary-Used-Percent": {fmt.Sprint(n)}}, base.Add(time.Duration(n)*time.Millisecond))
				} else {
					item := m.CredentialTrafficWithQuota(ids, base, true, known)[0]
					if item.QuotaObservation != nil {
						known[a.Index] = item.QuotaVersion
						if _, err := json.Marshal(item); err != nil {
							t.Error(err)
						}
					}
				}
			}
		}()
	}
	wg.Wait()
	current, _ := m.GetByID(a.ID)
	got := m.CredentialTrafficWithQuota(ids, base, true, map[string]string{a.Index: a.CodexQuotaVersion(true)})[0]
	if got.QuotaObservation == nil || !reflect.DeepEqual(got.QuotaObservation.Pools, current.CodexQuotaSnapshot().Pools) {
		t.Fatal("traffic and credential pools diverged")
	}
}

func BenchmarkCredentialTrafficQuota(b *testing.B) {
	m := NewManager(nil, nil, nil)
	defer m.TrafficController().Close()
	now := time.Now()
	ids := make([]string, 200)
	initial := map[string]string{}
	for i := range ids {
		a := registerTrafficFixture(b, m, fmt.Sprintf("traffic-%d", i), "codex")
		ids[i] = a.Index
		initial[a.Index] = a.CodexQuotaVersion(true)
		m.recordCodexQuotaObservation(a.ID, a.RuntimeInstanceID(), "http", http.Header{
			"X-Codex-Primary-Used-Percent": {"30"}, "X-Codex-Primary-Window-Minutes": {"300"},
			"X-Codex-Secondary-Used-Percent": {"67"}, "X-Codex-Secondary-Window-Minutes": {"10080"},
		}, now)
	}
	known := map[string]string{}
	for _, row := range m.CredentialTrafficWithQuota(ids, now, true, initial) {
		known[row.ID] = row.QuotaVersion
	}
	for _, mode := range []string{"traffic", "initial", "unchanged", "one_changed"} {
		b.Run(mode, func(b *testing.B) {
			versions := known
			if mode == "initial" {
				versions = initial
			}
			if mode == "one_changed" {
				versions = maps.Clone(known)
				versions[ids[0]] = initial[ids[0]]
			}
			b.ReportAllocs()
			var size int
			for b.Loop() {
				var items any
				if mode == "traffic" {
					items = m.CredentialTraffic(ids, now)
				} else {
					items = m.CredentialTrafficWithQuota(ids, now, true, versions)
				}
				data, err := json.Marshal(items)
				if err != nil {
					b.Fatal(err)
				}
				size = len(data)
			}
			b.ReportMetric(float64(size), "bytes/batch")
		})
	}
}
