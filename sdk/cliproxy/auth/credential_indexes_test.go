package auth

import (
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	web "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestIndexRebuildUsesRuntimeOwnerForReusedID(t *testing.T) {
	m := NewManager(nil, nil, nil)
	t.Cleanup(m.TrafficController().Close)
	persisted := chatGPTWebIdentityTestAuth("shared", "account", "user")
	persisted.Metadata["email"] = "old@example.invalid"
	live := &Auth{ID: "shared", Provider: "codex", Index: "new-index", Status: StatusActive}
	m.mu.Lock()
	m.replaceAuthsLocked(map[string]*Auth{"shared": live}, []*Auth{persisted}, true)
	owners := len(m.credentials.indexes.relations.identityOwners["email:old@example.invalid"])
	m.mu.Unlock()
	if owners != 0 {
		t.Fatal("the persisted email still belongs to the replacement runtime credential")
	}
	if got, ok := m.PersistedAuthByID("shared"); !ok || got.Provider != web.Provider {
		t.Fatal("rebuilding the runtime view discarded the independent storage snapshot")
	}
	if got, ok := m.GetByAuthIndex("new-index"); !ok || got.Provider != "codex" {
		t.Fatal("wrong runtime owner")
	}
}

func dueImageAccount(id string) *Auth {
	return &Auth{ID: id, Provider: web.Provider, Status: StatusActive, Metadata: map[string]any{
		"lifecycle_state": LifecycleStateActive, "quota_state": string(web.QuotaStateExhausted),
		"image_quota_reset_at": time.Now().Add(-time.Minute).Format(time.RFC3339Nano),
	}}
}

func TestImageScheduleHonorsNestedSessionCleanupDuringIndexRebuild(t *testing.T) {
	for _, pinned := range []bool{false, true} {
		t.Run(fmt.Sprintf("pinned=%t", pinned), func(t *testing.T) {
			m := NewManager(nil, nil, nil)
			t.Cleanup(m.TrafficController().Close)
			a := dueImageAccount("busy")
			m.mu.Lock()
			m.installAuthLocked(a.ID, a)
			m.mu.Unlock()
			selector := ""
			if pinned {
				selector = a.ID
			}
			m.beginSessionCleanup(a.ID)
			m.beginSessionCleanup(a.ID)
			m.mu.Lock()
			m.rebuildAuthIndexesLocked(nil, true)
			m.mu.Unlock()
			m.endSessionCleanup(a.ID)
			if requests := m.editCredentials().claimDueChatGPTWebImageQuotaChecks(time.Now(), selector); len(requests) != 0 {
				t.Fatal("a credential being cleaned up was requeued by the index rebuild")
			}
			m.endSessionCleanup(a.ID)
			if requests := m.editCredentials().claimDueChatGPTWebImageQuotaChecks(time.Now(), selector); len(requests) != 1 || requests[0].ID != a.ID {
				t.Fatal("the current installation was not rescheduled after the final cleanup")
			}
		})
	}
}

func BenchmarkRebuildCredentialIndexes(b *testing.B) {
	auths := make(map[string]*Auth, 1000)
	for i := 0; i < 1000; i++ {
		id := fmt.Sprintf("id-%d", i)
		auths[id] = &Auth{ID: id, Provider: "codex", Index: id, Status: StatusActive}
	}
	b.ReportAllocs()
	for b.Loop() {
		_ = buildManagerAuthIndexState(auths, nil, true, nil)
	}
}

func TestCredentialIndexesIncrementalAndRebuiltAgree(t *testing.T) {
	m := NewManager(nil, nil, nil)
	t.Cleanup(m.TrafficController().Close)
	rng := rand.New(rand.NewPCG(5, 87))
	root := t.TempDir()
	m.mu.Lock()
	defer m.mu.Unlock()
	cfg := &config.Config{AuthDir: root}
	m.runtimeConfig.Store(cfg)
	m.credentials.rebuildBackingPathIndexLocked(cfg)
	for i := range 180 {
		id := fmt.Sprintf("id-%02d", rng.IntN(12))
		switch {
		case i%17 == 0:
			cfg = &config.Config{AuthDir: filepath.Join(root, id)}
			m.runtimeConfig.Store(cfg)
			m.credentials.rebuildBackingPathIndexLocked(cfg)
		case i%4 == 0:
			m.removeAuthLocked(id)
		default:
			a := &Auth{ID: id, Provider: []string{"codex", "claude", "gemini", "chatgpt-web"}[rng.IntN(4)],
				Index: fmt.Sprintf("shared-%d", rng.IntN(3)), FileName: fmt.Sprintf("slot/%d.json", rng.IntN(4)),
				Status: StatusActive, Metadata: map[string]any{"email": id + "@example.invalid"}}
			if i%3 != 0 {
				a.Metadata["request_retry"] = rng.IntN(5)
			}
			if i%5 == 0 {
				a.Prefix = "local"
			}
			m.installAuthLocked(id, a)
		}
		next := buildManagerAuthIndexState(m.credentials.records, nil, false, cfg)
		// Revisions and pending route rechecks track publication history.
		// Compare only the materialized views, including reverse lookups.
		current := m.credentials.indexes
		for name, views := range map[string][2]any{
			"files": {current.files, next.files}, "providers": {current.providers, next.providers},
			"auth-index": {current.byIndex, next.byIndex}, "auth-id": {current.byID, next.byID},
			"management": {current.management, next.management}, "usage": {current.usage, next.usage},
			"relations": {current.relations, next.relations}, "plans": {current.plans, next.plans},
		} {
			if !reflect.DeepEqual(views[0], views[1]) {
				t.Fatalf("step %d (%s): %s differs from a fresh index", i, id, name)
			}
		}
	}
}

func TestQuotaScheduleReleasesStaleHeapAfterBulkRemoval(t *testing.T) {
	var idx imageQuotaSchedule
	now := time.Now()
	for i := range 4000 {
		idx.schedule(fmt.Sprint(i), "old", now)
	}
	for i := range 4000 {
		idx.unschedule(fmt.Sprint(i))
	}
	if idx.queue != nil || len(idx.checks) != 0 {
		t.Fatalf("empty schedule retains %d heap slots", cap(idx.queue))
	}
	idx.schedule("0", "new", now)
	if got := idx.claim(now, "", nil); len(got) != 0 || len(idx.queue) != 0 {
		t.Fatal("stale reservation survived replacement")
	}
}
