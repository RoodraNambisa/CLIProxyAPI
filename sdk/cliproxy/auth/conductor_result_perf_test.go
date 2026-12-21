package auth

import (
	"context"
	"net/http"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
)

// Model results must keep the same catalog revision semantics as rebuilding
// both projections, including when a management-visible edit is already pending.
func TestResultWritebackCatalogMatchesFullProjection(t *testing.T) {
	m := NewManager(nil, nil, nil)
	t.Cleanup(m.TrafficController().Close)
	ctx := WithSkipPersist(t.Context())
	a, err := m.Register(ctx, &Auth{ID: "result-catalog", Provider: "codex", Status: StatusActive,
		Attributes: map[string]string{"note": " initial ", "priority": "5"},
		Metadata:   map[string]any{"type": "codex", "email": "test@example.invalid", "plan_type": "demo", "note": "initial"}})
	if err != nil {
		t.Fatal(err)
	}
	success := resultForAuth(a, a.Provider, "result-model(high)", true)
	for _, tc := range []struct {
		name string
		edit func(*Auth)
	}{
		{"stable", func(*Auth) {}},
		{"attribute", func(x *Auth) { x.Attributes["priority"] = " 7 " }},
		{"trimmed", func(x *Auth) { x.Attributes["priority"] = "7" }},
		{"removed", func(x *Auth) { delete(x.Attributes, "note") }},
		{"metadata", func(x *Auth) { x.Metadata["note"] = "new" }},
		{"metadata-removed", func(x *Auth) { delete(x.Metadata, "note") }},
		{"plan-fallback", func(x *Auth) { delete(x.Metadata, "plan_type") }},
		{"plan-explicit", func(x *Auth) { x.Metadata["plan_type"] = "changed" }},
		{"usage-only", func(x *Auth) { delete(x.Metadata, "email"); x.Attributes["account_email"] = "first@example.invalid" }},
		{"usage-only-change", func(x *Auth) { x.Attributes["account_email"] = "second@example.invalid" }},
		{"label", func(x *Auth) { x.Label = "new label" }},
		{"file", func(x *Auth) { x.FileName = "catalog-file.json" }},
		{"scalar-type", func(x *Auth) { x.Metadata["priority"] = int64(7) }},
		{"value-type", func(x *Auth) { x.Metadata["priority"] = float64(7) }},
		{"nested", func(x *Auth) { x.Metadata["note"] = []any{"excluded"} }},
		{"secret", func(x *Auth) { x.Metadata["access_token"] = "synthetic-hidden" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m.mu.Lock()
			current := m.credentials.records[a.ID]
			tc.edit(current)
			prev := m.credentials.indexes.management[a.ID]
			revision := m.credentials.indexes.revision
			expected := managementAuthCatalogSummary(current, m.credentials.indexes.plans[a.ID])
			usage := usageAuthInfoLocked(current, current.Index)
			if !reflect.DeepEqual(prev, expected) || m.credentials.indexes.usage[a.ID] != usage {
				revision++
			}
			m.mu.Unlock()

			m.markExecutionResult(ctx, success)
			m.mu.RLock()
			defer m.mu.RUnlock()
			if m.credentials.indexes.revision != revision || !reflect.DeepEqual(expected, m.credentials.indexes.management[a.ID]) || m.credentials.indexes.usage[a.ID] != usage {
				t.Fatal("result left an inconsistent catalog or changed its revision")
			}
			if x := m.credentials.records[a.ID]; x.UpdatedAt.IsZero() || x.ModelStates["result-model"] == nil || !x.ModelStates["result-model"].UpdatedAt.Equal(x.UpdatedAt) {
				t.Fatal("success timestamps lost")
			}
		})
	}
}

func TestResultWritebackUsesInstalledWebProvider(t *testing.T) {
	for _, provider := range []string{"", "codex", "chatgpt-web"} {
		t.Run("provider-"+provider, func(t *testing.T) {
			m := NewManager(nil, nil, nil)
			t.Cleanup(m.TrafficController().Close)
			a, err := m.Register(t.Context(), resultPersistenceTestAuth("result-web-"+provider, 3))
			if err != nil {
				t.Fatal(err)
			}
			reg := registry.GetGlobalRegistry()
			reg.RegisterClient(a.ID, a.Provider, []*registry.ModelInfo{
				{ID: "result-web-visible", UpstreamID: "result-web-upstream"},
				{ID: "result-web-image", Type: registry.OpenAIImageModelType},
			})
			t.Cleanup(func() { reg.UnregisterClient(a.ID) })
			m.markExecutionResult(t.Context(), resultForAuth(a, provider, "result-web-upstream(high)", true))
			m.markExecutionResult(t.Context(), resultForAuth(a, provider, "result-web-removed", true))
			current, _ := m.GetByID(a.ID)
			if current.ModelStates["result-web-upstream"] == nil || current.ModelStates["result-web-removed"] != nil {
				t.Fatal("dynamic upstream membership changed")
			}
			failure := resultForAuth(a, provider, "result-web-visible", false)
			failure.Error = &Error{HTTPStatus: http.StatusTooManyRequests, Code: "chatgpt_web_image_quota"}
			m.markExecutionResult(t.Context(), failure)
			current, _ = m.GetByID(a.ID)
			if state := current.ModelStates["result-web-image"]; state == nil || !state.Quota.Exceeded {
				t.Fatal("registered image quota projection lost")
			}
		})
	}
}

type resultWritebackCounter struct {
	NoopHook
	count atomic.Int64
}

func (h *resultWritebackCounter) OnResult(context.Context, Result) { h.count.Add(1) }

func TestResultWritebackConcurrentStrikesAndLateSuccess(t *testing.T) {
	hook := &resultWritebackCounter{}
	m := NewManager(nil, nil, hook)
	t.Cleanup(m.TrafficController().Close)
	a, err := m.Register(t.Context(), &Auth{ID: "result-concurrent", Provider: "codex", Status: StatusActive})
	if err != nil {
		t.Fatal(err)
	}
	const model = "result-concurrent-model"
	success := resultForAuth(a, a.Provider, model, true)
	failure := resultForAuth(a, a.Provider, model, false)
	delay := time.Hour
	failure.RetryAfter = &delay
	failure.Error = &Error{HTTPStatus: 429, Message: "fixture limited"}
	ctx := t.Context()
	m.markExecutionResult(ctx, failure)
	const rounds = 12
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			for range rounds {
				m.markExecutionResult(ctx, success)
			}
		})
		wg.Go(func() {
			for range rounds {
				m.markExecutionResult(ctx, failure)
			}
		})
	}
	wg.Wait()
	current, _ := m.GetByID(a.ID)
	want := 2*rounds + 1
	if state := current.ModelStates[model]; state == nil || state.Quota.StrikeCount != want || !state.NextRetryAfter.After(time.Now()) || !state.Unavailable || current.Quota.StrikeCount != want {
		t.Fatal("late result cleared the concurrent cooldown")
	}
	if m.AuthErrorHistory(a.ID, false).Total != uint64(want) || hook.count.Load() != 4*rounds+1 {
		t.Fatal("accepted result count changed")
	}
	m.MarkResult(ctx, success.Result)
	current, _ = m.GetByID(a.ID)
	if current.Status != StatusActive || current.Unavailable || current.Quota.Exceeded || current.ModelStates[model].Quota.StrikeCount != 0 {
		t.Fatal("explicit SDK recovery failed")
	}
}

// A clean catalog does not imply the registry is clear or the credential is
// durable. Keep the original commit, registry and hook ordering on both paths.
func TestResultWritebackPersistenceOrderAndRetirement(t *testing.T) {
	for _, scenario := range []string{"saved", "failed"} {
		t.Run(scenario, func(t *testing.T) {
			const model = "result-writeback-durability"
			item := &Auth{ID: "result-writer-" + scenario, Provider: "codex", Status: StatusActive, Metadata: map[string]any{"type": "codex", "access_token": "fixture"}}
			inner := newResultPersistenceTestStore(1, 1, item)
			unblock := make(chan struct{})
			release := sync.OnceFunc(func() { close(unblock) })
			defer release()
			inner.blockSaves = true
			inner.saveStarted = make(chan string, 1)
			inner.releaseSave = unblock
			inner.forceFirstStale = scenario == "failed"
			hook := &resultWritebackCounter{}
			m := NewManager(&resultPersistencePlainStore{inner: inner}, nil, hook)
			t.Cleanup(m.TrafficController().Close)
			a, err := m.Register(WithSkipPersist(t.Context()), item)
			if err != nil {
				t.Fatal(err)
			}
			reg := registry.GetGlobalRegistry()
			reg.RegisterClient(a.ID, a.Provider, []*registry.ModelInfo{{ID: model}})
			t.Cleanup(func() { reg.UnregisterClient(a.ID) })
			reg.SuspendClientModel(a.ID, model, "pending")
			reg.SetModelQuotaExceeded(a.ID, model)
			result := resultForAuth(a, a.Provider, model, true)
			finished := make(chan struct{})
			go func() { defer close(finished); m.markExecutionResult(t.Context(), result) }()
			select {
			case <-inner.saveStarted:
			case <-time.After(3 * time.Second):
				t.Fatal("success did not start persistence")
			}
			if hook.count.Load() != 0 || reg.GetModelCount(model) != 0 {
				t.Fatal("published before persistence completed")
			}
			current, _ := m.GetByID(a.ID)
			if current.ModelStates[model] == nil {
				t.Fatal("result was not applied before persistence")
			}
			release()
			select {
			case <-finished:
			case <-time.After(3 * time.Second):
				t.Fatal("result did not finish")
			}
			if hook.count.Load() != 1 || reg.GetModelCount(model) != 1 || inner.calls() != 1 {
				t.Fatal("result completion was suppressed or duplicated")
			}
			if stored := inner.snapshot(a.ID); (stored.ModelStates[model] != nil) != (scenario == "saved") {
				t.Fatal("wrong durable model state")
			}

			replacement := current.Clone()
			replacement.Metadata["access_token"] = "replacement"
			replacement.ModelStates = nil
			replaced, err := m.Update(WithForceRuntimeReplacement(WithSkipPersist(t.Context())), replacement)
			if err != nil || replaced.RuntimeInstanceID() == a.RuntimeInstanceID() {
				t.Fatal("fixture did not replace instance", err)
			}
			reg.SuspendClientModel(a.ID, model, "newer suspension")
			revision := m.ManagementAuthCatalogRevision()
			m.markExecutionResult(t.Context(), result)
			if hook.count.Load() != 1 || inner.calls() != 1 || reg.GetModelCount(model) != 0 || revision != m.ManagementAuthCatalogRevision() {
				t.Fatal("retired result affected the replacement")
			}
		})
	}
}
