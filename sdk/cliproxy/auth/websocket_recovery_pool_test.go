package auth

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/codexstate"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

func TestWebsocketRecoveryPoolLimits(t *testing.T) {
	const model = "ws-recovery-limits"
	for _, mode := range []string{"window", "concurrency", "fill RPM", "zero weight", "cooldown", "refresh", "caller priority"} {
		t.Run(mode, func(t *testing.T) {
			m := NewManager(nil, &FillFirstSelector{}, nil)
			m.RegisterExecutor(&routingPreviewExecutor{})
			cfg := &config.Config{}
			candidate := previewCredential("ws-recovery-other", 5)
			now := time.Now()
			switch mode {
			case "window":
				cfg.Routing.PerAuthRequestLimit = 1
				cfg.Routing.PerAuthRequestWindowMinutes = 5
			case "concurrency":
				cfg.Routing.PerAuthConcurrency = 1
			case "fill RPM":
				cfg.Routing.FillFirstPerAuthRPM = 1
			case "zero weight":
				cfg.Routing.PriorityOverrides = []config.RoutingPriorityOverride{{Priority: 5, Strategy: "weighted-round-robin"}}
				candidate.Attributes[AttributeWeight] = "0"
			case "cooldown":
				candidate.ModelStates = map[string]*ModelState{model: {Unavailable: true, NextRetryAfter: now.Add(time.Minute), Quota: QuotaState{Exceeded: true, NextRecoverAt: now.Add(2 * time.Minute)}}}
			}
			m.SetConfig(cfg)
			owner := registerPreviewAuth(t, m, previewCredential("ws-recovery-owner", 1), model)
			b := registerPreviewAuth(t, m, candidate, model)
			ctx := m.WithRoutingPolicySnapshot(t.Context())
			switch mode {
			case "window":
				if ok, _ := m.authRequestLimiter().tryAcquireAt(b.ID, m.routingAuthRequestLimitPolicyForAuth(b), now); !ok {
					t.Fatal("failed to fill request window")
				}
			case "concurrency":
				lease, ok := m.admission.Traffic.Acquire("credential", b.ID, 1)
				if !ok {
					t.Fatal("failed to acquire test slot")
				}
				defer lease.Release()
			case "fill RPM":
				if !m.fillFirstLimiter().tryAcquireAt(b.ID, 1, now) {
					t.Fatal("failed to fill RPM window")
				}
			case "refresh":
				m.scheduler.blockAuthRequestRefresh(b.ID)
			case "caller priority":
				ctx = context.WithValue(ctx, clientKeyPrioritySnapshotKey{}, &clientKeyPrioritySnapshot{owner: m.selectionPolicy().owner, policy: clientKeyPriorityPolicy{allowed: []int{1}}})
			}
			ready, next := m.websocketRecoveryPool(ctx, []string{"codex"}, model, core.Options{}, owner.ID)
			if ready {
				t.Fatal("ineligible credential advertised as a replay target")
			}
			if (mode == "fill RPM" || mode == "window" || mode == "cooldown") && !next.After(now) {
				t.Fatal("lost a known reset deadline")
			}
			if mode == "concurrency" && !next.IsZero() {
				t.Fatal("invented a deadline for a held concurrency slot")
			}
		})
	}
}

func TestWebsocketRecoveryPoolActualProvider(t *testing.T) {
	const model = "ws-recovery-remap"
	m := NewManager(nil, &RoundRobinSelector{}, nil)
	m.RegisterExecutor(&routingPreviewExecutor{provider: "catalog"})
	a := &Auth{ID: "ws-recovery-remap", Provider: "catalog", Status: StatusActive, Attributes: map[string]string{"provider_key": "runtime", "compat_name": "runtime", "api_key": "fixture"}}
	registerPreviewAuth(t, m, a, model)
	probe := func(provider string) bool {
		ready, _ := m.websocketRecoveryPool(t.Context(), []string{provider}, model, core.Options{}, "failed")
		return ready
	}
	if probe("catalog") || probe("runtime") {
		t.Fatal("a catalog entry without a matching runtime executor became eligible")
	}
	m.RegisterExecutor(&routingPreviewExecutor{provider: "runtime"})
	if !probe("runtime") || probe("catalog") {
		t.Fatal("selection must follow the named execution provider")
	}
}

func TestWebsocketRecoveryPoolDoesNotPick(t *testing.T) {
	const model = "ws-recovery-non-mutating"
	m := NewManager(nil, &FillFirstSelector{}, nil)
	m.SetConfig(&config.Config{Routing: config.RoutingConfig{PerAuthRequestLimit: 1, PerAuthConcurrency: 1}})
	x := &routingPreviewExecutor{}
	m.RegisterExecutor(x)
	a := registerPreviewAuth(t, m, previewCredential("ws-recovery-late-model", 1), "")
	// Registration may follow installation; the scheduler's cached set is empty.
	registry.GetGlobalRegistry().RegisterClient(a.ID, a.Provider, []*registry.ModelInfo{{ID: model}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(a.ID) })
	provider := m.scheduler.providers["codex"]
	before := len(provider.modelShards)
	for range 3 {
		ready, next := m.websocketRecoveryPool(t.Context(), []string{"codex"}, model, core.Options{SourceFormat: translator.FormatOpenAIResponse}, "failed")
		if !ready || !next.IsZero() {
			t.Fatal("healthy alternative lost")
		}
	}
	if len(provider.modelShards) != before || x.calls != 0 || x.refreshes != 0 {
		t.Fatal("preview selected or refreshed a credential")
	}
	if ok, _ := m.authRequestLimiter().tryAcquireAt(a.ID, m.routingAuthRequestLimitPolicyForAuth(a), time.Now()); !ok {
		t.Fatal("preview consumed capacity")
	}
}

func TestWebsocketRecoveryPoolWindowAndAttempts(t *testing.T) {
	const model = "ws-recovery-round"
	m := NewManager(nil, &RoundRobinSelector{}, nil)
	m.RegisterExecutor(&routingPreviewExecutor{})
	one := 1
	m.SetConfig(&config.Config{Routing: config.RoutingConfig{PriorityOverrides: []config.RoutingPriorityOverride{
		{Priority: 3, MaxRetryCredentials: &one},
	}}})
	owner := registerPreviewAuth(t, m, previewCredential("ws-recovery-first", 3), model)
	registerPreviewAuth(t, m, previewCredential("ws-recovery-same-tier", 3), model)
	providers := []string{"codex"}
	ctx := m.WithRoutingPolicySnapshot(t.Context())
	if ok, _ := m.websocketRecoveryPool(ctx, providers, model, core.Options{}, owner.ID); ok {
		t.Fatal("exhausted priority advertised another attempt")
	}
	other := registerPreviewAuth(t, m, previewCredential("ws-recovery-other-tier", 1), model)
	round := newRequestRoundState()
	round.markAttempted(owner)
	if ok, _ := m.websocketRecoveryPool(ctx, providers, model, core.Options{}, owner.ID, round); !ok {
		t.Fatal("another priority has an independent budget")
	}
	round.tried[other.ID] = struct{}{}
	if ok, _ := m.websocketRecoveryPool(ctx, providers, model, core.Options{}, owner.ID, round); ok {
		t.Fatal("a previously attempted alternative was offered again")
	}
}

func TestWebsocketRecoveryPoolGateAndEarliest(t *testing.T) {
	const model = "ws-recovery-gated"
	m := NewManager(nil, &RoundRobinSelector{}, nil)
	m.RegisterExecutor(&routingPreviewExecutor{})
	now := time.Now().UTC().Truncate(time.Second)
	cooled := func(name string, wait time.Duration) *Auth {
		a := previewCredential(name, 1)
		a.ModelStates = map[string]*ModelState{model: {Unavailable: true, NextRetryAfter: now.Add(wait)}}
		return registerPreviewAuth(t, m, a, model)
	}
	owner := cooled("ws-recovery-failed", 10*time.Minute)
	other := cooled("ws-recovery-earliest", time.Minute)
	gated := registerPreviewAuth(t, m, previewCredential("ws-recovery-hidden", 1), model)
	reg := registry.GetGlobalRegistry()
	gates := registry.ClientModelAvailability{other.ID: {model: {}}, gated.ID: {model: {}}}
	reg.SetClientModelAvailability(func() registry.ClientModelAvailability { return gates })
	t.Cleanup(func() { reg.SetClientModelAvailability(codexstate.Default.Availability) })
	reg.SuspendClientModel(other.ID, model, "quota")
	ok, retry := m.websocketRecoveryPool(t.Context(), []string{"codex"}, model, core.Options{}, owner.ID)
	if ok || !retry.Equal(now.Add(time.Minute)) {
		t.Fatalf("gated pool returned ready=%t retry=%v", ok, retry)
	}
}

func TestWebsocketRecoveryPoolAliasDoesNotRotate(t *testing.T) {
	const model = "ws-recovery-pool"
	m := newOpenAICompatPoolTestManager(t, model, []config.OpenAICompatibilityModel{
		{Name: "up-a", Alias: model}, {Name: "up-b", Alias: model},
	}, nil)
	a, _ := m.GetByID("pool-auth-" + t.Name())
	until := time.Now().Add(time.Hour).Truncate(time.Millisecond)
	a.ModelStates = map[string]*ModelState{
		"up-a": {Unavailable: true, NextRetryAfter: until},
		"up-b": {Unavailable: true, NextRetryAfter: until.Add(time.Minute)},
	}
	if _, err := m.Update(WithSkipPersist(t.Context()), a); err != nil {
		t.Fatal(err)
	}
	ok, retry := m.websocketRecoveryPool(t.Context(), []string{"pool"}, model, core.Options{}, "failed")
	if ok || !retry.Equal(until) || len(m.rotation.offsets) != 0 {
		t.Fatalf("empty pool or cursor changed: ready=%t retry=%v offsets=%v", ok, retry, m.rotation.offsets)
	}
}

func TestWebsocketRecoveryPoolUnavailableSnapshot(t *testing.T) {
	const model = "ws-recovery-unavailable"
	m := NewManager(nil, &RoundRobinSelector{}, nil)
	m.RegisterExecutor(&routingPreviewExecutor{})
	registerPreviewAuth(t, m, previewCredential("ws-recovery-ready", 1), model)
	check := func(ctx context.Context) {
		t.Helper()
		if ok, retry := m.websocketRecoveryPool(ctx, []string{"codex"}, model, core.Options{}, "failed"); ok || !retry.IsZero() {
			t.Fatalf("unusable snapshot returned ready=%t retry=%v", ok, retry)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	check(ctx)
	finish := m.BeginRoutingPublication()
	check(t.Context())
	finish()
	m.routingPolicy.Store(nil)
	check(t.Context())
}

func TestWebsocketRecoveryPoolCallerBudget(t *testing.T) {
	const model = "ws-recovery-caller"
	for _, rpm := range []int{1, 2} {
		m := NewManager(nil, &RoundRobinSelector{}, nil)
		m.RegisterExecutor(&routingPreviewExecutor{})
		cfg := clientPriorityConfig([]int{1}, nil)
		cfg.APIKeyGroups[0].ConcurrencyLimit = 1
		cfg.APIKeyGroups[0].RPMLimit = rpm
		m.SetConfig(cfg)
		registerPreviewAuth(t, m, previewCredential(fmt.Sprintf("ws-client-%d", rpm), 1), model)
		ctx, release, err := m.BeginClientRequest(clientPriorityContext(t, "priority-fixture"), nil)
		if err != nil {
			t.Fatal(err)
		}
		ok, _ := m.websocketRecoveryPool(ctx, []string{"codex"}, model, core.Options{}, "failed")
		release()
		if ok != (rpm > 1) {
			t.Fatalf("caller budget %d returned available=%t", rpm, ok)
		}
	}
}

func TestWebsocketRecoveryPoolUploadCooldown(t *testing.T) {
	const model = "ws-recovery-upload"
	m := NewManager(nil, &RoundRobinSelector{}, nil)
	m.RegisterExecutor(&routingPreviewExecutor{provider: "chatgpt-web"})
	other := previewCredential("ws-recovery-upload", 1)
	other.Provider = "chatgpt-web"
	until := time.Now().UTC().Truncate(time.Second).Add(time.Hour)
	other.Metadata[chatGPTWebUploadResetKey] = until.Format(time.RFC3339)
	registerPreviewAuth(t, m, other, model)
	for _, upload := range []bool{true, false} {
		opts := core.Options{Metadata: map[string]any{core.ChatGPTWebUploadRequiredMetadataKey: upload}}
		ok, retry := m.websocketRecoveryPool(t.Context(), []string{"chatgpt-web"}, model, opts, "failed")
		if ok == upload || upload && !retry.Equal(until) {
			t.Fatalf("upload=%t ready=%t reset=%v", upload, ok, retry)
		}
	}
}

func TestWebsocketRecoveryPoolLiveIndex(t *testing.T) {
	m := NewManager(nil, &FillFirstSelector{}, nil)
	const count = 1024
	ids := make(map[string]struct{}, count)
	for i := range count {
		ids[fmt.Sprint(i)] = struct{}{}
	}
	m.credentials.indexes.providers.ids["codex"] = ids
	seen := 0
	for id := range m.readCredentials().recoveryIDs(m.scheduler.recoverySources([]string{"codex"})) {
		if !m.mu.TryLock() {
			t.Fatal("manager lock held across preview")
		}
		delete(ids, id)
		m.mu.Unlock()
		seen++
	}
	if seen != count {
		t.Fatalf("visited %d of %d credentials", seen, count)
	}
}

func BenchmarkWebsocketRecoveryFirstCandidate(b *testing.B) {
	for _, count := range []int{10, 100000} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			m := NewManager(nil, &FillFirstSelector{}, nil)
			ids := make(map[string]struct{}, count)
			for i := range count {
				ids[fmt.Sprint(i)] = struct{}{}
			}
			m.credentials.indexes.providers.ids["codex"] = ids
			providers := []string{"codex"}
			b.ReportAllocs()
			for b.Loop() {
				for range m.readCredentials().recoveryIDs(m.scheduler.recoverySources(providers)) {
					break
				}
			}
		})
	}
}

func TestWebsocketRecoveryLocalRPMDoesNotReplay(t *testing.T) {
	const model = "ws-recovery-local-rpm"
	m := NewManager(nil, &FillFirstSelector{}, nil)
	m.SetConfig(&config.Config{Routing: config.RoutingConfig{FillFirstPerAuthRPM: 1}})
	x := &authFallbackExecutor{id: "codex"}
	m.RegisterExecutor(x)
	owner := registerPreviewAuth(t, m, previewCredential("ws-recovery-rpm", 1), model)
	now := time.Now()
	m.fillFirstLimiter().now = func() time.Time { return now }
	m.fillFirstLimiter().tryAcquireAt(owner.ID, 1, now)
	turn := &core.WebsocketTurn{Transfer: "incremental", PreviousAuthID: owner.ID, AllowRecovery: true}
	ctx := core.WithWebsocketTurn(core.WithDownstreamWebsocket(WithSkipPersist(t.Context())), turn)
	opts := core.Options{Metadata: map[string]any{core.PinnedAuthMetadataKey: owner.ID}}
	_, err := m.ExecuteStream(ctx, []string{"codex"}, core.Request{Model: model}, opts)
	if queueCapacityBlock(err) == nil || turn.Recovery.Load() != nil || len(x.StreamCalls()) != 0 {
		t.Fatalf("local RPM limit must stay local: err=%v recovery=%v calls=%v", err, turn.Recovery.Load(), x.StreamCalls())
	}
}

func TestWebsocketRecoveryFailureGuards(t *testing.T) {
	const model = "ws-recovery-guard"
	m := NewManager(nil, &RoundRobinSelector{}, nil)
	m.RegisterExecutor(&routingPreviewExecutor{})
	owner := registerPreviewAuth(t, m, previewCredential("ws-recovery-pin", 1), model)
	turn := &core.WebsocketTurn{Transfer: "incremental", PreviousAuthID: owner.ID, AllowRecovery: true}
	ctx := core.WithWebsocketTurn(m.WithRoutingPolicySnapshot(t.Context()), turn)
	opts := core.Options{Metadata: map[string]any{core.PinnedAuthMetadataKey: owner.ID}}
	rejection := &Error{HTTPStatus: http.StatusTooManyRequests, Message: "busy"}
	observe := func(id string, err error, strict bool) bool {
		m.observeWebsocketFailure(ctx, []string{"codex"}, model, opts, id, err, strict)
		pool := turn.Recovery.Load()
		return pool != nil && pool.Alternative
	}
	if observe("", rejection, false) {
		t.Fatal("the pinned owner counted as its own alternative")
	}
	registerPreviewAuth(t, m, previewCredential("ws-recovery-other", 1), model)
	if !observe(owner.ID, rejection, false) {
		t.Fatal("missing real alternative")
	}
	if observe(owner.ID, rejection, true) {
		t.Fatal("strict affinity retained a replay hint")
	}
	if observe("different-owner", rejection, false) {
		t.Fatal("inconsistent owner permitted replay")
	}
	for _, err := range []error{newAuthRPMLimitedError(time.Minute), newAuthRequestLimitedError(authRequestLimitBlock{concurrency: 1})} {
		if observe("", fmt.Errorf("selection: %w", err), false) {
			t.Fatal("local admission limit requested replay")
		}
	}
}
