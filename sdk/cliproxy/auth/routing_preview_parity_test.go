package auth

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/admission"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

type routingPreviewExecutor struct {
	calls, refreshes int
	provider         string
}

func (x *routingPreviewExecutor) Identifier() string {
	if x.provider != "" {
		return x.provider
	}
	return "codex"
}

func (x *routingPreviewExecutor) unauthorized() error {
	x.calls++
	return &Error{HTTPStatus: 401, Message: "expired fixture", Code: "auth_unavailable"}
}

func (x *routingPreviewExecutor) Execute(context.Context, *Auth, core.Request, core.Options) (core.Response, error) {
	return core.Response{}, x.unauthorized()
}

func (x *routingPreviewExecutor) ExecuteStream(context.Context, *Auth, core.Request, core.Options) (*core.StreamResult, error) {
	return nil, x.unauthorized()
}

func (x *routingPreviewExecutor) CountTokens(context.Context, *Auth, core.Request, core.Options) (core.Response, error) {
	return core.Response{}, x.unauthorized()
}

func (x *routingPreviewExecutor) Refresh(_ context.Context, a *Auth) (*Auth, error) {
	x.refreshes++
	return a, nil
}

func (x *routingPreviewExecutor) HttpRequest(context.Context, *Auth, *http.Request) (*http.Response, error) {
	panic("unexpected transport")
}

func (x *routingPreviewExecutor) ShouldRecoverUnauthorized(*Auth, error) bool { return false }

func (x *routingPreviewExecutor) RecoverUnauthorized(context.Context, *Auth) (*Auth, error) {
	panic("unexpected task recovery")
}

func TestCodexUnauthorizedKeepsExistingSelection(t *testing.T) {
	for _, kind := range []string{"regular", "stream", "count"} {
		t.Run(kind, func(t *testing.T) {
			m := NewManager(nil, &RoundRobinSelector{}, nil)
			x := &routingPreviewExecutor{}
			m.RegisterExecutor(x)
			a := previewCredential("fixture-"+kind, 1)
			a.Metadata["refresh_token"] = "fake-refresh"
			req := core.Request{Model: "probe-401"}
			registerPreviewAuth(t, m, a, req.Model)
			ctx := WithSkipPersist(t.Context())
			p := []string{"codex"}
			o := core.Options{}
			var err error
			switch kind {
			case "regular":
				_, err = m.Execute(ctx, p, req, o)
			case "stream":
				_, err = m.ExecuteStream(ctx, p, req, o)
			case "count":
				_, err = m.ExecuteCount(ctx, p, req, o)
			}
			t.Logf("calls=%d refreshes=%d error=%v", x.calls, x.refreshes, err)
			if err == nil || x.calls != 1 || x.refreshes != 0 {
				t.Fatal("unexpected 401 handling")
			}
		})
	}
}

func TestRoutingPreviewParityBinding(t *testing.T) {
	for _, tt := range []struct {
		name                       string
		across, failover, ws, gate bool
	}{
		{"control", true, true, false, false}, {"strict-lower", false, false, false, false}, {"across-http-vs-ws", true, true, true, false}, {"strict-across-http-vs-ws", true, false, true, false}, {"state-gate", false, true, false, true}, {"normal-failover", false, true, false, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{Fallback: &RoundRobinSelector{}, TTL: time.Hour, Failover: &tt.failover, AcrossPriorities: tt.across})
			defer s.Stop()
			m := NewManager(nil, s, nil)
			m.RegisterExecutor(&routingPreviewExecutor{})
			m.SetConfig(&config.Config{Routing: config.RoutingConfig{SessionAffinity: true, SessionAffinityAcrossPriorities: tt.across, SessionAffinityFailover: &tt.failover}})
			const model = "probe-binding"
			high := previewCredential("higher", 8)
			if tt.ws {
				high.Attributes["websockets"] = "true"
			}
			registerPreviewAuth(t, m, high, model)
			low := registerPreviewAuth(t, m, previewCredential("bound", 2), model)
			if tt.gate {
				reg := registry.GetGlobalRegistry()
				reg.SetClientModelAvailability(func() registry.ClientModelAvailability {
					return registry.ClientModelAvailability{high.ID: {model: time.Now().Add(time.Hour)}}
				})
				defer reg.SetClientModelAvailability(nil)
			}
			ctx := t.Context()
			if tt.ws {
				ctx = core.WithDownstreamWebsocket(ctx)
			}
			o := core.Options{Headers: http.Header{"X-Session-Id": {"fixture"}}}
			s.BindSession(ctx, "codex", model, o, low.ID)
			rows, _ := m.SessionBindings("")
			if len(rows) != 1 {
				t.Fatalf("binding fixture %v", rows)
			}
			q := RoutingPreviewQuery{Provider: "codex", Model: model, Websocket: tt.ws, Binding: rows[0].SessionID}
			v := previewTestView(t, m, q, time.Now())
			actual, _, _, err := m.pickNextMixed(ctx, []string{"codex"}, model, o, nil)
			first, picked := -1, -1
			if v.First != nil {
				first = *v.First
			}
			if actual != nil {
				picked = authPriority(actual)
			}
			t.Logf("binding=%s preview=%d actual=%d pickErr=%v", v.BindingState, first, picked, err)
			if first != picked {
				t.Error("preview disagrees with picker")
			}
		})
	}
}

func TestRoutingPreviewParityPool(t *testing.T) {
	const alias = "multi-route"
	m := newOpenAICompatPoolTestManager(t, alias, []config.OpenAICompatibilityModel{{Name: "model-a", Alias: alias}, {Name: "model-b", Alias: alias}}, nil)
	a, _ := m.GetByID("pool-auth-" + t.Name())
	a.ModelStates = map[string]*ModelState{}
	for _, name := range []string{"model-a", "model-b"} {
		a.ModelStates[name] = &ModelState{Status: StatusError, Unavailable: true, NextRetryAfter: time.Now().Add(time.Hour)}
	}
	a, err := m.Update(WithSkipPersist(t.Context()), a)
	if err != nil {
		t.Fatal(err)
	}
	m.RefreshSchedulerEntry(a.ID)
	v := previewTestView(t, m, RoutingPreviewQuery{Model: alias}, time.Now())
	models, pooled := m.modelResolver().preparedExecutionModels(a, alias, core.Options{})
	if !pooled || len(models) != 0 {
		t.Fatal("fixture", models)
	}
	t.Logf("preview=%d executable=%d", v.Candidates, len(models))
	if v.Candidates != 0 {
		t.Error("empty execution pool still candidate")
	}
}

func TestRoutingPreviewParityMixedWebsocket(t *testing.T) {
	for _, mode := range []string{"single-ready", "single-saturated", "mixed-zero-weight", "mixed-state"} {
		t.Run(mode, func(t *testing.T) {
			model := "probe-mixed"
			m := NewManager(nil, &RoundRobinSelector{}, nil)
			m.RegisterExecutor(&routingPreviewExecutor{})
			m.SetConfig(&config.Config{Routing: config.RoutingConfig{PerAuthRequestLimit: 1, PriorityOverrides: []config.RoutingPriorityOverride{{Priority: 3, Strategy: "weighted-round-robin"}}}})
			registerPreviewAuth(t, m, previewCredential("http", 8), model)
			ws := previewCredential("ws", 2)
			ws.Attributes["websockets"] = "true"
			registerPreviewAuth(t, m, ws, model)
			if mode == "single-saturated" {
				m.authRequestLimiter().tryAcquireAt(ws.ID, m.routingAuthRequestLimitPolicyForAuth(ws), time.Now())
			}
			if strings.HasPrefix(mode, "mixed") {
				m.RegisterExecutor(&routingPreviewExecutor{provider: "claude"})
				a := previewCredential("other", 3)
				a.Provider = "claude"
				if mode == "mixed-zero-weight" {
					a.Attributes[AttributeWeight] = "0"
				} else {
					reg := registry.GetGlobalRegistry()
					reg.SetClientModelAvailability(func() registry.ClientModelAvailability {
						return registry.ClientModelAvailability{a.ID: {model: time.Time{}}}
					})
					defer reg.SetClientModelAvailability(nil)
				}
				registerPreviewAuth(t, m, a, model)
			}
			p := registry.GetGlobalRegistry().GetRoutingModelProviders(model)
			v := previewTestView(t, m, RoutingPreviewQuery{Model: model, Websocket: true}, time.Now())
			picked, _, _, err := m.pickNextMixed(core.WithDownstreamWebsocket(t.Context()), p, model, core.Options{}, nil)
			if err != nil || picked == nil || v.First == nil {
				t.Fatal(err)
			}
			t.Logf("providers=%v preview=%d actual=%d", p, *v.First, authPriority(picked))
			if authPriority(picked) != *v.First {
				t.Error("wrong websocket precedence")
			}
		})
	}
}

func TestRoutingPreviewParityDoubleLimit(t *testing.T) {
	m := NewManager(nil, &RoundRobinSelector{}, nil)
	cfg := &config.Config{Routing: config.RoutingConfig{PerAuthRequestLimit: 1, PerAuthConcurrency: 1}}
	cfg.APIKeys = []string{"test-client"}
	cfg.APIKeyGroups = []config.APIKeyGroup{{APIKey: cfg.APIKeys[0], ConcurrencyLimit: 1, RPMLimit: 1}}
	m.SetConfig(cfg)
	now := time.Now()
	if now.Second() >= 59 {
		t.Skip("minute boundary")
	}
	keyID := admission.KeyID(cfg.APIKeys[0])
	a := registerPreviewAuth(t, m, previewCredential("both", 3), "probe-both")
	lease, err := m.admission.AcquireIdentity(t.Context(), keyID, true, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Close()
	ok, _ := m.authRequestLimiter().tryAcquireAt(a.ID, m.routingAuthRequestLimitPolicyForAuth(a), now)
	if !ok {
		t.Fatal("rpm setup")
	}
	slot, _ := m.admission.Traffic.Acquire("credential", a.ID, 1)
	defer slot.Release()
	view := previewTestView(t, m, RoutingPreviewQuery{KeyID: keyID, Model: "probe-both"}, now)
	_, err = m.admission.AcquireIdentity(t.Context(), keyID, true, 0, nil)
	d := m.RoutingDiagnostics("codex", "probe-both", now).Priorities[0]
	t.Logf("preview key=%s credential=%s candidate_count=%d actual key=%v GET busy=%d GET rpm=%d", view.KeyBlock, view.Priorities[0].Rows[0].Reason, view.Candidates, err, d.ConcurrencyLimited, d.RequestLimited)
	if view.Candidates != 0 || view.First != nil {
		t.Fatal("failed to block")
	}
	if err == nil || view.KeyBlock != "key_rpm" || !strings.Contains(err.Error(), "rate") {
		t.Error("key reason diverges from admission")
	}
	if view.Priorities[0].Rows[0].Reason != "rpm" || d.RequestLimited != 1 {
		t.Error("GET and POST disagree")
	}
}

func BenchmarkRoutingPreviewRuleScale(b *testing.B) {
	for _, n := range []int{0, 1000, 10000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			m := NewManager(nil, &RoundRobinSelector{}, nil)
			cfg := &config.Config{}
			ids := make([]string, n)
			for i := range ids {
				ids[i] = fmt.Sprint("id-", i)
			}
			if n > 0 {
				c := 3
				var rules []config.RoutingSubscriptionOverride
				for j := 0; j < n; j += 1000 {
					rules = append(rules, config.RoutingSubscriptionOverride{Credentials: ids[j : j+1000], PerAuthConcurrency: &c})
				}
				validated, err := config.NormalizeRoutingPriorityOverrides([]config.RoutingPriorityOverride{{Priority: 4, SubscriptionOverrides: rules}})
				if err != nil {
					b.Fatal(err)
				}
				cfg.Routing.PriorityOverrides = validated
			}
			m.SetConfig(cfg)
			s := m.scheduler
			provider := s.ensureProviderLocked("codex")
			support := map[string]struct{}{"probe": {}}
			for i := range 10000 {
				a := previewCredential(fmt.Sprintf("%06d", i), 4)
				a.EnsureIndex()
				m.credentials.indexes.management[a.ID] = a
				m.credentials.indexes.byIndex[a.Index] = map[string]struct{}{a.ID: {}}
				s.authProviders[a.ID] = "codex"
				provider.auths[a.ID] = buildScheduledAuthMetaWithSupportedModels(a, support)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				v, e := m.PreviewRouting(b.Context(), RoutingPreviewQuery{Model: "probe"}, time.Now())
				if e != nil || v.Available != 10000 {
					b.Fatal(e)
				}
			}
		})
	}
}

func TestRoutingPreviewParityPartialReload(t *testing.T) {
	m := NewManager(nil, &RoundRobinSelector{}, nil)
	const key = "reload-fixture"
	cfg := func(label string, n int) *config.Config {
		c := &config.Config{}
		c.APIKeys = []string{key}
		c.APIKeyGroups = []config.APIKeyGroup{{APIKey: key, Name: label, ConcurrencyLimit: n}}
		return c
	}
	m.SetConfig(cfg("old", 1))
	registerPreviewAuth(t, m, previewCredential("key-reload", 4), "")
	keyID := admission.KeyID(key)
	m.scheduler.mu.Lock()
	done := make(chan struct{})
	go func() { defer close(done); m.SetConfig(cfg("new", 2)) }()
	defer func() { m.scheduler.mu.Unlock(); <-done }()
	start := time.Now()
	for m.admission.KeySnapshots([]string{keyID}, time.Now())[0].Limit != 2 {
		if time.Since(start) > time.Second {
			t.Fatal("reload not started")
		}
		time.Sleep(time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 250*time.Millisecond)
	defer cancel()
	v, err := m.PreviewRouting(ctx, RoutingPreviewQuery{Provider: "claude", KeyID: keyID}, time.Now())
	if errors.Is(err, ErrRoutingChanged) {
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("key label=%s key limit=%d", v.Keys[0].Name, v.Key.Limit)
	if v.Keys[0].Name == "old" && v.Key.Limit == 2 {
		t.Error("accepted mixed-generation snapshot")
	}
}

type previewFailoverExecutor struct {
	routingPreviewExecutor
	sequence []string
}

func (x *previewFailoverExecutor) Execute(_ context.Context, a *Auth, _ core.Request, _ core.Options) (core.Response, error) {
	x.sequence = append(x.sequence, a.ID)
	if strings.Contains(a.ID, "backup") {
		return core.Response{Payload: []byte("ok")}, nil
	}
	return core.Response{}, x.unauthorized()
}

func TestCodexUnauthorizedKeepsExistingSelectionFailover(t *testing.T) {
	const model = "probe-401-fallback"
	m := NewManager(nil, &FillFirstSelector{}, nil)
	m.SetRetryConfig(0, 0, 2)
	x := &previewFailoverExecutor{}
	m.RegisterExecutor(x)
	a := previewCredential("aa-primary", 1)
	a.Metadata["refresh_token"] = "fake-grant"
	registerPreviewAuth(t, m, a, model)
	b := registerPreviewAuth(t, m, previewCredential("zz-backup", 1), model)
	r, e := m.Execute(WithSkipPersist(t.Context()), []string{"codex"}, core.Request{Model: model}, core.Options{})
	latest, _ := m.GetByID(a.ID)
	blocked, _, until := isAuthBlockedForModel(latest, model, time.Now())
	t.Logf("calls=%v refreshes=%d blocked=%t remaining=%v", x.sequence, x.refreshes, blocked, time.Until(until).Round(time.Second))
	if e != nil || string(r.Payload) != "ok" || len(x.sequence) != 2 || x.sequence[0] != a.ID || x.sequence[1] != b.ID || x.refreshes != 0 || !blocked {
		t.Fatal("unexpected failover", e)
	}
}

func TestRoutingPreviewSelectionFillState(t *testing.T) {
	const model = "board-state-boundary"
	m := NewManager(nil, &FillFirstSelector{Range: 2}, nil)
	defer m.TrafficController().Close()
	m.RegisterExecutor(&routingPreviewExecutor{})
	m.SetConfig(&config.Config{Routing: config.RoutingConfig{Strategy: "fill-first", FillFirstRange: 2}})
	auths := make([]*Auth, 3)
	for i := range auths {
		auths[i] = registerPreviewAuth(t, m, previewCredential(fmt.Sprintf("sample-%d", i), 6), model)
	}
	reg := registry.GetGlobalRegistry()
	gate := registry.ClientModelAvailability{auths[0].ID: {model: time.Time{}}}
	reg.SetClientModelAvailability(func() registry.ClientModelAvailability { return gate })
	defer reg.SetClientModelAvailability(nil)
	view := previewTestView(t, m, RoutingPreviewQuery{Model: model, Provider: "codex"}, time.Now())
	picked := make(map[string]int)
	for range 32 {
		actual, _, _, err := m.pickNextMixed(t.Context(), []string{"codex"}, model, core.Options{SourceFormat: translator.FormatOpenAI}, nil)
		if err != nil || actual == nil {
			t.Fatal("pick", err)
		}
		picked[actual.ID]++
	}
	if view.Candidates != 1 || !view.Priorities[0].Rows[1].Candidate || picked[auths[1].ID] != 32 {
		t.Error("the State gate changed the fill-first grouping only in preview")
	}
}

func BenchmarkRoutingPreviewCompatCatalog(b *testing.B) {
	for _, n := range []int{1, 50, 200} {
		b.Run(fmt.Sprintf("10000-keys-%d-models", n), func(b *testing.B) {
			m := NewManager(nil, &RoundRobinSelector{}, nil)
			defer m.TrafficController().Close()
			models := make([]config.OpenAICompatibilityModel, n)
			for i := range models {
				models[i] = config.OpenAICompatibilityModel{Name: fmt.Sprintf("up-%05d", i), Alias: fmt.Sprintf("alias-%05d", i)}
			}
			const count = 10000
			keys := make([]config.OpenAICompatibilityAPIKey, count)
			for i := range keys {
				keys[i].APIKey = fmt.Sprintf("fake-key-%05d", i)
				keys[i].CredentialID = fmt.Sprintf("fixture-%05d", i)
			}
			cfg := &config.Config{OpenAICompatibility: []config.OpenAICompatibility{{Name: "compat", BaseURL: "https://example.invalid", Models: models, APIKeyEntries: keys}}}
			cfg.IndexAPICredentials()
			if err := cfg.ValidateAPICredentials(); err != nil {
				b.Fatal(err)
			}
			m.SetConfig(cfg)
			provider := m.scheduler.ensureProviderLocked("compat")
			support := map[string]struct{}{"alias-00000": {}}
			for i := range keys {
				a := &Auth{ID: keys[i].CredentialID, Provider: "compat", Index: fmt.Sprintf("%016x", i+1), Status: StatusActive,
					Attributes: map[string]string{"api_key": keys[i].APIKey, "compat_name": "compat", "provider_key": "compat", "config_kind": "openai", "config_id": keys[i].CredentialID, "config_revision": "fixture"}}
				m.credentials.indexes.management[a.ID] = managementAuthCatalogSummary(a, "")
				m.credentials.indexes.byIndex[a.Index] = map[string]struct{}{a.ID: {}}
				m.scheduler.authProviders[a.ID] = "compat"
				provider.auths[a.ID] = buildScheduledAuthMetaWithSupportedModels(a, support)
			}
			b.ReportAllocs()
			for b.Loop() {
				view, err := m.PreviewRouting(b.Context(), RoutingPreviewQuery{Model: "alias-00000", Provider: "compat"}, time.Now())
				if err != nil || view.Candidates != count || view.Priorities[0].Rows[0].ReadyModels != 1 {
					b.Fatalf("unexpected preview err=%v", err)
				}
			}
		})
	}
}

func TestRoutingPreviewSelectionMixedWithPriorityScope(t *testing.T) {
	const model = "priority-filtered-ws"
	m := NewManager(nil, &RoundRobinSelector{}, nil)
	defer m.TrafficController().Close()
	m.RegisterExecutor(&routingPreviewExecutor{})
	m.RegisterExecutor(&routingPreviewExecutor{provider: "claude"})
	cfg := clientPriorityConfig([]int{8, 2}, nil)
	if err := cfg.ValidateAPIKeyPriorities(); err != nil {
		t.Fatal(err)
	}
	m.SetConfig(cfg)
	registerPreviewAuth(t, m, previewCredential("high-http", 8), model)
	ws := previewCredential("low-ws", 2)
	ws.Attributes["websockets"] = "true"
	registerPreviewAuth(t, m, ws, model)
	other := previewCredential("middle", 4)
	other.Provider = "claude"
	registerPreviewAuth(t, m, other, model)
	providers := registry.GetGlobalRegistry().GetRoutingModelProviders(model)
	if len(providers) != 2 {
		t.Fatal("two providers required")
	}
	key := cfg.APIKeys[0]
	v := previewTestView(t, m, RoutingPreviewQuery{KeyID: admission.KeyID(key), Websocket: true, Model: model}, time.Now())
	ctx := core.WithDownstreamWebsocket(clientPriorityContext(t, key))
	a, _, _, err := m.pickNextMixed(ctx, providers, model, core.Options{SourceFormat: translator.FormatOpenAI}, nil)
	if err != nil || a == nil || v.First == nil {
		t.Fatal("incomplete fixture", err)
	}

	if *v.First != authPriority(a) || v.WebsocketPreferred || v.Priorities[1].Reasons["priority_scope"] != 1 {
		t.Error("a client priority restriction incorrectly reduced the mixed route to a single provider in preview")
	}
}

func TestRoutingPreviewSelectionMixedNamespaceAfterRemoval(t *testing.T) {
	const model = "fixture-mixed-removal"
	sel := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{Fallback: &RoundRobinSelector{}, TTL: time.Hour, Failover: new(true), AcrossPriorities: true})
	defer sel.Stop()
	m := NewManager(nil, sel, nil)
	defer m.TrafficController().Close()
	for _, name := range []string{"claude", "codex"} {
		m.RegisterExecutor(&routingPreviewExecutor{provider: name})
	}
	m.SetConfig(&config.Config{Routing: config.RoutingConfig{SessionAffinity: true, SessionAffinityAcrossPriorities: true, SessionAffinityFailover: new(true)}})
	low := registerPreviewAuth(t, m, previewCredential("mixed-low", 3), model)
	high := registerPreviewAuth(t, m, previewCredential("mixed-high", 8), model)
	another := previewCredential("mixed-other", 1)
	another.Provider = "claude"
	other := registerPreviewAuth(t, m, another, model)
	reg := registry.GetGlobalRegistry()
	if len(reg.GetRoutingModelProviders(model)) != 2 {
		t.Fatal("expected a mixed route")
	}
	o := core.Options{Headers: http.Header{"X-Session-Id": {"ns-fixture"}}, SourceFormat: translator.FormatOpenAI}
	sel.BindSession(t.Context(), "mixed", model, o, low.ID)
	bindings, _ := m.SessionBindings("")
	if len(bindings) != 1 {
		t.Fatal("no binding")
	}
	reg.UnregisterClient(other.ID)
	m.RefreshSchedulerEntry(other.ID)
	providers := reg.GetRoutingModelProviders(model)
	if len(providers) != 1 || providers[0] != "codex" {
		t.Fatal(providers)
	}
	q := RoutingPreviewQuery{Model: model, Binding: bindings[0].SessionID}
	v, e := m.PreviewRouting(t.Context(), q, time.Now())
	actual, _, _, err := m.pickNextMixed(t.Context(), providers, model, o, nil)
	if err != nil || actual == nil {
		t.Fatal("pick", err)
	}
	if authPriority(actual) != 8 || actual.ID != high.ID || v != nil || !errors.Is(e, ErrRoutingBinding) {
		t.Fatalf("stale mixed namespace used on single-provider route: %v", e)
	}
}

func TestRoutingPreviewSelectionBindingWithFillRPM(t *testing.T) {
	for _, mode := range []string{"legacy", "subscription", "across"} {
		t.Run(mode, func(t *testing.T) {
			const model = "board-legacy-rpm-affinity"
			across := mode == "across"
			sel := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{Fallback: &FillFirstSelector{}, TTL: time.Hour, Failover: new(true), AcrossPriorities: across})
			defer sel.Stop()
			m := NewManager(nil, sel, nil)
			defer m.TrafficController().Close()
			m.RegisterExecutor(&routingPreviewExecutor{})
			routing := config.RoutingConfig{Strategy: "fill-first", FillFirstPerAuthRPM: 3, SessionAffinity: true, SessionAffinityAcrossPriorities: across, SessionAffinityFailover: new(true)}
			if mode == "subscription" {
				routing.PriorityOverrides = []config.RoutingPriorityOverride{{Priority: 4, SubscriptionOverrides: []config.RoutingSubscriptionOverride{{PlanTypes: []string{"plus"}, PerAuthRequestLimit: new(3)}}}}
			}
			cfg := &config.Config{Routing: routing}
			if err := cfg.NormalizeRouting(); err != nil {
				t.Fatal(err)
			}
			m.SetConfig(cfg)
			registerPreviewAuth(t, m, previewCredential("legacy-a", 4), model)
			second := previewCredential("legacy-b", 4)
			second.Attributes["plan_type"] = "plus"
			b := registerPreviewAuth(t, m, second, model)
			o := core.Options{Headers: http.Header{"X-Session-Id": {"legacy-session"}}, SourceFormat: translator.FormatOpenAI}
			sel.BindSession(t.Context(), "codex", model, o, b.ID)
			bindings, _ := m.SessionBindings("")
			if len(bindings) != 1 {
				t.Fatal("no binding")
			}
			v := previewTestView(t, m, RoutingPreviewQuery{Provider: "codex", Model: model, Binding: bindings[0].SessionID}, time.Now())
			var predicted string
			for _, r := range v.Priorities[0].Rows {
				if r.Candidate {
					predicted = r.Index
				}
			}
			actual, _, _, err := m.pickNextMixed(t.Context(), []string{"codex"}, model, o, nil)
			if err != nil || actual == nil {
				t.Fatal(err)
			}

			if predicted != actual.Index || (v.BindingState == "fill_rpm") != (mode == "legacy") {
				t.Error("same-priority binding predicted on fill-first legacy RPM path")
			}
		})
	}
}

func TestRoutingPreviewSharedPoolAndOverrides(t *testing.T) {
	channel := config.OpenAICompatibility{
		Name:          "catalog",
		Models:        []config.OpenAICompatibilityModel{{Name: "a", Alias: "test"}, {Name: "b", Alias: "test"}},
		APIKeyEntries: make([]config.OpenAICompatibilityAPIKey, 4),
	}
	keys := channel.APIKeyEntries
	keys[0].CredentialID, keys[1].CredentialID, keys[2].CredentialID, keys[3].CredentialID = "one", "two", "custom", "empty"
	custom := []config.OpenAICompatibilityModel{{Name: "only", Alias: "test"}}
	keys[2].Models = &custom
	keys[3].Models = &[]config.OpenAICompatibilityModel{}
	cfg := &config.Config{OpenAICompatibility: []config.OpenAICompatibility{channel}}
	cfg.IndexAPICredentials()
	scope := &previewScope{cfg: cfg}
	for _, tc := range []struct{ id, want string }{{"one", "a,b"}, {"two", "a,b"}, {"custom", "only"}, {"empty", ""}} {
		row := &Auth{Provider: "catalog", Attributes: map[string]string{"api_key": "synthetic", "compat_name": "catalog", "config_id": tc.id}}
		if got := strings.Join(scope.modelPool(row, "test"), ","); got != tc.want {
			t.Fatalf("credential %s: got %s", tc.id, got)
		}
	}
	if len(scope.pools) != 2 {
		t.Fatalf("want two distinct model tables, got %d", len(scope.pools))
	}
}

func TestRoutingPreviewDuringPublication(t *testing.T) {
	m := NewManager(nil, &RoundRobinSelector{}, nil)
	defer m.TrafficController().Close()
	end1, end2 := m.BeginRoutingPublication(), m.BeginRoutingPublication()
	end1()
	end1()
	if _, err := m.PreviewRouting(t.Context(), RoutingPreviewQuery{}, time.Now()); !errors.Is(err, ErrRoutingChanged) {
		t.Errorf("expected incomplete publication, got %v", err)
	}
	end2()
	previewTestView(t, m, RoutingPreviewQuery{}, time.Now())
}

func TestRoutingPreviewPooledTiersStayDistinctFromPayload(t *testing.T) {
	const alias = "pool-preview-tier"
	models := []config.OpenAICompatibilityModel{{Name: "model-a", Alias: alias}, {Name: "model-b", Alias: alias}}
	m := newOpenAICompatPoolTestManager(t, alias, models, nil)
	defer m.TrafficController().Close()
	cfg := &config.Config{OpenAICompatibility: []config.OpenAICompatibility{{
		Name: "pool", Models: models, APIManagement: config.APIManagement{CredentialID: "channel"},
		ServiceTierSettings: config.ServiceTierSettings{ServiceTierModels: map[string]string{"model-a": "force-fast", "model-b": "force-standard"}},
	}}}
	cfg.IndexAPICredentials()
	m.SetConfig(cfg)
	a, _ := m.GetByID("pool-auth-" + t.Name())
	a.Attributes["config_id"] = "channel"
	if _, err := m.Update(WithSkipPersist(t.Context()), a); err != nil {
		t.Fatal(err)
	}
	m.RefreshSchedulerEntry(a.ID)
	other := previewCredential("other-provider", -1)
	other.Provider = "claude"
	registerPreviewAuth(t, m, other, alias)
	v := previewTestView(t, m, RoutingPreviewQuery{Model: alias}, time.Now())
	if len(v.Priorities) != 2 || v.Priorities[1].TierApplicable != 0 {
		t.Fatalf("unrelated provider has service tier: %+v", v.Priorities)
	}
	first := v.Priorities[0]
	if first.TierApplicable != 1 || first.Rows[0].TierSource != "pool" || first.TierCounts["pool"] != 1 || first.TierCounts["payload"] != 0 {
		t.Fatalf("layer %+v, row %+v", first, first.Rows[0])
	}
}
