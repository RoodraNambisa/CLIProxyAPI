package auth

import (
	"context"
	"net/http"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func TestRebindPolicy(t *testing.T) {
	for _, operation := range []string{"execute", "count", "stream"} {
		for _, tc := range []struct {
			name, policy, want   string
			status               int
			forced, pinned, fail bool
		}{
			{"legacy", "", "b", 503, false, false, false},
			{"any", "any", "b", 503, false, false, false},
			{"temporary", "quota", "a", 503, false, false, false},
			{"quota", "quota", "b", 429, false, false, false},
			{"auth", "quota", "b", 403, false, false, false},
			{"model", "quota", "b", 404, false, false, false},
			{"never", "never", "a", 429, false, false, true},
			{"model-never", "quota", "a", 404, true, false, true},
			{"pin", "never", "a", 503, false, true, false},
		} {
			t.Run(operation+"/"+tc.name, func(t *testing.T) {
				selector := NewSessionAffinitySelector(&RoundRobinSelector{})
				t.Cleanup(selector.Stop)
				m := NewManager(nil, selector, nil)
				cfg := &config.Config{NoCooldownStatusCodes: []int{503}, Routing: config.RoutingConfig{SessionAffinity: true, SessionAffinityRebindOn: tc.policy}}
				if tc.forced {
					cfg.Routing.SessionAffinityRebindOnModels = []string{"TEST-REBIND(high)"}
				}
				m.SetConfig(cfg)
				m.SetRetryConfig(0, 0, 0)
				errs := map[string]error{"a": &Error{HTTPStatus: tc.status, Message: "fixture failure"}}
				exec := &authFallbackExecutor{id: "claude", executeErrors: errs, countErrors: errs, streamFirstErrors: errs}
				m.RegisterExecutor(exec)
				for _, id := range []string{"a", "b"} {
					registerFallbackAuthForModel(t, m, &Auth{ID: id, Provider: "claude"}, "test-rebind")
				}
				opts := core.Options{Headers: http.Header{"X-Session-Id": {"ephemeral"}}}
				selector.BindSession(t.Context(), "claude", "test-rebind", opts, "a")
				if tc.pinned {
					opts.Metadata = map[string]any{core.PinnedAuthMetadataKey: "b"}
				}
				ctx := m.WithRoutingPolicySnapshot(t.Context())
				m.SetConfig(&config.Config{})
				err := runCredentialRetryOperation(ctx, m, operation, core.Request{Model: "test-rebind(low)"}, opts)
				if (err != nil) != tc.fail {
					t.Fatalf("err=%v", err)
				}
				want := []string{"a", "b"}
				if tc.pinned {
					want = want[1:]
				} else if tc.fail {
					want = want[:1]
				}
				calls := append(append(exec.ExecuteCalls(), exec.CountCalls()...), exec.StreamCalls()...)
				if !slices.Equal(calls, want) {
					t.Fatalf("attempts=%v want %v", calls, want)
				}
				if got := selector.cachedAuthID("claude", "test-rebind", opts); got != tc.want {
					t.Fatalf("bound=%q want %s", got, tc.want)
				}
			})
		}
	}
}

func TestRebindDuringCooldown(t *testing.T) {
	s := NewSessionAffinitySelector(&RoundRobinSelector{})
	t.Cleanup(s.Stop)
	m := NewManager(nil, s, nil)
	m.RegisterExecutor(&authFallbackExecutor{id: "claude"})
	for _, id := range []string{"a", "b"} {
		registerFallbackAuthForModel(t, m, &Auth{ID: id, Provider: "claude"}, "cooldown-rebind")
	}
	opts := core.Options{Headers: http.Header{"X-Session-Id": {"fixture"}}}
	s.BindSession(t.Context(), "claude", "cooldown-rebind", opts, "a")
	m.MarkResult(t.Context(), Result{AuthID: "a", Model: "cooldown-rebind", Error: &Error{HTTPStatus: 503, Message: "fixture"}})
	for _, mode := range []string{"quota", "never"} {
		m.SetConfig(&config.Config{Routing: config.RoutingConfig{SessionAffinity: true, SessionAffinityRebindOn: mode}})
		resp, err := m.Execute(t.Context(), []string{"claude"}, core.Request{Model: "cooldown-rebind"}, opts)
		if mode == "never" && err == nil || mode == "quota" && (err != nil || string(resp.Payload) != "b") {
			t.Fatalf("%s err=%v, response=%s", mode, err, resp.Payload)
		}
		if s.cachedAuthID("claude", "cooldown-rebind", opts) != "a" {
			t.Fatal("temporary cooldown replaced the binding")
		}
	}
}

func TestNeverRebindDoesNotSpillOver(t *testing.T) {
	m, s, e, opts := spilloverFixture(t, false, 0)
	m.SetConfig(&config.Config{Routing: config.RoutingConfig{SessionAffinity: true, SessionAffinityRebindOn: "never", SessionAffinityCapacitySpillover: true, PerAuthConcurrency: 1}})

	entered := make(chan error, 1)
	go func() { _, err := m.Execute(t.Context(), []string{"test"}, core.Request{}, opts); entered <- err }()
	defer func() { close(e.release); <-entered }()
	select {
	case id := <-e.entered:
		if id != "a" {
			t.Fatal(id)
		}
	case err := <-entered:
		entered <- err
		t.Fatalf("premature result: %v", err)
	}
	if _, err := m.Execute(t.Context(), []string{"test"}, core.Request{}, opts); err == nil {
		t.Fatal("borrowed despite never")
	}
	if s.cachedAuthID("test", "", opts) != "a" {
		t.Fatal("binding changed")
	}
}

func TestManualUnbindStaleAndHistory(t *testing.T) {
	s := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{LCP: true})
	t.Cleanup(s.Stop)
	m := NewManager(nil, s, nil)
	ctx := affinityCallerContext(t, "caller-a", "test")
	a, err := m.Register(ctx, &Auth{ID: "original", Provider: "test"})
	if err != nil {
		t.Fatal(err)
	}
	opts := core.Options{Headers: http.Header{"X-Session-Id": {"private"}}}
	s.BindSession(ctx, "test", "model", opts, a.ID)
	old := m.withSessionAffinityResultSnapshot(ctx, []string{"test"}, "model", opts)
	rows, ok := m.SessionBindings("")
	if !ok || len(rows) != 1 || rows[0].AuthIndex == "" {
		t.Fatalf("rows=%+v", rows)
	}
	if m.UnbindSession(rows[0].SessionID, "") != 1 {
		t.Fatal("missed session")
	}
	s.BindSession(ctx, "test", "model", old, a.ID)
	if got := s.cachedAuthID("test", "model", opts, ctx); got != "" {
		t.Fatal("late result restored session")
	}
	s.BindSession(ctx, "test", "model", opts, a.ID)
	if m.UnbindSession(rows[0].SessionID, "") != 0 {
		t.Fatal("stale handle removed new binding")
	}
	_, history, err := m.prepareProviderRequests(ctx, []string{"test"}, core.Request{}, lcpOptions("branch", false), core.RequestOperationExecute)
	if err != nil {
		t.Fatal(err)
	}
	s.BindSession(ctx, "test", "model", history, a.ID)
	if m.UnbindSession("", rows[0].AuthIndex) != 2 {
		t.Fatal("did not remove both bindings")
	}
	s.BindSession(ctx, "test", "model", history, a.ID)
	if remaining, _ := m.SessionBindings(""); len(remaining) != 0 {
		t.Fatal("late history restored")
	}
}

func TestRebindDuringRestoredCapacityCooldown(t *testing.T) {
	cfg := &config.Config{AuthDir: t.TempDir(), SaveCooldownStatus: true, Routing: config.RoutingConfig{SessionAffinity: true, SessionAffinityRebindOn: "quota"}}
	start := func() (*Manager, *SessionAffinitySelector) {
		s := NewSessionAffinitySelector(&RoundRobinSelector{})
		t.Cleanup(s.Stop)
		m := NewManager(&lifecycleLoadStore{auths: []*Auth{
			{ID: "a.json", FileName: "a.json", Provider: "codex"},
			{ID: "b.json", FileName: "b.json", Provider: "codex"},
		}}, s, nil)
		m.SetConfig(cfg)
		m.RegisterExecutor(&authFallbackExecutor{id: "codex"})
		if err := m.Load(t.Context()); err != nil {
			t.Fatal(err)
		}
		return m, s
	}
	for _, id := range []string{"a.json", "b.json"} {
		registry.GetGlobalRegistry().RegisterClient(id, "codex", []*registry.ModelInfo{{ID: "capacity"}})
		t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
	}
	m, s := start()
	delay := time.Hour
	m.MarkResult(t.Context(), Result{AuthID: "a.json", Model: "capacity", Error: &Error{HTTPStatus: 429, Code: transientRateLimitErrorCode}, RetryAfter: &delay})
	for _, restored := range []bool{false, true} {
		if restored {
			m, s = start()
		}
		opts := core.Options{Headers: http.Header{"X-Session-Id": {"established"}}}
		s.BindSession(t.Context(), "codex", "capacity", opts, "a.json")
		resp, err := m.Execute(t.Context(), []string{"codex"}, core.Request{Model: "capacity"}, opts)
		if err != nil || string(resp.Payload) != "b.json" || s.cachedAuthID("codex", "capacity", opts) != "a.json" {
			t.Errorf("restored=%t response=%q err=%v binding=%q", restored, resp.Payload, err, s.cachedAuthID("codex", "capacity", opts))
		}
	}
}

func TestManualUnbindWebsocketScopeAndRetry(t *testing.T) {
	s := NewSessionAffinitySelector(&RoundRobinSelector{})
	t.Cleanup(s.Stop)
	m := NewManager(nil, s, nil)
	ctx := affinityCallerContext(t, "caller", "test")
	auth, err := m.Register(ctx, &Auth{ID: "account", Provider: "test"})
	if err != nil {
		t.Fatal(err)
	}
	bind := func(key string, turn *core.WebsocketTurn) {
		t.Helper()
		c := core.WithWebsocketTurn(ctx, turn)
		opts := m.withSessionAffinityResultSnapshot(c, []string{"test"}, "model", core.Options{Headers: http.Header{"Session-Id": {key}}})
		s.BindSession(c, "test", "model", opts, auth.ID)
	}
	a, other, shared := &core.WebsocketTurn{}, &core.WebsocketTurn{}, &core.WebsocketTurn{}
	bind("a", a)
	rows, _ := m.SessionBindings("")
	if len(rows) != 1 || a.Affinity.Load() == nil {
		t.Fatal("missing binding")
	}
	bind("a", shared)
	bind("b", other)
	if m.UnbindSession(rows[0].SessionID, "") != 1 || !a.Affinity.Load().Revoked() || !shared.Affinity.Load().Revoked() || other.Affinity.Load().Revoked() {
		t.Fatal("release affected another binding or missed a shared owner")
	}
	bind("a", a)
	if got, _ := m.SessionBindings(""); len(got) != 1 {
		t.Fatal("retry restored released session")
	}
	fresh := &core.WebsocketTurn{}
	bind("a", fresh)
	if m.UnbindSession(rows[0].SessionID, "") != 0 || fresh.Affinity.Load().Revoked() {
		t.Fatal("stale handle removed replacement")
	}
	if m.UnbindSession("", rows[0].AuthIndex) != 2 || !fresh.Affinity.Load().Revoked() || !other.Affinity.Load().Revoked() {
		t.Fatal("credential-wide unbind missed socket")
	}
}

func TestManualUnbindWebsocketHistory(t *testing.T) {
	s := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{LCP: true})
	t.Cleanup(s.Stop)
	m := NewManager(nil, s, nil)
	ctx := affinityCallerContext(t, "caller", "test")
	auth, err := m.Register(ctx, &Auth{ID: "account", Provider: "test"})
	if err != nil {
		t.Fatal(err)
	}
	bind := func(branch string) *core.WebsocketTurn {
		t.Helper()
		turn := &core.WebsocketTurn{}
		c := core.WithWebsocketTurn(ctx, turn)
		_, opts, err := m.prepareProviderRequests(c, []string{"test"}, core.Request{}, lcpOptions(branch, false), core.RequestOperationExecute)
		if err != nil {
			t.Fatal(err)
		}
		s.BindSession(c, "test", "model", opts, auth.ID)
		if turn.Affinity.Load() == nil {
			t.Fatal("missing history signal")
		}
		return turn
	}
	a, b := bind("a"), bind("a")
	rows, _ := m.SessionBindings("")
	other := bind("other")
	if len(rows) != 1 || rows[0].Kind != "history" || m.UnbindSession(rows[0].SessionID, "") != 1 || !a.Affinity.Load().Revoked() || !b.Affinity.Load().Revoked() || other.Affinity.Load().Revoked() {
		t.Fatal("history revocation mismatch")
	}
}

func TestManualUnbindConcurrentFirstTurns(t *testing.T) {
	for _, remove := range []bool{false, true} {
		s := NewSessionAffinitySelector(&RoundRobinSelector{})
		t.Cleanup(s.Stop)
		m := NewManager(nil, s, nil)
		begin := func(turn *core.WebsocketTurn) core.Options {
			return m.withSessionAffinityResultSnapshot(core.WithWebsocketTurn(t.Context(), turn), []string{"test"}, "model", core.Options{Headers: http.Header{"X-Session-Id": {"first"}}})
		}
		a, b := &core.WebsocketTurn{}, &core.WebsocketTurn{}
		first, second := begin(a), begin(b)
		s.BindSession(t.Context(), "test", "model", first, "account")
		rows, _ := m.SessionBindings("")
		if len(rows) != 1 {
			t.Fatal("missing binding")
		}
		if remove && m.UnbindSession(rows[0].SessionID, "") != 1 {
			t.Fatal("unbind failed")
		}
		s.BindSession(t.Context(), "test", "model", second, "account")
		if a.Affinity.Load() != b.Affinity.Load() || b.Affinity.Load().Revoked() != remove {
			t.Fatal("concurrent first turns did not share the correct release state")
		}
		if rows, _ := m.SessionBindings(""); (len(rows) == 0) != remove {
			t.Fatal("late completion changed the binding")
		}
		if len(s.cache.pending) != 0 {
			t.Fatal("pending key retained after commit")
		}
	}
}

func TestManualUnbindCanceledFirstTurnReleasesWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewSessionAffinitySelector(&RoundRobinSelector{})
		defer s.Stop()
		opts := core.Options{Headers: http.Header{"X-Session-Id": {"canceled"}}}
		for i := range 2 {
			ctx, cancel := context.WithCancel(t.Context())
			s.captureBindingSnapshot(core.WithWebsocketTurn(ctx, &core.WebsocketTurn{}), "test", "model", opts)
			if len(s.cache.pending) != 1 {
				t.Fatalf("turn %d did not register", i)
			}
			cancel()
			synctest.Wait()
			if len(s.cache.pending) != 0 || len(s.cache.entries) != 0 {
				t.Fatal("cancelled watch became a leaked binding")
			}
		}
	})
}

func TestManualUnbindHistoryHitBeforeCompletion(t *testing.T) {
	s := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{LCP: true})
	t.Cleanup(s.Stop)
	m := NewManager(nil, s, nil)
	ctx := affinityCallerContext(t, "caller", "test")
	s.BindSession(ctx, "test", "model", lcpOptions("branch", false), "a")
	rows, _ := m.SessionBindings("")
	turn := &core.WebsocketTurn{}
	ctx = core.WithWebsocketTurn(ctx, turn)
	_, opts, err := m.prepareProviderRequests(ctx, []string{"test"}, core.Request{}, lcpOptions("branch", true), core.RequestOperationExecute)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || s.historyPreferredAuth(ctx, "test", "model", opts) != "a" {
		t.Fatal("no history match")
	}
	m.UnbindSession(rows[0].SessionID, "")
	s.BindSession(ctx, "test", "model", opts, "a")
	if rows, _ := m.SessionBindings(""); len(rows) != 0 || !turn.Affinity.Load().Revoked() {
		t.Fatal("a late history hit retained the old pin")
	}
}
