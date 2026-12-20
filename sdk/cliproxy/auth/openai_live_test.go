package auth

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	sdkaccess "github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
)

func openAILiveFixture(t *testing.T) (*Manager, *config.Config, *Auth) {
	t.Helper()
	const base = "https://api.openai.com/v1"
	cfg := &config.Config{
		Routing: config.RoutingConfig{PerAuthConcurrency: 1, PerAuthRequestLimit: 1, PerAuthRequestWindowMinutes: 1},
		OpenAICompatibility: []config.OpenAICompatibility{{
			Name: "project", BaseURL: base, Models: []config.OpenAICompatibilityModel{{Name: OpenAILiveModel}},
			APIKeyEntries: []config.OpenAICompatibilityAPIKey{{APIKey: "synthetic"}},
		}},
	}
	manager := NewManager(nil, &FillFirstSelector{}, nil)
	manager.SetConfig(cfg)
	manager.RegisterExecutor(&liveHTTPExecutor{authFallbackExecutor: authFallbackExecutor{id: "project"}, prepare: func(req *http.Request, a *Auth) error {
		req.Header.Set("X-Local-Executor", a.ExecutionProvider())
		return nil
	}})
	a := &Auth{ID: t.Name() + "-project", Provider: "project", Attributes: map[string]string{
		"api_key": "synthetic", "base_url": base, "compat_name": "project", "provider_key": "project", "config_kind": "openai",
	}}
	registerFallbackAuthForModel(t, manager, a, OpenAILiveModel)
	return manager, cfg, a
}

func TestOpenAILiveLeaseAdmissionPriorityAndLimits(t *testing.T) {
	m, cfg, a := openAILiveFixture(t)
	cfg.APIKeys = []string{"local"}
	cfg.APIKeyGroups = []config.APIKeyGroup{{APIKey: "local", AllowedPriorities: config.APIKeyPriorityList{0}}}
	m.SetConfig(cfg)
	m.RegisterExecutor(&liveHTTPExecutor{authFallbackExecutor: authFallbackExecutor{id: "codex"}})
	registerFallbackAuthForModel(t, m, &Auth{ID: t.Name() + "-subscription", Provider: "codex", Attributes: map[string]string{"priority": "100"}, Metadata: map[string]any{"access_token": "synthetic"}}, OpenAILiveModel)
	for _, mode := range []string{"mixed", "priority"} {
		other := a.CloneWithoutRuntimeInstance()
		other.ID = t.Name() + "-" + mode
		if mode == "priority" {
			other.Attributes["priority"] = "99"
		} else {
			other.Metadata = map[string]any{"access_token": "synthetic"}
		}
		registerFallbackAuthForModel(t, m, other, OpenAILiveModel)
	}
	c, _ := gin.CreateTestContext(nil)
	c.Set("apiKey", "local")
	c.Set("accessProvider", sdkaccess.DefaultAccessProviderName)
	ctx := context.WithValue(t.Context(), "gin", c)
	pick := func() (*CodexLiveLease, error) {
		return m.AcquireOpenAILiveSession(ctx, t.Context(), []string{"codex", "project"}, "", []byte("synthetic"))
	}
	for _, commit := range []bool{false, true} {
		lease, err := pick()
		if err != nil || lease.auth.ID != a.ID || lease.Context().Value("gin") != nil || lease.Model() != OpenAILiveModel {
			t.Fatal("incorrect selection or setup retained")
		}
		t.Cleanup(lease.Close)
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://api.openai.com/v1/live/sessions", nil)
		if lease.PrepareHttpRequest(req) != nil || req.Header.Get("X-Local-Executor") != "project" || lease.slot.Committed() {
			t.Fatal("wrong executor or early commit")
		}
		if commit && lease.CommitUpstream() != nil {
			t.Fatal("reservation commit failed")
		}
		if second, err := pick(); second != nil || err == nil {
			second.Close()
			t.Fatal("credential concurrency or priority bypassed")
		}
		lease.Close()
		if got := m.TrafficController().Overview(time.Now(), 60, false, false).Active; got != 0 {
			t.Fatalf("leaked logical admission, active=%d", got)
		}
	}
	if lease, err := pick(); lease != nil || err == nil {
		lease.Close()
		t.Fatal("committed request limit was refunded")
	}
}

func TestOpenAILiveLeaseRejectsUnconfiguredOrMixedCredentials(t *testing.T) {
	for _, mode := range []string{"no-key", "no-model", "private-alias", "key-override", "disabled", "base", "oauth", "mixed", "other-kind", "subscriber"} {
		t.Run(mode, func(t *testing.T) {
			m, cfg, a := openAILiveFixture(t)
			entry := &cfg.OpenAICompatibility[0]
			switch mode {
			case "no-key":
				entry.APIKeyEntries = nil
			case "no-model":
				entry.Models = nil
			case "private-alias":
				entry.Models[0].Alias = "other"
			case "key-override":
				entry.APIKeyEntries[0].Models = &[]config.OpenAICompatibilityModel{{Name: "other"}}
			case "disabled":
				entry.APIKeyEntries[0].Disabled = true
			case "base":
				entry.BaseURL = "https://another.invalid/v1"
			case "oauth", "mixed", "other-kind", "subscriber":
				changed, _ := m.GetByID(a.ID)
				switch mode {
				case "oauth":
					changed.Metadata = map[string]any{"auth_mode": "oauth"}
				case "mixed":
					changed.Metadata = map[string]any{"refresh_token": "synthetic"}
				case "other-kind":
					changed.Attributes["config_kind"] = "codex"
				case "subscriber":
					delete(changed.Attributes, "api_key")
					changed.Metadata = map[string]any{"access_token": "synthetic"}
				}
				if _, err := m.Update(t.Context(), changed); err != nil {
					t.Fatal("fixture update failed")
				}
			}
			m.SetConfig(cfg)
			if lease, err := m.AcquireOpenAILiveSession(t.Context(), t.Context(), []string{"project"}, "", nil); err == nil || lease != nil {
				lease.Close()
				t.Fatal("ineligible credential acquired a public lease")
			}
			if m.TrafficController().Overview(time.Now(), 60, false, false).Active != 0 {
				t.Fatal("failed admission leaked")
			}
		})
	}
}

func TestOpenAILiveLeaseKeyRotation(t *testing.T) {
	for _, indexed := range []bool{true, false} {
		t.Run(map[bool]string{true: "indexed", false: "unindexed"}[indexed], func(t *testing.T) {
			m, cfg, a := openAILiveFixture(t)
			a.Attributes["config_id"] = a.ID
			if _, err := m.Update(t.Context(), a); err != nil {
				t.Fatal(err)
			}
			publish := func(key string) {
				next := &config.Config{Routing: cfg.Routing, OpenAICompatibility: []config.OpenAICompatibility{cfg.OpenAICompatibility[0]}}
				next.OpenAICompatibility[0].APIKeyEntries = []config.OpenAICompatibilityAPIKey{
					{APIKey: "synthetic"},
					{APIManagement: config.APIManagement{CredentialID: a.ID}, APIKey: key},
				}
				if indexed {
					next.IndexAPICredentials()
				}
				m.SetConfig(next)
			}
			check := func(want bool) {
				t.Helper()
				lease, err := m.AcquireOpenAILiveSession(t.Context(), t.Context(), []string{"project"}, "", nil)
				defer lease.Close()
				if (lease != nil) != want || (err == nil) != want {
					t.Fatalf("lease available = %v, want %v", lease != nil, want)
				}
			}
			publish("synthetic")
			check(true)
			// The server publishes configuration before the watcher updates auths.
			publish(" rotated ")
			check(false)
			if m.TrafficController().Overview(time.Now(), 60, false, false).Active != 0 {
				t.Fatal("stale key retained an admission slot")
			}
			a.Attributes["api_key"] = "rotated"
			if _, err := m.Update(t.Context(), a); err != nil {
				t.Fatal(err)
			}
			check(true)
		})
	}
}

func TestOpenAILiveCooldownSnapshot(t *testing.T) {
	m, cfg, a := openAILiveFixture(t)
	next, err := config.ParseConfigBytes([]byte("routing:\n  cooldown:\n    status-code: 529\n"))
	if err != nil {
		t.Fatal(err)
	}
	next.OpenAICompatibility = cfg.OpenAICompatibility
	m.SetConfig(next)
	a.ModelStates = map[string]*ModelState{OpenAILiveModel: {
		Unavailable: true, NextRetryAfter: time.Now().Add(time.Minute), Quota: QuotaState{Exceeded: true},
	}}
	if _, err := m.Update(t.Context(), a); err != nil {
		t.Fatal(err)
	}
	lease, err := m.AcquireOpenAILiveSession(t.Context(), t.Context(), []string{"project"}, "", nil)
	defer lease.Close()
	m.SetConfig(cfg)
	var projected *openAILiveCooldown
	var raw *modelCooldownError
	if lease != nil || !errors.As(err, &projected) || !errors.As(err, &raw) ||
		statusCodeFromError(err) != http.StatusTooManyRequests || projected.LiveCooldownStatusCode() != 529 {
		t.Fatal("Live cooldown lost the original error or the selected client status")
	}
}

func TestOpenAILiveLeaseLifetime(t *testing.T) {
	m, _, a := openAILiveFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	lease, err := m.AcquireOpenAILiveSession(ctx, t.Context(), []string{"project"}, "", nil)
	if err != nil {
		t.Fatal("could not acquire public lease")
	}
	defer lease.Close()
	cancel()
	if lease.Context().Err() != nil || lease.CommitUpstream() != nil {
		t.Fatal("session retained setup cancellation")
	}
	if err := m.Delete(t.Context(), a.ID); err != nil {
		t.Fatal("could not retire test credential")
	}
	select {
	case <-lease.Context().Done():
	case <-time.After(time.Second):
		t.Fatal("credential retirement did not cancel session")
	}
	if !errors.Is(lease.Context().Err(), context.Canceled) || lease.CommitUpstream() == nil {
		t.Fatal("retired lease remained usable")
	}
}

func TestOpenAILiveCodexProjectHeaderRotation(t *testing.T) {
	key := config.CodexKey{APIKey: "fixture", BaseURL: "https://fixture.invalid/v1", Models: []config.CodexModel{{Name: OpenAILiveModel}}, Headers: map[string]string{"OpenAI-Project": "one"}}
	key.CredentialID = t.Name()
	cfg := &config.Config{CodexKey: []config.CodexKey{key}}
	cfg.IndexAPICredentials()
	cfg.Multimedia.LiveSessions = true
	a := &Auth{ID: t.Name(), Provider: "codex", Attributes: map[string]string{"api_key": key.APIKey, "base_url": key.BaseURL, "config_kind": "codex", "config_id": t.Name(), "header:OpenAI-Project": "one"}}
	if !CodexProjectLiveEnabled(cfg, a) {
		t.Fatal("matching project not admitted")
	}
	for _, headers := range []map[string]string{nil, {"OpenAI-Project": "two"}, {"OpenAI-Project": "one", "OpenAI-Organization": "other"}} {
		cfg.CodexKey[0].Headers = headers
		if CodexProjectLiveEnabled(cfg, a) {
			t.Fatal("stale project credential admitted")
		}
	}
}
