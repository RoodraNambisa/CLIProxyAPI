package auth

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
)

type nativeRealtimeLegacySelector struct{ RoundRobinSelector }

func TestNativeRealtimeAliasFilteringBeforePriority(t *testing.T) {
	for _, mode := range []string{"scheduler", "legacy", "credential-alias"} {
		t.Run(mode, func(t *testing.T) {
			var selector Selector
			if mode == "legacy" {
				selector = &nativeRealtimeLegacySelector{}
			}
			m := NewManager(nil, selector, nil)
			m.SetConfig(&config.Config{Routing: config.RoutingConfig{PerAuthRequestLimit: 1, PerAuthRequestWindowMinutes: 1}})
			m.RegisterExecutor(&authFallbackExecutor{id: "codex"})
			reg := registry.GetGlobalRegistry()
			add := func(suffix, model, priority string) *Auth {
				id := t.Name() + suffix
				a := &Auth{Provider: "codex", ID: id, Status: StatusActive, Attributes: map[string]string{"priority": priority}, Metadata: map[string]any{"access_token": "fixture"}}
				if mode == "credential-alias" {
					a.SetCredentialModelAliases([]config.OAuthModelAlias{{Name: model, Alias: "voice"}})
				}
				registered, err := m.Register(t.Context(), a)
				if err != nil {
					t.Fatal(err)
				}
				reg.RegisterClient(id, "codex", []*registry.ModelInfo{{ID: "voice", Type: registry.CodexRealtimeModelType, UpstreamID: model}})
				t.Cleanup(func() { reg.UnregisterClient(id) })
				m.RefreshSchedulerEntry(id)
				return registered
			}
			live := add("-live", "gpt-live-1.2", "10")
			if l, err := m.AcquireCodexRealtime(t.Context(), nil, "voice", nil); !errors.Is(err, ErrRealtimeRequiresWebRTC) || l != nil {
				t.Fatalf("mismatch: %v", err)
			}
			if v := m.admission.Overview(time.Now(), 60, false, false); v.Active != 0 {
				t.Fatal("incompatible transport leaked admission")
			}
			if ok, _ := m.authRequestLimiter().availableAt(live.ID, m.routingAuthRequestLimitPolicyForAuth(live), time.Now()); !ok {
				t.Fatal("mismatch consumed an RPM slot")
			}
			other := add("-rt", "gpt-realtime-2.1", "1")
			if mode == "scheduler" && (!m.useSchedulerFastPath() || m.routeAwareSelectionRequiredForProviders([]string{"codex"}, "voice", nil)) {
				t.Fatal("fixture did not exercise scheduler")
			}
			for _, rtc := range []bool{false, true} {
				var lease *CodexLiveLease
				var err error
				if rtc {
					lease, err = m.AcquireCodexRealtime(t.Context(), t.Context(), "voice", nil)
				} else {
					lease, err = m.AcquireCodexRealtime(t.Context(), nil, "voice", nil)
				}
				if err != nil {
					t.Fatal(err)
				}
				a := lease.CloneAuth()
				if rtc && lease.Model() != "gpt-live-1.2" || !rtc && lease.Model() != "gpt-realtime-2.1" {
					t.Errorf("wrong wire model %q", lease.Model())
				}
				lease.Close()
				if (rtc && a.ID != live.ID) || (!rtc && a.ID != other.ID) {
					t.Errorf("wrong transport selected %q (webrtc=%v)", a.ID, rtc)
				}
			}
			current, _ := m.GetByID(live.ID)
			if current.Disabled || current.Unavailable || current.LastError != nil || current.Status != StatusActive {
				t.Fatal("capability mismatch marked credential failed")
			}
		})
	}
}

func TestNativeRealtimeQueueIsolationAndPublishedSource(t *testing.T) {
	m := NewManager(nil, &FillFirstSelector{}, nil)
	t.Cleanup(m.admission.Close)
	m.SetConfig(&config.Config{Routing: config.RoutingConfig{PerAuthConcurrency: 1, Queue: config.AdmissionQueue{Enabled: true}}})
	m.RegisterExecutor(&authFallbackExecutor{id: "codex"})
	reg := registry.GetGlobalRegistry()
	// The alias table still points at an excluded source. The final registration
	// is authoritative, even when the visible name is unchanged on reload.
	for _, entry := range []struct{ suffix, model, priority string }{{"rtc", "gpt-live-1.2", "5"}, {"ws", "gpt-realtime-2", "3"}} {
		id := t.Name() + entry.suffix
		a := &Auth{ID: id, Provider: "codex", Status: StatusActive, Attributes: map[string]string{"priority": entry.priority}, Metadata: map[string]any{"access_token": "synthetic"}}
		a.SetCredentialModelAliases([]config.OAuthModelAlias{{Name: "gpt-live-1.1", Alias: "mixed-room"}})
		if _, err := m.Register(t.Context(), a); err != nil {
			t.Fatal(err)
		}
		reg.RegisterClient(id, "codex", []*registry.ModelInfo{{ID: "mixed-room", UpstreamID: entry.model, Type: registry.CodexRealtimeModelType}})
		t.Cleanup(func() { reg.UnregisterClient(id) })
		m.RefreshSchedulerEntry(id)
	}
	first, err := m.AcquireCodexRealtime(t.Context(), nil, "mixed-room", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	if first.Model() != "gpt-realtime-2" {
		t.Fatalf("unpublished source selected %s", first.Model())
	}
	if err := first.CommitUpstream(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		waiting, err := m.AcquireCodexRealtime(ctx, nil, "mixed-room", nil)
		if waiting != nil {
			waiting.Close()
		}
		done <- err
	}()
	awaitAdmission(t, func() bool { n, _ := m.admission.Queue.Counts(""); return n == 1 })
	setup, stop := context.WithTimeout(t.Context(), 2*time.Second)
	defer stop()
	call, err := m.AcquireCodexRealtime(setup, t.Context(), "mixed-room", nil)
	if err != nil {
		t.Fatalf("WebRTC queued behind WS: %v", err)
	}
	defer call.Close()
	if call.Model() != "gpt-live-1.2" {
		t.Fatal("wrong WebRTC route")
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("unexpected WS wait: %v", err)
	}
}

func TestNativeRealtimeRejectsResponsesAPIKeys(t *testing.T) {
	m := NewManager(nil, nil, nil)
	t.Cleanup(m.admission.Close)
	m.RegisterExecutor(&authFallbackExecutor{id: "codex"})
	a := &Auth{ID: t.Name(), Provider: "codex", Status: StatusActive, Attributes: map[string]string{"config_kind": "codex", "websockets": "true", "api_key": "fixture", "base_url": "https://fixture.invalid/v1"}, Metadata: map[string]any{"access_token": "ignored"}}
	registerFallbackAuthForModel(t, m, a, "gpt-realtime")
	for _, lifetime := range []context.Context{nil, t.Context()} {
		lease, err := m.AcquireCodexRealtime(t.Context(), lifetime, "gpt-realtime", nil)
		if err == nil || lease != nil {
			t.Fatal("Responses credential acquired native OAuth connection")
		}
	}
}
