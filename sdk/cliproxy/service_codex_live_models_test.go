package cliproxy

import (
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

func TestCodexLiveModelRegistrationEligibilityAndExclusions(t *testing.T) {
	for _, mode := range []string{"disabled", "oauth", "apikey", "agent", "refresh-only", "excluded", "prefix"} {
		t.Run(mode, func(t *testing.T) {
			cfg := &config.Config{}
			cfg.Codex.LiveEnabled = mode != "disabled"
			a := &coreauth.Auth{ID: "live-registration-" + t.Name(), Provider: "codex", Status: coreauth.StatusActive, Metadata: map[string]any{"access_token": "fixture"}}
			if mode == "apikey" {
				a.Attributes = map[string]string{"api_key": "fixture", "auth_kind": "apikey"}
			}
			if mode == "agent" {
				a.Metadata["auth_mode"] = "agent_identity"
			}
			if mode == "refresh-only" {
				a.Metadata = map[string]any{"refresh_token": "fixture"}
			}
			if mode == "excluded" {
				cfg.OAuthExcludedModels = map[string][]string{"codex": {"gpt-live-*", "gpt-realtime*"}}
			}
			prefix := ""
			if mode == "prefix" {
				a.Prefix = "team"
				prefix = "team/"
			}
			service := &Service{cfg: cfg, coreManager: coreauth.NewManager(nil, nil, nil)}
			service.registerModelsForAuth(a)
			reg := registry.GetGlobalRegistry()
			t.Cleanup(func() { reg.UnregisterClient(a.ID) })
			for _, model := range registry.GetCodexRealtimeModels() {
				id := model.ID
				want := mode == "oauth" || mode == "prefix"
				if got := reg.ClientSupportsModel(a.ID, prefix+id); got != want {
					t.Fatalf("native route %s registration = %v, want %v", prefix+id, got, want)
				}
			}
		})
	}
}

func TestCodexLiveModelRegistrationFollowsHotUpdate(t *testing.T) {
	before, enabled, after := &config.Config{}, &config.Config{}, &config.Config{}
	enabled.Codex.LiveEnabled = true
	if !shouldRefreshCodexRegistrations(before, enabled) || !shouldRefreshCodexRegistrations(enabled, after) || shouldRefreshCodexRegistrations(before, after) {
		t.Fatal("Live admission change did not refresh native model registration")
	}
	m := coreauth.NewManager(nil, nil, nil)
	a := &coreauth.Auth{ID: "live-hot-models-" + t.Name(), Provider: "codex", Status: coreauth.StatusActive, Metadata: map[string]any{"access_token": "fixture"}}
	if _, errRegister := m.Register(t.Context(), a); errRegister != nil {
		t.Fatal(errRegister)
	}
	reg := registry.GetGlobalRegistry()
	defer reg.UnregisterClient(a.ID)
	service := &Service{coreManager: m}
	for _, cfg := range []*config.Config{before, enabled, after} {
		service.cfg = cfg
		if !service.refreshModelRegistrationForAuth(a) {
			t.Fatal("credential registration refresh failed")
		}
		for _, model := range registry.GetCodexRealtimeModels() {
			if got := reg.ClientSupportsModel(a.ID, model.ID); got != cfg.Codex.LiveEnabled {
				t.Fatalf("model %s did not follow the saved setting", model.ID)
			}
		}
	}
}

func TestCodexLiveModelRegistrationRetainsAliasPrefixAndNativeType(t *testing.T) {
	cfg := &config.Config{}
	cfg.Codex.LiveEnabled = true
	cfg.OAuthModelAlias = map[string][]config.OAuthModelAlias{"codex": {{Name: registry.CodexLiveV3ModelID, Alias: "voice"}}}
	a := &coreauth.Auth{ID: "live-alias-" + t.Name(), Provider: "codex", Prefix: "team", Status: coreauth.StatusActive, Metadata: map[string]any{"access_token": "fixture"}}
	service := &Service{cfg: cfg, coreManager: coreauth.NewManager(nil, nil, nil)}
	service.registerModelsForAuth(a)
	reg := registry.GetGlobalRegistry()
	defer reg.UnregisterClient(a.ID)
	for _, info := range reg.GetModelsForClient(a.ID) {
		if info.ID == "team/voice" {
			if info.UpstreamID != registry.CodexLiveV3ModelID || info.Type != registry.CodexRealtimeModelType {
				t.Fatal("native model metadata was lost through alias and prefix mapping")
			}
			return
		}
	}
	t.Fatal("native realtime alias was not registered")
}

func TestCodexLiveAPIKeyRegistrationFollowsProjectGate(t *testing.T) {
	const live = coreauth.OpenAILiveModel
	const base = "https://fixture.invalid/v1"
	id := t.Name()
	a := &coreauth.Auth{ID: id, Provider: "codex", Prefix: "team", Status: coreauth.StatusActive, Attributes: map[string]string{
		"config_id": id, "config_kind": "codex", "api_key": "synthetic", "base_url": base, "websockets": "true",
	}}
	reg := registry.GetGlobalRegistry()
	t.Cleanup(func() { reg.UnregisterClient(id) })
	service := &Service{coreManager: coreauth.NewManager(nil, nil, nil)}
	for _, mode := range []string{"off", "enabled", "off", "forced-prefix", "excluded", "rotated", "wrong-base", "shadowed", "renamed", "enabled"} {
		key := config.CodexKey{APIKey: "synthetic", BaseURL: base, Prefix: a.Prefix, Models: []config.CodexModel{
			{Name: live}, {Name: "gpt-live-1.2-codex"}, {Name: "gpt-realtime"}, {Name: "text-model"},
		}}
		key.CredentialID = id
		switch mode {
		case "excluded":
			key.ExcludedModels = []string{"gpt-live-*"}
		case "rotated":
			key.APIKey = "new"
		case "wrong-base":
			key.BaseURL = "https://another.invalid/v1"
		case "renamed":
			key.Models[0].Alias = "voice"
		case "shadowed":
			key.Models = append(key.Models, config.CodexModel{Name: "other", Alias: live})
		}
		cfg := &config.Config{CodexKey: []config.CodexKey{key}}
		cfg.ForceModelPrefix = mode == "forced-prefix"
		cfg.Codex.LiveEnabled = true
		cfg.Multimedia.LiveSessions = mode != "off"
		cfg.IndexAPICredentials()
		if service.cfg != nil && service.cfg.Multimedia.LiveSessions != cfg.Multimedia.LiveSessions && !shouldRefreshCodexRegistrations(service.cfg, cfg) {
			t.Fatal("project switch did not trigger registration refresh")
		}
		service.cfg = cfg
		service.registerModelsForAuthPreservingState(a)
		if got := reg.ClientSupportsModel(id, live); got != (mode == "enabled") {
			t.Errorf("project registration for %s is %t", mode, got)
		}
		for _, unavailable := range []string{"gpt-live-1.2-codex", "gpt-realtime", "team/" + live, "voice"} {
			if reg.ClientSupportsModel(id, unavailable) {
				t.Errorf("%s exposed invalid route %q", mode, unavailable)
			}
		}
		if !reg.ClientSupportsModel(id, "team/text-model") {
			t.Fatalf("%s lost Responses model", mode)
		}
	}
}

func TestCodexLiveProjectTogglePreservesTextCooldown(t *testing.T) {
	const base = "https://fixture.invalid/v1"
	id := t.Name()
	makeCfg := func(enabled bool) *config.Config {
		cfg := &config.Config{CodexKey: []config.CodexKey{{APIKey: "fixture", BaseURL: base, Models: []config.CodexModel{{Name: "text"}, {Name: coreauth.OpenAILiveModel}}}}}
		cfg.CodexKey[0].CredentialID = id
		cfg.Multimedia.LiveSessions = enabled
		cfg.IndexAPICredentials()
		return cfg
	}
	manager := coreauth.NewManager(nil, nil, nil)
	s := &Service{cfg: makeCfg(false), coreManager: manager}
	a, err := manager.Register(t.Context(), &coreauth.Auth{ID: id, Provider: "codex", Status: coreauth.StatusActive, Attributes: map[string]string{
		"config_id": id, "config_kind": "codex", "api_key": "fixture", "base_url": base,
	}, ModelStates: map[string]*coreauth.ModelState{"text": {Quota: coreauth.QuotaState{BackoffLevel: 7}}}})
	if err != nil {
		t.Fatal(err)
	}
	reg := registry.GetGlobalRegistry()
	defer reg.UnregisterClient(id)
	s.registerModelsForAuth(a)
	reg.SuspendClientModel(id, "text", "fixture")
	for _, enabled := range []bool{true, false} {
		if _, err := s.ApplyRuntimeConfig(t.Context(), makeCfg(enabled)); err != nil {
			t.Fatal(err)
		}
		if reg.ClientSupportsModel(id, coreauth.OpenAILiveModel) != enabled {
			t.Fatal("project registration stale")
		}
		current, _ := manager.GetByID(id)
		if state := current.ModelStates["text"]; state == nil || state.Quota.BackoffLevel != 7 || reg.GetModelCount("text") != 0 {
			t.Fatal("project toggle cleared text cooldown")
		}
	}
}

func TestCodexProjectRealtimeAndAudioSwitches(t *testing.T) {
	id := t.Name()
	base := "https://fixture.invalid/v1"
	a := &coreauth.Auth{ID: id, Provider: "codex", Status: coreauth.StatusActive, Attributes: map[string]string{"config_id": id, "config_kind": "codex", "api_key": "synthetic", "base_url": base}}
	key := config.CodexKey{APIKey: "synthetic", BaseURL: base, Models: []config.CodexModel{{Name: "gpt-realtime-2.1"}, {Name: "gpt-4o-mini-tts"}, {Name: "gpt-transcribe"}, {Name: "text-model"}, {Name: "gpt-live-1.2-codex"}}}
	key.CredentialID = id
	reg := registry.GetGlobalRegistry()
	t.Cleanup(func() { reg.UnregisterClient(id) })
	service := &Service{coreManager: coreauth.NewManager(nil, nil, nil)}
	for _, values := range [][2]bool{{false, false}, {true, false}, {true, true}, {false, true}, {false, false}} {
		cfg := &config.Config{CodexKey: []config.CodexKey{key}}
		cfg.Multimedia.Realtime = values[0]
		cfg.Multimedia.Audio = values[1]
		cfg.IndexAPICredentials()
		if service.cfg != nil && !shouldRefreshCodexRegistrations(service.cfg, cfg) {
			t.Fatal("stale registration")
		}
		service.cfg = cfg
		service.registerModelsForAuthPreservingState(a)
		for model, want := range map[string]bool{"gpt-realtime-2.1": values[0], "gpt-4o-mini-tts": values[1], "gpt-transcribe": values[0] || values[1], "text-model": true, "gpt-live-1.2-codex": false} {
			if reg.ClientSupportsModel(id, model) != want || reg.ClientUsesRealtime(id, model) != (want && model != "text-model") {
				t.Errorf("unexpected catalog %v %s", values, model)
			}
		}
	}
}
