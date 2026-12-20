package auth

import (
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

func TestSchedulerRealtimeFillRange(t *testing.T) {
	for _, format := range []translator.Format{codexWebSocket, codexWebRTC, openAILiveFormat} {
		t.Run(format.String(), func(t *testing.T) {
			reg := registry.GetGlobalRegistry()
			add := func(label, provider, source string, key bool) *Auth {
				a := &Auth{ID: schedulerTestID(t, label), Provider: provider, Metadata: map[string]any{"access_token": "fixture"}}
				if key {
					a.Metadata = nil
					a.Attributes = map[string]string{"config_kind": "codex", "api_key": "fixture"}
					if provider != "codex" {
						a.Attributes["config_kind"] = "openai"
						a.Attributes["compat_name"] = provider
					}
				}
				reg.RegisterClient(a.ID, provider, []*registry.ModelInfo{{ID: OpenAILiveModel, UpstreamID: source}})
				t.Cleanup(func() { reg.UnregisterClient(a.ID) })
				return a
			}
			project := format == openAILiveFormat
			source := registry.CodexRealtimeModelID
			secondProvider := "codex"
			if project {
				source, secondProvider = OpenAILiveModel, "project"
			}
			excluded := add("a", "codex", OpenAILiveModel, format == codexWebRTC)
			first := add("b", "codex", source, project)
			second := add("c", secondProvider, source, project)
			next := add("d", "codex", source, project)
			s := newSchedulerForTest(&FillFirstSelector{Range: 2}, excluded, first, second, next)
			providers := []string{"codex"}
			if project {
				providers = append(providers, secondProvider)
			}
			pick := func() string {
				t.Helper()
				got, _, err := s.pickMixed(t.Context(), providers, OpenAILiveModel, core.Options{SourceFormat: format}, nil)
				if err != nil || got == nil {
					t.Fatalf("pick failed: %v", err)
				}
				return got.ID
			}
			seen := map[string]bool{}
			for range 80 {
				seen[pick()] = true
			}
			if len(seen) != 2 || !seen[first.ID] || !seen[second.ID] {
				t.Fatalf("first eligible group = %v, want %s and %s", seen, first.ID, second.ID)
			}

			// A cooling member keeps its position. Only exhausting both
			// members may advance to the next group.
			cooling := first.Clone()
			cooling.ModelStates = map[string]*ModelState{OpenAILiveModel: {
				Unavailable: true, NextRetryAfter: time.Now().Add(time.Hour),
			}}
			s.upsertAuth(cooling)
			for range 40 {
				if got := pick(); got != second.ID {
					t.Fatalf("partially cooling group picked %s, want %s", got, second.ID)
				}
			}
			s.setRoutingConfig(config.RoutingConfig{FillFirstRange: 2, PerAuthRequestLimit: 1, PerAuthRequestWindowMinutes: 1})
			if got := pick(); got != second.ID {
				t.Fatalf("before limit picked %s, want %s", got, second.ID)
			}
			if got := pick(); got != next.ID {
				t.Fatalf("exhausted group picked %s, want %s", got, next.ID)
			}
		})
	}
}

func TestSchedulerRealtimeFillRangeProjectPolicy(t *testing.T) {
	// All keys pass the protocol check. Only the project policy excludes B.
	// Keep the same shard for ordinary requests to detect accidental mutation.
	var pool []*Auth
	for _, label := range []string{"a", "b", "c", "d"} {
		pool = append(pool, &Auth{ID: schedulerTestID(t, label), Provider: "codex",
			Attributes: map[string]string{"config_kind": "codex", "api_key": "fixture"}})
	}
	s := newSchedulerForTest(&FillFirstSelector{Range: 2}, pool...)
	allowed := func(a *Auth) bool { return a.ID != pool[1].ID }
	for _, format := range []translator.Format{openAILiveFormat, translator.FormatOpenAI} {
		seen := map[string]bool{}
		for range 80 {
			got, err := s.pickSingle(t.Context(), "codex", "", core.Options{SourceFormat: format}, nil, allowed)
			if err != nil || got == nil {
				t.Fatalf("%s pick failed: %v", format, err)
			}
			seen[got.ID] = true
		}
		if !seen[pool[0].ID] || seen[pool[1].ID] || seen[pool[2].ID] != (format == openAILiveFormat) || seen[pool[3].ID] {
			t.Fatalf("%s picked unexpected group %v", format, seen)
		}
	}
}
