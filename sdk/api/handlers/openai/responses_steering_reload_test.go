package openai

import (
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/tidwall/gjson"
)

const steerWithImage = `{"type":"response.steer","event_id":"image","previous_response_id":"r1","input":[{"type":"additional_tools","tools":[{"type":"image_generation"},{"type":"function","name":"inspect"}]}],"tools":[{"type":"image_generation"}],"tool_choice":{"type":"image_generation"}}`

func (f *steeringFixture) reloadImagePolicy(action string, priority int) {
	cfg := steeringConfig(true, 4)
	cfg.AuthModelExclusions = []config.AuthModelExclusionRule{{
		Providers: []string{"codex"}, DisableImageGeneration: true,
		DisableImageGenerationPriorities: []int{priority},
	}}
	cfg.DisabledImageGenerationToolAction = action
	cfg.DisabledImageGenerationToolError = config.DisabledImageGenerationToolErrorConfig{StatusCode: 422, Message: "new policy"}
	f.manager.SetConfig(cfg)
	f.handler.UpdateClients(&cfg.SDKConfig)
	f.manager.RegisterExecutor(executor.NewCodexAutoExecutor(cfg))
}

func TestCodexSteeringActiveImagePolicyReload(t *testing.T) {
	for _, scenario := range []string{"remove", "error", "priority", "credential", "relaxed"} {
		t.Run(scenario, func(t *testing.T) {
			f := newSteeringCombinedFixture(t, true, 4, "passthrough", "", `{"type":"response.create","model":"gpt-5.4","input":[]}`, func(a *auth.Auth) {
				a.Attributes["config_id"] = "fixture"
				a.Attributes["config_usage_index"] = "fixture"
				if scenario == "credential" {
					delete(a.Attributes, "config_id")
					delete(a.Attributes, "config_usage_index")
					a.Attributes[auth.SourceHashAttributeKey] = "fixture"
				}
			})
			switch scenario {
			case "priority", "credential":
				f.reloadImagePolicy("remove", 5)
				a, ok := f.manager.GetByID(f.stats.id)
				if !ok {
					t.Fatal("missing bound credential")
				}
				if scenario == "priority" {
					a.Attributes["priority"] = "5"
				} else {
					a.Attributes[auth.CodexImageGenerationAttributeKey] = "chat"
				}
				current, err := f.manager.Update(t.Context(), a)
				if err != nil || current.RuntimeInstanceID() != a.RuntimeInstanceID() {
					t.Fatalf("expected in-place update: %v", err)
				}
			case "error":
				f.reloadImagePolicy("error", 0)
			case "relaxed":
				f.reloadImagePolicy("remove", 0)
				f.reloadImagePolicy("remove", 5)
			default:
				f.reloadImagePolicy("remove", 0)
			}
			f.send(f.client, steerWithImage)
			used := 2
			if scenario == "error" {
				used = 1
			} else {
				got := f.read(f.upstream, "response.steer")
				if scenario == "relaxed" {
					if got != steerWithImage {
						t.Fatal("non-matching priority filtered")
					}
				} else if strings.Contains(got, "image_generation") || gjson.Get(got, "input.0.tools.0.name").Str != "inspect" {
					t.Fatalf("wrong bound policy: %s", got)
				}
				f.forward(`{"type":"response.steer.failed","steer":{"id":"s","previous_response_id":"r1"}}`)
			}
			f.control(`{"type":"response.interrupt","response_id":"r1"}`)
			if scenario == "error" {
				msg := f.read(f.client, "error")
				if gjson.Get(msg, "status").Int() != 422 || gjson.Get(msg, "event_id").Str != "image" {
					t.Fatal(msg)
				}
			}
			f.forward(`{"type":"response.cancelled","response":{"id":"r1","status":"cancelled"}}`)
			f.checkTraffic(0, used)
			if f.connections.Load() != 1 {
				t.Fatal("policy change caused a new upstream request")
			}
		})
	}
}
