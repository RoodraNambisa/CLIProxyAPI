package openai

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"github.com/tidwall/gjson"
)

func TestResponsesInterruptedContinuationKeepsRouting(t *testing.T) {
	for _, steer := range []bool{false, true} {
		for _, kind := range []string{"response.create", "response.append"} {
			t.Run(fmt.Sprintf("%s/steering=%t", kind, steer), func(t *testing.T) {
				const key = "11111111-1111-4111-b111-111111111111"
				initial := `{
					"type":"response.create","model":"gpt-5.4","prompt_cache_key":"` + key + `",
					"client_metadata":{"x-codex-window-id":"synthetic-window","private":"do-not-forward",
						"x-codex-turn-metadata":{"thread_id":"original","request_kind":"memory","installation_id":"synthetic-id"}},
					"input":[{"role":"user","content":"private-turn"}]
				}`
				f := newSteeringUsageFixture(t, steer, 9, "raw", initial)
				defer f.closeAndWait()
				f.interruptResponse("r1", 3)
				f.send(f.client, fmt.Sprintf(`{"type":%q,"previous_response_id":"r1","input":[{"role":"user","content":"continue"}]}`, kind))
				got := f.read(f.upstream, "response.create")
				for path, want := range map[string]string{
					"model": "gpt-5.4", "previous_response_id": "r1", "prompt_cache_key": key,
					"client_metadata.x-codex-window-id":       "synthetic-window",
					"client_metadata.x-codex-installation-id": "synthetic-id",
					"input.#": "1", "input.0.content": "continue",
				} {
					if gjson.Get(got, path).String() != want {
						t.Errorf("lost %s", path)
					}
				}
				if strings.Contains(got, "do-not-forward") || strings.Contains(got, "private-turn") {
					t.Error("interrupted content leaked")
				}
				f.forward(`{"type":"response.created","response":{"id":"r2"}}`)
				f.forward(`{"type":"response.completed","response":{"id":"r2","status":"completed","output":[]}}`)
				if f.connections.Load() != 1 {
					t.Fatal("unnecessary redial")
				}
			})
		}
	}
}

func TestResponsesInterruptedRoutingSnapshotOnlyCarriesConnectionIDs(t *testing.T) {
	history := []byte(`{
		"model":"m","input":[{"role":"user","content":"hidden"}],"instructions":"hidden","tools":[{"name":"hidden"}],
		"client_metadata":{"x-codex-window-id":"w","x-codex-parent-thread-id":"parent","other":"hidden"},
		"prompt_cache_key":"11111111-1111-4111-b111-111111111111"
	}`)
	parent := &interruptedResponse{routing: interruptedRoutingSnapshot(history)}
	if bytes.Contains(parent.routing, []byte("hidden")) || !gjson.GetBytes(parent.routing, "prompt_cache_key").Exists() {
		t.Fatal("wrong snapshot")
	}
	clear(history)
	out, _, failure := parent.normalize([]byte(`{"type":"response.create","model":"m","input":[],"previous_response_id":"p","client_metadata":{"window_id":"changed"},"prompt_cache_key":"22222222-2222-4222-b222-222222222222"}`), true)
	if failure != nil || gjson.GetBytes(out, "prompt_cache_key").Str != "22222222-2222-4222-b222-222222222222" ||
		gjson.GetBytes(out, "client_metadata.x-codex-window-id").Exists() || gjson.GetBytes(out, "client_metadata.x-codex-parent-thread-id").Str != "parent" {
		t.Fatal("lost explicit routing, or held request buffer")
	}
	if s := interruptedRoutingSnapshot([]byte(`{"client_metadata":{"window_id":"` + strings.Repeat("x", 8192) + `"}}`)); len(s) != 0 {
		t.Fatal("oversized routing fields retained")
	}
	if s := interruptedRoutingSnapshot([]byte(`{"prompt_cache_key":"opaque-non-uuid","client_metadata":{"other":"secret"}}`)); len(s) != 0 {
		t.Fatal("unrecognized routing field persisted")
	}
}
