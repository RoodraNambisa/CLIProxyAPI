package openai

import (
	"bytes"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/tidwall/gjson"
)

func TestSessionInstructionsAvoidWebsocketInheritance(t *testing.T) {
	previous := []byte(`{"model":"m","input":[],"instructions":"private","client_metadata":{"cpa_session_instructions":"start"}}`)
	for _, incremental := range []bool{true, false} {
		current := []byte(`{"type":"response.create","input":[{"role":"user","content":"new"}],"previous_response_id":"r","client_metadata":{"cpa_session_instructions":"reuse"}}`)
		out, _, err := normalizeResponsesWebsocketRequestWithContext(current, previous, []byte("[]"), "r", incremental)
		if err != nil || gjson.GetBytes(out, "instructions").Exists() || gjson.GetBytes(out, "client_metadata.cpa_session_instructions").Str != "reuse" {
			t.Fatalf("%v %s", err, out)
		}
	}
}

func TestLongHistoryDefaultsMatchDirectLookup(t *testing.T) {
	const id = "df73206a-b5fa-42a7-911a-898d5f89dd0b"
	// Exercise escaped protocol keys, nested lookalikes and explicit nulls.
	variants := []string{
		``,
		`,"instructions":"keep","prompt_cache_key":"` + id + `","client_metadata":{"x-codex-window-id":"active"}`,
		`,"instru\u0063tions":"private","client_metadata":{"cpa_session_instruc\u0074ions":"start"}`,
		`,"client_metadata":{"cpa_session_instructions":false},"instructions":null`,
		`,"instructions":[{"type":"message","content":"text"}],"client_metadata":{"window_id":"left"}`,
		`,"nested":{"instructions":"ignore","client_metadata":{"cpa_session_instructions":"ignore"}}`,
		`,"instructions":null,"prompt_cache_key":null`,
		`,"instructions":"","client_metadata":{"cpa_session_instructions":null}`,
	}
	for _, text := range []string{strings.Repeat("x", 32<<10), strings.Repeat(`a:\"b\":xyz `, 4096)} {
		var bodies [][]byte
		for _, extra := range variants {
			bodies = append(bodies, []byte(`{"model":"m","input":[{"role":"user","content":"`+text+`"}]`+extra+`}`))
		}
		for i, first := range bodies {
			copyOfFirst := bytes.Clone(first)
			for j, other := range bodies {
				expected := true
				for _, k := range []string{"instructions", "prompt_cache_key", "client_metadata.cpa_session_instructions"} {
					expected = expected && gjson.GetBytes(first, k).Raw == gjson.GetBytes(other, k).Raw
				}
				if sharedBranchDefaults(first, other) != expected {
					t.Fatalf("mismatched branch %d -> %d", i, j)
				}
			}
			request := []byte(`{"type":"response.create","previous_response_id":"p","input":[]}`)
			got := helps.InheritCodexWebsocketRouting(request, first)
			want := helps.InheritCodexWebsocketRouting(request, []byte(`{"model":"m"`+variants[i]+`}`))
			if !bytes.Equal(got, want) {
				t.Fatalf("mismatched routing for %d", i)
			}
			result, history, err := normalizeResponsesWebsocketRequestWithContext(got, first, []byte("[]"), "p", true)
			if err != nil || !bytes.Equal(result, history) || !bytes.Equal(first, copyOfFirst) {
				t.Fatalf("unexpected normalization for %d: %v", i, err)
			}
			expected := gjson.GetBytes(first, "instructions").Raw
			if gjson.GetBytes(first, "client_metadata.cpa_session_instructions").Exists() {
				expected = ""
			}
			if gjson.GetBytes(result, "instructions").Raw != expected {
				t.Fatalf("lost or over-inherited instructions for %d", i)
			}
			if len(result) > 1024 || gjson.GetBytes(result, "previous_response_id").Str != "p" {
				t.Fatalf("history replayed on incremental turn %d", i)
			}
		}
	}
}

func TestWebsocketParentFieldMatchesEnvelope(t *testing.T) {
	for _, key := range []string{`"previous_response_id"`, `"previous_\u0072esponse_id"`} {
		for _, value := range []string{`null`, `false`, `""`, `"prior"`, `"prior\n\\value"`} {
			body := `"input":[{"type":"message","role":"user","content":"` + strings.Repeat(`x:\":\\\t`, 4096) + `"}]`
			field := key + " : " + value
			for _, fields := range []string{field + "," + body, body + "," + field, body + `,"nested":{` + field + "}", body} {
				payload := []byte("{" + fields + "}")
				got := websocketParentField(payload)
				direct := gjson.GetBytes(payload, "previous_response_id")
				if !gjson.ValidBytes(payload) || got.Raw != direct.Raw || got.Str != direct.Str || got.Exists() != direct.Exists() {
					t.Fatalf("parent %s %s: lookup %q, direct %q", key, value, got.Raw, direct.Raw)
				}
			}
		}
	}
}
