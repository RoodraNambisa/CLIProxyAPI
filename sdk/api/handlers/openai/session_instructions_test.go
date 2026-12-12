package openai

import (
	"testing"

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
