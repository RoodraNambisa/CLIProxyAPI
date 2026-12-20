package responses

import (
	"testing"

	"github.com/tidwall/gjson"
)

func TestEchoResponseRequestOnBothTransports(t *testing.T) {
	req := []byte(`{"instructions":"one","max_output_tokens":23,"max_tool_calls":4,"model":"m","parallel_tool_calls":true,"previous_response_id":"resp_a","prompt_cache_key":"a","reasoning":{"effort":"low"},"safety_identifier":"x","service_tier":"default","store":false,"temperature":0.5,"text":{},"tool_choice":"auto","tools":[],"top_logprobs":3,"top_p":0.9,"truncation":"auto","user":"a","metadata":{"m":"x"},"input":"private"}`)
	for _, streaming := range []bool{false, true} {
		out := echoResponseRequest([]byte(`{}`), req, streaming)
		body := gjson.ParseBytes(out)
		if streaming {
			body = body.Get("response")
		}
		gjson.ParseBytes(req).ForEach(func(k, v gjson.Result) bool {
			if k.Str == "input" {
				if body.Get(k.Str).Exists() {
					t.Error("input must not be echoed")
				}
			} else if got := body.Get(k.Str); got.Raw != v.Raw {
				t.Errorf("streaming=%v key=%s got %s want %s", streaming, k.Str, got.Raw, v.Raw)
			}
			return true
		})
	}
}
