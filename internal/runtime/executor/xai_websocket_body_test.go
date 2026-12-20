package executor

import (
	"fmt"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/tidwall/gjson"
)

func BenchmarkXAIWebsocketRequestBody(b *testing.B) {
	for _, size := range []int{4096, 1 << 20, 10 << 20} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			body := []byte(`{"input":[{"role":"user","content":"` + strings.Repeat("x", size) + `"}],"stream":true,"stream_options":{},"store":false,"instructions":"prior","previous_response_id":"id","background":false}`)
			b.ReportAllocs()
			b.SetBytes(int64(len(body)))
			for b.Loop() {
				if got, err := helps.XAIWebsocketBody(body); err != nil || len(got) < size {
					b.Fatal("lost input")
				}
			}
		})
	}
}

func TestXAIWebsocketRequestBodyKeepsNestedAndLargeNumbers(t *testing.T) {
	for _, prev := range []string{"", "resp"} {
		original := `{"input":[{"text":"literal stream","id":9007199254740993,"store":false}],"type":"response.append","instructions":"policy","stream":true,"stream_options":{"a":1},"background":true,"store":false,"previous_response_id":"` + prev + `"}`
		b := []byte(original)
		out, err := helps.XAIWebsocketBody(b)
		if err != nil {
			t.Fatal(err)
		}
		root := gjson.ParseBytes(out)
		if !gjson.ValidBytes(out) || root.Get("type").Str != "response.create" || !root.Get("store").Bool() || root.Get("input.0.id").Raw != "9007199254740993" || root.Get("input.0.store").Raw != "false" {
			t.Fatal("changed input or websocket control fields")
		}
		if root.Get("instructions").Exists() != (prev == "") || root.Get("previous_response_id").Str != prev || root.Get("stream").Exists() || root.Get("stream_options").Exists() || root.Get("background").Exists() {
			t.Fatal("invalid incremental envelope")
		}
		clear(out)
		if original != string(b) {
			t.Fatal("wire buffer aliases source")
		}
	}
}

func TestXAIWebsocketEscapedKeysAndInvalidInput(t *testing.T) {
	out, err := helps.XAIWebsocketBody([]byte(`{"\u0073tream":true,"\u0073tore":false,"input":{"stream":true},"instructions":"kept","previous_response_id":null}`))
	if err != nil || !gjson.ValidBytes(out) || gjson.GetBytes(out, "stream").Exists() || !gjson.GetBytes(out, "store").Bool() || !gjson.GetBytes(out, "input.stream").Bool() || gjson.GetBytes(out, "instructions").Str != "kept" {
		t.Fatalf("wrong fields: %s (%v)", out, err)
	}
	for _, bad := range []string{"", "[]", `{"input":[}`} {
		if _, err := helps.XAIWebsocketBody([]byte(bad)); err == nil {
			t.Fatalf("accepted %q", bad)
		}
	}
}
