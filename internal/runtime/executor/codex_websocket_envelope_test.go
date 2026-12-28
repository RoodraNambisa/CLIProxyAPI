package executor

import (
	"bytes"
	"testing"

	"github.com/tidwall/gjson"
)

func TestCodexWebsocketEnvelopeBorrowAndNormalize(t *testing.T) {
	for _, tc := range []struct {
		body   string
		borrow bool
	}{
		{`{"type":"response.create","previous_response_id":"p","input":[]}`, true},
		{` {"input":[],"type":"response.create"} `, true},
		{`{"type":"response.append","input":[]}`, false},
		{`{"input":[{"type":"response.create"}]}`, false},
		{`{"type":null,"input":[]}`, false},
		{`{ }`, false},
		{`{"input":["\"type\":\"ignored\""],"typ\u0065":"response.append"}`, false},
		{`{"type":{"other":true},"input":[{"type":"response.append"}]}`, false},
	} {
		src := append(make([]byte, 0, len(tc.body)+128), tc.body...)
		wire := buildCodexWebsocketRequestBody(src)
		if string(src) != tc.body || !gjson.ValidBytes(wire) || gjson.GetBytes(wire, "type").Str != "response.create" || gjson.GetBytes(wire, "input").Raw != gjson.GetBytes(src, "input").Raw {
			t.Fatalf("invalid wire envelope %s", wire)
		}
		if (&src[0] == &wire[0]) != tc.borrow {
			t.Errorf("unexpected ownership for %s", tc.body)
		}
	}
}

func BenchmarkCodexWebsocketEnvelope(b *testing.B) {
	for _, tc := range []struct{ name, prefix string }{
		{"canonical", `{"type":"response.create",`},
		{"missing", `{`},
		{"replace", `{"type":"response.append",`},
	} {
		b.Run(tc.name, func(b *testing.B) {
			buf := []byte(tc.prefix + `"input":"`)
			buf = append(buf, bytes.Repeat([]byte{'x'}, 10<<20)...)
			buf = append(buf, `"}`...)
			b.ReportAllocs()
			for b.Loop() {
				wire := buildCodexWebsocketRequestBody(buf)
				if len(wire) < 10<<20 {
					b.Fatal("short frame")
				}
			}
		})
	}
}
