package responses

import (
	"bytes"
	"strings"
	"testing"

	"github.com/tidwall/gjson"
)

func TestCodexResponsesInputItemRewriteHints(t *testing.T) {
	for _, padding := range []string{"", strings.Repeat("x", 4096)} {
		prefix := `{"id":"` + padding + `",`
		for _, tc := range []struct{ input, want string }{
			{`"role":"system"`, `"role":"developer"`},
			{`"r\u006fle":"sy\u0073tem","role":"user"`, `"role":"developer","role":"developer"`},
			{`"type":"function_call","arguments":"  "`, `"type":"function_call","arguments":"{}"`},
			{`"type":"functi\u006fn_call","arg\u0075ments":"\t"`, `"type":"functi\u006fn_call","arguments":"{}"`},
			{`"content":[{"text":"x","prompt_cache_breakpoint":true}]`, `"content":[{"text":"x"}]`},
			{`"role":"user", "role":"system"`, `"role":"user", "role":"system"`},
			{`"type":"message", "type":"function_call","arguments":""`, `"type":"message", "type":"function_call","arguments":""`},
		} {
			raw := `[` + prefix + tc.input + `}]`
			out := ConvertOpenAIResponsesRequestToCodex("fixture", []byte(`{"input":`+raw+`}`), false)
			want := `[` + prefix + tc.want + `}]`
			if got := gjson.GetBytes(out, "input").Raw; got != want {
				t.Errorf("padding=%d, %s: got %q, want %q", len(padding), tc.input, strings.TrimPrefix(got, "["+prefix), tc.want+"}]")
			}
		}
	}
}

func TestCodexResponsesInputUnchangedBytes(t *testing.T) {
	input := `[ { "role":"user", "content":[{"type":"input_image","image_url":"data:image/png;base64,` + strings.Repeat("QUJD", 1024) + `"}] },
		{"type":"reasoning", "encrypted_content":"opaque", "signature":"example"},
		{"role":"user", "content":"\"system\" and function_call", "n":9007199254740993} ]`
	body := []byte(`{"input":` + input + `}`)
	out := ConvertOpenAIResponsesRequestToCodex("fixture", body, false)
	clear(body)
	if gjson.GetBytes(out, "input").Raw != input {
		t.Fatal("unchanged history lost original bytes or retained the input buffer")
	}
}

func TestCodexResponsesPassthroughOwnsOutput(t *testing.T) {
	for _, raw := range []string{"", `{"input":[{"role":"system"}]`, `[{"role":"user"}]`} {
		source := []byte(raw + "sentinel")
		out := ConvertOpenAIResponsesRequestToCodex("fixture", source[:len(raw)], false)
		if !bytes.Equal(out, []byte(raw)) {
			t.Fatalf("passthrough changed %q to %q", raw, out)
		}
		clear(out)
		_ = append(out, '!')
		if string(source) != raw+"sentinel" {
			t.Fatalf("passthrough reused source storage for %q", raw)
		}
	}
}

func BenchmarkCodexResponsesInputItems(b *testing.B) {
	const message = `{"role":"user","content":[{"type":"input_text","text":"hello"}]}`
	for _, tc := range []struct {
		name string
		body func() string
	}{
		{"text16MiB", func() string {
			return `{"role":"user","content":"` + strings.Repeat("x", 16<<20) + `"}`
		}},
		{"image16MiB", func() string {
			return `{"role":"user","content":[{"type":"input_image","image_url":"data:image/png;base64,` + strings.Repeat("QUJD", 4<<20) + `"}]}`
		}},
		{"history1MiB", func() string {
			return strings.TrimSuffix(strings.Repeat(message+",", (1<<20)/(len(message)+1)), ",")
		}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			body := []byte(`{"model":"fixture","input":[` + tc.body() + `]}`)
			b.ReportAllocs()
			b.SetBytes(int64(len(body)))
			b.ResetTimer()
			for range b.N {
				ConvertOpenAIResponsesRequestToCodex("fixture", body, true)
			}
		})
	}
}
