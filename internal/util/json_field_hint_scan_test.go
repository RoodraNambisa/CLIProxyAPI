package util

import (
	"bytes"
	"strings"
	"testing"
)

// scalarJSONFieldHint checks every colon independently. Keep the permissive
// behavior for malformed input as well as the fallback for escaped keys.
func scalarJSONFieldHint(body []byte, fields ...string) bool {
	tail := bytes.TrimSpace(body)
	if len(tail) != 0 && tail[len(tail)-1] != ']' && tail[len(tail)-1] != '}' {
		return true
	}
	for i, b := range body {
		if b != ':' {
			continue
		}
		prefix := bytes.TrimRight(body[:i], " \t\r\n")
		if len(prefix) == 0 || prefix[len(prefix)-1] != '"' {
			continue
		}
		prefix = prefix[:len(prefix)-1]
		if (len(prefix)-len(bytes.TrimRight(prefix, `\`)))%2 != 0 {
			continue
		}
		start := bytes.LastIndexByte(prefix, '"')
		if start < 0 || (start > 0 && prefix[start-1] == '\\') {
			return true
		}
		key := prefix[start+1:]
		if bytes.IndexByte(key, '\\') >= 0 {
			return true
		}
		for _, field := range fields {
			if string(key) == field {
				return true
			}
		}
	}
	return false
}

func checkJSONFieldHint(t *testing.T, body []byte, fields ...string) {
	t.Helper()
	want := scalarJSONFieldHint(body, fields...)
	if got := JSONMayContainAnyField(body, fields...); got != want {
		t.Fatalf("fields %q, got %v, want %v for %q", fields, got, want, body[:min(len(body), 160)])
	}
}

func TestJSONFieldHintMessagePairs(t *testing.T) {
	const messages = `{"role":"user","content":"\"id\":false https://example.invalid:443"},{"role":"assistant","content":"ok"}`
	for _, suffix := range []string{
		`{"role":"user","content":{"id":7}}`,
		`{"role":"assistant","content":[{"nested":{"tools":[]}}]}`,
		`{"role":"user","content":null,"content":{"tools":1}}`,
		`{"role":"user","contentX":null}`,
		`{"role":"assistant","content":0,"to\u006fls":null}`,
		`{"role":"user","cont\u0065nt":false}`,
		`{"role" : "user", "content" : {"tools":0}}`,
		`{"role":"user","content":"x","role":"assistant","content":{}}`,
		`{"role":"user","content":`,
	} {
		body := []byte("[" + messages + "," + suffix + "]")
		for _, fields := range [][]string{nil, {"role"}, {"content"}, {"tools"}, {"id"}, {"user", "assistant"}, {"contentX", "id"}} {
			checkJSONFieldHint(t, body, fields...)
		}
	}
	for _, raw := range []string{`{"role":"user","content":0}`, `{"role":"assistant","content":0}`} {
		body := []byte(raw)
		if !JSONMayContainAnyField(body, "role") || !JSONMayContainAnyField(body, "content") || JSONMayContainAnyField(body, "id") {
			t.Fatalf("incorrect key selection in %s", body)
		}
	}
}

func TestJSONFieldHintScanBoundaries(t *testing.T) {
	// The bytes ';', '#' and ']' differ from ':', '"' and '\' by one bit.
	// Check adjacent matches and borrows at every alignment, including
	// short tails and the transition to the long-text scan.
	for n := 0; n < 48; n++ {
		pad := strings.Repeat(";", n)
		key := strings.Repeat("#", n) + "tool"
		for _, raw := range []string{
			`{"` + key + `":;0}`,
			`{"text":"url:` + pad + `:443","tools"` + " \t\r\n" + `:0}`,
			`{"text":"url:` + pad + `:443","tool":false}`,
			`{"text":"url:` + pad + `:443","tool\u0073":0}`,
			`{"text":"url:` + pad + `:443","a` + strings.Repeat("]", n) + `\\suffix":null}`,
			pad + `https://example.invalid:443/no-quote]`,
			pad + `":0]`,
			pad + `\"tools":0]`,
			pad + `"tools"` + "\v:0]",
			pad + `"tool` + strings.Repeat(`\`, n) + `":null]`,
			pad + `"x":"unterminated`,
		} {
			body := []byte(raw)
			checkJSONFieldHint(t, body)
			checkJSONFieldHint(t, body, key, "tools")
			checkJSONFieldHint(t, body, "missing")
		}
	}
}

func TestJSONFieldHintScanNoAllocations(t *testing.T) {
	for _, fragment := range []string{
		`{"role":"user","content":"ok"},{"role":"assistant","content":"https://example.invalid:443"}`,
		`{"type":"message","content":[{"type":"input_text","text":"{\"id\":1}"}]}`,
		`{"a_longer_unrelated_key":"text:more:items"}`,
	} {
		body := []byte("[" + strings.Repeat(fragment+",", 1024) + fragment + "]")
		before := bytes.Clone(body)
		var found bool
		allocs := testing.AllocsPerRun(10, func() {
			found = JSONMayContainAnyField(body, "tools", "id", "summary", "generate_summary", "reasoning_effort")
		})
		if allocs != 0 || found || !bytes.Equal(before, body) {
			t.Fatalf("unexpected match=%t, allocations=%g, mutated=%t", found, allocs, !bytes.Equal(before, body))
		}
	}
}

func FuzzJSONFieldHintMatchesScalar(f *testing.F) {
	for _, seed := range []string{
		`{"role":"user","content":"https://example.invalid:443/","tools":[] }`,
		`{"role":"assistant","content":{"\u0069d":true}}`,
		`{"value":"\\\"id\\\":1","key\\":null}`,
		`{":":12,"##":;,"contents":`,
		`"\\"`, "", " \u00a0", ":::\"s\" \t:\xff]",
	} {
		f.Add([]byte(seed), "id")
	}
	f.Fuzz(func(t *testing.T, body []byte, key string) {
		if len(body) > 64<<10 || len(key) > 1024 {
			return
		}
		checkJSONFieldHint(t, body, key, "tools", "summary")
		// Also exercise the scanner when mutations truncate the container.
		closed := append(bytes.Clone(body), '}')
		checkJSONFieldHint(t, closed)
		checkJSONFieldHint(t, closed, key, "role")
		checkJSONFieldHint(t, closed, "content", "id")
	})
}

func BenchmarkJSONFieldHintLookup(b *testing.B) {
	const size = 1 << 20
	bench := func(b *testing.B, body []byte) {
		if JSONMayContainAnyField(body, "tools", "summary", "generate_summary") {
			b.Fatal("fixture should miss all requested keys")
		}
		b.ReportAllocs()
		b.SetBytes(int64(len(body)))
		for b.Loop() {
			JSONMayContainAnyField(body, "tools", "summary", "generate_summary")
		}
	}
	for _, tc := range []struct {
		name, text string
		size       int
	}{
		{"small", "a", 128},
		{"plain64KiB", "x", 64 << 10},
		{"plain1MiB", "x", size},
		{"plain16MiB", "x", 16 * size},
		{"urls", "https://example.invalid:443/a?q=1 ", size},
		{"code", `const row = { name: \"sample\", ok: true, num: 1 };\n`, size},
		{"quoted_json", `{\"id\":1,\"tools\":[],\"text\":\"hello\"}\n`, size},
	} {
		b.Run(tc.name, func(b *testing.B) {
			text := strings.Repeat(tc.text, tc.size/len(tc.text))
			bench(b, []byte(`{"input":[{"role":"user","content":"`+text+`"}],"stream":true}`))
		})
	}
	for _, tc := range []struct{ name, item string }{
		{"short", `{"role":"user","content":"OK"}`},
		{"english", `{"role":"user","content":"A short message."},{"role":"assistant","content":"Another response."}`},
		{"chinese", `{"role":"user","content":"请阅读以下文字，说明原因。"},{"role":"assistant","content":"以下是详细说明。"}`},
		{"structured", `{"type":"message","role":"user","content":[{"type":"input_text","text":"hello"}]}`},
		{"spaced", `{"role": "user", "content": "Hello again"}`},
		{"code_history", `{"role":"assistant","content":"{\"key\":1} https://example.invalid:443/"}`},
	} {
		b.Run(tc.name, func(b *testing.B) {
			history := strings.Repeat(tc.item+",", size/(len(tc.item)+1))
			bench(b, []byte(`{"input":[`+strings.TrimSuffix(history, ",")+`],"stream":true}`))
		})
	}
}

func TestContainsRequestTokenBoundaries(t *testing.T) {
	for _, token := range []string{"", "_", `\u`, `\u00`, `"additional_tools"`, "abc_", "_abc", "x_xy_", "prompt_cache_key", "client_metadata", "test\x00piece"} {
		for _, size := range []int{1, 16383, 16384, 16385, 32768} {
			for _, count := range []int{0, 1, 127, 128, 129, 257} {
				prefix := strings.Repeat("p_", count) + strings.Repeat("x", size)
				for _, suffix := range []string{"", token, token[:len(token)/2], "_x" + token + "more"} {
					input := []byte(prefix + suffix)
					if ContainsRequestToken(input, token) != bytes.Contains(input, []byte(token)) {
						t.Fatalf("literal %q size %d count %d", token, size, count)
					}
				}
			}
		}
	}
}

func FuzzContainsRequestToken(f *testing.F) {
	f.Add([]byte(`{"prompt_cache_key":"x_"}`), "prompt_cache_key")
	f.Add([]byte("abc___"), "___")
	f.Add([]byte{0, '_', 0}, "_\x00")
	f.Fuzz(func(t *testing.T, src []byte, token string) {
		if len(src) > 64<<10 || len(token) > 1024 {
			return
		}
		padded := append(make([]byte, 16<<10), src...)
		if ContainsRequestToken(padded, token) != bytes.Contains(padded, []byte(token)) {
			t.Fatal("literal mismatch")
		}
	})
}

func BenchmarkRequestTokenSearch(b *testing.B) {
	for _, tc := range []struct{ name, text string }{
		{"longText", strings.Repeat("User request. ", 75000)},
		{"history", strings.Repeat(`{"role":"user","content":[{"type":"input_text","text":"`+strings.Repeat("history ", 24)+`"}]},`, 4200)},
		{"escaped", strings.Repeat(`{\"example_code\":\"file_name\"}`, 32000)},
	} {
		body := []byte(`{"input":[` + tc.text + `{}]}`)
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(body)))
			for b.Loop() {
				if ContainsRequestToken(body, `"cpa_session_instructions"`) {
					b.Fatal("unexpected match")
				}
			}
		})
	}
}
