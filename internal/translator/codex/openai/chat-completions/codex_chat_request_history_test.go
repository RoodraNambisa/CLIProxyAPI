package chat_completions

import (
	"bytes"
	"encoding/json"
	"strings"
	"sync"
	"testing"

	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// Compare with the string encoder used by the original per-field edits.
// In particular, plain ASCII HTML and HTML next to escaped text differ.
func FuzzCodexChatHistoryString(f *testing.F) {
	for _, value := range []string{
		"", "plain <&> /", "<&> \"\\\n\t\r\b\f", "\x00\x1f\x7f", "\u2028\u2029",
		"☀<&>", "\xff<", strings.Repeat("x", 4096) + "\n", `{"id":9007199254740993}`,
	} {
		f.Add(value)
	}
	f.Fuzz(func(t *testing.T, value string) {
		want, err := sjson.SetBytes([]byte(`{"text":null}`), "text", value)
		if err != nil {
			t.Fatal(err)
		}
		var dst chatInputWriter
		dst.WriteString(`{"text":`)
		dst.quoted(value)
		dst.WriteByte('}')
		if !bytes.Equal(dst.Bytes(), want) {
			t.Fatalf("string encoding changed: got %.100q, want %.100q", dst.Bytes(), want)
		}
	})
}

func TestCodexChatHistoryDuplicateFieldsAndToolImages(t *testing.T) {
	const parts = `[{"type":"image_url","image_url":null,"image_url":{"url":"data:fixture"},"image_url":{"detail":"high"}},{"type":"text","text":null}]`
	encoded, err := json.Marshal(parts)
	if err != nil {
		t.Fatal(err)
	}
	for _, output := range []string{parts, string(encoded)} {
		request := `{"messag\u0065s":[
			{"role":"system","content":""},
			{"role":"assistant","content":[{"type":"image_url"}]},
			{"role":"user","role":"assistant","content":[
				{"type":"text","text":"\u003c\u0026","text":"later"},
				{"type":"text"},{"type":"image_url","image_url":{"url":null,"detail":9007199254740993}},
				{"type":"file","file":{"file_data":"","filename":"ignored"}}]},
			{"role":"assistant","content":[{"type":"text","text":""}],"tool_calls":[
				{"type":"function","id":"id","function":{"name":"read","arguments":"{\"n\": 9007199254740993}"}}]},
			{"role":"tool","tool_call_id":"id","content":` + output + `}
		],"messages":[]}`
		const want = `[{"type":"message","role":"developer","content":[]},` +
			`{"type":"message","role":"user","content":[{"type":"input_text","text":"<&"},{"type":"input_text","text":""},{"type":"input_image","image_url":"","detail":9007199254740993}]},` +
			`{"type":"message","role":"assistant","content":[{"type":"output_text","text":""}]},` +
			`{"type":"function_call","call_id":"id","name":"read","arguments":"{\"n\": 9007199254740993}"},` +
			`{"type":"function_call_output","call_id":"id","output":[{"type":"input_image","image_url":"data:fixture","detail":"high"},{"type":"input_text","text":""}]}]`
		got := ConvertOpenAIRequestToCodex("fixture", []byte(request), true)
		if !gjson.ValidBytes(got) || gjson.GetBytes(got, "input").Raw != want {
			t.Fatalf("unexpected history: %s", got)
		}
	}
}

func TestCodexChatConcurrentHistoryOwnership(t *testing.T) {
	const prefix = `{"max_tokens":17,"messag\u0065s":[{"role":"user","content":"`
	const suffix = `"}],"messages":[],"max_tokens":99,"text":{"verbosity":"low"},"service_tier":"priority"}`
	request := prefix + strings.Repeat("payload", 8192) + suffix
	storage := append([]byte(request), bytes.Repeat([]byte{0xa5}, 1024)...)
	before := bytes.Clone(storage)
	results := make([][]byte, 8)
	var group sync.WaitGroup
	for i := range results {
		group.Go(func() {
			results[i] = ConvertOpenAIRequestToCodex("fixture", storage[:len(request)], false)
		})
	}
	group.Wait()
	if !bytes.Equal(storage, before) {
		t.Fatal("conversion modified the caller's buffer or its spare capacity")
	}
	want := bytes.Clone(results[0])
	if gjson.GetBytes(want, "max_output_tokens").Int() != 17 || gjson.GetBytes(want, "text.verbosity").Str != "low" ||
		gjson.GetBytes(want, "service_tier").Str != "priority" || gjson.GetBytes(want, "input.0.content.0.text").Str != request[len(prefix):len(request)-len(suffix)] {
		t.Fatal("history extraction changed duplicate keys or adjacent controls")
	}
	clear(storage)
	for _, result := range results {
		if !bytes.Equal(result, want) {
			t.Fatal("output shared memory with the source or another conversion")
		}
		clear(result)
	}
}

func TestCodexChatFilteredHistoryDoesNotRetainLargeBuffer(t *testing.T) {
	request := `{"messages":[{"role":"user","content":"` + strings.Repeat("x", 2048) +
		`"},{"role":"tool","tool_call_id":"orphan","content":"` + strings.Repeat("y", 256<<10) + `"}]}`
	out := ConvertOpenAIRequestToCodex("fixture", []byte(request), false)
	if gjson.GetBytes(out, "input.#").Int() != 1 || cap(out) > 2*len(out) {
		t.Fatalf("filtered history retained unused storage: len=%d cap=%d", len(out), cap(out))
	}
}

// A number outside float64 range in a schema name makes the legacy sjson
// control edit fail. The deferred history still has to be inserted afterwards.
func TestCodexChatHistoryUnencodableControl(t *testing.T) {
	for _, tc := range []struct{ content, want string }{
		{"", `{"store":false}`},
		{"x", `{"store":false,"input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"x"}]}]}`},
	} {
		req := `{"messages":[{"role":"user","content":"` + tc.content +
			`"}],"response_format":{"type":"json_schema","json_schema":{"name":[1e999]}}}`
		if got := ConvertOpenAIRequestToCodex("fixture", []byte(req), false); string(got) != tc.want {
			t.Fatalf("got %s, want %s", got, tc.want)
		}
	}
}
