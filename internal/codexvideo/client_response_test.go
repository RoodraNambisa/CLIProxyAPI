package codexvideo

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

func clientFunction(name, id, args string) string {
	return `{"type":"function_call","id":"fc_` + id + `","call_id":"call_` + id + `","name":` + clientText(name) + `,"arguments":` + clientText(args) + `,"status":"completed"}`
}

func TestClientRestoreRoundTrip(t *testing.T) {
	for _, choice := range []string{`"auto"`, `{"type":"function","name":"video_read"}`, `{"type":"video_read"}`, `{"type":"allowed_tools","mode":"auto","tools":[{"type":"function","name":"video_read"},{"type":"video_read"}]}`} {
		t.Run(choice, func(t *testing.T) {
			src, err := sjson.SetRaw(clientFixture(clientFixtureRef), "tool_choice", choice)
			if err != nil {
				t.Fatal(err)
			}
			root, b := prepareClientFixture(t, src)
			if strings.Contains(root.Get("tool_choice").Raw, `"type":"video_read"`) {
				t.Fatal("native choice sent upstream")
			}
			normal := clientFunction("video_read", "ordinary", `{"n":1}`)
			meta := clientFunction(b.metadata, "meta", `{"video_id":"checkout"}`)
			read := clientFunction(b.read, "123", clientFixtureArgs)
			body := `{"id":"resp_123","tools":` + root.Get("tools").Raw + `,"tool_choice":` + root.Get("tool_choice").Raw + `,"usage":{"total_tokens":42},"output":[` + normal + `,` + meta + `,` + read + `,{"type":"message","content":[]}]}`
			raw := []byte(body)
			out, err := b.Restore(raw)
			if err != nil || !json.Valid(out) || string(raw) != body {
				t.Fatalf("restore failed: %v", err)
			}
			response := gjson.ParseBytes(out)
			if response.Get("output.0").Raw != normal || response.Get("output.1.type").Str != "video_metadata_call" || response.Get("output.1.video_id").Str != "checkout" || response.Get("output.1.id").Str != "vmc_call_meta" ||
				response.Get("output.2.type").Str != "video_read_call" || response.Get("output.2.id").Str != "vrc_call_123" || response.Get("output.2.execution").Str != "client" || response.Get("output.2.status").Str != "completed" ||
				response.Get("output.2.compression").Num != 0.05 || response.Get("output.2.frames.size.width").Int() != 768 || response.Get("output.2.modalities.1").Str != "audio" ||
				response.Get("tools").Raw != gjson.Get(src, "tools").Raw || response.Get("tool_choice").Raw != choice || response.Get("usage.total_tokens").Int() != 42 || response.Get("output.3.type").Str != "message" ||
				strings.Contains(response.Raw, b.read) || strings.Contains(response.Raw, b.metadata) {
				t.Error("public response changed unrelated fields or leaked internal fields")
			}
			round, _ := prepareClientFixture(t, clientFixture(clientFixtureRef, response.Get("output.1").Raw, response.Get("output.2").Raw, clientFixtureMetaResult, clientFixtureResult))
			if round.Get("input.2.arguments").Str != clientFixtureArgs {
				t.Fatal("lossy replay")
			}
		})
	}
}

func TestClientRestoreEffectiveToolChoice(t *testing.T) {
	const video = `{"type":"video_read","execution":"client"}`
	const allowed = `{"type":"allowed_tools","mode":"auto","tools":[{"type":"image_generation"},` + video + `]}`
	for _, original := range []string{allowed, video} {
		src, err := sjson.SetRaw(clientFixture(clientFixtureRef), "tool_choice", original)
		if err != nil {
			t.Fatal(err)
		}
		_, b := prepareClientFixture(t, src)
		// The effective policy removed image generation and added another tool.
		const extra = `{"type":"function","name":"lookup"}`
		choice := `{"type":"allowed_tools","mode":"required","tools":[{"type":"function","name":"` + b.metadata + `"},` + extra + `,{"type":"function","name":"` + b.read + `"}],"tag":42}`
		want := `{"type":"allowed_tools","mode":"required","tools":[` + video + `,` + extra + `],"tag":42}`
		raw := `{"tool_choice":` + choice + `}`
		out, err := b.Restore([]byte(raw))
		if err != nil || gjson.GetBytes(out, "tool_choice").Raw != want {
			t.Fatalf("changed effective tool choice: %s (%v)", out, err)
		}
		event, err := b.RestoreEvent([]byte(`{"type":"response.completed","response":` + raw + `}`))
		if err != nil || gjson.GetBytes(event, "response.tool_choice").Raw != want {
			t.Fatalf("changed effective event choice: %s (%v)", event, err)
		}
	}
	src, err := sjson.SetRaw(clientFixture(clientFixtureRef), "tool_choice", video)
	if err != nil {
		t.Fatal(err)
	}
	root, b := prepareClientFixture(t, src)
	for _, edit := range []struct{ path, value string }{{"mode", `"auto"`}, {"tag", "42"}} {
		choice, err := sjson.SetRaw(root.Get("tool_choice").Raw, edit.path, edit.value)
		if err != nil {
			t.Fatal(err)
		}
		out, err := b.Restore([]byte(`{"tool_choice":` + choice + `}`))
		got := gjson.GetBytes(out, "tool_choice")
		if err != nil || got.Get(edit.path).Raw != edit.value || got.Get("tools").Raw != "["+video+"]" {
			t.Errorf("lost effective %s: %s (%v)", edit.path, out, err)
		}
	}
}

func TestClientFunctionCollision(t *testing.T) {
	src := strings.Replace(clientFixture(clientFixtureRef, clientFunction("cpa_video_metadata", "legacy", "{}")), `"tools":[`, `"tools":[{"type":"function","name":"cpa_video_read"},`, 1)
	_, b := prepareClientFixture(t, src)
	if b.metadata == "cpa_video_metadata" || b.read == "cpa_video_read" {
		t.Fatal("name collision")
	}
	namespaced, _ := sjson.Set(clientFunction(b.read, "namespaced", "{}"), "namespace", "local")
	raw := []byte(`{"output":[` + clientFunction("cpa_video_read", "ordinary", "{}") + `,` + clientFunction("cpa_video_metadata", "other", "{}") + `,` + namespaced + `]}`)
	out, err := b.Restore(raw)
	if err != nil || !bytes.Equal(raw, out) {
		t.Fatal("ordinary functions rewritten")
	}
}

func TestClientRestoreEvents(t *testing.T) {
	root, b := prepareClientFixture(t, clientFixture(clientFixtureRef))
	event := func(in string) gjson.Result {
		t.Helper()
		body := []byte(in)
		out, err := b.RestoreEvent(body)
		if err != nil || !json.Valid(out) || string(body) != in || bytes.ContainsAny(out, "\r\n") || strings.Contains(string(out), b.read) || strings.Contains(string(out), b.metadata) {
			t.Fatalf("invalid event: %v", err)
		}
		return gjson.ParseBytes(out)
	}
	created := event(`{"type":"response.created","response":{"id":"resp","tools":` + root.Get("tools").Raw + `,"output":[]}}`)
	if created.Get("response.tools.1.type").Str != "video_read" {
		t.Fatal("created leaked tools")
	}
	added := event(`{"type":"response.output_item.added","output_index":0,"item":{"type":"function_call","id":"fc_123","name":` + clientText(b.read) + `,"call_id":"call_123","status":"in_progress","arguments":""}}`)
	if added.Get("item.type").Str != "video_read_call" || added.Get("item.status").Str != "in_progress" || added.Get("item.arguments").Exists() {
		t.Fatal("invalid added")
	}
	for _, normal := range []string{
		`{"type":"response.output_item.added","output_index":1,"item":{"type":"function_call","id":"fc_a","name":"video_read","call_id":"a","arguments":""}}`,
		`{"type":"response.function_call_arguments.delta","output_index":1,"item_id":"fc_a","delta":"hello"}`,
		`{"type":"response.function_call_arguments.delta","item_id":"call_123","delta":"another item"}`,
		`{"type":"response.function_call_arguments.done","item_id":"fc_a","name":"video_read","arguments":"{}"}`,
		`{"type":"response.output_text.delta","output_index":2,"delta":"hello"}`,
	} {
		if event(normal).Raw != normal {
			t.Error("ordinary stream changed")
		}
	}
	for _, suppressed := range []string{
		`{"type":"response.function_call_arguments.delta","output_index":0,"delta":"{"}`,
		`{"type":"response.function_call_arguments.delta","item_id":"fc_123","delta":"private"}`,
		`{"type":"response.function_call_arguments.done","call_id":"call_123","arguments":"{}"}`,
		`{"type":"response.function_call_arguments.done","name":` + clientText(b.metadata) + `,"arguments":"{}"}`,
	} {
		if out, err := b.RestoreEvent([]byte(suppressed)); err != nil || out != nil {
			t.Errorf("unexpected arguments: %v", err)
		}
	}
	call := clientFunction(b.read, "123", clientFixtureArgs)
	done := event(`{"type":"response.output_item.done","output_index":0,"sequence_number":34,"item":` + call + `}`)
	if done.Get("sequence_number").Int() != 34 || done.Get("item.id").Str != added.Get("item.id").Str || done.Get("item.status").Str != "completed" || done.Get("item.end_seconds").Num != 3 {
		t.Fatal("invalid done")
	}
	meta := clientFunction(b.metadata, "meta", `{"video_id":"checkout"}`)
	metaDone := event(`{"type":"response.output_item.done","item":` + meta + `}`)
	if metaDone.Get("item.type").Str != "video_metadata_call" {
		t.Fatal("standalone done failed")
	}
	for _, kind := range []string{"response.completed", "response.incomplete", "response.done"} {
		completed := event(`{"type":"` + kind + `","response":{"tools":` + root.Get("tools").Raw + `,"output":[` + call + `,` + meta + `]}}`)
		if completed.Get("response.output.0").Raw != done.Get("item").Raw || completed.Get("response.output.1").Raw != metaDone.Get("item").Raw {
			t.Fatal("terminal event and item differ")
		}
	}
}

func TestClientInvalidResponse(t *testing.T) {
	_, b := prepareClientFixture(t, clientFixture(clientFixtureRef))
	for _, args := range []string{"{", `{"video_id":"private"}`, strings.Replace(clientFixtureArgs, "checkout", "private", 1), strings.Replace(clientFixtureArgs, "0.05", "1e999", 1),
		strings.Replace(clientFixtureArgs, "0.05", "-1", 1), strings.Replace(clientFixtureArgs, `"fps":2`, `"fps":9000`, 1), strings.Replace(clientFixtureArgs, `"audio"`, `"private"`, 1),
		strings.Replace(clientFixtureArgs, `"fps":2`, `"fps":2,"path":"private"`, 1), strings.Repeat("x", clientArgsLimit+1)} {
		call := clientFunction(b.read, "123", args)
		if out, err := b.Restore([]byte(`{"output":[` + call + `]}`)); out != nil {
			t.Fatal("partial response")
		} else {
			checkClientError(t, err)
		}
		_, err := b.RestoreEvent([]byte(`{"type":"response.output_item.done","item":` + call + `}`))
		checkClientError(t, err)
	}
}

func TestClientRestoreErrorDiagnostics(t *testing.T) {
	_, b := prepareClientFixture(t, clientFixture(clientFixtureRef))
	const failure = `{"type":"invalid_request_error","code":"invalid_tool","message":"cpa_video_read /private/clip.mp4","param":"input[2]"}`
	const resp = `{"id":"resp_1","status":"failed","error":` + failure + `,"output":[{"type":"message","content":[{"type":"output_text","text":"/keep/ordinary.txt"}]}]}`
	for _, tc := range []struct {
		src, path string
		event     bool
	}{
		{resp, "error.message", false},
		{`{"type":"response.failed","sequence_number":9,"response":` + resp + `}`, "response.error.message", true},
		{`{"type":"error","sequence_number":9,"error":` + failure + `}`, "error.message", true},
		{`{"type":"error","sequence_number":9,"code":"invalid_tool","message":"cpa_video_read /private/clip.mp4","param":"input[2]"}`, "message", true},
		{`{"type":"error","sequence_number":9,"code":"invalid_tool","error":"cpa_video_read /private/clip.mp4","param":"input[2]"}`, "error", true},
	} {
		restore := b.Restore
		if tc.event {
			restore = b.RestoreEvent
		}
		for _, safe := range []bool{true, false} {
			src := tc.src
			if safe {
				src = strings.Replace(src, "cpa_video_read /private/clip.mp4", "Video not available.", 1)
			}
			out, err := restore([]byte(src))
			if err != nil || !json.Valid(out) {
				t.Fatalf("restore error: %v", err)
			}
			want := src
			if !safe {
				want = strings.Replace(src, "cpa_video_read /private/clip.mp4", "Video request failed.", 1)
			}
			if string(out) != want || gjson.GetBytes(out, tc.path).Str == "" {
				t.Fatalf("unexpected diagnostic or envelope change at %s", tc.path)
			}
		}
	}
}

func TestClientSanitizeErrorFields(t *testing.T) {
	_, b := prepareClientFixture(t, clientFixture(clientFixtureRef, clientFunction("cpa_video_read", "prior", "{}")))
	const masked = "Video request failed."
	const prefix = "  data:   "
	const suffix = "\r\n"
	for _, value := range []string{b.read, b.metadata, "/Users/example/movie.mp4", `C:\clips\one.mp4`, "https://example.invalid/video?sig=test", "data:audio/wav;base64,YQ==", "Authorization: Bearer fixture"} {
		raw := prefix + `{"type":"error","error":{"message":"ordinary","details":` + clientText(value) + `,"param":"input[2]"},"body":{"error":{"detail":` + clientText(value) + `}},"response":{"output":[{"text":"/keep/file.mp4"}]},"sequence_number":9007199254740993}` + suffix
		want := strings.ReplaceAll(raw, clientText(value), clientText(masked))
		got := b.SanitizeError([]byte(raw))
		if string(got) != want {
			t.Errorf("error envelope or field mismatch: %q", got)
		}
	}
	for _, value := range []string{
		"Authorization required for private models", "Invalid api_key", "Bad base64 data",
		"Use /v1/responses or see https://docs.example.invalid/video", "Bearer token is required",
		"Function cpa_video_read failed", "Expected a data:image/png URL", "First line\nSecond line",
	} {
		raw := []byte(`{"error":{"message":` + clientText(value) + `}}`)
		if got := b.SanitizeError(raw); !bytes.Equal(got, raw) || &got[0] != &raw[0] {
			t.Errorf("changed safe diagnostic %q", value)
		}
	}
}
