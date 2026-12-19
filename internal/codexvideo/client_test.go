package codexvideo

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

const (
	clientFixtureRef        = `{"role":"user","content":[{"type":"input_video_reference","execution":"client","video_id":"checkout"},{"type":"input_text","text":"When?"}]}`
	clientFixtureMeta       = `{"type":"video_metadata_call","id":"vmc_1","status":"completed","execution":"client","call_id":"call_meta","video_id":"checkout"}`
	clientFixtureMetaResult = `{"type":"video_metadata_call_output","execution":"client","call_id":"call_meta","output":{"duration_seconds":12,"width":1920,"height":1080,"source_fps":30,"has_audio":true}}`
	clientFixtureArgs       = `{"video_id":"checkout","start_seconds":1,"end_seconds":3,"modalities":["frames","audio"],"frames":{"fps":2,"size":{"width":768,"height":432},"crop":{"x":0,"y":8,"width":960,"height":540}},"compression":0.05}`
	clientFixtureRead       = `{"type":"video_read_call","id":"vrc_123","call_id":"call_123","status":"completed","execution":"client",`
	clientFixtureResult     = `{"type":"video_read_call_output","call_id":"call_123","execution":"client","status":"completed","output":{"frames":[{"timestamp_seconds":1,"image_url":"data:image/jpeg;base64,YQ=="},{"timestamp_seconds":1.5,"image_url":"data:image/png;base64,Yg=="},{"timestamp_seconds":2,"image_url":"data:image/jpeg;base64,Yw=="},{"timestamp_seconds":2.5,"image_url":"data:image/jpeg;base64,ZA=="}],"audio":{"start_seconds":1,"audio_url":"data:audio/wav;base64,YQ=="}}}`
)

func clientFixture(items ...string) string {
	return `  {"model":"gpt-6.3-astra","tools":[{"type":"function","name":"video_read"},{"type":"video_read","execution":"client"},{"type":"web_search"}],"input":[` + strings.Join(items, ",") + `],"stream":true,"parallel_tool_calls":true,"metadata":{"n":9007199254740993}}`
}

func clientHistory() string {
	return clientFixture(clientFixtureRef, `{"type":"reasoning","encrypted_content":"encrypted"}`, clientFixtureMeta, clientFixtureMetaResult, clientFixtureRead+clientFixtureArgs[1:], clientFixtureResult)
}

func prepareClientFixture(t *testing.T, src string) (gjson.Result, *ClientBridge) {
	t.Helper()
	body := []byte(src)
	out, b, err := PrepareClient(body)
	if err != nil || b == nil || !json.Valid(out) || string(body) != src {
		t.Fatalf("prepare: %v, valid=%t, original=%t", err, json.Valid(out), string(body) == src)
	}
	if err = b.Validate(out); err != nil {
		t.Fatal(err)
	}
	return gjson.ParseBytes(out), b
}

func checkClientError(t *testing.T, err error) {
	t.Helper()
	var te turnError
	if !errors.As(err, &te) || te.StatusCode() != 422 || !te.IsRequestScoped() || !te.IsRequestStop() || strings.Contains(err.Error(), "private") || strings.Contains(err.Error(), "base64,YQ==") {
		t.Fatalf("expected sanitized request error, got %v", err)
	}
}

func TestClientPassThrough(t *testing.T) {
	for _, src := range []string{
		`{"input":"plain"}`, requestBody,
		`{"tools":[{"type":"video_read","execution":"server"}],"input":[{"type":"video_read_call","execution":"server","video_id":"opaque"}]}`,
		`{"tools":[{"type":"function","name":"video_read"},{"type":"function","name":"cpa_video_metadata"}],"input":[{"type":"function_call","name":"video_read","arguments":"{}"}]}`,
		`{"input":[{"role":"user","content":[{"type":"input_text","text":"input_video_reference video_read"}]},{"type":"function_call_output","output":{"type":"video_read_call","execution":"client"}}]}`,
	} {
		body := []byte(src)
		got, b, err := PrepareClient(body)
		if b != nil || err != nil || &got[0] != &body[0] {
			t.Fatalf("unexpected interception: %v", err)
		}
		if err = b.Validate(body); err != nil {
			t.Fatal(err)
		}
		if got, err = b.Restore(body); err != nil || &got[0] != &body[0] {
			t.Fatal(err)
		}
		if got, err = b.RestoreEvent(body); err != nil || &got[0] != &body[0] {
			t.Fatal(err)
		}
	}
}

func TestClientPrepareAndValidate(t *testing.T) {
	src := strings.Replace(clientHistory(), `"stream":true`, `"stream":true,"store":true,"include":["output.encrypted_content"]`, 1)
	src = strings.Replace(src, `"type":"video_read"`, `"type":"video\u005fread"`, 1)
	root, b := prepareClientFixture(t, src)
	for path, want := range map[string]string{
		"tools.#": "4", "tools.0.name": "video_read", "tools.1.name": b.metadata, "tools.2.name": b.read, "tools.3.type": "web_search",
		"tools.2.parameters.properties.frames.properties.fps.type": "number", "tools.1.strict": "true",
		"stream": "true", "parallel_tool_calls": "true", "metadata.n": "9007199254740993", "store": "false", "include.0": "output.encrypted_content", "include.1": "reasoning.encrypted_content",
		"input.0.content.0.type": "input_text", "input.0.content.1.text": "When?", "input.1.encrypted_content": "encrypted",
		"input.2.type": "function_call", "input.2.name": b.metadata, "input.3.type": "function_call_output", "input.3.call_id": "call_meta",
		"input.4.name": b.read, "input.4.call_id": "call_123", "input.5.type": "function_call_output", "input.5.call_id": "call_123",
		"input.5.output.#": "10", "input.5.output.1.image_url": "data:image/jpeg;base64,YQ==", "input.5.output.3.image_url": "data:image/png;base64,Yg==",
		"input.5.output.9.type": "input_audio", "input.5.output.9.audio_url": "data:audio/wav;base64,YQ==",
	} {
		if got := root.Get(path).String(); got != want {
			t.Errorf("%s = %q, want %q", path, got, want)
		}
	}
	if !strings.Contains(root.Get("input.0.content.0.text").Str, "checkout") || root.Get("input.4.id").Exists() || strings.Contains(root.Raw, "input_video_reference") ||
		!strings.Contains(root.Get("input.5.output.2.text").Str, "1.5") || !strings.Contains(root.Get("input.5.output.8.text").Str, "start_seconds=1") {
		t.Error("reference, replay ID or timestamp mismatch")
	}
	if !gjson.Get(root.Get("input.3.output").Str, "has_audio").Bool() || gjson.Get(root.Get("input.4.arguments").Str, "compression").Num != 0.05 || gjson.Get(root.Get("input.4.arguments").Str, "frames.crop.y").Num != 8 {
		t.Error("lost metadata or read parameters")
	}
	for _, path := range []string{"include.1", "model", "store", "tools.1", "tools.2.parameters", "input.0.content.0", "input.2", "input.3.output", "input.4.arguments", "input.5.output.0", "input.5.output.3.image_url", "input.5.output.9", "input.5.call_id"} {
		t.Run(path, func(t *testing.T) {
			filtered, err := sjson.Delete(root.Raw, path)
			if err != nil {
				t.Fatal(err)
			}
			checkClientError(t, b.Validate([]byte(filtered)))
		})
	}
	changed := strings.Replace(root.Raw, "base64,YQ==", "base64,Yw==", 1)
	checkClientError(t, b.Validate([]byte(changed)))
	if err := b.Validate([]byte(strings.Replace(root.Raw, `"When?"`, `"Changed"`, 1))); err != nil {
		t.Fatal(err)
	}
}

func TestClientReplayVariants(t *testing.T) {
	read := clientFixtureRead + clientFixtureArgs[1:]
	silent := strings.Replace(clientFixtureMetaResult, `"has_audio":true`, `"has_audio":false`, 1)
	frames, _ := sjson.Delete(clientFixtureResult, "output.audio")
	audioRead := clientFixtureRead + `"video_id":"checkout","start_seconds":1,"end_seconds":3,"modalities":["audio"],"frames":null,"compression":null}`
	audio, _ := sjson.Delete(clientFixtureResult, "output.frames")
	audio = strings.Replace(audio, "audio/wav", "audio/mp4", 1)
	diagnostic, _ := sjson.Set(clientFixtureResult, "output", "Please request a shorter segment.")
	for _, src := range []string{
		clientFixture(clientFixtureRef, clientFixtureMeta, silent, read, frames),
		clientFixture(clientFixtureRef, read, diagnostic),
		clientFixture(clientFixtureRef, audioRead, audio),
		clientFixture(clientFixtureRef, clientFixtureMeta, read, clientFixtureMetaResult, clientFixtureResult),
		clientFixture(clientFixtureRef, strings.Replace(clientFixtureRef, "checkout", "outside", 1), strings.Replace(read, "checkout", "outside", 1), clientFixtureResult),
	} {
		root, _ := prepareClientFixture(t, src)
		if strings.Contains(root.Get("input").Raw, "video_read_call") || strings.Contains(root.Get("input").Raw, "video_metadata_call") {
			t.Fatal("unconverted input")
		}
	}
}

func TestClientInvalidReplay(t *testing.T) {
	src := clientHistory()
	for _, path := range []string{"tools.1", "input.0.content.0", "input.0.content.0.video_id", "input.2", "input.3.output.has_audio", "input.4.start_seconds", "input.4.frames.fps", "input.5", "input.5.output.audio", "input.5.output.frames"} {
		removed, err := sjson.Delete(src, path)
		if err != nil {
			t.Fatal(err)
		}
		_, _, err = PrepareClient([]byte(removed))
		checkClientError(t, err)
	}
	for path, bad := range map[string]any{
		"previous_response_id": "resp_private", "conversation": "private", "input.0.role": "developer", "input.0.content.0.file_id": "private", "input.0.content.0.execution": "server",
		"input.0.content.0.video_id": strings.Repeat("a", clientIDLimit+1), "input.2.video_id": "private", "input.3.output.width": -1, "input.3.output.duration_seconds": 1,
		"input.4.end_seconds": 1, "input.4.frames.fps": 0, "input.4.frames.size.width": -1, "input.4.frames.crop.y": -1, "input.4.compression": 2, "input.4.modalities.1": "frames",
		"input.5.status": "failed", "input.5.call_id": "private", "input.5.type": "video_metadata_call_output", "input.5.output.audio.start_seconds": 1.1,
		"input.5.output.frames.0.timestamp_seconds": 0.9, "input.5.output.frames.1.timestamp_seconds": 1, "input.5.output.frames.2.timestamp_seconds": 1.2, "input.5.output.frames.3.timestamp_seconds": 3,
		"input.5.output.frames.1.image_url": "https://private.invalid/image", "input.5.output.frames.2.image_url": "data:image/svg+xml;base64,YQ==", "input.5.output.frames.3.image_url": "data:image/jpeg;base64,Y===",
		"input.5.output.audio.audio_url": "file:///private/clip",
	} {
		t.Run(path, func(t *testing.T) {
			broken, err := sjson.Set(src, path, bad)
			if err != nil {
				t.Fatal(err)
			}
			out, b, err := PrepareClient([]byte(broken))
			checkClientError(t, err)
			if b != nil || out != nil {
				t.Fatal("partial payload")
			}
			if path == "previous_response_id" && (!strings.Contains(err.Error(), "previous_response_id") || !strings.Contains(err.Error(), "full input history")) {
				t.Fatal(err)
			}
		})
	}
	for _, bad := range []string{
		clientFixture(clientFixtureRef, clientFixtureMeta, clientFixtureRead+clientFixtureArgs[1:], clientFixtureResult, clientFixtureMetaResult),
		clientFixture(clientFixtureRef, clientFixtureMeta, clientFixtureMetaResult, clientFixtureMeta, clientFixtureMetaResult),
		clientFixture(clientFixtureRef, `{"type":"function_call","name":"video_read","call_id":"call_meta","arguments":"{}"}`, clientFixtureMeta, clientFixtureMetaResult),
		strings.Replace(src, `"timestamp_seconds":2,`, `"timestamp_seconds":1e999,`, 1),
		strings.Replace(src, `"video_id":"checkout"`, `"video_id":"checkout","video_id":"private"`, 1),
		strings.Replace(src, `"tools":[`, `"tools":[{"type":"video_read","execution":"server"},`, 1),
		clientFixture(clientFixtureRef, strings.Repeat(`{},`, 4096)+`{}`),
	} {
		_, _, err := PrepareClient([]byte(bad))
		checkClientError(t, err)
	}
}

func TestClientDataURLBounds(t *testing.T) {
	m := clientMedia{audioBytes: (64 << 20) - 1}
	if err := m.countAudio(gjson.Parse(`{"type":"input_audio","audio_url":"data:audio/wav;base64,YQ=="}`)); err != nil {
		t.Fatal(err)
	}
	checkClientError(t, m.countAudio(gjson.Parse(`{"type":"input_audio","input_audio":{"data":"YQ=="}}`)))
	for _, src := range []string{"data:image/jpeg;base64,", "data:image/png;base64,a", "data:image/jpeg;base64,YQ==YQ==", "data:image/png;base64,YQ==\r\n\r\n", "data:audio/wav;base64,YQ==", "/private/path"} {
		checkClientError(t, m.dataURL(src, false))
	}
	checkClientError(t, m.dataURL("data:audio/m4a;base64,YQ==", true))
	tooMany := bytes.Repeat([]byte(`{"timestamp_seconds":0,"image_url":"data:image/jpeg;base64,YQ=="},`), clientFrameLimit+1)
	bad, _ := sjson.SetRaw(clientHistory(), "input.5.output.frames", "["+string(bytes.TrimSuffix(tooMany, []byte(",")))+"]")
	_, _, err := PrepareClient([]byte(bad))
	checkClientError(t, err)
}

func TestClientMediaOwnership(t *testing.T) {
	body := []byte(strings.Replace(clientHistory(), "base64,YQ==", "base64,"+strings.Repeat("AAAA", 1<<18), 1))
	out, b, err := PrepareClient(body)
	if err != nil {
		t.Fatal(err)
	}
	clear(body)
	if err = b.Validate(out); err != nil {
		t.Fatal(err)
	}
	clear(out)
	restored, err := b.Restore([]byte(`{"output":[` + clientFunction(b.metadata, "new", `{"video_id":"checkout"}`) + `]}`))
	if err != nil || gjson.GetBytes(restored, "output.0.video_id").Str != "checkout" {
		t.Fatal("request buffers retained")
	}
}

func TestClientStatelessControls(t *testing.T) {
	for _, include := range []string{`null`, `[]`, `["reasoning.encrypted_content"]`} {
		src, _ := sjson.SetRaw(clientFixture(clientFixtureRef), "include", include)
		root, _ := prepareClientFixture(t, src)
		if root.Get("include.#").Int() != 1 || root.Get("include.0").Str != "reasoning.encrypted_content" || root.Get("store").Type != gjson.False {
			t.Fatal("invalid replay controls")
		}
	}
	root, b := prepareClientFixture(t, strings.Replace(clientHistory(), "When?", "[Client video with video_id example.", 1))
	var formatted bytes.Buffer
	if err := json.Indent(&formatted, []byte(root.Raw), "", "  "); err != nil {
		t.Fatal(err)
	}
	if err := b.Validate(formatted.Bytes()); err != nil {
		t.Fatal(err)
	}
	duplicate := strings.Replace(root.Raw, `"image_url":"data:image/jpeg;base64,YQ=="`, `"image_url":"data:image/jpeg;base64,YQ==","image_url":"private"`, 1)
	checkClientError(t, b.Validate([]byte(duplicate)))
}

func TestClientExecutionInheritance(t *testing.T) {
	src := clientHistory()
	for _, path := range []string{"tools.1.execution", "input.0.content.0.execution", "input.2.execution", "input.3.execution", "input.4.execution", "input.5.execution"} {
		t.Run(path, func(t *testing.T) {
			missing, err := sjson.Delete(src, path)
			if err != nil {
				t.Fatal(err)
			}
			if Inspect([]byte(missing)) != Client {
				t.Fatal("lost client classification")
			}
			root, _ := prepareClientFixture(t, missing)
			if root.Get("input.5.output.9.audio_url").Str != "data:audio/wav;base64,YQ==" {
				t.Fatal("lost media")
			}
			for _, bad := range []any{"server", false, ""} {
				invalid, err := sjson.Set(src, path, bad)
				if err != nil {
					t.Fatal(err)
				}
				_, _, err = PrepareClient([]byte(invalid))
				checkClientError(t, err)
			}
		})
	}
	prepareClientFixture(t, strings.ReplaceAll(src, `,"execution":"client"`, ""))
	for _, path := range []string{"input.2.file_id", "input.3.file_id", "input.4.file_id", "input.5.file_id", "input.5.video_url"} {
		bad, err := sjson.Set(src, path, "file-synthetic")
		if err != nil {
			t.Fatal(err)
		}
		_, _, err = PrepareClient([]byte(bad))
		checkClientError(t, err)
	}
}

func TestClientDiagnosticOnly(t *testing.T) {
	for _, tc := range []struct {
		text string
		safe bool
	}{
		{"Please request a shorter segment.", true},
		{"No frames or audio available.", true},
		{"Metadata: audio/video duration unavailable.", true},
		{"The task-specific frame limit was exceeded.", true},
		{"Could not read /Users/example/recording.mp4", false},
		{`Open failed: C:\Users\example\recording.mp4`, false},
		{"ffmpeg: unexpected packet", false},
		{"https://example.invalid/video?sig=sample", false},
		{"Authorization: Bearer sample", false},
		{"data:image/jpeg;base64,YQ==", false},
	} {
		result, err := sjson.Set(clientFixtureResult, "output", tc.text)
		if err != nil {
			t.Fatal(err)
		}
		src := clientFixture(clientFixtureRef, clientFixtureRead+clientFixtureArgs[1:], result)
		root, _ := prepareClientFixture(t, src)
		output := root.Get("input.2.output")
		if root.Get("input.2.call_id").Str != "call_123" || output.Type != gjson.String || output.Str == "" || (output.Str == tc.text) != tc.safe {
			t.Fatal("incorrect client diagnostic conversion")
		}
	}
}
