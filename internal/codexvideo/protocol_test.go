package codexvideo

import (
	"strings"
	"testing"
)

func TestInspectProtocol(t *testing.T) {
	local := strings.Replace(requestBody, "file-control", "file-cpav-"+strings.Repeat("1", 32), 1)
	for _, tc := range []struct {
		name string
		src  string
		mode Mode
	}{
		{"escaped key and value", `{"tools":[{"t\u0079pe" : "v\u0069deo_read","execution":"client"}]}`, Client},
		{"last escaped character", `{"input":[{"type" : "input_vide\u006f_reference","file_id":"file-remote"}]}`, Native},
		{"plain function", `{"tools":[{"type":"function","name":"video_read"}],"input":[{"type":"function_call","arguments":"{\"type\":\"input_video\"}"}]}`, None},
		{"ordinary output", `{"input":[{"type":"function_call_output","output":[{"type":"video_read_call_output","execution":"client"}]}]}`, None},
		{"unrelated content", `{"input":[{"type":"function_call_output","content":[{"type":"video_read","execution":"client"}]}]}`, None},
		{"prompt", `{"input":[{"role":"user","content":[{"type":"input_text","text":"video_read input_video"}]}]}`, None},
		{"alias in content", `{"input":[{"role":"user","content":[{"type":"input_video"}]}]}`, Invalid},
		{"alias as input", `{"input":[{"type":"input_video"}]}`, Invalid},
		{"alias as tool", `{"tools":[{"type":"input_video"}]}`, Invalid},
		{"escaped alias", `{"input":[{"type":"input_vide\u006f"}]}`, Invalid},
		{"alias in text", `{"input":"input_video"}`, None},
		{"video URL", `{"input":[{"role":"user","content":[{"type":"video_url"}]}]}`, Invalid},
		{"hosted", requestBody, Native},
		{"staged", local, Staged},
		{"staged implicit", strings.ReplaceAll(local, `,"execution":"server"`, ""), Staged},
		{"hosted implicit", strings.ReplaceAll(requestBody, `,"execution":"server"`, ""), Native},
		{"explicit client", clientHistory(), Client},
		{"client by reference", strings.ReplaceAll(clientHistory(), `,"execution":"client"`, ""), Client},
		{"escaped type", `{"tools":[{"type":"vide\u006f_read","execution":"client"}]}`, Client},
		{"standalone metadata", `{"input":[` + clientFixtureMetaResult + `]}`, Client},
		{"standalone read", `{"input":[` + clientFixtureResult + `]}`, Client},
		{"ambiguous", `{"input":[{"type":"video_read_call_output","call_id":"c","output":"unavailable"}]}`, Invalid},
		{"ambiguous tool", `{"tools":[{"type":"video_read"}]}`, Invalid},
		{"late client", `{"input":[{"type":"video_metadata_call_output"},{"type":"video_read_call","execution":"client"}]}`, Client},
		{"early client", `{"input":[{"type":"video_read_call","execution":"client"},{"type":"video_read_call_output"}]}`, Client},
		{"hosted call ID", `{"tools":[{"type":"video_read","execution":"server"}],"input":[{"type":"video_read_call","video_id":"v"}]}`, Native},
		{"mixed", `{"tools":[{"type":"video_read","execution":"server"}],"input":[` + clientFixtureMetaResult + `]}`, Invalid},
		{"mixed sources", `{"input":[{"role":"user","content":[{"type":"input_video_reference","file_id":"file-abc"},{"type":"input_video_reference","file_id":"file-cpav-test"}]}]}`, Invalid},
		{"duplicate execution", `{"tools":[{"type":"video_read","execution":"server","execution":"client"}]}`, Invalid},
		{"extra client file", strings.Replace(clientHistory(), `"call_id":"call_meta"`, `"file_id":"file-abc","call_id":"call_meta"`, 1), Invalid},
		{"extra result file", strings.Replace(clientHistory(), `"type":"video_read_call_output"`, `"type":"video_read_call_output","file_id":"file-abc"`, 1), Invalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := Inspect([]byte(tc.src)); got != tc.mode {
				t.Fatalf("mode %v, want %v", got, tc.mode)
			}
		})
	}
	for _, bad := range []string{`null`, `""`, `"other"`, `42`, `true`, `{}`, `[]`} {
		body := []byte(strings.Replace(clientHistory(), `"execution":"client"`, `"execution":`+bad, 1))
		if Inspect(body) != Invalid {
			t.Errorf("accepted execution %s", bad)
		}
		_, _, err := PrepareClient(body)
		checkClientError(t, err)
	}
}

func TestInspectOrdinaryAllocations(t *testing.T) {
	text := strings.Repeat(`video_read \"input_video\" `, 1<<15)
	for _, src := range []string{
		`{"input":"` + text + `"}`,
		`{"input":[{"role":"user","content":"` + text + `"}]}`,
		`{"input":[{"role":"user","content":[{"type":"input_text","text":"` + text + `"}]}]}`,
	} {
		body := []byte(src)
		if n := testing.AllocsPerRun(3, func() {
			if Inspect(body) != None {
				t.Fatal("ordinary prompt was intercepted")
			}
		}); n != 0 {
			t.Errorf("ordinary request allocated %v objects", n)
		}
	}
}
