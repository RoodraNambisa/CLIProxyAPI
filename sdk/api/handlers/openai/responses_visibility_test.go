package openai

import (
	"bytes"
	"strings"
	"testing"

	"github.com/tidwall/gjson"
)

func TestResponsesSSEVisibilityAndTerminalAuthority(t *testing.T) {
	for _, trust := range []bool{false, true} {
		for _, codex := range []bool{false, true} {
			f := &responsesSSEFramer{passthrough: trust, inspectTrusted: trust, codexClient: codex}
			var out bytes.Buffer
			send := func(header, payload string) {
				data := "event: " + header + "\r\nid: fixture\r\ndata: " + payload + "\r\n\r\n"
				f.WriteChunk(&out, []byte(data[:17]))
				f.WriteChunk(&out, []byte(data[17:]))
			}
			send("response.created", `{"type":"response.created","sequence_number":0}`)
			send("codex.rate_limits", `{"type":"codex.rate_limits","private":"quota"}`)
			send("response.subscription_usage", `{"type":"response.subscription_usage","sequence_number":1,"private":"quota"}`)
			send("codex.response.metadata", `{"type":"codex.response.metadata","sequence_number":2}`)
			send("responsesapi.timing", `{"type":"responsesapi.timing","sequence_number":3.5}`)
			send("response.completed", `{"type":"response.output_text.delta","sequence_number":3,"delta":"ok"}`)
			if f.terminalSeen || f.err != nil || strings.Contains(out.String(), "event: response.completed") {
				t.Fatalf("false terminal: %v %q", f.err, out.String())
			}
			send("response.output_text.delta", `{"type":"response.completed","sequence_number":4,"response":{"id":"r","output":[]}}`)
			f.Flush(&out)
			want := `"sequence_number":2`
			if codex {
				want = `"sequence_number":3`
			}
			frames := strings.Split(out.String(), "event: ")
			last := frames[len(frames)-1]
			if strings.Contains(out.String(), "quota") || strings.Contains(out.String(), "timing") || strings.Contains(out.String(), "codex.response.metadata") != codex || !strings.HasPrefix(last, "response.completed\n") || !strings.Contains(last, want) || !strings.Contains(last, "id: fixture") || f.CloseError() != nil {
				t.Fatalf("trust=%v codex=%v %q", trust, codex, out.String())
			}
		}
	}
}
func TestResponsesSequenceResetsAndKeepsInput(t *testing.T) {
	var s responseSequence
	raw := []byte(`{"type":"response.subscription_usage","sequence_number":2}`)
	s.project(raw, "response.subscription_usage", true)
	data := []byte(`{"sequence_number":3,"number":9007199254740993}`)
	before := bytes.Clone(data)
	got, changed := s.project(data, "response.completed", false)
	if !changed || gjson.GetBytes(got, "sequence_number").Int() != 2 || gjson.GetBytes(got, "number").Raw != "9007199254740993" || !bytes.Equal(before, data) {
		t.Fatal(string(got))
	}
	if got, changed = s.project(data, "response.created", false); changed || &got[0] != &data[0] {
		t.Fatal("new response inherited prior event count")
	}
}
func TestWebsocketPrivateEventsAndSequence(t *testing.T) {
	f := newSteeringFixture(t, false, 0)
	f.send(f.upstream, `{"type":"response.subscription_usage","sequence_number":1}`)
	f.send(f.upstream, `{"type":"response.metadata","sequence_number":2}`)
	f.send(f.upstream, `{"type":"response.output_text.delta","sequence_number":3,"delta":"ok"}`)
	if got := f.read(f.client, "response.output_text.delta"); gjson.Get(got, "sequence_number").Int() != 1 {
		t.Fatal(got)
	}
	f.send(f.upstream, `{"type":"response.completed","sequence_number":4,"response":{"id":"r1","output":[]}}`)
	if got := f.read(f.client, "response.completed"); gjson.Get(got, "sequence_number").Int() != 2 {
		t.Fatal(got)
	}
}
