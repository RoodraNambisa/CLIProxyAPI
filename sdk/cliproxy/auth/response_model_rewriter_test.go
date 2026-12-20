package auth

import (
	"strings"
	"testing"
)

func TestStreamRewriterRewritesGluedSSEDataFrames(t *testing.T) {
	rewriter := NewStreamRewriter(StreamRewriteOptions{RewriteModel: "client-model"})
	payload := []byte(`data: {"model":"upstream-model"}data: {"response":{"model":"upstream-model"}}`)

	got := string(rewriter.RewriteChunk(payload))

	if strings.Count(got, `"client-model"`) != 2 {
		t.Fatalf("rewritten payload = %s, want both frames rewritten", got)
	}
	if strings.Contains(got, `"upstream-model"`) {
		t.Fatalf("rewritten payload = %s, want upstream model removed", got)
	}
	if !strings.Contains(got, "\n\ndata:") {
		t.Fatalf("rewritten payload = %q, want glued frames split", got)
	}
}

func TestStreamRewriterFlushesPartialFrame(t *testing.T) {
	rewriter := NewStreamRewriter(StreamRewriteOptions{RewriteModel: "client-model"})
	if got := rewriter.RewriteChunk([]byte(`data: {"model"`)); len(got) != 0 {
		t.Fatalf("RewriteChunk() = %q, want buffered partial frame", got)
	}

	got := string(rewriter.Finish())
	if !strings.Contains(got, `data: {"model"`) {
		t.Fatalf("Finish() = %q, want partial frame flushed", got)
	}
}

func TestStreamRewriterJoinsPartialFrameWithoutNewline(t *testing.T) {
	rewriter := NewStreamRewriter(StreamRewriteOptions{RewriteModel: "client-model"})
	if got := rewriter.RewriteChunk([]byte(`data: {"model"`)); len(got) != 0 {
		t.Fatalf("RewriteChunk() = %q, want buffered partial frame", got)
	}

	got := string(rewriter.RewriteChunk([]byte(`:"upstream-model"}`)))

	if strings.Contains(got, "\"model\"\n:") {
		t.Fatalf("RewriteChunk() inserted newline inside JSON: %q", got)
	}
	if !strings.Contains(got, `"client-model"`) {
		t.Fatalf("RewriteChunk() = %q, want model rewritten after reassembly", got)
	}
}

func TestRewriteForceMappedStreamChunkBuffersPartialFrame(t *testing.T) {
	rewriter := NewStreamRewriter(StreamRewriteOptions{RewriteModel: "client-model"})

	got := rewriteForceMappedStreamChunk(rewriter, []byte(`data: {"model"`))

	if len(got) != 0 {
		t.Fatalf("rewriteForceMappedStreamChunk() = %q, want buffered partial frame", got)
	}
	if len(rewriter.pendingBuf) == 0 {
		t.Fatalf("pendingBuf is empty, want partial frame retained")
	}
}

func TestStreamRewriterStrippedFields(t *testing.T) {
	r := NewStreamRewriter(StreamRewriteOptions{RewriteModel: "alias"})
	fields := []string{": ping", "id: 1", "retry: 1000", "event: response.created"}
	for _, field := range fields {
		if got := rewriteForceMappedStreamChunk(r, []byte(field)); len(got) != 0 {
			t.Fatalf("premature metadata %q", got)
		}
	}
	got := rewriteForceMappedStreamChunk(r, []byte(`data:{"response":{"model":"up"}}`))
	want := strings.Join(fields, "\n") + "\n" + `data:{"response":{"model":"alias"}}`
	if string(got) != want+"\n\n" || len(r.Finish()) != 0 {
		t.Fatalf("expected immediate, once-only delivery, got %q", got)
	}
}

func TestStreamRewriterMultilineNestedModel(t *testing.T) {
	for _, nl := range []string{"\n", "\r\n", "\r"} {
		r := NewStreamRewriter(StreamRewriteOptions{RewriteModel: "alias"})
		frame := strings.Join([]string{
			"event: response.completed", `data: {"response":{"model":"up","output":[`,
			"id: 7", `data: {"model":"business"}`, "data: ]}}", "", "",
		}, nl)
		var got []byte
		for i := range len(frame) {
			got = append(got, r.RewriteChunk([]byte(frame[i:i+1]))...)
		}
		want := strings.Join([]string{"event: response.completed", `data: {"response":{"model":"alias","output":[{"model":"business"}]}}`, "id: 7", "", ""}, nl)
		if string(got) != want {
			t.Fatalf("multiline event = %q, want %q", got, want)
		}
	}
}

func TestStreamRewriterSplitAndGluedJSON(t *testing.T) {
	const data = `{"model":"up","delta":"}data: }event: \"quoted\"","item":{"arguments":"}data: up"}}`
	for _, frame := range []string{data, "event: response.created\r\ndata: " + data + "\r\n\r\n"} {
		want := strings.Replace(frame, `"model":"up"`, `"model":"alias"`, 1)
		for split := 1; split < len(frame); split++ {
			r := NewStreamRewriter(StreamRewriteOptions{RewriteModel: "alias"})
			got := r.RewriteChunk([]byte(frame[:split]))
			got = append(got, r.RewriteChunk([]byte(frame[split:]))...)
			got = append(got, r.Finish()...)
			if string(got) != want {
				t.Fatalf("split %d: got %q, want %q", split, got, want)
			}
		}
	}
	r := NewStreamRewriter(StreamRewriteOptions{RewriteModel: "alias"})
	first := "data: " + data
	second := "event: response.completed\ndata: " + data
	got := r.RewriteChunk([]byte(first + first + second + "\n\n"))
	want := strings.ReplaceAll(first+"\n\n"+first+"\n\n"+second+"\n\n", `"model":"up"`, `"model":"alias"`)
	if string(got) != want {
		t.Fatalf("glued events = %q, want %q", got, want)
	}
}

func TestStreamRewriterKeepsTrailingFragment(t *testing.T) {
	for _, prefix := range []string{"event: bad\ndata: {broken\n\n", ": " + strings.Repeat("x", maxPendingBufSize) + "\n\n"} {
		r := NewStreamRewriter(StreamRewriteOptions{RewriteModel: "alias"})
		chunk := []byte(prefix + `data: {"model":"up`)
		if got := r.RewriteChunk(chunk); string(got) != prefix {
			t.Fatalf("emitted %d bytes, want only the %d-byte complete frame", len(got), len(prefix))
		}
		clear(chunk)
		if got := r.RewriteChunk([]byte("\"}\n\n")); string(got) != "data: {\"model\":\"alias\"}\n\n" || len(r.Finish()) != 0 {
			t.Fatalf("lost or repeated trailing frame: %q", got)
		}
	}
}

func BenchmarkStreamRewriterDelta(b *testing.B) {
	event := []byte("event: response.output_text.delta")
	data := []byte(`data: {"type":"response.output_text.delta","delta":"hello"}`)
	frame := []byte(string(event) + "\n" + string(data) + "\n\n")
	for _, mode := range []string{"framed", "stripped", "observe"} {
		b.Run(mode, func(b *testing.B) {
			opts := StreamRewriteOptions{RewriteModel: "alias", StrictModelFields: true}
			if mode == "observe" {
				opts = StreamRewriteOptions{OnModel: func(string) {}, StrictModelFields: true}
			}
			r := NewStreamRewriter(opts)
			b.ReportAllocs()
			for b.Loop() {
				chunk := frame
				if mode == "stripped" {
					r.RewriteChunk(event)
					chunk = data
				}
				if len(r.RewriteChunk(chunk)) == 0 {
					b.Fatal("delta stalled")
				}
			}
		})
	}
}

func TestStreamRewriterRetainsEventAfterData(t *testing.T) {
	for _, eol := range []string{"\n", "\r\n", "\r"} {
		frame := `data: {"type":"response.completed","response":{"model":"source"}}` + eol + "event: response.completed" + eol + eol
		r := NewStreamRewriter(StreamRewriteOptions{RewriteModel: "target"})
		if got := string(r.RewriteChunk([]byte(frame))); got != strings.Replace(frame, "source", "target", 1) {
			t.Fatalf("split event from its own data: %q", got)
		}
	}
}
