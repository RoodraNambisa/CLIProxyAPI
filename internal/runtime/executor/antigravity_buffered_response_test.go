package executor

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func bufferedAntigravityFixture(t testing.TB, body string) (*AntigravityExecutor, *cliproxyauth.Auth) {
	t.Helper()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(upstream.Close)
	e := NewAntigravityExecutor(&config.Config{})
	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})
	a := &cliproxyauth.Auth{
		ID:         "buffered-test",
		Attributes: map[string]string{"base_url": upstream.URL},
		Metadata:   map[string]any{"access_token": "fixture", "project_id": "test", "expired": time.Now().Add(time.Hour).Format(time.RFC3339)},
	}
	return e, a
}

func antigravityLineFixture(count int) (string, string) {
	var stream, expected strings.Builder
	for i := range count {
		text := fmt.Sprintf("%04d", i) + strings.Repeat("v", 497)
		expected.WriteString(text)
		fmt.Fprintf(&stream, "data: "+`{"response":{"candidates":[{"content":{"role":"model","parts":[{"text":%q}]}}]}}`+"\n\n", text)
	}
	stream.WriteString("data: " + `{"response":{"candidates":[{"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":1,"candidatesTokenCount":2,"totalTokenCount":3}}}` + "\n\n")
	return stream.String(), expected.String()
}

func bufferedAntigravityRequest() (cliproxyexecutor.Request, cliproxyexecutor.Options) {
	return cliproxyexecutor.Request{Model: "claude-sonnet-4-5", Payload: []byte(`{"request":{"contents":[{"role":"user","parts":[{"text":"hello"}]}]}}`)}, cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatAntigravity}
}

func TestAntigravityBufferedResponsePreservesOrder(t *testing.T) {
	stream, expected := antigravityLineFixture(256)
	e, a := bufferedAntigravityFixture(t, stream)
	req, opts := bufferedAntigravityRequest()
	resp, err := e.Execute(t.Context(), a, req, opts)
	if err != nil {
		t.Fatal(err)
	}
	got := gjson.GetBytes(resp.Payload, "response.candidates.0.content.parts.0.text").String()
	if got != expected {
		t.Fatalf("upstream deltas changed or missing: got %d bytes, want %d", len(got), len(expected))
	}
	if gjson.GetBytes(resp.Payload, "response.usageMetadata.totalTokenCount").Int() != 3 {
		t.Fatal("lost final usage")
	}
}

func BenchmarkAntigravityBufferedResponse(b *testing.B) {
	stream, _ := antigravityLineFixture(256)
	e, a := bufferedAntigravityFixture(b, stream)
	req, opts := bufferedAntigravityRequest()
	b.SetBytes(int64(len(stream)))
	b.ReportAllocs()
	for b.Loop() {
		resp, err := e.Execute(b.Context(), a, req, opts)
		if err != nil || len(resp.Payload) == 0 {
			b.Fatalf("no response: %v", err)
		}
	}
}
