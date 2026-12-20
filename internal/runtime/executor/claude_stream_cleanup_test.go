package executor

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

type claudeTrackedStreamBody struct {
	*strings.Reader
	closes int
}

func (b *claudeTrackedStreamBody) Close() error { b.closes++; return nil }

func TestClaudeStreamBodyOwnership(t *testing.T) {
	for _, tc := range []struct {
		name, encoding, content string
		status                  int
	}{
		{"invalid gzip", "gzip", "invalid", 200},
		{"gzip magic", "", "\x1f\x8b", 200},
		{"error gzip", "gzip", "invalid", 403},
		{"error json", "", "{}", 429},
		{"stream", "", "data: ok\n\n", 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := &claudeTrackedStreamBody{Reader: strings.NewReader(tc.content)}
			resp := &http.Response{StatusCode: tc.status, Header: http.Header{}, Body: body}
			resp.Header.Set("Content-Encoding", tc.encoding)
			released := 0
			cleanup := func() { released++ }
			decoded, err := NewClaudeExecutor(&config.Config{}).openClaudeStreamBody(context.Background(), resp, cleanup)
			if tc.name == "stream" {
				if err != nil || decoded == nil || released != 0 || body.closes != 0 {
					t.Fatalf("premature cleanup: err=%v releases=%d closes=%d", err, released, body.closes)
				}
				if errClose := decoded.Close(); errClose != nil {
					t.Fatal(errClose)
				}
				cleanup()
			} else if err == nil || decoded != nil {
				t.Fatalf("invalid response returned a stream: err=%v", err)
			}
			if released != 1 || body.closes != 1 {
				t.Fatalf("releases=%d closes=%d", released, body.closes)
			}
		})
	}
}
