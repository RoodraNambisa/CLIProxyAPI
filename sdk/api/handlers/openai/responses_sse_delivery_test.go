package openai

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/api/middleware"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

type settledSSEExecutor struct {
	responsesMetadataCaptureExecutor
}

func (e *settledSSEExecutor) ExecuteStream(ctx context.Context, a *auth.Auth, req executor.Request, opts executor.Options) (*executor.StreamResult, error) {
	// Simulate a completed upstream whose terminal may be lost later.
	r := helps.NewUsageReporter(ctx, "codex", req.Model, a, true)
	r.ObserveHTTPResponse(http.StatusOK, nil)
	r.ObserveCodexResponse([]byte(`{"type":"response.completed","response":{"id":"r","status":"completed","output":[]}}`), "")
	r.Publish(ctx, usage.Detail{TotalTokens: 5})
	return e.responsesMetadataCaptureExecutor.ExecuteStream(ctx, a, req, opts)
}

type faultySSEClient struct {
	gin.ResponseWriter
	short           bool
	failAt, flushes int
}

func (w *faultySSEClient) Write(p []byte) (int, error) {
	if w.short && len(p) > 0 {
		return len(p) - 1, nil
	}
	return w.ResponseWriter.Write(p)
}

func (w *faultySSEClient) FlushError() error {
	w.flushes++
	if w.flushes == w.failAt {
		return io.ErrClosedPipe
	}
	w.ResponseWriter.Flush()
	return nil
}

// Fail below Gin and any compression layer, after the first HTTP flush.
type brokenSSEListener struct{ net.Listener }
type brokenSSEConn struct {
	net.Conn
	wrote bool
}

func (l brokenSSEListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &brokenSSEConn{Conn: c}, nil
}

func (c *brokenSSEConn) Write(p []byte) (int, error) {
	if c.wrote {
		return 0, io.ErrClosedPipe
	}
	c.wrote = true
	return c.Conn.Write(p)
}

func checkSSEDisconnect(t *testing.T, router http.Handler, encoding string) {
	t.Helper()
	srv := httptest.NewUnstartedServer(router)
	srv.Listener = brokenSSEListener{srv.Listener}
	srv.Start()
	defer srv.Close()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+"/v1/responses", strings.NewReader(`{"model":"delivery-sse","input":[],"stream":true}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept-Encoding", encoding)
	res, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	if got := res.Header.Get("Content-Encoding"); encoding != "identity" && got != encoding {
		t.Fatalf("wanted %s, got %s", encoding, got)
	}
	if _, err = io.Copy(io.Discard, res.Body); err == nil {
		t.Fatal("expected a truncated response")
	}
}

func TestResponsesSSEUsageAfterDelivery(t *testing.T) {
	const model = "delivery-sse"
	created := []byte("event: response.created\ndata: {\"type\":\"response.created\"}\n\n")
	done := []byte("event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"r\",\"output\":[]}}\n\n")
	for _, tc := range []struct {
		name, wire                        string
		short, trust, compressed, missing bool
		failAt                            int
		failed                            bool
	}{
		{name: "missing-terminal", missing: true, failed: true},
		{name: "short-first-write", short: true, failed: true},
		{name: "flush-terminal", failAt: 2, failed: true},
		{name: "compressed-flush", compressed: true, failAt: 2, failed: true},
		{name: "trusted-flush", trust: true, failAt: 2, failed: true},
		{name: "after-terminal", failAt: 3},
		{name: "trusted-success", trust: true},
		{name: "trusted-missing", trust: true, missing: true, failed: true},
		{name: "trusted-after-terminal", trust: true, failAt: 3},
		{name: "socket", wire: "identity", failed: true},
		{name: "gzip-socket", wire: "gzip", compressed: true, failed: true},
		{name: "zstd-socket", wire: "zstd", compressed: true, trust: true, failed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := &settledSSEExecutor{}
			e.chunks = [][]byte{created}
			if !tc.missing {
				e.chunks = append(e.chunks, done)
			}
			m := auth.NewManager(nil, nil, nil)
			m.RegisterExecutor(e)
			a := &auth.Auth{ID: t.Name(), Provider: "codex", Status: auth.StatusActive}
			if _, err := m.Register(auth.WithSkipPersist(t.Context()), a); err != nil {
				t.Fatal(err)
			}
			reg := registry.GetGlobalRegistry()
			reg.RegisterClient(a.ID, a.Provider, []*registry.ModelInfo{{ID: model}})
			defer reg.UnregisterClient(a.ID)
			stats := &socketUsage{id: a.ID, events: make(chan usage.Record, 3)}
			usage.RegisterPlugin(stats)
			h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&config.SDKConfig{Streaming: config.StreamingConfig{TrustUpstreamSSE: tc.trust}}, m))
			router := gin.New()
			router.Use(logging.GinLogrusLogger(), func(c *gin.Context) {
				if tc.wire == "" {
					c.Writer = &faultySSEClient{ResponseWriter: c.Writer, short: tc.short, failAt: tc.failAt}
				}
				middleware.CompressResponse(c, config.ResponseCompressionConfig{Enabled: tc.compressed})
			})
			router.POST("/v1/responses", h.Responses)
			if tc.wire != "" {
				checkSSEDisconnect(t, router, tc.wire)
			} else {
				req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"delivery-sse","input":[],"stream":true}`))
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("Accept-Encoding", "gzip")
				out := httptest.NewRecorder()
				router.ServeHTTP(out, req)
			}
			if err := usage.DefaultManager().Barrier(t.Context()); err != nil {
				t.Fatal(err)
			}
			if len(stats.events) != 1 {
				t.Fatalf("expected one usage record, got %d", len(stats.events))
			}
			r := <-stats.events
			if r.Failed != tc.failed || r.Detail.TotalTokens != 5 || r.Execution.Status != usage.StatusCompleted ||
				tc.failed && (r.StatusCode != 502 || r.FailureStage != "delivery" || r.UpstreamStatusCode != 200) {
				t.Fatalf("failed=%v stage=%q status=%d upstream=%d execution=%v tokens=%d", r.Failed, r.FailureStage, r.StatusCode, r.UpstreamStatusCode, r.Execution.Status, r.Detail.TotalTokens)
			}
		})
	}
}

func TestResponsesSSEFlushFailureStopsIdleStream(t *testing.T) {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	c.Writer = &faultySSEClient{ResponseWriter: c.Writer, failAt: 1}
	h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&config.SDKConfig{Streaming: config.StreamingConfig{EnableStreamFlush: true, StreamFlushIntervalMS: 5}}, nil))
	data := make(chan []byte, 1)
	data <- []byte("data: {\"type\":\"response.created\"}\n\n")
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	c.Request = c.Request.WithContext(ctx)
	var stopped error
	h.forwardResponsesStream(c, c.Writer, func(err error) { stopped = err }, data, nil, nil)
	if stopped != io.ErrClosedPipe || ctx.Err() != nil {
		t.Fatalf("flush did not stop idle stream: %v, context %v", stopped, ctx.Err())
	}
}

func TestResponsesSSETrustedTerminalAtEOF(t *testing.T) {
	const terminal = `data: {"type":"response.completed"}`
	for _, suffix := range []string{"", "\n", "\r", "\r\n", "\n\n", "\r\n\r\n"} {
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
		data := make(chan []byte, 1)
		data <- []byte(terminal + suffix)
		close(data)
		h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&config.SDKConfig{}, nil))
		h.forwardResponsesStream(c, c.Writer, func(err error) {
			if err != nil {
				t.Error(err)
			}
		}, data, nil, &responsesSSEFramer{passthrough: true})
		raw := rec.Body.String()
		normalized := strings.ReplaceAll(strings.ReplaceAll(raw, "\r\n", "\n"), "\r", "\n")
		if !strings.HasPrefix(raw, terminal+suffix) || !strings.HasPrefix(normalized, terminal+"\n\n") {
			t.Fatalf("suffix %q: got %q", suffix, raw)
		}
	}
}
