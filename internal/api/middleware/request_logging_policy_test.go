package middleware

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func readRequestLogFixture(t *testing.T, dir string) (string, string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 || !strings.HasSuffix(entries[0].Name(), ".log") {
		t.Fatalf("unexpected files: %v %v", entries, err)
	}
	data, err := os.ReadFile(filepath.Join(dir, entries[0].Name()))
	if err != nil {
		t.Fatal(err)
	}
	return entries[0].Name(), string(data)
}

type logProbeBody struct {
	io.Reader
	reads int
}

func (p *logProbeBody) Read(b []byte) (int, error) {
	p.reads++
	return p.Reader.Read(b)
}

func TestRequestLoggingDisabledSkipsCapture(t *testing.T) {
	dir := t.TempDir()
	file := logging.NewFileRequestLogger(false, dir, "", 0)
	file.SetErrorLogging(false)
	original := &logProbeBody{Reader: strings.NewReader("unread input")}
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", original)
	req.ContentLength = 12
	router := gin.New()
	router.Use(RequestLoggingMiddleware(file, func() config.RequestBodyReleaseConfig {
		t.Error("disabled capture requested release policy")
		return config.RequestBodyReleaseConfig{}
	}))
	router.POST("/v1/responses", func(c *gin.Context) {
		if _, wrapped := c.Writer.(*ResponseWriterWrapper); wrapped || original.reads != 0 {
			t.Error("disabled logging wrapped the response or pre-read the body")
		}
		file.SetEnabled(true)
		ctx := context.WithValue(c.Request.Context(), "gin", c)
		helps.RecordAPIRequest(ctx, &config.Config{SDKConfig: config.SDKConfig{RequestLog: true}}, helps.UpstreamRequestLog{Body: []byte("upstream")})
		if _, exists := c.Get("API_REQUEST"); exists {
			t.Error("hot reload started logging an in-flight request")
		}
		c.String(http.StatusUnauthorized, "rejected")
	})
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if original.reads != 0 || rec.Code != 401 || rec.Body.String() != "rejected" {
		t.Fatal("disabled logging altered an early rejection")
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Fatalf("unexpected log artifacts: %v %v", entries, err)
	}
}

func TestRequestLoggingFreezesFilePolicy(t *testing.T) {
	for _, tc := range []struct {
		name     string
		full     bool
		status   int
		wantFile bool
	}{
		{"full-to-off", true, 200, true},
		{"error-to-full", false, 503, true},
		{"success-to-full", false, 200, false},
		{"canceled-to-full", false, 499, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			l := logging.NewFileRequestLogger(tc.full, dir, "", 0)
			router := gin.New()
			router.Use(RequestLoggingMiddleware(l))
			router.POST("/v1/responses", func(c *gin.Context) {
				data, err := io.ReadAll(c.Request.Body)
				if err != nil || string(data) != "original" {
					t.Fatal("unexpected input")
				}
				clear(data)
				l.SetEnabled(!tc.full)
				l.SetErrorLogging(false)
				cfg := &config.Config{SDKConfig: config.SDKConfig{RequestLog: !tc.full}}
				ctx := context.WithValue(c.Request.Context(), "gin", c)
				helps.RecordAPIRequest(ctx, cfg, helps.UpstreamRequestLog{Body: []byte("recorded upstream")})
				c.String(tc.status, "output")
			})
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader("original")))
			if rec.Code != tc.status || rec.Body.String() != "output" {
				t.Fatal("hot reload affected the response")
			}
			if !tc.wantFile {
				if entries, err := os.ReadDir(dir); err != nil || len(entries) > 0 {
					t.Fatalf("unexpected artifacts: %v %v", entries, err)
				}
				return
			}
			name, text := readRequestLogFixture(t, dir)
			if strings.HasPrefix(name, "error-") == tc.full || strings.Contains(text, "recorded upstream") != tc.full ||
				!strings.Contains(text, "original") || !strings.Contains(text, "output") || !strings.Contains(text, fmt.Sprintf("Status: %d", tc.status)) {
				t.Fatal("file policy changed in flight")
			}
		})
	}
}

func TestRequestLoggingImplicitStreamWithRelease(t *testing.T) {
	for _, first := range []string{"bytes", "string", "flush", "header-now", "staged-status"} {
		t.Run(first, func(t *testing.T) {
			dir := t.TempDir()
			logger := logging.NewFileRequestLogger(true, dir, "", 0)
			router := gin.New()
			router.Use(RequestLoggingMiddleware(logger, func() config.RequestBodyReleaseConfig {
				return config.RequestBodyReleaseConfig{Enable: true, LogOnly: true, MinBodyBytes: 1}
			}))
			var ctrl *cliproxyexecutor.RequestBodyReleaseController
			router.POST("/v1/responses", func(c *gin.Context) {
				if _, err := io.ReadAll(c.Request.Body); err != nil {
					t.Fatal(err)
				}
				raw, _ := c.Get(cliproxyexecutor.BodyReleaseControllerMetadataKey)
				ctrl = raw.(*cliproxyexecutor.RequestBodyReleaseController)
				ctx := context.WithValue(c.Request.Context(), "gin", c)
				cfg := &config.Config{SDKConfig: config.SDKConfig{RequestLog: true}}
				helps.RecordAPIRequest(ctx, cfg, helps.UpstreamRequestLog{Body: []byte("upstream input")})
				if first == "staged-status" {
					c.Status(201)
				}
				c.Header("Content-Type", "Text/Event-Stream; charset=utf-8")
				c.Header("X-First", "yes")
				logger.SetEnabled(false)
				switch first {
				case "flush":
					if err := http.NewResponseController(c.Writer).Flush(); err != nil {
						t.Fatal(err)
					}
				case "header-now":
					c.Writer.WriteHeaderNow()
				}
				block := []byte("data: first\n\n")
				if first == "string" {
					_, _ = c.Writer.WriteString(string(block))
				} else {
					_, _ = c.Writer.Write(block)
				}
				clear(block)
				w := c.Writer.(*ResponseWriterWrapper)
				if !w.isStreaming || w.body != nil || w.firstChunkTimestamp.IsZero() {
					t.Fatal("implicit stream fell back to a buffered response")
				}
				c.Header("X-First", "changed")
				c.Writer.WriteHeaderNow()
				c.Writer.Flush()
				ctrl.ReleaseWithPlaceholder([]byte("<released>"))
				helps.AppendAPIResponseChunk(ctx, cfg, []byte("data: upstream"))
				_, _ = c.Writer.WriteString("data: last\n\n")
				if entries, err := os.ReadDir(dir); err != nil {
					t.Fatal(err)
				} else {
					for _, entry := range entries {
						if !strings.HasSuffix(entry.Name(), ".tmp") {
							t.Fatalf("file exposed during stream: %q", entry.Name())
						}
					}
				}
			})
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader("original input")))
			status := 200
			if first == "staged-status" {
				status = 201
			}
			if rec.Code != status || !bytes.Equal(rec.Body.Bytes(), []byte("data: first\n\ndata: last\n\n")) {
				t.Fatalf("forwarding changed: %d %q", rec.Code, rec.Body.String())
			}
			name, text := readRequestLogFixture(t, dir)
			if strings.HasPrefix(name, "error-") || strings.Contains(text, "original input") || strings.Contains(text, "upstream input") || strings.Count(text, "<released>") != 2 || !strings.Contains(text, "data: upstream") ||
				!strings.Contains(text, fmt.Sprintf("Status: %d", status)) || !strings.Contains(text, "X-First: yes") || !strings.HasSuffix(text, rec.Body.String()) || !ctrl.Replayable() {
				t.Fatalf("incomplete or incorrect streaming fixture: %s", text)
			}
		})
	}
}

type interruptedLogFixture struct {
	sent   bool
	closed bool
}

func (f *interruptedLogFixture) Read(p []byte) (int, error) {
	if !f.sent {
		f.sent = true
		return copy(p, "prefix"), io.ErrUnexpectedEOF
	}
	return 0, io.EOF
}

func (f *interruptedLogFixture) Close() error { f.closed = true; return nil }

func TestRequestLoggingReadFailureReachesHandler(t *testing.T) {
	dir := t.TempDir()
	file := logging.NewFileRequestLogger(true, dir, "", 0)
	fixture := &interruptedLogFixture{}
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", fixture)
	router := gin.New()
	router.Use(RequestLoggingMiddleware(file))
	router.POST("/v1/responses", func(c *gin.Context) {
		var first [2]byte
		if n, err := c.Request.Body.Read(first[:]); n != 2 || err != nil || string(first[:]) != "pr" {
			t.Fatalf("initial read changed: %d %v", n, err)
		}
		rest, err := io.ReadAll(c.Request.Body)
		if string(rest) != "efix" || err != io.ErrUnexpectedEOF {
			t.Fatalf("handler received %q %v", rest, err)
		}
		if err := c.Request.Body.Close(); err != nil {
			t.Fatal(err)
		}
		c.Status(http.StatusBadRequest)
	})
	response := httptest.NewRecorder()
	router.ServeHTTP(response, req)
	if response.Code != 400 || !fixture.closed {
		t.Fatal("request close or response changed")
	}
	if files, err := os.ReadDir(dir); err != nil || len(files) != 0 {
		t.Fatal("failed capture created a partial log")
	}
}

func TestRequestLoggingDetachesLateRelease(t *testing.T) {
	dir := t.TempDir()
	file := logging.NewFileRequestLogger(true, dir, "", 0)
	ctrl := cliproxyexecutor.NewRequestBodyReleaseController(128, []byte("<released>"))
	router := gin.New()
	router.Use(func(c *gin.Context) {
		c.Next()
		c.Set("API_REQUEST", []byte("next request"))
		c.Set("API_WEBSOCKET_TIMELINE", []byte("next timeline"))
		ctrl.Release()
		for key, want := range map[string]string{"API_REQUEST": "next request", "API_WEBSOCKET_TIMELINE": "next timeline"} {
			got, _ := c.Get(key)
			if string(got.([]byte)) != want {
				t.Fatalf("late callback overwrote %s", key)
			}
		}
	}, RequestLoggingMiddleware(file))
	router.POST("/v1/responses", func(c *gin.Context) {
		c.Set(cliproxyexecutor.BodyReleaseControllerMetadataKey, ctrl)
		ctx := context.WithValue(c.Request.Context(), "gin", c)
		cfg := &config.Config{SDKConfig: config.SDKConfig{RequestLog: true}}
		info := helps.UpstreamRequestLog{Body: []byte("first request")}
		helps.RecordAPIRequest(ctx, cfg, info)
		helps.RecordAPIWebsocketRequest(ctx, cfg, info)
		c.String(http.StatusOK, "ok")
	})
	router.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/v1/responses", nil))
}

func TestRequestLoggingConcurrentStreamsSurviveReload(t *testing.T) {
	dir := t.TempDir()
	logger := logging.NewFileRequestLogger(true, dir, "", 0)
	router := gin.New()
	router.Use(RequestLoggingMiddleware(logger))
	const streams = 8
	started := make(chan struct{}, streams)
	resume := make(chan struct{})
	router.POST("/v1/responses", func(c *gin.Context) {
		c.Header("Content-Type", "text/event-stream")
		_, _ = c.Writer.WriteString("data: begin\n\n")
		started <- struct{}{}
		<-resume
		_, _ = c.Writer.WriteString("data: end\n\n")
	})
	done := make(chan string, streams)
	for range streams {
		go func() {
			r := httptest.NewRecorder()
			router.ServeHTTP(r, httptest.NewRequest(http.MethodPost, "/v1/responses", nil))
			done <- r.Body.String()
		}()
	}
	for range streams {
		<-started
	}
	logger.SetLoggingPolicy(false, false)
	close(resume)
	for i := range 200 {
		logger.SetEnabled(i%2 == 0)
		logger.SetErrorLogging(i%3 == 0)
		logger.SetErrorLogsMaxFiles(i % 4)
	}
	const payload = "data: begin\n\ndata: end\n\n"
	for range streams {
		if text := <-done; text != payload {
			t.Errorf("stream changed during reload: %q", text)
		}
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != streams {
		t.Fatalf("expected %d complete files, got %d (%v)", streams, len(entries), err)
	}
	for _, entry := range entries {
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil || strings.HasPrefix(entry.Name(), "error-") || !bytes.HasSuffix(data, []byte(payload)) {
			t.Fatalf("incomplete stream %s: %v", entry.Name(), err)
		}
	}
}

func TestMediaSetupNeverSpoolsOrPreReads(t *testing.T) {
	for _, enabled := range []bool{true, false} {
		for _, path := range []string{"/v1/files", "/v1/files/file-cpav-test", "/v1/live/sessions"} {
			t.Run(fmt.Sprintf("%s/full=%t", path, enabled), func(t *testing.T) {
				dir := t.TempDir()
				logger := logging.NewFileRequestLogger(enabled, dir, "", 0)
				logger.SetErrorLogging(true)
				original := &logProbeBody{Reader: strings.NewReader("test-private")}
				method := http.MethodPost
				if strings.Contains(path, "file-cpav-") {
					method = http.MethodDelete
				}
				r := httptest.NewRequest(method, path, original)
				r.ContentLength = 12
				router := gin.New()
				router.Use(RequestLoggingMiddleware(logger))
				router.Handle(method, path, func(c *gin.Context) {
					if _, wrapped := c.Writer.(*ResponseWriterWrapper); wrapped || original.reads != 0 {
						t.Error("media setup wrapped or logged the request before admission")
					}
					c.String(429, "test-private")
				})
				rec := httptest.NewRecorder()
				router.ServeHTTP(rec, r)
				if rec.Code != 429 || original.reads != 0 {
					t.Fatal("media request was changed or consumed")
				}
				if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
					t.Fatal("media setup wrote a request log")
				}
			})
		}
	}
}
