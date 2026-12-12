package middleware

import (
	"bufio"
	"compress/gzip"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/klauspost/compress/zstd"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func decodedResponse(t *testing.T, encoding string, body io.Reader) io.Reader {
	t.Helper()
	switch encoding {
	case "gzip":
		r, err := gzip.NewReader(body)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = r.Close() })
		return r
	case "zstd":
		r, err := zstd.NewReader(body, zstd.WithDecoderConcurrency(1))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(r.Close)
		return r
	}
	return body
}

func TestResponseCompression(t *testing.T) {
	for _, tc := range []struct {
		name, accept, want string
		size               int
	}{
		{"off", "gzip", "", 2100}, {"identity", "", "", 2100}, {"small", "gzip", "", 1023},
		{"threshold", "gzip", "gzip", 1024}, {"split", "gzip;q=.8, zstd;q=0.8", "zstd", 1100},
		{"wildcard", "*;q=.9,zstd;q=0", "gzip", 1100}, {"forbidden", "gzip;q=0,zstd;q=NaN", "", 1100},
		{"prefer-plain", "gzip;q=.8,identity", "", 1100}, {"no-identity", "gzip, identity;q=0", "gzip", 14},
		{"existing", "gzip", "br", 1100}, {"partial", "gzip", "", 1100}, {"no-transform", "gzip", "", 1100},
		{"upgrade", "zstd", "", 1100}, {"binary", "gzip", "", 1100}, {"saturated", "gzip", "", 1100},
	} {
		t.Run(tc.name, func(t *testing.T) {
			router := gin.New()
			cfg := config.ResponseCompressionConfig{Enabled: tc.name != "off"}
			router.Use(func(c *gin.Context) { CompressResponse(c, cfg) })
			body := strings.Repeat("a", tc.size)
			router.GET("/", func(c *gin.Context) {
				c.Header("Vary", "Origin")
				c.Header("Content-Type", "application/json")
				c.Header("Content-Length", strconv.Itoa(len(body)))
				switch tc.name {
				case "existing":
					c.Header("Content-Encoding", "br")
				case "partial":
					c.Status(206)
				case "binary":
					c.Header("Content-Type", "image/png")
				case "no-transform":
					c.Header("Cache-Control", "private, no-transform")
				}
				_, _ = c.Writer.WriteString(body[:7])
				if !c.Writer.Written() || c.Writer.Size() != 7 {
					t.Error("lost logical write")
				}
				_, _ = c.Writer.Write([]byte(body[7:]))
			})
			req := httptest.NewRequest("GET", "/", nil)
			req.Header.Set("Accept-Encoding", tc.accept)
			if tc.name == "upgrade" {
				req.Header.Set("Upgrade", "websocket")
			}
			if tc.name == "saturated" {
				for range cap(encoderSlots) {
					encoderSlots <- struct{}{}
				}
				defer func() {
					for range cap(encoderSlots) {
						<-encoderSlots
					}
				}()
			}
			w := httptest.NewRecorder()
			router.ServeHTTP(w, req)
			h := w.Result().Header
			if got := h.Get("Content-Encoding"); got != tc.want {
				t.Fatalf("encoding %q want %q", got, tc.want)
			}
			if !headerToken(h, "Vary", "Origin") || (tc.name != "off" && tc.name != "upgrade" && !headerToken(h, "Vary", "Accept-Encoding")) {
				t.Fatalf("vary %v", h.Values("Vary"))
			}
			if (tc.want == "gzip" || tc.want == "zstd") && h.Get("Content-Length") != "" {
				t.Fatal("stale content length")
			}
			b, err := io.ReadAll(decodedResponse(t, tc.want, w.Body))
			if err != nil || string(b) != body {
				t.Fatalf("round trip: %d bytes, %v", len(b), err)
			}
		})
	}
}

func TestResponseCompressionSSEFlush(t *testing.T) {
	for _, encoding := range []string{"gzip", "zstd"} {
		t.Run(encoding, func(t *testing.T) {
			router := gin.New()
			router.Use(func(c *gin.Context) { CompressResponse(c, config.ResponseCompressionConfig{Enabled: true}) })
			next := make(chan struct{}, 1)
			router.GET("/", func(c *gin.Context) {
				c.Header("Content-Type", "text/event-stream; charset=utf-8")
				_, _ = c.Writer.WriteString(": ping\n\n")
				c.Writer.Flush()
				select {
				case <-next:
				case <-c.Request.Context().Done():
					return
				}
				_, _ = c.Writer.WriteString("data: done\n\n")
			})
			server := httptest.NewServer(router)
			defer server.Close()
			req, _ := http.NewRequest("GET", server.URL, nil)
			req.Header.Set("Accept-Encoding", encoding)
			client := server.Client()
			client.Timeout = 3 * time.Second
			resp, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = resp.Body.Close() }()
			if resp.Header.Get("Content-Encoding") != encoding {
				t.Fatal("missing SSE encoding")
			}
			reader := bufio.NewReader(decodedResponse(t, encoding, resp.Body))
			if line, err := reader.ReadString('\n'); err != nil || line != ": ping\n" {
				t.Fatalf("heartbeat not flushed: %q, %v", line, err)
			}
			next <- struct{}{}
			if tail, err := io.ReadAll(reader); err != nil || string(tail) != "\ndata: done\n\n" {
				t.Fatalf("bad tail: %q %v", tail, err)
			}
		})
	}
}

func TestResponseCompressionPanicDiscardsPrefix(t *testing.T) {
	router := gin.New()
	router.Use(gin.CustomRecoveryWithWriter(io.Discard, func(c *gin.Context, _ any) { c.String(500, "recovered") }))
	router.Use(func(c *gin.Context) { CompressResponse(c, config.ResponseCompressionConfig{Enabled: true}) })
	router.GET("/", func(c *gin.Context) { c.String(200, "partial"); panic("fixture") })
	req := httptest.NewRequest("GET", "/", nil)
	req.Header.Set("Accept-Encoding", "gzip")
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	if w.Code != 500 || w.Body.String() != "recovered" {
		t.Fatalf("panic response %d %q", w.Code, w.Body)
	}
}

func BenchmarkResponseCompressionDisabled(b *testing.B) {
	for _, wrapped := range []bool{false, true} {
		name := "baseline"
		if wrapped {
			name = "disabled"
		}
		b.Run(name, func(b *testing.B) {
			router := gin.New()
			if wrapped {
				router.Use(func(c *gin.Context) { CompressResponse(c, config.ResponseCompressionConfig{}) })
			}
			router.GET("/", func(c *gin.Context) { c.Status(204) })
			req := httptest.NewRequest("GET", "/", nil)
			w := httptest.NewRecorder()
			b.ReportAllocs()
			for b.Loop() {
				router.ServeHTTP(w, req)
			}
		})
	}
}
