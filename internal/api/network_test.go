package api

import (
	"bytes"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/klauspost/compress/zstd"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestNetworkTrustAndRequestLimits(t *testing.T) {
	s := newTestServerWithConfig(t, func(cfg *config.Config) { cfg.TrustedProxies = []string{"192.0.2.0/24"}; cfg.MaxRequestBodyBytes = 64 })
	s.engine.POST("/fixture", func(c *gin.Context) {
		data, err := io.ReadAll(c.Request.Body)
		if err != nil {
			t.Error(err)
		}
		c.String(200, c.ClientIP()+string(data))
	})
	send := func(peer string, n int, unknown bool) *httptest.ResponseRecorder {
		req := httptest.NewRequest("POST", "/fixture", strings.NewReader(strings.Repeat(".", n)))
		req.RemoteAddr = peer + ":1234"
		req.Header.Set("X-Forwarded-For", "127.0.0.1, 198.51.100.12, 192.0.2.2")
		if unknown {
			req.ContentLength = -1
			req.TransferEncoding = []string{"chunked"}
		}
		rr := httptest.NewRecorder()
		s.server.Handler.ServeHTTP(rr, req)
		return rr
	}
	for _, unknown := range []bool{false, true} {
		if rr := send("192.0.2.3", 64, unknown); rr.Body.String() != "198.51.100.12"+strings.Repeat(".", 64) {
			t.Fatalf("trusted peer: %s", rr.Body)
		}
		if rr := send("203.0.113.7", 64, unknown); rr.Body.String() != "203.0.113.7"+strings.Repeat(".", 64) {
			t.Fatalf("untrusted peer: %s", rr.Body)
		}
		if rr := send("192.0.2.3", 65, unknown); rr.Code != 413 {
			t.Fatalf("oversize: %d", rr.Code)
		}
	}
	encoder, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	defer encoder.Close()
	req := httptest.NewRequest("POST", "/v1/responses", bytes.NewReader(encoder.EncodeAll(bytes.Repeat([]byte("a"), 500), nil)))
	req.Header.Set("Content-Encoding", "zstd")
	req.Header.Set("Authorization", "Bearer test-key")
	rec := httptest.NewRecorder()
	s.engine.ServeHTTP(rec, req)
	if rec.Code != 413 {
		t.Fatalf("decoded limit: %d", rec.Code)
	}
	cfg, err := config.Clone(s.currentConfig())
	if err != nil {
		t.Fatal(err)
	}
	cfg.TrustedProxies = nil
	cfg.MaxRequestBodyBytes = 0
	cfg.ResponseCompression.Enabled = true
	cfg.ResponseCompression.MinBytes = new(int)
	if err := s.UpdateClients(cfg); err != nil {
		t.Fatal(err)
	}
	if rr := send("192.0.2.3", 70, true); rr.Code != 200 || !strings.HasPrefix(rr.Body.String(), "198.51.100.12") {
		t.Fatalf("reload: %d %s", rr.Code, rr.Body)
	}
	req = httptest.NewRequest("GET", "/", nil)
	req.Header.Set("Accept-Encoding", "gzip")
	rec = httptest.NewRecorder()
	s.engine.ServeHTTP(rec, req)
	if rec.Header().Get("Content-Encoding") != "gzip" {
		t.Fatal("compression not reloaded")
	}
}

func TestNetworkTrustDefaults(t *testing.T) {
	s := newTestServer(t)
	s.engine.GET("/peer", func(c *gin.Context) { c.String(200, c.ClientIP()) })
	req := httptest.NewRequest("GET", "/peer", nil)
	req.RemoteAddr = "203.0.113.1:80"
	req.Header.Set("X-Real-IP", "127.0.0.1")
	rec := httptest.NewRecorder()
	s.engine.ServeHTTP(rec, req)
	if rec.Body.String() != "203.0.113.1" {
		t.Fatalf("spoofed peer %s", rec.Body)
	}
}

func TestNetworkHTTPDrain(t *testing.T) {
	for _, forced := range []bool{false, true} {
		entered, done := make(chan struct{}), make(chan struct{})
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer close(done)
			close(entered)
			if forced {
				<-r.Context().Done()
				return
			}
			time.Sleep(50 * time.Millisecond)
			_, _ = io.WriteString(w, "finished")
		}))
		s := &Server{server: ts.Config, cfg: &config.Config{ShutdownTimeoutSeconds: 1}}
		result := make(chan string, 1)
		go func() {
			resp, err := ts.Client().Get(ts.URL)
			if err != nil {
				result <- ""
				return
			}
			data, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			result <- string(data)
		}()
		<-entered
		start := time.Now()
		if err := s.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
		select {
		case <-done:
		case <-time.After(time.Second):
			ts.CloseClientConnections()
			t.Fatal("handler remained active")
		}
		if elapsed := time.Since(start); forced && (elapsed < 900*time.Millisecond || elapsed > 3*time.Second) {
			t.Errorf("forced close after %v", elapsed)
		}
		if got := <-result; (got == "finished") == forced {
			t.Fatalf("forced=%v reply=%q", forced, got)
		}
		ts.Close()
	}
}

func TestManagementClientIPUsesActiveTrustOnly(t *testing.T) {
	t.Setenv("MANAGEMENT_PASSWORD", "network-test")
	s := newTestServerWithConfig(t, func(cfg *config.Config) {
		cfg.TrustedProxies = []string{"192.0.2.8", "2001:db8:42::/48"}
		cfg.RemoteManagement.AllowRemote = true
	})
	const path = "/v0/management/network/client-ip"
	probe := func(peer, xff, real string, admin bool) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.RemoteAddr = net.JoinHostPort(peer, "8317")
		if admin {
			req.Header.Set("Authorization", "Bearer network-test")
		}
		if xff != "" {
			req.Header.Set("X-Forwarded-For", xff)
		}
		if real != "" {
			req.Header.Set("X-Real-IP", real)
		}
		w := httptest.NewRecorder()
		s.engine.ServeHTTP(w, req)
		return w
	}
	if w := probe("192.0.2.5", "", "", false); (w.Code != 401 && w.Code != 403) || strings.Contains(w.Body.String(), "peer_ip") {
		t.Fatal("peer information requires management access")
	}
	check := func(peer, xff, real, wantIP string, listed, restart bool) {
		t.Helper()
		w := probe(peer, xff, real, true)
		var result map[string]any
		if w.Code != 200 || w.Header().Get("Cache-Control") != "private, no-store" || json.Unmarshal(w.Body.Bytes(), &result) != nil || len(result) != 6 || result["peer_ip"] != peer || result["client_ip"] != wantIP || result["peer_listed"] != listed || result["restart_required"] != restart || result["has_forwarded_for"] != (xff != "") || result["has_real_ip"] != (real != "") || strings.Contains(w.Body.String(), "redacted") || strings.Contains(w.Body.String(), "network-test") {
			t.Fatalf("unexpected inbound request summary: %d %s", w.Code, w.Body.String())
		}
	}
	check("192.0.2.9", "redacted", "", "192.0.2.9", false, false)
	check("192.0.2.8", "", "", "192.0.2.8", true, false)
	check("192.0.2.8", "198.51.100.2", "", "198.51.100.2", true, false)
	check("2001:db8:42::9", "", "198.51.100.2", "198.51.100.2", true, false)
	next, err := config.Clone(s.currentConfig())
	if err != nil {
		t.Fatal(err)
	}
	next.TrustedProxies = []string{"192.0.2.9"}
	if err = s.UpdateClients(next); err != nil {
		t.Fatal(err)
	}
	check("192.0.2.8", "198.51.100.2", "", "198.51.100.2", true, true)
	check("192.0.2.9", "198.51.100.2", "", "192.0.2.9", false, true)
}
