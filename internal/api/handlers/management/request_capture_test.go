package management

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
	"github.com/tidwall/gjson"
)

func captureRouter(t *testing.T) (*Handler, *gin.Engine) {
	t.Helper()
	h, r := configFieldRouter(t, "port: 8317\n# preserve\nunknown-logging-option: 0\n", false)
	h.RegisterRequestCaptureRoutes(r.Group(configFieldPrefix, h.Middleware(), h.ConfigMutationMiddleware()))
	t.Cleanup(h.captures.Close)
	return h, r
}
func callCapture(t *testing.T, r *gin.Engine, key, method, path, body string, want int) gjson.Result {
	t.Helper()
	req := httptest.NewRequest(method, configFieldPrefix+"/request-captures"+path, strings.NewReader(body))
	req.RemoteAddr = "127.0.0.1:2001"
	req.Header.Set("Authorization", "Bearer fixture-manager")
	req.Header.Set(captureKeyHeader, key)
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != want || !gjson.ValidBytes(w.Body.Bytes()) {
		t.Fatalf("%s %s: got %d want %d; %s", method, path, w.Code, want, w.Body.String()[:min(w.Body.Len(), 220)])
	}
	if !strings.Contains(w.Header().Get("Cache-Control"), "no-store") || len(key) > 10 && strings.Contains(w.Body.String(), key) || strings.Contains(w.Body.String(), "fixture-private") {
		t.Fatal("private contents or cacheable capture data")
	}
	return gjson.ParseBytes(w.Body.Bytes())
}

func TestCaptureManagementOwnerAndLifetime(t *testing.T) {
	h, r := captureRouter(t)
	key := strings.Repeat("34", 32)
	other := strings.Repeat("75", 32)
	c := func(method, path, body string, want int) gjson.Result {
		return callCapture(t, r, key, method, path, body, want)
	}
	req := httptest.NewRequest(http.MethodGet, configFieldPrefix+"/request-captures/current", nil)
	req.RemoteAddr = "127.0.0.1:2101"
	req.Header.Set(captureKeyHeader, key)
	recorder := httptest.NewRecorder()
	r.ServeHTTP(recorder, req)
	if recorder.Code != 401 {
		t.Fatal("view key was treated as management authorization")
	}
	first := c("GET", "/current", "", 200)
	if first.Get("limits.max_memory_mib").Int() != 1024 || first.Get("session").Type != gjson.Null || !first.Get("allowed").Bool() {
		t.Fatal(first)
	}
	callCapture(t, r, "", "POST", "", "{}", 403)
	for _, body := range []string{`{"unknown":true}`, `{"mode":"next"}{}`, `{"filters":{"key_refs":["plain"]}}`, `{"mode":"next","limits":{"records":101}}`, strings.Repeat(" ", 65536) + "{}"} {
		c("POST", "", body, 400)
	}
	const start = `{"mode":"continuous","parts":["client.request.body","client.request.headers","client.response.body"]}`
	resp := c("POST", "", start, 200)
	id := resp.Get("session.id").String()
	if id == "" || !resp.Get("session.owned").Bool() || first.Get("instance_id").Str != resp.Get("instance_id").Str {
		t.Fatal("bad session")
	}
	if same := c("POST", "", start, 200); same.Get("session.id").Str != id || same.Get("session.expires_at").Str != resp.Get("session.expires_at").Str {
		t.Fatal("retry created or extended the session")
	}
	c("POST", "", "{}", 409)
	callCapture(t, r, other, "POST", "", start, 409)
	base := "/" + id
	list := base + "/records"
	public := callCapture(t, r, other, "GET", "/current", "", 200)
	if public.Get("session.owned").Bool() {
		t.Fatal("wrong owner")
	}
	capture := h.captures.Active().Begin(requestcapture.Seed{RequestID: "abcdef12", Path: "/v1/responses", Method: "POST", Model: "test"})
	payload := []byte(`{"input":"` + strings.Repeat("世界", 24000) + `","api_key":"fixture-private"}`)
	header := http.Header{"Content-Type": {"application/json"}, "Authorization": {"Bearer fixture-private"}}
	capture.ClientRequest(header, payload)
	capture.ClientStart(header, 200)
	capture.ClientWrite([]byte(`{"answer":true}`))
	capture.Finish(200, "")
	for until := time.Now().Add(time.Second * 5); ; {
		view := c("GET", list+"?request_id=abcdef12&limit=1", "", 200)
		if view.Get("total").Int() != 1 || view.Get("items.0.request_id").Str != "abcdef12" || strings.Contains(view.Raw, "世界") {
			t.Fatal("unexpected list contents")
		}
		if !view.Get("items.0.processing").Bool() {
			break
		}
		if time.Now().After(until) {
			t.Fatal("capture did not settle")
		}
		time.Sleep(time.Millisecond)
	}
	for _, p := range []string{list, list + "/1", list + "/1/parts/2", list + "/1/export", base + "/events"} {
		callCapture(t, r, other, "GET", p, "", 403)
	}
	callCapture(t, r, other, "POST", base+"/stop", "", 403)
	callCapture(t, r, other, "DELETE", list, "", 403)
	c("GET", list+"?offset=-1", "", 400)
	c("GET", list+"/1/parts/2?limit=2000000", "", 400)
	c("GET", list+"/1/parts/2?offset=11", "", 400)
	dir := c("GET", list+"/1", "", 200)
	if dir.Get("parts.#").Int() != 3 || strings.Contains(dir.Raw, "世界") {
		t.Fatal("detail must be metadata only")
	}
	var joined strings.Builder
	for pos := "0"; pos != ""; {
		page := c("GET", list+"/1/parts/2?offset="+pos+"&limit=16384", "", 200)
		joined.WriteString(page.Get("text").Str)
		pos = page.Get("next_offset").String()
	}
	download := c("GET", list+"/1/export", "", 200)
	if joined.String() != download.Get("content.2").Str || !gjson.Valid(joined.String()) || !strings.Contains(joined.String(), "世界") {
		t.Fatal("invalid exported body")
	}
	c("POST", base+"/stop", "", 200)
	if h.captures.Active() != nil {
		t.Fatal("capture is still running")
	}
	c("GET", list+"/1", "", 200)
	c("DELETE", list, "", 200)
	c("GET", list+"/1", "", 410)
	callCapture(t, r, other, "DELETE", base, "", 403)
	callCapture(t, r, other, "DELETE", base+"?confirm=destroy", "", 200)
	c("GET", list, "", 410)
}
func TestCaptureConfigPublicationAndFieldAPI(t *testing.T) {
	h, r := captureRouter(t)
	key := strings.Repeat("84", 32)
	started := callCapture(t, r, key, "POST", "", "{}", 200)
	id := started.Get("session.id").String()
	requireConfigFieldStatus(t, configFieldRequest(r, "PATCH", "/config", `{"debug":true,"request-error-log":false,"request-log-retention":{"days":10}}`), 200)
	if h.captures.Active() == nil {
		t.Fatal("unrelated change terminated a session")
	}
	requireConfigFieldStatus(t, configFieldRequest(r, "PATCH", "/config", `{"remote-management":{"request-capture":{"max-memory-mib":100,"max-in-flight":70}}}`), 200)
	if h.captures.Active() != nil {
		t.Fatal("old policy was not revoked")
	}
	callCapture(t, r, key, "GET", "/"+id+"/records", "", 410)
	callCapture(t, r, key, "POST", "", `{"limits":{"memory_mib":101}}`, 400)
	callCapture(t, r, key, "POST", "", "{}", 200)
	requireConfigFieldStatus(t, configFieldRequest(r, "PUT", "/config/remote-management/request-capture/allowed", "false"), 200)
	callCapture(t, r, key, "POST", "", "{}", 403)
	configReply := configFieldRequest(r, "GET", "/config", "")
	data := gjson.ParseBytes(configReply.Body.Bytes())
	if !data.Get("request-capture-supported").Bool() || data.Get("remote-management.request-capture.allowed").Bool() || data.Get("request-error-log").Bool() || data.Get("request-log-retention.days").Int() != 10 {
		t.Fatal("config mismatch")
	}
	raw, err := os.ReadFile(h.configFilePath)
	if err != nil || strings.Contains(string(raw), key) || strings.Contains(string(raw), id) || !strings.Contains(string(raw), "# preserve") {
		t.Fatal("unexpected configuration persistence")
	}
}

type summaryWriter struct {
	*httptest.ResponseRecorder
	once    sync.Once
	flushed chan struct{}
}

func (w *summaryWriter) Flush() {
	w.ResponseRecorder.Flush()
	w.once.Do(func() { close(w.flushed) })
}
func TestCaptureSSEDoesNotStreamContent(t *testing.T) {
	h, r := captureRouter(t)
	key := strings.Repeat("12", 32)
	session := callCapture(t, r, key, "POST", "", `{"parts":["client.request.body"]}`, 200)
	id := session.Get("session.id").Str
	record := h.captures.Active().Begin(requestcapture.Seed{RequestID: "abcdabcd", Method: "POST", Model: "model"})
	record.ClientRequest(http.Header{"Content-Type": {"application/json"}}, []byte(`{"input":"fixture-private"}`))
	record.Finish(200, "")
	w := &summaryWriter{ResponseRecorder: httptest.NewRecorder(), flushed: make(chan struct{})}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	req := httptest.NewRequestWithContext(ctx, "GET", configFieldPrefix+"/request-captures/"+id+"/events", nil)
	req.RemoteAddr = "127.0.0.1:2302"
	req.Header.Set(captureKeyHeader, key)
	req.Header.Set("Authorization", "Bearer fixture-manager")
	done := make(chan struct{})
	go func() { defer close(done); r.ServeHTTP(w, req) }()
	select {
	case <-w.flushed:
	case <-time.After(3 * time.Second):
		t.Fatal("no metadata stream")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("subscription did not close")
	}
	data, _ := io.ReadAll(w.Body)
	if !strings.HasPrefix(string(data), "event: records\ndata: ") || !strings.Contains(string(data), "abcdabcd") || strings.Contains(string(data), "fixture-private") || strings.Contains(string(data), key) {
		t.Fatal("invalid event stream")
	}
	var msg struct {
		Items []requestcapture.Summary `json:"items"`
	}
	if json.Unmarshal([]byte(strings.TrimSpace(strings.SplitN(string(data), "\n", 3)[1][6:])), &msg) != nil || len(msg.Items) != 1 {
		t.Fatal("invalid summary")
	}
}

func TestCapturePendingAccessPathSurvivesReload(t *testing.T) {
	h := new(Handler)
	defer h.captures.Close()
	cfg := new(config.Config)
	h.publishCaptureAwareConfig(cfg)
	key := strings.Repeat("ab", 32)
	if _, err := h.captures.Start(key, requestcapture.Options{}, cfg.RemoteManagement.RequestCapture); err != nil {
		t.Fatal(err)
	}
	pending := *cfg
	pending.RemoteManagement.AccessPath = "/pending"
	h.publishCaptureAwareConfig(&pending)
	h.publishCaptureAwareConfig(cfg)
	if h.captures.Active() == nil {
		t.Fatal("pending access path cleared active capture")
	}
	secret := *cfg
	secret.RemoteManagement.SecretKey = "new-test-config"
	h.publishCaptureAwareConfig(&secret)
	if _, info := h.captures.Current(key); info != nil {
		t.Fatal("auth change kept old capture")
	}
}
