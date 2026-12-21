package management

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

const configFieldPrefix = "/hidden/v0/management"
const configFieldTail = "--- # archive\r\n  # indentation\r\nrequest-retry: not-runtime\r\n--- [false, 0, 9007199254740993]"

func configFieldRouter(t *testing.T, body string, solver bool) (*Handler, *gin.Engine) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "fixture.yaml")
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	h := &Handler{settings: configurationStore{draft: cfg, path: path}, access: managementAccess{envSecret: "fixture-manager", failed: map[string]*attemptInfo{}}, sentinelOnly: solver}
	if err = h.publishConfigSnapshot(cfg); err != nil {
		t.Fatal(err)
	}
	r := gin.New()
	group := r.Group(configFieldPrefix, h.Middleware(), h.ConfigMutationMiddleware())
	group.GET("/config", h.GetConfig)
	group.PATCH("/config", h.ConfigField)
	group.GET("/config.yaml", h.GetConfigYAML)
	group.PUT("/config.yaml", h.PutConfigYAML)
	group.PATCH("/request-retry", h.Settings().PutRequestRetry)
	for _, method := range []string{"GET", "PUT", "PATCH", "DELETE"} {
		group.Handle(method, "/config/*path", h.ConfigField)
	}
	return h, r
}

func configFieldRequest(r http.Handler, method, path, body string, tags ...string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, configFieldPrefix+path, strings.NewReader(body))
	req.RemoteAddr = "127.0.0.1:9001"
	req.Header.Set("Authorization", "Bearer fixture-manager")
	for _, tag := range tags {
		req.Header.Add("If-Match", tag)
	}
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

func requireConfigFieldStatus(t *testing.T, w *httptest.ResponseRecorder, status int) {
	t.Helper()
	if w.Code != status {
		t.Fatalf("status %d, want %d: %s", w.Code, status, w.Body)
	}
	if status < 400 {
		if w.Header().Get("ETag") == "" {
			t.Fatal("missing strong ETag")
		}
		return
	}
	var result struct {
		Code      string `json:"code"`
		Message   string `json:"message"`
		Error     string `json:"error"`
		Retryable *bool  `json:"retryable"`
	}
	if json.Unmarshal(w.Body.Bytes(), &result) != nil || result.Code == "" || result.Message == "" || result.Error == "" || result.Retryable == nil || strings.Contains(w.Body.String(), "sensitive-fixture") {
		t.Fatalf("unsafe or incomplete error: %s", w.Body)
	}
}

func TestConfigFieldFlatMappingAndLifecycle(t *testing.T) {
	const first = "# top\ndebug: true # debug comment\nrequest-retry: 7\nfuture: {number: 9007199254740993}\nrouting:\n  strategy: 'random' # strategy comment\n  session-affinity: true\n  future-option: keep\nusage-pricing:\n  models:\n    example.v2:\n      input-per-million: 1\n      output-per-million: 2\n"
	h, r := configFieldRouter(t, first+configFieldTail, false)
	tag := config.SourceETag([]byte(first + configFieldTail))
	get := func(path, want string) {
		t.Helper()
		w := configFieldRequest(r, "GET", "/config/"+path, "")
		requireConfigFieldStatus(t, w, 200)
		var reply struct {
			Path  string          `json:"path"`
			Value json.RawMessage `json:"value"`
		}
		if json.Unmarshal(w.Body.Bytes(), &reply) != nil || reply.Path != path || string(reply.Value) != want || w.Header().Get("Cache-Control") != "no-store" || w.Header().Get("ETag") != tag {
			t.Fatalf("read %s returned %s, want %s", path, w.Body, want)
		}
	}
	write := func(method, path, body string) string {
		t.Helper()
		w := configFieldRequest(r, method, path, body, tag)
		requireConfigFieldStatus(t, w, 200)
		disk, err := config.ReadConfigFile(h.settings.path)
		if err != nil {
			t.Fatal(err)
		}
		tag = config.SourceETag(disk)
		if tag != w.Header().Get("ETag") || h.currentConfig().SourceETag != tag || h.settings.draft.SourceETag != tag || !bytes.HasSuffix(disk, []byte(configFieldTail)) || !bytes.Contains(disk, []byte("9007199254740993")) || !bytes.Contains(disk, []byte("# top")) {
			t.Fatalf("changed outside target or stale ETag: %s", disk)
		}
		return string(disk)
	}
	get("debug", "true")
	get("routing", `{"session-affinity":true,"strategy":"random"}`)
	get("usage-pricing/models/example.v2/input-per-million", "1")
	if w := configFieldRequest(r, "GET", "/config", ""); w.Code != 200 || !strings.Contains(w.Body.String(), `"runtime-role":"proxy"`) || w.Header().Get("ETag") != tag {
		t.Fatal("legacy GET /config changed")
	}
	text := write("PATCH", "/config", `{"debug":false,"routing":{"strategy":"fill-first","per-auth-request-limit":0},"max-request-body-bytes":9007199254740993}`)
	for _, preserved := range []string{"debug: false # debug comment", "'fill-first' # strategy comment", "session-affinity: true", "future-option: keep", "per-auth-request-limit: 0", "max-request-body-bytes: 9007199254740993"} {
		if !strings.Contains(text, preserved) {
			t.Fatalf("missing %s in %s", preserved, text)
		}
	}
	if strings.Contains(text, "error-logs-max-files") || h.currentConfig().Debug || h.currentConfig().MaxRequestBodyBytes != 9007199254740993 {
		t.Fatal("defaults materialized or precision lost")
	}
	get("max-request-body-bytes", "9007199254740993")
	write("PATCH", "/config/usage-pricing/models/example.v2", `{"input-per-million":0}`)
	get("usage-pricing/models/example.v2", `{"input-per-million":0,"output-per-million":2}`)
	write("PUT", "/config/usage-pricing/models/example.v2", `{"cached-input-per-million":3}`)
	get("usage-pricing/models/example.v2", `{"cached-input-per-million":3}`)
	write("PATCH", "/config/routing", `{"priority-overrides":[{"priority":0,"per-auth-request-limit":0}],"session-affinity":false}`)
	get("routing/priority-overrides", `[{"per-auth-request-limit":0,"priority":0}]`)
	write("PATCH", "/config/routing/priority-overrides", `[]`)
	get("routing/priority-overrides", "[]")
	write("PUT", "/config/model-level-cooling/example", "false")
	get("model-level-cooling/example", "false")
	write("PUT", "/config/error-logs-max-files", "0")
	if h.currentConfig().ErrorLogsMaxFiles != 0 {
		t.Fatal("explicit zero lost")
	}
	write("DELETE", "/config/error-logs-max-files", "")
	if h.currentConfig().ErrorLogsMaxFiles != 10 {
		t.Fatal("DELETE did not restore initial default")
	}
	requireConfigFieldStatus(t, configFieldRequest(r, "GET", "/config/error-logs-max-files", ""), 404)
	requireConfigFieldStatus(t, configFieldRequest(r, "DELETE", "/config/error-logs-max-files", ""), 404)
	write("PATCH", "/request-retry", `{"value":0}`)
	get("request-retry", "0")
}

func TestConfigFieldScopeAndValidation(t *testing.T) {
	const source = "debug: true\nproxy-url: 'http://user:sensitive-fixture@proxy.invalid:1234'\nremote-management:\n  access-path: sensitive-fixture\n  live-logs: {enabled: true}\n  diagnostics: {detail-level: safe}\napi-keys: [sensitive-fixture]\nfuture: sensitive-fixture\nrouting:\n  priority-overrides: [{priority: 1, strategy: random}]\n  unknown: sensitive-fixture\ncodex:\n  live-media-relay:\n    ice-servers:\n      - urls: ['turn:example.invalid:3478']\n        username: sensitive-fixture\n        credential: sensitive-fixture\n"
	h, r := configFieldRouter(t, source, false)
	for _, path := range []string{"proxy-url", "remote-management", "codex", "codex/live-media-relay/ice-servers", "routing"} {
		w := configFieldRequest(r, "GET", "/config/"+path, "")
		requireConfigFieldStatus(t, w, 200)
		if strings.Contains(w.Body.String(), "sensitive-fixture") || path == "proxy-url" && !strings.Contains(w.Body.String(), "********") {
			t.Fatalf("unsafe read: %s", w.Body)
		}
	}
	for _, tc := range []struct {
		method, path, body string
		want               int
	}{
		{"PATCH", "/config", `[]`, 400},
		{"PATCH", "/config", `null`, 400},
		{"PATCH", "/config/", `{}`, 400},
		{"DELETE", "/config/", "", 400},
		{"GET", "/config/routing//strategy", "", 400},
		{"GET", "/config/routing/", "", 400},
		{"GET", "/config/%2e%2e/debug", "", 400},
		{"GET", "/config/./debug", "", 400},
		{"GET", "/config/routing%2Fstrategy", "", 400},
		{"GET", "/config/routing%252fstrategy", "", 400},
		{"GET", "/config/routing%5Cstrategy", "", 400},
		{"GET", "/config/debug%00", "", 400},
		{"GET", "/config/debug%20", "", 400},
		{"GET", "/config/routing/priority-overrides/0/strategy", "", 400},
		{"PUT", "/config/routing/priority-overrides/0", `{}`, 400},
		{"DELETE", "/config/routing/priority-overrides/0", "", 400},
		{"GET", "/config/debug/nested", "", 400},
		{"GET", "/config/future", "", 404},
		{"PUT", "/config/Debug", "false", 404},
		{"PATCH", "/config", `{"routing":{"unknown":2}}`, 404},
		{"PATCH", "/config/routing", `{"priority-overrides":[{"priority":2,"bad":42}]}`, 404},
		{"GET", "/config/api-keys", "", 403},
		{"GET", "/config/remote-management/access-path", "", 403},
		{"GET", "/config/remote-management/secret-key", "", 403},
		{"GET", "/config/google-ultra/client-secret", "", 403},
		{"PATCH", "/config", `{"debug":false,"remote-management":{"secret-key":"sensitive-fixture"}}`, 403},
		{"PUT", "/config/remote-management", `{}`, 403},
		{"DELETE", "/config/remote-management", "", 403},
		{"PATCH", "/config", `{"api-keys":[]}`, 403},
		{"PATCH", "/config", `{"codex-api-key":[{"credential-id":"forged"}]}`, 403},
		{"PATCH", "/config", `{"server-id":"forged"}`, 403},
		{"DELETE", "/config/runtime-role", "", 403},
		{"PUT", "/config/codex", `{}`, 403},
		{"DELETE", "/config/codex/live-media-relay", "", 403},
		{"PATCH", "/config/codex/live-media-relay", `{"ice-servers":[]}`, 403},
		{"PUT", "/config/proxy-url", `"http://********:********@proxy.invalid:1234"`, 422},
		{"PUT", "/config/debug", `{"value":false}`, 422},
		{"PATCH", "/config/debug", `"false"`, 422},
		{"PUT", "/config/debug", "", 400},
		{"PATCH", "/config/debug", "   ", 400},
		{"PATCH", "/config/oauth-excluded-models", `{"Gemini-CLI":["example"]}`, 403},
		{"PATCH", "/config/claude-header-defaults", `{"user-agent":"sensitive-fixture\r\n"}`, 422},
		{"PUT", "/config/debug", "null", 422},
		{"PUT", "/config/debug", "false true", 400},
		{"PUT", "/config/debug", "false\n---\ntrue", 400},
		{"PUT", "/config/debug", "\xff", 400},
		{"PATCH", "/config", `{"debug":false,"\u0064ebug":true}`, 400},
		{"PATCH", "/config/routing", `{"<<":{"strategy":"random"}}`, 400},
		{"PATCH", "/config/routing", `{"strategy":"sensitive-fixture"}`, 422},
		{"PATCH", "/config/routing", `{"strategy":"fill-first","fill-first-range":2,"fill-first-per-auth-rpm":3}`, 422},
		{"PATCH", "/config/routing/session-affinity-ttl", `"broken"`, 422},
		{"PATCH", "/config/request-retry", "-1", 422},
		{"PUT", "/config/max-request-body-bytes", "9223372036854775808", 422},
		{"PUT", "/config/max-request-body-bytes", "100.5", 422},
		{"PUT", "/config/response-compression/min-bytes", "1048577", 422},
		{"PATCH", "/config/usage-pricing/models/example", `{"input-per-million":-1}`, 422},
		{"PATCH", "/config/codex-header-defaults", `{"user-agent":"sensitive-fixture\n"}`, 422},
		{"PATCH", "/config/codex", `{"base-url":"https://sensitive-fixture@example.invalid"}`, 422},
	} {
		t.Run(tc.method+tc.path, func(t *testing.T) {
			w := configFieldRequest(r, tc.method, tc.path, tc.body)
			requireConfigFieldStatus(t, w, tc.want)
			disk, err := os.ReadFile(h.settings.path)
			if err != nil || string(disk) != source || !h.settings.draft.Debug || !h.currentConfig().Debug {
				t.Fatal("rejected request changed configuration")
			}
		})
	}
	req := httptest.NewRequest("GET", configFieldPrefix+"/config/debug", nil)
	req.RemoteAddr = "127.0.0.1:9100"
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != 401 || rec.Header().Get("ETag") != "" {
		t.Fatal("unauthenticated configuration access")
	}
}

func TestConfigFieldSolverOnlyScope(t *testing.T) {
	const source = "sentinel-solver:\n  enabled: true\n  api-keys: [sensitive-fixture]\n  queue-size: 10\nrequest-retry: 1\n"
	h, r := configFieldRouter(t, source+configFieldTail, true)
	for _, tc := range []struct {
		method, path, body string
		status             int
	}{
		{"GET", "/config/request-retry", "", 403},
		{"GET", "/config/sentinel-solver/api-keys", "", 403},
		{"PATCH", "/config", `{"sentinel-solver":{"queue-size":0},"debug":true}`, 403},
		{"DELETE", "/config/sentinel-solver", "", 403},
		{"PUT", "/config/sentinel-solver/enabled", "false", 422},
		{"PATCH", "/config/sentinel-solver", `{"queue-size":65537}`, 422},
		{"GET", "/config/sentinel-solver", "", 200},
		{"PATCH", "/config", `{"sentinel-solver":{"queue-size":0}}`, 200},
	} {
		w := configFieldRequest(r, tc.method, tc.path, tc.body)
		requireConfigFieldStatus(t, w, tc.status)
		if strings.Contains(w.Body.String(), "sensitive-fixture") {
			t.Fatal("solver key exposed")
		}
	}
	cfg := h.currentConfig()
	if cfg.RequestRetry != 1 || cfg.Debug || !cfg.SentinelSolver.Enabled || cfg.SentinelSolver.QueueSize == nil || *cfg.SentinelSolver.QueueSize != 0 || len(cfg.SentinelSolver.APIKeys) != 1 {
		t.Fatal("solver patch escaped its scope")
	}
}

func TestConfigFieldConditionalWritesAndRollback(t *testing.T) {
	source := "request-retry: 1 # version\n" + configFieldTail
	h, r := configFieldRouter(t, source, false)
	tag := config.SourceETag([]byte(source))
	for _, stale := range []string{"", "W/" + tag, `"other"`} {
		w := configFieldRequest(r, "PATCH", "/config/request-retry", "4", stale)
		requireConfigFieldStatus(t, w, 412)
		if w.Header().Get("ETag") != tag {
			t.Fatal("precondition did not return the current version")
		}
	}
	h.SetRuntimeConfigApplier(func(_ context.Context, cfg *config.Config) (config.RuntimeApplyResult, error) {
		if err := h.SetConfig(cfg); err != nil {
			return config.RuntimeApplyResult{}, err
		}
		if cfg.RequestRetry == 2 {
			return config.RuntimeApplyResult{}, errors.New("sensitive-fixture")
		}
		return config.RuntimeApplyResult{Applied: true, RestartRequired: true, RestartFields: []string{"example"}}, nil
	})
	w := configFieldRequest(r, "PATCH", "/config/request-retry", "2", tag)
	requireConfigFieldStatus(t, w, 500)
	disk, err := os.ReadFile(h.settings.path)
	if err != nil || string(disk) != source || h.currentConfig().RequestRetry != 1 || h.settings.draft.RequestRetry != 1 || h.currentConfig().SourceETag != tag {
		t.Fatal("runtime rollback lost the previous version")
	}
	w = configFieldRequest(r, "PUT", "/config/request-retry", "3", `"other,tag"`, tag)
	requireConfigFieldStatus(t, w, 200)
	if !strings.Contains(w.Body.String(), `"restart_fields":["example"]`) || !strings.Contains(w.Body.String(), `"restart_required":true`) {
		t.Fatal("missing restart information")
	}
	requireConfigFieldStatus(t, configFieldRequest(r, "DELETE", "/config/request-retry", "", tag), 412)
	newer := []byte("# external\nrequest-retry: 6\n" + configFieldTail)
	h.SetRuntimeConfigApplier(func(_ context.Context, cfg *config.Config) (config.RuntimeApplyResult, error) {
		if cfg.RequestRetry == 4 {
			if err := os.WriteFile(h.settings.path, newer, 0600); err != nil {
				t.Fatal(err)
			}
			return config.RuntimeApplyResult{}, errors.New("sensitive-fixture")
		}
		return config.RuntimeApplyResult{Applied: true}, nil
	})
	w = configFieldRequest(r, "PUT", "/config/request-retry", "4", "*")
	requireConfigFieldStatus(t, w, 500)
	if current, errRead := os.ReadFile(h.settings.path); errRead != nil || !bytes.Equal(current, newer) || h.currentConfig().RequestRetry != 3 || !strings.Contains(w.Body.String(), "rollback_failed") {
		t.Fatal("rollback overwrote another editor")
	}
}

func TestConfigFieldConcurrentWritersAndCanceledReader(t *testing.T) {
	source := "request-retry: 1\ndebug: false\n" + configFieldTail
	h, r := configFieldRouter(t, source, false)
	tag := config.SourceETag([]byte(source))
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	h.SetRuntimeConfigApplier(func(ctx context.Context, cfg *config.Config) (config.RuntimeApplyResult, error) {
		once.Do(func() { close(entered); <-release })
		return config.RuntimeApplyResult{Applied: true}, h.SetConfig(cfg)
	})
	results := make(chan *httptest.ResponseRecorder, 3)
	go func() { results <- configFieldRequest(r, "PATCH", "/config", `{"request-retry":2}`, tag) }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("root patch deadlocked")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequest("GET", configFieldPrefix+"/config/debug", nil).WithContext(ctx)
	req.RemoteAddr = "127.0.0.1:1000"
	req.Header.Set("X-Management-Key", "fixture-manager")
	reader := httptest.NewRecorder()
	r.ServeHTTP(reader, req)
	close(release)
	requireConfigFieldStatus(t, reader, 408)
	go func() { results <- configFieldRequest(r, "DELETE", "/config/debug", "", tag) }()
	go func() { results <- configFieldRequest(r, "PATCH", "/request-retry", `{"value":3}`, tag) }()
	counts := map[int]int{}
	for range 3 {
		select {
		case w := <-results:
			counts[w.Code]++
			if w.Header().Get("ETag") == tag {
				t.Fatal("stale version after concurrent update")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("management write deadlocked")
		}
	}
	if counts[200] != 1 || counts[412] != 2 || h.currentConfig().RequestRetry != 2 {
		t.Fatalf("unexpected write outcomes %v", counts)
	}
	for i := 0; i < 6; i++ {
		go func() {
			results <- configFieldRequest(r, "PUT", fmt.Sprintf("/config/model-level-cooling/p%d", i), "true")
		}()
	}
	for range 6 {
		requireConfigFieldStatus(t, <-results, 200)
	}
	cfg, err := config.LoadConfig(h.settings.path)
	if err != nil || len(cfg.ModelLevelCooling) != 6 || !bytes.Equal([]byte(cfg.SourceETag), []byte(h.currentConfig().SourceETag)) {
		t.Fatal("unconditional updates were lost")
	}
}

func TestConfigFieldYAMLStreamReplacementsAndSpecializedWrites(t *testing.T) {
	h, r := configFieldRouter(t, "debug: true\n---\nold: document\n", false)
	original := h.currentConfig().SourceETag
	for _, bad := range []string{"debug: false\n---\nx: [", "debug: &flag false\n---\nx: *flag\n", "debug: false\n---\n---\nx: 1\nx: 2\n", "---\n---\nfoo: 1\n", "[]", ""} {
		w := configFieldRequest(r, "PUT", "/config.yaml", bad, original)
		requireConfigFieldStatus(t, w, 400)
		if !h.currentConfig().Debug || h.currentConfig().SourceETag != original {
			t.Fatal("invalid YAML changed runtime")
		}
	}
	body := "# submitted\nrequest-retry: 2\nfuture: |\n  # keep\n  ---\n" + configFieldTail
	w := configFieldRequest(r, "PUT", "/config.yaml", body, original)
	requireConfigFieldStatus(t, w, 200)
	raw := configFieldRequest(r, "GET", "/config.yaml", "")
	if raw.Body.String() != body || raw.Header().Get("ETag") != w.Header().Get("ETag") {
		t.Fatal("YAML upload changed submitted stream")
	}
	credentialYAML := "codex-api-key:\n  - api-key: synthetic\n    base-url: https://example.invalid\n    future-option: keep\nremote-management:\n  secret-key: fixture-password\n# retain zero\nrequest-retry: 0\n" + configFieldTail
	w = configFieldRequest(r, "PUT", "/config.yaml", credentialYAML, w.Header().Get("ETag"))
	requireConfigFieldStatus(t, w, 200)
	id := h.currentConfig().CodexKey[0].CredentialID
	if id == "" {
		t.Fatal("missing synthesized credential identity")
	}
	for _, op := range [][3]string{{"PATCH", "/config/debug", "false"}, {"PATCH", "/request-retry", `{"value":3}`}, {"DELETE", "/config/request-retry", ""}} {
		w = configFieldRequest(r, op[0], op[1], op[2], w.Header().Get("ETag"))
		requireConfigFieldStatus(t, w, 200)
		raw = configFieldRequest(r, "GET", "/config.yaml", "")
		if strings.Contains(raw.Body.String(), "fixture-password") || !strings.HasSuffix(raw.Body.String(), configFieldTail) || !strings.Contains(raw.Body.String(), "future-option: keep") || h.currentConfig().CodexKey[0].CredentialID != id || w.Header().Get("ETag") != config.SourceETag(raw.Body.Bytes()) {
			t.Fatal("credential preparation changed metadata, left plaintext or lost a document")
		}
	}
}

func TestConfigFieldSpecializedWritesPreserveUnrelatedSettings(t *testing.T) {
	const first = "request-retry: &rounds 3 # keep\nfuture: {rounds: *rounds, n: 18446744073709551615}\nbase: &base {strategy: random, future: keep}\nrouting: *base\n"
	h, r := configFieldRouter(t, first+configFieldTail, false)
	w := configFieldRequest(r, "PATCH", "/request-retry", `{"value":0}`)
	requireConfigFieldStatus(t, w, 200)
	got, err := os.ReadFile(h.settings.path)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"&rounds 0 # keep", "rounds: 3", "18446744073709551615", "routing: *base", "&base", configFieldTail} {
		if !bytes.Contains(got, []byte(want)) {
			t.Fatalf("missing %s after scalar edit:\n%s", want, got)
		}
	}
	if bytes.Contains(got, []byte("error-logs-max-files")) || bytes.Contains(got, []byte("proxy-health-check")) {
		t.Fatal("unrelated defaults materialized")
	}
}

func TestConfigFieldExternalPublicationDuringApply(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprint(fail), func(t *testing.T) {
			source := "request-retry: 1\n" + configFieldTail
			h, r := configFieldRouter(t, source, false)
			external := []byte("request-retry: 6\n" + configFieldTail)
			calls := 0
			h.SetRuntimeConfigApplier(func(_ context.Context, candidate *config.Config) (config.RuntimeApplyResult, error) {
				calls++
				if err := os.WriteFile(h.settings.path, external, 0600); err != nil {
					t.Fatal(err)
				}
				fresh, err := config.LoadConfig(h.settings.path)
				if err != nil {
					t.Fatal(err)
				}
				if err = h.SetConfig(fresh); err != nil {
					t.Fatal(err)
				}
				if fail {
					return config.RuntimeApplyResult{}, errors.New("sensitive-fixture")
				}
				return config.RuntimeApplyResult{Applied: true}, nil
			})
			w := configFieldRequest(r, "PATCH", "/config/request-retry", "4")
			want := 409
			if fail {
				want = 500
			}
			requireConfigFieldStatus(t, w, want)
			data, err := os.ReadFile(h.settings.path)
			if err != nil || !bytes.Equal(data, external) || h.settings.draft.RequestRetry != 6 || h.currentConfig().SourceETag != config.SourceETag(external) || calls != 1 {
				t.Fatal("a late transaction replaced a newer watcher publication")
			}
		})
	}
}

func TestConfigFieldPreparationRetainsInactiveEntries(t *testing.T) {
	h, r := configFieldRouter(t, "debug: false\n", false)
	const body = "codex-api-key:\n  - api-key: dormant\n    future-data: preserve\n  - api-key: synthetic\n    base-url: ' https://example.invalid ' # retain formatting\n    weight: 0\n    future-option: keep\nopenai-compatibility:\n  - name: synthetic\n    base-url: https://example.invalid\n    api-key-entries:\n      - api-key: fake\n        nested: keep\n"
	w := configFieldRequest(r, "PUT", "/config.yaml", body+configFieldTail)
	requireConfigFieldStatus(t, w, 200)
	data, err := config.ReadConfigFile(h.settings.path)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"api-key: dormant", "future-data: preserve", "' https://example.invalid ' # retain formatting", "weight: 0", "nested: keep", configFieldTail} {
		if !bytes.Contains(data, []byte(want)) {
			t.Fatalf("credential preparation lost %s", want)
		}
	}
	cfg := h.currentConfig()
	if len(cfg.CodexKey) != 1 || cfg.CodexKey[0].CredentialID == "" || len(cfg.OpenAICompatibility) != 1 || cfg.OpenAICompatibility[0].CredentialID == "" || cfg.OpenAICompatibility[0].APIKeyEntries[0].CredentialID == "" {
		t.Fatal("prepared identities missing")
	}
}

func TestConfigFieldLocalUpdateAndConflict(t *testing.T) {
	source := "request-retry: 1\n" + configFieldTail
	h, r := configFieldRouter(t, source, false)
	r.PATCH(configFieldPrefix+"/local", h.Middleware(), h.ConfigMutationMiddleware(), func(c *gin.Context) {
		h.UpdateConfigField(c, []string{"routing"}, json.RawMessage(`{"strategy":"random","session-affinity":false}`), true)
	})
	w := configFieldRequest(r, "PATCH", "/local", "", config.SourceETag([]byte(source)))
	requireConfigFieldStatus(t, w, 200)
	if h.currentConfig().Routing.Strategy != "random" {
		t.Fatal("local update not applied")
	}
	for _, conditional := range []bool{false, true} {
		if err := os.WriteFile(h.settings.path, []byte(initialYAML), 0600); err != nil {
			t.Fatal(err)
		}
		reader := &versionEditReader{Reader: bytes.NewReader([]byte("3")), path: h.settings.path}
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest("PUT", "/config/request-retry", reader)
		c.Params = gin.Params{{Key: "path", Value: "/request-retry"}}
		want := 409
		if conditional {
			c.Request.Header.Set("If-Match", config.SourceETag([]byte(initialYAML)))
			want = 412
		}
		h.ConfigField(c)
		requireConfigFieldStatus(t, rec, want)
		disk, err := os.ReadFile(h.settings.path)
		if err != nil || string(disk) != "# external\n"+initialYAML || rec.Header().Get("ETag") != config.SourceETag(disk) {
			t.Fatal("changed version overwritten")
		}
	}
}

func TestConfigFieldSpecializedClearAndInvalidStream(t *testing.T) {
	const source = "request-retry: 1\nrouting:\n  priority-overrides:\n    - priority: 3\n      strategy: random\n  future-setting: yes\n" + configFieldTail
	h, r := configFieldRouter(t, source, false)
	r.PATCH(configFieldPrefix+"/routing/priority-overrides", h.Middleware(), h.ConfigMutationMiddleware(), h.Settings().PutRoutingPriorityOverrides)
	w := configFieldRequest(r, "PATCH", "/routing/priority-overrides", `{"value":[]}`)
	requireConfigFieldStatus(t, w, 200)
	disk, err := os.ReadFile(h.settings.path)
	if err != nil {
		t.Fatal(err)
	}
	stored, err := config.ParseConfigBytes(disk)
	if err != nil || len(stored.Routing.PriorityOverrides) != 0 || !bytes.Contains(disk, []byte("future-setting: yes")) || !bytes.HasSuffix(disk, []byte(configFieldTail)) {
		t.Errorf("specialized clear ignored: %s", disk)
	}
	bad := append(bytes.Clone(disk), []byte("\n---\ninvalid: [\n")...)
	if err = os.WriteFile(h.settings.path, bad, 0600); err != nil {
		t.Fatal(err)
	}
	for _, op := range [][3]string{{"PATCH", "/request-retry", `{"value":5}`}, {"PUT", "/config/request-retry", "7"}, {"DELETE", "/config/request-retry", ""}} {
		w = configFieldRequest(r, op[0], op[1], op[2])
		current, errRead := os.ReadFile(h.settings.path)
		if w.Code < 400 || errRead != nil || !bytes.Equal(current, bad) || h.settings.draft.RequestRetry != 1 || h.currentConfig().RequestRetry != 1 {
			t.Errorf("%s %s allowed an invalid suffix or left a dirty draft, status %d", op[0], op[1], w.Code)
		}
	}
}

func TestConfigFieldIfMatchGrammar(t *testing.T) {
	tag := config.SourceETag([]byte("debug: true\n"))
	for _, header := range []string{"*, " + tag, tag + ", *", tag + ", broken", `"missing end, ` + tag, tag + `, "bad tag"`, "W/" + tag, tag + ","} {
		if configIfMatch([]string{header}, tag) {
			t.Errorf("invalid or weak tag list accepted: %s", header)
		}
	}
	if !configIfMatch([]string{"W/" + tag, `"other,tag"`, tag}, tag) || !configIfMatch([]string{"*"}, tag) {
		t.Fatal("valid list or wildcard rejected")
	}
}

func TestConfigFieldExternalEditAfterCommit(t *testing.T) {
	for _, conditional := range []bool{false, true} {
		t.Run(fmt.Sprint(conditional), func(t *testing.T) {
			first := "request-retry: 1\n" + configFieldTail
			h, r := configFieldRouter(t, first, false)
			var appliedTag string
			edited := []byte("request-retry: 9\n---\nexternal: true\n")
			h.SetRuntimeConfigApplier(func(_ context.Context, candidate *config.Config) (config.RuntimeApplyResult, error) {
				appliedTag = candidate.SourceETag
				if err := os.WriteFile(h.settings.path, edited, 0600); err != nil {
					t.Fatal(err)
				}
				return config.RuntimeApplyResult{Applied: true}, nil
			})
			status := http.StatusConflict
			var tags []string
			if conditional {
				tags = []string{config.SourceETag([]byte(first))}
				status = http.StatusPreconditionFailed
			}
			resp := configFieldRequest(r, "PUT", "/config/request-retry", "2", tags...)
			requireConfigFieldStatus(t, resp, status)
			disk, err := os.ReadFile(h.settings.path)
			if err != nil || !bytes.Equal(disk, edited) || resp.Header().Get("ETag") != config.SourceETag(edited) || h.currentConfig().RequestRetry != 2 || h.currentConfig().SourceETag != appliedTag {
				t.Fatal("external edit was lost or paired with an unapplied snapshot")
			}
		})
	}
}

func TestConfigFieldWriteLockOwnership(t *testing.T) {
	h, _ := configFieldRouter(t, "debug: false\n", false)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("PATCH", "/config", nil)
	unlock, ok := h.beginConfigWrite(c)
	if !ok {
		t.Fatal("cannot acquire write transaction")
	}
	if configWriteOwner(c) == nil || configWriteOwner(c.Copy()) != nil {
		unlock()
		t.Fatal("copied context inherited an active lock")
	}
	nested, ok := h.beginConfigWrite(c)
	if !ok {
		unlock()
		t.Fatal("nested handler did not join the transaction")
	}
	nested()
	if configWriteOwner(c) == nil {
		unlock()
		t.Fatal("nested handler released the outer transaction")
	}
	unlock()
	if configWriteOwner(c) != nil {
		t.Fatal("write lock marker escaped the request")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	c.Request = c.Request.WithContext(ctx)
	if release, granted := h.beginConfigWrite(c); granted {
		release()
		t.Fatal("canceled operation reused a released lock")
	}
}

func TestConfigFieldProtectedAliasReadAndWrite(t *testing.T) {
	const source = "api-keys: &clients [sensitive-fixture]\nrouting:\n  session-affinity-rebind-on-models: *clients\nproxy-url: &proxy 'http://demo:sensitive-fixture@proxy.invalid:8000'\ncodex-header-defaults:\n  user-agent: *proxy\n  originator: &token sensitive-fixture\nremote-management:\n  access-path: *token\n"
	h, r := configFieldRouter(t, source, false)
	for _, path := range []string{"routing", "routing/session-affinity-rebind-on-models", "codex-header-defaults", "codex-header-defaults/user-agent", "codex-header-defaults/originator"} {
		rec := configFieldRequest(r, "GET", "/config/"+path, "")
		requireConfigFieldStatus(t, rec, 200)
		if strings.Contains(rec.Body.String(), "sensitive-fixture") {
			t.Fatalf("protected alias leaked through %s", path)
		}
	}
	for _, shared := range []string{
		"remote-management: {secret-key: &pass sensitive-fixture}\ncopy: *pass\n",
		"secret: &pass sensitive-fixture\nremote-management: {secret-key: *pass}\n",
	} {
		rec := configFieldRequest(r, "PUT", "/config.yaml", shared+configFieldTail)
		requireConfigFieldStatus(t, rec, 422)
	}
	if data, err := os.ReadFile(h.settings.path); err != nil || string(data) != source {
		t.Fatal("read projection or rejected upload changed stored YAML")
	}
}
