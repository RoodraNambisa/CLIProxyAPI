package api

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/proxypool"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
)

func TestServerRequestLogPolicy(t *testing.T) {
	t.Run("defaults-and-reload", func(t *testing.T) { testServerRequestLogPolicy(t, false) })
	t.Run("commercial", func(t *testing.T) { testServerRequestLogPolicy(t, true) })
}

func testServerRequestLogPolicy(t *testing.T, commercial bool) {
	root := t.TempDir()
	t.Setenv("WRITABLE_PATH", root)
	t.Setenv("MANAGEMENT_PASSWORD", "fixture-manager")
	source := "api-keys: [test-key]\nerror-logs-max-files: 0\n"
	if commercial {
		source += "commercial-mode: true\nrequest-log: true\nrequest-error-log: true\n"
	}
	cfg, err := config.ParseConfigBytes([]byte(source))
	if err != nil {
		t.Fatal(err)
	}
	s := newTestServerWithConfig(t, func(c *config.Config) {
		cfg.AuthDir = c.AuthDir
		*c = *cfg
	})
	if err := os.WriteFile(s.configFilePath, []byte(source), 0o600); err != nil {
		t.Fatal(err)
	}
	s.engine.POST("/fixture", func(c *gin.Context) { c.String(http.StatusOK, "ok") })
	management := func(method, path, body string, want int) gjson.Result {
		t.Helper()
		req := httptest.NewRequest(method, "/v0/management"+path, strings.NewReader(body))
		req.RemoteAddr = "127.0.0.1:8080"
		req.Header.Set("Authorization", "Bearer fixture-manager")
		rec := httptest.NewRecorder()
		s.engine.ServeHTTP(rec, req)
		if rec.Code != want {
			t.Fatalf("%s %s: status %d, want %d", method, path, rec.Code, want)
		}
		return gjson.ParseBytes(rec.Body.Bytes())
	}
	check := func(mode string, full, fallback bool, wantNormal, wantErrors int) {
		t.Helper()
		// Reject the malformed body on a real application route before dispatch.
		req := httptest.NewRequest("POST", "/v1/responses", strings.NewReader("invalid encoded data"))
		req.Header.Set("Authorization", "Bearer test-key")
		req.Header.Set("Content-Encoding", "zstd")
		rec := httptest.NewRecorder()
		s.engine.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("decode rejection: %d", rec.Code)
		}
		ok := httptest.NewRecorder()
		s.engine.ServeHTTP(ok, httptest.NewRequest("POST", "/fixture", nil))
		if ok.Code != http.StatusOK || ok.Body.String() != "ok" {
			t.Fatal("success response changed")
		}
		entries, err := os.ReadDir(filepath.Join(root, "logs"))
		if err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
		var normal, errors int
		for _, entry := range entries {
			if !strings.HasSuffix(entry.Name(), ".log") {
				t.Fatalf("unexpected artifact: %s", entry.Name())
			}
			if strings.HasPrefix(entry.Name(), "error-") {
				errors++
			} else {
				normal++
			}
		}
		t.Logf("%s: HTTP %d + %d, cumulative files: %d ordinary, %d error", mode, rec.Code, ok.Code, normal, errors)
		if normal != wantNormal || errors != wantErrors {
			t.Fatalf("want %d ordinary and %d error files", wantNormal, wantErrors)
		}
		snapshot := management("GET", "/config", "", 200)
		status := management("GET", "/logs/status", "", 200)
		legacy := management("GET", "/request-log", "", 200)
		defaults := snapshot.Get("observability-defaults")
		if defaults.Get("request-log").Raw != "false" || defaults.Get("request-error-log").Raw != "false" {
			t.Fatalf("GET /config returned incorrect request log defaults in %s mode", mode)
		}
		wantFull, wantFallback := strconv.FormatBool(full), strconv.FormatBool(fallback)
		if snapshot.Get("request-log").Raw != wantFull || snapshot.Get("request-error-log").Raw != wantFallback ||
			legacy.Get("request-log").Raw != wantFull || status.Get("request_log").Raw != wantFull ||
			status.Get("request_error_log").Raw != wantFallback || status.Get("mode").String() != mode ||
			status.Get("commercial_mode").Raw != strconv.FormatBool(commercial) {
			t.Fatalf("management policy mismatch for %s", mode)
		}
	}

	session, err := s.mgmt.CaptureStore().Start(strings.Repeat("ab", 32), requestcapture.Options{Mode: "next"}, cfg.RemoteManagement.RequestCapture)
	if err != nil {
		t.Fatal(err)
	}
	// Only the commercial fixture explicitly enables both switches.
	check("off", commercial, commercial, 0, 0)
	if detail, err := session.Detail("1"); err != nil || detail.Record.Status != http.StatusBadRequest {
		t.Fatalf("missing in-memory capture of rejected request: %v", err)
	}
	if commercial {
		return
	}
	management("PATCH", "/config", `{"observability-defaults":{"request-error-log":true}}`, 404)
	management("GET", "/config/request-error-log", "", 404)
	management("GET", "/config/request-log", "", 404)
	management("PATCH", "/config", `{"request-error-log":true}`, 200)
	management("PATCH", "/config", `{"request-error-log":null}`, 422)
	management("PATCH", "/config", `{"request-log":null}`, 422)
	management("PUT", "/request-log", `{"value":null}`, 400)
	check("errors", false, true, 0, 1)
	management("PUT", "/request-log", `{"value":true}`, 200)
	check("all", true, true, 2, 1)
	management("PATCH", "/request-log", `{"value":false}`, 200)
	check("errors", false, true, 2, 2)
	management("DELETE", "/config/request-error-log", "", 200)
	check("off", false, false, 2, 2)
	management("PUT", "/config/request-log", "true", 200)
	check("all", true, false, 4, 2)
	management("DELETE", "/config/request-log", "", 200)
	check("off", false, false, 4, 2)
}

func TestUpdateClientsKeepsStartupLogDirectory(t *testing.T) {
	for _, mode := range []string{"auth fallback", "symlink"} {
		t.Run(mode, func(t *testing.T) {
			work := t.TempDir()
			t.Chdir(work)
			t.Setenv("WRITABLE_PATH", "")
			t.Setenv("writable_path", "")
			cwdLogs := filepath.Join(work, "logs")
			target := t.TempDir()
			if mode == "symlink" {
				if err := os.Symlink(target, cwdLogs); err != nil {
					t.Skipf("directory symlinks unavailable: %v", err)
				}
			}

			server := newTestServerWithConfig(t, func(cfg *config.Config) {
				cfg.RequestErrorLog = new(true)
			})
			initial := server.currentConfig()
			if mode == "symlink" {
				if err := os.Remove(cwdLogs); err != nil {
					t.Fatal(err)
				}
			} else {
				target = filepath.Join(initial.AuthDir, "logs")
			}
			if err := os.Mkdir(cwdLogs, 0o700); err != nil {
				t.Fatal(err)
			}

			logger := server.requestLogger.(*logging.FileRequestLogger)
			if err := logger.LogRequestWithOptions("/v1/responses", http.MethodPost, nil, nil, 502, nil, nil, nil, nil, nil, nil, nil, true, "deadcafe", time.Now(), time.Now()); err != nil {
				t.Fatal(err)
			}
			stale := filepath.Join(target, "main.log.1")
			if err := os.WriteFile(stale, []byte("old"), 0o600); err != nil {
				t.Fatal(err)
			}
			old := time.Now().Add(-48 * time.Hour)
			if err := os.Chtimes(stale, old, old); err != nil {
				t.Fatal(err)
			}
			next := *initial
			next.LoggingToFile = true
			next.LogsRetentionDays = 1
			if err := server.UpdateClients(&next); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := server.UpdateClients(initial); err != nil {
					t.Error(err)
				}
			})
			log.Info("log directory fixture")
			if _, err := os.Stat(filepath.Join(target, "main.log")); err != nil {
				t.Fatalf("main log left the startup directory: %v", err)
			}
			// The cleaner and management can race to start the first index scan.
			deadline := time.Now().Add(3 * time.Second)
			for {
				recorder := httptest.NewRecorder()
				c, _ := gin.CreateTestContext(recorder)
				c.Request = httptest.NewRequest(http.MethodGet, "/request-error-logs", nil)
				server.mgmt.Logs().GetRequestErrorLogs(c)
				if recorder.Code != http.StatusOK {
					t.Fatalf("list request logs: %d %s", recorder.Code, recorder.Body)
				}
				_, err := os.Stat(stale)
				if os.IsNotExist(err) && strings.Contains(recorder.Body.String(), "deadcafe") {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("startup directory not shared: stale log stat = %v, error logs = %s", err, recorder.Body)
				}
				time.Sleep(time.Millisecond)
			}
			if files, err := os.ReadDir(cwdLogs); err != nil || len(files) != 0 {
				t.Fatalf("unexpected files in replacement directory: %v, %v", files, err)
			}
		})
	}
}

func TestReloadRejectsIncoherentRoutingBeforeSideEffects(t *testing.T) {
	for _, tc := range []struct {
		name        string
		breakConfig func(*config.Config)
	}{
		{"cooldown", func(c *config.Config) { c.TransientErrorCooldownSeconds = -2 }},
		{"usage memory", func(c *config.Config) { c.UsageStatisticsMemoryMaxDetails = -1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newTestServer(t)
			before := s.currentConfig()
			changed := *before
			changed.RequestLog = !before.RequestLog
			changed.RequestRetry = before.RequestRetry + 1
			tc.breakConfig(&changed)
			calls := 0
			s.loggerToggle = func(bool) { calls++ }
			publish, err := s.StageClients(&changed)
			if err == nil || publish != nil || calls != 0 || s.currentConfig() != before {
				t.Fatal("an invalid config was applied or staged")
			}
		})
	}
}

func TestReloadRollbackKeepsNonYAMLState(t *testing.T) {
	s := newTestServerWithConfig(t, func(c *config.Config) { c.SourceETag = "previous-revision" })
	pool, err := proxypool.NewManager(s.configFilePath, s.currentConfig())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Stop)
	s.mgmt.SetProxyPoolManager(pool)
	next := *s.currentConfig()
	next.SourceETag = "attempted-revision"
	next.ProxyPools = []config.ProxyPoolConfig{{Name: ""}}
	next.RequestLog = !next.RequestLog
	next.WebsocketAuth = !next.WebsocketAuth
	s.loggerToggle = func(bool) { t.Fatal("unexpected recording change") }
	s.wsAuthChanged = func(bool, bool) { t.Fatal("unexpected WebSocket authentication change") }
	if err := s.UpdateClients(&next); err == nil || !strings.Contains(err.Error(), "update management runtime configuration") {
		t.Fatalf("expected late management rejection, got %v", err)
	}
	if got := s.currentConfig().SourceETag; got != "previous-revision" {
		t.Fatalf("rollback changed source revision to %q", got)
	}
	next.ProxyPools = nil
	var toggles, disconnects int
	s.loggerToggle = func(bool) { toggles++ }
	s.wsAuthChanged = func(bool, bool) { disconnects++ }
	if err := s.UpdateClients(&next); err != nil || toggles != 1 || disconnects != 1 {
		t.Fatalf("retry after rollback failed: %v, calls = %d/%d", err, toggles, disconnects)
	}
}

func cloneReloadBaseline(t *testing.T, s *Server) *config.Config {
	t.Helper()
	snapshot, err := config.Clone(s.reloadBaseline)
	if err != nil || snapshot == nil {
		t.Fatalf("missing reload baseline: %v", err)
	}
	return snapshot
}

func TestStagedPolicyWaitsForCommitAndDiscardsSupersededUpdates(t *testing.T) {
	owner := usage.NewRuntime(usage.NewRequestStatistics())
	defer owner.Drain(t.Context())
	s := newTestServerWithConfigAndOptions(t, nil, WithUsageRuntime(owner))
	before := cloneReloadBaseline(t, s)
	changed := *before
	changed.RequestLog = true
	changed.UsageStatisticsEnabled = true
	changed.WebsocketAuth = true
	var toggles, disconnects int
	s.loggerToggle = func(bool) { toggles++ }
	s.wsAuthChanged = func(bool, bool) { disconnects++ }
	check := func(enabled bool, calls int) {
		t.Helper()
		if owner.Statistics().Enabled() != enabled || s.wsAuthEnabled.Load() != enabled || toggles != calls || disconnects != calls {
			t.Fatalf("usage enabled=%v, gateway=%v, toggles=%d, disconnects=%d", owner.Statistics().Enabled(), s.wsAuthEnabled.Load(), toggles, disconnects)
		}
	}
	check(false, 0)
	stale, err := s.StageClients(&changed)
	if err != nil {
		t.Fatal(err)
	}
	check(false, 0)
	if _, err = s.StageClients(before); err != nil {
		t.Fatal(err)
	}
	if stale != nil {
		stale()
	}
	check(false, 0)
	// Two successive attempts requesting the same enabled setting cannot
	// compare against a policy that never reached the commit boundary.
	discarded, err := s.StageClients(&changed)
	if err != nil {
		t.Fatal(err)
	}
	commit, err := s.StageClients(&changed)
	if err != nil || commit == nil {
		t.Fatalf("missing publication: %v", err)
	}
	changed.WebsocketAuth = false
	changed.UsageStatisticsEnabled = false
	if discarded != nil {
		discarded()
	}
	check(false, 0)
	commit()
	commit()
	check(true, 1)
	if err := s.UpdateClients(before); err != nil {
		t.Fatal(err)
	}
	commit()
	check(false, 2)
}

type reloadTestStore struct {
	sdkAuth.FileTokenStore
	changed bool
}

func (s *reloadTestStore) SetBaseDir(string) { s.changed = true }

func TestReloadDoesNotRebindTheSharedCredentialDirectory(t *testing.T) {
	before := sdkAuth.GetTokenStore()
	testStore := &reloadTestStore{}
	sdkAuth.RegisterTokenStore(testStore)
	t.Cleanup(func() { sdkAuth.RegisterTokenStore(before) })
	s := newTestServer(t)
	testStore.changed = false
	changed := cloneReloadBaseline(t, s)
	changed.RequestRetry++
	if err := s.UpdateClients(changed); err != nil {
		t.Fatal(err)
	}
	if testStore.changed {
		t.Fatal("a policy reload changed the process token directory")
	}
}
