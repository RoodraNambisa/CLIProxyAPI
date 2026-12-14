package api

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	log "github.com/sirupsen/logrus"
)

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

			server := newTestServer(t)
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
				server.mgmt.GetRequestErrorLogs(c)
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
