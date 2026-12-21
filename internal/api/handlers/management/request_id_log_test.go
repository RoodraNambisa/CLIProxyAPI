package management

import (
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
)

func TestRequestLogDownloadByFullAndLegacyID(t *testing.T) {
	h, _, _ := newUsageHandlerForTest(t)
	dir := t.TempDir()
	h.SetLogDirectory(dir)
	id := logging.GenerateRequestID()
	for _, key := range []string{id, id[:8]} {
		name := "v1-responses-2026-12-14T120000-" + key + ".log"
		if err := os.WriteFile(filepath.Join(dir, name), []byte(strings.Replace(diskFixture, "hello-世界", "fixture-"+key, 1)), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, key := range []string{id, id[:8]} {
		c, w := newUsageRequestContext("/v0/management/request-log-by-id?id=" + key)
		h.Logs().GetRequestLogByID(c)
		if w.Code != http.StatusOK || !strings.Contains(w.Header().Get("Content-Disposition"), key+".log") || !strings.Contains(w.Body.String(), "fixture-"+key+`"`) || strings.Contains(w.Body.String(), "-private") {
			t.Fatal("log download did not preserve the exact ID", key, w.Code)
		}
	}
}
