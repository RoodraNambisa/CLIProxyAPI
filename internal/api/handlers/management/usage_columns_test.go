package management

import (
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestSharedUsageColumnsVersionedField(t *testing.T) {
	const path = "/config/management-ui/usage-detail-columns"
	const original = "# note\r\nport: 8317\r\nmanagement-ui:\r\n  api-key-traffic: false # hidden\r\n  future: keep\r\n"
	const columns = `["timestamp","model","effective_service_tier","service_tier_source","response_service_tier"]`
	h, router := configFieldRouter(t, original+configFieldTail, false)
	get := configFieldRequest(router, "GET", "/config", "")
	requireConfigFieldStatus(t, get, http.StatusOK)
	if !strings.Contains(get.Body.String(), `"usage-detail-columns-supported":true`) {
		t.Fatal("missing capability")
	}
	before := get.Header().Get("ETag")
	put := configFieldRequest(router, "PUT", path, columns, before)
	requireConfigFieldStatus(t, put, http.StatusOK)
	after := put.Header().Get("ETag")
	if after == before {
		t.Fatal("configuration did not change")
	}
	current := configFieldRequest(router, "GET", path, "")
	requireConfigFieldStatus(t, current, 200)
	if !strings.Contains(current.Body.String(), columns) {
		t.Errorf("read %s", current.Body.String())
	}
	stale := configFieldRequest(router, "PUT", path, `["model"]`, before)
	requireConfigFieldStatus(t, stale, http.StatusPreconditionFailed)
	bad := configFieldRequest(router, "PUT", path, `["model","model"]`, after)
	requireConfigFieldStatus(t, bad, 422)
	body, err := os.ReadFile(h.configFilePath)
	if err != nil || !strings.Contains(string(body), "false # hidden") || !strings.Contains(string(body), "future: keep") || !strings.HasSuffix(string(body), configFieldTail) {
		t.Fatalf("other settings changed: %q, %v", body, err)
	}
	restored, err := config.LoadConfig(h.configFilePath)
	if err != nil || len(restored.ManagementUI.UsageDetailColumns) != 5 {
		t.Fatal(err)
	}
	reset := configFieldRequest(router, "PUT", path, "[]", after)
	requireConfigFieldStatus(t, reset, 200)
	restored, err = config.LoadConfig(h.configFilePath)
	if err != nil || len(restored.ManagementUI.UsageDetailColumns) != 0 {
		t.Fatal(err)
	}
}
