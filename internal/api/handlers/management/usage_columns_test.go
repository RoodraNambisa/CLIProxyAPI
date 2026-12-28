package management

import (
	"encoding/json"
	"fmt"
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
	body, err := os.ReadFile(h.settings.path)
	if err != nil || !strings.Contains(string(body), "false # hidden") || !strings.Contains(string(body), "future: keep") || !strings.HasSuffix(string(body), configFieldTail) {
		t.Fatalf("other settings changed: %q, %v", body, err)
	}
	restored, err := config.LoadConfig(h.settings.path)
	if err != nil || len(restored.ManagementUI.UsageDetailColumns) != 5 {
		t.Fatal(err)
	}
	reset := configFieldRequest(router, "PUT", path, "[]", after)
	requireConfigFieldStatus(t, reset, 200)
	restored, err = config.LoadConfig(h.settings.path)
	if err != nil || len(restored.ManagementUI.UsageDetailColumns) != 0 {
		t.Fatal(err)
	}
}

func TestSharedUsageColumnsCapacity(t *testing.T) {
	const path = "/config/management-ui/usage-detail-columns"
	_, router := configFieldRouter(t, "port: 8317\n"+configFieldTail, false)
	get := configFieldRequest(router, "GET", "/config", "")
	requireConfigFieldStatus(t, get, http.StatusOK)
	var capabilities struct {
		Limit int `json:"usage-detail-columns-limit"`
	}
	if err := json.Unmarshal(get.Body.Bytes(), &capabilities); err != nil || capabilities.Limit != config.MaxUsageDetailColumns || capabilities.Limit < 65 {
		t.Fatal("expected room for all columns and preserved identifiers")
	}
	columns := []string{"client_ip"}
	for i := 1; i < capabilities.Limit; i++ {
		columns = append(columns, fmt.Sprintf("field_%d", i))
	}
	body, _ := json.Marshal(columns)
	saved := configFieldRequest(router, "PUT", path, string(body), get.Header().Get("ETag"))
	requireConfigFieldStatus(t, saved, http.StatusOK)
	over, _ := json.Marshal(append(columns, "extra"))
	rejected := configFieldRequest(router, "PUT", path, string(over), saved.Header().Get("ETag"))
	requireConfigFieldStatus(t, rejected, http.StatusUnprocessableEntity)
	current := configFieldRequest(router, "GET", path, "")
	if !strings.Contains(current.Body.String(), string(body)) {
		t.Fatal("rejected update changed column settings")
	}
}
