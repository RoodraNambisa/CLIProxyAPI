package management

import (
	"net/http"
	"os"
	"testing"
)

func TestIsolatedSettingsRejectProcessProfilingBeforePersistence(t *testing.T) {
	const original = "pprof:\n  enable: false\n" + configFieldTail
	h, r := configFieldRouter(t, original, false)
	h.isolated = true
	r.PUT(configFieldPrefix+"/pprof/enable", h.Settings().PutPprofEnable)
	for _, request := range []struct{ path, body string }{
		{"/pprof/enable", `{"value":true}`},
		{"/config/pprof/enable", "true"},
		{"/config.yaml", "pprof:\n  enable: true\n" + configFieldTail},
	} {
		res := configFieldRequest(r, http.MethodPut, request.path, request.body)
		if res.Code != http.StatusUnprocessableEntity {
			t.Fatalf("profile update via %s returned %d", request.path, res.Code)
		}
		if body, err := os.ReadFile(h.settings.path); err != nil || string(body) != original || h.currentConfig().Pprof.Enable {
			t.Fatal("isolated update enabled process profiling or changed the file")
		}
	}
	requireConfigFieldStatus(t, configFieldRequest(r, "PATCH", "/request-retry", `{"value":3}`), http.StatusOK)
}
