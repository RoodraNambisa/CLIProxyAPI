package management

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestConfigFieldRestoreExplicitNullStrategy(t *testing.T) {
	const path = "/config/routing/strategy"
	for _, tc := range []struct{ name, source, method, target, body string }{
		{"null", "routing: {strategy: null, session-affinity: true}\n", "PUT", path, "null"},
		{"blank", "routing:\n  strategy: # saved\n  session-affinity: true\n", "PUT", path, "null"},
		{"merged", "defaults: &base {strategy: random}\nrouting: {<<: *base, strategy: null, session-affinity: true}\n", "PUT", path, "null"},
		{"tilde", "routing: {strategy: ~, session-affinity: true}\n", "PATCH", path, "null"},
		{"mapping", "routing: {strategy: null, session-affinity: true}\n", "PATCH", "/config/routing", `{"strategy":null}`},
		{"root", "routing: {strategy: null, session-affinity: true}\n", "PATCH", "/config", `{"routing":{"strategy":null}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := tc.source + configFieldTail
			h, r := configFieldRouter(t, source, false)
			read := func(want string) string {
				t.Helper()
				w := configFieldRequest(r, http.MethodGet, path, "")
				requireConfigFieldStatus(t, w, 200)
				var body struct {
					Path  string          `json:"path"`
					Value json.RawMessage `json:"value"`
				}
				if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || body.Path != "routing/strategy" || string(body.Value) != want {
					t.Fatalf("field value=%s want=%s", body.Value, want)
				}
				return w.Header().Get("ETag")
			}
			before := read("null")
			if before != config.SourceETag([]byte(source)) {
				t.Fatal("invalid source version")
			}
			saved := configFieldRequest(r, http.MethodPut, path, `"weighted-round-robin"`, before)
			requireConfigFieldStatus(t, saved, 200)
			tag := read(`"weighted-round-robin"`)
			if tag == before || tag != saved.Header().Get("ETag") {
				t.Fatal("missing updated version")
			}
			requireConfigFieldStatus(t, configFieldRequest(r, tc.method, tc.target, tc.body, before), 412)
			if read(`"weighted-round-robin"`) != tag {
				t.Fatal("stale restoration changed the file")
			}
			restored := configFieldRequest(r, tc.method, tc.target, tc.body, tag)
			requireConfigFieldStatus(t, restored, 200)
			restoredTag := read("null")
			raw, err := os.ReadFile(h.configFilePath)
			if err != nil || !bytes.HasSuffix(raw, []byte(configFieldTail)) || restoredTag != config.SourceETag(raw) || restoredTag != restored.Header().Get("ETag") || restoredTag == tag {
				t.Fatal("invalid restored source, version or trailing document", err)
			}
			if tc.name == "blank" && !bytes.Contains(raw, []byte("# saved")) {
				t.Fatal("lost strategy comment")
			}
			disk, err := config.ParseConfigBytes(raw)
			if err != nil {
				t.Fatal(err)
			}
			for _, cfg := range []*config.Config{h.currentConfig(), disk} {
				effective, ok := config.NormalizeRoutingStrategy(cfg.Routing.Strategy)
				if !ok || effective != "round-robin" || !cfg.Routing.SessionAffinity || cfg.SourceETag != restoredTag {
					t.Fatal("runtime and restored source disagree")
				}
			}
			requireConfigFieldStatus(t, configFieldRequest(r, http.MethodDelete, path, "", restoredTag), 200)
			missing := configFieldRequest(r, http.MethodGet, path, "")
			requireConfigFieldStatus(t, missing, 404)
			if missing.Header().Get("ETag") == restoredTag {
				t.Fatal("deleted and explicit null versions were conflated")
			}
		})
	}
}

func TestConfigFieldStrategyNullScopeAndRollback(t *testing.T) {
	const path = "/config/routing/strategy"
	const source = "routing:\n  strategy: 'random' # keep\n  session-affinity: true\n" + configFieldTail
	h, r := configFieldRouter(t, source, false)
	tag := config.SourceETag([]byte(source))
	for _, tc := range []struct{ target, body string }{
		{path, `"null"`}, {path, "0"}, {path, "false"}, {path, "{}"}, {path, "[]"},
		{"/config/routing", "null"}, {"/config/routing/session-affinity", "null"}, {"/config/routing/session-affinity-ttl", "null"},
		{"/config/routing/priority-overrides", `[{"priority":1,"strategy":null}]`},
		{"/config", `{"routing":{"strategy":null},"debug":null}`},
	} {
		requireConfigFieldStatus(t, configFieldRequest(r, "PATCH", tc.target, tc.body, tag), 422)
	}
	var calls int
	h.SetRuntimeConfigApplier(func(_ context.Context, cfg *config.Config) (config.RuntimeApplyResult, error) {
		calls++
		if calls == 1 {
			if strategy, ok := config.NormalizeRoutingStrategy(cfg.Routing.Strategy); !ok || strategy != "round-robin" {
				t.Fatal("unexpected default")
			}
			return config.RuntimeApplyResult{}, errors.New("sensitive-fixture")
		}
		if cfg.Routing.Strategy != "random" {
			t.Fatal("wrong rollback")
		}
		return config.RuntimeApplyResult{Applied: true}, nil
	})
	requireConfigFieldStatus(t, configFieldRequest(r, "PUT", path, "null", tag), 500)
	if raw, err := os.ReadFile(h.configFilePath); err != nil || string(raw) != source || calls != 2 || h.currentConfig().SourceETag != tag || h.currentConfig().Routing.Strategy != "random" {
		t.Fatalf("restore rollback changed the source or runtime, callbacks=%d", calls)
	}
}
