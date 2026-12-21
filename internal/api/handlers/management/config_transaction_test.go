package management

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/proxypool"
)

func TestConfigWritePreservesNewerPublication(t *testing.T) {
	const pool = "proxy-pools:\n  - name: original\n    entries: [{id: node, url-template: 'http://proxy.invalid:8080'}]\n"
	const source = "request-retry: 1\napi-keys: [fixture-old]\n" + pool + configFieldTail
	external := []byte("request-retry: 6\napi-keys: [fixture-external]\n" + strings.Replace(pool, "original", "external", 1) + configFieldTail)
	for _, endpoint := range []struct{ path, body string }{
		{"/request-retry", `{"value":4}`},
		{"/api-keys", `{"old":"fixture-old","new":"fixture-next"}`},
		{"/proxy-pools/original", `{"name":"renamed"}`},
		{"/config/request-retry", "4"},
	} {
		for _, phase := range []string{"success", "failure", "rollback"} {
			t.Run(endpoint.path+"/"+phase, func(t *testing.T) {
				h, r := configFieldRouter(t, source, false)
				group := r.Group(configFieldPrefix, h.Middleware(), h.ConfigMutationMiddleware())
				group.PATCH("/api-keys", h.PatchAPIKeys)
				group.PATCH("/proxy-pools/:name", h.PatchProxyPool)
				manager, err := proxypool.NewManager(h.settings.path, h.currentConfig())
				if err != nil {
					t.Fatal(err)
				}
				h.SetProxyPoolManager(manager)
				start := h.settings.configWriteEpoch()
				calls := 0
				h.SetRuntimeConfigApplier(func(_ context.Context, candidate *config.Config) (config.RuntimeApplyResult, error) {
					calls++
					if !h.settings.configWriteInProgress() || h.settings.configWriteEpoch() != start+1 {
						t.Fatal("write epoch did not span application and rollback")
					}
					if phase == "rollback" && calls == 1 {
						if err := h.SetConfig(candidate); err != nil {
							t.Fatal(err)
						}
						return config.RuntimeApplyResult{}, errors.New("fixture failed before rollback")
					}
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
					if phase == "failure" {
						return config.RuntimeApplyResult{}, errors.New("sensitive-fixture")
					}
					return config.RuntimeApplyResult{Applied: true}, nil
				})
				w := configFieldRequest(r, "PATCH", endpoint.path, endpoint.body, config.SourceETag([]byte(source)))
				want, wantCalls := 500, 1
				if phase == "success" {
					want = 412
				}
				if phase == "rollback" {
					wantCalls = 2
				}
				requireConfigFieldStatus(t, w, want)
				if calls != wantCalls || h.settings.configWriteInProgress() || h.settings.configWriteEpoch() != start+2 {
					t.Fatalf("calls=%d epoch delta=%d", calls, h.settings.configWriteEpoch()-start)
				}
				tag := config.SourceETag(external)
				if phase == "success" && w.Header().Get("ETag") != tag {
					t.Fatal("conflict did not identify the current stream")
				}
				if disk, err := os.ReadFile(h.settings.path); err != nil || !bytes.Equal(disk, external) {
					t.Fatal("the late transaction replaced the external stream")
				}
				for _, cfg := range []*config.Config{h.currentConfig(), h.settings.draft} {
					if cfg.RequestRetry != 6 || cfg.SourceETag != tag || len(cfg.APIKeys) != 1 || cfg.APIKeys[0] != "fixture-external" ||
						len(cfg.ProxyPools) != 1 || cfg.ProxyPools[0].Name != "external" {
						t.Fatal("edited or published snapshot reverted a newer publication")
					}
				}
				if statuses := manager.PoolStatuses(); len(statuses) != 1 || statuses[0].Name != "external" {
					t.Fatal("proxy compensation reverted a newer runtime")
				}
				h.SetRuntimeConfigApplier(nil)
				requireConfigFieldStatus(t, configFieldRequest(r, "PATCH", "/request-retry", `{"value":3}`, tag), 200)
			})
		}
	}
}

func TestConfigWriteEpochOwnership(t *testing.T) {
	h, r := configFieldRouter(t, "debug: false\n", false)
	start := h.settings.configWriteEpoch()
	requireConfigFieldStatus(t, configFieldRequest(r, "GET", "/config/debug", ""), 200)
	requireConfigFieldStatus(t, configFieldRequest(r, "PUT", "/config/debug", "true", `"other"`), 412)
	if h.settings.configWriteInProgress() || h.settings.configWriteEpoch() != start {
		t.Fatal("read or rejected precondition marked a mutation")
	}
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPatch, "/config", nil)
	unlock, ok := h.beginConfigWrite(c)
	if !ok {
		t.Fatal("cannot acquire transaction")
	}
	release, ok := h.beginConfigWrite(c)
	if !ok {
		unlock()
		t.Fatal("nested transaction rejected")
	}
	release()
	if !h.settings.configWriteInProgress() || h.settings.configWriteEpoch() != start+1 {
		unlock()
		t.Fatal("inner transaction ended the epoch")
	}
	unlock()
	if h.settings.configWriteInProgress() || h.settings.configWriteEpoch() != start+2 {
		t.Fatal("epoch leaked beyond owner")
	}
	requireConfigFieldStatus(t, configFieldRequest(r, "PUT", "/config/debug", `"bad"`), 422)
	if h.settings.configWriteInProgress() || h.settings.configWriteEpoch() != start+4 {
		t.Fatal("validation failure leaked the writer")
	}
}

func TestConfigFieldEmptyParentsRetainVersionAndDefaults(t *testing.T) {
	for _, first := range []string{"debug: false\n", "routing:\n", "routing: null\n", "routing: {}\n", "empty: &none null\nrouting: *none\n", "base: &base {routing: null}\n<<: *base\n"} {
		t.Run(fmt.Sprintf("%q", first), func(t *testing.T) {
			h, r := configFieldRouter(t, first+configFieldTail, false)
			initial := h.currentConfig()
			read := configFieldRequest(r, "GET", "/config/routing/strategy", "")
			requireConfigFieldStatus(t, read, 404)
			tag := read.Header().Get("ETag")
			if tag == "" || tag != initial.SourceETag {
				t.Fatal("missing child has no creation precondition")
			}
			if first == "routing: null\n" {
				leaf := configFieldRequest(r, "GET", "/config/routing", "")
				requireConfigFieldStatus(t, leaf, 200)
				if !strings.Contains(leaf.Body.String(), `"value":null`) {
					t.Fatal("explicit null treated as absent")
				}
			}
			missing := configFieldRequest(r, "DELETE", "/config/routing/strategy", "", tag)
			requireConfigFieldStatus(t, missing, 404)
			if missing.Header().Get("ETag") != tag {
				t.Fatal("missing delete returned a stale version")
			}
			write := configFieldRequest(r, "PUT", "/config/routing/strategy", `"random"`, tag)
			requireConfigFieldStatus(t, write, 200)
			if h.currentConfig().Routing.Strategy != "random" {
				t.Fatal("could not materialize missing parent")
			}
			requireConfigFieldStatus(t, configFieldRequest(r, "DELETE", "/config/routing/strategy", "", tag), 412)
			removed := configFieldRequest(r, "DELETE", "/config/routing/strategy", "", write.Header().Get("ETag"))
			requireConfigFieldStatus(t, removed, 200)
			if h.currentConfig().Routing.Strategy != initial.Routing.Strategy {
				t.Fatal("removal did not restore the configured default")
			}
			after := configFieldRequest(r, "GET", "/config/routing/strategy", "")
			requireConfigFieldStatus(t, after, 404)
			disk, err := os.ReadFile(h.settings.path)
			if err != nil || !bytes.HasSuffix(disk, []byte(configFieldTail)) || after.Header().Get("ETag") != config.SourceETag(disk) {
				t.Fatal("deletion lost the archive or the version")
			}
		})
	}
}

func TestConfigFieldKeepsResolvedAuthDirectory(t *testing.T) {
	for _, source := range []string{"auth-dir: '~/.demo'\n", "auth-dir: relative\n", ""} {
		t.Run(fmt.Sprintf("%q", source), func(t *testing.T) {
			h, r := configFieldRouter(t, source+"debug: false\n"+configFieldTail, false)
			active := t.TempDir()
			initial, err := config.Clone(h.currentConfig())
			if err != nil {
				t.Fatal(err)
			}
			initial.AuthDir = active
			if err = h.SetConfig(initial); err != nil {
				t.Fatal(err)
			}
			h.SetRuntimeConfigApplier(func(_ context.Context, candidate *config.Config) (config.RuntimeApplyResult, error) {
				result := config.RuntimeApplyResult{Applied: true}
				if candidate.AuthDir != active {
					result.RestartRequired = true
					result.RestartFields = []string{"auth-dir"}
				}
				return result, h.SetConfig(candidate)
			})
			// The disk can be ahead of the watcher after a comment-only save.
			edited := []byte("# editor\n" + source + "debug: false\n" + configFieldTail)
			if err = os.WriteFile(h.settings.path, edited, 0600); err != nil {
				t.Fatal(err)
			}
			first := configFieldRequest(r, "PUT", "/config/routing/strategy", `"fill-first"`, config.SourceETag(edited))
			requireConfigFieldStatus(t, first, 200)
			if strings.Contains(first.Body.String(), "restart_required") || h.currentConfig().AuthDir != active {
				t.Fatal("a newer disk comment replaced the effective auth directory")
			}
			for _, step := range []struct{ method, endpoint, value string }{
				{"PUT", "/config/routing/strategy", `"random"`},
				{"PATCH", "/request-retry", `{"value":2}`},
				{"PUT", "/config.yaml", source + "debug: true\n" + configFieldTail},
			} {
				resp := configFieldRequest(r, step.method, step.endpoint, step.value, h.currentConfig().SourceETag)
				requireConfigFieldStatus(t, resp, 200)
				data, err := os.ReadFile(h.settings.path)
				if err != nil || h.currentConfig().AuthDir != active || h.settings.draft.AuthDir != active ||
					strings.Contains(resp.Body.String(), "restart_required") || bytes.Contains(data, []byte(active)) ||
					!bytes.Contains(data, []byte(source)) || !bytes.HasSuffix(data, []byte(configFieldTail)) {
					t.Fatal("ordinary edit changed the effective or stored auth directory")
				}
			}
			changed := configFieldRequest(r, "PUT", "/config.yaml", "auth-dir: another-location\n"+configFieldTail, h.currentConfig().SourceETag)
			requireConfigFieldStatus(t, changed, 200)
			if !strings.Contains(changed.Body.String(), `"restart_fields":["auth-dir"]`) {
				t.Fatal("an explicit directory change lost its restart requirement")
			}
		})
	}
}

func TestConfigFieldDuplicateCredentialsAndSafeGroupErrors(t *testing.T) {
	for _, provider := range []string{"gemini-api-key", "interactions-api-key"} {
		original := "api-keys: [client-current]\n" + provider + ":\n  - api-key: fixture\n  - api-key: fixture\n    extension: keep\n" + configFieldTail
		h, r := configFieldRouter(t, original, false)
		r.Group(configFieldPrefix, h.Middleware(), h.ConfigMutationMiddleware()).PUT("/api-key-groups", h.PutAPIKeyGroups)
		for _, body := range []string{
			`[{"api-key":"client-removed","providers":["codex"]}]`,
			`[{"api-key":"client-current","providers":["codex"]},{"api-key":"client-current","providers":["claude"]}]`,
		} {
			resp := configFieldRequest(r, "PUT", "/api-key-groups", body, h.currentConfig().SourceETag)
			if resp.Code != 400 || strings.Contains(resp.Body.String(), "client-") {
				t.Fatal("group diagnostic included client credentials or accepted invalid input")
			}
		}
		for _, step := range []struct{ method, path, payload string }{
			{"PATCH", "/request-retry", `{"value":1}`},
			{"PUT", "/config.yaml", original},
			{"PATCH", "/config/request-retry", "4"},
			{"PATCH", "/request-retry", `{"value":2}`},
		} {
			resp := configFieldRequest(r, step.method, step.path, step.payload, h.currentConfig().SourceETag)
			requireConfigFieldStatus(t, resp, 200)
			stored, err := config.ReadConfigFile(h.settings.path)
			if err != nil || !bytes.Contains(stored, []byte("extension: keep")) || !bytes.HasSuffix(stored, []byte(configFieldTail)) {
				t.Fatalf("%s lost the dormant entry or archive", step.path)
			}
			reloaded, err := config.ParseConfigBytes(stored)
			if err != nil || len(reloaded.APICredentialRefs()) != 1 || len(h.currentConfig().APICredentialRefs()) != 1 ||
				reloaded.APICredentialRefs()[0].Management.CredentialID != h.currentConfig().APICredentialRefs()[0].Management.CredentialID {
				t.Fatal("credential identity changed across reload")
			}
		}
	}
}

func TestConfigWriteSpecializedExternalEditWithoutPublication(t *testing.T) {
	for _, fail := range []bool{false, true} {
		h, r := configFieldRouter(t, "request-retry: 1\n"+configFieldTail, false)
		external := []byte("request-retry: 8\n---\narchive: latest\n")
		h.SetRuntimeConfigApplier(func(_ context.Context, candidate *config.Config) (config.RuntimeApplyResult, error) {
			if candidate.RequestRetry == 3 {
				if err := os.WriteFile(h.settings.path, external, 0600); err != nil {
					t.Fatal(err)
				}
				if fail {
					return config.RuntimeApplyResult{}, errors.New("sensitive-fixture")
				}
			}
			return config.RuntimeApplyResult{Applied: true}, nil
		})
		resp := configFieldRequest(r, "PATCH", "/request-retry", `{"value":3}`, h.currentConfig().SourceETag)
		if fail {
			requireConfigFieldStatus(t, resp, 500)
			if !strings.Contains(resp.Body.String(), "rollback_failed") || h.currentConfig().RequestRetry != 1 {
				t.Fatal("failed rollback concealed an intervening edit")
			}
		} else {
			requireConfigFieldStatus(t, resp, 412)
			if h.currentConfig().RequestRetry != 3 || h.currentConfig().SourceETag == config.SourceETag(external) {
				t.Fatal("published an unaccepted version")
			}
		}
		data, err := os.ReadFile(h.settings.path)
		if err != nil || !bytes.Equal(data, external) {
			t.Fatal("overwrote an intervening external edit")
		}
	}
}

func TestConfigWriteRuntimeRestoresBeforeReturningFailure(t *testing.T) {
	const source = "request-retry: 1\n" + configFieldTail
	for _, request := range []struct{ path, value string }{
		{"/request-retry", `{"value":5}`},
		{"/config/request-retry", "5"},
	} {
		h, r := configFieldRouter(t, source, false)
		original := h.currentConfig()
		calls := 0
		h.SetRuntimeConfigApplier(func(_ context.Context, candidate *config.Config) (config.RuntimeApplyResult, error) {
			calls++
			if err := h.SetConfig(candidate); err != nil {
				t.Fatal(err)
			}
			if err := h.SetConfig(original); err != nil {
				t.Fatal(err)
			}
			return config.RuntimeApplyResult{}, errors.New("sensitive-fixture")
		})
		resp := configFieldRequest(r, "PATCH", request.path, request.value, original.SourceETag)
		requireConfigFieldStatus(t, resp, 500)
		data, err := config.ReadConfigFile(h.settings.path)
		if calls != 1 || err != nil || string(data) != source || h.settings.draft.RequestRetry != 1 || h.currentConfig().RequestRetry != 1 ||
			resp.Header().Get("ETag") != original.SourceETag || !strings.Contains(resp.Body.String(), "runtime_update_failed") {
			t.Fatal("did not restore the source or re-applied an already restored runtime")
		}
	}
}

func TestConfigWriteChecksDiskAgainAfterRollbackCallback(t *testing.T) {
	h, r := configFieldRouter(t, "request-retry: 1\n"+configFieldTail, false)
	newer := []byte("request-retry: 7\n" + configFieldTail)
	h.SetRuntimeConfigApplier(func(_ context.Context, cfg *config.Config) (config.RuntimeApplyResult, error) {
		if cfg.RequestRetry == 5 {
			return config.RuntimeApplyResult{}, errors.New("sensitive-fixture")
		}
		return config.RuntimeApplyResult{Applied: true}, os.WriteFile(h.settings.path, newer, 0600)
	})
	resp := configFieldRequest(r, "PATCH", "/request-retry", `{"value":5}`, h.currentConfig().SourceETag)
	requireConfigFieldStatus(t, resp, 500)
	if !strings.Contains(resp.Body.String(), "rollback_failed") || resp.Header().Get("ETag") != config.SourceETag(newer) {
		t.Fatal("reported a complete rollback after a replacement during compensation")
	}
}

func TestConfigWriteReportsIncompleteRuntimeCompensation(t *testing.T) {
	const source = "request-retry: 1\n" + configFieldTail
	for _, publish := range []bool{false, true} {
		h, r := configFieldRouter(t, source, false)
		original := h.currentConfig()
		calls := 0
		h.SetRuntimeConfigApplier(func(_ context.Context, candidate *config.Config) (config.RuntimeApplyResult, error) {
			calls++
			if publish {
				if err := h.SetConfig(candidate); err != nil {
					t.Fatal(err)
				}
				if err := h.SetConfig(original); err != nil {
					t.Fatal(err)
				}
			}
			return config.RuntimeApplyResult{}, errors.Join(errors.New("sensitive-fixture"), config.ErrRuntimeRollbackIncomplete)
		})
		resp := configFieldRequest(r, "PUT", "/config.yaml", "request-retry: 2\n"+configFieldTail, original.SourceETag)
		requireConfigFieldStatus(t, resp, 500)
		data, err := config.ReadConfigFile(h.settings.path)
		if err != nil || string(data) != source || calls != 1 || !strings.Contains(resp.Body.String(), "rollback_failed") {
			t.Fatal("an old snapshot concealed a failed runtime compensation")
		}
	}
}

func TestConfigWriteRetainsEffectiveSettingsPublishedByCallback(t *testing.T) {
	h, r := configFieldRouter(t, "request-retry: 1\nauth-dir: relative\n"+configFieldTail, false)
	resolved := t.TempDir()
	h.SetRuntimeConfigApplier(func(_ context.Context, candidate *config.Config) (config.RuntimeApplyResult, error) {
		candidate.AuthDir = resolved
		return config.RuntimeApplyResult{Applied: true}, h.SetConfig(candidate)
	})
	resp := configFieldRequest(r, "PATCH", "/request-retry", `{"value":2}`, h.currentConfig().SourceETag)
	requireConfigFieldStatus(t, resp, 200)
	onDisk, err := config.LoadConfig(h.settings.path)
	if err != nil || onDisk.AuthDir != "relative" || h.settings.draft.AuthDir != resolved || h.currentConfig().AuthDir != resolved ||
		h.currentConfig().SourceETag != onDisk.SourceETag || h.currentConfig().RequestRetry != 2 {
		t.Fatal("late publication replaced the callback's resolved setting for the same version")
	}
}
