package management

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func planTestAccount(name string) map[string]any {
	return map[string]any{"type": "codex", "email": name + "@example.invalid", "access_token": "fixture-" + name, "id_token": testManagementCodexJWT(name, "pro")}
}

func newPlanOwnershipCase(t *testing.T, handler http.HandlerFunc) (*Handler, *coreauth.Manager) {
	t.Helper()
	upstream := httptest.NewServer(handler)
	h, manager, _, _ := newCodexPlanRefreshTestHandler(t, planTestAccount("first"))
	h.credentialResources().planUsageURL = upstream.URL
	t.Cleanup(func() {
		if err := h.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
		upstream.Close()
	})
	return h, manager
}

func postPlanBatch(t *testing.T, h *Handler, mode string) {
	t.Helper()
	w := submitCredentialChange(t, h.StartCodexPlanTypeRefresh, http.MethodPost, gin.H{"mode": mode})
	if w.Code != http.StatusAccepted {
		t.Fatalf("start %s got %d", mode, w.Code)
	}
}

func TestPlanBatchRejectsRecreatedFailure(t *testing.T) {
	var requests atomic.Int32
	h, m := newPlanOwnershipCase(t, func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	})
	postPlanBatch(t, h, "all")
	if !waitForCodexPlanTypeRefreshDone(t, h).CanRetryFailed {
		t.Fatal("fixture did not fail")
	}
	addCodexPlanRefreshTestAuth(t, h, m, "codex-auth.json", planTestAccount("replacement"))
	postPlanBatch(t, h, "failed")
	state := waitForCodexPlanTypeRefreshDone(t, h)
	if requests.Load() != 1 || state.Summary.Skipped != 1 || state.CanRetryFailed || len(state.Results) != 1 || state.Results[0].ErrorCategory != "credential_changed" {
		t.Errorf("retry followed a replacement: requests %d summary %+v", requests.Load(), state.Summary)
	}
}

func TestPlanBatchResumeDoesNotFollowAReplacedCredential(t *testing.T) {
	for _, action := range []string{"resume", "rebind"} {
		t.Run(action, func(t *testing.T) {
			started := make(chan string, 1)
			release := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			var requests atomic.Int32
			h, m := newPlanOwnershipCase(t, func(w http.ResponseWriter, r *http.Request) {
				if requests.Add(1) == 1 {
					started <- r.Header.Get("Chatgpt-Account-Id")
					select {
					case <-release:
					case <-r.Context().Done():
						return
					}
				}
				_, _ = io.WriteString(w, `{"plan_type":"team"}`)
			})
			defer unblock()
			addCodexPlanRefreshTestAuth(t, h, m, "second.json", planTestAccount("second"))
			postPlanBatch(t, h, "all")
			var first string
			select {
			case first = <-started:
			case <-time.After(4 * time.Second):
				t.Fatal("first account was not queried")
			}
			w := submitCredentialChange(t, h.ControlCodexPlanTypeRefresh, http.MethodPatch, gin.H{"action": "pause"})
			if w.Code != 200 {
				t.Fatalf("pause status %d", w.Code)
			}
			unblock()
			waitForCodexPlanTypeRefreshPaused(t, h)
			if action == "rebind" {
				h.SetAuthManager(nil)
				h.SetAuthManager(m)
				w := performManagementRequest(t, http.MethodGet, "/status", "", h.GetCodexPlanTypeRefreshStatus)
				var status codexPlanTypeRefreshTask
				if json.Unmarshal(w.Body.Bytes(), &status) != nil || status.Running || len(status.Results) > 0 || status.State != "idle" {
					t.Error("previous task remained visible after manager change")
				}
				return
			}
			replace := "second.json"
			if first == "second" {
				replace = "codex-auth.json"
			} else if first != "first" {
				t.Fatal("unexpected first target")
			}
			addCodexPlanRefreshTestAuth(t, h, m, replace, planTestAccount("replacement"))
			w = submitCredentialChange(t, h.ControlCodexPlanTypeRefresh, http.MethodPatch, gin.H{"action": "resume"})
			if w.Code != 200 {
				t.Fatalf("resume status %d", w.Code)
			}
			done := waitForCodexPlanTypeRefreshDone(t, h)
			if requests.Load() != 1 || done.Summary.Skipped != 1 {
				t.Errorf("resumed a replaced target: requests %d summary %+v", requests.Load(), done.Summary)
			}
		})
	}
}

func TestPlanBatchCancelInFlightOnRebind(t *testing.T) {
	for _, reason := range []string{"manager", "store", "directory"} {
		t.Run(reason, func(t *testing.T) {
			first := make(chan struct{})
			stopped := make(chan struct{})
			giveUp := make(chan struct{})
			var hits atomic.Int32
			h, m := newPlanOwnershipCase(t, func(w http.ResponseWriter, r *http.Request) {
				if hits.Add(1) == 1 {
					close(first)
					select {
					case <-r.Context().Done():
						close(stopped)
						return
					case <-giveUp:
						return
					}
				}
				_, _ = io.WriteString(w, `{"plan_type":"team"}`)
			})
			defer close(giveUp)
			postPlanBatch(t, h, "all")
			select {
			case <-first:
			case <-time.After(4 * time.Second):
				t.Fatal("first request missing")
			}
			switch reason {
			case "manager":
				h.SetAuthManager(nil)
				h.SetAuthManager(m)
			case "store":
				store, _ := m.CredentialStoreSnapshot()
				m.SetStore(store)
			case "directory":
				prev := h.currentConfig()
				if err := h.SetConfig(&config.Config{AuthDir: t.TempDir()}); err != nil {
					t.Fatal(err)
				}
				if err := h.SetConfig(prev); err != nil {
					t.Fatal(err)
				}
			}
			select {
			case <-stopped:
			case <-time.After(2 * time.Second):
				t.Fatal("upstream request did not stop")
			}
			postPlanBatch(t, h, "all")
			if s := waitForCodexPlanTypeRefreshDone(t, h); s.Summary.Updated != 1 || s.Summary.Processed != 1 {
				t.Errorf("previous task interfered with new task: %+v", s.Summary)
			}
		})
	}
}

func TestPlanBatchIndependentOwners(t *testing.T) {
	type pair struct {
		handler *Handler
		plan    string
	}
	ready := make(chan struct{}, 2)
	resume := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	defer unblock()
	var cases []pair
	for _, plan := range []string{"team", "plus"} {
		h, _ := newPlanOwnershipCase(t, func(w http.ResponseWriter, r *http.Request) {
			ready <- struct{}{}
			select {
			case <-r.Context().Done():
				return
			case <-resume:
			}
			_ = json.NewEncoder(w).Encode(gin.H{"plan_type": plan})
		})
		cases = append(cases, pair{h, plan})
	}
	for _, p := range cases {
		postPlanBatch(t, p.handler, "all")
	}
	for range cases {
		select {
		case <-ready:
		case <-time.After(4 * time.Second):
			t.Fatal("batch cross-blocked another service")
		}
	}
	unblock()
	for _, p := range cases {
		s := waitForCodexPlanTypeRefreshDone(t, p.handler)
		if len(s.Results) != 1 || s.Results[0].PlanTypeAfter != p.plan {
			t.Fatalf("plan delivered to wrong service: wanted %q", p.plan)
		}
	}
}

func TestPlanBatchRotatedGrantNeedsUnchangedAccount(t *testing.T) {
	h, m, _, id := newCodexPlanRefreshTestHandler(t, map[string]any{"type": "codex", "credential_uid": "uid-a", "email": "a@example.invalid", "account_id": "first", "refresh_token": "initial", "access_token": "before"})
	defer func() { _ = h.Shutdown(context.Background()) }()
	expected, _ := m.GetByID(id)
	for _, key := range []string{"email", "account_id", "refresh_token", "access_token", "credential_uid"} {
		current := expected.Clone()
		current.Metadata[key] = "replaced"
		if canMergePlanRefresh(current, expected, true) {
			t.Errorf("ignored changed field %s", key)
		}
	}
}
