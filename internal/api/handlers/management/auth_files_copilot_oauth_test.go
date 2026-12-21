package management

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/tidwall/gjson"
)

type copilotLoginTransport func(*http.Request) (*http.Response, error)

func (f copilotLoginTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type copilotLoginStore struct {
	coreauth.Store
	saved atomic.Pointer[coreauth.Auth]
}

func (s *copilotLoginStore) Save(_ context.Context, a *coreauth.Auth) (string, error) {
	s.saved.Store(a)
	return a.ID, nil
}

func TestCopilotDeviceLogin(t *testing.T) {
	for _, scenario := range []string{"success", "disk", "cancel", "denied", "untrusted", "redirect"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store := &copilotLoginStore{}
				h := &Handler{settings: configurationStore{draft: &config.Config{}}, tokenStore: store}
				const id = "copilot-73.json"
				if scenario == "disk" {
					dir := t.TempDir()
					h.settings.draft.AuthDir = dir
					fileStore := sdkAuth.NewFileTokenStore()
					fileStore.SetBaseDir(dir)
					h.tokenStore = fileStore
					h.authManager = coreauth.NewManager(fileStore, nil, nil)
					data := []byte(`{"type":"copilot","account_id":"73","disabled":true,"proxy_url":"direct","prefix":"ops","access_token":"old","base_url":"https://api.individual.githubcopilot.com"}`)
					if err := os.WriteFile(filepath.Join(dir, id), data, 0600); err != nil {
						t.Fatal(err)
					}
				}
				polls := 0
				client := &http.Client{Transport: copilotLoginTransport(func(r *http.Request) (*http.Response, error) {
					var body string
					switch r.URL.String() {
					case "https://github.com/login/device/code":
						if r.FormValue("scope") != "read:user" {
							t.Error("invalid scope")
						}
						body = `{"device_code":"private-code","user_code":"ABC-1","verification_uri":"https://github.com/login/device","expires_in":900,"interval":1}`
						if scenario == "redirect" {
							return &http.Response{StatusCode: 302, Header: http.Header{"Location": {"https://example.invalid/"}}, Body: http.NoBody}, nil
						}
					case "https://github.com/login/oauth/access_token":
						if r.FormValue("device_code") != "private-code" {
							t.Error("invalid device code")
						}
						polls++
						switch polls {
						case 1:
							body = `{"error":"authorization_pending"}`
						case 2:
							body = `{"error":"slow_down"}`
						default:
							body = `{"access_token":"fixture-github"}`
							if scenario == "denied" {
								body = `{"error":"access_denied"}`
							}
						}
					case "https://api.github.com/user":
						body = `{"login":"octo","id":73}`
					case "https://api.github.com/copilot_internal/v2/token":
						if r.Header.Get("Authorization") != "Bearer fixture-github" {
							t.Error("missing GitHub authorization")
						}
						endpoint := "https://api.business.githubcopilot.com"
						if scenario == "untrusted" {
							endpoint = "https://example.invalid"
						}
						body = fmt.Sprintf(`{"token":"fixture-inference","expires_at":%d,"endpoints":{"api":%q}}`, time.Now().Unix()+1800, endpoint)
					default:
						t.Errorf("unexpected URL %s", r.URL)
					}
					return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body))}, nil
				})}
				w := httptest.NewRecorder()
				c, _ := gin.CreateTestContext(w)
				c.Request = httptest.NewRequest("GET", "/copilot-auth-url", nil)
				h.startCopilotDeviceLogin(c, client)
				if scenario == "redirect" {
					if w.Code != 502 {
						t.Fatal(w.Code)
					}
					return
				}
				resp := gjson.Parse(w.Body.String())
				state := resp.Get("state").String()
				defer CompleteOAuthSession(state)
				if w.Code != 200 || !IsOAuthSessionPending(state, "copilot") || resp.Get("user_code").String() != "ABC-1" || strings.Contains(w.Body.String(), "private-code") {
					t.Fatal(w.Body.String())
				}
				if scenario == "cancel" && !CancelOAuthSession(state) {
					t.Fatal("cancel")
				}
				time.Sleep(7 * time.Second)
				synctest.Wait()
				if store.saved.Load() != nil {
					t.Fatal("slow_down ignored")
				}
				time.Sleep(3 * time.Second)
				synctest.Wait()
				_, status, ok := GetOAuthSession(state)
				if scenario == "disk" {
					raw, err := os.ReadFile(filepath.Join(h.settings.draft.AuthDir, id))
					if ok || err != nil || !gjson.GetBytes(raw, "disabled").Bool() || gjson.GetBytes(raw, "prefix").Str != "ops" || gjson.GetBytes(raw, "proxy_url").Str != "direct" {
						t.Fatalf("device re-login lost disk settings: %s %v", status, err)
					}
					current, found := h.authManager.GetByID(id)
					if !found || !current.Disabled || current.ProxyURL != "direct" || current.Metadata["access_token"] != "fixture-inference" || current.Metadata["refresh_token"] != "fixture-github" || current.Metadata["base_url"] != "https://api.business.githubcopilot.com" {
						t.Fatal("runtime login was not refreshed")
					}
					return
				}
				if scenario != "success" {
					if store.saved.Load() != nil || !ok || status == "" || strings.Contains(status, "fixture") {
						t.Fatalf("failure status %q", status)
					}
					return
				}
				a := store.saved.Load()
				if ok || a == nil || a.ID != "copilot-73.json" || a.Metadata["access_token"] != "fixture-inference" || a.Metadata["refresh_token"] != "fixture-github" || a.Metadata["username"] != "octo" || a.Metadata["base_url"] != "https://api.business.githubcopilot.com" {
					t.Fatal("incorrect saved auth")
				}
				if kind, account := a.AccountInfo(); kind != "oauth" || account != "octo" {
					t.Fatal("incorrect account summary")
				}
			})
		})
	}
}
