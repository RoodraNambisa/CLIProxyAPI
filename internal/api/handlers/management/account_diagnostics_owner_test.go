package management

import (
	"net/http"
	"strings"
	"testing"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

type changingDiagnosticReader struct {
	*accountInfoControllerTestExecutor
	duringRead func()
}

func (r *changingDiagnosticReader) AccountInfoDiagnosticsSnapshot() chatgptwebauth.AccountInfoDiagnosticsSnapshot {
	r.duringRead()
	return r.accountInfoControllerTestExecutor.AccountInfoDiagnosticsSnapshot()
}

func TestAccountDiagnosticsKeepsStricterLevelAcrossReload(t *testing.T) {
	for _, firstFull := range []bool{false, true} {
		t.Run(map[bool]string{true: "tighten", false: "relax"}[firstFull], func(t *testing.T) {
			m := coreauth.NewManagerWithIsolatedModels(nil, nil, nil)
			a, err := m.Register(coreauth.WithSkipPersist(t.Context()), &coreauth.Auth{Provider: "chatgpt-web", ID: "fixture", FileName: "fixture.json", Metadata: map[string]any{"email": "fixture@example.invalid", "access_token": "synthetic"}})
			if err != nil {
				t.Fatal(err)
			}
			cfg := func(full bool) *config.Config {
				c := &config.Config{}
				if full {
					c.RemoteManagement.Diagnostics.DetailLevel = config.ManagementDiagnosticsDetailFull
				}
				return c
			}
			h := NewHandlerWithoutConfigFilePath(cfg(firstFull), m)
			defer h.Shutdown(t.Context())
			reader := &changingDiagnosticReader{accountInfoControllerTestExecutor: &accountInfoControllerTestExecutor{}, duringRead: func() {
				if err := h.SetConfig(cfg(!firstFull)); err != nil {
					t.Fatal(err)
				}
			}}
			reader.diagnostics.Records = []chatgptwebauth.AccountInfoDiagnosticRecord{{LastAuthIndex: a.Index}}
			m.RegisterExecutor(reader)
			c, w := newChatGPTWebAccountInfoRequest(http.MethodGet, "")
			h.GetChatGPTWebAccountInfoDiagnostics(c)
			if w.Code != http.StatusOK || strings.Contains(w.Body.String(), "fixture@example.invalid") {
				t.Errorf("unexpected disclosure across detail level change, HTTP %d", w.Code)
			}
		})
	}
}
