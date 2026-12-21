package management

import (
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/managementdiag"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// Each request uses one credential directory. A late configuration change
// can tighten the disclosure policy, never broaden it.
type accountDisclosure struct {
	level   string
	nameFor func(string) string
}

func (view credentialView) disclosure(latest *config.Config) accountDisclosure {
	level := managementdiag.DetailLevelSafe
	if view.config != nil && latest != nil &&
		view.config.RemoteManagement.Diagnostics.ResolvedDetailLevel() == managementdiag.DetailLevelFull &&
		latest.RemoteManagement.Diagnostics.ResolvedDetailLevel() == managementdiag.DetailLevelFull {
		level = managementdiag.DetailLevelFull
	}
	return accountDisclosure{level: level, nameFor: accountDiagnosticNames(view.manager, level)}
}

func (h *Handler) accountDisclosure(c *gin.Context, view credentialView) (accountDisclosure, bool) {
	latest := h.credentialView()
	if latest.binding != view.binding {
		c.JSON(http.StatusConflict, gin.H{"error": "credential directory changed; refresh and retry"})
		return accountDisclosure{}, false
	}
	return view.disclosure(latest.config), true
}

func (h *Handler) accountDiagnostics(c *gin.Context, clearRecords bool) {
	c.Header("Cache-Control", "no-store")
	view := h.credentialView()
	controller, ok := chatGPTWebAccountInfoControllerForManager(view.manager)
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "chatgpt web account info diagnostics are unavailable"})
		return
	}
	var snapshot chatgptwebauth.AccountInfoDiagnosticsSnapshot
	if clearRecords {
		snapshot = controller.ClearAccountInfoDiagnostics()
	} else {
		snapshot = controller.AccountInfoDiagnosticsSnapshot()
	}
	if policy, ok := h.accountDisclosure(c, view); ok {
		c.JSON(http.StatusOK, policy.diagnostics(snapshot))
	}
}

func (h *Handler) accountQuotaResponses(c *gin.Context, clearRecords bool) {
	c.Header("Cache-Control", "no-store")
	view := h.credentialView()
	controller, ok := chatGPTWebAccountInfoControllerForManager(view.manager)
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "chatgpt web raw quota responses are unavailable"})
		return
	}
	raw, ok := controller.(chatGPTWebAccountInfoRawQuotaController)
	if !ok {
		c.JSON(http.StatusNotImplemented, gin.H{"error": "chatgpt web raw quota responses are unsupported"})
		return
	}
	var snapshot chatgptwebauth.AccountInfoRawQuotaResponsesSnapshot
	if clearRecords {
		snapshot = raw.ClearAccountInfoRawQuotaResponses()
	} else {
		snapshot = raw.AccountInfoRawQuotaResponsesSnapshot()
	}
	if policy, ok := h.accountDisclosure(c, view); ok {
		c.JSON(http.StatusOK, policy.quotaResponses(snapshot))
	}
}

// Resolve once per distinct reference in this read. Do not add account names
// to stored errors or bypass the diagnostic detail policy through a second API.
func accountDiagnosticNames(m *coreauth.Manager, level string) func(string) string {
	names := make(map[string]string)
	return func(index string) string {
		if index == "" || m == nil {
			return ""
		}
		if name, seen := names[index]; seen {
			return name
		}
		name := ""
		if d, ok := m.CredentialDisplayByIndex(index); ok {
			name = d.Name
			if level != managementdiag.DetailLevelFull {
				if strings.Contains(name, "@") {
					name = ""
				} else {
					name, _ = managementdiag.ProcessText(name, level, 512)
				}
			}
			if d.Position != "" {
				if name == "" {
					name = d.Provider
				}
				name += " · #" + d.Position
			}
		}
		names[index] = name
		return name
	}
}

func (policy accountDisclosure) diagnostics(snapshot chatgptwebauth.AccountInfoDiagnosticsSnapshot) chatgptwebauth.AccountInfoDiagnosticsSnapshot {
	detailLevel := policy.level
	records := make([]chatgptwebauth.AccountInfoDiagnosticRecord, len(snapshot.Records))
	copy(records, snapshot.Records)
	snapshot.Records = records
	nameFor := policy.nameFor
	for index := range snapshot.Records {
		record := &snapshot.Records[index]
		record.LastAuthName = nameFor(record.LastAuthIndex)
		record.ErrorMessage, _ = managementdiag.ProcessText(record.ErrorMessage, detailLevel, 4096)
		body, truncated := managementdiag.ProcessResponseBody(record.ResponseBody, detailLevel, 4096)
		record.ResponseBody = body
		record.ResponseBodyTruncated = record.ResponseBodyTruncated || truncated
	}
	return snapshot
}

func (policy accountDisclosure) quotaResponses(snapshot chatgptwebauth.AccountInfoRawQuotaResponsesSnapshot) chatgptwebauth.AccountInfoRawQuotaResponsesSnapshot {
	detailLevel := policy.level
	records := make([]chatgptwebauth.AccountInfoRawQuotaResponseRecord, len(snapshot.Records))
	copy(records, snapshot.Records)
	snapshot.Records = records
	nameFor := policy.nameFor
	for index := range snapshot.Records {
		record := &snapshot.Records[index]
		record.AuthName = nameFor(record.AuthIndex)
		body, truncated := managementdiag.ProcessResponseBody(record.Body, detailLevel, chatgptwebauth.AccountInfoRawQuotaResponseMaxBytes)
		record.Body = body
		record.Truncated = record.Truncated || truncated
		parseError, _ := managementdiag.ProcessText(record.ParseError, detailLevel, 1024)
		record.ParseError = parseError
	}
	return snapshot
}
