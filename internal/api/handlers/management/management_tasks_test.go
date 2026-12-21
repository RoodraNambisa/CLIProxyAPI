package management

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/proxypool"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/tidwall/gjson"
)

// Read the same wire fields for every task, independently of the Go response types.
func checkTaskSummary(t *testing.T, response *httptest.ResponseRecorder, prefix, kind, id, status string) gjson.Result {
	t.Helper()
	summary := gjson.GetBytes(response.Body.Bytes(), prefix+"task_summary")
	terminal := status != "queued" && status != "running" && status != "canceling"
	cancelable := kind == "account_info_refresh" && (status == "running" || status == "queued")
	if summary.Get("kind").Str != kind || summary.Get("id").Str != id || id == "" ||
		summary.Get("status").Str != status || !summary.Get("terminal").Exists() || summary.Get("terminal").Bool() != terminal ||
		!summary.Get("cancelable").Exists() || summary.Get("cancelable").Bool() != cancelable ||
		summary.Get("progress.processed").Type != gjson.Number || !summary.Get("progress.total").Exists() ||
		summary.Get("created_at").Str == "" || response.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("unexpected %s summary for %s: %s", kind, status, response.Body.String())
	}
	for _, field := range []string{"results", "name", "auth_index", "proxy_url", "policy", "pool", "force"} {
		if summary.Get(field).Exists() {
			t.Fatalf("unexpected %s in summary: %s", field, summary.Raw)
		}
	}
	return summary
}

func checkTaskRequestError(t *testing.T, response *httptest.ResponseRecorder, status int, code, activeID string) {
	t.Helper()
	body := gjson.ParseBytes(response.Body.Bytes())
	if response.Code != status || body.Get("code").Str != code || body.Get("error").Str == "" ||
		body.Get("message").Str == "" || body.Get("message").Str == code || body.Get("task_id").Str != activeID ||
		body.Get("task_summary").Exists() != (activeID != "") || body.Get("task.task_id").Str != activeID {
		t.Fatalf("unexpected %d/%s response: %d %s", status, code, response.Code, body.Raw)
	}
}

func TestManagementTaskAccountSnapshotsAndErrors(t *testing.T) {
	manager := coreauth.NewManager(nil, nil, nil)
	executor := &accountInfoControllerTestExecutor{}
	manager.RegisterExecutor(executor)
	handler := &Handler{settings: configurationStore{draft: &config.Config{}}, authManager: manager}
	router := gin.New()
	router.POST("/tasks", handler.StartChatGPTWebAccountInfoRefreshTask)
	router.GET("/tasks/:id", handler.GetChatGPTWebAccountInfoRefreshTask)
	router.DELETE("/tasks/:id", handler.CancelChatGPTWebAccountInfoRefreshTask)
	request := func(method, path, body string) *httptest.ResponseRecorder {
		recorder := httptest.NewRecorder()
		router.ServeHTTP(recorder, httptest.NewRequest(method, path, strings.NewReader(body)))
		return recorder
	}
	const id = "account-info-task"
	const kind = "account_info_refresh"
	created := request(http.MethodPost, "/tasks", `{"names":["missing.json"]}`)
	if created.Code != http.StatusAccepted || gjson.GetBytes(created.Body.Bytes(), "state").Str != "completed_with_errors" {
		t.Fatalf("legacy account task = %d %s", created.Code, created.Body.String())
	}
	summary := checkTaskSummary(t, created, "", kind, id, "completed_with_errors")
	if summary.Get("error.code").Str != "account_info_refresh_incomplete" || summary.Get("error.message").Str == "" ||
		summary.Get("progress.failed").Int() != 1 || summary.Get("progress.total").Int() != 1 || strings.Contains(summary.Raw, "missing.json") {
		t.Fatalf("unexpected account failure: %s", summary.Raw)
	}

	for _, state := range []string{"queued", "running", "canceling", "canceled", "completed"} {
		executor.tasks[id] = &chatgptwebauth.AccountInfoRefreshTask{
			ID: id, State: state, CreatedAt: time.Now(), Total: 2,
		}
		method := http.MethodGet
		if state == "canceling" || state == "canceled" {
			method = http.MethodDelete
		}
		result := request(method, "/tasks/"+id, "")
		if result.Code != http.StatusOK || gjson.GetBytes(result.Body.Bytes(), "id").Str != id {
			t.Fatalf("account snapshot = %d %s", result.Code, result.Body.String())
		}
		checkTaskSummary(t, result, "", kind, id, state)
	}
	checkTaskRequestError(t, request(http.MethodDelete, "/tasks/gone", ""), 404, "account_info_task_not_found", "")
	checkTaskRequestError(t, request(http.MethodPost, "/tasks", `{"unexpected":false}`), 400, "account_info_invalid_request", "")
	executor.startErr = chatgptwebauth.ErrAccountInfoAutoRefreshDisabled
	checkTaskRequestError(t, request(http.MethodPost, "/tasks", `{"names":["a.json"]}`), 409, "account_info_auto_refresh_disabled", "")
	executor.startErr = chatgptwebauth.ErrAccountInfoTaskLimitReached
	checkTaskRequestError(t, request(http.MethodPost, "/tasks", `{"names":["a.json"]}`), 429, "account_info_task_limit", "")
}

func TestManagementTaskRequestFailuresDoNotExposeActiveTasks(t *testing.T) {
	manager := newProxyRuntimeTestManager(t, proxyRuntimeTestConfig("http://127.0.0.1:1"))
	t.Cleanup(manager.Stop)
	handler := &Handler{proxyPoolManager: manager}
	router := proxyRuntimeTestRouter(handler)
	router.GET("/usage/prune/:task_id", handler.GetUsagePruneTask)
	router.POST("/usage/prune", handler.PruneUsageHistory)
	for _, tc := range []struct {
		method, path, body string
		status             int
		code               string
	}{
		{http.MethodPost, "/proxy-pools/runtime/check-tasks", `{"sample":0}`, 400, "proxy_check_invalid_sample"},
		{http.MethodGet, "/proxy-pools/missing/check-tasks", "", 404, "proxy_pool_not_found"},
		{http.MethodGet, "/proxy-pools/runtime/check-tasks/gone", "", 404, "proxy_check_task_not_found"},
		{http.MethodGet, "/usage/prune/gone", "", 404, "usage_prune_task_not_found"},
		{http.MethodPost, "/usage/prune", "", 503, "usage_statistics_unavailable"},
	} {
		result := performProxyRuntimeRequest(t, router, tc.method, tc.path, tc.body)
		checkTaskRequestError(t, result, tc.status, tc.code, "")
	}
}

func TestManagementTaskErrorsUseOnlySafeCodes(t *testing.T) {
	const private = "private-runner-detail"
	for _, tc := range []struct {
		summary      managementTaskSummary
		status, code string
	}{
		{usagePruneTaskSnapshot{Status: "failed", SafeErrorCode: private}.response().Summary, "failed", "usage_prune_failed"},
		{usagePruneTaskSnapshot{Status: "failed", SafeErrorCode: "usage_queue_unavailable"}.response().Summary, "failed", "usage_queue_unavailable"},
		{usagePruneTaskSnapshot{Status: "failed", SafeErrorCode: "usage_prune_canceled"}.response().Summary, "canceled", "usage_prune_canceled"},
		{proxyCheckTaskSummary(proxypool.CheckTask{Status: "failed", ErrorCode: private}), "failed", "proxy_check_failed"},
		{proxyCheckTaskSummary(proxypool.CheckTask{Status: "failed", ErrorCode: "proxy_check_canceled"}), "canceled", "proxy_check_canceled"},
		{proxyCheckTaskSummary(proxypool.CheckTask{Status: "completed", Total: 1, Completed: 1, Failed: 1,
			Results: []proxypool.CheckResult{{Message: private, ProxyURL: private}}}), "completed_with_errors", "proxy_check_incomplete"},
	} {
		s := tc.summary
		raw, err := json.Marshal(s)
		if err != nil || strings.Contains(string(raw), private) || !s.Terminal || s.Cancelable || s.Status != tc.status ||
			s.Error == nil || s.Error.Code != tc.code || s.Error.Message == "" {
			t.Errorf("unexpected %s summary: %s, error=%v", tc.code, raw, err)
		}
	}
}

func TestManagementTaskRetryAdvice(t *testing.T) {
	for _, tc := range []struct {
		code  string
		retry bool
	}{
		{"account_info_task_limit", true}, {"proxy_check_task_capacity", true},
		{"proxy_check_create_failed", false}, {"proxy_check_task_active", false},
		{"usage_prune_in_progress", false}, {"usage_restore_in_progress", false},
		{"usage_prune_task_not_found", false}, {"account_info_auto_refresh_disabled", false},
	} {
		body := taskRequestError(tc.code, "preserved")
		if body["retryable"] != tc.retry || body["code"] != tc.code || body["error"] != "preserved" {
			t.Errorf("unexpected retry guidance for %s: %v", tc.code, body)
		}
	}
}
