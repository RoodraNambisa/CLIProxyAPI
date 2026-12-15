package management

import (
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/proxypool"
)

// Only expose aggregate fields here. Item errors, account names and proxy details
// stay in their original responses.
type managementTaskSummary struct {
	ID          string                 `json:"id"`
	Kind        string                 `json:"kind"`
	Status      string                 `json:"status"`
	Terminal    bool                   `json:"terminal"`
	Cancelable  bool                   `json:"cancelable"`
	Progress    managementTaskProgress `json:"progress"`
	CreatedAt   time.Time              `json:"created_at"`
	StartedAt   *time.Time             `json:"started_at,omitempty"`
	CompletedAt *time.Time             `json:"completed_at,omitempty"`
	Error       *managementTaskError   `json:"error,omitempty"`
}

type managementTaskProgress struct {
	Processed int  `json:"processed"`
	Total     *int `json:"total"` // nil until the workload is known.
	Succeeded int  `json:"succeeded,omitempty"`
	Partial   int  `json:"partial,omitempty"`
	Failed    int  `json:"failed,omitempty"`
	Canceled  int  `json:"canceled,omitempty"`
}

type managementTaskError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (summary managementTaskSummary) withStateFlags() managementTaskSummary {
	switch summary.Status {
	case "completed", "completed_with_errors", "failed", "canceled":
		summary.Terminal = true
	}
	summary.Cancelable = summary.Kind == "account_info_refresh" && (summary.Status == "queued" || summary.Status == "running")
	return summary
}

type accountInfoRefreshResponse struct {
	*chatgptwebauth.AccountInfoRefreshTask
	Summary managementTaskSummary `json:"task_summary"`
}

func accountInfoTaskResponse(task *chatgptwebauth.AccountInfoRefreshTask) accountInfoRefreshResponse {
	summary := managementTaskSummary{
		ID: task.ID, Kind: "account_info_refresh", Status: task.State,
		CreatedAt: task.CreatedAt, StartedAt: task.StartedAt, CompletedAt: task.CompletedAt,
		Progress: managementTaskProgress{
			Processed: task.Processed, Total: &task.Total, Succeeded: task.Succeeded,
			Partial: task.Partial, Failed: task.Failed, Canceled: task.Canceled,
		},
	}
	switch task.State {
	case chatgptwebauth.AccountInfoTaskCompletedWithErrors:
		summary.Error = &managementTaskError{"account_info_refresh_incomplete", "Some accounts could not be fully refreshed."}
	case "failed":
		summary.Error = &managementTaskError{"account_info_refresh_failed", "Account refresh failed."}
	}
	return accountInfoRefreshResponse{task, summary.withStateFlags()}
}

func proxyCheckTaskSummary(task proxypool.CheckTask) managementTaskSummary {
	summary := managementTaskSummary{
		ID: task.ID, Kind: "proxy_pool_check", Status: task.Status,
		CreatedAt: task.CreatedAt, StartedAt: task.StartedAt, CompletedAt: task.CompletedAt,
		Progress: managementTaskProgress{Processed: task.Completed, Succeeded: task.Succeeded, Failed: task.Failed},
	}
	if task.StartedAt != nil || task.Total > 0 || task.Status == proxypool.CheckTaskStatusCompleted {
		summary.Progress.Total = &task.Total
	}
	switch task.Status {
	case proxypool.CheckTaskStatusCompleted:
		if task.Failed > 0 {
			summary.Status = "completed_with_errors"
			summary.Error = &managementTaskError{"proxy_check_incomplete", "One or more proxy checks failed."}
		}
	case proxypool.CheckTaskStatusFailed:
		switch task.ErrorCode {
		case "proxy_configuration_changed":
			summary.Error = &managementTaskError{task.ErrorCode, "The proxy configuration changed during the check."}
		case "proxy_check_canceled":
			summary.Status = "canceled"
			summary.Error = &managementTaskError{task.ErrorCode, "The proxy check was canceled."}
		default:
			summary.Error = &managementTaskError{"proxy_check_failed", "The proxy check failed."}
		}
	}
	return summary.withStateFlags()
}

type proxyCheckTaskListItem struct {
	proxypool.CheckTask
	Summary managementTaskSummary `json:"task_summary"`
}

type usagePruneTaskResponse struct {
	usagePruneTaskSnapshot
	Summary managementTaskSummary `json:"task_summary"`
}

func (task usagePruneTaskSnapshot) response() usagePruneTaskResponse {
	summary := managementTaskSummary{
		ID: task.TaskID, Kind: "usage_prune", Status: task.Status,
		CreatedAt: task.CreatedAt, StartedAt: task.StartedAt, CompletedAt: task.CompletedAt,
		Progress: managementTaskProgress{Processed: task.Processed},
	}
	// The runner only publishes counts when it returns, including after a failed save.
	if task.Status == "completed" || task.DetailCountBefore > 0 {
		summary.Progress.Total = &task.DetailCountBefore
	}
	if task.Status == "failed" {
		switch task.SafeErrorCode {
		case "usage_statistics_unavailable":
			summary.Error = &managementTaskError{task.SafeErrorCode, "Usage statistics are unavailable."}
		case "usage_restore_in_progress":
			summary.Error = &managementTaskError{task.SafeErrorCode, "Usage statistics are still being restored."}
		case "usage_history_not_loaded":
			summary.Error = &managementTaskError{task.SafeErrorCode, usageHistoryNotLoaded}
		case "usage_history_changed":
			summary.Error = &managementTaskError{task.SafeErrorCode, "Usage history changed. Refresh the storage status before cleanup."}
		case "usage_queue_unavailable":
			summary.Error = &managementTaskError{task.SafeErrorCode, "The usage queue is unavailable."}
		case "usage_storage_inspect_failed":
			summary.Error = &managementTaskError{task.SafeErrorCode, "Could not inspect usage storage."}
		case "usage_prune_canceled":
			summary.Status = "canceled"
			summary.Error = &managementTaskError{task.SafeErrorCode, "Usage cleanup was canceled."}
		default:
			summary.Error = &managementTaskError{"usage_prune_failed", "Usage cleanup failed."}
		}
	}
	return usagePruneTaskResponse{task, summary.withStateFlags()}
}

func (history usagePruneTaskHistory) response() gin.H {
	recent := make([]usagePruneTaskResponse, len(history.Recent))
	for i, task := range history.Recent {
		recent[i] = task.response()
	}
	result := gin.H{"recent": recent}
	if history.Active != nil {
		result["active"] = history.Active.response()
	}
	return result
}

// Keep the original error field even when older clients expect a code in it.
func taskRequestError(code, legacy string) gin.H {
	message := legacy
	switch code {
	case "proxy_check_task_active":
		message = "A check is already running for this proxy pool."
	case "proxy_check_task_capacity":
		message = "The proxy check task limit has been reached."
	case "account_info_invalid_request":
		message = "Invalid account refresh request."
	case "account_info_request_too_large":
		message = "The account refresh request exceeds 1 MiB."
	case "account_info_unavailable":
		message = "Account refresh is unavailable."
	case "account_info_auto_refresh_disabled":
		message = "Automatic account refresh is disabled."
	case "account_info_task_limit":
		message = "The account refresh task limit has been reached."
	}
	// Only advise retry after a definite pre-execution capacity rejection.
	// A conflict or uncertain execution outcome must never trigger resubmission.
	retryable := code == "proxy_check_task_capacity" || code == "account_info_task_limit"
	return managementRequestError(code, legacy, message, retryable)
}

func writeActiveTaskConflict(c *gin.Context, code, legacy string, task any, summary managementTaskSummary) {
	body := taskRequestError(code, legacy)
	body["task_id"] = summary.ID
	body["task"] = task
	body["task_summary"] = summary
	c.JSON(http.StatusConflict, body)
}
