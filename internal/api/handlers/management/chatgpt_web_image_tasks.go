package management

import (
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/imagetasks"
)

type webImageTasks interface {
	ChatGPTWebImageTasksSnapshot() imagetasks.ListSnapshot
	CancelChatGPTWebImageTask(string) (imagetasks.CancelResult, bool)
}

func (h *Handler) webImageTasks() webImageTasks {
	if manager := h.coreAuthRuntimeManager(); manager != nil {
		registered, _ := manager.Executor(chatgptwebauth.Provider)
		tasks, _ := registered.(webImageTasks)
		return tasks
	}
	return nil
}

// GetChatGPTWebImageTasks returns active task diagnostics without upstream identifiers.
func (h *Handler) GetChatGPTWebImageTasks(c *gin.Context) {
	if tasks := h.webImageTasks(); tasks != nil {
		c.JSON(http.StatusOK, tasks.ChatGPTWebImageTasksSnapshot())
		return
	}
	c.JSON(http.StatusOK, imagetasks.ListSnapshot{CollectedAt: time.Now().UTC(), Tasks: []imagetasks.Snapshot{}})
}

// CancelChatGPTWebImageTask cancels one active task without affecting other image work.
func (h *Handler) CancelChatGPTWebImageTask(c *gin.Context) {
	id := strings.TrimSpace(c.Param("id"))
	var result imagetasks.CancelResult
	var found bool
	if tasks := h.webImageTasks(); tasks != nil {
		result, found = tasks.CancelChatGPTWebImageTask(id)
	}
	if !found {
		c.JSON(http.StatusNotFound, gin.H{"error": gin.H{
			"message": "chatgpt web image task not found",
			"type":    "invalid_request_error",
			"code":    "chatgpt_web_image_task_not_found",
		}})
		return
	}
	c.JSON(http.StatusAccepted, result)
}
