package executor

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/imagetasks"
)

func (e *ChatGPTWebExecutor) imageTaskRegistry() *imagetasks.Registry {
	e.imageTasksOnce.Do(func() { e.imageTasks = imagetasks.NewRegistry(nil) })
	return e.imageTasks
}

func (e *ChatGPTWebExecutor) ChatGPTWebImageTasksSnapshot() imagetasks.ListSnapshot {
	snapshot := e.imageTaskRegistry().Snapshot()
	images := config.ChatGPTWebImageConfig{}
	if cfg := e.configSnapshot(); cfg != nil {
		images = cfg.Images.ChatGPTWeb
	}
	snapshot.RegistryCapacity = max(1, images.Resolved().MaxInFlight)
	return snapshot
}

func (e *ChatGPTWebExecutor) CancelChatGPTWebImageTask(id string) (imagetasks.CancelResult, bool) {
	return e.imageTaskRegistry().Cancel(id)
}

type chatGPTWebImageTaskCanceledError struct {
	cause error
}

func (err *chatGPTWebImageTaskCanceledError) Error() string {
	payload, _ := json.Marshal(map[string]any{"error": map[string]any{
		"message":       "chatgpt web image task was canceled by an administrator",
		"type":          "request_canceled",
		"code":          "chatgpt_web_image_task_canceled",
		"failure_stage": "canceled",
	}})
	return string(payload)
}

func (err *chatGPTWebImageTaskCanceledError) Unwrap() error {
	if err == nil || err.cause == nil {
		return context.Canceled
	}
	return err.cause
}

func (*chatGPTWebImageTaskCanceledError) StatusCode() int { return 499 }

func (*chatGPTWebImageTaskCanceledError) SkipAuthResult() bool { return true }

func (*chatGPTWebImageTaskCanceledError) RetryOtherAuth() bool { return false }

func (*chatGPTWebImageTaskCanceledError) ExecutionResultErrorCode() string {
	return "chatgpt_web_image_task_canceled"
}

func (*chatGPTWebImageTaskCanceledError) ChatGPTWebFailureStage() string { return "canceled" }

func normalizeChatGPTWebImageTaskCancellation(ctx context.Context, err error) error {
	if err == nil || ctx == nil || !errors.Is(context.Cause(ctx), imagetasks.ErrCanceledByAdmin) {
		return err
	}
	var existing *chatGPTWebImageTaskCanceledError
	if errors.As(err, &existing) {
		return err
	}
	return &chatGPTWebImageTaskCanceledError{cause: err}
}
