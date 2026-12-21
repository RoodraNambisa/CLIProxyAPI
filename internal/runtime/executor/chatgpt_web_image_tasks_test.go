package executor

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/imagetasks"
)

func TestWebImageAdministrativeCancellation(t *testing.T) {
	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(imagetasks.ErrCanceledByAdmin)
	normalized := normalizeChatGPTWebImageTaskCancellation(ctx, context.Canceled)
	var canceledErr *chatGPTWebImageTaskCanceledError
	if !errors.As(normalized, &canceledErr) || !canceledErr.SkipAuthResult() || canceledErr.RetryOtherAuth() || canceledErr.StatusCode() != 499 {
		t.Fatalf("normalized cancellation = %T %v", normalized, normalized)
	}
}

func TestChatGPTWebImageTaskPollContextRetainsOnlyTaskHandle(t *testing.T) {
	registry := imagetasks.NewRegistry(time.Now)
	ctx, handle := registry.Begin(t.Context(), "auth-c")
	pollCtx := newChatGPTWebImageTaskPollContext(ctx)
	if imagetasks.FromContext(pollCtx) != handle {
		t.Fatal("poll context lost the image task handle")
	}
	handle.Finish()
}
