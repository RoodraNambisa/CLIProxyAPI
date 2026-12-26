package executor

import (
	"strings"
	"time"

	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// Drive retries synchronously when testing a single account's slot,
// cancellation or backoff in isolation from the production scheduler.
func (e *ChatGPTWebExecutor) runBackgroundRelogin(expected *cliproxyauth.Auth) {
	if e == nil || expected == nil {
		return
	}
	task := &chatGPTWebReloginQueueTask{
		authID:        strings.TrimSpace(expected.ID),
		instanceID:    strings.TrimSpace(expected.RuntimeInstanceID()),
		generationKey: chatGPTWebReloginGenerationKey(expected),
		attempt:       1,
		dueAt:         e.currentTime(),
		heapIndex:     -1,
	}
	if task.authID == "" || task.generationKey == "" {
		return
	}
	ctx := e.lifecycleContext()
	for {
		if !e.attemptBackgroundRelogin(ctx, task, reloginDirect) {
			return
		}
		delay := task.dueAt.Sub(e.currentTime())
		if delay <= 0 {
			continue
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			stopChatGPTWebReloginTimer(timer)
			return
		case <-timer.C:
		}
	}
}
