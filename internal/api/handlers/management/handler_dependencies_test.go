package management

import (
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
)

func TestReportingAndCredentialCallbacksCanReenterDuringRuntimeUpdate(t *testing.T) {
	h := &Handler{}
	h.SetUsageRestoreStatusProvider(func() usage.RestoreRuntimeSnapshot {
		h.SetUsageRestoreStatusProvider(nil)
		return usage.RestoreRuntimeSnapshot{Status: "ready"}
	})
	h.SetChatGPTWebDeadAuthDeleteCountProvider(func() uint64 {
		h.SetChatGPTWebDeadAuthDeleteCountProvider(nil)
		return 3
	})
	// Runtime replacement can be waiting for in-flight callbacks to finish.
	h.mu.Lock()
	defer h.mu.Unlock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		snapshot := h.credentialHooks()
		if snapshot.deletedCount == nil || snapshot.deletedCount() != 3 || h.credentialHooks().deletedCount != nil {
			t.Error("stale callback after replacement")
		}
		if h.usageRestoreStatusSnapshot().Status != "ready" || h.usageRestoreStatusSnapshot().Status != "unavailable" {
			t.Error("restore callback not replaced")
		}
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("reporting or credential callback blocked on unrelated state")
	}
}
