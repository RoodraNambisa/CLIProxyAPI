package cliproxy

import (
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
)

func TestUsageWriterWaitsForPreviousOwner(t *testing.T) {
	var loop usageWriterLoop
	ctx, first := loop.begin()
	stopped := make(chan struct{})
	go func() { loop.stop(); close(stopped) }()
	select {
	case <-ctx.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("writer not canceled")
	}
	if _, done := loop.begin(); done != nil {
		t.Fatal("second writer started before the old writer drained")
	}
	close(first)
	<-stopped
	_, second := loop.begin()
	if second == nil || first == second {
		t.Fatal("could not restart after join")
	}
	close(second)
	loop.stop()
}

func TestUsageRecoveryRetainsFailedAttemptUntilDrain(t *testing.T) {
	var state usageRestoreState
	_, first := state.begin()
	state.complete(first, false, usage.StatisticsStorageSnapshot{}, usage.MergeResult{}, "read_error")
	if _, done := state.begin(); done != nil {
		t.Fatal("restore overlapped cleanup of the previous attempt")
	}
	if !state.checkpoint().needsSidecar {
		t.Fatal("failed restore allowed overwriting the original")
	}
	close(first)
	_, second := state.begin()
	if second == nil {
		t.Fatal("retry rejected after cleanup")
	}
	state.complete(first, true, usage.StatisticsStorageSnapshot{}, usage.MergeResult{Added: 999}, "")
	snapshot := state.snapshot(true)
	if snapshot.Status != "running" || snapshot.Added != 0 || !snapshot.NeedsSidecar {
		t.Fatal("late notification changed the retry")
	}
	state.complete(second, true, usage.StatisticsStorageSnapshot{}, usage.MergeResult{Added: 3}, "")
	close(second)
	if state.stop() || state.snapshot(true).Added != 3 {
		t.Fatal("did not retain the successful restore")
	}
	if _, done := state.begin(); done != nil {
		t.Fatal("applied the same snapshot twice")
	}
}
