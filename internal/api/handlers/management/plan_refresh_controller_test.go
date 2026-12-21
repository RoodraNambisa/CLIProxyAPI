package management

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

func TestPlanRefreshStopsWhilePaused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var ctrl planRefreshController
		_, done, ok := ctrl.start(codexPlanTypeRefreshModeAll, time.Now(), nil)
		if !ok || done == nil {
			t.Fatal("start failed")
		}
		if _, accepted := ctrl.control(codexPlanTypeRefreshActionPause, nil); !accepted {
			t.Fatal("pause rejected")
		}
		ctx, cancel := context.WithCancel(t.Context())
		go func() {
			defer close(done)
			if ctrl.resumeOrStop(ctx) {
				t.Error("shutdown resumed an account operation")
			}
			ctrl.finish(codexPlanTypeRefreshStateFailed)
		}()
		synctest.Wait()
		if !ctrl.snapshot().Paused {
			t.Fatal("did not pause")
		}
		if _, ch, ok := ctrl.start(codexPlanTypeRefreshModeAll, time.Now(), nil); ok || ch != nil {
			t.Fatal("overlapping run accepted")
		}
		cancel()
		<-done
		if snapshot := ctrl.snapshot(); snapshot.Running || snapshot.Paused || snapshot.PauseWanted {
			t.Fatal("task left active after cancellation")
		}
	})
}

func TestPlanRefreshSnapshotsDetachResults(t *testing.T) {
	var ctrl planRefreshController
	_, done, _ := ctrl.start(codexPlanTypeRefreshModeAll, time.Now(), nil)
	ctrl.record(codexPlanTypeRefreshResult{Name: "fixture", AuthID: "entry", revision: "first", Status: codexPlanTypeRefreshStatusFailed})
	ctrl.finish(codexPlanTypeRefreshStateCompletedWithErrors)
	close(done)
	first := ctrl.snapshot()
	first.Results[0].Name = "updated"
	second := ctrl.snapshot()
	if second.Results[0].Name != "fixture" || second.doneCh != nil || second.cancelCh != nil || !second.CanRetryFailed {
		t.Fatal("mutable state leaked into the snapshot")
	}
}

func TestPlanRetryRequiresOriginalTarget(t *testing.T) {
	changed := codexPlanTypeRefreshResult{Name: "changed.json", AuthID: "changed", revision: "prev", Status: codexPlanTypeRefreshStatusFailed, ErrorCategory: "credential_changed"}
	missing := codexPlanTypeRefreshResult{Name: "unknown.json", Status: codexPlanTypeRefreshStatusFailed}
	unusable := []codexPlanTypeRefreshResult{changed, missing}
	if codexPlanTypeRefreshHasFailedResult(unusable) || len(failedPlanTargets(unusable)) > 0 {
		t.Fatal("conflicts or unbound results must not offer retry")
	}
}
