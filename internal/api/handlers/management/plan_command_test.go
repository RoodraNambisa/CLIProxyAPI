package management

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

func TestPlanStaleCommandsLeaveReplacementUntouched(t *testing.T) {
	for _, action := range []string{"clear", "retry", "pause", "resume"} {
		t.Run(action, func(t *testing.T) {
			h, _, _ := editFixture(t)
			defer func() { _ = h.Shutdown(t.Context()) }()
			ctrl := &h.credentialView().binding.plans
			_, done, _ := ctrl.start(codexPlanTypeRefreshModeAll, time.Now(), nil)
			ctrl.record(codexPlanTypeRefreshResult{AuthID: "fixture", Name: "demo.json", revision: "current", Status: codexPlanTypeRefreshStatusFailed})
			if action == "pause" || action == "resume" {
				defer close(done)
			} else {
				ctrl.finish(codexPlanTypeRefreshStateCompletedWithErrors)
				close(done)
			}
			method, body, handler := http.MethodDelete, "", gin.HandlerFunc(h.ClearCodexPlanTypeRefresh)
			if action == "retry" {
				method, body, handler = http.MethodPost, `{"mode":"failed"}`, h.StartCodexPlanTypeRefresh
			}
			if action == "pause" || action == "resume" {
				method, body, handler = http.MethodPatch, `{"action":"`+action+`"}`, h.ControlCodexPlanTypeRefresh
			}
			path := "/auth-files/codex/plan-type-refresh"
			before := ctrl.snapshot()
			for _, suffix := range []string{"?task_id=" + uuid.NewString(), "?task_id=", "?task_id=first&task_id=second", "?task_id=" + before.TaskID + "&task_id=" + before.TaskID} {
				r := performManagementRequest(t, method, path+suffix, body, handler)
				var reply codexPlanTypeRefreshTask
				if r.Code != http.StatusConflict || json.Unmarshal(r.Body.Bytes(), &reply) != nil || reply.State != before.State || reply.TaskID == "" || reply.TaskID != before.TaskID {
					t.Fatalf("stale command returned %d", r.Code)
				}
				current := ctrl.snapshot()
				if current.State != before.State || current.PauseWanted != before.PauseWanted || len(current.Results) != 1 || current.StartedAt != before.StartedAt {
					t.Fatal("stale request changed the new job")
				}
			}
		})
	}
}

func TestPlanCommandMatchesOnceAndRejectsPreviousJob(t *testing.T) {
	var ctrl planRefreshController
	job, done, ok := ctrl.start(codexPlanTypeRefreshModeAll, time.Now(), nil)
	if !ok || job.TaskID == "" {
		t.Fatal("missing run identifier")
	}
	condition := planCondition{job.TaskID}
	if state, ok := ctrl.control(codexPlanTypeRefreshActionPause, condition); !ok || !state.PauseWanted {
		t.Fatal("current command rejected")
	}
	ctrl.finish(codexPlanTypeRefreshStateCompleted)
	close(done)
	if _, ok := ctrl.clear(condition); !ok {
		t.Fatal("matching clear failed")
	}
	next, done, ok := ctrl.start(codexPlanTypeRefreshModeAll, job.StartedAt, nil)
	if !ok || next.TaskID == job.TaskID {
		t.Fatal("task identity was reused")
	}
	if _, ok := ctrl.control(codexPlanTypeRefreshActionPause, condition); ok {
		t.Fatal("previous pause affected a new task")
	}
	ctrl.finish(codexPlanTypeRefreshStateCompleted)
	close(done)
}
