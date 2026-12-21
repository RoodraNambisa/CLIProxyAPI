package management

import (
	"context"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// Keep task transitions independent of HTTP and account I/O. A completion
// channel identifies one generation even when a clear races the next run.
type planRefreshController struct {
	mu   sync.Mutex
	task codexPlanTypeRefreshTask
}

// A command and its precondition are evaluated under the same task lock.
// Old clients omit the condition. Invalid or repeated values never match.
type planCondition []string

func (requested planCondition) matches(id string) bool {
	return requested == nil || (len(requested) == 1 && id != "" && requested[0] == id)
}

func (ctrl *planRefreshController) start(mode string, startedAt time.Time, requested planCondition) (codexPlanTypeRefreshTask, chan struct{}, bool) {
	ctrl.mu.Lock()
	defer ctrl.mu.Unlock()
	if !requested.matches(ctrl.task.TaskID) || ctrl.task.Running {
		return ctrl.snapshotLocked(), nil, false
	}
	var targets []planRefreshTarget
	if mode == codexPlanTypeRefreshModeFailed {
		targets = failedPlanTargets(ctrl.task.Results)
		if len(targets) == 0 {
			return ctrl.snapshotLocked(), nil, true
		}
	}
	done := make(chan struct{})
	ctrl.task = codexPlanTypeRefreshTask{
		TaskID: uuid.NewString(), State: codexPlanTypeRefreshStateRunning, Running: true, Mode: mode, StartedAt: startedAt,
		Results: make([]codexPlanTypeRefreshResult, 0), cancelCh: make(chan struct{}), doneCh: done,
		retryTargets: targets,
	}
	return ctrl.snapshotLocked(), done, true
}

func (ctrl *planRefreshController) control(action string, requested planCondition) (codexPlanTypeRefreshTask, bool) {
	ctrl.mu.Lock()
	defer ctrl.mu.Unlock()
	if !requested.matches(ctrl.task.TaskID) || !ctrl.task.Running || ctrl.task.cancelRequested {
		return ctrl.snapshotLocked(), false
	}
	if action == codexPlanTypeRefreshActionPause {
		ctrl.task.PauseWanted = true
	} else if action == codexPlanTypeRefreshActionResume {
		if ch := ctrl.task.resumeCh; ch != nil {
			close(ch)
			ctrl.task.resumeCh = nil
		}
		ctrl.task.PauseWanted = false
		ctrl.task.Paused = false
		ctrl.task.State = codexPlanTypeRefreshStateRunning
	} else {
		return codexPlanTypeRefreshTask{}, false
	}
	return ctrl.snapshotLocked(), true
}

func (ctrl *planRefreshController) clear(requested planCondition) (codexPlanTypeRefreshTask, bool) {
	ctrl.mu.Lock()
	if !requested.matches(ctrl.task.TaskID) {
		snapshot := ctrl.snapshotLocked()
		ctrl.mu.Unlock()
		return snapshot, false
	}
	if ctrl.task.Running {
		if !ctrl.task.Paused || ctrl.task.PauseWanted {
			snapshot := ctrl.snapshotLocked()
			ctrl.mu.Unlock()
			return snapshot, false
		}
		done := ctrl.task.doneCh
		if !ctrl.task.cancelRequested {
			ctrl.task.cancelRequested = true
			if ctrl.task.cancelCh != nil {
				close(ctrl.task.cancelCh)
			}
		}
		ctrl.mu.Unlock()
		if done != nil {
			<-done
		}
		ctrl.mu.Lock()
		if ctrl.task.doneCh != done || !ctrl.task.cancelRequested {
			snapshot := ctrl.snapshotLocked()
			ctrl.mu.Unlock()
			return snapshot, true
		}
	}
	ctrl.task = codexPlanTypeRefreshTask{State: codexPlanTypeRefreshStateIdle, Results: make([]codexPlanTypeRefreshResult, 0)}
	snapshot := ctrl.snapshotLocked()
	ctrl.mu.Unlock()
	return snapshot, true
}

func (ctrl *planRefreshController) snapshot() codexPlanTypeRefreshTask {
	ctrl.mu.Lock()
	defer ctrl.mu.Unlock()
	return ctrl.snapshotLocked()
}

func (ctrl *planRefreshController) snapshotLocked() codexPlanTypeRefreshTask {
	snapshot := ctrl.task
	if strings.TrimSpace(snapshot.State) == "" {
		snapshot.State = codexPlanTypeRefreshStateIdle
	}
	if len(snapshot.Results) == 0 {
		snapshot.Results = make([]codexPlanTypeRefreshResult, 0)
	} else {
		snapshot.Results = append([]codexPlanTypeRefreshResult(nil), snapshot.Results...)
	}
	snapshot.retryTargets = nil
	snapshot.resumeCh = nil
	snapshot.cancelCh = nil
	snapshot.doneCh = nil
	snapshot.cancelRequested = false
	snapshot.CanRetryFailed = !snapshot.Running && codexPlanTypeRefreshHasFailedResult(snapshot.Results)
	return snapshot
}

// Keep only ownership evidence while paused or awaiting an explicit retry.
// Never retain whole credential snapshots in the task or follow a new
// account registered under a previously selected name.
type planRefreshTarget struct {
	id, name, revision string
}

func planTarget(a *coreauth.Auth) planRefreshTarget {
	return planRefreshTarget{id: a.ID, name: codexPlanTypeRefreshName(a), revision: a.ManagementEditRevision()}
}

func (r codexPlanTypeRefreshResult) retryable() bool {
	return r.Status == codexPlanTypeRefreshStatusFailed && r.ErrorCategory != "credential_changed" && r.AuthID != "" && r.revision != ""
}

func failedPlanTargets(results []codexPlanTypeRefreshResult) []planRefreshTarget {
	var targets []planRefreshTarget
	for _, result := range results {
		if result.retryable() {
			targets = append(targets, planRefreshTarget{id: result.AuthID, name: result.Name, revision: result.revision})
		}
	}
	return targets
}

func codexPlanTypeRefreshHasFailedResult(results []codexPlanTypeRefreshResult) bool {
	for _, result := range results {
		if result.retryable() {
			return true
		}
	}
	return false
}

func (ctrl *planRefreshController) targets(ctx context.Context, manager *coreauth.Manager) []planRefreshTarget {
	ctrl.mu.Lock()
	if ctrl.task.Mode == codexPlanTypeRefreshModeFailed {
		retry := ctrl.task.retryTargets
		ctrl.task.retryTargets = nil
		ctrl.mu.Unlock()
		return retry
	}
	ctrl.mu.Unlock()
	candidates := manager.AuthsForProviders("codex")
	targets := make([]planRefreshTarget, 0, len(candidates))
	for _, a := range candidates {
		if ctx.Err() != nil {
			return nil
		}
		if isCodexPlanTypeRefreshEligibleAuth(a) {
			targets = append(targets, planTarget(a))
		}
	}
	return targets
}

func (ctrl *planRefreshController) resumeOrStop(ctx context.Context) bool {
	for {
		if ctx.Err() != nil {
			return false
		}
		ctrl.mu.Lock()
		if !ctrl.task.Running {
			ctrl.mu.Unlock()
			return false
		}
		if ctrl.task.cancelRequested {
			ctrl.mu.Unlock()
			return false
		}
		if !ctrl.task.PauseWanted && !ctrl.task.Paused {
			ctrl.mu.Unlock()
			return true
		}
		ctrl.task.State = codexPlanTypeRefreshStatePaused
		ctrl.task.Paused = true
		ctrl.task.PauseWanted = false
		ctrl.task.CurrentName = ""
		resumeCh := ctrl.task.resumeCh
		if resumeCh == nil {
			resumeCh = make(chan struct{})
			ctrl.task.resumeCh = resumeCh
		}
		cancelCh := ctrl.task.cancelCh
		ctrl.mu.Unlock()
		select {
		case <-ctx.Done():
			return false
		case <-resumeCh:
		case <-cancelCh:
			return false
		}
	}
}

func isCodexPlanTypeRefreshEligibleAuth(auth *coreauth.Auth) bool {
	if auth == nil {
		return false
	}
	if !strings.EqualFold(strings.TrimSpace(auth.Provider), "codex") {
		return false
	}
	if auth.Disabled || auth.Status == coreauth.StatusDisabled || coreauth.ChatGPTWebAuthRetainedForDependents(auth) {
		return false
	}
	if isRuntimeOnlyAuth(auth) {
		return false
	}
	if auth.Metadata == nil {
		return false
	}
	if auth.Attributes != nil && strings.TrimSpace(auth.Attributes["api_key"]) != "" {
		return false
	}
	path := strings.TrimSpace(authAttribute(auth, "path"))
	if path == "" {
		return false
	}
	if _, err := os.Stat(path); err != nil {
		return false
	}
	return true
}

func codexPlanTypeRefreshName(auth *coreauth.Auth) string {
	if auth == nil {
		return ""
	}
	if name := strings.TrimSpace(auth.FileName); name != "" {
		return name
	}
	return strings.TrimSpace(auth.ID)
}

func (ctrl *planRefreshController) beginAuth(name string) {
	ctrl.mu.Lock()
	defer ctrl.mu.Unlock()
	ctrl.task.Summary.Eligible++
	ctrl.task.CurrentName = strings.TrimSpace(name)
}

func (ctrl *planRefreshController) record(result codexPlanTypeRefreshResult) {
	ctrl.mu.Lock()
	defer ctrl.mu.Unlock()
	ctrl.task.CurrentName = ""
	ctrl.task.Summary.Processed++
	switch result.Status {
	case codexPlanTypeRefreshStatusUpdated:
		ctrl.task.Summary.Updated++
	case codexPlanTypeRefreshStatusUnchanged:
		ctrl.task.Summary.Unchanged++
	case codexPlanTypeRefreshStatusSkipped:
		ctrl.task.Summary.Skipped++
	case codexPlanTypeRefreshStatusFailed:
		ctrl.task.Summary.Failed++
	}
	ctrl.task.Results = append(ctrl.task.Results, result)
}

func (ctrl *planRefreshController) finish(state string) {
	ctrl.mu.Lock()
	defer ctrl.mu.Unlock()
	if ctrl.task.cancelRequested {
		return
	}
	if strings.TrimSpace(state) == "" {
		state = codexPlanTypeRefreshStateFailed
	}
	ctrl.task.State = state
	ctrl.task.Running = false
	ctrl.task.Paused = false
	ctrl.task.PauseWanted = false
	ctrl.task.FinishedAt = time.Now().UTC()
	ctrl.task.CurrentName = ""
}
