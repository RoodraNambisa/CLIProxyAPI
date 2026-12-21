package management

import (
	"context"
	"os"
	"strings"
	"sync"
	"time"

	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// Keep task transitions independent of HTTP and account I/O. A completion
// channel identifies one generation even when a clear races the next run.
type planRefreshController struct {
	mu   sync.Mutex
	task codexPlanTypeRefreshTask
}

func (ctrl *planRefreshController) start(mode string, startedAt time.Time) (codexPlanTypeRefreshTask, chan struct{}, bool) {
	ctrl.mu.Lock()
	defer ctrl.mu.Unlock()
	if ctrl.task.Running {
		return ctrl.snapshotLocked(), nil, false
	}
	var ids, names []string
	if mode == codexPlanTypeRefreshModeFailed {
		ids, names = codexPlanTypeRefreshFailedTargets(ctrl.task.Results)
		if len(ids) == 0 && len(names) == 0 {
			return ctrl.snapshotLocked(), nil, true
		}
	}
	done := make(chan struct{})
	ctrl.task = codexPlanTypeRefreshTask{
		State: codexPlanTypeRefreshStateRunning, Running: true, Mode: mode, StartedAt: startedAt,
		Results: make([]codexPlanTypeRefreshResult, 0), cancelCh: make(chan struct{}), doneCh: done,
		targetAuthIDs: ids, targetNames: names,
	}
	return ctrl.snapshotLocked(), done, true
}

func (ctrl *planRefreshController) control(action string) (codexPlanTypeRefreshTask, bool) {
	ctrl.mu.Lock()
	defer ctrl.mu.Unlock()
	if !ctrl.task.Running || ctrl.task.cancelRequested {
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

func (ctrl *planRefreshController) clear() (codexPlanTypeRefreshTask, bool) {
	ctrl.mu.Lock()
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
	snapshot.targetAuthIDs = nil
	snapshot.targetNames = nil
	snapshot.resumeCh = nil
	snapshot.cancelCh = nil
	snapshot.doneCh = nil
	snapshot.cancelRequested = false
	snapshot.CanRetryFailed = !snapshot.Running && codexPlanTypeRefreshHasFailedResult(snapshot.Results)
	return snapshot
}

func codexPlanTypeRefreshFailedTargets(results []codexPlanTypeRefreshResult) ([]string, []string) {
	authIDs := make([]string, 0)
	names := make([]string, 0)
	seenAuthIDs := make(map[string]struct{})
	seenNames := make(map[string]struct{})
	for _, result := range results {
		if !strings.EqualFold(strings.TrimSpace(result.Status), codexPlanTypeRefreshStatusFailed) {
			continue
		}
		if authID := strings.TrimSpace(result.AuthID); authID != "" {
			if _, exists := seenAuthIDs[authID]; !exists {
				seenAuthIDs[authID] = struct{}{}
				authIDs = append(authIDs, authID)
			}
			continue
		}
		if name := strings.TrimSpace(result.Name); name != "" {
			if _, exists := seenNames[name]; !exists {
				seenNames[name] = struct{}{}
				names = append(names, name)
			}
		}
	}
	return authIDs, names
}

func codexPlanTypeRefreshHasFailedResult(results []codexPlanTypeRefreshResult) bool {
	for _, result := range results {
		if strings.EqualFold(strings.TrimSpace(result.Status), codexPlanTypeRefreshStatusFailed) {
			return true
		}
	}
	return false
}

func (ctrl *planRefreshController) targets(manager *coreauth.Manager) []*coreauth.Auth {
	if manager == nil {
		return nil
	}

	ctrl.mu.Lock()
	targetAuthIDs := append([]string(nil), ctrl.task.targetAuthIDs...)
	targetNames := append([]string(nil), ctrl.task.targetNames...)
	ctrl.mu.Unlock()

	authIDSet := make(map[string]struct{}, len(targetAuthIDs))
	for _, id := range targetAuthIDs {
		if trimmed := strings.TrimSpace(id); trimmed != "" {
			authIDSet[trimmed] = struct{}{}
		}
	}
	nameSet := make(map[string]struct{}, len(targetNames))
	for _, name := range targetNames {
		if trimmed := strings.TrimSpace(name); trimmed != "" {
			nameSet[trimmed] = struct{}{}
		}
	}
	filtered := len(authIDSet) > 0 || len(nameSet) > 0

	candidates := make([]*coreauth.Auth, 0)
	if !filtered {
		candidates = manager.AuthsForProviders("codex")
	} else {
		candidates = append(candidates, manager.GetByIDs(targetAuthIDs)...)
		for _, name := range targetNames {
			candidates = append(candidates, manager.AuthsForManagedFileName(name)...)
		}
	}
	targets := make([]*coreauth.Auth, 0, len(candidates))
	seen := make(map[string]struct{}, len(candidates))
	for _, auth := range candidates {
		if !isCodexPlanTypeRefreshEligibleAuth(auth) {
			continue
		}
		if _, duplicate := seen[auth.ID]; duplicate {
			continue
		}
		if filtered {
			if _, ok := authIDSet[strings.TrimSpace(auth.ID)]; ok {
				seen[auth.ID] = struct{}{}
				targets = append(targets, auth)
				continue
			}
			if _, ok := nameSet[codexPlanTypeRefreshName(auth)]; !ok {
				continue
			}
		}
		seen[auth.ID] = struct{}{}
		targets = append(targets, auth)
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
