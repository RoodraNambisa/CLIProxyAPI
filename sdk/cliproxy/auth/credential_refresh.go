package auth

import (
	"context"
	"time"
)

// A refresh compares the original observation with an isolated provider
// input. Only the manager may publish a result against the same installation.
// The runtime lease ends before persistence, and its release is idempotent.
type credentialRefresh struct {
	current         *Auth
	executor        ProviderExecutor
	baseline, input *Auth
	release         func() bool
}

// Caller holds Manager.mu. Return separate persistence and execution contexts
// because retiring a runtime cancels provider I/O but must not abandon a save.
func (m *Manager) beginCredentialRefreshLocked(ctx context.Context, auth *Auth, exec ProviderExecutor) (context.Context, context.Context, *credentialRefresh) {
	ctx = m.codexRefreshContextLocked(ctx, auth)
	execution, release, active := m.beginRefreshExecutionLocked(ctx, auth)
	if !active {
		return ctx, execution, nil
	}
	return ctx, execution, &credentialRefresh{current: auth, executor: exec, baseline: auth.Clone(), input: auth.Clone(), release: release}
}

func (m *Manager) stampSuccessfulRefresh(updated, baseline *Auth, now time.Time) {
	// Preserve runtime created by the executor during Refresh.
	// If executor didn't set one, fall back to the previous runtime.
	if updated.Runtime == nil {
		updated.Runtime = baseline.Runtime
	}
	updated.LastRefreshedAt = now
	updated.NextRefreshAfter = time.Time{}
	updated.LastError = nil
	updated.UpdatedAt = now
	if m.shouldRefresh(updated, now) {
		updated.NextRefreshAfter = now.Add(refreshIneffectiveBackoff)
	}
}
