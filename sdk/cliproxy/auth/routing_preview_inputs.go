package auth

import (
	"context"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/admission"
)

// Preview may read the same inputs as a real selection, but it cannot reserve
// capacity, mutate bindings, move a cursor or dispatch to a provider.
type previewScheduler interface {
	previewMeta(string) (scheduledAuthMeta, string)
	requestLimitPolicyForPriority(int) authRequestLimitPolicy
	requestLimits(*Auth) (RequestLimitSummary, authRequestLimitPolicy)
	previewWindow(string) requestWindowSample
	previewMinute(string, time.Time) int
}

type previewTraffic interface {
	KeySnapshots([]string, time.Time) []admission.Snapshot
	CredentialSnapshot(string, time.Time) admission.Snapshot
	QueueCount(string) int
}

type previewInputs struct {
	credentials credentialReader
	scheduler   previewScheduler
	traffic     previewTraffic
	models      modelQueries
	routes      modelLookup
	fastPath    bool
}

func (m *Manager) previewInputs(ctx context.Context, routes modelResolver) previewInputs {
	inputs := previewInputs{
		credentials: m.readCredentials(), scheduler: m.scheduler, models: m.models, routes: routes.modelLookup, fastPath: m.useSchedulerFastPath(ctx),
	}
	if m.admission != nil {
		inputs.traffic = m.admission
	}
	return inputs
}

func (s *authScheduler) previewWindow(id string) requestWindowSample {
	return s.requestLimiter.sample(id)
}

func (s *authScheduler) previewMinute(id string, now time.Time) int {
	l := s.fillFirstLimiter
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.window != fillFirstMinuteWindow(now) {
		return 0
	}
	return l.counts[id]
}

// Disabled credentials can be absent from the scheduler. Take all fallback
// fields under a single directory read lock and never return the live record.
func (v credentialReader) inactiveFields(id string) (weight int64, revision string, ws bool, ok bool) {
	v.guard.RLock()
	defer v.guard.RUnlock()
	current := v.directory.get(id)
	if current == nil {
		return 0, "", false, false
	}
	return authWeight(current), RoutingRevision(current), authWebsocketsEnabled(current), true
}
