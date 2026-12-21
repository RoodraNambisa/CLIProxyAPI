package auth

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	credits "github.com/router-for-me/CLIProxyAPI/v6/internal/antigravitycredits"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/proxyutil"
)

// One installation owns its execution leases and completion signal. Clones
// observe the same retirement without retaining the credential directory.
type authInstanceState struct {
	credits atomic.Pointer[credits.Account]
	// Installed before publication and never changed during the instance lifetime.
	scope           *modelScope
	pool            *proxyutil.TransportPool
	draining        bool
	mu              sync.Mutex
	retired         atomic.Bool
	executorOwners  []ProviderExecutor
	cleanupDone     chan struct{}
	cleanupComplete bool
	nextLease       uint64
	executions      map[uint64]context.CancelCauseFunc
	executionsIdle  chan struct{}
	maintenance     bool
}

var errRuntimeAuthInstanceRetired = errors.New("runtime auth instance retired")

type runtimeAuthInstanceContextKey struct{}

func (s *authInstanceState) Retired() bool {
	return s != nil && s.retired.Load()
}

func (s *authInstanceState) bindExecutorOwner(executor ProviderExecutor) {
	if s == nil || executor == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.retired.Load() {
		return
	}
	for _, owner := range s.executorOwners {
		if sameProviderExecutor(owner, executor) {
			return
		}
	}
	s.executorOwners = append(s.executorOwners, executor)
}

func (s *authInstanceState) owners() []ProviderExecutor {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	owners := append([]ProviderExecutor(nil), s.executorOwners...)
	s.mu.Unlock()
	return owners
}

func (a *Auth) bindExecutorOwner(executor ProviderExecutor) {
	if a == nil || a.instanceState == nil {
		return
	}
	a.instanceState.bindExecutorOwner(executor)
}

func (a *Auth) executorOwners() []ProviderExecutor {
	if a == nil || a.instanceState == nil {
		return nil
	}
	return a.instanceState.owners()
}

func (s *authInstanceState) cleanupDoneSignal() <-chan struct{} {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	if s.cleanupDone == nil {
		s.cleanupDone = make(chan struct{})
		if s.cleanupComplete {
			close(s.cleanupDone)
		}
	}
	done := s.cleanupDone
	s.mu.Unlock()
	return done
}

func (s *authInstanceState) completeCleanup() {
	if s == nil {
		return
	}
	s.mu.Lock()
	if s.cleanupComplete {
		s.mu.Unlock()
		return
	}
	s.cleanupComplete = true
	if s.cleanupDone == nil {
		s.cleanupDone = make(chan struct{})
	}
	close(s.cleanupDone)
	s.mu.Unlock()
}

func (a *Auth) retireInstance() {
	if a == nil || a.instanceState == nil {
		return
	}
	state := a.instanceState
	state.mu.Lock()
	if state.retired.Load() {
		state.mu.Unlock()
		return
	}
	state.retired.Store(true)
	cancels := make([]context.CancelCauseFunc, 0, len(state.executions))
	for _, cancel := range state.executions {
		cancels = append(cancels, cancel)
	}
	state.executions = nil
	if state.executionsIdle != nil {
		close(state.executionsIdle)
		state.executionsIdle = nil
	}
	state.mu.Unlock()
	state.credits.Load().Close()
	for _, cancel := range cancels {
		cancel(errRuntimeAuthInstanceRetired)
	}
}

// RuntimeInstanceRetired reports whether this runtime auth instance has been replaced or removed.
func (a *Auth) RuntimeInstanceRetired() bool {
	return a != nil && a.instanceState != nil && a.instanceState.Retired()
}

// RuntimeInstanceID returns the opaque identity shared by clones of one runtime auth instance.
func (a *Auth) RuntimeInstanceID() string {
	if a == nil {
		return ""
	}
	return a.instanceID
}

// RuntimeInstallationID returns the opaque identity shared by clones of one
// installed auth generation.
func (a *Auth) RuntimeInstallationID() string {
	if a == nil {
		return ""
	}
	return a.installationID
}

// RuntimeInstanceCleanupDone returns a channel that closes after a retired
// runtime auth instance leaves cleanup quarantine. It remains open while the
// instance is active.
func (a *Auth) RuntimeInstanceCleanupDone() <-chan struct{} {
	if a == nil {
		return nil
	}
	return a.instanceState.cleanupDoneSignal()
}

// BeginRuntimeExecution registers a cancellable execution against this auth instance.
// The returned release function must be called when execution finishes.
func (a *Auth) BeginRuntimeExecution(ctx context.Context) (context.Context, func() bool, bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	if a == nil || a.instanceState == nil {
		return ctx, func() bool { return false }, true
	}
	state := a.instanceState
	if existing, _ := ctx.Value(runtimeAuthInstanceContextKey{}).(*authInstanceState); existing == state {
		return ctx, func() bool { return state.retired.Load() }, !state.retired.Load()
	}
	state.mu.Lock()
	if state.retired.Load() || state.draining || (state.maintenance && ctx.Value(authMaintenanceContextKey{}) != state) {
		state.mu.Unlock()
		return ctx, func() bool { return true }, false
	}
	state.nextLease++
	leaseID := state.nextLease
	execCtx, cancel := context.WithCancelCause(ctx)
	execCtx = context.WithValue(execCtx, runtimeAuthInstanceContextKey{}, state)
	if state.executions == nil {
		state.executions = make(map[uint64]context.CancelCauseFunc)
	}
	if len(state.executions) == 0 {
		state.executionsIdle = make(chan struct{})
	}
	state.executions[leaseID] = cancel
	state.mu.Unlock()

	var once sync.Once
	retiredAtRelease := false
	release := func() bool {
		once.Do(func() {
			state.mu.Lock()
			delete(state.executions, leaseID)
			if len(state.executions) == 0 && state.executionsIdle != nil {
				close(state.executionsIdle)
				state.executionsIdle = nil
			}
			retiredAtRelease = state.retired.Load()
			state.mu.Unlock()
			cancel(nil)
		})
		return retiredAtRelease
	}
	return execCtx, release, true
}
