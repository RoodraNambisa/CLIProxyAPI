package auth

import (
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
)

// RegisterExecutor registers a provider executor with the manager.
func (m *Manager) RegisterExecutor(executor ProviderExecutor) {
	m.registerExecutor(executor, executorReplace)
}

// RegisterExecutorIfTypeChanged atomically preserves an installed executor of
// the same concrete type. False transfers no ownership and performs no cleanup.
func (m *Manager) RegisterExecutorIfTypeChanged(executor ProviderExecutor) bool {
	return m.registerExecutor(executor, executorIfTypeChanged)
}

// RegisterFallbackExecutor installs a compatibility adapter only if this
// provider is unbound or still uses a fallback. An explicit registration
// wins even when the two implementations have the same concrete type.
// False leaves the unused adapter with the caller.
func (m *Manager) RegisterFallbackExecutor(executor ProviderExecutor) bool {
	return m.registerExecutor(executor, executorFallback)
}

func (m *Manager) registerExecutor(executor ProviderExecutor, policy executorRegistration) bool {
	if executor == nil {
		return false
	}
	provider := providerName(executor.Identifier())
	if provider == "" {
		return false
	}
	change := m.executors.register(provider, executor, policy)
	if change.accepted && provider == "codex" {
		m.rescheduleCodexRefreshes(change.previous, executor)
	}
	if change.retire != nil {
		reason := "replaced"
		if !change.accepted {
			reason = "registered after shutdown"
		}
		change.retire.run(reason, provider)
	}
	return change.accepted
}

func sameProviderExecutor(left, right ProviderExecutor) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	leftValue := reflect.ValueOf(left)
	rightValue := reflect.ValueOf(right)
	if leftValue.Type() != rightValue.Type() {
		return false
	}
	if leftValue.Type().Comparable() {
		return left == right
	}
	// Preserve copied interface identity without inspecting mutable executor state.
	return leftValue == rightValue
}

// UnregisterExecutor removes the executor associated with the provider key.
func (m *Manager) UnregisterExecutor(provider string) {
	provider = providerName(provider)
	if provider == "" {
		return
	}
	change := m.executors.unregister(provider)
	if change.accepted && provider == "codex" {
		m.rescheduleCodexRefreshes(change.previous, nil)
	}
	if change.retire != nil {
		change.retire.run("unregistered", provider)
	}
}

func closeProviderExecutor(executor ProviderExecutor) error {
	if executor == nil {
		return nil
	}
	if closer, ok := executor.(ExecutionSessionCloser); ok && closer != nil {
		closer.CloseExecutionSession(CloseAllExecutionSessionsID)
	}
	if closer, ok := executor.(io.Closer); ok && closer != nil {
		return closer.Close()
	}
	return nil
}

// CloseExecutorsContext stops background work owned by registered executors.
// Callers may stop waiting without abandoning the single manager-owned close task.
func (m *Manager) CloseExecutorsContext(ctx context.Context) error {
	if m == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	done := m.beginCloseExecutors()

	select {
	case <-done:
	case <-ctx.Done():
		select {
		case <-done:
		default:
			return ctx.Err()
		}
	}
	// The channel is closed only after the immutable result is stored.
	return m.executors.life.err
}

// BeginCloseExecutors starts the manager-owned executor close task without waiting.
func (m *Manager) BeginCloseExecutors() {
	if m != nil {
		m.beginCloseExecutors()
	}
}

func (m *Manager) beginCloseExecutors() <-chan struct{} {
	if m.admission != nil {
		m.admission.Close()
	}
	m.outcomes.producers.seal()
	done, executors, first := m.executors.seal()
	if first {
		if p := m.routingPolicy.Load(); p != nil && p.owner != nil {
			p.owner.aliases.Close()
		}
		outstanding := m.executors.stopMaintenance()
		go m.closeExecutors(executors, outstanding)
	}
	return done
}

func (m *Manager) closeExecutors(executors []ProviderExecutor, outstanding map[string]maintenanceCalls) {
	_ = m.LibraryCleanup().Shutdown(context.Background())
	for _, calls := range outstanding {
		calls.wait()
	}
	life := &m.executors.life
	life.waitRefreshes()
	var closeErr error
	for _, executor := range executors {
		if errClose := closeProviderExecutor(executor); errClose != nil {
			closeErr = errors.Join(closeErr, fmt.Errorf("close executor %s: %w", executor.Identifier(), errClose))
		}
	}
	life.waitRetirements()
	m.outcomes.producers.drain()
	if m.outcomes.writer != nil {
		m.outcomes.writer.close()
	}
	m.refresh.persistence.Load().close()
	m.transports.close()
	life.finish(closeErr)
}

// CloseExecutors stops background work owned by registered executors.
func (m *Manager) CloseExecutors() error {
	return m.CloseExecutorsContext(context.Background())
}

func (m *Manager) closeRuntimeAuthSessions(removed *Auth, reason string, instanceOnly bool) {
	if removed == nil {
		return
	}
	id := removed.ID
	executorOwners := removed.executorOwners()
	currentExecutor := m.executors.lookup(executorKeyFromAuth(removed))
	if len(executorOwners) == 0 {
		if currentExecutor != nil {
			executorOwners = append(executorOwners, currentExecutor)
		}
	} else if tracker, ok := currentExecutor.(PassiveAuthInstanceStateTracker); ok &&
		tracker != nil &&
		tracker.HasPassiveAuthInstanceState(id, removed.RuntimeInstanceID()) {
		tracked := false
		for _, owner := range executorOwners {
			if sameProviderExecutor(owner, currentExecutor) {
				tracked = true
				break
			}
		}
		if !tracked {
			executorOwners = append(executorOwners, currentExecutor)
		}
	}
	for _, providerExecutor := range executorOwners {
		if closer, ok := providerExecutor.(AuthInstanceExecutionSessionCloser); ok && closer != nil {
			m.runSessionCleanupCallback(id, reason, "execution_sessions", func() {
				closer.CloseAuthInstanceExecutionSessions(id, removed.RuntimeInstanceID(), reason)
			})
		} else if closer, ok := providerExecutor.(AuthExecutionSessionCloser); !instanceOnly && ok && closer != nil {
			m.runSessionCleanupCallback(id, reason, "execution_sessions", func() {
				closer.CloseAuthExecutionSessions(id, reason)
			})
		}
	}
}
