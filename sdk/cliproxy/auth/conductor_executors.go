package auth

import (
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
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

type executorRegistration uint8

const (
	executorReplace executorRegistration = iota
	executorIfTypeChanged
	executorFallback
)

func (m *Manager) registerExecutor(executor ProviderExecutor, policy executorRegistration) bool {
	if executor == nil {
		return false
	}
	provider := strings.TrimSpace(executor.Identifier())
	if provider == "" {
		return false
	}

	life := &m.executorLife
	life.mu.Lock()
	if life.ownedLocked(executor) {
		life.mu.Unlock()
		return false
	}
	if life.phase != executorsRunning {
		if policy != executorReplace {
			life.mu.Unlock()
			return false
		}
		job := life.reserveCloseLocked(executor)
		life.mu.Unlock()
		job.run("registered after shutdown", provider)
		return false
	}

	var replaced ProviderExecutor
	m.mu.Lock()
	replaced = m.executors[provider]
	if (policy == executorIfTypeChanged && reflect.TypeOf(replaced) == reflect.TypeOf(executor)) ||
		(policy == executorFallback && replaced != nil && !life.fallbacks[provider]) {
		m.mu.Unlock()
		life.mu.Unlock()
		return false
	}
	if policy == executorFallback {
		if life.fallbacks == nil {
			life.fallbacks = make(map[string]bool)
		}
		life.fallbacks[provider] = true
	} else {
		delete(life.fallbacks, provider)
	}
	m.executors[provider] = executor
	m.mu.Unlock()
	if provider == "codex" {
		m.rescheduleCodexRefreshes(replaced, executor)
	}

	if replaced == nil || sameProviderExecutor(replaced, executor) {
		life.mu.Unlock()
		return true
	}
	job := life.reserveCloseLocked(replaced)
	life.mu.Unlock()
	job.run("replaced", provider)
	return true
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
	provider = strings.ToLower(strings.TrimSpace(provider))
	if provider == "" {
		return
	}
	life := &m.executorLife
	life.mu.Lock()
	m.mu.Lock()
	replaced := m.executors[provider]
	delete(m.executors, provider)
	delete(life.fallbacks, provider)
	m.mu.Unlock()
	if provider == "codex" && replaced != nil {
		m.rescheduleCodexRefreshes(replaced, nil)
	}
	if life.phase != executorsRunning || replaced == nil {
		life.mu.Unlock()
		return
	}
	job := life.reserveCloseLocked(replaced)
	life.mu.Unlock()
	job.run("unregistered", provider)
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
	return m.executorLife.err
}

// BeginCloseExecutors starts the manager-owned executor close task without waiting.
func (m *Manager) BeginCloseExecutors() {
	if m != nil {
		m.beginCloseExecutors()
	}
}

func (m *Manager) beginCloseExecutors() <-chan struct{} {
	life := &m.executorLife
	life.mu.Lock()
	defer life.mu.Unlock()
	if life.phase != executorsRunning {
		return life.done
	}
	if m.admission != nil {
		m.admission.Close()
	}
	m.outcomes.producers.seal()
	life.phase = executorsClosing
	life.fallbacks = nil
	life.done = make(chan struct{})
	m.mu.RLock()
	executors := make([]ProviderExecutor, 0, len(m.executors))
	for _, executor := range m.executors {
		if !life.ownedLocked(executor) {
			executors = append(executors, executor)
			life.shutdown = append(life.shutdown, executor)
		}
	}
	m.mu.RUnlock()
	go m.closeExecutors(executors)
	return life.done
}

func (m *Manager) closeExecutors(executors []ProviderExecutor) {
	_ = m.LibraryCleanup().Shutdown(context.Background())
	life := &m.executorLife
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
	currentExecutor := m.executorFor(executorKeyFromAuth(removed))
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
