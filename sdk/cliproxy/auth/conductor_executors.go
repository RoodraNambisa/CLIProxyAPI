package auth

import (
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"

	log "github.com/sirupsen/logrus"
)

// RegisterExecutor registers a provider executor with the manager.
func (m *Manager) RegisterExecutor(executor ProviderExecutor) {
	m.registerExecutor(executor, false)
}

// RegisterExecutorIfTypeChanged atomically preserves an installed executor of
// the same concrete type. False transfers no ownership and performs no cleanup.
func (m *Manager) RegisterExecutorIfTypeChanged(executor ProviderExecutor) bool {
	return m.registerExecutor(executor, true)
}

func (m *Manager) registerExecutor(executor ProviderExecutor, preserveType bool) bool {
	if executor == nil {
		return false
	}
	provider := strings.TrimSpace(executor.Identifier())
	if provider == "" {
		return false
	}

	m.executorLifecycleMu.Lock()
	if m.executorsClosed {
		if preserveType {
			m.executorLifecycleMu.Unlock()
			return false
		}
		m.mu.RLock()
		current := m.executors[provider]
		alreadyOwned := sameProviderExecutor(current, executor) || m.executorTrackedForShutdownLocked(executor)
		m.mu.RUnlock()
		if alreadyOwned {
			m.executorLifecycleMu.Unlock()
			return false
		}
		m.executorShutdownSet = append(m.executorShutdownSet, executor)
		trackedClose := !m.executorCloseSealed
		sealedClose := m.executorCloseSealed && !m.executorCloseFinal
		if trackedClose {
			m.executorCloseWG.Add(1)
		} else if sealedClose {
			m.executorSealedClose++
		}
		m.executorLifecycleMu.Unlock()
		errClose := closeProviderExecutor(executor)
		if trackedClose {
			if errClose != nil {
				m.recordExecutorAsyncCloseError(errClose)
			}
			m.executorCloseWG.Done()
		} else if sealedClose {
			m.executorLifecycleMu.Lock()
			if errClose != nil {
				m.executorAsyncErr = errors.Join(m.executorAsyncErr, errClose)
			}
			m.executorSealedClose--
			m.executorCloseCond.Broadcast()
			m.executorLifecycleMu.Unlock()
		}
		if errClose != nil {
			log.Errorf("failed to close provider executor registered after shutdown %s: %v", provider, errClose)
		}
		return false
	}

	var replaced ProviderExecutor
	m.mu.Lock()
	replaced = m.executors[provider]
	if preserveType && reflect.TypeOf(replaced) == reflect.TypeOf(executor) {
		m.mu.Unlock()
		m.executorLifecycleMu.Unlock()
		return false
	}
	m.executors[provider] = executor
	m.mu.Unlock()
	if provider == "codex" {
		m.rescheduleCodexRefreshes(replaced, executor)
	}

	if replaced == nil || sameProviderExecutor(replaced, executor) {
		m.executorLifecycleMu.Unlock()
		return true
	}
	m.executorCloseWG.Add(1)
	m.executorLifecycleMu.Unlock()
	defer m.executorCloseWG.Done()
	if errClose := closeProviderExecutor(replaced); errClose != nil {
		log.Errorf("failed to close replaced provider executor %s: %v", provider, errClose)
		m.recordExecutorAsyncCloseError(errClose)
	}
	return true
}

func (m *Manager) executorTrackedForShutdownLocked(executor ProviderExecutor) bool {
	for _, tracked := range m.executorShutdownSet {
		if sameProviderExecutor(tracked, executor) {
			return true
		}
	}
	return false
}

func (m *Manager) recordExecutorAsyncCloseError(errClose error) {
	if m == nil || errClose == nil {
		return
	}
	m.executorLifecycleMu.Lock()
	if m.executorsClosed {
		m.executorAsyncErr = errors.Join(m.executorAsyncErr, errClose)
	}
	m.executorLifecycleMu.Unlock()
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
	m.executorLifecycleMu.Lock()
	m.mu.Lock()
	replaced := m.executors[provider]
	delete(m.executors, provider)
	m.mu.Unlock()
	if provider == "codex" && replaced != nil {
		m.rescheduleCodexRefreshes(replaced, nil)
	}
	if m.executorsClosed {
		m.executorLifecycleMu.Unlock()
		return
	}
	if replaced == nil {
		m.executorLifecycleMu.Unlock()
		return
	}
	m.executorCloseWG.Add(1)
	m.executorLifecycleMu.Unlock()
	defer m.executorCloseWG.Done()
	if errClose := closeProviderExecutor(replaced); errClose != nil {
		log.Errorf("failed to close unregistered provider executor %s: %v", provider, errClose)
		m.recordExecutorAsyncCloseError(errClose)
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
		m.executorLifecycleMu.Lock()
		closeErr := m.executorsCloseErr
		m.executorLifecycleMu.Unlock()
		return closeErr
	case <-ctx.Done():
		select {
		case <-done:
			m.executorLifecycleMu.Lock()
			closeErr := m.executorsCloseErr
			m.executorLifecycleMu.Unlock()
			return closeErr
		default:
			return ctx.Err()
		}
	}
}

// BeginCloseExecutors starts the manager-owned executor close task without waiting.
func (m *Manager) BeginCloseExecutors() {
	if m != nil {
		m.beginCloseExecutors()
	}
}

func (m *Manager) beginCloseExecutors() <-chan struct{} {
	m.executorLifecycleMu.Lock()
	if !m.executorsClosed {
		if m.admission != nil {
			m.admission.Close()
		}
		m.executorsClosed = true
		m.stopAcceptingResultPersistenceProducers()
		m.executorsCloseDone = make(chan struct{})
		m.mu.RLock()
		executors := make([]ProviderExecutor, 0, len(m.executors))
		for _, executor := range m.executors {
			executors = append(executors, executor)
			if !m.executorTrackedForShutdownLocked(executor) {
				m.executorShutdownSet = append(m.executorShutdownSet, executor)
			}
		}
		m.mu.RUnlock()
		go m.closeExecutors(executors, m.executorsCloseDone)
	}
	done := m.executorsCloseDone
	m.executorLifecycleMu.Unlock()
	return done
}

func (m *Manager) closeExecutors(executors []ProviderExecutor, done chan struct{}) {
	_ = m.LibraryCleanup().Shutdown(context.Background())
	if m.refreshFlightWaitObserved != nil {
		m.refreshFlightWaitObserved()
	}
	m.refreshFlightWG.Wait()
	var closeErr error
	for _, executor := range executors {
		if errClose := closeProviderExecutor(executor); errClose != nil {
			closeErr = errors.Join(closeErr, fmt.Errorf("close executor %s: %w", executor.Identifier(), errClose))
		}
	}
	m.executorLifecycleMu.Lock()
	if !m.executorCloseSealed {
		m.executorCloseSealed = true
		m.executorCloseWG.Done()
	}
	m.executorLifecycleMu.Unlock()
	m.executorCloseWG.Wait()
	m.waitForResultPersistenceProducers()
	if m.resultPersistence != nil {
		m.resultPersistence.close()
	}
	m.refreshPersistence.Load().close()
	m.closeRoundTripperProvider()
	m.executorLifecycleMu.Lock()
	for m.executorSealedClose > 0 {
		m.executorCloseCond.Wait()
	}
	m.executorCloseFinal = true
	m.executorsCloseErr = errors.Join(closeErr, m.executorAsyncErr)
	close(done)
	m.executorLifecycleMu.Unlock()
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
