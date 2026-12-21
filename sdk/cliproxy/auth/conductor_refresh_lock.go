package auth

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
)

type chatGPTWebRequestRefreshOutcomeProvider interface {
	ChatGPTWebRequestRefreshOutcome() string
}

func chatGPTWebRequestRefreshOutcome(err error) string {
	var provider chatGPTWebRequestRefreshOutcomeProvider
	if errors.As(err, &provider) && provider != nil {
		return strings.TrimSpace(provider.ChatGPTWebRequestRefreshOutcome())
	}
	return ""
}

type authRequestRefreshLocksContextKey struct{}

type authRequestRefreshLocksContext struct {
	current atomic.Pointer[heldRefreshKeys]
}

type heldRefreshKeys struct {
	owner *refreshKeys
	locks map[string]*authRequestRefreshLock
}

func (k *refreshKeys) rememberIfActive(id string, previous, next *Auth) {
	if value, ok := k.byID.Load(id); ok {
		if lock, _ := value.(*authRequestRefreshLock); lock != nil {
			lock.remember(next.Provider, previous, next)
		}
	}
}

func (k *refreshKeys) retain(id string) *authRequestRefreshLock {
	if k == nil || strings.TrimSpace(id) == "" {
		return nil
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	lockValue, ok := k.byID.Load(id)
	lock, _ := lockValue.(*authRequestRefreshLock)
	if !ok || lock == nil || lock.semaphore == nil {
		lock = &authRequestRefreshLock{semaphore: make(chan struct{}, 1)}
		lock.semaphore <- struct{}{}
		k.byID.Store(id, lock)
	}
	lock.active++
	return lock
}

// LockCredentialRefresh serializes an external credential refresh with
// request-time refreshes for the same auth ID.
func (m *Manager) LockCredentialRefresh(ctx context.Context, id string) (func(), error) {
	if strings.TrimSpace(id) == "" {
		return nil, errors.New("auth id is empty")
	}
	return m.LockCredentialRefreshes(ctx, []string{id})
}

// LockCredentialRefreshes serializes an identity-discovery refresh with
// request-time refreshes for all supplied auth IDs.
func (m *Manager) LockCredentialRefreshes(ctx context.Context, ids []string) (func(), error) {
	if m == nil {
		return func() {}, nil
	}
	_, release, errLock := m.refresh.keys.lock(ctx, ids)
	return release, errLock
}

func (k *refreshKeys) lock(ctx context.Context, ids []string) (context.Context, func(), error) {
	if k == nil {
		return ctx, func() {}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ordered := orderedIdentityKeys(ids)
	type heldRefreshLock struct {
		id   string
		lock *authRequestRefreshLock
	}
	held := make([]heldRefreshLock, 0, len(ordered))
	releaseHeld := func() {
		for index := len(held) - 1; index >= 0; index-- {
			held[index].lock.semaphore <- struct{}{}
			k.release(held[index].id, held[index].lock)
		}
	}
	for _, id := range ordered {
		lock := k.retain(id)
		if lock == nil || lock.semaphore == nil {
			releaseHeld()
			return ctx, nil, errors.New("invalid auth refresh lock")
		}
		select {
		case <-ctx.Done():
			k.release(id, lock)
			releaseHeld()
			return ctx, nil, ctx.Err()
		case <-lock.semaphore:
			held = append(held, heldRefreshLock{id: id, lock: lock})
		}
	}
	locks := make(map[string]*authRequestRefreshLock, len(held))
	for _, item := range held {
		locks[item.id] = item.lock
	}
	if err := ctx.Err(); err != nil {
		releaseHeld()
		return ctx, nil, err
	}
	heldKeys := &authRequestRefreshLocksContext{}
	heldKeys.current.Store(&heldRefreshKeys{owner: k, locks: locks})
	lockedCtx := context.WithValue(ctx, authRequestRefreshLocksContextKey{}, heldKeys)
	return lockedCtx, sync.OnceFunc(func() {
		heldKeys.current.Store(nil)
		releaseHeld()
	}), nil
}

func authRequestRefreshLockFromContext(ctx context.Context, manager *Manager, id string) (*authRequestRefreshLock, bool) {
	if ctx == nil || manager == nil {
		return nil, false
	}
	lease, _ := ctx.Value(authRequestRefreshLocksContextKey{}).(*authRequestRefreshLocksContext)
	if lease == nil {
		return nil, false
	}
	held := lease.current.Load()
	if held == nil || held.owner != &manager.refresh.keys {
		return nil, false
	}
	lock := held.locks[strings.TrimSpace(id)]
	return lock, lock != nil && lock.semaphore != nil
}

func (k *refreshKeys) release(id string, lock *authRequestRefreshLock) {
	if k == nil || lock == nil {
		return
	}
	k.mu.Lock()
	if lock.active > 0 {
		lock.active--
	}
	if lock.active == 0 {
		if current, ok := k.byID.Load(id); ok && current == lock {
			k.byID.Delete(id)
		}
	}
	k.mu.Unlock()
}

func (lock *authRequestRefreshLock) remember(provider string, source, result *Auth) {
	if lock == nil || source == nil || result == nil {
		return
	}
	key := authRequestRefreshSourceKey(provider, source)
	if key == "" || result.installationID == "" || result.RuntimeInstanceID() == "" {
		return
	}
	record := authRequestRefreshResult{
		provider:                strings.ToLower(strings.TrimSpace(provider)),
		sourceInstallationID:    source.installationID,
		sourceRuntimeInstanceID: source.RuntimeInstanceID(),
		resultInstallationID:    result.installationID,
		resultRuntimeInstanceID: result.RuntimeInstanceID(),
	}
	lock.mu.Lock()
	if lock.results == nil {
		lock.results = make(map[string]authRequestRefreshResult)
	}
	if _, exists := lock.results[key]; !exists {
		lock.resultOrder = append(lock.resultOrder, key)
	}
	lock.results[key] = record
	delete(lock.failures, key)
	lock.pruneResultsLocked()
	lock.mu.Unlock()
}

func (lock *authRequestRefreshLock) rememberFailure(provider string, source *Auth, err error) {
	key := authRequestRefreshSourceKey(provider, source)
	if lock == nil || key == "" || err == nil {
		return
	}
	lock.mu.Lock()
	if lock.failures == nil {
		lock.failures = make(map[string]error)
	}
	if lock.waiters[key] > 0 {
		lock.failures[key] = err
	}
	lock.mu.Unlock()
}

func (lock *authRequestRefreshLock) failure(provider string, source *Auth) (error, bool) {
	key := authRequestRefreshSourceKey(provider, source)
	if lock == nil || key == "" {
		return nil, false
	}
	lock.mu.Lock()
	err, ok := lock.failures[key]
	lock.mu.Unlock()
	return err, ok
}

func chatGPTWebRequestRefreshResultReusable(lock *authRequestRefreshLock, provider string, expected, current *Auth) bool {
	key := authRequestRefreshSourceKey(provider, expected)
	if lock == nil || key == "" || current == nil {
		return false
	}
	lock.mu.Lock()
	record, ok := lock.results[key]
	lock.mu.Unlock()
	return ok &&
		expected.requestRefreshFamilyID != "" &&
		expected.requestRefreshFamilyID == current.requestRefreshFamilyID &&
		record.provider == strings.ToLower(strings.TrimSpace(provider)) &&
		record.sourceInstallationID == expected.installationID &&
		record.sourceRuntimeInstanceID == expected.RuntimeInstanceID() &&
		record.resultInstallationID == current.installationID &&
		record.resultRuntimeInstanceID == current.RuntimeInstanceID()
}

func chatGPTWebRefreshLineageMatches(source, result *Auth) bool {
	return source != nil &&
		result != nil &&
		source.requestRefreshFamilyID != "" &&
		result.requestRefreshFamilyID == source.requestRefreshFamilyID
}

func authRequestRefreshSourceKey(provider string, source *Auth) string {
	if source == nil || source.installationID == "" || source.RuntimeInstanceID() == "" {
		return ""
	}
	return strings.ToLower(strings.TrimSpace(provider)) + "\x00" +
		source.installationID + "\x00" + source.RuntimeInstanceID()
}

func (lock *authRequestRefreshLock) track(provider string, source *Auth) func() {
	key := authRequestRefreshSourceKey(provider, source)
	if lock == nil || key == "" {
		return func() {}
	}
	lock.mu.Lock()
	if lock.waiters == nil {
		lock.waiters = make(map[string]int)
	}
	lock.waiters[key]++
	lock.mu.Unlock()
	return func() {
		lock.mu.Lock()
		if lock.waiters[key] <= 1 {
			delete(lock.waiters, key)
			delete(lock.failures, key)
		} else {
			lock.waiters[key]--
		}
		lock.pruneResultsLocked()
		lock.mu.Unlock()
	}
}

func (lock *authRequestRefreshLock) pruneResultsLocked() {
	if lock == nil || len(lock.results) <= authRequestRefreshResultLimit {
		return
	}
	kept := lock.resultOrder[:0]
	for _, key := range lock.resultOrder {
		if len(lock.results) <= authRequestRefreshResultLimit {
			kept = append(kept, key)
			continue
		}
		if lock.waiters[key] > 0 {
			kept = append(kept, key)
			continue
		}
		delete(lock.results, key)
	}
	lock.resultOrder = kept
}

type chatGPTWebRefreshStateUnavailableError struct {
	state  string
	reason string
}

func newChatGPTWebRefreshStateUnavailableError(auth *Auth) *chatGPTWebRefreshStateUnavailableError {
	state := ""
	reason := ""
	if auth != nil {
		state = auth.LifecycleState()
		reason = strings.TrimSpace(auth.StatusMessage)
		if auth.Metadata != nil {
			if value, _ := auth.Metadata["lifecycle_reason"].(string); strings.TrimSpace(value) != "" {
				reason = chatgptwebauth.SafeLifecycleReason(value)
			}
		}
		reason = chatgptwebauth.SafeLifecycleReason(reason)
		if auth.Disabled || auth.Status == StatusDisabled {
			state = "disabled"
		}
	}
	return &chatGPTWebRefreshStateUnavailableError{state: state, reason: reason}
}

func (err *chatGPTWebRefreshStateUnavailableError) Error() string {
	if err == nil {
		return "chatgpt web credential is unavailable"
	}
	detail := strings.TrimSpace(err.reason)
	if detail == "" {
		detail = strings.TrimSpace(err.state)
	}
	if detail == "" {
		return "chatgpt web credential is unavailable"
	}
	return "chatgpt web credential is unavailable: " + detail
}

func (*chatGPTWebRefreshStateUnavailableError) StatusCode() int {
	return http.StatusServiceUnavailable
}

func (*chatGPTWebRefreshStateUnavailableError) SkipAuthResult() bool {
	return true
}

func (*chatGPTWebRefreshStateUnavailableError) RetryOtherAuth() bool {
	return true
}

func (*chatGPTWebRefreshStateUnavailableError) ChatGPTWebCredentialUnavailable() bool {
	return true
}

func (*chatGPTWebRefreshStateUnavailableError) PersistAuthUpdateOnError() bool {
	return true
}

func (view credentialReader) concurrentRequestRefreshResult(lock *authRequestRefreshLock, source *Auth, id, provider, failedAccessToken string, updated *Auth, allowSameTokenCandidate bool) (*Auth, bool) {
	refreshedToken := authAccessToken(updated)
	if view.directory == nil || updated == nil || refreshedToken == "" || (!allowSameTokenCandidate && refreshedToken == failedAccessToken) {
		return nil, false
	}
	view.guard.RLock()
	current := view.directory.get(id)
	if current == nil || current.Disabled || current.Status == StatusDisabled ||
		!strings.EqualFold(strings.TrimSpace(current.Provider), provider) ||
		authAccessToken(current) != refreshedToken {
		view.guard.RUnlock()
		return nil, false
	}
	if strings.EqualFold(provider, "chatgpt-web") {
		if !chatGPTWebRequestRefreshResultReusable(lock, provider, source, current) {
			view.guard.RUnlock()
			return nil, false
		}
	}
	snapshot := current.Clone()
	view.guard.RUnlock()
	return snapshot, true
}

func isChatGPTWebCredentialUnavailableError(err error) bool {
	if err == nil {
		return false
	}
	type chatGPTWebCredentialUnavailable interface {
		ChatGPTWebCredentialUnavailable() bool
	}
	var target chatGPTWebCredentialUnavailable
	return errors.As(err, &target) && target.ChatGPTWebCredentialUnavailable()
}
