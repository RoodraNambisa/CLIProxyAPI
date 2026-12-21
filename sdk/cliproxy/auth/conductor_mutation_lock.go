package auth

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
)

type authPersistLock struct {
	semaphore chan struct{}
}

type authMutationLockContextKey struct{}

type authMutationLockToken struct {
	manager *Manager
	id      string
	email   string
	parent  *authMutationLockToken
	active  atomic.Bool
	nested  chan struct{}
	once    sync.Once
	release func()
}

func authMutationTokenForManager(ctx context.Context, manager *Manager) *authMutationLockToken {
	if ctx == nil || manager == nil {
		return nil
	}
	token, _ := ctx.Value(authMutationLockContextKey{}).(*authMutationLockToken)
	for token != nil {
		if token.manager == manager && token.active.Load() {
			return token
		}
		token = token.parent
	}
	return nil
}

func (token *authMutationLockToken) lockNested(ctx context.Context) (func(), bool, error) {
	if token == nil || token.nested == nil {
		return nil, false, nil
	}
	select {
	case <-ctx.Done():
		return nil, false, ctx.Err()
	case <-token.nested:
	}
	if errContext := ctx.Err(); errContext != nil {
		token.nested <- struct{}{}
		return nil, false, errContext
	}
	if !token.active.Load() {
		token.nested <- struct{}{}
		return nil, false, nil
	}
	var once sync.Once
	return func() {
		once.Do(func() { token.nested <- struct{}{} })
	}, true, nil
}

func (token *authMutationLockToken) unlock() {
	if token == nil {
		return
	}
	token.once.Do(func() {
		if token.nested != nil {
			<-token.nested
		}
		token.active.Store(false)
		if token.release != nil {
			token.release()
		}
		if token.nested != nil {
			token.nested <- struct{}{}
		}
	})
}

func newAuthPersistLock() *authPersistLock {
	lock := &authPersistLock{semaphore: make(chan struct{}, 1)}
	lock.semaphore <- struct{}{}
	return lock
}

// LockAuthMutation serializes an auth update by ChatGPT Web email and auth ID.
// The returned context lets Register and Update reuse the dependency and auth
// lock ownership in their canonical order.
func (m *Manager) LockAuthMutation(ctx context.Context, auth *Auth) (context.Context, func(), error) {
	if m == nil {
		return ctx, func() {}, nil
	}
	authID := ""
	if auth != nil {
		authID = strings.TrimSpace(auth.ID)
	}
	lockedDependencyCtx, unlockDependency, errDependency := m.lockChatGPTWebDependencyMutationContext(ctx, authID, auth, false)
	if errDependency != nil {
		return ctx, nil, errDependency
	}
	lockedCtx, unlockAuth, errLock := m.lockAuthMutationContext(lockedDependencyCtx, auth)
	if errLock != nil {
		unlockDependency()
		return ctx, nil, errLock
	}
	return lockedCtx, func() {
		unlockAuth()
		unlockDependency()
	}, nil
}

func (m *Manager) lockAuthMutationContext(ctx context.Context, auth *Auth) (context.Context, func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	m.canonicalizeNewChatGPTWebAuth(ctx, auth)
	id := ""
	email := ""
	if auth != nil {
		auth.ID = strings.TrimSpace(auth.ID)
		if auth.ID == "" {
			auth.ID = uuid.NewString()
		}
		id = auth.ID
		email = chatGPTWebRegistrationEmail(auth)
	}
	parentToken, _ := ctx.Value(authMutationLockContextKey{}).(*authMutationLockToken)
	if token := authMutationTokenForManager(ctx, m); token != nil {
		unlockNested, reused, errNested := token.lockNested(ctx)
		if errNested != nil {
			return ctx, nil, errNested
		}
		if reused {
			if token.id != id || token.email != email {
				unlockNested()
				return ctx, nil, ErrAuthMutationIdentityChanged
			}
			return ctx, unlockNested, nil
		}
	}
	keys := []string{id}
	if email != "" {
		keys = append(keys, "\x00chatgpt-web-email:"+email)
	}
	if auth != nil && strings.EqualFold(strings.TrimSpace(auth.Provider), "chatgpt-web") {
		for _, identityKey := range chatGPTWebIdentityIndexKeys(auth) {
			keys = append(keys, "\x00chatgpt-web-identity:"+identityKey)
		}
	}
	unlockPersist, errPersist := m.lockPersistKeysContext(ctx, keys...)
	if errPersist != nil {
		return ctx, nil, errPersist
	}
	token := &authMutationLockToken{
		manager: m,
		id:      id,
		email:   email,
		parent:  parentToken,
		nested:  make(chan struct{}, 1),
		release: unlockPersist,
	}
	token.nested <- struct{}{}
	token.active.Store(true)
	return context.WithValue(ctx, authMutationLockContextKey{}, token), token.unlock, nil
}

func (m *Manager) lockAuthIDMutationContext(ctx context.Context, id string) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	id = strings.TrimSpace(id)
	if token := authMutationTokenForManager(ctx, m); token != nil {
		unlockNested, reused, errNested := token.lockNested(ctx)
		if errNested != nil {
			return nil, errNested
		}
		if reused {
			if token.id != id {
				unlockNested()
				return nil, ErrAuthMutationIdentityChanged
			}
			return unlockNested, nil
		}
	}
	return m.lockPersistKeyContext(ctx, id)
}

func (m *Manager) lockPersistKeyContext(ctx context.Context, id string) (func(), error) {
	return m.lockPersistKeysContext(ctx, id)
}

func (m *Manager) lockPersistKeysContext(ctx context.Context, ids ...string) (func(), error) {
	if m == nil {
		return func() {}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	unique := make(map[string]struct{}, len(ids))
	keys := make([]string, 0, len(ids))
	for _, id := range ids {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		if _, exists := unique[id]; exists {
			continue
		}
		unique[id] = struct{}{}
		keys = append(keys, id)
	}
	sort.Strings(keys)
	if err := m.lockPersistBarrierRead(ctx); err != nil {
		return nil, err
	}
	locks := make([]*authPersistLock, 0, len(keys))
	for _, key := range keys {
		raw, _ := m.persistLocks.LoadOrStore(key, newAuthPersistLock())
		lock, ok := raw.(*authPersistLock)
		if !ok || lock == nil || lock.semaphore == nil {
			m.persistBarrier.RUnlock()
			return nil, errors.New("invalid auth persistence lock")
		}
		locks = append(locks, lock)
	}
	acquired := 0
	for _, lock := range locks {
		select {
		case <-ctx.Done():
			for index := acquired - 1; index >= 0; index-- {
				locks[index].semaphore <- struct{}{}
			}
			m.persistBarrier.RUnlock()
			return nil, ctx.Err()
		case <-lock.semaphore:
			acquired++
		}
	}
	if err := ctx.Err(); err != nil {
		for index := len(locks) - 1; index >= 0; index-- {
			locks[index].semaphore <- struct{}{}
		}
		m.persistBarrier.RUnlock()
		return nil, err
	}
	if !m.refreshPersistenceCoordinatorMatchesContext(ctx) {
		for index := len(locks) - 1; index >= 0; index-- {
			locks[index].semaphore <- struct{}{}
		}
		m.persistBarrier.RUnlock()
		return nil, errRefreshPersistenceStoreChanged
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			for index := len(locks) - 1; index >= 0; index-- {
				locks[index].semaphore <- struct{}{}
			}
			m.persistBarrier.RUnlock()
		})
	}, nil
}

func (m *Manager) lockPersistBarrierRead(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if m.persistBarrierReadObserved != nil {
		m.persistBarrierReadObserved()
	}
	unlockTurnstile, errTurnstile := m.lockPersistBarrierTurnstile(ctx)
	if errTurnstile != nil {
		return errTurnstile
	}
	defer unlockTurnstile()
	if errContext := ctx.Err(); errContext != nil {
		return errContext
	}
	if ctx.Done() == nil {
		m.persistBarrier.RLock()
		return nil
	}
	for {
		if m.persistBarrier.TryRLock() {
			if errContext := ctx.Err(); errContext != nil {
				m.persistBarrier.RUnlock()
				return errContext
			}
			return nil
		}
		timer := time.NewTimer(5 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (m *Manager) lockPersistBarrierWrite(ctx context.Context) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	unlockTurnstile, errTurnstile := m.lockPersistBarrierTurnstile(ctx)
	if errTurnstile != nil {
		return nil, errTurnstile
	}
	if ctx.Done() == nil {
		m.persistBarrier.Lock()
		return m.persistBarrierWriteUnlock(unlockTurnstile), nil
	}
	for {
		if m.persistBarrier.TryLock() {
			if errContext := ctx.Err(); errContext != nil {
				m.persistBarrier.Unlock()
				unlockTurnstile()
				return nil, errContext
			}
			return m.persistBarrierWriteUnlock(unlockTurnstile), nil
		}
		timer := time.NewTimer(5 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			unlockTurnstile()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

func (m *Manager) lockPersistBarrierTurnstile(ctx context.Context) (func(), error) {
	if m == nil {
		return func() {}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	m.persistBarrierTurnstileOnce.Do(func() {
		m.persistBarrierTurnstile = make(chan struct{}, 1)
		m.persistBarrierTurnstile <- struct{}{}
	})
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-m.persistBarrierTurnstile:
	}
	if errContext := ctx.Err(); errContext != nil {
		m.persistBarrierTurnstile <- struct{}{}
		return nil, errContext
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			m.persistBarrierTurnstile <- struct{}{}
		})
	}, nil
}

func (m *Manager) persistBarrierWriteUnlock(unlockTurnstile func()) func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			m.persistBarrier.Unlock()
			if unlockTurnstile != nil {
				unlockTurnstile()
			}
		})
	}
}

func (m *Manager) syncRuntimeSourceHash(auth *Auth) {
	if m == nil || auth == nil {
		return
	}
	hash := authSourceHash(auth)
	if hash == "" {
		return
	}
	id := strings.TrimSpace(auth.ID)
	if id == "" {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	current, ok := m.credentials.lookup(id)
	if !ok || current == nil {
		return
	}
	if current.Attributes == nil {
		current.Attributes = make(map[string]string)
	}
	current.Attributes[SourceHashAttributeKey] = hash
}
