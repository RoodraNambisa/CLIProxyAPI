package auth

import (
	"context"
	"strings"

	"github.com/google/uuid"
)

type authMutationLockContextKey struct{}

type authMutationLockToken struct {
	mutationLease
	id     string
	email  string
	parent *authMutationLockToken
}

func authMutationTokenForManager(ctx context.Context, manager *Manager) *authMutationLockToken {
	if ctx == nil || manager == nil {
		return nil
	}
	token, _ := ctx.Value(authMutationLockContextKey{}).(*authMutationLockToken)
	for token != nil {
		if token.owner.Load() == manager {
			return token
		}
		token = token.parent
	}
	return nil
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
	return m.lockCanonicalAuthMutation(ctx, auth)
}

// Choose the mutation keys only after the caller has resolved a new
// credential's final ID. A second normalization could change create policy.
func (m *Manager) lockCanonicalAuthMutation(ctx context.Context, auth *Auth) (context.Context, func(), error) {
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
			if err := m.checkStoreCondition(ctx); err != nil {
				unlockNested()
				return ctx, nil, err
			}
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
	token := &authMutationLockToken{id: id, email: email, parent: parentToken}
	token.init(m, unlockPersist)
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
			if err := m.checkStoreCondition(ctx); err != nil {
				unlockNested()
				return nil, err
			}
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
	unlock, err := m.writes.acquire(ctx, ids)
	if err != nil {
		return nil, err
	}
	if err := m.checkStoreCondition(ctx); err != nil {
		unlock()
		return nil, err
	}
	if !m.refresh.matchesStore(ctx) {
		unlock()
		return nil, errRefreshPersistenceStoreChanged
	}
	return unlock, nil
}
