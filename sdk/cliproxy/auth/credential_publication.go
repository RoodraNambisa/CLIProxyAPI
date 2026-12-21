package auth

import (
	"context"
	"time"

	"github.com/google/uuid"
)

// credentialChange owns the publication decision and the detached callback
// snapshots. No borrowed directory record is handed to an external hook.
type credentialChange struct {
	op                      credentialOperation
	ctx                     context.Context
	now                     time.Time
	skipCarry, forceReplace bool
	identityChanged         bool
	installed, replaced     *Auth
	drain                   bool
}

func newCredentialChange(ctx context.Context, op credentialOperation) credentialChange {
	return credentialChange{
		ctx: withoutChatGPTWebCredentialUpdateMarkers(ctx), op: op, now: time.Now(),
		skipCarry: shouldSkipStateCarryForward(ctx), forceReplace: shouldForceRuntimeReplacement(ctx),
	}
}

// A changed identity detected before storage must survive a second check
// after the store writes the new source hash.
func (c *credentialChange) prepareIdentity(existing, next *Auth) {
	if prepareChatGPTWebCredentialReplacement(existing, next, c.now) {
		c.identityChanged = true
		c.skipCarry = true
		c.forceReplace = true
	}
}

func (m *Manager) publishCredential(change *credentialChange, a *Auth, saved bool) {
	m.mu.Lock()
	existing := m.credentials.get(a.ID)
	change.prepareIdentity(existing, a)
	var instanceID string
	var state *authInstanceState
	if existing != nil && !change.forceReplace && authRuntimeInstanceEquivalent(existing, a) {
		instanceID = existing.instanceID
		state = existing.instanceState
		prepareAuthReplacement(existing, a, change.skipCarry)
	} else if existing != nil {
		change.drain = change.op == updateCredential && managedAPIAuth(existing) && managedAPIAuth(a)
		if change.drain {
			existing.beginManagedAPIDrain()
		} else {
			m.beginAuthInstanceCleanupLocked(a.ID)
		}
		change.replaced = existing.Clone()
	}
	if instanceID == "" {
		instanceID = uuid.NewString()
	}
	if state == nil {
		state = m.newCredentialInstanceLocked(a)
	}
	a.EnsureIndex()
	next := a.Clone()
	next.installationID = uuid.NewString()
	next.requestRefreshFamilyID = uuid.NewString()
	next.instanceID = instanceID
	next.instanceState = state

	m.publishingSelections.Add(1)
	if saved {
		m.credentials.rememberPersistedLocked(a)
	}
	m.installAuthLocked(a.ID, next)
	blocked := m.credentials.selectionBlockedLocked(a.ID)
	change.installed = next.Clone()
	if isAPIKeyAuth(existing) || isAPIKeyAuth(next) {
		m.rebuildAPIKeyModelAliasLocked(m.currentConfig())
	}
	m.mu.Unlock()

	if m.scheduler != nil {
		m.scheduler.upsertAuth(change.installed.Clone())
	}
	m.publishingSelections.Add(-1)
	m.syncCooldownStatus(a.ID)
	if !blocked {
		m.queueRefreshReschedule(a.ID)
	}
}

func (m *Manager) newCredentialInstanceLocked(a *Auth) *authInstanceState {
	state := m.newAuthInstanceState()
	state.bindExecutorOwner(m.executors.lookup(executorKeyFromAuth(a)))
	return state
}

func (m *Manager) finishCredentialChange(change credentialChange) {
	notify := func() {
		if !m.readCredentials().authInstallationCurrent(change.installed) {
			return
		}
		ctx := change.ctx
		if change.identityChanged {
			ctx = withChatGPTWebCredentialReplacement(ctx)
		}
		if change.op == updateCredential {
			m.hooks.snapshot().OnAuthUpdated(ctx, change.installed)
		} else {
			m.hooks.snapshot().OnAuthRegistered(ctx, change.installed)
		}
	}
	switch {
	case change.drain:
		m.finishManagedAPIReplacement(change.replaced, notify)
	case change.replaced != nil:
		m.finishAuthSessionCleanup(change.installed.ID, change.replaced, "auth_replaced", notify)
	default:
		notify()
	}
}
