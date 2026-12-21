package auth

import (
	"context"
	"strings"
	"time"
)

// Publication contains only detached snapshots. Nothing stored in the
// scheduler, returned to an SDK caller or sent to a hook aliases a mutable
// directory record.
type updatePublication struct {
	installed, replaced *Auth
	reschedule          bool
	resume              []string
}

// commitUpdate separates publication under the mutation lease from cleanup
// and notifications. In particular, a hook may start another mutation.
func (m *Manager) commitUpdate(ctx context.Context, u *credentialUpdate) (*Auth, error) {
	var published updatePublication
	err := m.writeUpdate(ctx, u, &published)
	if published.reschedule {
		m.queueRefreshReschedule(u.expected.ID)
	}
	if err != nil {
		return nil, err
	}
	if published.installed == nil {
		if u.kind == updateBackground {
			return nil, nil
		}
		return nil, runtimeAuthInstanceRetiredError()
	}
	return m.finishUpdate(ctx, u, published), nil
}

// Dependency locks precede credential locks. Background refresh already owns
// its provider-specific scope and takes only the corresponding ID lock.
// Every exit, including an SDK store panic, releases both before callbacks.
func (m *Manager) writeUpdate(ctx context.Context, u *credentialUpdate, publication *updatePublication) error {
	id := u.expected.ID
	if u.kind == updateBackground {
		release, err := m.lockAuthIDMutationContext(ctx, id)
		if err != nil {
			return err
		}
		defer release()
	} else {
		dependency, release, err := m.lockChatGPTWebDependencyMutationContext(ctx, id, u.output, false)
		if err != nil {
			return err
		}
		defer release()
		locked, releaseAuth, err := m.lockAuthMutationContext(dependency, u.output)
		if err != nil {
			return err
		}
		defer releaseAuth()
		ctx = locked
	}
	sourceHash, ok, err := m.prepareUpdate(ctx, u, publication)
	if err != nil || !ok {
		return err
	}
	persistCtx := ctx
	if sourceHash != "" && m.SupportsSourceConditionalSave() {
		persistCtx = WithSourceHashSavePrecondition(ctx, sourceHash)
	}
	if u.kind == updateRenewal {
		persistCtx = context.WithValue(persistCtx, trustedFillRefreshKey{}, true)
	}
	saved, err := m.writeCredentialStore(persistCtx, u.candidate, false)
	if err != nil {
		if u.kind == updateBackground {
			return err
		}
		return requestAuthPersistenceError{err: err}
	}
	m.publishingSelections.Add(1)
	defer m.publishingSelections.Add(-1)
	if m.publishUpdate(ctx, u, saved, publication) {
		m.syncCooldownStatus(id)
		if m.scheduler != nil {
			m.scheduler.upsertAuth(publication.installed)
		}
		for _, model := range publication.resume {
			m.modelStatus.ResumeClientModel(id, model)
		}
	}
	return nil
}

func (m *Manager) updateTargetLocked(ctx context.Context, u *credentialUpdate, p *updatePublication) *Auth {
	current := m.credentials.get(u.expected.ID)
	if u.matches(current) && m.codexRefreshCurrentLocked(ctx, current, u.baseline) {
		return current
	}
	if u.kind == updateBackground {
		p.reschedule = clearRefreshPendingMarker(current, u.expected, u.pendingUntil)
	}
	return nil
}

func (m *Manager) prepareUpdate(ctx context.Context, u *credentialUpdate, p *updatePublication) (string, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	current := m.updateTargetLocked(ctx, u, p)
	if current == nil {
		return "", false, nil
	}
	u.prepare(current)
	a := u.candidate
	if u.kind != updateBackground && chatGPTWebEmailChanged(current, a) && m.shouldPersistAuth(ctx, a) {
		return "", false, ErrChatGPTWebEmailImmutable
	}
	u.reconcile(current, time.Now())
	if u.kind != updateBackground && chatGPTWebRegistrationEmail(a) != "" && m.credentials.chatGPTWebCredentialConflictLocked(a.ID, a) {
		return "", false, ErrChatGPTWebEmailAlreadyExists
	}
	a.EnsureIndex()
	return authSourceHash(current), true, nil
}

func (m *Manager) publishUpdate(ctx context.Context, u *credentialUpdate, saved bool, p *updatePublication) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	id := u.expected.ID
	if saved {
		m.credentials.savedLocked(id, u.candidate)
	}
	current := m.updateTargetLocked(ctx, u, p)
	if current == nil {
		return false
	}
	p.resume = u.reconcile(current, time.Now())
	u.candidate.EnsureIndex()
	next := u.nextInstallation(current)
	if u.replaceRuntime() {
		m.beginAuthInstanceCleanupLocked(id)
		p.replaced = current.Clone()
		next.instanceState = m.newCredentialInstanceLocked(next)
	}
	m.installAuthLocked(id, next)
	if u.kind == updateBackground {
		confirmCodexRenewal(ctx, u.baseline, next)
		if strings.EqualFold(strings.TrimSpace(next.Provider), "chatgpt-web") {
			m.refresh.keys.rememberIfActive(id, u.expected, next)
		}
		if isAPIKeyAuth(current) || isAPIKeyAuth(next) {
			m.rebuildAPIKeyModelAliasLocked(m.currentConfig())
		}
	} else {
		if _, completed := ctx.Value(operatorRefreshTimeKey{}).(time.Time); u.kind == updateRenewal && completed {
			confirmCodexRenewal(ctx, current, next)
		}
		p.reschedule = !m.credentials.selectionBlockedLocked(id)
	}
	p.installed = next.Clone()
	return true
}

func (m *Manager) finishUpdate(ctx context.Context, u *credentialUpdate, p updatePublication) *Auth {
	result := p.installed.Clone()
	background := u.kind == updateBackground
	if !background {
		carryRuntimeProxy(u.expected, result)
	}
	async := p.replaced != nil && !background
	reason := "auth_refreshed"
	if async {
		ctx = context.WithoutCancel(ctx)
		reason = "auth_runtime_replaced"
		if u.identityChanged {
			reason = "auth_identity_changed"
		}
	}
	ctx = withoutChatGPTWebCredentialUpdateMarkers(ctx)
	if u.identityChanged {
		ctx = withChatGPTWebCredentialReplacement(ctx)
	} else if background && isNativeChatGPTWebCredentialAuth(p.installed) {
		ctx = withChatGPTWebCredentialRefresh(ctx)
	}
	hookAuth := result
	if async {
		hookAuth = result.Clone()
	}
	notify := func() {
		if m.readCredentials().authInstallationCurrent(p.installed) {
			m.hooks.snapshot().OnAuthUpdated(ctx, hookAuth)
		}
	}
	switch {
	case async:
		go m.finishAuthSessionCleanup(result.ID, p.replaced, reason, notify)
	case p.replaced != nil:
		m.finishAuthSessionCleanup(result.ID, p.replaced, reason, notify)
	default:
		notify()
	}
	return result
}
