package auth

import (
	"context"
	"errors"

	"github.com/google/uuid"
)

type removalMethod uint8

const (
	skipRemoval removalMethod = iota
	runtimeRemoval
	storeRemoval
	sourceRemoval
	externalRemoval
)

// A selector runs after the dependency and persistence leases have been
// acquired. A failed predicate or dependency read never retires a credential.
type removalSelector func(context.Context, Store, *Auth) (removalPlan, error)

type removalPlan struct {
	method            removalMethod
	execute           func(context.Context) error
	restoreOnRollback bool
}

type credentialRemoval struct {
	id                               string
	live, snapshot                   *Auth
	quarantined, removed, staleIndex bool
	outcome                          DeleteOutcome
	err                              error
}

func (m *Manager) removeCredential(ctx context.Context, id string, incoming *Auth, selectPlan removalSelector) (bool, error) {
	if m == nil || id == "" {
		return false, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	r := credentialRemoval{id: id}
	// Defer in reverse order. Extensions that release sessions or notify
	// observers must be able to access the same persistence key again.
	defer m.finishRemoval(&r)
	ctx, unlockDependency, err := m.lockChatGPTWebDependencyMutationContext(ctx, id, incoming, false)
	if err != nil {
		return false, err
	}
	defer unlockDependency()
	unlock, err := m.lockAuthIDMutationContext(ctx, id)
	if err != nil {
		return false, err
	}
	defer unlock()

	m.mu.RLock()
	r.live = m.credentials.get(id)
	if r.live != nil {
		r.snapshot = r.live.Clone()
	}
	m.mu.RUnlock()
	plan, err := selectPlan(ctx, m.storage.backend, r.snapshot)
	if err != nil || plan.method == skipRemoval {
		return false, err
	}
	m.applyRemoval(ctx, &r, plan)
	if r.removed || plan.method == sourceRemoval && r.outcome == DeleteOutcomeCommitted {
		if orderErr := m.forgetFillOrderAfterDelete(id); orderErr != nil {
			r.err = errors.Join(r.err, orderErr)
		}
	}
	// Source-conditional compensation reports durable deletion, including
	// persisted-only records. Runtime deletion reports removal from selection.
	if plan.method == sourceRemoval {
		return r.outcome == DeleteOutcomeCommitted, r.err
	}
	return r.removed, r.err
}

func (m *Manager) applyRemoval(ctx context.Context, r *credentialRemoval, plan removalPlan) {
	if plan.method == externalRemoval && r.live != nil {
		m.mu.Lock()
		if m.credentials.get(r.id) != r.live {
			m.mu.Unlock()
			r.err = ErrVerificationConflict
			return
		}
		m.beginAuthInstanceCleanupLocked(r.id)
		r.quarantined = true
		m.mu.Unlock()
	}
	// A panic during external I/O leaves the outcome uncertain. Retire that
	// version and release its leases before the original panic propagates.
	defer m.publishRemoval(r, plan)
	if plan.method == runtimeRemoval {
		r.outcome = DeleteOutcomeCommitted
		return
	}
	r.err = plan.execute(ctx)
	if r.err == nil {
		r.outcome = DeleteOutcomeCommitted
		return
	}
	outcome, reported := DeleteOutcomeFromError(r.err)
	if !reported && plan.method != externalRemoval {
		// Legacy Store implementations return a plain error on a rejected
		// delete. Preserve that contract unless they report an uncertain write.
		outcome = DeleteOutcomeRolledBack
	}
	r.staleIndex = outcome == DeleteOutcomeRolledBack && persistedAuthIndexConflict(r.err)
	r.outcome = outcome
	if outcome == DeleteOutcomeCommitted {
		r.err = nil
	}
}

func (m *Manager) publishRemoval(r *credentialRemoval, plan removalPlan) {
	m.mu.Lock()
	if r.live != nil && m.credentials.get(r.id) == r.live {
		if r.outcome == DeleteOutcomeRolledBack && plan.restoreOnRollback {
			// The old generation has already been retired. Never revive it.
			restored := r.live.Clone()
			restored.installationID = uuid.NewString()
			restored.requestRefreshFamilyID = uuid.NewString()
			restored.instanceID = uuid.NewString()
			restored.instanceState = m.newCredentialInstanceLocked(restored)
			m.installAuthLocked(r.id, restored)
		} else if r.outcome != DeleteOutcomeRolledBack || plan.method == externalRemoval {
			if !r.quarantined {
				m.beginAuthInstanceCleanupLocked(r.id)
				r.quarantined = true
			}
			m.removeAuthLocked(r.id)
			r.removed = true
		}
	}
	m.credentials.recordRemovalLocked(r, plan.method)
	m.mu.Unlock()
	if r.removed {
		m.syncCooldownStatus(r.id)
		m.cleanupRemovedAuthRuntimeStateAfterQuarantine(r.id)
	}
}

func (d *credentialDirectory) recordRemovalLocked(r *credentialRemoval, method removalMethod) {
	switch {
	case method == runtimeRemoval:
		if r.removed {
			d.invalidateDeletedLocked(r.snapshot)
		}
	case r.outcome == DeleteOutcomeCommitted:
		d.recordPersistedAuthDeleteLocked(r.id)
	case r.outcome != DeleteOutcomeRolledBack || method == sourceRemoval || r.staleIndex:
		d.markChatGPTWebDependencyIndexDirtyLocked()
	case r.removed:
		d.invalidateDeletedLocked(r.snapshot)
	}
}

func (m *Manager) finishRemoval(r *credentialRemoval) {
	if !r.quarantined {
		return
	}
	defer m.NotifyRegionConsumer(r.id)
	reason := "auth_delete_uncertain"
	switch r.outcome {
	case DeleteOutcomeRolledBack:
		reason = "auth_delete_rolled_back"
	case DeleteOutcomeCommitted:
		reason = "auth_removed"
	}
	m.finishAuthSessionCleanup(r.id, r.snapshot, reason, nil)
}
