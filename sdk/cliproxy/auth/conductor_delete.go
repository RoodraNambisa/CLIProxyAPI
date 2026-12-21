package auth

import (
	"context"
	"errors"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
)

// Delete removes an auth entry from runtime state and optionally from the backing store.
func (m *Manager) Delete(ctx context.Context, id string) error {
	_, err := m.deleteIf(ctx, id, nil)
	return err
}

// DeleteIf removes an auth only when predicate still matches the current
// runtime entry while the per-auth persistence lock is held.
func (m *Manager) DeleteIf(ctx context.Context, id string, predicate func(*Auth) bool) (bool, error) {
	return m.deleteIf(ctx, id, predicate)
}

func (m *Manager) deleteIf(ctx context.Context, id string, predicate func(*Auth) bool) (bool, error) {
	id = strings.TrimSpace(id)
	return m.removeCredential(ctx, id, nil, func(locked context.Context, store Store, selected *Auth) (removalPlan, error) {
		if selected == nil || predicate != nil && !predicate(selected.Clone()) {
			return removalPlan{}, nil
		}
		if store == nil || shouldSkipPersist(locked) || authIsRuntimeOnly(selected) {
			return removalPlan{method: runtimeRemoval}, nil
		}
		if generation := authfileguard.DeleteGenerationFromContext(locked); generation != nil && strings.TrimSpace(generation.ExpectedHash()) != "" {
			plan, err := conditionalRemoval(store, id, generation.ExpectedHash())
			if err != nil {
				return removalPlan{}, NewDeleteOutcomeError(DeleteOutcomeRolledBack, err)
			}
			plan.method = storeRemoval
			return plan, nil
		}
		return removalPlan{method: storeRemoval, execute: func(op context.Context) error { return store.Delete(op, id) }}, nil
	})
}

func conditionalRemoval(store Store, id, expectedHash string) (removalPlan, error) {
	conditional, ok := store.(SourceConditionalDeleteStore)
	if !ok || conditional == nil {
		return removalPlan{}, errors.New("auth store does not support source-conditional deletion")
	}
	return removalPlan{method: sourceRemoval, execute: func(op context.Context) error {
		return conditional.DeleteIfSourceHashMatches(op, id, expectedHash)
	}}, nil
}

// DeleteWithOperation retires an auth, runs a backing-store deletion while the
// auth persistence key is locked, and restores a fresh runtime instance only
// for an explicit rollback. An uncertain outcome keeps the auth retired.
func (m *Manager) DeleteWithOperation(ctx context.Context, id string, operation func(context.Context) error) error {
	return m.deleteWithOperation(ctx, id, operation, true)
}

// DeleteWithOperationFailClosed keeps the runtime auth removed when a backing
// deletion is rolled back. It is intended for credentials that must not become
// executable again even when their historical backing file remains.
func (m *Manager) DeleteWithOperationFailClosed(ctx context.Context, id string, operation func(context.Context) error) error {
	return m.deleteWithOperation(ctx, id, operation, false)
}

func (m *Manager) deleteWithOperation(ctx context.Context, id string, operation func(context.Context) error, restoreOnRollback bool) error {
	if operation == nil {
		return errors.New("auth manager: delete operation is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	id = strings.TrimSpace(id)
	if m == nil || id == "" {
		return operation(ctx)
	}
	_, err := m.removeCredential(ctx, id, nil, func(context.Context, Store, *Auth) (removalPlan, error) {
		return removalPlan{method: externalRemoval, execute: operation, restoreOnRollback: restoreOnRollback}, nil
	})
	return err
}
