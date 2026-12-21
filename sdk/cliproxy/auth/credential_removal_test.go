package auth

import (
	"context"
	"errors"
	"testing"
	"time"
)

// An embedding application may recover from an extension's panic and
// continue to use the same manager. Access to that key must still work.
type interruptedDeleteStore struct {
	*chatGPTWebDependencyTestStore
	fail string
}

func (s *interruptedDeleteStore) List(ctx context.Context) ([]*Auth, error) {
	if s.fail == "list" {
		panic(s.fail)
	}
	return s.chatGPTWebDependencyTestStore.List(ctx)
}
func (s *interruptedDeleteStore) Delete(ctx context.Context, id string) error {
	if s.fail == "delete" {
		panic(s.fail)
	}
	return s.chatGPTWebDependencyTestStore.Delete(ctx, id)
}
func (s *interruptedDeleteStore) DeleteIfSourceHashMatches(ctx context.Context, id, hash string) error {
	if s.fail == "exact" || s.fail == "orphan" {
		panic(s.fail)
	}
	return s.chatGPTWebDependencyTestStore.DeleteIfSourceHashMatches(ctx, id, hash)
}

func TestInterruptedDeletionReleasesBothLeases(t *testing.T) {
	for _, step := range []string{"predicate", "list", "delete", "exact", "orphan", "operation"} {
		t.Run(step, func(t *testing.T) {
			store := &interruptedDeleteStore{chatGPTWebDependencyTestStore: newChatGPTWebDependencyTestStore()}
			m := NewManager(store, nil, nil)
			a := dependencyTestCodexAuth("sample", "uid")
			if step == "orphan" || step == "list" {
				a = markCodexAuthRetainedForDependents(a, time.Now())
			}
			selected := registerDependencyTestAuth(t, m, a)
			store.fail = step
			func() {
				defer func() {
					if r := recover(); r != step {
						t.Fatalf("original failure not preserved, step %s", step)
					}
				}()
				switch step {
				case "predicate":
					_, _ = m.DeleteIf(t.Context(), a.ID, func(*Auth) bool { panic(step) })
				case "list", "orphan":
					_, _ = m.deleteRetainedCodexSourceIfOrphan(t.Context(), m.readCredentials().retainedSources()[0])
				case "exact":
					_, _ = m.DeleteIfCurrentSourceHash(t.Context(), selected)
				case "operation":
					_ = m.DeleteWithOperation(t.Context(), a.ID, func(context.Context) error { panic(step) })
				default:
					_ = m.Delete(t.Context(), a.ID)
				}
			}()
			store.fail = ""
			ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
			defer cancel()
			_, unlock, err := m.LockAuthMutation(ctx, a)
			if err != nil {
				t.Fatalf("interrupted %s still blocks the credential: %v", step, err)
			}
			unlock()
			_, present := m.GetByID(a.ID)
			beforeDelete := step == "predicate" || step == "list"
			if present != beforeDelete {
				t.Fatalf("wrong runtime disposition after %s: present=%t", step, present)
			}
			if !store.has(a.ID) {
				t.Fatal("cleanup issued an additional delete")
			}
			if _, err := m.Register(ctx, dependencyTestCodexAuth(a.ID, "replacement")); err != nil {
				t.Fatal(err)
			}
			m.mu.RLock()
			blocked := m.credentials.selectionBlockedLocked(a.ID)
			m.mu.RUnlock()
			if blocked {
				t.Fatal("old quarantine retained after replacement")
			}
		})
	}
}

func TestExactDeleteOutcomesRespectStoreContract(t *testing.T) {
	for _, outcome := range []DeleteOutcome{DeleteOutcomeRolledBack, DeleteOutcomeCommitted, DeleteOutcomeUncertain} {
		store := &deleteOutcomeFixture{chatGPTWebDependencyTestStore: newChatGPTWebDependencyTestStore(), outcome: outcome}
		m := NewManager(store, nil, nil)
		a := registerDependencyTestAuth(t, m, dependencyTestCodexAuth("choice", "uid"))
		committed, err := m.DeleteIfCurrentSourceHash(t.Context(), a)
		_, present := m.GetByID(a.ID)
		if committed != (outcome == DeleteOutcomeCommitted) || (err == nil) != committed || present != (outcome == DeleteOutcomeRolledBack) {
			t.Errorf("outcome %d committed=%t present=%t err=%v", outcome, committed, present, err)
		}
	}
}

type deleteOutcomeFixture struct {
	*chatGPTWebDependencyTestStore
	outcome DeleteOutcome
}

func (s *deleteOutcomeFixture) DeleteIfSourceHashMatches(ctx context.Context, id, hash string) error {
	if s.outcome == DeleteOutcomeCommitted {
		if err := s.chatGPTWebDependencyTestStore.DeleteIfSourceHashMatches(ctx, id, hash); err != nil {
			return err
		}
	}
	return NewDeleteOutcomeError(s.outcome, errors.New("store interrupted"))
}

func TestSweepRejectsRecreatedSource(t *testing.T) {
	store := newChatGPTWebDependencyTestStore()
	m := NewManager(store, nil, nil)
	original := markCodexAuthRetainedForDependents(dependencyTestCodexAuth("source", "same"), time.Now())
	registerDependencyTestAuth(t, m, original)
	targets := m.readCredentials().retainedSources()
	if len(targets) != 1 {
		t.Fatal("missing original source")
	}
	registerDependencyTestAuth(t, m, original.Clone())
	removed, err := m.deleteRetainedCodexSourceIfOrphan(t.Context(), targets[0])
	if err != nil || removed || !store.has("source") {
		t.Fatalf("stale sweep removed replacement: %t %v", removed, err)
	}
}
func TestSweepKeepsRuntimeOnlyDependentsAndHonorsStoredUnlinks(t *testing.T) {
	a := markCodexAuthRetainedForDependents(dependencyTestCodexAuth("source", "source-uid"), time.Now())
	store := newChatGPTWebDependencyTestStore(a)
	m := NewManager(store, nil, nil)
	if err := m.Load(t.Context()); err != nil {
		t.Fatal(err)
	}
	web := dependencyTestWebAuth("child", "source-uid")
	if _, err := m.Register(WithSkipPersist(t.Context()), web); err != nil {
		t.Fatal(err)
	}
	if removed, err := m.ReconcileChatGPTWebDependencies(t.Context()); err != nil || len(removed) != 0 {
		t.Fatal("ignored runtime dependent")
	}
	replaced := dependencyTestWebAuth("child", "different")
	if _, err := store.Save(t.Context(), replaced); err != nil {
		t.Fatal(err)
	}
	if removed, err := m.ReconcileChatGPTWebDependencies(t.Context()); err != nil || len(removed) != 1 {
		t.Errorf("stored unlink did not supersede runtime: %v %v", removed, err)
	}
}
