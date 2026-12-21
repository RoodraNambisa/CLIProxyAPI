package auth

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"sync"
	"testing"
)

type publicationStore struct {
	fail      error
	deleteErr error
	listErr   error
	lists     int
	saved     *Auth
}

func (s *publicationStore) List(context.Context) ([]*Auth, error) {
	s.lists++
	if s.listErr != nil {
		return nil, s.listErr
	}
	if s.saved == nil {
		return nil, nil
	}
	return []*Auth{s.saved.Clone()}, nil
}

func (s *publicationStore) Save(_ context.Context, a *Auth) (string, error) {
	if s.fail != nil {
		return "", s.fail
	}
	s.saved = a.Clone()
	return a.ID, nil
}
func (s *publicationStore) SaveIfAbsent(ctx context.Context, a *Auth) (string, error) {
	if s.saved != nil {
		return "", ErrAuthAlreadyExists
	}
	return s.Save(ctx, a)
}
func (s *publicationStore) Delete(_ context.Context, _ string) error {
	if s.deleteErr != nil {
		return s.deleteErr
	}
	s.saved = nil
	return nil
}

type publicationObserver struct {
	ProxyResolver
	mu  sync.Mutex
	ids []string
}

func (o *publicationObserver) NotifyRegionConsumer(id string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.ids = append(o.ids, id)
}

func TestCredentialNotificationsFollowCommittedIdentity(t *testing.T) {
	store := &publicationStore{}
	m := NewManager(store, nil, nil)
	observer := &publicationObserver{}
	m.SetProxyResolver(observer)
	first, err := m.Register(t.Context(), &Auth{Provider: "test"})
	if err != nil || first.ID == "" {
		t.Fatalf("initial registration: %v", err)
	}
	next, err := m.RegisterIfAbsent(t.Context(), &Auth{ID: "  another  ", Provider: "test"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = m.RegisterIfAbsent(t.Context(), next.Clone()); !errors.Is(err, ErrAuthAlreadyExists) {
		t.Fatalf("duplicate: %v", err)
	}
	copy := next.Clone()
	copy.ID = "  " + copy.ID + "  "
	if _, err = m.Update(t.Context(), copy); err != nil {
		t.Fatal(err)
	}
	store.fail = errors.New("save failed")
	if _, err = m.Update(t.Context(), &Auth{ID: "rejected", Provider: "test", Metadata: map[string]any{"example": true}}); !errors.Is(err, store.fail) {
		t.Fatalf("failed save: %v", err)
	}
	want := []string{first.ID, next.ID, next.ID}
	if !slices.Equal(observer.ids, want) {
		t.Fatalf("region consumers got %q, want %q", observer.ids, want)
	}
}

func TestUncommittedOrStaleMutationsDoNotNotify(t *testing.T) {
	m := NewManager(nil, nil, nil)
	a, err := m.Register(t.Context(), &Auth{ID: "scope", Provider: "test"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = m.Register(WithForceRuntimeReplacement(t.Context()), a.Clone()); err != nil {
		t.Fatal(err)
	}
	o := &publicationObserver{}
	m.SetProxyResolver(o)
	if _, ok, err := m.UpdateIfCurrent(t.Context(), a, a.Clone()); err != nil || ok {
		t.Fatalf("stale update: %v %v", ok, err)
	}
	if _, ok, err := m.UpdateRuntimeMetadataIfCurrent(t.Context(), a, map[string]any{"example": true}); err != nil || ok {
		t.Fatalf("stale metadata: %v %v", ok, err)
	}
	if ok, err := m.DeleteIf(t.Context(), a.ID, func(*Auth) bool { return false }); err != nil || ok {
		t.Fatalf("ignored delete: %v %v", ok, err)
	}
	if err := m.Delete(t.Context(), "absent"); err != nil {
		t.Fatal(err)
	}
	if err := m.Delete(t.Context(), " scope "); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(o.ids, []string{a.ID}) {
		t.Fatalf("unexpected notifications %q", o.ids)
	}
}

func TestCredentialRollbackRestoresStoredOnlyRecord(t *testing.T) {
	store := &publicationStore{}
	m := NewManager(store, nil, nil)
	original := &Auth{ID: "stored", Provider: "test", Label: "original", Metadata: map[string]any{"test": true}}
	store.saved = original.Clone()
	m.credentials.savedLocked(original.ID, original)
	if err := m.ConfigureFillOrder(filepath.Join(t.TempDir(), "config.yaml")); err != nil {
		t.Fatal(err)
	}
	if err := m.InitializeFillOrder(); err != nil {
		t.Fatal(err)
	}
	if err := m.CloseFillOrder(); err != nil {
		t.Fatal(err)
	}
	next := original.Clone()
	next.Label = "proposed"
	_, err := m.Register(t.Context(), next)
	if outcome, known := SaveOutcomeFromError(err); !known || outcome != SaveOutcomeRolledBack {
		t.Fatalf("save outcome: %v", err)
	}
	if store.saved == nil || store.saved.Label != "original" {
		t.Fatal("lost the stored-only record")
	}
	if stored, _ := m.readCredentials().persistedAuthByID(original.ID); stored == nil || stored.Label != original.Label {
		t.Fatal("stored view diverged")
	}
}

func TestCredentialRollbackFailureInvalidatesIndex(t *testing.T) {
	store := &publicationStore{deleteErr: errors.New("delete unavailable")}
	m := NewManager(store, nil, nil)
	if err := m.ConfigureFillOrder(filepath.Join(t.TempDir(), "config.yaml")); err != nil {
		t.Fatal(err)
	}
	if err := m.InitializeFillOrder(); err != nil {
		t.Fatal(err)
	}
	if err := m.CloseFillOrder(); err != nil {
		t.Fatal(err)
	}
	m.credentials.indexes.relations.identitiesComplete = true
	_, err := m.RegisterIfAbsent(t.Context(), &Auth{ID: "pending", Provider: "test", Metadata: map[string]any{"test": true}})
	if outcome, known := SaveOutcomeFromError(err); !known || outcome != SaveOutcomeUncertain || !errors.Is(err, store.deleteErr) {
		t.Fatalf("save outcome: %v", err)
	}
	if m.credentials.identitiesComplete() || m.credentials.get("pending") != nil {
		t.Fatal("unknown persistence result treated as current")
	}
}

func TestFailedFillOrderDoesNotPublishSavedCredential(t *testing.T) {
	for _, create := range []bool{true, false} {
		store := &publicationStore{}
		m := NewManager(store, nil, nil)
		if err := m.ConfigureFillOrder(filepath.Join(t.TempDir(), "config.yaml")); err != nil {
			t.Fatal(err)
		}
		if err := m.InitializeFillOrder(); err != nil {
			t.Fatal(err)
		}
		if err := m.CloseFillOrder(); err != nil {
			t.Fatal(err)
		}
		a := &Auth{ID: "fixture.json", Provider: "test", Metadata: map[string]any{"fixture": true}}
		write := m.Register
		if create {
			write = m.RegisterIfAbsent
		}
		if _, err := write(t.Context(), a); err == nil {
			t.Fatal("expected order write failure")
		}
		if _, ok := m.GetByID(a.ID); ok || store.saved != nil {
			t.Fatal("rollback left a runtime or stored credential")
		}
		if m.credentials.indexes.relations.persisted[a.ID] != nil {
			t.Errorf("create=%v: rolled-back credential remains in persisted view", create)
		}
	}
}

func TestCredentialOrderUsesStoredGenerationInsteadOfRuntimeOverlay(t *testing.T) {
	store := &publicationStore{}
	m := NewManager(store, nil, nil)
	old := &Auth{ID: "same", Provider: "test", Label: "durable", Metadata: map[string]any{"fixture": true}}
	store.saved = old.Clone()
	if err := m.Load(t.Context()); err != nil {
		t.Fatal(err)
	}
	runtime := old.Clone()
	runtime.Label = "runtime"
	if _, err := m.Register(WithSkipPersist(t.Context()), runtime); err != nil {
		t.Fatal(err)
	}
	if err := m.ConfigureFillOrder(filepath.Join(t.TempDir(), "config.yaml")); err != nil {
		t.Fatal(err)
	}
	if err := m.InitializeFillOrder(); err != nil {
		t.Fatal(err)
	}
	if err := m.CloseFillOrder(); err != nil {
		t.Fatal(err)
	}
	candidate := old.Clone()
	candidate.Label = "attempt"
	candidate.Attributes = map[string]string{"priority": "2"}
	if _, err := m.Update(t.Context(), candidate); err == nil {
		t.Fatal("missing order failure")
	}
	current, _ := m.GetByID(old.ID)
	if current.Label != "runtime" || store.saved == nil || store.saved.Label != "durable" || store.lists != 1 {
		t.Fatal("runtime overlay was persisted or unrelated credentials were read")
	}
	m.MarkChatGPTWebDependencyIndexDirty()
	store.listErr = errors.New("snapshot unavailable")
	if _, err := m.Update(t.Context(), candidate); !errors.Is(err, store.listErr) || store.saved == nil || store.saved.Label != "durable" {
		t.Fatalf("write without rollback data: %v", err)
	}
}

func TestConcurrentConditionalRegistrationPublishesOneGeneration(t *testing.T) {
	m := NewManager(nil, nil, nil)
	observer := &publicationObserver{}
	m.SetProxyResolver(observer)
	var writers sync.WaitGroup
	results := make(chan error, 32)
	for i := 0; i < cap(results); i++ {
		writers.Go(func() {
			_, err := m.RegisterIfAbsent(t.Context(), &Auth{ID: "same", Provider: "test"})
			results <- err
		})
	}
	writers.Wait()
	close(results)
	success := 0
	for err := range results {
		if err == nil {
			success++
		} else if !errors.Is(err, ErrAuthAlreadyExists) {
			t.Fatal(err)
		}
	}
	if success != 1 || len(m.List()) != 1 || !slices.Equal(observer.ids, []string{"same"}) {
		t.Fatalf("successes %d, notifications %d", success, len(observer.ids))
	}
}

func BenchmarkCredentialPublication(b *testing.B) {
	m := NewManager(nil, nil, nil)
	ctx := WithSkipPersist(b.Context())
	a, err := m.Register(ctx, &Auth{ID: "example", Provider: "test", Status: StatusActive, Attributes: map[string]string{"priority": "1"}, Metadata: map[string]any{"example": true}})
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := m.Update(ctx, a); err != nil {
			b.Fatal(err)
		}
	}
}
