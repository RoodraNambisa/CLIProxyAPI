package auth

import (
	"errors"
	"testing"
)

func TestCredentialStoreConditionChecksInsideMutationBarrier(t *testing.T) {
	m := NewManagerWithIsolatedModels(nil, nil, nil)
	other := NewManagerWithIsolatedModels(nil, nil, nil)
	store, version := m.CredentialStoreSnapshot()
	ctx := m.WithCredentialStoreRevision(t.Context(), version)
	target := &Auth{ID: "fixture", Provider: "fixture"}
	if _, err := other.RegisterIfAbsent(ctx, target.Clone()); !errors.Is(err, ErrCredentialStoreChanged) {
		t.Fatalf("other owner: %v", err)
	}
	child, release, err := m.LockAuthMutation(ctx, target)
	if err != nil {
		t.Fatal(err)
	}
	_, err = m.RegisterIfAbsent(m.WithCredentialStoreRevision(child, version+1), target.Clone())
	release()
	if !errors.Is(err, ErrCredentialStoreChanged) {
		t.Fatalf("nested write: %v", err)
	}
	m.SetStore(store)
	if _, err = m.RegisterIfAbsent(ctx, target.Clone()); !errors.Is(err, ErrCredentialStoreChanged) {
		t.Fatalf("retired store: %v", err)
	}
	if _, ok := m.GetByID(target.ID); ok {
		t.Fatal("retired conditional write became visible")
	}
	_, latest := m.CredentialStoreSnapshot()
	if _, err = m.RegisterIfAbsent(m.WithCredentialStoreRevision(t.Context(), latest), target.Clone()); err != nil {
		t.Fatal(err)
	}
	if _, err = m.Update(t.Context(), target.Clone()); err != nil {
		t.Fatalf("ordinary update: %v", err)
	}
}

func TestStoreLifetimeRetiresOnlyTheReplacedOwner(t *testing.T) {
	a, b := NewManager(nil, nil, nil), NewManager(nil, nil, nil)
	ctx, version := a.CredentialStoreLifetime()
	peer, _ := b.CredentialStoreLifetime()
	store, expected := a.CredentialStoreSnapshot()
	if version != expected || ctx.Err() != nil {
		t.Fatal("store lease did not match revision")
	}
	a.SetStore(store)
	next, revision := a.CredentialStoreLifetime()
	if ctx.Err() == nil || next.Err() != nil || peer.Err() != nil || next == ctx || revision == version {
		t.Fatal("store rebind did not release only its previous observers")
	}
}
