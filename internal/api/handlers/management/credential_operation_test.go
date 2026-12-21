package management

import (
	"context"
	"net/http"
	"sync"
	"testing"

	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func operationFixture(t *testing.T, label string) *coreauth.Manager {
	t.Helper()
	m := coreauth.NewManager(nil, nil, nil)
	_, err := m.Register(coreauth.WithSkipPersist(t.Context()), &coreauth.Auth{
		ID: "same.json", Provider: "test", Label: label, Index: "same", Status: coreauth.StatusActive,
	})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestCredentialOperationRejectsChangedRoutingOwner(t *testing.T) {
	first, second := operationFixture(t, "first"), operationFixture(t, "second")
	h := &Handler{}
	h.SetAuthManager(first)
	operation := h.credentialOperation()
	before, _ := first.GetByID("same.json")
	h.SetAuthManager(second)
	if operation.owner.manager != first || h.credentialOperation().owner.manager != second {
		t.Fatal("swapping the manager redirected an existing operation")
	}
	changes := authFileFieldValues{routingOwner: operation.owner, routingRevision: coreauth.RoutingRevision(before)}
	_, status, _ := operation.updateAuthFileFields(t.Context(), before, changes)
	if status != http.StatusConflict {
		t.Fatalf("expected conflict for a retired owner, got %d", status)
	}
	for manager, expected := range map[*coreauth.Manager]string{first: "first", second: "second"} {
		if a, ok := manager.GetByID("same.json"); !ok || a.Label != expected {
			t.Fatal("edit reached the wrong credential")
		}
	}
}

func TestCredentialOperationConcurrentReplacement(t *testing.T) {
	first, second := operationFixture(t, "first"), operationFixture(t, "second")
	h := &Handler{}
	h.SetAuthManager(first)
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 160 {
			h.SetAuthManager(second)
			h.SetAuthManager(nil)
			h.SetAuthManager(first)
		}
	})
	for range 4 {
		wg.Go(func() {
			for range 100 {
				op := h.credentialOperation()
				manager := op.owner.manager
				if manager != nil {
					got := op.findAuthForCooldown("same.json")
					expected, _ := manager.GetByID("same.json")
					if got == nil || got.Label != expected.Label {
						t.Error("lookup crossed a manager boundary")
						return
					}
				}
				h.usageAuthInfoByIndex()
			}
		})
	}
	wg.Wait()
}

type ownedTestStore struct {
	memoryAuthStore
	rebound int
}

func (s *ownedTestStore) SetBaseDir(string) { s.rebound++ }

func TestManagementCredentialSaveUsesInjectedOwner(t *testing.T) {
	fallback := &memoryAuthStore{}
	left, right := &ownedTestStore{}, &ownedTestStore{}
	manager := coreauth.NewManager(left, nil, nil)
	other := coreauth.NewManager(right, nil, nil)
	t.Cleanup(manager.StopAutoRefresh)
	t.Cleanup(other.StopAutoRefresh)
	h := &Handler{authManager: manager, tokenStore: fallback}
	save := func(label string) error {
		_, err := h.saveTokenRecord(t.Context(), &coreauth.Auth{ID: "same", Label: label, Provider: "example"})
		return err
	}
	if err := save("left"); err != nil {
		t.Fatal(err)
	}
	h.SetAuthManager(other)
	if err := save("right"); err != nil {
		t.Fatal(err)
	}
	if len(fallback.items) != 0 || left.items["same"] == nil || right.items["same"] == nil ||
		left.items["same"].Label != "left" || right.items["same"].Label != "right" {
		t.Fatal("credential was saved to a different service's store")
	}
	if left.rebound != 0 || right.rebound != 0 {
		t.Fatal("the handler changed the directory of an injected store")
	}
	h.SetPostAuthHook(func(context.Context, *coreauth.Auth) error {
		h.SetAuthManager(manager)
		h.SetAuthManager(other)
		return nil
	})
	if err := save("late"); err == nil {
		t.Fatal("accepted after an owner change")
	}
	h.SetPostAuthHook(func(context.Context, *coreauth.Auth) error {
		other.SetStore(left)
		return nil
	})
	if err := save("stale"); err == nil {
		t.Fatal("accepted after a store switch")
	}
	if len(fallback.items) != 0 || left.items["same"].Label != "left" || right.items["same"].Label != "right" {
		t.Fatal("rejected operation changed a credential")
	}
	h.SetPostAuthHook(nil)
	h.SetAuthManager(nil)
	if err := save("standalone"); err != nil || fallback.items["same"] == nil {
		t.Fatal("standalone handler lost its configured store")
	}
}
