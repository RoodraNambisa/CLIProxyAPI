package management

import (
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
