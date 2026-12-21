package auth

import (
	"context"
	"testing"
)

type directorySaveStore struct {
	Store
	onSave func()
}

func (s *directorySaveStore) Save(_ context.Context, a *Auth) (string, error) {
	s.onSave()
	a.Attributes[SourceHashAttributeKey] = "saved"
	return a.ID, nil
}

func TestCredentialSaveChecksTheInstanceAndSourceItStartedWith(t *testing.T) {
	for _, tc := range []struct {
		name    string
		current *Auth
		want    string
	}{
		{"same", &Auth{instanceID: "first"}, "saved"},
		{"replaced", &Auth{instanceID: "second"}, "prior"},
		{"reinstalled", &Auth{instanceID: "first", installationID: "next"}, "prior"},
		{"retired state replaced", &Auth{instanceID: "first", instanceState: &authInstanceState{}}, "prior"},
		{"source changed", &Auth{instanceID: "first", Attributes: map[string]string{SourceHashAttributeKey: "newer"}}, "newer"},
		{"removed", nil, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &directorySaveStore{}
			m := NewManager(store, nil, nil)
			a := &Auth{ID: "fixture.json", Provider: "test", instanceID: "first", Attributes: map[string]string{SourceHashAttributeKey: "prior"}, Metadata: map[string]any{"test": true}}
			m.credentials.installLocked(a.ID, a, nil)
			store.onSave = func() {
				m.mu.Lock()
				defer m.mu.Unlock()
				if tc.current == nil {
					m.credentials.removeLocked(a.ID)
					return
				}
				next := a.Clone()
				next.instanceID = tc.current.instanceID
				next.installationID = tc.current.installationID
				next.instanceState = tc.current.instanceState
				if tc.current.Attributes != nil {
					next.Attributes = tc.current.Attributes
				}
				m.credentials.installLocked(a.ID, next, nil)
			}
			if err := m.persistAuthWithoutLock(t.Context(), a.Clone(), true); err != nil {
				t.Fatal(err)
			}
			current, _ := m.GetByID(a.ID)
			if got := authSourceHash(current); got != tc.want {
				t.Fatalf("active source %q, want %q", got, tc.want)
			}
			if m.credentials.persistedRevision != 1 || authSourceHash(m.credentials.indexes.relations.persisted[a.ID]) != "saved" {
				t.Fatal("failed to publish the actual persisted record")
			}
		})
	}
}
