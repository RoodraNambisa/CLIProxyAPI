package auth

import (
	"testing"
)

// A deterministic writer runs after the reader releases the directory. The
// collected summaries and the revision must still describe one generation.
type replaceOnReadUnlock func()

func (replaceOnReadUnlock) RLock()           {}
func (replace replaceOnReadUnlock) RUnlock() { replace() }

func TestCatalogDoesNotMixGenerations(t *testing.T) {
	d := newCredentialDirectory()
	for _, id := range []string{"z", "a"} {
		d.installLocked(id, &Auth{ID: id, Provider: "test", Metadata: map[string]any{"email": "old@example.com"}}, nil)
	}
	first := d.indexes.revision
	view := credentialReader{directory: &d, guard: replaceOnReadUnlock(func() {
		d.installLocked("a", &Auth{ID: "a", Provider: "test", Metadata: map[string]any{"email": "new@example.com"}}, nil)
		d.removeLocked("z")
	})}
	revision, result := view.managementAuthCatalogSnapshot()
	if revision != first || len(result) != 2 || result[0].ID != "a" || result[1].ID != "z" || result[0].Metadata["email"] != "old@example.com" {
		t.Fatalf("mixed catalog generations: revision=%d count=%d", revision, len(result))
	}
	result[0].Metadata["email"] = "overwritten"
	if d.indexes.management["a"].Metadata["email"] != "new@example.com" || d.indexes.revision == first {
		t.Fatal("reader mutated the new catalog")
	}
}

func TestMetadataSummaryDoesNotShareNestedCollections(t *testing.T) {
	m := NewManager(nil, nil, nil)
	a := &Auth{ID: "fixture", Provider: "test", Metadata: map[string]any{"config": map[string]any{"roles": []any{"primary"}}}}
	if _, err := m.Register(WithSkipPersist(t.Context()), a); err != nil {
		t.Fatal(err)
	}
	roles := func(a *Auth) []any { return a.Metadata["config"].(map[string]any)["roles"].([]any) }
	summaries := m.ListMetadataSummaries("config")
	roles(summaries[0])[0] = "changed"
	current, ok := m.GetByID(a.ID)
	if !ok || roles(current)[0] != "primary" {
		t.Fatal("summary shared the stored metadata map")
	}
}
