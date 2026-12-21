package auth

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"testing"

	sdkaccess "github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
)

// scanCredentialTargetForTest keeps the original matching order independent
// of the index, including collisions with otherwise ineligible credentials.
func scanCredentialTargetForTest(m *Manager, raw string) (id, code string, status int) {
	selector, err := sdkaccess.NormalizeCredentialTarget(raw)
	if err != nil {
		return "", "invalid_credential_target", http.StatusBadRequest
	}
	if m == nil {
		return "", "credential_target_unavailable", http.StatusServiceUnavailable
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	var match *Auth
	for _, a := range m.credentials.records {
		if a == nil {
			continue
		}
		alias, _ := a.Metadata[RoutingAliasMetadataKey].(string)
		alias, _ = sdkaccess.NormalizeCredentialTarget(alias)
		if a.Index != selector && alias != selector {
			continue
		}
		if match != nil && match.ID != a.ID {
			return "", "credential_target_ambiguous", http.StatusConflict
		}
		match = a
	}
	if match == nil {
		return "", "credential_target_not_found", http.StatusNotFound
	}
	if match.Disabled || match.Status == StatusDisabled || IsRetiredGeminiCLIAuth(match) || ChatGPTWebAuthRetainedForDependents(match) {
		return "", "credential_target_disabled", http.StatusForbidden
	}
	return match.ID, "", 0
}

func checkCredentialTargetIndex(t *testing.T, m *Manager, selectors ...string) {
	t.Helper()
	for _, selector := range selectors {
		wantID, wantCode, wantStatus := scanCredentialTargetForTest(m, selector)
		got, err := m.ResolveCredentialTarget(selector)
		if wantCode == "" {
			if err != nil || got == nil || got.ID != wantID {
				t.Fatalf("selector %q: expected %q, got error %v or wrong credential", selector, wantID, err)
			}
		} else if e, ok := err.(*Error); !ok || e.Code != wantCode || e.HTTPStatus != wantStatus || got != nil {
			t.Fatalf("selector %q: expected %s (%d), got %v, returned credential=%t", selector, wantCode, wantStatus, err, got != nil)
		}
	}
}

func targetIndexFixture(id, index string, alias any) *Auth {
	return &Auth{
		ID: id, Provider: "test", Index: index, indexAssigned: true, Status: StatusActive,
		Metadata: map[string]any{RoutingAliasMetadataKey: alias},
	}
}

func TestCredentialTargetIndexDifferential(t *testing.T) {
	checkCredentialTargetIndex(t, nil, "", "unavailable")
	m := NewManager(nil, nil, nil)
	maxAlias := strings.Repeat("a", 64)
	selectors := []string{"alpha", " BETA ", "gamma", "d_4", "e-5", "missing", "id-1", "label", "filename", "prefix", "bad/alias", "", maxAlias, maxAlias + "a"}
	indexes := []string{"alpha", "beta", "gamma", "d_4", "e-5", " alpha ", "GAMMA"}
	aliases := []any{"alpha", "Beta", " GAMMA ", "d_4", "E-5", "", nil, 42, []string{"gamma"}, "bad/alias", maxAlias, maxAlias + "a"}
	rng := rand.New(rand.NewPCG(211, 1213))
	for step := 0; step < 240; step++ {
		id := fmt.Sprintf("id-%d", rng.IntN(12))
		m.mu.Lock()
		switch rng.IntN(10) {
		case 0, 1:
			m.removeAuthLocked(id)
		case 2:
			m.rebuildAuthIndexesLocked([]*Auth{targetIndexFixture("stored", "missing", "alpha")}, true)
		default:
			a := targetIndexFixture(id, indexes[rng.IntN(len(indexes))], aliases[rng.IntN(len(aliases))])
			a.FileName, a.Label, a.Prefix = "filename", "label", "prefix"
			switch rng.IntN(8) {
			case 0:
				a.Status = StatusDisabled
			case 1:
				a.Disabled = true
			case 2:
				a.Provider = "gemini-cli"
			case 3:
				a.Provider = "codex"
				a.Metadata[chatGPTWebDeletionStateKey] = ChatGPTWebDeletionStateRetained
			case 4:
				a.Status, a.Unavailable = StatusError, true
				a.Metadata["expired"] = "2000-01-01T00:00:00Z"
			}
			m.installAuthLocked(id, a)
		}
		m.mu.Unlock()
		checkCredentialTargetIndex(t, m, selectors...)
	}
}

func TestCredentialTargetIndexPublishedChanges(t *testing.T) {
	ctx := WithSkipPersist(t.Context())
	m := NewManager(nil, nil, nil)
	a, err := m.Register(ctx, targetIndexFixture("owner", "alpha", " Alpha "))
	if err != nil {
		t.Fatal(err)
	}
	checkCredentialTargetIndex(t, m, "alpha", "owner", "beta")
	b := targetIndexFixture("second", "beta", "ALPHA")
	b.Disabled = true
	b, err = m.Register(ctx, b)
	if err != nil {
		t.Fatal(err)
	}
	checkCredentialTargetIndex(t, m, "alpha", "beta")
	if found, ok := m.GetByAuthIndex("alpha"); !ok || found.ID != a.ID {
		t.Fatal("an alias interfered with the management index")
	}
	b.Index, b.Disabled, b.Metadata[RoutingAliasMetadataKey] = "alpha", false, "Gamma"
	b, err = m.Update(ctx, b)
	if err != nil {
		t.Fatal(err)
	}
	checkCredentialTargetIndex(t, m, "alpha", "beta", "gamma")
	if _, ok := m.GetByAuthIndex("gamma"); ok {
		t.Fatal("an alias was exposed as a management index")
	}
	revision := m.ManagementAuthCatalogRevision()
	b, applied, err := m.UpdateRuntimeMetadataIfCurrent(ctx, b, map[string]any{RoutingAliasMetadataKey: "Delta"})
	if !applied || err != nil {
		t.Fatalf("metadata change applied=%t, err=%v", applied, err)
	}
	checkCredentialTargetIndex(t, m, "alpha", "gamma", "DELTA")
	if got, catalog := m.ManagementAuthCatalogSnapshot(); got != revision {
		t.Fatal("an alias-only edit changed the management catalog")
	} else {
		for _, row := range catalog {
			if _, present := row.Metadata[RoutingAliasMetadataKey]; present {
				t.Fatal("a target alias leaked into the management catalog")
			}
		}
	}
	snapshot, err := m.ResolveCredentialTarget("delta")
	if err != nil {
		t.Fatal(err)
	}
	snapshot.Metadata[RoutingAliasMetadataKey] = "outside"
	if err = m.Delete(ctx, a.ID); err != nil {
		t.Fatal(err)
	}
	checkCredentialTargetIndex(t, m, "alpha", "delta", "outside")
	if _, applied, err = m.MutateRuntimeMetadataIfCurrent(ctx, b, func(current *Auth) {
		delete(current.Metadata, RoutingAliasMetadataKey)
	}); err != nil || !applied {
		t.Fatalf("clear applied=%t, err=%v", applied, err)
	}
	checkCredentialTargetIndex(t, m, "alpha", "delta")
	if err = m.Delete(ctx, b.ID); err != nil {
		t.Fatal(err)
	}
	checkCredentialTargetIndex(t, m, "alpha", "delta")
	if idx := &m.credentials.indexes.targets; len(idx.byAlias)+len(idx.aliasByID)+len(idx.shared)+len(idx.recheck)+len(idx.possible) != 0 {
		t.Fatal("removed credentials left target index entries")
	}
}

func TestCredentialTargetIndexLoadAndFailedEdit(t *testing.T) {
	store := &saveOutcomePersistedSnapshotStore{chatGPTWebDependencyTestStore: newChatGPTWebDependencyTestStore(
		targetIndexFixture("first", "alpha", "one"), targetIndexFixture("second", "beta", "two"),
	)}
	m := NewManager(store, nil, nil)
	ctx := t.Context()
	if err := m.Load(ctx); err != nil {
		t.Fatal(err)
	}
	checkCredentialTargetIndex(t, m, "one", "two", "alpha", "beta")
	a, err := m.ResolveCredentialTarget("one")
	if err != nil {
		t.Fatal(err)
	}
	store.saveErr = errors.New("fixture save failed")
	if _, _, err = m.UpdateRuntimeMetadataIfCurrent(ctx, a, map[string]any{RoutingAliasMetadataKey: "two"}); !errors.Is(err, store.saveErr) {
		t.Fatalf("expected failed save, got %v", err)
	}
	checkCredentialTargetIndex(t, m, "one", "two")
	store.replaceOutsideManager(a.ID, func(current *Auth) {
		current.Metadata[RoutingAliasMetadataKey] = "TWO"
		current.Disabled = true
	})
	if err = m.Load(ctx); err != nil {
		t.Fatal(err)
	}
	checkCredentialTargetIndex(t, m, "one", "two", "alpha", "beta")
	if err = m.Delete(WithSkipPersist(ctx), a.ID); err != nil {
		t.Fatal(err)
	}
	m.mu.Lock()
	m.rebuildAuthIndexesLocked([]*Auth{a}, true)
	m.mu.Unlock()
	checkCredentialTargetIndex(t, m, "one", "two", "alpha", "beta")
}

func TestCredentialTargetIndexInPlaceAndPartialState(t *testing.T) {
	m := NewManager(nil, nil, nil)
	a, err := m.Register(WithSkipPersist(t.Context()), targetIndexFixture("a", "alpha", "first"))
	if err != nil {
		t.Fatal(err)
	}
	checkCredentialTargetIndex(t, m, "alpha", "first")
	m.mu.Lock()
	m.credentials.records["direct"] = targetIndexFixture("direct", "second", "ALPHA")
	m.mu.Unlock()
	checkCredentialTargetIndex(t, m, "alpha", "second")
	m.mu.Lock()
	delete(m.credentials.records, "direct")
	current := m.credentials.records[a.ID]
	current.Index, current.Metadata[RoutingAliasMetadataKey] = "moved", "changed"
	m.credentials.updateManagementAuthCatalogLocked(current)
	lazy := targetIndexFixture("lazy", "previous", "independent")
	lazy.indexAssigned = false
	m.installAuthLocked(lazy.ID, lazy)
	m.mu.Unlock()
	checkCredentialTargetIndex(t, m, "alpha", "moved", "first", "changed", "previous")
	m.mu.Lock()
	index := lazy.EnsureIndex()
	m.mu.Unlock()
	checkCredentialTargetIndex(t, m, "alpha", "moved", "previous", index)
}

func TestCredentialTargetIndexEmptyMetadataPublication(t *testing.T) {
	store := &saveOutcomePersistedSnapshotStore{chatGPTWebDependencyTestStore: newChatGPTWebDependencyTestStore()}
	m := NewManager(store, nil, nil)
	ctx := t.Context()
	input := &Auth{ID: "empty", Provider: "test", Metadata: map[string]any{}}
	registered, err := m.Register(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	assertUnpublished := func(alias string) {
		t.Helper()
		current, ok := m.GetByID(input.ID)
		if !ok || current.Metadata == nil || len(current.Metadata) != 0 {
			t.Errorf("unpublished metadata reached the live credential during %q", alias)
		}
		got, err := m.ResolveCredentialTarget(alias)
		if e, ok := err.(*Error); !ok || e.Code != "credential_target_not_found" || got != nil {
			t.Errorf("lookup of unpublished alias %q succeeded=%t, err=%v", alias, got != nil, err)
		}
	}
	store.saveErr = errors.New("fixture save failure")
	if _, applied, err := m.UpdateRuntimeMetadataIfCurrent(ctx, registered, map[string]any{RoutingAliasMetadataKey: "pending"}); applied || !errors.Is(err, store.saveErr) {
		t.Fatalf("failed edit applied=%t, err=%v", applied, err)
	}
	assertUnpublished("pending")
	snapshot, err := m.ResolveCredentialTarget(registered.Index)
	if err != nil {
		t.Fatal(err)
	}
	byID, ok := m.GetByID(input.ID)
	if !ok {
		t.Fatal("missing registered credential")
	}
	for _, draft := range []*Auth{input, registered, byID, snapshot} {
		draft.Metadata[RoutingAliasMetadataKey] = "unpublished"
	}
	assertUnpublished("unpublished")
	if len(m.credentials.indexes.targets.recheck) != 0 || len(m.credentials.indexes.targets.possible) != 0 {
		t.Fatal("published empty metadata requires no lookup-time recheck")
	}
	store.saveErr = nil
	if _, applied, err := m.UpdateRuntimeMetadataIfCurrent(ctx, registered, map[string]any{RoutingAliasMetadataKey: "pending"}); !applied || err != nil {
		t.Fatalf("retry applied=%t, err=%v", applied, err)
	}
	if got, err := m.ResolveCredentialTarget("PENDING"); err != nil || got == nil || got.ID != input.ID {
		t.Fatalf("persisted alias missing: %v", err)
	}
}

func TestCredentialTargetIndexWebSnapshotRestore(t *testing.T) {
	m := NewManager(nil, nil, nil)
	a := targetIndexFixture("web", "alpha", "before")
	a.Provider, a.instanceID = "chatgpt-web", "same-instance"
	b := targetIndexFixture("other", "before", "second")
	m.mu.Lock()
	m.installAuthLocked(a.ID, a)
	m.installAuthLocked(b.ID, b)
	next := a.Clone()
	next.Metadata[RoutingAliasMetadataKey] = "after"
	m.installAuthLocked(a.ID, next)
	m.rebuildAuthIndexesLocked(nil, false)
	m.mu.Unlock()
	checkCredentialTargetIndex(t, m, "before", "after")
	m.mu.Lock()
	// Match the dynamic Web model rollback after a concurrent metadata edit.
	*m.credentials.records[a.ID] = *a
	m.mu.Unlock()
	checkCredentialTargetIndex(t, m, "before", "after", "alpha")
	m.mu.Lock()
	again := a.Clone()
	again.Index, again.Metadata[RoutingAliasMetadataKey] = "moved", "last"
	m.installAuthLocked(a.ID, again)
	m.mu.Unlock()
	checkCredentialTargetIndex(t, m, "before", "after", "last", "moved", "alpha")
	m.mu.Lock()
	*m.credentials.records[a.ID] = *a
	m.mu.Unlock()
	checkCredentialTargetIndex(t, m, "before", "after", "last", "moved", "alpha")
	m.mu.Lock()
	m.removeAuthLocked(a.ID)
	m.mu.Unlock()
	checkCredentialTargetIndex(t, m, "before", "after", "last", "moved", "alpha")
	if len(m.credentials.indexes.targets.recheck) != 0 || len(m.credentials.indexes.targets.possible) != 0 {
		t.Fatal("removed Web instance left a recheck candidate")
	}
}

func TestCredentialTargetIndexConcurrentPublish(t *testing.T) {
	m := NewManager(nil, nil, nil)
	publish := func(i int) {
		a := targetIndexFixture("owner", "shared", "owner-alias")
		b := targetIndexFixture("other", "unique", "SHARED")
		b.Disabled = true
		if i%2 != 0 {
			b.Index, b.Metadata[RoutingAliasMetadataKey] = "shared", "unique"
		}
		m.mu.Lock()
		if i%3 == 0 {
			m.replaceAuthsLocked(map[string]*Auth{a.ID: a, b.ID: b}, nil, false)
		} else {
			m.removeAuthLocked(b.ID)
			m.installAuthLocked(b.ID, b)
		}
		m.mu.Unlock()
	}
	publish(0)
	var wg sync.WaitGroup
	for range 3 {
		wg.Go(func() {
			for range 200 {
				a, err := m.ResolveCredentialTarget("shared")
				if e, ok := err.(*Error); !ok || e.Code != "credential_target_ambiguous" || a != nil {
					t.Errorf("partially published collision: %v", err)
					return
				}
				if a, err = m.ResolveCredentialTarget("owner-alias"); err != nil || a == nil || a.ID != "owner" {
					t.Errorf("stable target lost during publication: %v", err)
					return
				}
			}
		})
	}
	for i := 1; i <= 100; i++ {
		publish(i)
	}
	wg.Wait()
}

func TestCredentialTargetIndexCollisionOwnersAndExactMatch(t *testing.T) {
	m := NewManager(nil, nil, nil)
	m.mu.Lock()
	m.replaceAuthsLocked(map[string]*Auth{
		"padded": targetIndexFixture("padded", " alpha ", 1),
		"upper":  targetIndexFixture("upper", "ALPHA", "invalid name"),
		"blank":  targetIndexFixture("blank", "", "alias-only"),
	}, nil, false)
	m.mu.Unlock()
	checkCredentialTargetIndex(t, m, "alpha", "alias-only", "blank", "upper", "padded")
	for i := range 4 {
		a := targetIndexFixture(fmt.Sprintf("owner-%d", i), fmt.Sprintf("index-%d", i), "ALPHA")
		switch i {
		case 1:
			a.Disabled = true
		case 2:
			a.Unavailable, a.Status = true, StatusError
			a.Metadata["expired"] = "2000-01-01T00:00:00Z"
		case 3:
			a.Provider = "gemini-cli"
		}
		m.mu.Lock()
		m.installAuthLocked(a.ID, a)
		m.mu.Unlock()
		checkCredentialTargetIndex(t, m, "alpha", a.Index)
	}
	for _, i := range []int{0, 2, 3, 1} {
		m.mu.Lock()
		m.removeAuthLocked(fmt.Sprintf("owner-%d", i))
		m.mu.Unlock()
		checkCredentialTargetIndex(t, m, "alpha")
	}
	if _, ok := m.credentials.indexes.targets.shared["alpha"]; ok || m.credentials.indexes.targets.byAlias["alpha"] != "" {
		t.Fatal("collision set remained after final removal")
	}
	// Some SDK stores use non-canonical map keys. A valid credential must
	// not hide a second record just because its trimmed ID is unavailable.
	m.mu.Lock()
	m.replaceAuthsLocked(map[string]*Auth{
		"canonical": targetIndexFixture("canonical", "alpha", "first"),
		" padded ":  targetIndexFixture(" padded ", "beta", "ALPHA"),
	}, nil, true)
	m.mu.Unlock()
	checkCredentialTargetIndex(t, m, "alpha", "beta", "first")
}
