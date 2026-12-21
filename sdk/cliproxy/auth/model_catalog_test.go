package auth

import (
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func TestUninitializedManagerDoesNotAdvertiseModels(t *testing.T) {
	if (&Manager{}).AuthSupportsRouteModel(&Auth{ID: "no-directory"}, "not-registered") {
		t.Fatal("empty manager claimed an unregistered model")
	}
}

func TestPreviewRetiresForeignAttemptSnapshot(t *testing.T) {
	const id, model = "preview-scope", "preview-alias"
	raw := &Auth{ID: id, Provider: "claude", Status: StatusActive}
	req := core.Request{Model: model}
	for _, limit := range []int{16, 64} {
		m := NewManagerWithIsolatedModels(nil, nil, nil)
		m.ModelDirectory().RegisterClient(id, "claude", []*registry.ModelInfo{{ID: model, MaxCompletionTokens: limit}})
		next, err := m.PreviewCredentialRequest(raw, req)
		if err != nil {
			t.Fatal(err)
		}
		if info := ScopedModelInfo(next); info == nil || info.MaxCompletionTokens != limit {
			t.Fatalf("missing scoped limit %d", limit)
		}
		if _, bound := ResolvedModelInputModalities(next); bound {
			t.Fatal("implicit catalog created an explicit modality rule")
		}
		req = next
	}
	shared := NewManager(nil, nil, nil)
	cleared, err := shared.PreviewCredentialRequest(raw, req)
	if err != nil || ScopedModelInfo(cleared) != nil {
		t.Fatalf("retained private snapshot, err=%v", err)
	}
	if info := ScopedModelInfo(req); info == nil || info.MaxCompletionTokens != 64 {
		t.Fatal("rewrote another request's metadata")
	}
}

func TestManagerCatalogIsolation(t *testing.T) {
	for _, local := range []string{"east-model", "west-model"} {
		t.Run(local, func(t *testing.T) {
			t.Parallel()
			const id = "same-catalog-credential"
			const shared = "shared-route"
			foreign := "west-model"
			if local == foreign {
				foreign = "east-model"
			}
			m := NewManagerWithIsolatedModels(nil, &RoundRobinSelector{}, nil)
			directory := m.ModelDirectory()
			directory.RegisterClient(id, "codex", []*registry.ModelInfo{{ID: local}, {ID: shared}})
			directory.SetClientModelAvailability(func() registry.ClientModelAvailability {
				return registry.ClientModelAvailability{id: {shared: {}}}
			})
			ctx := WithSkipPersist(t.Context())
			a, err := m.Register(ctx, &Auth{ID: id, Provider: "codex", Status: StatusActive})
			if err != nil {
				t.Fatal(err)
			}
			view := previewTestView(t, m, RoutingPreviewQuery{Model: local, Provider: a.Provider}, time.Now())
			if view.Available != 1 || !slices.Contains(view.Models, local) || slices.Contains(view.Models, foreign) {
				t.Fatalf("preview available=%d models=%v", view.Available, view.Models)
			}
			for _, model := range []string{local, foreign, shared} {
				want := model == local
				if m.WebsocketRouteReady(a, model) != want {
					t.Errorf("websocket %q want ready=%t", model, want)
				}
				single, errSingle := m.scheduler.pickSingle(ctx, "codex", model, core.Options{}, nil)
				if (single != nil && errSingle == nil) != want {
					t.Errorf("single %q want ready=%t, err=%v", model, want, errSingle)
				}
				mixed, _, errMixed := m.scheduler.pickMixed(ctx, []string{"test", "codex"}, model, core.Options{}, nil)
				if (mixed != nil && errMixed == nil) != want {
					t.Errorf("mixed %q want ready=%t, err=%v", model, want, errMixed)
				}
			}
			m.MarkResult(ctx, Result{AuthID: id, Provider: a.Provider, Model: local, Error: &Error{HTTPStatus: http.StatusTooManyRequests, Message: "rate limited"}})
			if directory.GetModelCount(local) != 0 {
				t.Error("quota failure was not projected to the originating registry")
			}
			m.MarkResult(ctx, Result{AuthID: id, Provider: a.Provider, Model: local, Success: true})
			if directory.GetModelCount(local) != 1 {
				t.Error("successful attempt did not resume the local model")
			}
		})
	}
}

func TestStoreCloneCannotImportAnotherManagerCatalog(t *testing.T) {
	const id = "cross-manager-web"
	makeManager := func(model string) *Manager {
		r := registry.NewModelRegistry()
		r.RegisterClient(id, "chatgpt-web", []*registry.ModelInfo{{ID: model, Type: registry.OpenAIImageModelType}})
		return newManagerWithRegistry(nil, nil, nil, r)
	}
	a, err := makeManager("first-image").Register(WithSkipPersist(t.Context()), &Auth{ID: id, Provider: "chatgpt-web", Status: StatusActive})
	if err != nil {
		t.Fatal(err)
	}
	b := makeManager("second-image").prepareLoadedAuth(a.Clone(), nil, &config.Config{})
	if b == nil || b.instanceState == a.instanceState || b.instanceID == a.instanceID {
		t.Fatal("import retained foreign runtime state")
	}
	first, second := ChatGPTWebImageModelIDs(a), ChatGPTWebImageModelIDs(b)
	if !slices.Contains(first, "first-image") || !slices.Contains(second, "second-image") ||
		slices.Contains(second, "first-image") || slices.Contains(first, "second-image") {
		t.Fatalf("image projections crossed managers: %v, %v", first, second)
	}
}
