package access

import (
	"context"
	"net/http"
	"slices"
	"testing"
)

type extension string

func (e extension) Identifier() string { return string(e) }
func (e extension) Authenticate(context.Context, *http.Request) (*Result, *AuthError) {
	return &Result{Provider: e.Identifier()}, nil
}

func TestConfiguredProviderRespectsReservedSlot(t *testing.T) {
	for _, name := range []string{"first", AccessProviderTypeConfigAPIKey, "last"} {
		RegisterProvider(name, extension(name))
		t.Cleanup(func() { UnregisterProvider(name) })
	}
	original := RegisteredProviders()
	scoped := ProvidersWithConfig(extension("inline"))
	if !slices.Equal(scoped, []Provider{extension("first"), extension("inline"), extension("last")}) {
		t.Fatal("extension order changed")
	}
	if !slices.Equal(ProvidersWithConfig(nil), []Provider{extension("first"), extension("last")}) {
		t.Fatal("reserved provider took over a service with no keys")
	}
	if !slices.Equal(original, RegisteredProviders()) {
		t.Fatal("creating a provider chain changed global extensions")
	}
}

func TestManagerProviderSnapshotsCannotReplaceAuthentication(t *testing.T) {
	var m Manager
	if v, err := m.Authenticate(t.Context(), nil); v != nil || err != nil {
		t.Fatal("empty manager contract changed")
	}
	chain := []Provider{extension("original")}
	m.SetProviders(chain)
	chain[0] = extension("aliased")
	returned := m.Providers()
	returned[0] = extension("changed")
	if v, err := m.Authenticate(t.Context(), nil); err != nil || v == nil || v.Provider != "original" {
		t.Fatal("active provider chain was mutable through a snapshot")
	}
	m.SetProviders(nil)
	if v, err := m.Authenticate(t.Context(), nil); v != nil || err != nil {
		t.Fatal("removed provider remained active")
	}
}
