package modelroute

import (
	"slices"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
)

func TestProviderAndTargetScopes(t *testing.T) {
	dir := registry.NewModelRegistry()
	dir.RegisterClient("first", "alpha", []*registry.ModelInfo{{ID: "one", Created: 10}, {ID: "a", Created: 10}, {ID: "literal(high)", Created: 8}})
	dir.RegisterClient("second", "beta", []*registry.ModelInfo{{ID: "two", Created: 20}})
	for _, tc := range []struct{ request, target, name, provider string }{
		{"auto(high)", "", "two(high)", "beta"},
		{"auto(high)", "first", "a(high)", "alpha"},
		{"literal(high)", "", "literal(high)", "alpha"},
		{"one(high)", "", "one(high)", "alpha"},
	} {
		route, err := Resolve(dir, tc.request, tc.target)
		if err != nil || route.Name != tc.name || !slices.Equal(route.Providers(), []string{tc.provider}) {
			t.Errorf("%+v got %q (%v)", tc, route.Name, err)
		}
	}
	if _, err := Resolve(dir, "auto", "missing"); err == nil {
		t.Error("auto escaped its target")
	}
}

func BenchmarkResolveModelProviders(b *testing.B) {
	dir := registry.NewModelRegistry()
	dir.RegisterClient("example", "codex", []*registry.ModelInfo{{ID: "example"}})
	b.ReportAllocs()
	for b.Loop() {
		route, _ := Resolve(dir, "example(high)", "")
		if got := route.Providers(); len(got) != 1 {
			b.Fatal(got)
		}
	}
}
