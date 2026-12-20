package registry

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"testing"
)

func TestAliasTextReplacementResetsProviderSpecificFlags(t *testing.T) {
	r := newTestModelRegistry()
	audio := &ModelInfo{ID: "shared", UpstreamID: "gpt-realtime", Type: "openai-compatibility"}
	text := &ModelInfo{ID: "shared", UpstreamID: "chat", Type: "openai-compatibility", SupportConfigurationUpdate: true, codexUltraExcluded: 1}
	r.RegisterClient("c", "openai", []*ModelInfo{audio, text})
	got := r.clientModelInfos["c"]["shared"]
	if got == nil || got.UpstreamID != "chat" || got.SupportConfigurationUpdate || got.codexUltraExcluded != 0 {
		t.Fatalf("non-Codex replacement inherited capabilities: %+v", got)
	}
	if !text.SupportConfigurationUpdate || text.codexUltraExcluded != 1 {
		t.Fatal("registration mutated caller model")
	}
}

func TestRegistrationCountsMatchCredentialDeclarations(t *testing.T) {
	r := newTestModelRegistry()
	rng := rand.New(rand.NewPCG(12, 7))
	for step := range 250 {
		id := fmt.Sprint(rng.IntN(20))
		provider := []string{"codex", "openai", "gemini", ""}[rng.IntN(4)]
		var models []*ModelInfo
		for range rng.IntN(12) {
			models = append(models, &ModelInfo{ID: fmt.Sprint(rng.IntN(6)), DisplayName: id})
		}
		if step%5 == 0 {
			r.UnregisterClient(id)
		} else if step%2 == 0 {
			r.RegisterClientPreservingState(id, provider, models)
		} else {
			r.RegisterClient(id, provider, models)
		}
		for n := range 6 {
			name := fmt.Sprint(n)
			counts := map[string]int{}
			total := 0
			for client, infos := range r.clientModelInfos {
				if infos[name] == nil {
					continue
				}
				total++
				if key := r.clientProviders[client]; key != "" {
					counts[key]++
				}
			}
			reg := r.models[name]
			if total == 0 {
				if reg != nil {
					t.Fatalf("step %d: stale model %s", step, name)
				}
				continue
			}
			if reg == nil || reg.Count != total || !maps.Equal(reg.Providers, counts) {
				t.Fatalf("step %d: wrong counts for %s", step, name)
			}
			if reg.Info == nil || r.clientModelInfos[reg.infoClientID][name] == nil || reg.Info.DisplayName != reg.infoClientID {
				t.Fatalf("step %d: stale owner", step)
			}
			if len(reg.InfoByProvider) != len(counts) {
				t.Fatalf("step %d: stale provider", step)
			}
			for key := range counts {
				owner := reg.infoClientByProvider[key]
				if r.clientProviders[owner] != key || r.clientModelInfos[owner][name] == nil || reg.InfoByProvider[key].DisplayName != owner {
					t.Fatalf("step %d: stale provider owner", step)
				}
			}
		}
	}
}

func BenchmarkClientCatalogReconciliation(b *testing.B) {
	for _, size := range []int{10, 1000} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			r := newTestModelRegistry()
			var models []*ModelInfo
			for n := range 16 {
				models = append(models, &ModelInfo{ID: fmt.Sprintf("model-%d", n), SupportedInputModalities: []string{"text", "image"}})
			}
			for n := range size {
				r.RegisterClient(fmt.Sprint(n), "codex", models)
			}
			b.ReportAllocs()
			for b.Loop() {
				r.RegisterClientPreservingState("0", "codex", models)
			}
		})
	}
}
