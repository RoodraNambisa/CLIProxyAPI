package auth

import (
	"context"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"testing"
)

func BenchmarkLegacySelection(b *testing.B) {
	b.Run("single", func(b *testing.B) {
		m, providers, model := benchmarkManagerSetup(b, 128, false, false)
		b.Cleanup(m.TrafficController().Close)
		ctx := m.WithRoutingPolicySnapshot(context.Background())
		b.ReportAllocs()
		for b.Loop() {
			if _, _, err := m.pickNextLegacy(ctx, providers[0], model, core.Options{}, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("mixed", func(b *testing.B) {
		m, providers, model := benchmarkManagerSetup(b, 128, true, false)
		b.Cleanup(m.TrafficController().Close)
		ctx := m.WithRoutingPolicySnapshot(context.Background())
		b.ReportAllocs()
		for b.Loop() {
			if _, _, _, err := m.pickNextMixedLegacy(ctx, providers, model, core.Options{}, nil, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
}
