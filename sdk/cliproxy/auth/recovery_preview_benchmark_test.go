package auth

import (
	"strconv"
	"testing"

	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func BenchmarkRecoveryReadOnly(b *testing.B) {
	for _, count := range []int{128, 4096} {
		b.Run(strconv.Itoa(count), func(b *testing.B) {
			m, providers, model := benchmarkManagerSetup(b, count, false, false)
			b.Cleanup(m.TrafficController().Close)
			ctx := m.WithRoutingPolicySnapshot(b.Context())
			opts := core.Options{}
			b.ReportAllocs()
			for b.Loop() {
				if ok, _ := m.websocketRecoveryPool(ctx, providers, model, opts, "failed"); !ok {
					b.Fatal("no candidate")
				}
			}
		})
	}
}
