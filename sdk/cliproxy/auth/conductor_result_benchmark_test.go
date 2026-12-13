package auth

import (
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
)

// Measure result application, persistence snapshotting, scheduler and registry
// updates together. The request path and external stores are deliberately idle.
func BenchmarkExecutionResultWriteback(b *testing.B) {
	for _, tc := range []struct {
		name                string
		provider            string
		credentials, models int
		failure             bool
	}{
		{"single", "codex", 1, 1, false},
		{"spread", "codex", 16, 1, false},
		{"catalog", "openai-compatibility", 16, 48, false},
		{"web", "chatgpt-web", 4, 8, false},
		{"failure", "codex", 16, 8, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			m := NewManager(nil, nil, nil)
			b.Cleanup(m.TrafficController().Close)
			ctx := b.Context()
			reg := registry.GetGlobalRegistry()
			models := make([]*registry.ModelInfo, tc.models)
			for i := range models {
				models[i] = &registry.ModelInfo{ID: fmt.Sprintf("result-bench-%d", i), UpstreamID: fmt.Sprintf("upstream-%d", i), Type: tc.provider}
			}
			results := make([]executionResult, tc.credentials)
			for i := range results {
				id := fmt.Sprintf("result-writeback-%d", i)
				a := &Auth{
					ID: id, Provider: tc.provider, FileName: id + ".json", Label: "fixture", Status: StatusActive,
					Attributes: map[string]string{"priority": "5", "plan_type": "example", "credential_uid": id},
					Metadata:   map[string]any{"type": tc.provider, "email": id + "@example.invalid", "note": "example", "access_token": "fixture-access"},
				}
				installed, err := m.Register(WithSkipPersist(ctx), a)
				if err != nil {
					b.Fatal(err)
				}
				reg.RegisterClient(id, tc.provider, models)
				b.Cleanup(func() { reg.UnregisterClient(id) })
				results[i] = resultForAuth(installed, tc.provider, models[0].ID, !tc.failure)
				if tc.failure {
					results[i].Error = &Error{HTTPStatus: 503, Message: "fixture busy"}
				}
			}
			m.syncScheduler()
			for _, result := range results {
				m.markExecutionResult(ctx, result)
			}
			var next atomic.Uint32
			b.SetParallelism(2)
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				index := int(next.Add(1) - 1)
				for pb.Next() {
					m.markExecutionResult(ctx, results[index%len(results)])
					index++
				}
			})
		})
	}
}
