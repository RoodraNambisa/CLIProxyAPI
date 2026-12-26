package auth

import (
	"context"
	"testing"
)

func BenchmarkMaintenanceReservation(b *testing.B) {
	m := NewManager(nil, nil, nil)
	ex := maintenanceTestExecutor{}
	m.RegisterExecutor(ex)
	a, err := m.Register(b.Context(), &Auth{
		ID: "maintenance", Provider: ex.Identifier(), Status: StatusActive,
		Metadata: map[string]any{"items": []string{"one", "two"}}, Attributes: map[string]string{"model": "fixture"},
	})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = m.CloseExecutors() }()
	work := func(context.Context, *Auth, ProviderExecutor) error { return nil }
	b.ReportAllocs()
	for b.Loop() {
		if err := m.RunAuthMaintenance(b.Context(), a.ID, work); err != nil {
			b.Fatal(err)
		}
	}
}
