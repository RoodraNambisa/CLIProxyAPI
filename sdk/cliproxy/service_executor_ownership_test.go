package cliproxy

import (
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestServicePreservesRegisteredProviderDuringReload(t *testing.T) {
	for _, compat := range []bool{false, true} {
		m := coreauth.NewManagerWithIsolatedModels(nil, nil, nil)
		s := &Service{coreManager: m, cfg: &config.Config{}}
		t.Cleanup(func() {
			if err := m.CloseExecutors(); err != nil {
				t.Error(err)
			}
		})
		a := &coreauth.Auth{ID: "example", Provider: "weighted-test"}
		if compat {
			a.Attributes = map[string]string{"compat_name": "weighted-test"}
		}
		s.ensureExecutorsForAuth(a)
		first, ok := m.Executor(a.Provider)
		if !ok {
			t.Fatal("missing fallback")
		}
		s.cfg = &config.Config{RequestRetry: 3}
		s.rebindExecutorsForAuths([]*coreauth.Auth{a, a})
		next, _ := m.Executor(a.Provider)
		if _, ok := next.(*executor.OpenAICompatExecutor); !ok || next == first {
			t.Fatal("service-owned fallback did not follow new configuration")
		}
		custom := &weightedRoutingEntryExecutor{}
		m.RegisterExecutor(custom)
		s.ensureExecutorsForAuth(a)
		s.rebindExecutorsForAuths([]*coreauth.Auth{a})
		if got, _ := m.Executor(a.Provider); got != custom {
			t.Fatal("fallback replaced an SDK executor")
		}
		m.UnregisterExecutor(a.Provider)
		s.ensureExecutorsForAuth(a)
		if got, ok := m.Executor(a.Provider); !ok || got == custom {
			t.Fatal("unregistration prevented fallback")
		}
	}
}

func BenchmarkChannelExecutorRebind(b *testing.B) {
	m := coreauth.NewManagerWithIsolatedModels(nil, nil, nil)
	defer m.CloseExecutors()
	s := &Service{coreManager: m, cfg: &config.Config{}}
	auths := make([]*coreauth.Auth, 128)
	for i := range auths {
		auths[i] = &coreauth.Auth{Provider: "openai-compatibility", Attributes: map[string]string{"compat_name": "example"}}
	}
	s.rebindExecutorsForAuths(auths)
	b.ReportAllocs()
	for b.Loop() {
		s.rebindExecutorsForAuths(auths)
	}
}
