package management

import (
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"testing"
)

func TestLimitedHandlerLifecycleNeverCreatesBusinessTasks(t *testing.T) {
	for _, mode := range []string{"solver", "login"} {
		t.Run(mode, func(t *testing.T) {
			cfg := &config.Config{}
			var h *Handler
			if mode == "solver" {
				var err error
				h, err = NewSentinelOnlyHandler(cfg, "")
				if err != nil {
					t.Fatal(err)
				}
			} else {
				h = NewLoginHandler(cfg, nil)
			}
			t.Cleanup(func() { _ = h.Shutdown(t.Context()) })
			assertNoBusinessTasks := func(phase string) {
				t.Helper()
				if h.tasks.mutations != nil || h.tasks.logins != nil || h.tasks.identities != nil || h.tasks.pruning != nil {
					t.Errorf("unexpected business task managers after %s", phase)
				}
			}
			assertNoBusinessTasks("construction")
			_ = h.configApplier()
			assertNoBusinessTasks("applier lookup")
			if err := h.SetConfig(cfg); err != nil {
				t.Fatal(err)
			}
			assertNoBusinessTasks("reload")
			h.tasks.prune()
			assertNoBusinessTasks("periodic cleanup")
			if err := h.Shutdown(t.Context()); err != nil {
				t.Fatal(err)
			}
			assertNoBusinessTasks("shutdown")
		})
	}
}
