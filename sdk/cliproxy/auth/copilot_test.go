package auth

import (
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/copilot"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

func TestCopilotSameModelsRenewSchedulerSnapshot(t *testing.T) {
	const id = "copilot-scheduler-renewal"
	const native = "gpt-6-luna-decisions"
	const model = "copilot/" + native
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(id, copilot.Provider, []*registry.ModelInfo{{ID: model, UpstreamID: model, SupportsDecisions: true}})
	defer reg.UnregisterClient(id)
	m := NewManager(nil, &RoundRobinSelector{}, nil)
	catalog := func(at time.Time) *copilot.Catalog {
		return copilot.NewCatalog([]copilot.Model{{ID: native, Endpoints: []string{copilot.Decisions}}}, at)
	}
	now := time.Now()
	a, err := m.Register(t.Context(), &Auth{ID: id, Provider: copilot.Provider, Status: StatusActive,
		Metadata:       map[string]any{"base_url": "https://api.business.githubcopilot.com", "access_token": "fixture"},
		CopilotCatalog: catalog(now.Add(-copilot.CatalogMaxAge))})
	if err != nil {
		t.Fatal(err)
	}
	pick := func() (*Auth, error) {
		return m.scheduler.pickSingle(t.Context(), copilot.Provider, model, core.Options{SourceFormat: translator.FormatOpenAIDecisions}, nil)
	}
	if _, errPick := pick(); errPick == nil {
		t.Fatal("expired catalog was eligible")
	}
	fresh := catalog(now)
	if !a.CopilotCatalog.SameModels(fresh) || !m.PublishCopilotCatalog(a, fresh) {
		t.Fatal("catalog renewal failed")
	}
	selected, errPick := pick()
	if errPick != nil || selected.CopilotCatalog != fresh {
		t.Fatalf("scheduler retained the expired directory after renewal: %v", errPick)
	}
	if m.PublishCopilotCatalog(a, copilot.UnavailableCatalog) {
		t.Fatal("replaced current directory with stale response")
	}
}
