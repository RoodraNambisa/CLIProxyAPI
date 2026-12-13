package cliproxy

import (
	"strconv"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

func TestRoutingPreviewParityRegistration(t *testing.T) {
	const model = "gpt-image-2"
	for _, tc := range []struct {
		name       string
		start, end int
		rule       config.AuthModelExclusionRule
	}{
		{"move-out", 3, 4, config.AuthModelExclusionRule{Models: []string{model}, Priorities: []int{3}}},
		{"move-in", 4, 3, config.AuthModelExclusionRule{Models: []string{model}, Priorities: []int{3}}},
		{"allow-out", 3, 4, config.AuthModelExclusionRule{Models: []string{"-all", "+other"}, Priorities: []int{3}}},
		{"image-in", 4, 3, config.AuthModelExclusionRule{DisableImageGeneration: true, Priorities: []int{3}}},
		{"keyword-out", 12345, 4, config.AuthModelExclusionRule{Models: []string{model}, KeywordContains: []string{"12345"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.Config{SDKConfig: config.SDKConfig{Images: config.ImagesConfig{ImageModel: model}}, AuthModelExclusions: []config.AuthModelExclusionRule{tc.rule}}
			s := &Service{cfg: cfg}
			a := &coreauth.Auth{ID: "review-" + tc.name + ".json", FileName: "review-" + tc.name + ".json", Provider: "codex", Status: coreauth.StatusActive, Attributes: map[string]string{"plan_type": "plus", "priority": strconv.Itoa(tc.start)}, Metadata: map[string]any{"access_token": "fixture", "priority": tc.start}}
			reg := registry.GetGlobalRegistry()
			defer reg.UnregisterClient(a.ID)
			s.registerModelsForAuth(a)
			m := coreauth.NewManager(nil, &coreauth.RoundRobinSelector{}, nil)
			m.SetConfig(cfg)
			a, err := m.Register(coreauth.WithSkipPersist(t.Context()), a)
			if err != nil {
				t.Fatal(err)
			}
			preview := func(q coreauth.RoutingPreviewQuery) *coreauth.RoutingRow {
				v, e := m.PreviewRouting(t.Context(), q, time.Now())
				if e != nil {
					t.Fatal(e)
				}
				return v.Priorities[0].Rows[0]
			}
			q := coreauth.RoutingPreviewQuery{Provider: "codex", Model: model}
			original := preview(q)
			q.Draft = []coreauth.RoutingChange{{Index: a.Index, Revision: original.Revision, Priority: &tc.end}}
			draft := preview(q)
			a.Attributes["priority"] = strconv.Itoa(tc.end)
			a.Metadata["priority"] = tc.end
			s.registerModelsForAuth(a)
			actual := reg.ClientSupportsModel(a.ID, model)
			t.Logf("original=%s draft=%s candidate=%t after real registration=%t", original.Reason, draft.Reason, draft.Candidate, actual)
			if draft.Candidate != actual {
				t.Error("draft differs from registration")
			}
		})
	}
}
