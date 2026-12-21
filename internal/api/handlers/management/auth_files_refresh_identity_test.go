package management

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

type refreshIdentityExecutor struct{ coreauth.ProviderExecutor }

func (refreshIdentityExecutor) Identifier() string { return "fixture" }

func (refreshIdentityExecutor) Refresh(_ context.Context, a *coreauth.Auth) (*coreauth.Auth, error) {
	a.Metadata["access_token"] = "rotated-fixture"
	return a, nil
}

func TestRefreshAuthFilesRedactedIdentity(t *testing.T) {
	const (
		index    = "aabbccddeeff1122"
		material = "private-orchid-fixture"
		first    = "a-" + material + ".json"
		second   = "b-shared.json"
		third    = "c-" + material + ".json"
	)
	refreshed := func(name string) refreshOutcome {
		return refreshOutcome{Name: name, OK: true, Code: "refreshed"}
	}
	for _, tc := range []struct {
		name, body string
		status     int
		want       []refreshOutcome
		rotated    []string
	}{
		{"index", `{"auth_index":"` + index + `"}`, 200, []refreshOutcome{refreshed(second)}, []string{first}},
		{"index and real ID", `{"auth_index":"` + index + `","name":"` + first + `"}`, 200, []refreshOutcome{refreshed(second)}, []string{first}},
		{"index and file name", `{"auth_index":"` + index + `","name":"` + second + `"}`, 200, []refreshOutcome{refreshed(second)}, []string{first}},
		{"index and mismatched name", `{"auth_index":"` + index + `","name":"` + third + `"}`, 404, nil, nil},
		{"names", `{"names":["` + third + `","` + first + `","` + third + `"]}`, 200, []refreshOutcome{refreshed(""), refreshed(second)}, []string{third, first}},
		{"all", `{"all":true}`, 200, []refreshOutcome{refreshed(second), refreshed("visible.json"), refreshed("")}, []string{first, second, third}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := coreauth.NewManager(nil, nil, nil)
			t.Cleanup(m.TrafficController().Close)
			m.RegisterExecutor(refreshIdentityExecutor{})
			ctx := coreauth.WithSkipPersist(t.Context())
			// All three share an index. The first file name is also the second ID.
			for _, pair := range [][2]string{{third, third}, {second, "visible.json"}, {first, second}} {
				if _, err := m.Register(ctx, &coreauth.Auth{
					ID: pair[0], FileName: pair[1], Provider: "fixture", Status: coreauth.StatusActive,
					Attributes: map[string]string{"config_usage_index": index},
					Metadata:   map[string]any{"access_token": "initial-fixture", "refresh_token": material},
				}); err != nil {
					t.Fatal(err)
				}
			}
			h := &Handler{authManager: m, settings: configurationStore{draft: &config.Config{AuthDir: t.TempDir()}}}
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequestWithContext(ctx, http.MethodPost, "/auth-files/refresh", strings.NewReader(tc.body))
			h.RefreshAuthFiles(c)
			if w.Code != tc.status || strings.Contains(w.Body.String(), material) {
				t.Fatalf("unexpected status %d or unredacted refresh response", w.Code)
			}
			var body struct{ Results []refreshOutcome }
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(body.Results, tc.want) {
				t.Fatalf("results = %+v, want %+v", body.Results, tc.want)
			}
			for i, id := range []string{first, second, third} {
				a, ok := m.GetByID(id)
				if !ok || (a.Metadata["access_token"] == "rotated-fixture") != slices.Contains(tc.rotated, id) {
					t.Fatalf("unexpected refresh state for record %d", i)
				}
			}
		})
	}
}

func TestRefreshAuthFilesReplacedTarget(t *testing.T) {
	m := coreauth.NewManager(nil, nil, nil)
	t.Cleanup(m.TrafficController().Close)
	m.RegisterExecutor(refreshIdentityExecutor{})
	ctx := coreauth.WithSkipPersist(t.Context())
	a, err := m.Register(ctx, &coreauth.Auth{
		ID: "queued-fixture", FileName: "visible.json", Provider: "fixture", Status: coreauth.StatusActive,
		Metadata: map[string]any{"access_token": "initial-fixture", "refresh_token": "queued-fixture"},
	})
	if err != nil {
		t.Fatal(err)
	}
	targets := m.SnapshotOAuthRefreshTargets()
	if len(targets) != 1 {
		t.Fatal("missing queued target")
	}
	if _, errReplace := m.Register(coreauth.WithForceRuntimeReplacement(ctx), a); errReplace != nil {
		t.Fatal(errReplace)
	}
	if got := refreshAuthTarget(ctx, m, targets[0]); got != (refreshOutcome{Name: "visible.json", Code: "changed"}) {
		t.Fatalf("unexpected replacement outcome: %+v", got)
	}
	if current, ok := m.GetByID(a.ID); !ok || current.Metadata["access_token"] != "initial-fixture" {
		t.Fatal("queued refresh changed the replacement")
	}
}
