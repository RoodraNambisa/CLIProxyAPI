package api

import (
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"gopkg.in/yaml.v3"
)

// The published operations are consumed by clients independently of the UI.
func TestManagementTasksDocumentedRoutes(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "docs", "management-tasks.openapi.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var spec struct {
		Servers []struct {
			URL string `yaml:"url"`
		}
		Paths map[string]map[string]yaml.Node
	}
	if err = yaml.Unmarshal(raw, &spec); err != nil {
		t.Fatal(err)
	}
	if len(spec.Servers) != 1 || spec.Servers[0].URL != "/v0/management" {
		t.Fatalf("unexpected management prefix: %v", spec.Servers)
	}
	server := newTestServerWithConfig(t, func(c *config.Config) { c.RemoteManagement.SecretKey = "fixture" })
	registered := map[string]bool{}
	for _, r := range server.engine.Routes() {
		registered[r.Method+" "+r.Path] = true
	}
	operations := map[string]bool{}
	segment := regexp.MustCompile(`\{([^{}]+)\}`)
	for path, methods := range spec.Paths {
		pattern := spec.Servers[0].URL + segment.ReplaceAllString(path, ":$1")
		for method, node := range methods {
			if method == "parameters" {
				continue
			}
			key := strings.ToUpper(method) + " " + pattern
			var op struct {
				ID        string `yaml:"operationId"`
				Responses map[string]yaml.Node
			}
			if err := node.Decode(&op); err != nil {
				t.Fatal(err)
			}
			if op.ID == "" || operations[op.ID] {
				t.Errorf("missing or repeated operation id %q for %s", op.ID, key)
			}
			operations[op.ID] = true
			if !registered[key] {
				t.Errorf("documented operation %s is not registered", key)
			}
			status := "200"
			if strings.ToUpper(method) == http.MethodPost {
				status = "202"
			}
			if _, ok := op.Responses[status]; !ok {
				t.Errorf("%s is missing response %s", key, status)
			}
		}
	}
	for _, op := range []string{"startAccountInfoRefresh", "getAccountInfoRefresh", "cancelAccountInfoRefresh", "startProxyPoolCheck", "listProxyPoolChecks", "getProxyPoolCheck", "startUsagePrune", "getUsagePrune", "getUsagePruneHistory"} {
		if !operations[op] {
			t.Errorf("missing operation %s", op)
		}
	}
	if !registered["POST /v0/management/routing/service-tier-preview"] {
		t.Error("missing service tier preview route")
	}
}
