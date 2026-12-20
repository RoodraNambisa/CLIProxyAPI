package api

import (
	"flag"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"gopkg.in/yaml.v3"
)

var updateManagementContract = flag.Bool("update-management-contract", false, "write the reviewed management route inventory")

const contractBase = "/v0/management"

// Use Gin syntax in the inventory to distinguish single-segment and catch-all
// parameters. Match OpenAPI by the exact names of the path parameters.
func registeredManagementRoutes(t *testing.T, accessPath string) map[string]string {
	t.Helper()
	s := newTestServerWithConfig(t, func(c *config.Config) {
		c.RemoteManagement.SecretKey = "fixture"
		c.RemoteManagement.AccessPath = accessPath
	})
	prefix := config.ManagementAccessPathPrefix(accessPath) + contractBase
	routes := make(map[string]string)
	for _, route := range s.engine.Routes() {
		path, ok := strings.CutPrefix(route.Path, prefix+"/")
		if !ok {
			continue
		}
		parts := strings.Split(path, "/")
		for i, part := range parts {
			if strings.HasPrefix(part, ":") || strings.HasPrefix(part, "*") {
				parts[i] = "{" + part[1:] + "}"
			}
		}
		operation := route.Method + " /" + strings.Join(parts, "/")
		if _, found := routes[operation]; found {
			t.Fatalf("ambiguous operation %s", operation)
		}
		routes[operation] = route.Method + " /" + path
	}
	if len(routes) == 0 {
		t.Fatalf("no routes found for %q", accessPath)
	}
	return routes
}

func publishedManagementOperations(t *testing.T) map[string]string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join("..", "..", "docs", "*.openapi.yaml"))
	if err != nil || len(files) == 0 {
		t.Fatalf("read API descriptions: %v", err)
	}
	ops := map[string]string{}
	ids := map[string]string{}
	for _, file := range files {
		raw, errRead := os.ReadFile(file)
		if errRead != nil {
			t.Fatal(errRead)
		}
		var spec struct {
			Servers []struct {
				URL string `yaml:"url"`
			}
			Paths map[string]map[string]yaml.Node
		}
		if errParse := yaml.Unmarshal(raw, &spec); errParse != nil {
			t.Fatalf("%s: %v", file, errParse)
		}
		if len(spec.Servers) != 1 || spec.Servers[0].URL != contractBase {
			t.Fatalf("unexpected server prefix in %s", file)
		}
		for path, methods := range spec.Paths {
			for method, node := range methods {
				if !slices.Contains([]string{"get", "post", "patch", "put", "delete", "head", "options", "trace"}, method) {
					continue
				}
				var op struct {
					ID        string `yaml:"operationId"`
					Responses map[string]yaml.Node
				}
				if errOp := node.Decode(&op); errOp != nil {
					t.Fatal(errOp)
				}
				key := strings.ToUpper(method) + " " + path
				if op.ID == "" || len(op.Responses) == 0 {
					t.Errorf("missing operationId or responses on %s", key)
				}
				if previous, ok := ids[op.ID]; ok {
					t.Errorf("duplicate operationId for %s and %s", previous, key)
				}
				if previous, ok := ops[key]; ok {
					t.Errorf("duplicate %s in %s and %s", key, previous, file)
				}
				ids[op.ID] = key
				ops[key] = op.ID
			}
		}
	}
	return ops
}

func TestManagementRouteInventory(t *testing.T) {
	routes := registeredManagementRoutes(t, "")
	custom := registeredManagementRoutes(t, "panel-test")
	if !maps.Equal(routes, custom) {
		t.Error("different route inventory under custom management prefix")
	}
	ops := publishedManagementOperations(t)
	for key := range ops {
		if _, ok := routes[key]; !ok {
			t.Errorf("documented but not registered: %s", key)
		}
	}
	rows := make([]string, 0, len(routes))
	for key, route := range routes {
		id := ops[key]
		if id == "" {
			id = "-"
		}
		rows = append(rows, route+" "+id)
	}
	slices.Sort(rows)
	content := "# Method path operationId (- if not covered by OpenAPI)\n" + strings.Join(rows, "\n") + "\n"
	t.Logf("%d operations, %d described by OpenAPI", len(routes), len(ops))
	path := filepath.Join("testdata", "management-routes.txt")
	if *updateManagementContract && !t.Failed() {
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0644); err != nil {
			t.Fatal(err)
		}
	}
	expected, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(expected) != content {
		before := strings.Split(string(expected), "\n")
		after := strings.Split(content, "\n")
		for _, row := range before {
			if !slices.Contains(after, row) {
				t.Errorf("removed: %s", row)
			}
		}
		for _, row := range after {
			if !slices.Contains(before, row) {
				t.Errorf("added: %s", row)
			}
		}
		t.Fatalf("review the contract before regenerating %s with -update-management-contract", path)
	}
}
