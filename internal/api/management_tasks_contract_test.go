package api

import (
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/admission"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"gopkg.in/yaml.v3"
)

// The published operations are consumed by clients independently of the UI.
func TestManagementTasksDocumentedRoutes(t *testing.T) {
	checkManagementRoutes(t, "management-tasks.openapi.yaml", http.StatusAccepted, []string{
		"startAccountInfoRefresh", "getAccountInfoRefresh", "cancelAccountInfoRefresh",
		"startProxyPoolCheck", "listProxyPoolChecks", "getProxyPoolCheck",
		"startUsagePrune", "getUsagePrune", "getUsagePruneHistory",
	})
}

func TestManagementInspectionDocumentedRoutes(t *testing.T) {
	schemas := checkManagementRoutes(t, "management-inspection.openapi.yaml", http.StatusOK, []string{
		"previewServiceTier", "getAdmissionFeatures", "getInstanceTraffic",
		"getClientKeyTraffic", "getCredentialTraffic",
	})
	for name, example := range map[string]any{
		"Snapshot":           admission.Snapshot{},
		"CredentialSnapshot": coreauth.CredentialTrafficSnapshot{},
		"QuotaObservation":   coreauth.CodexQuotaObservation{},
		"QuotaPool":          coreauth.CodexQuotaPool{},
		"Overview":           admission.Overview{},
		"TierLayer":          coreauth.ServiceTierLayer{},
		"TierPreview":        coreauth.ServiceTierDecision{},
	} {
		schema, ok := schemas[name]
		if !ok {
			t.Fatalf("missing schema %s", name)
		}
		typ := reflect.TypeOf(example)
		for i := 0; i < typ.NumField(); i++ {
			field := typ.Field(i)
			key, opts, _ := strings.Cut(field.Tag.Get("json"), ",")
			if key == "" || key == "-" {
				continue
			}
			if _, ok := schema.Properties[key]; !ok {
				t.Errorf("missing %s.%s", name, key)
			}
			if slices.Contains(schema.Required, key) == strings.Contains(opts, "omitempty") {
				t.Errorf("incorrect required status for %s.%s", name, key)
			}
		}
	}
}

type documentedSchema struct {
	Properties map[string]yaml.Node
	Required   []string
}

func checkManagementRoutes(t *testing.T, file string, postStatus int, expected []string) map[string]documentedSchema {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "docs", file))
	if err != nil {
		t.Fatal(err)
	}
	var spec struct {
		Servers []struct {
			URL string `yaml:"url"`
		}
		Paths      map[string]map[string]yaml.Node
		Components struct{ Schemas map[string]documentedSchema }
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
				status = strconv.Itoa(postStatus)
			}
			if _, ok := op.Responses[status]; !ok {
				t.Errorf("%s is missing response %s", key, status)
			}
		}
	}
	if len(operations) != len(expected) {
		t.Errorf("%s declares %d operations, expected %d", file, len(operations), len(expected))
	}
	for _, op := range expected {
		if !operations[op] {
			t.Errorf("missing operation %s", op)
		}
	}
	return spec.Components.Schemas
}
