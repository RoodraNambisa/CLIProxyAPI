package api

import (
	"encoding"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"gopkg.in/yaml.v3"
)

type wireSchema struct {
	Ref        string `yaml:"$ref"`
	Type       string
	Required   []string
	Properties map[string]wireSchema
	Items      *wireSchema
	Nullable   bool
}

type managementContract struct {
	Components struct{ Schemas map[string]wireSchema }
	Paths      map[string]map[string]struct {
		Responses map[string]struct {
			Content map[string]struct{ Schema wireSchema }
		}
	}
}

func readContract(t *testing.T, name string) managementContract {
	t.Helper()
	content, err := os.ReadFile(filepath.Join("..", "..", "docs", name+".openapi.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var spec managementContract
	if err = yaml.Unmarshal(content, &spec); err != nil {
		t.Fatal(err)
	}
	return spec
}

// Check both directions. Old clients depend on field types and presence, not
// just the spelling of paths. Embedded optional modality counters are promoted.
func TestUsageWireTypes(t *testing.T) {
	schemas := readContract(t, "usage").Components.Schemas
	for _, record := range []any{
		usage.MetaSnapshot{}, usage.SummarySnapshot{}, usage.StatisticsSnapshot{},
		usage.PerformanceSummary{}, usage.TokenStats{}, usage.SeriesResult{}, usage.SeriesEntry{},
		usage.HealthResult{}, usage.HealthEntry{}, usage.RatesResult{}, usage.RateEntry{},
		usage.TokenResult{}, usage.TokenEntry{}, usage.CostResult{}, usage.CostCoverage{}, usage.Money{},
		usage.ModelCostEntry{}, usage.APICostEntry{}, usage.CostSeriesEntry{}, usage.UnpricedModelEntry{},
		usage.UncalculatedModelEntry{}, usage.AuthModelUsageSnapshot{}, usage.FailureSummary{},
		usage.FailureDimensionCount{}, usage.FailureBoundarySummary{},
	} {
		typ := reflect.TypeOf(record)
		checkWireFields(t, typ, typ.Name(), schemas)
	}
	checkWireFields(t, reflect.TypeFor[config.UsageModelPrice](), "ModelPrice", schemas)
	checkWireFields(t, reflect.TypeFor[registry.CatalogStatus](), "CatalogStatus", readContract(t, "catalogs").Components.Schemas)
	logs := readContract(t, "log-management").Components.Schemas
	checkWireFields(t, reflect.TypeFor[usage.DetailPage](), "UsagePage", logs)
	checkWireFields(t, reflect.TypeFor[executor.AttemptDetail](), "AttemptDetail", logs)
}

func checkWireFields(t *testing.T, typ reflect.Type, name string, schemas map[string]wireSchema) {
	t.Helper()
	schema, ok := schemas[name]
	if !ok {
		t.Errorf("missing schema %s", name)
		return
	}
	seen := map[string]bool{}
	for _, field := range reflect.VisibleFields(typ) {
		key, opts, _ := strings.Cut(field.Tag.Get("json"), ",")
		if !field.IsExported() || key == "" || key == "-" {
			continue
		}
		seen[key] = true
		prop, exists := schema.Properties[key]
		if !exists {
			t.Errorf("missing %s.%s", name, key)
			continue
		}
		// ModelPrice also describes a partial patch. Fields missing from a
		// patch do not have the same semantics as explicit zero amounts.
		optional := strings.Contains(opts, "omitempty") || strings.Contains(opts, "omitzero") || name == "ModelPrice"
		if slices.Contains(schema.Required, key) == optional {
			t.Errorf("wrong required status for %s.%s", name, key)
		}
		checkWireFieldType(t, name+"."+key, field.Type, prop, schemas)
	}
	for field := range schema.Properties {
		if !seen[field] {
			t.Errorf("obsolete %s.%s", name, field)
		}
	}
}

func checkWireFieldType(t *testing.T, path string, typ reflect.Type, schema wireSchema, schemas map[string]wireSchema) {
	t.Helper()
	if typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	want := "object"
	switch typ.Kind() {
	case reflect.Slice:
		if schema.Type != "array" || schema.Items == nil {
			t.Errorf("%s must be an array", path)
			return
		}
		checkWireFieldType(t, path+"[]", typ.Elem(), *schema.Items, schemas)
		return
	case reflect.String:
		want = "string"
	case reflect.Bool:
		want = "boolean"
	case reflect.Float32, reflect.Float64:
		want = "number"
	case reflect.Uint8, reflect.Uint16:
		want = "integer"
		if typ.Implements(reflect.TypeFor[encoding.TextMarshaler]()) {
			want = "string"
		}
	case reflect.Int, reflect.Int32, reflect.Int64, reflect.Uint64:
		want = "integer"
	case reflect.Struct:
		if typ == reflect.TypeFor[time.Time]() {
			want = "string"
		} else if _, ok := schemas[typ.Name()]; ok {
			if schema.Ref != "#/components/schemas/"+typ.Name() {
				t.Errorf("%s must reference %s", path, typ.Name())
			}
			return
		}
	}
	if schema.Type != want {
		t.Errorf("%s type=%q, want %q", path, schema.Type, want)
	}
}

func TestUsageManagementReadContract(t *testing.T) {
	prev := usage.StatisticsEnabled()
	t.Cleanup(func() { usage.SetStatisticsEnabled(prev) })
	server := newTestServerWithConfig(t, func(c *config.Config) { c.RemoteManagement.SecretKey = "fixture" })
	server.mgmt.SetLocalPassword("local-contract-fixture")
	stats := usage.NewRequestStatistics()
	server.mgmt.SetUsageStatistics(stats)
	usage.SetStatisticsEnabled(true)
	spec := readContract(t, "usage")
	for _, state := range []string{"empty", "populated"} {
		if state == "populated" {
			stats.Record(t.Context(), coreusage.Record{APIKey: "fixture", Model: "local-model", AuthIndex: "local-index", RequestedAt: time.Now(), Detail: coreusage.Detail{InputTokens: 23, OutputTokens: 7, TotalTokens: 30}})
		}
		for path, methods := range spec.Paths {
			if _, ok := methods["get"]; !ok || state == "empty" && strings.Contains(path, "{") {
				continue
			}
			target := strings.ReplaceAll(path, "{auth_index}", "local-index")
			t.Run(state+path, func(t *testing.T) { checkDocumentedGet(t, server, spec, path, target) })
		}
	}
	for _, group := range []struct {
		name  string
		paths []string
	}{
		{"catalogs", []string{"/available-models", "/model-definitions/status", "/model-definitions/{channel}", "/routing/credential-options"}},
		{"credentials", []string{"/auth-files", "/auth-files/selection", "/auth-files/codex/plan-type-refresh"}},
		{"log-management", []string{"/usage/details"}},
	} {
		contract := readContract(t, group.name)
		for _, path := range group.paths {
			target := strings.ReplaceAll(path, "{channel}", "codex")
			t.Run(path, func(t *testing.T) { checkDocumentedGet(t, server, contract, path, target) })
		}
	}
}

func checkDocumentedGet(t *testing.T, server *Server, spec managementContract, path, target string) {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, contractBase+target, nil)
	req.RemoteAddr = "127.0.0.1:3030"
	req.Header.Set("Authorization", "Bearer local-contract-fixture")
	recorder := httptest.NewRecorder()
	server.engine.ServeHTTP(recorder, req)
	if recorder.Code != http.StatusOK {
		t.Fatalf("unexpected status %d", recorder.Code)
	}
	var payload any
	if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	schema := spec.Paths[path]["get"].Responses["200"].Content["application/json"].Schema
	checkResponseFields(t, path, payload, schema, spec.Components.Schemas)
}

// Exercise the actual encoding, including envelope maps assembled outside Go
// types. Undocumented additions are allowed for forward compatibility.
func checkResponseFields(t *testing.T, path string, payload any, schema wireSchema, schemas map[string]wireSchema) {
	t.Helper()
	if schema.Ref != "" {
		schema = schemas[strings.TrimPrefix(schema.Ref, "#/components/schemas/")]
	}
	if payload == nil && schema.Nullable {
		return
	}
	valid := false
	switch schema.Type {
	case "object":
		value, ok := payload.(map[string]any)
		if !ok {
			break
		}
		for _, key := range schema.Required {
			if _, found := value[key]; !found {
				t.Errorf("%s missing required field %s", path, key)
			}
		}
		for key, prop := range schema.Properties {
			if item, found := value[key]; found {
				checkResponseFields(t, path+"."+key, item, prop, schemas)
			}
		}
		return
	case "array":
		list, ok := payload.([]any)
		if !ok || schema.Items == nil {
			break
		}
		for _, item := range list {
			checkResponseFields(t, path+"[]", item, *schema.Items, schemas)
		}
		return
	case "string":
		_, valid = payload.(string)
	case "boolean":
		_, valid = payload.(bool)
	case "number":
		_, valid = payload.(float64)
	case "integer":
		value, ok := payload.(float64)
		valid = ok && value == math.Trunc(value)
	}
	if !valid {
		t.Errorf("%s returned %T, expected %q", path, payload, schema.Type)
	}
}
