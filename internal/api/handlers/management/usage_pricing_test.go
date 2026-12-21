package management

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestPutAndPatchUsagePrices(t *testing.T) {
	handler := &Handler{settings: configurationStore{draft: &config.Config{}, path: writeTestConfigFile(t)}}

	ctx, recorder := newUsagePricingRequest(http.MethodPut, `{"models":{" GPT-5.4 ":{"input-per-million":1.25,"output-per-million":10,"cached-input-per-million":0.125}}}`)
	handler.Settings().PutUsagePrices(ctx)
	if recorder.Code != http.StatusOK {
		t.Fatalf("PUT status = %d, want 200: %s", recorder.Code, recorder.Body.String())
	}
	if _, ok := handler.settings.draft.UsagePricing.Models["gpt-5.4"]; !ok {
		t.Fatalf("PUT models = %#v, want normalized gpt-5.4", handler.settings.draft.UsagePricing.Models)
	}

	ctx, recorder = newUsagePricingRequest(http.MethodPatch, `{"models":{"gpt-5.5":{"input-per-million":2}}}`)
	handler.Settings().PatchUsagePrices(ctx)
	if recorder.Code != http.StatusOK {
		t.Fatalf("PATCH status = %d, want 200: %s", recorder.Code, recorder.Body.String())
	}
	if len(handler.settings.draft.UsagePricing.Models) != 2 {
		t.Fatalf("PATCH models = %#v, want merged table", handler.settings.draft.UsagePricing.Models)
	}

	loaded, err := config.LoadConfig(handler.settings.path)
	if err != nil {
		t.Fatalf("LoadConfig() error = %v", err)
	}
	if len(loaded.UsagePricing.Models) != 2 || loaded.UsagePricing.Models["gpt-5.4"].OutputPerMillion != 10 {
		t.Fatalf("persisted models = %#v", loaded.UsagePricing.Models)
	}
}

func TestPutUsagePricesRejectsInvalidPriceWithoutMutation(t *testing.T) {
	handler := &Handler{
		settings: configurationStore{draft: &config.Config{UsagePricing: config.UsagePricingConfig{Models: map[string]config.UsageModelPrice{
			"model-a": {InputPerMillion: 1},
		}}}, path: writeTestConfigFile(t)},
	}
	ctx, recorder := newUsagePricingRequest(http.MethodPut, `{"models":{"model-b":{"output-per-million":-1}}}`)
	handler.Settings().PutUsagePrices(ctx)
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400: %s", recorder.Code, recorder.Body.String())
	}
	if len(handler.settings.draft.UsagePricing.Models) != 1 || handler.settings.draft.UsagePricing.Models["model-a"].InputPerMillion != 1 {
		t.Fatalf("models mutated after invalid PUT: %#v", handler.settings.draft.UsagePricing.Models)
	}
}

func TestPutUsagePricesRequiresExplicitModelsObject(t *testing.T) {
	tests := []string{
		`null`,
		`{}`,
		`{"model":{}}`,
		`{"models":null}`,
		`{"models":{"model-a":null}}`,
		`{"models":{"model-a":{"input-per-million":null}}}`,
		`{"models":{"model-a":{"unknown-price":1}}}`,
		`{"models":{},"unexpected":true}`,
		`{"models":{}} {}`,
	}
	for _, body := range tests {
		t.Run(body, func(t *testing.T) {
			handler := &Handler{
				settings: configurationStore{draft: &config.Config{UsagePricing: config.UsagePricingConfig{Models: map[string]config.UsageModelPrice{
					"model-a": {InputPerMillion: 1},
				}}}, path: writeTestConfigFile(t)},
			}
			ctx, recorder := newUsagePricingRequest(http.MethodPut, body)
			handler.Settings().PutUsagePrices(ctx)
			if recorder.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400: %s", recorder.Code, recorder.Body.String())
			}
			if len(handler.settings.draft.UsagePricing.Models) != 1 {
				t.Fatalf("models mutated after invalid body: %#v", handler.settings.draft.UsagePricing.Models)
			}
		})
	}
}

func TestPatchUsagePricesUpdatesOnlyProvidedFields(t *testing.T) {
	handler := &Handler{
		settings: configurationStore{draft: &config.Config{UsagePricing: config.UsagePricingConfig{Models: map[string]config.UsageModelPrice{
			"model-a": {
				InputPerMillion:       1,
				OutputPerMillion:      10,
				CachedInputPerMillion: 0.5,
			},
		}}}, path: writeTestConfigFile(t)},
	}
	ctx, recorder := newUsagePricingRequest(http.MethodPatch, `{"models":{"model-a":{"input-per-million":2}}}`)
	handler.Settings().PatchUsagePrices(ctx)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", recorder.Code, recorder.Body.String())
	}
	price := handler.settings.draft.UsagePricing.Models["model-a"]
	if price.InputPerMillion != 2 || price.OutputPerMillion != 10 || price.CachedInputPerMillion != 0.5 {
		t.Fatalf("patched price = %#v, want untouched output/cache rates", price)
	}
}

func TestPutUsagePricesAllowsExplicitEmptyModels(t *testing.T) {
	handler := &Handler{
		settings: configurationStore{draft: &config.Config{UsagePricing: config.UsagePricingConfig{Models: map[string]config.UsageModelPrice{
			"model-a": {InputPerMillion: 1},
		}}}, path: writeTestConfigFile(t)},
	}
	ctx, recorder := newUsagePricingRequest(http.MethodPut, `{"models":{}}`)
	handler.Settings().PutUsagePrices(ctx)
	if recorder.Code != http.StatusOK || len(handler.settings.draft.UsagePricing.Models) != 0 {
		t.Fatalf("status=%d models=%#v body=%s", recorder.Code, handler.settings.draft.UsagePricing.Models, recorder.Body.String())
	}
}

func TestPutUsagePricesReplacesPersistedModels(t *testing.T) {
	handler := &Handler{settings: configurationStore{draft: &config.Config{}, path: writeTestConfigFile(t)}}
	ctx, recorder := newUsagePricingRequest(http.MethodPut, `{"models":{"model-a":{"input-per-million":1},"model-b":{"output-per-million":2}}}`)
	handler.Settings().PutUsagePrices(ctx)
	if recorder.Code != http.StatusOK {
		t.Fatalf("first PUT status = %d, want 200: %s", recorder.Code, recorder.Body.String())
	}

	ctx, recorder = newUsagePricingRequest(http.MethodPut, `{"models":{"model-c":{"cached-input-per-million":3}}}`)
	handler.Settings().PutUsagePrices(ctx)
	if recorder.Code != http.StatusOK {
		t.Fatalf("replacement PUT status = %d, want 200: %s", recorder.Code, recorder.Body.String())
	}
	loaded, err := config.LoadConfig(handler.settings.path)
	if err != nil {
		t.Fatalf("LoadConfig() error = %v", err)
	}
	if len(loaded.UsagePricing.Models) != 1 || loaded.UsagePricing.Models["model-c"].CachedInputPerMillion != 3 {
		t.Fatalf("persisted replacement models = %#v", loaded.UsagePricing.Models)
	}
}

func TestPutUsagePricesRollsBackOnPersistenceFailure(t *testing.T) {
	previous := config.UsagePricingConfig{Models: map[string]config.UsageModelPrice{
		"model-a": {InputPerMillion: 1},
	}}
	handler := &Handler{
		settings: configurationStore{draft: &config.Config{UsagePricing: previous}, path: filepath.Join(t.TempDir(), "missing", "config.yaml")},
	}
	ctx, recorder := newUsagePricingRequest(http.MethodPut, `{"models":{"model-b":{"input-per-million":2}}}`)
	handler.Settings().PutUsagePrices(ctx)
	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500: %s", recorder.Code, recorder.Body.String())
	}
	if len(handler.settings.draft.UsagePricing.Models) != 1 || handler.settings.draft.UsagePricing.Models["model-a"].InputPerMillion != 1 {
		t.Fatalf("models after persistence failure = %#v, want previous table", handler.settings.draft.UsagePricing.Models)
	}
}

func TestUsagePriceMutationsRollBackOnPersistenceFailure(t *testing.T) {
	newHandler := func(t *testing.T) *Handler {
		t.Helper()
		return &Handler{
			settings: configurationStore{draft: &config.Config{UsagePricing: config.UsagePricingConfig{Models: map[string]config.UsageModelPrice{
				"model-a": {InputPerMillion: 1},
				"model-b": {OutputPerMillion: 2},
			}}}, path: filepath.Join(t.TempDir(), "missing", "config.yaml")},
		}
	}
	assertUnchanged := func(t *testing.T, handler *Handler, recorder *httptest.ResponseRecorder) {
		t.Helper()
		if recorder.Code != http.StatusInternalServerError {
			t.Fatalf("status = %d, want 500: %s", recorder.Code, recorder.Body.String())
		}
		if len(handler.settings.draft.UsagePricing.Models) != 2 ||
			handler.settings.draft.UsagePricing.Models["model-a"].InputPerMillion != 1 ||
			handler.settings.draft.UsagePricing.Models["model-b"].OutputPerMillion != 2 {
			t.Fatalf("models after persistence failure = %#v, want previous table", handler.settings.draft.UsagePricing.Models)
		}
	}

	t.Run("patch", func(t *testing.T) {
		handler := newHandler(t)
		ctx, recorder := newUsagePricingRequest(http.MethodPatch, `{"models":{"model-a":{"input-per-million":3}}}`)
		handler.Settings().PatchUsagePrices(ctx)
		assertUnchanged(t, handler, recorder)
	})

	t.Run("delete one", func(t *testing.T) {
		handler := newHandler(t)
		ctx, recorder := newUsagePricingRequest(http.MethodDelete, "")
		ctx.Params = gin.Params{{Key: "model", Value: "/model-a"}}
		handler.Settings().DeleteUsagePrice(ctx)
		assertUnchanged(t, handler, recorder)
	})

	t.Run("delete all", func(t *testing.T) {
		handler := newHandler(t)
		ctx, recorder := newUsagePricingRequest(http.MethodDelete, "")
		handler.Settings().DeleteUsagePrices(ctx)
		assertUnchanged(t, handler, recorder)
	})
}

func TestDeleteUsagePrices(t *testing.T) {
	handler := &Handler{
		settings: configurationStore{draft: &config.Config{UsagePricing: config.UsagePricingConfig{Models: map[string]config.UsageModelPrice{
			"provider/model-a": {InputPerMillion: 1},
			"model-b":          {OutputPerMillion: 2},
		}}}, path: writeTestConfigFile(t)},
	}

	ctx, recorder := newUsagePricingRequest(http.MethodDelete, "")
	ctx.Params = gin.Params{{Key: "model", Value: "/provider/model-a"}}
	handler.Settings().DeleteUsagePrice(ctx)
	if recorder.Code != http.StatusOK {
		t.Fatalf("DELETE model status = %d, want 200: %s", recorder.Code, recorder.Body.String())
	}
	if len(handler.settings.draft.UsagePricing.Models) != 1 {
		t.Fatalf("models after single delete = %#v", handler.settings.draft.UsagePricing.Models)
	}
	loaded, err := config.LoadConfig(handler.settings.path)
	if err != nil {
		t.Fatalf("LoadConfig() after single delete error = %v", err)
	}
	if len(loaded.UsagePricing.Models) != 1 || loaded.UsagePricing.Models["model-b"].OutputPerMillion != 2 {
		t.Fatalf("persisted models after single delete = %#v", loaded.UsagePricing.Models)
	}

	ctx, recorder = newUsagePricingRequest(http.MethodDelete, "")
	handler.Settings().DeleteUsagePrices(ctx)
	if recorder.Code != http.StatusOK || len(handler.settings.draft.UsagePricing.Models) != 0 {
		t.Fatalf("DELETE all status=%d models=%#v body=%s", recorder.Code, handler.settings.draft.UsagePricing.Models, recorder.Body.String())
	}
	loaded, err = config.LoadConfig(handler.settings.path)
	if err != nil {
		t.Fatalf("LoadConfig() after delete all error = %v", err)
	}
	if len(loaded.UsagePricing.Models) != 0 {
		t.Fatalf("persisted models after delete all = %#v", loaded.UsagePricing.Models)
	}
}

func TestDeleteUsagePriceRejectsEmptyModel(t *testing.T) {
	handler := &Handler{settings: configurationStore{draft: &config.Config{}}}
	ctx, recorder := newUsagePricingRequest(http.MethodDelete, "")
	handler.Settings().DeleteUsagePrice(ctx)
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400: %s", recorder.Code, recorder.Body.String())
	}
}

func TestGetUsagePricesReturnsStableEmptyMap(t *testing.T) {
	handler := &Handler{settings: configurationStore{draft: &config.Config{}}}
	ctx, recorder := newUsageRequestContext("/v0/management/usage/prices")
	handler.Settings().GetUsagePrices(ctx)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", recorder.Code, recorder.Body.String())
	}
	var response config.UsagePricingConfig
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("json.Unmarshal() error = %v", err)
	}
	if response.Models == nil || len(response.Models) != 0 {
		t.Fatalf("models = %#v, want empty object", response.Models)
	}
}

func newUsagePricingRequest(method, body string) (*gin.Context, *httptest.ResponseRecorder) {
	recorder := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(recorder)
	ctx.Request = httptest.NewRequest(method, "/v0/management/usage/prices", bytes.NewBufferString(body))
	ctx.Request.Header.Set("Content-Type", "application/json")
	return ctx, recorder
}

func TestUsagePricesOfficialFallbackAndCustomZero(t *testing.T) {
	const model = "gpt-6.3-astra"
	h := &Handler{settings: configurationStore{draft: &config.Config{}, path: writeTestConfigFile(t)}}
	check := func(input, output, cache float64, custom int) {
		t.Helper()
		prices := h.usageReport().usageCostPrices()
		p, ok := prices[model]
		if !ok || p.InputPerMillion != input || p.OutputPerMillion != output || p.CachedInputPerMillion != cache {
			t.Fatalf("effective price %+v", p)
		}
		c, r := newUsagePricingRequest("GET", "")
		h.Settings().GetUsagePrices(c)
		var v struct {
			Models   map[string]config.UsageModelPrice       `json:"models"`
			Defaults map[string]config.UsageModelPrice       `json:"defaults"`
			Long     map[string]config.UsageLongContextPrice `json:"long_context_defaults"`
			AsOf     string                                  `json:"defaults_as_of"`
		}
		if err := json.Unmarshal(r.Body.Bytes(), &v); err != nil || len(v.Models) != custom || v.Defaults[model].InputPerMillion != 8 || v.AsOf != config.UsageModelPricesAsOf {
			t.Fatalf("custom and standard price tables got mixed: %v", err)
		}
		tier := v.Long[model]
		if tier.MinInputTokens != 272001 || tier.InputPerMillion != 16 || tier.OutputPerMillion != 60 || tier.CachedInputPerMillion != .8 {
			t.Fatalf("missing official long context price: %#v", tier)
		}
		if custom == 0 && (p.LongContext == nil || *p.LongContext != tier) || custom != 0 && p.LongContext != nil {
			t.Fatalf("long context price should only be active without a custom price: %#v", p)
		}
	}
	check(8, 40, .4, 0)
	c, r := newUsagePricingRequest(http.MethodPatch, `{"models":{"GPT-6.3-ASTRA":{"input-per-million":0}}}`)
	h.Settings().PatchUsagePrices(c)
	if r.Code != 200 {
		t.Fatal(r.Body.String())
	}
	check(0, 40, .4, 1)
	c, r = newUsagePricingRequest(http.MethodPut, `{"models":{"gpt-6.3-astra":{"input-per-million":0,"output-per-million":0,"cached-input-per-million":0}}}`)
	h.Settings().PutUsagePrices(c)
	if r.Code != 200 {
		t.Fatal(r.Body.String())
	}
	check(0, 0, 0, 1)
	loaded, err := config.LoadConfig(h.settings.path)
	if err != nil || len(loaded.UsagePricing.Models) != 1 {
		t.Fatalf("unexpected saved catalog: %v", err)
	}
	c, r = newUsagePricingRequest(http.MethodDelete, "")
	c.Params = gin.Params{{Key: "model", Value: model}}
	h.Settings().DeleteUsagePrice(c)
	if r.Code != 200 {
		t.Fatal(r.Body.String())
	}
	check(8, 40, .4, 0)
	loaded, err = config.LoadConfig(h.settings.path)
	if err != nil || len(loaded.UsagePricing.Models) != 0 {
		t.Errorf("unexpected saved prices after delete: %v", err)
	}
}

func TestInitialUsagePriceImportProtectsNewerChanges(t *testing.T) {
	h := &Handler{settings: configurationStore{draft: &config.Config{}, path: writeTestConfigFile(t)}}
	for n, status := range []int{http.StatusOK, http.StatusPreconditionFailed} {
		body := []string{`{"models":{"gpt-6.3-astra":{"input-per-million":2}}}`, `{"models":{"gpt-6.3-astra":{"input-per-million":0}}}`}
		c, r := newUsagePricingRequest(http.MethodPatch, body[n])
		c.Request.Header.Set("If-None-Match", "*")
		h.Settings().PatchUsagePrices(c)
		if r.Code != status {
			t.Fatalf("request %d: %d %s", n, r.Code, r.Body.String())
		}
	}
	if got := h.usageReport().usageCostPrices()["gpt-6.3-astra"]; got.InputPerMillion != 2 || got.OutputPerMillion != 40 {
		t.Fatalf("changed a newer price: %+v", got)
	}
}
