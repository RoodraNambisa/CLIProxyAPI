package handlers

import (
	"context"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	sdkaccess "github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

func TestGetRequestDetails_PreservesSuffix(t *testing.T) {
	modelRegistry := registry.GetGlobalRegistry()
	now := time.Now().Unix()

	modelRegistry.RegisterClient("test-request-details-gemini", "gemini", []*registry.ModelInfo{
		{ID: "gemini-2.5-pro", Created: now + 30},
		{ID: "gemini-2.5-flash", Created: now + 25},
	})
	modelRegistry.RegisterClient("test-request-details-openai", "openai", []*registry.ModelInfo{
		{ID: "gpt-5.2", Created: now + 20},
	})
	modelRegistry.RegisterClient("test-request-details-claude", "claude", []*registry.ModelInfo{
		{ID: "claude-sonnet-4-5", Created: now + 5},
	})

	// Ensure cleanup of all test registrations.
	clientIDs := []string{
		"test-request-details-gemini",
		"test-request-details-openai",
		"test-request-details-claude",
	}
	for _, clientID := range clientIDs {
		id := clientID
		t.Cleanup(func() {
			modelRegistry.UnregisterClient(id)
		})
	}

	handler := NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, coreauth.NewManager(nil, nil, nil))

	tests := []struct {
		name          string
		inputModel    string
		wantProviders []string
		wantModel     string
		wantErr       bool
	}{
		{
			name:          "numeric suffix preserved",
			inputModel:    "gemini-2.5-pro(8192)",
			wantProviders: []string{"gemini"},
			wantModel:     "gemini-2.5-pro(8192)",
			wantErr:       false,
		},
		{
			name:          "level suffix preserved",
			inputModel:    "gpt-5.2(high)",
			wantProviders: []string{"openai"},
			wantModel:     "gpt-5.2(high)",
			wantErr:       false,
		},
		{
			name:          "no suffix unchanged",
			inputModel:    "claude-sonnet-4-5",
			wantProviders: []string{"claude"},
			wantModel:     "claude-sonnet-4-5",
			wantErr:       false,
		},
		{
			name:          "unknown model with suffix",
			inputModel:    "unknown-model(8192)",
			wantProviders: nil,
			wantModel:     "",
			wantErr:       true,
		},
		{
			name:          "auto suffix resolved",
			inputModel:    "auto(high)",
			wantProviders: []string{"gemini"},
			wantModel:     "gemini-2.5-pro(high)",
			wantErr:       false,
		},
		{
			name:          "special suffix none preserved",
			inputModel:    "gemini-2.5-flash(none)",
			wantProviders: []string{"gemini"},
			wantModel:     "gemini-2.5-flash(none)",
			wantErr:       false,
		},
		{
			name:          "special suffix auto preserved",
			inputModel:    "claude-sonnet-4-5(auto)",
			wantProviders: []string{"claude"},
			wantModel:     "claude-sonnet-4-5(auto)",
			wantErr:       false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			providers, model, errMsg := handler.getRequestDetails(nil, tt.inputModel)
			if (errMsg != nil) != tt.wantErr {
				t.Fatalf("getRequestDetails() error = %v, wantErr %v", errMsg, tt.wantErr)
			}
			if errMsg != nil {
				return
			}
			if !reflect.DeepEqual(providers, tt.wantProviders) {
				t.Fatalf("getRequestDetails() providers = %v, want %v", providers, tt.wantProviders)
			}
			if model != tt.wantModel {
				t.Fatalf("getRequestDetails() model = %v, want %v", model, tt.wantModel)
			}
		})
	}
}

func TestGetRequestDetails_ImageModelReturns400(t *testing.T) {
	handler := NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, coreauth.NewManager(nil, nil, nil))

	_, _, errMsg := handler.getRequestDetails(nil, "gpt-image-2")
	if errMsg == nil {
		t.Fatalf("expected error for gpt-image-2, got nil")
	}
	if errMsg.StatusCode != http.StatusBadRequest {
		t.Fatalf("unexpected status code: got %d want %d", errMsg.StatusCode, http.StatusBadRequest)
	}
	if errMsg.Error == nil {
		t.Fatalf("expected error message, got nil")
	}
	msg := errMsg.Error.Error()
	if !strings.Contains(msg, "/v1/images/generations") || !strings.Contains(msg, "/v1/images/edits") {
		t.Fatalf("unexpected error message: %q", msg)
	}
}

func TestGetRequestDetails_ConfiguredImageModelReturns400(t *testing.T) {
	handler := NewBaseAPIHandlers(&sdkconfig.SDKConfig{
		Images: sdkconfig.ImagesConfig{ImageModel: "gpt-image-custom"},
	}, coreauth.NewManager(nil, nil, nil))

	_, _, errMsg := handler.getRequestDetails(nil, "gpt-image-custom")
	if errMsg == nil {
		t.Fatalf("expected error for configured image model, got nil")
	}
	if errMsg.StatusCode != http.StatusBadRequest {
		t.Fatalf("unexpected status code: got %d want %d", errMsg.StatusCode, http.StatusBadRequest)
	}
	if errMsg.Error == nil || !strings.Contains(errMsg.Error.Error(), "gpt-image-custom") {
		t.Fatalf("unexpected error message: %v", errMsg.Error)
	}
}

func TestGetRequestDetails_AllConfiguredImageModelsStayImageOnly(t *testing.T) {
	handler := NewBaseAPIHandlers(&sdkconfig.SDKConfig{Images: sdkconfig.ImagesConfig{
		ImageModels: []string{"custom-tool"},
		ChatGPTWeb:  sdkconfig.ChatGPTWebImageConfig{ImageModels: []string{"web-only"}},
		Native:      sdkconfig.NativeImagesConfig{Generations: sdkconfig.NativeImageEndpointConfig{Enabled: true}},
	}}, coreauth.NewManager(nil, nil, nil))
	for _, model := range []string{"gpt-image-2.5", "gpt-image-2.5-flare", "gpt-image-2.5-sunburst", "gpt-image-1.5", "custom-tool", "web-only"} {
		_, _, failure := handler.getRequestDetails(nil, model)
		if failure == nil || failure.StatusCode != http.StatusBadRequest || !strings.Contains(failure.Error.Error(), "only supported on /v1/images/") {
			t.Fatalf("%s escaped image-only routing: %v", model, failure)
		}
	}
}

func TestGetRequestDetails_PrefixedImageOnlyModels(t *testing.T) {
	h := NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, coreauth.NewManager(nil, nil, nil))
	for _, name := range []string{"team/gpt-image-2.6", "nested/team/GPT-Image-2.6-flare", "team/gpt-image-2.6-sunburst(high)"} {
		if _, _, failure := h.getRequestDetails(nil, name); failure == nil || failure.StatusCode != http.StatusBadRequest {
			t.Errorf("expected image endpoint error for %q, got %v", name, failure)
		}
	}
	if h.IsImageOnlyModel("team/custom") || h.IsImageOnlyModel("team/gpt-image-2.6-not-a-model") || h.IsImageOnlyModel("team/gpt-image-1.5") {
		t.Fatal("unconfigured model incorrectly treated as image-only")
	}
}

func BenchmarkImageOnlyModelLookup(b *testing.B) {
	h := NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, nil)
	b.ReportAllocs()
	for b.Loop() {
		if h.IsImageOnlyModel("gpt-6.3-astra") {
			b.Fatal("text model misclassified")
		}
	}
}

func TestGetRequestDetails_RejectsNativeAudioOnChatEndpoints(t *testing.T) {
	h := NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, nil)
	for _, model := range registry.GetCodexRealtimeModels() {
		for _, id := range []string{model.ID, "team/" + model.ID, "team/" + model.ID + "(high)"} {
			_, _, failure := h.getRequestDetails(nil, id)
			if failure == nil || failure.StatusCode != http.StatusBadRequest || !strings.Contains(failure.Error.Error(), "/v1/live") {
				t.Fatalf("no realtime guidance for %q", id)
			}
		}
	}
}

func TestGetRequestDetails_RegisteredSourceTakesPriorityOverRealtimeName(t *testing.T) {
	reg := registry.GetGlobalRegistry()
	h := NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, nil)
	audio, text := t.Name()+"-audio", t.Name()+"-text"
	defer reg.UnregisterClient(audio)
	defer reg.UnregisterClient(text)
	reg.RegisterClient(audio, "codex", []*registry.ModelInfo{{ID: "team/voice", UpstreamID: "gpt-live-1.2", Type: registry.CodexRealtimeModelType}})
	if _, _, failure := h.getRequestDetails(nil, "team/voice(high)"); failure == nil || failure.StatusCode != 400 {
		t.Fatal("native alias accepted by text endpoint")
	}
	reg.RegisterClient(text, "codex", []*registry.ModelInfo{{ID: "team/voice", UpstreamID: "plain-text"}, {ID: "team/gpt-live-1.2", UpstreamID: "plain-text"}})
	for _, name := range []string{"team/voice", "team/gpt-live-1.2"} {
		if _, _, failure := h.getRequestDetails(nil, name); failure != nil {
			t.Errorf("text alias %q rejected: %v", name, failure)
		}
	}
}

func TestGetRequestDetails_AutoSkipsRealtimeGloballyAndForTarget(t *testing.T) {
	reg := registry.GetGlobalRegistry()
	id := t.Name()
	m := coreauth.NewManager(nil, nil, nil)
	if _, err := m.Register(t.Context(), &coreauth.Auth{ID: id, Provider: "codex", Status: coreauth.StatusActive}); err != nil {
		t.Fatal(err)
	}
	h := NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, m)
	reg.RegisterClient(id, "codex", []*registry.ModelInfo{
		{ID: "auto-voice", UpstreamID: "gpt-live-1.2", Type: registry.CodexRealtimeModelType, Created: 5000000001},
		{ID: "auto-text", Type: "codex", Created: 5000000000},
	})
	defer reg.UnregisterClient(id)
	c, _ := gin.CreateTestContext(nil)
	c.Set(sdkaccess.CredentialTargetAuthIDContextKey, id)
	for _, ctx := range []context.Context{t.Context(), context.WithValue(t.Context(), "gin", c)} {
		_, name, err := h.getRequestDetails(ctx, "auto(high)")
		if err != nil || name != "auto-text(high)" {
			t.Fatalf("auto resolved %q, error %v", name, err)
		}
	}
}
