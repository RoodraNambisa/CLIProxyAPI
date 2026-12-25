package auth

import (
	"context"
	"errors"
	"fmt"
	rand "math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

const requestScopedNotFoundMessage = "Item with id 'rs_0b5f3eb6f51f175c0169ca74e4a85881998539920821603a74' not found. Items are not persisted when `store` is set to false. Try again with `store` set to true, or remove this item from your input."

type localPolicyError struct {
	status int
	msg    string
}

func (e localPolicyError) Error() string {
	return e.msg
}

func (e localPolicyError) StatusCode() int {
	return e.status
}

func (e localPolicyError) SkipAuthResult() bool {
	return true
}

func imageToolFallbackPayload(model string) []byte {
	return []byte(fmt.Sprintf(`{"model":%q,"tools":[{"type":"image_generation","model":"gpt-image-2"}],"input":"draw"}`, model))
}

func TestPayloadHasImageGenerationToolForms(t *testing.T) {
	tests := []struct {
		name    string
		payload string
		want    bool
	}{
		{name: "native", payload: `{"tools":[{"type":"image_generation"}]}`, want: true},
		{name: "function", payload: `{"tools":[{"type":"function","name":"image_gen.imagegen"}]}`, want: true},
		{name: "namespace", payload: `{"tools":[{"type":"namespace","name":"image_gen","tools":[{"type":"function","name":"imagegen"}]}]}`, want: true},
		{name: "other function", payload: `{"tools":[{"type":"function","name":"lookup"}]}`, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := PayloadHasImageGenerationTool([]byte(tt.payload)); got != tt.want {
				t.Fatalf("PayloadHasImageGenerationTool() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestManagerImageToolFallbackIgnoresDisabledToolChoice(t *testing.T) {
	for name, toolChoice := range map[string]string{
		"string":          `"none"`,
		"object":          `{"type":"none"}`,
		"explicit search": `{"type":"web_search_preview"}`,
	} {
		t.Run(name, func(t *testing.T) {
			manager := NewManager(nil, &FillFirstSelector{}, nil)
			manager.SetRetryConfig(0, 0, 0)
			executor := &authFallbackExecutor{id: "chatgpt-web"}
			manager.RegisterExecutor(executor)
			model := "image-tool-choice-none-" + uuid.NewString()
			authID := "image-tool-choice-none-auth-" + uuid.NewString()
			registerFallbackAuthForModel(t, manager, &Auth{
				ID:       authID,
				Provider: "chatgpt-web",
				Status:   StatusActive,
				Metadata: map[string]any{
					"lifecycle_state": "active",
					"quota_state":     "exhausted",
				},
			}, model)
			payload := []byte(fmt.Sprintf(
				`{"model":%q,"tools":[{"type":"image_generation","model":"gpt-image-2"},{"type":"web_search_preview"}],"tool_choice":%s,"input":"text only"}`,
				model,
				toolChoice,
			))

			response, errExecute := manager.Execute(
				context.Background(),
				[]string{"chatgpt-web"},
				cliproxyexecutor.Request{Model: model, Payload: payload},
				cliproxyexecutor.Options{},
			)
			if errExecute != nil {
				t.Fatalf("Execute() error = %v", errExecute)
			}
			if string(response.Payload) != authID {
				t.Fatalf("selected auth = %q, want %q", string(response.Payload), authID)
			}
		})
	}
}

func registerFallbackAuthForModel(t *testing.T, manager *Manager, auth *Auth, model string) {
	t.Helper()
	if _, errRegister := manager.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("register auth %s: %v", auth.ID, errRegister)
	}
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: model}})
	t.Cleanup(func() {
		reg.UnregisterClient(auth.ID)
	})
}

func registerCodexFallbackAuthForModel(t *testing.T, manager *Manager, auth *Auth, model string) {
	t.Helper()
	registerFallbackAuthForModel(t, manager, auth, model)
}

func TestManager_LocalPolicyErrorStopsRetryAndSkipsAuthResult(t *testing.T) {
	m := NewManager(nil, nil, nil)
	m.SetRetryConfig(1, 0, 0)

	executor := &authFallbackExecutor{
		id:            "codex",
		executeErrors: map[string]error{"high": localPolicyError{status: http.StatusBadRequest, msg: `{"error":{"message":"image disabled","type":"image_generation_disabled","code":"image_generation_disabled"}}`}},
	}
	m.RegisterExecutor(executor)
	for _, auth := range []*Auth{
		{ID: "high", Provider: "codex", Attributes: map[string]string{"priority": "10"}},
		{ID: "low", Provider: "codex", Attributes: map[string]string{"priority": "0"}},
	} {
		if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
			t.Fatalf("register auth %s: %v", auth.ID, errRegister)
		}
	}
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient("high", "codex", []*registry.ModelInfo{{ID: "test-model"}})
	reg.RegisterClient("low", "codex", []*registry.ModelInfo{{ID: "test-model"}})
	t.Cleanup(func() {
		reg.UnregisterClient("high")
		reg.UnregisterClient("low")
	})

	_, errExecute := m.Execute(context.Background(), []string{"codex"}, cliproxyexecutor.Request{Model: "test-model"}, cliproxyexecutor.Options{})
	if errExecute == nil || !strings.Contains(errExecute.Error(), "image disabled") {
		t.Fatalf("Execute() error = %v, want local policy error", errExecute)
	}
	if got := executor.ExecuteCalls(); len(got) != 1 || got[0] != "high" {
		t.Fatalf("execute calls = %v, want only high", got)
	}
	if high, ok := m.GetByID("high"); !ok || high.Status == StatusError || high.LastError != nil {
		t.Fatalf("high auth state = %+v, want no recorded auth failure", high)
	}
}

func TestManager_ImageToolFallbackRoutesToLowerPriorityCapableAuth(t *testing.T) {
	m := NewManager(nil, nil, nil)
	m.SetRetryConfig(0, 0, 0)
	m.SetConfig(&internalconfig.Config{
		DisabledImageGenerationToolFallback: true,
		AuthModelExclusions: []internalconfig.AuthModelExclusionRule{
			{DisableImageGeneration: true, Priorities: []int{10}},
		},
	})
	executor := &authFallbackExecutor{id: "codex"}
	m.RegisterExecutor(executor)
	model := "image-tool-fallback-lower-" + uuid.NewString()
	registerCodexFallbackAuthForModel(t, m, &Auth{ID: "image-tool-high-" + uuid.NewString(), Provider: "codex", Attributes: map[string]string{"priority": "10"}}, model)
	lowID := "image-tool-low-" + uuid.NewString()
	registerCodexFallbackAuthForModel(t, m, &Auth{ID: lowID, Provider: "codex", Attributes: map[string]string{"priority": "0"}}, model)

	resp, errExecute := m.Execute(context.Background(), []string{"codex"}, cliproxyexecutor.Request{Model: model, Payload: imageToolFallbackPayload(model)}, cliproxyexecutor.Options{})
	if errExecute != nil {
		t.Fatalf("Execute() error = %v", errExecute)
	}
	if string(resp.Payload) != lowID {
		t.Fatalf("payload = %q, want %q", string(resp.Payload), lowID)
	}
	if got := executor.ExecuteCalls(); len(got) != 1 || got[0] != lowID {
		t.Fatalf("execute calls = %v, want [%s]", got, lowID)
	}
}

func TestManager_ImageToolFallbackPrefersSamePriorityCapableAuth(t *testing.T) {
	m := NewManager(nil, nil, nil)
	m.SetRetryConfig(0, 0, 0)
	m.SetConfig(&internalconfig.Config{
		DisabledImageGenerationToolFallback: true,
		AuthModelExclusions: []internalconfig.AuthModelExclusionRule{
			{DisableImageGeneration: true, KeywordContains: []string{"disabled"}},
		},
	})
	executor := &authFallbackExecutor{id: "codex"}
	m.RegisterExecutor(executor)
	model := "image-tool-fallback-same-" + uuid.NewString()
	registerCodexFallbackAuthForModel(t, m, &Auth{ID: "image-tool-disabled-" + uuid.NewString(), Provider: "codex", Label: "disabled", Attributes: map[string]string{"priority": "10"}}, model)
	sameID := "image-tool-same-" + uuid.NewString()
	registerCodexFallbackAuthForModel(t, m, &Auth{ID: sameID, Provider: "codex", Attributes: map[string]string{"priority": "10"}}, model)
	registerCodexFallbackAuthForModel(t, m, &Auth{ID: "image-tool-low-" + uuid.NewString(), Provider: "codex", Attributes: map[string]string{"priority": "0"}}, model)

	resp, errExecute := m.Execute(context.Background(), []string{"codex"}, cliproxyexecutor.Request{Model: model, Payload: imageToolFallbackPayload(model)}, cliproxyexecutor.Options{})
	if errExecute != nil {
		t.Fatalf("Execute() error = %v", errExecute)
	}
	if string(resp.Payload) != sameID {
		t.Fatalf("payload = %q, want %q", string(resp.Payload), sameID)
	}
}

func TestManager_ImageToolFallbackSkipsChatGPTWebForAutomaticSelection(t *testing.T) {
	for _, testCase := range []struct {
		name         string
		toolChoice   string
		wantProvider string
	}{
		{
			name:         "automatic uses Codex",
			wantProvider: "codex",
		},
		{
			name:         "explicit image uses higher priority Web",
			toolChoice:   `,"tool_choice":{"type":"image_generation"}`,
			wantProvider: "chatgpt-web",
		},
		{
			name:         "required allowed image uses Codex",
			toolChoice:   `,"tool_choice":{"type":"allowed_tools","mode":"required","tools":[{"type":"image_generation"}]}`,
			wantProvider: "codex",
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			manager := NewManager(nil, nil, nil)
			manager.SetRetryConfig(0, 0, 0)
			manager.SetConfig(&internalconfig.Config{DisabledImageGenerationToolFallback: true})
			manager.RegisterExecutor(&authFallbackExecutor{id: "chatgpt-web"})
			manager.RegisterExecutor(&authFallbackExecutor{id: "codex"})

			model := "image-tool-fallback-web-selection-" + uuid.NewString()
			webID := "image-tool-web-high-" + uuid.NewString()
			codexID := "image-tool-codex-low-" + uuid.NewString()
			registerFallbackAuthForModel(t, manager, &Auth{
				ID:       webID,
				Provider: "chatgpt-web",
				Status:   StatusActive,
				Attributes: map[string]string{
					"priority": "10",
				},
				Metadata: map[string]any{"lifecycle_state": "active"},
			}, model)
			registerFallbackAuthForModel(t, manager, &Auth{
				ID:         codexID,
				Provider:   "codex",
				Status:     StatusActive,
				Attributes: map[string]string{"priority": "0"},
			}, model)
			payload := []byte(fmt.Sprintf(
				`{"model":%q,"tools":[{"type":"image_generation","model":"gpt-image-2"}]%s,"input":"draw"}`,
				model,
				testCase.toolChoice,
			))

			response, errExecute := manager.Execute(
				context.Background(),
				[]string{"chatgpt-web", "codex"},
				cliproxyexecutor.Request{Model: model, Payload: payload},
				cliproxyexecutor.Options{},
			)
			if errExecute != nil {
				t.Fatalf("Execute() error = %v", errExecute)
			}
			wantID := codexID
			if testCase.wantProvider == "chatgpt-web" {
				wantID = webID
			}
			if string(response.Payload) != wantID {
				t.Fatalf("selected auth = %q, want %q", string(response.Payload), wantID)
			}
		})
	}
}

func TestManager_ImageToolFallbackFallsBackToOriginalSelectionWhenNoCapableAuth(t *testing.T) {
	m := NewManager(nil, nil, nil)
	m.SetRetryConfig(0, 0, 0)
	m.SetConfig(&internalconfig.Config{
		DisabledImageGenerationToolFallback: true,
		AuthModelExclusions: []internalconfig.AuthModelExclusionRule{
			{DisableImageGeneration: true, Providers: []string{"codex"}},
		},
	})
	executor := &authFallbackExecutor{id: "codex"}
	m.RegisterExecutor(executor)
	model := "image-tool-fallback-none-" + uuid.NewString()
	highID := "image-tool-high-" + uuid.NewString()
	registerCodexFallbackAuthForModel(t, m, &Auth{ID: highID, Provider: "codex", Attributes: map[string]string{"priority": "10"}}, model)
	registerCodexFallbackAuthForModel(t, m, &Auth{ID: "image-tool-low-" + uuid.NewString(), Provider: "codex", Attributes: map[string]string{"priority": "0"}}, model)

	resp, errExecute := m.Execute(context.Background(), []string{"codex"}, cliproxyexecutor.Request{Model: model, Payload: imageToolFallbackPayload(model)}, cliproxyexecutor.Options{})
	if errExecute != nil {
		t.Fatalf("Execute() error = %v", errExecute)
	}
	if string(resp.Payload) != highID {
		t.Fatalf("payload = %q, want original highest-priority auth %q", string(resp.Payload), highID)
	}
}

func TestManager_ImageToolFallbackIgnoresNonCodexProviders(t *testing.T) {
	m := NewManager(nil, nil, nil)
	m.SetRetryConfig(0, 0, 0)
	m.SetConfig(&internalconfig.Config{
		DisabledImageGenerationToolFallback: true,
		AuthModelExclusions: []internalconfig.AuthModelExclusionRule{
			{DisableImageGeneration: true, Providers: []string{"codex"}},
		},
	})
	codexExecutor := &authFallbackExecutor{id: "codex"}
	claudeExecutor := &authFallbackExecutor{id: "claude"}
	m.RegisterExecutor(codexExecutor)
	m.RegisterExecutor(claudeExecutor)
	model := "image-tool-fallback-non-codex-" + uuid.NewString()
	highID := "image-tool-codex-high-" + uuid.NewString()
	registerFallbackAuthForModel(t, m, &Auth{ID: highID, Provider: "codex", Attributes: map[string]string{"priority": "10"}}, model)
	registerFallbackAuthForModel(t, m, &Auth{ID: "image-tool-claude-low-" + uuid.NewString(), Provider: "claude", Attributes: map[string]string{"priority": "0"}}, model)

	resp, errExecute := m.Execute(context.Background(), []string{"codex", "claude"}, cliproxyexecutor.Request{Model: model, Payload: imageToolFallbackPayload(model)}, cliproxyexecutor.Options{})
	if errExecute != nil {
		t.Fatalf("Execute() error = %v", errExecute)
	}
	if string(resp.Payload) != highID {
		t.Fatalf("payload = %q, want original Codex auth %q", string(resp.Payload), highID)
	}
	if got := codexExecutor.ExecuteCalls(); len(got) != 1 || got[0] != highID {
		t.Fatalf("codex execute calls = %v, want [%s]", got, highID)
	}
	if got := claudeExecutor.ExecuteCalls(); len(got) != 0 {
		t.Fatalf("claude execute calls = %v, want none", got)
	}
}

func TestManager_ImageToolFallbackDisabledKeepsOriginalSelection(t *testing.T) {
	m := NewManager(nil, nil, nil)
	m.SetRetryConfig(0, 0, 0)
	m.SetConfig(&internalconfig.Config{
		AuthModelExclusions: []internalconfig.AuthModelExclusionRule{
			{DisableImageGeneration: true, Priorities: []int{10}},
		},
	})
	executor := &authFallbackExecutor{id: "codex"}
	m.RegisterExecutor(executor)
	model := "image-tool-fallback-disabled-" + uuid.NewString()
	highID := "image-tool-high-" + uuid.NewString()
	registerCodexFallbackAuthForModel(t, m, &Auth{ID: highID, Provider: "codex", Attributes: map[string]string{"priority": "10"}}, model)
	registerCodexFallbackAuthForModel(t, m, &Auth{ID: "image-tool-low-" + uuid.NewString(), Provider: "codex", Attributes: map[string]string{"priority": "0"}}, model)

	resp, errExecute := m.Execute(context.Background(), []string{"codex"}, cliproxyexecutor.Request{Model: model, Payload: imageToolFallbackPayload(model)}, cliproxyexecutor.Options{})
	if errExecute != nil {
		t.Fatalf("Execute() error = %v", errExecute)
	}
	if string(resp.Payload) != highID {
		t.Fatalf("payload = %q, want original highest-priority auth %q", string(resp.Payload), highID)
	}
}

func TestManager_ImageToolFallbackRoutesStreamToCapableAuth(t *testing.T) {
	m := NewManager(nil, nil, nil)
	m.SetRetryConfig(0, 0, 0)
	m.SetConfig(&internalconfig.Config{
		DisabledImageGenerationToolFallback: true,
		AuthModelExclusions: []internalconfig.AuthModelExclusionRule{
			{DisableImageGeneration: true, Priorities: []int{10}},
		},
	})
	executor := &authFallbackExecutor{id: "codex"}
	m.RegisterExecutor(executor)
	model := "image-tool-fallback-stream-" + uuid.NewString()
	registerCodexFallbackAuthForModel(t, m, &Auth{ID: "image-tool-high-" + uuid.NewString(), Provider: "codex", Attributes: map[string]string{"priority": "10"}}, model)
	lowID := "image-tool-low-" + uuid.NewString()
	registerCodexFallbackAuthForModel(t, m, &Auth{ID: lowID, Provider: "codex", Attributes: map[string]string{"priority": "0"}}, model)

	result, errStream := m.ExecuteStream(context.Background(), []string{"codex"}, cliproxyexecutor.Request{Model: model, Payload: imageToolFallbackPayload(model)}, cliproxyexecutor.Options{})
	if errStream != nil {
		t.Fatalf("ExecuteStream() error = %v", errStream)
	}
	if result == nil {
		t.Fatal("ExecuteStream() result = nil")
	}
	var payload strings.Builder
	for chunk := range result.Chunks {
		if chunk.Err != nil {
			t.Fatalf("stream chunk error = %v", chunk.Err)
		}
		payload.Write(chunk.Payload)
	}
	if payload.String() != lowID {
		t.Fatalf("stream payload = %q, want %q", payload.String(), lowID)
	}
	if got := executor.StreamCalls(); len(got) != 1 || got[0] != lowID {
		t.Fatalf("stream calls = %v, want [%s]", got, lowID)
	}
}

func TestManager_RequestRetryOverrideControlsRequestRounds(t *testing.T) {
	m := NewManager(nil, nil, nil)
	m.SetRetryConfig(0, 0, 0)
	m.SetConfig(&internalconfig.Config{NoCooldownStatusCodes: []int{http.StatusInternalServerError}})

	executor := &authFallbackExecutor{
		id:            "claude",
		executeErrors: map[string]error{"auth-1": &Error{HTTPStatus: http.StatusInternalServerError, Message: "boom"}},
	}
	m.RegisterExecutor(executor)
	auth := &Auth{
		ID:       "auth-1",
		Provider: "claude",
		Metadata: map[string]any{
			"request_retry": float64(2),
		},
	}
	if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("register auth: %v", errRegister)
	}
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(auth.ID, "claude", []*registry.ModelInfo{{ID: "test-model"}})
	t.Cleanup(func() { reg.UnregisterClient(auth.ID) })

	if _, errExecute := m.Execute(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: "test-model"}, cliproxyexecutor.Options{}); errExecute == nil {
		t.Fatal("Execute() error = nil, want auth failure")
	}
	if got := executor.ExecuteCalls(); len(got) != 3 {
		t.Fatalf("execute call count = %d, want 3 (initial + 2 request retries)", len(got))
	}
}

func TestManager_RequestRetryOverrideZeroOverridesGlobalDefault(t *testing.T) {
	m := NewManager(nil, nil, nil)
	m.SetRetryConfig(2, 0, 0)
	m.SetConfig(&internalconfig.Config{NoCooldownStatusCodes: []int{http.StatusInternalServerError}})

	authID := "auth-zero-retry-" + uuid.NewString()
	executor := &authFallbackExecutor{
		id:            "claude",
		executeErrors: map[string]error{authID: &Error{HTTPStatus: http.StatusInternalServerError, Message: "boom"}},
	}
	m.RegisterExecutor(executor)
	auth := &Auth{
		ID:       authID,
		Provider: "claude",
		Metadata: map[string]any{
			"request_retry": float64(0),
		},
	}
	if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("register auth: %v", errRegister)
	}
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(auth.ID, "claude", []*registry.ModelInfo{{ID: "test-model"}})
	t.Cleanup(func() { reg.UnregisterClient(auth.ID) })

	if _, errExecute := m.Execute(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: "test-model"}, cliproxyexecutor.Options{}); errExecute == nil {
		t.Fatal("Execute() error = nil, want auth failure")
	}
	if got := executor.ExecuteCalls(); len(got) != 1 {
		t.Fatalf("execute call count = %d, want 1 because request_retry=0 overrides global default", len(got))
	}
}

func TestManagerExecute_RequestBodyReleaseStopsCredentialAndRequestRetry(t *testing.T) {
	m := NewManager(nil, nil, nil)
	m.SetRetryConfig(2, 0, 0)
	m.SetConfig(&internalconfig.Config{NoCooldownStatusCodes: []int{http.StatusInternalServerError}})

	ctrl := cliproxyexecutor.NewRequestBodyReleaseController(1024, []byte("<released>"))
	executor := &releaseThenFailExecutor{id: "claude", ctrl: ctrl}
	m.RegisterExecutor(executor)
	for _, authID := range []string{"auth-a", "auth-b"} {
		auth := &Auth{ID: authID, Provider: "claude"}
		if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
			t.Fatalf("register auth %s: %v", authID, errRegister)
		}
		registry.GetGlobalRegistry().RegisterClient(authID, "claude", []*registry.ModelInfo{{ID: "test-model"}})
		t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(authID) })
	}

	payload := []byte(`{"model":"test-model","messages":[{"role":"user","content":"large"}]}`)
	opts := cliproxyexecutor.Options{
		OriginalRequest: payload,
		Metadata: map[string]any{
			cliproxyexecutor.BodyReleaseControllerMetadataKey: ctrl,
		},
	}
	_, errExecute := m.Execute(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: "test-model", Payload: payload}, opts)
	if errExecute == nil {
		t.Fatal("Execute() error = nil, want released request failure")
	}
	if ctrl.Replayable() {
		t.Fatal("controller Replayable() = true, want false after release")
	}
	if got := executor.Calls(); len(got) != 1 {
		t.Fatalf("execute calls = %v, want one call only", got)
	}
}

func TestManagerExecute_LogOnlyRequestBodyReleaseDoesNotStopCredentialRetry(t *testing.T) {
	m := NewManager(nil, nil, nil)
	m.SetRetryConfig(0, 0, 0)
	m.SetConfig(&internalconfig.Config{NoCooldownStatusCodes: []int{http.StatusInternalServerError}})

	ctrl := cliproxyexecutor.NewRequestBodyReleaseControllerWithMode(1024, []byte("<released>"), true)
	executor := &releaseThenFailExecutor{id: "claude", ctrl: ctrl}
	m.RegisterExecutor(executor)
	for _, authID := range []string{"auth-a", "auth-b"} {
		auth := &Auth{ID: authID, Provider: "claude"}
		if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
			t.Fatalf("register auth %s: %v", authID, errRegister)
		}
		registry.GetGlobalRegistry().RegisterClient(authID, "claude", []*registry.ModelInfo{{ID: "test-model"}})
		t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(authID) })
	}

	payload := []byte(`{"model":"test-model","messages":[{"role":"user","content":"large"}]}`)
	opts := cliproxyexecutor.Options{
		OriginalRequest: payload,
		Metadata: map[string]any{
			cliproxyexecutor.BodyReleaseControllerMetadataKey: ctrl,
		},
	}
	_, errExecute := m.Execute(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: "test-model", Payload: payload}, opts)
	if errExecute == nil {
		t.Fatal("Execute() error = nil, want auth failure")
	}
	if !ctrl.Replayable() {
		t.Fatal("controller Replayable() = false, want true after log-only release")
	}
	if got := executor.Calls(); len(got) < 2 {
		t.Fatalf("execute calls = %v, want log-only release to allow another credential", got)
	}
}

func TestConsumeRequestRetryBudget_LogOnlyReleaseStillAllowsBudget(t *testing.T) {
	m := NewManager(nil, nil, nil)
	ctrl := cliproxyexecutor.NewRequestBodyReleaseControllerWithMode(1024, []byte("<released>"), true)
	ctx := m.WithRequestRetryBudget(context.Background(), 1)
	ctx = cliproxyexecutor.WithRequestBodyReleaseController(ctx, ctrl)

	ctrl.Release()
	if !ConsumeRequestRetryBudget(ctx) {
		t.Fatal("ConsumeRequestRetryBudget() = false after log-only release, want true")
	}
	if ConsumeRequestRetryBudget(ctx) {
		t.Fatal("second ConsumeRequestRetryBudget() = true, want budget exhausted")
	}
}

func TestManagerExecuteStream_RequestBodyReleaseStopsBootstrapRetry(t *testing.T) {
	m := NewManager(nil, nil, nil)
	m.SetRetryConfig(1, 0, 0)
	m.SetConfig(&internalconfig.Config{NoCooldownStatusCodes: []int{http.StatusInternalServerError}})

	ctrl := cliproxyexecutor.NewRequestBodyReleaseController(1024, []byte("<released>"))
	executor := &releaseThenFailExecutor{id: "claude", ctrl: ctrl, stream: true}
	m.RegisterExecutor(executor)
	for _, authID := range []string{"auth-a", "auth-b"} {
		auth := &Auth{ID: authID, Provider: "claude"}
		if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
			t.Fatalf("register auth %s: %v", authID, errRegister)
		}
		registry.GetGlobalRegistry().RegisterClient(authID, "claude", []*registry.ModelInfo{{ID: "test-model"}})
		t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(authID) })
	}

	payload := []byte(`{"model":"test-model","stream":true}`)
	opts := cliproxyexecutor.Options{
		Stream:          true,
		OriginalRequest: payload,
		Metadata: map[string]any{
			cliproxyexecutor.BodyReleaseControllerMetadataKey: ctrl,
		},
	}
	result, errExecute := m.ExecuteStream(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: "test-model", Payload: payload}, opts)
	if errExecute != nil {
		t.Fatalf("ExecuteStream() error = %v, want stream result with error chunk", errExecute)
	}
	chunk, ok := <-result.Chunks
	if !ok || chunk.Err == nil {
		t.Fatalf("first stream chunk = %+v, ok=%t; want error chunk", chunk, ok)
	}
	if got := executor.Calls(); len(got) != 1 {
		t.Fatalf("stream calls = %v, want one call only", got)
	}
}

func TestManagerExecuteStream_AsyncRequestBodyReleaseClearsWrappedOptions(t *testing.T) {
	selector := &recordingBindSelector{}
	m := NewManager(nil, selector, nil)
	m.SetRetryConfig(0, 0, 0)

	ctrl := cliproxyexecutor.NewRequestBodyReleaseController(1024, []byte("<released>"))
	executor := &asyncReleaseStreamExecutor{id: "claude", ctrl: ctrl}
	m.RegisterExecutor(executor)
	auth := &Auth{ID: "auth-async-release", Provider: "claude"}
	if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("register auth: %v", errRegister)
	}
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(auth.ID, "claude", []*registry.ModelInfo{{ID: "test-model"}})
	t.Cleanup(func() { reg.UnregisterClient(auth.ID) })

	payload := []byte(`{"model":"test-model","stream":true,"input":"` + strings.Repeat("x", 2048) + `"}`)
	result, errExecute := m.ExecuteStream(context.Background(), []string{"claude"}, cliproxyexecutor.Request{
		Model:   "test-model",
		Payload: payload,
	}, cliproxyexecutor.Options{
		Stream:          true,
		OriginalRequest: payload,
		Metadata: map[string]any{
			cliproxyexecutor.BodyReleaseControllerMetadataKey: ctrl,
		},
	})
	if errExecute != nil {
		t.Fatalf("ExecuteStream() error = %v", errExecute)
	}
	for chunk := range result.Chunks {
		if chunk.Err != nil {
			t.Fatalf("unexpected stream error: %v", chunk.Err)
		}
	}
	if !ctrl.Released() {
		t.Fatal("controller Released() = false")
	}
	if got := selector.BoundOriginalRequestLengths(); len(got) != 1 || got[0] != 0 {
		t.Fatalf("bound OriginalRequest lengths = %v, want [0]", got)
	}
}

func TestManagerExecute_WaitsForUpstreamRetryAfter429WithinMaxInterval(t *testing.T) {
	m := NewManager(nil, nil, nil)
	m.SetRetryConfig(1, 50*time.Millisecond, 0)
	m.SetConfig(&internalconfig.Config{NoCooldownStatusCodes: []int{http.StatusTooManyRequests}})

	authID := "auth-retry-after-" + uuid.NewString()
	executor := &authFallbackExecutor{
		id: "claude",
		executeErrors: map[string]error{
			authID: &retryAfterStatusError{
				status:     http.StatusTooManyRequests,
				message:    "quota exhausted",
				retryAfter: time.Millisecond,
			},
		},
	}
	m.RegisterExecutor(executor)
	auth := &Auth{ID: authID, Provider: "claude"}
	if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("register auth: %v", errRegister)
	}
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(auth.ID, "claude", []*registry.ModelInfo{{ID: "test-model"}})
	t.Cleanup(func() { reg.UnregisterClient(auth.ID) })

	if _, errExecute := m.Execute(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: "test-model"}, cliproxyexecutor.Options{}); errExecute == nil {
		t.Fatal("Execute() error = nil, want retry exhaustion error")
	}
	if got := executor.ExecuteCalls(); len(got) != 2 {
		t.Fatalf("execute call count = %d, want 2 after one Retry-After wait", len(got))
	}
}

func TestManager_MaxRequestRetryForProvidersUsesAuthRequestRetryOverride(t *testing.T) {
	m := NewManager(nil, nil, nil)
	m.SetRetryConfig(0, 30*time.Second, 0)

	auth := &Auth{
		ID:       "auth-override-budget",
		Provider: "claude",
		Metadata: map[string]any{
			"request_retry": float64(2),
		},
	}
	if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("register auth: %v", errRegister)
	}

	if got := m.maxRequestRetryForProviders([]string{"claude"}); got != 2 {
		t.Fatalf("maxRequestRetryForProviders() = %d, want 2", got)
	}
}

func TestManager_MaxRequestRetryForProvidersPreservesDefaultForUnsetAuths(t *testing.T) {
	m := NewManager(nil, nil, nil)
	m.SetRetryConfig(3, 30*time.Second, 0)

	authWithOverride := &Auth{
		ID:       "auth-zero-override-" + uuid.NewString(),
		Provider: "claude",
		Metadata: map[string]any{
			"request_retry": float64(0),
		},
	}
	authDefault := &Auth{
		ID:       "auth-default-retry-" + uuid.NewString(),
		Provider: "claude",
	}
	if _, errRegister := m.Register(context.Background(), authWithOverride); errRegister != nil {
		t.Fatalf("register override auth: %v", errRegister)
	}
	if _, errRegister := m.Register(context.Background(), authDefault); errRegister != nil {
		t.Fatalf("register default auth: %v", errRegister)
	}

	if got := m.maxRequestRetryForProviders([]string{"claude"}); got != 3 {
		t.Fatalf("maxRequestRetryForProviders() = %d, want 3 from auth without override", got)
	}
}

func TestManager_RequestRetryOverrideDoesNotUseUnrelatedProvider(t *testing.T) {
	m := NewManager(nil, nil, nil)
	m.SetRetryConfig(0, 0, 0)
	m.SetConfig(&internalconfig.Config{NoCooldownStatusCodes: []int{http.StatusInternalServerError}})

	claudeExecutor := &authFallbackExecutor{
		id: "claude",
		executeErrors: map[string]error{
			"claude-budget-target": &Error{HTTPStatus: http.StatusInternalServerError, Message: "boom"},
		},
	}
	geminiExecutor := &authFallbackExecutor{id: "gemini"}
	m.RegisterExecutor(claudeExecutor)
	m.RegisterExecutor(geminiExecutor)

	claudeAuth := &Auth{
		ID:       "claude-budget-target",
		Provider: "claude",
		Metadata: map[string]any{"type": "claude"},
	}
	geminiAuth := &Auth{
		ID:       "gemini-budget-unrelated",
		Provider: "gemini",
		Attributes: map[string]string{
			"api_key": "test-key",
		},
		Metadata: map[string]any{
			"type":          "gemini",
			"request_retry": float64(5),
		},
	}
	if _, errRegister := m.Register(context.Background(), claudeAuth); errRegister != nil {
		t.Fatalf("register claude auth: %v", errRegister)
	}
	if _, errRegister := m.Register(context.Background(), geminiAuth); errRegister != nil {
		t.Fatalf("register gemini auth: %v", errRegister)
	}
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(claudeAuth.ID, "claude", []*registry.ModelInfo{{ID: "test-model"}})
	reg.RegisterClient(geminiAuth.ID, "gemini", []*registry.ModelInfo{{ID: "test-model"}})
	t.Cleanup(func() {
		reg.UnregisterClient(claudeAuth.ID)
		reg.UnregisterClient(geminiAuth.ID)
	})

	if _, errExecute := m.Execute(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: "test-model"}, cliproxyexecutor.Options{}); errExecute == nil {
		t.Fatal("Execute() error = nil, want auth failure")
	}
	if got := claudeExecutor.ExecuteCalls(); len(got) != 1 {
		t.Fatalf("claude execute call count = %d, want 1", len(got))
	}
	if got := geminiExecutor.ExecuteCalls(); len(got) != 0 {
		t.Fatalf("gemini execute call count = %d, want 0", len(got))
	}
}

func TestManager_WithRequestRetryBudgetUsesBootstrapRetriesOnly(t *testing.T) {
	m := NewManager(nil, nil, nil)
	m.SetRetryConfig(0, 100*time.Millisecond, 0)

	ctx := m.WithRequestRetryBudget(context.Background(), 2)
	rebuilt := m.withRequestRetryBudget(ctx, []string{"claude"}, 0)
	budget := requestRetryBudgetFromContext(rebuilt)
	if budget == nil {
		t.Fatal("requestRetryBudgetFromContext() = nil, want budget")
	}
	if got := budget.remaining.Load(); got != 2 {
		t.Fatalf("remaining budget = %d, want 2", got)
	}
	if !ConsumeRequestRetryBudget(rebuilt) || !ConsumeRequestRetryBudget(rebuilt) {
		t.Fatal("expected two bootstrap retries to be available")
	}
	if ConsumeRequestRetryBudget(rebuilt) {
		t.Fatal("expected bootstrap retry budget to be exhausted")
	}
}

func TestManager_AvailableAuthsForRouteModelUsesOAuthModelAliasForCooldown(t *testing.T) {
	m := NewManager(nil, nil, nil)
	m.SetRetryConfig(3, 30*time.Second, 0)
	m.SetOAuthModelAlias(map[string][]internalconfig.OAuthModelAlias{
		"kimi": {
			{Name: "deepseek-v3.1", Alias: "pool-model"},
		},
	})

	routeModel := "pool-model"
	upstreamModel := "deepseek-v3.1"
	next := time.Now().Add(5 * time.Second)

	auth := &Auth{
		ID:       "auth-1",
		Provider: "kimi",
		ModelStates: map[string]*ModelState{
			upstreamModel: {
				Unavailable:    true,
				Status:         StatusError,
				NextRetryAfter: next,
				Quota: QuotaState{
					Exceeded:      true,
					Reason:        "quota",
					NextRecoverAt: next,
				},
			},
		},
	}
	if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("register auth: %v", errRegister)
	}

	_, errAvailable := m.compatibilitySelection(t.Context()).availableAuthsForRouteModelFiltered([]*Auth{auth}, "kimi", routeModel, cliproxyexecutor.Options{}, time.Now(), nil)
	if errAvailable == nil {
		t.Fatal("availableAuthsForRouteModel() error = nil, want cooldown error")
	}
	var cooldownErr *modelCooldownError
	if !errors.As(errAvailable, &cooldownErr) {
		t.Fatalf("availableAuthsForRouteModel() error = %T, want *modelCooldownError", errAvailable)
	}
	if cooldownErr.resetIn <= 0 {
		t.Fatalf("cooldown resetIn = %v, want > 0", cooldownErr.resetIn)
	}
}

func TestSetSelectionAttemptMetadata_DoesNotMutateCallerMetadata(t *testing.T) {
	originalMetadata := map[string]any{"email": "user@example.com"}
	opts := cliproxyexecutor.Options{Metadata: originalMetadata}

	updated := setSelectionAttemptMetadata(opts, 2)

	if _, exists := originalMetadata[cliproxyexecutor.SelectionAttemptMetadataKey]; exists {
		t.Fatal("expected original metadata to remain unchanged")
	}
	if got := updated.Metadata[cliproxyexecutor.SelectionAttemptMetadataKey]; got != 2 {
		t.Fatalf("selection_attempt = %v, want 2", got)
	}
	if got := updated.Metadata["email"]; got != "user@example.com" {
		t.Fatalf("email metadata = %v, want user@example.com", got)
	}
}

func TestAvailableAuthsForRouteModel_SortsSelectedPriorityDeterministically(t *testing.T) {
	m := NewManager(nil, &FillFirstSelector{}, nil)
	auths := []*Auth{
		{ID: "b-auth", Provider: "claude", Attributes: map[string]string{"priority": "10"}},
		{ID: "a-auth", Provider: "claude", Attributes: map[string]string{"priority": "10"}},
		{ID: "z-low", Provider: "claude", Attributes: map[string]string{"priority": "1"}},
	}

	available, err := m.compatibilitySelection(t.Context()).availableAuthsForRouteModelFiltered(auths, "claude", "", cliproxyexecutor.Options{}, time.Now(), nil)
	if err != nil {
		t.Fatalf("availableAuthsForRouteModel() error = %v", err)
	}
	if len(available) != 2 {
		t.Fatalf("availableAuthsForRouteModel() len = %d, want 2", len(available))
	}
	if available[0].ID != "a-auth" || available[1].ID != "b-auth" {
		t.Fatalf("availableAuthsForRouteModel() IDs = [%s %s], want [a-auth b-auth]", available[0].ID, available[1].ID)
	}
}

type credentialRetryLimitExecutor struct {
	id  string
	err error

	mu          sync.Mutex
	calls       int
	callAuthIDs []string
}

func (e *credentialRetryLimitExecutor) Identifier() string {
	return e.id
}

func (e *credentialRetryLimitExecutor) Execute(_ context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	e.recordCall(authIDForCall(auth))
	if e.err != nil {
		return cliproxyexecutor.Response{}, e.err
	}
	return cliproxyexecutor.Response{}, &Error{HTTPStatus: 500, Message: "boom"}
}

func (e *credentialRetryLimitExecutor) ExecuteStream(_ context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
	e.recordCall(authIDForCall(auth))
	if e.err != nil {
		return nil, e.err
	}
	return nil, &Error{HTTPStatus: 500, Message: "boom"}
}

func (e *credentialRetryLimitExecutor) Refresh(_ context.Context, auth *Auth) (*Auth, error) {
	return auth, nil
}

func (e *credentialRetryLimitExecutor) CountTokens(_ context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	e.recordCall(authIDForCall(auth))
	if e.err != nil {
		return cliproxyexecutor.Response{}, e.err
	}
	return cliproxyexecutor.Response{}, &Error{HTTPStatus: 500, Message: "boom"}
}

func (e *credentialRetryLimitExecutor) HttpRequest(context.Context, *Auth, *http.Request) (*http.Response, error) {
	return nil, nil
}

func authIDForCall(auth *Auth) string {
	if auth == nil {
		return ""
	}
	return auth.ID
}

func (e *credentialRetryLimitExecutor) recordCall(authID string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls++
	e.callAuthIDs = append(e.callAuthIDs, authID)
}

func (e *credentialRetryLimitExecutor) Calls() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.calls
}

func (e *credentialRetryLimitExecutor) CallAuthIDs() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.callAuthIDs...)
}

type authFallbackExecutor struct {
	id string

	mu                sync.Mutex
	executeCalls      []string
	countCalls        []string
	streamCalls       []string
	executeErrors     map[string]error
	countErrors       map[string]error
	streamFirstErrors map[string]error
}

type releaseThenFailExecutor struct {
	id     string
	ctrl   *cliproxyexecutor.RequestBodyReleaseController
	stream bool

	mu    sync.Mutex
	calls []string
}

type asyncReleaseStreamExecutor struct {
	id   string
	ctrl *cliproxyexecutor.RequestBodyReleaseController
}

type recordingBindSelector struct {
	mu           sync.Mutex
	originalLens []int
}

func (e *releaseThenFailExecutor) Identifier() string {
	return e.id
}

func (e *releaseThenFailExecutor) Execute(_ context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	e.mu.Lock()
	e.calls = append(e.calls, auth.ID)
	e.mu.Unlock()
	if e.ctrl != nil {
		e.ctrl.Release()
	}
	return cliproxyexecutor.Response{}, &Error{HTTPStatus: http.StatusInternalServerError, Message: "released failure"}
}

func (e *releaseThenFailExecutor) ExecuteStream(_ context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
	e.mu.Lock()
	e.calls = append(e.calls, auth.ID)
	e.mu.Unlock()
	if e.ctrl != nil {
		e.ctrl.Release()
	}
	ch := make(chan cliproxyexecutor.StreamChunk, 1)
	ch <- cliproxyexecutor.StreamChunk{Err: &Error{HTTPStatus: http.StatusInternalServerError, Message: "released stream failure"}}
	close(ch)
	return &cliproxyexecutor.StreamResult{Chunks: ch}, nil
}

func (e *releaseThenFailExecutor) Refresh(_ context.Context, auth *Auth) (*Auth, error) {
	return auth, nil
}

func (e *releaseThenFailExecutor) CountTokens(context.Context, *Auth, cliproxyexecutor.Request, cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	return cliproxyexecutor.Response{}, &Error{HTTPStatus: http.StatusNotImplemented, Message: "not implemented"}
}

func (e *releaseThenFailExecutor) HttpRequest(context.Context, *Auth, *http.Request) (*http.Response, error) {
	return nil, &Error{HTTPStatus: http.StatusNotImplemented, Message: "not implemented"}
}

func (e *releaseThenFailExecutor) Calls() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]string, len(e.calls))
	copy(out, e.calls)
	return out
}

func (e *asyncReleaseStreamExecutor) Identifier() string {
	return e.id
}

func (e *asyncReleaseStreamExecutor) Execute(context.Context, *Auth, cliproxyexecutor.Request, cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	return cliproxyexecutor.Response{}, &Error{HTTPStatus: http.StatusNotImplemented, Message: "not implemented"}
}

func (e *asyncReleaseStreamExecutor) ExecuteStream(_ context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
	ch := make(chan cliproxyexecutor.StreamChunk, 1)
	go func() {
		time.Sleep(10 * time.Millisecond)
		if e.ctrl != nil {
			e.ctrl.Release()
		}
		ch <- cliproxyexecutor.StreamChunk{Payload: []byte(auth.ID)}
		close(ch)
	}()
	return &cliproxyexecutor.StreamResult{Chunks: ch}, nil
}

func (e *asyncReleaseStreamExecutor) Refresh(_ context.Context, auth *Auth) (*Auth, error) {
	return auth, nil
}

func (e *asyncReleaseStreamExecutor) CountTokens(context.Context, *Auth, cliproxyexecutor.Request, cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	return cliproxyexecutor.Response{}, &Error{HTTPStatus: http.StatusNotImplemented, Message: "not implemented"}
}

func (e *asyncReleaseStreamExecutor) HttpRequest(context.Context, *Auth, *http.Request) (*http.Response, error) {
	return nil, &Error{HTTPStatus: http.StatusNotImplemented, Message: "not implemented"}
}

func (s *recordingBindSelector) Pick(_ context.Context, _ string, _ string, _ cliproxyexecutor.Options, auths []*Auth) (*Auth, error) {
	if len(auths) == 0 {
		return nil, fmt.Errorf("no auths")
	}
	return auths[0], nil
}

func (s *recordingBindSelector) BindSession(_ context.Context, _ string, _ string, opts cliproxyexecutor.Options, _ string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.originalLens = append(s.originalLens, len(opts.OriginalRequest))
}

func (s *recordingBindSelector) BoundOriginalRequestLengths() []int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]int(nil), s.originalLens...)
}

func (e *authFallbackExecutor) Identifier() string {
	return e.id
}

func (e *authFallbackExecutor) Execute(_ context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	e.mu.Lock()
	e.executeCalls = append(e.executeCalls, auth.ID)
	err := e.executeErrors[auth.ID]
	e.mu.Unlock()
	if err != nil {
		return cliproxyexecutor.Response{}, err
	}
	return cliproxyexecutor.Response{Payload: []byte(auth.ID)}, nil
}

func (e *authFallbackExecutor) ExecuteStream(_ context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
	e.mu.Lock()
	e.streamCalls = append(e.streamCalls, auth.ID)
	err := e.streamFirstErrors[auth.ID]
	e.mu.Unlock()

	ch := make(chan cliproxyexecutor.StreamChunk, 1)
	if err != nil {
		ch <- cliproxyexecutor.StreamChunk{Err: err}
		close(ch)
		return &cliproxyexecutor.StreamResult{Headers: http.Header{"X-Auth": {auth.ID}}, Chunks: ch}, nil
	}
	ch <- cliproxyexecutor.StreamChunk{Payload: []byte(auth.ID)}
	close(ch)
	return &cliproxyexecutor.StreamResult{Headers: http.Header{"X-Auth": {auth.ID}}, Chunks: ch}, nil
}

func (e *authFallbackExecutor) Refresh(_ context.Context, auth *Auth) (*Auth, error) {
	return auth, nil
}

func (e *authFallbackExecutor) CountTokens(_ context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	e.mu.Lock()
	e.countCalls = append(e.countCalls, auth.ID)
	err := e.countErrors[auth.ID]
	e.mu.Unlock()
	if err != nil {
		return cliproxyexecutor.Response{}, err
	}
	return cliproxyexecutor.Response{Payload: []byte(auth.ID)}, nil
}

func (e *authFallbackExecutor) HttpRequest(context.Context, *Auth, *http.Request) (*http.Response, error) {
	return nil, nil
}

type codexHTTPFallbackPayloadExecutor struct {
	mu            sync.Mutex
	calls         []string
	payloads      map[string][]byte
	executeErrors map[string]error
}

func (e *codexHTTPFallbackPayloadExecutor) Identifier() string {
	return "codex"
}

func (e *codexHTTPFallbackPayloadExecutor) Execute(_ context.Context, auth *Auth, req cliproxyexecutor.Request, _ cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	e.mu.Lock()
	e.calls = append(e.calls, auth.ID)
	if e.payloads == nil {
		e.payloads = make(map[string][]byte)
	}
	e.payloads[auth.ID] = append([]byte(nil), req.Payload...)
	err := e.executeErrors[auth.ID]
	e.mu.Unlock()
	if err != nil {
		return cliproxyexecutor.Response{}, err
	}
	return cliproxyexecutor.Response{Payload: []byte(auth.ID)}, nil
}

func (e *codexHTTPFallbackPayloadExecutor) ExecuteStream(context.Context, *Auth, cliproxyexecutor.Request, cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
	return nil, &Error{HTTPStatus: http.StatusNotImplemented, Message: "ExecuteStream not implemented"}
}

func (e *codexHTTPFallbackPayloadExecutor) Refresh(_ context.Context, auth *Auth) (*Auth, error) {
	return auth, nil
}

func (e *codexHTTPFallbackPayloadExecutor) CountTokens(context.Context, *Auth, cliproxyexecutor.Request, cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	return cliproxyexecutor.Response{}, &Error{HTTPStatus: http.StatusNotImplemented, Message: "CountTokens not implemented"}
}

func (e *codexHTTPFallbackPayloadExecutor) HttpRequest(context.Context, *Auth, *http.Request) (*http.Response, error) {
	return nil, &Error{HTTPStatus: http.StatusNotImplemented, Message: "HttpRequest not implemented"}
}

func (e *codexHTTPFallbackPayloadExecutor) Calls() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]string, len(e.calls))
	copy(out, e.calls)
	return out
}

func (e *codexHTTPFallbackPayloadExecutor) PayloadFor(authID string) []byte {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]byte(nil), e.payloads[authID]...)
}

func (e *authFallbackExecutor) ExecuteCalls() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]string, len(e.executeCalls))
	copy(out, e.executeCalls)
	return out
}

func (e *authFallbackExecutor) CountCalls() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]string, len(e.countCalls))
	copy(out, e.countCalls)
	return out
}

func (e *authFallbackExecutor) StreamCalls() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]string, len(e.streamCalls))
	copy(out, e.streamCalls)
	return out
}

type retryAfterStatusError struct {
	status     int
	message    string
	retryAfter time.Duration
}

func (e *retryAfterStatusError) Error() string {
	if e == nil {
		return ""
	}
	return e.message
}

func (e *retryAfterStatusError) StatusCode() int {
	if e == nil {
		return 0
	}
	return e.status
}

func (e *retryAfterStatusError) RetryAfter() *time.Duration {
	if e == nil {
		return nil
	}
	d := e.retryAfter
	return &d
}

func TestWrapStreamResultPreservesPostBootstrapRetryAfter(t *testing.T) {
	manager := NewManager(nil, &RoundRobinSelector{}, nil)
	auth := &Auth{ID: "xai-stream-retry-after", Provider: "xai", Status: StatusActive}
	if _, err := manager.Register(context.Background(), auth); err != nil {
		t.Fatalf("Register() error = %v", err)
	}

	retryAfter := 24 * time.Hour
	remaining := make(chan cliproxyexecutor.StreamChunk, 1)
	remaining <- cliproxyexecutor.StreamChunk{Err: &retryAfterStatusError{
		status:     http.StatusTooManyRequests,
		message:    "free usage exhausted",
		retryAfter: retryAfter,
	}}
	close(remaining)
	result := manager.wrapStreamResult(&streamAttempt{
		ctx:         context.Background(),
		resultCtx:   context.Background(),
		auth:        auth,
		provider:    "xai",
		routeModel:  "grok-4.5",
		resultModel: "grok-4.5",
	}, nil, nil, remaining, OAuthModelAliasResult{}, nil)
	for range result.Chunks {
	}

	updated, ok := manager.GetByID(auth.ID)
	if !ok || updated.NextRetryAfter.IsZero() {
		t.Fatalf("updated auth = %#v", updated)
	}
	remainingCooldown := time.Until(updated.NextRetryAfter)
	if remainingCooldown < retryAfter-time.Minute || remainingCooldown > retryAfter+time.Minute {
		t.Fatalf("remaining cooldown = %v, want about %v", remainingCooldown, retryAfter)
	}
}

func newCredentialRetryLimitTestManager(t *testing.T, maxRetryCredentials int) (*Manager, *credentialRetryLimitExecutor) {
	return newCredentialRetryLimitTestManagerWithAuthCount(t, maxRetryCredentials, 2)
}

func newCredentialRetryLimitTestManagerWithAuthCount(t *testing.T, maxRetryCredentials int, authCount int) (*Manager, *credentialRetryLimitExecutor) {
	t.Helper()
	if authCount <= 0 {
		authCount = 1
	}

	m := NewManager(nil, nil, nil)
	m.SetRetryConfig(0, 0, maxRetryCredentials)

	executor := &credentialRetryLimitExecutor{id: "claude"}
	m.RegisterExecutor(executor)

	// Auth selection requires that the global model registry knows each credential supports the model.
	reg := registry.GetGlobalRegistry()
	baseID := uuid.NewString()
	authIDs := make([]string, 0, authCount)
	for i := 0; i < authCount; i++ {
		authID := fmt.Sprintf("%s-auth-%d", baseID, i+1)
		authIDs = append(authIDs, authID)
		reg.RegisterClient(authID, "claude", []*registry.ModelInfo{{ID: "test-model"}})
	}
	t.Cleanup(func() {
		for _, authID := range authIDs {
			reg.UnregisterClient(authID)
		}
	})

	for _, authID := range authIDs {
		if _, errRegister := m.Register(context.Background(), &Auth{ID: authID, Provider: "claude"}); errRegister != nil {
			t.Fatalf("register %s: %v", authID, errRegister)
		}
	}

	return m, executor
}

func TestManager_MaxRetryCredentials_LimitsCrossCredentialRetries(t *testing.T) {
	request := cliproxyexecutor.Request{Model: "test-model"}
	testCases := []struct {
		name   string
		invoke func(*Manager) error
	}{
		{
			name: "execute",
			invoke: func(m *Manager) error {
				_, errExecute := m.Execute(context.Background(), []string{"claude"}, request, cliproxyexecutor.Options{})
				return errExecute
			},
		},
		{
			name: "execute_count",
			invoke: func(m *Manager) error {
				_, errExecute := m.ExecuteCount(context.Background(), []string{"claude"}, request, cliproxyexecutor.Options{})
				return errExecute
			},
		},
		{
			name: "execute_stream",
			invoke: func(m *Manager) error {
				_, errExecute := m.ExecuteStream(context.Background(), []string{"claude"}, request, cliproxyexecutor.Options{})
				return errExecute
			},
		},
	}

	for _, tc := range testCases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			limitedManager, limitedExecutor := newCredentialRetryLimitTestManager(t, 1)
			if errInvoke := tc.invoke(limitedManager); errInvoke == nil {
				t.Fatalf("expected error for limited retry execution")
			}
			if calls := limitedExecutor.Calls(); calls != 1 {
				t.Fatalf("expected 1 call with max-retry-credentials=1, got %d", calls)
			}

			unlimitedManager, unlimitedExecutor := newCredentialRetryLimitTestManager(t, 0)
			if errInvoke := tc.invoke(unlimitedManager); errInvoke == nil {
				t.Fatalf("expected error for unlimited retry execution")
			}
			if calls := unlimitedExecutor.Calls(); calls != 2 {
				t.Fatalf("expected 2 calls with max-retry-credentials=0, got %d", calls)
			}
		})
	}
}

func TestManager_MaxRetryCredentialsZeroKeepsTryingAllAvailableCredentials(t *testing.T) {
	request := cliproxyexecutor.Request{Model: "test-model"}
	manager, executor := newCredentialRetryLimitTestManagerWithAuthCount(t, 0, 6)

	if _, errExecute := manager.Execute(context.Background(), []string{"claude"}, request, cliproxyexecutor.Options{}); errExecute == nil {
		t.Fatalf("expected error for unlimited retry execution")
	}
	if calls := executor.Calls(); calls != 6 {
		t.Fatalf("expected 6 calls with max-retry-credentials=0, got %d", calls)
	}
}

func TestManager_ImageGenerationUserBadRequestStopsRetry(t *testing.T) {
	request := cliproxyexecutor.Request{Model: "test-model"}
	testCases := []struct {
		name    string
		message string
	}{
		{
			name:    "invalid_value",
			message: `{"error":{"message":"Invalid size '887x1774'. Width and height must both be divisible by 16.","type":"image_generation_user_error","param":"size","code":"invalid_value"}}`,
		},
		{
			name:    "moderation_blocked",
			message: `{"error":{"message":"Your request was rejected by the safety system.","type":"image_generation_user_error","param":null,"code":"moderation_blocked"}}`,
		},
	}

	for _, tc := range testCases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			invocations := []struct {
				name   string
				invoke func(*Manager) error
			}{
				{
					name: "execute",
					invoke: func(manager *Manager) error {
						_, err := manager.Execute(context.Background(), []string{"claude"}, request, cliproxyexecutor.Options{})
						return err
					},
				},
				{
					name: "execute_count",
					invoke: func(manager *Manager) error {
						_, err := manager.ExecuteCount(context.Background(), []string{"claude"}, request, cliproxyexecutor.Options{})
						return err
					},
				},
				{
					name: "execute_stream",
					invoke: func(manager *Manager) error {
						_, err := manager.ExecuteStream(context.Background(), []string{"claude"}, request, cliproxyexecutor.Options{})
						return err
					},
				},
			}
			for _, invocation := range invocations {
				invocation := invocation
				t.Run(invocation.name, func(t *testing.T) {
					manager, executor := newCredentialRetryLimitTestManagerWithAuthCount(t, 0, 2)
					manager.SetRetryConfig(2, 0, 0)
					executor.err = &Error{HTTPStatus: http.StatusBadRequest, Message: tc.message}

					if errInvoke := invocation.invoke(manager); errInvoke == nil {
						t.Fatalf("%s error = nil, want image generation user error", invocation.name)
					}
					if calls := executor.Calls(); calls != 1 {
						t.Fatalf("%s calls = %d, want 1 without credential or request retry", invocation.name, calls)
					}
				})
			}
		})
	}
}

func TestManager_CustomNonRetryableErrorRulesStopRetry(t *testing.T) {
	request := cliproxyexecutor.Request{Model: "test-model"}
	testCases := []struct {
		name    string
		rules   []internalconfig.NonRetryableErrorRule
		message string
	}{
		{
			name: "type_and_code",
			rules: []internalconfig.NonRetryableErrorRule{{
				StatusCode: http.StatusBadRequest,
				Type:       "custom_user_error",
				Code:       "blocked_by_policy",
			}},
			message: `{"error":{"message":"blocked","type":"custom_user_error","code":"blocked_by_policy"}}`,
		},
		{
			name: "message_contains",
			rules: []internalconfig.NonRetryableErrorRule{{
				StatusCode:      http.StatusBadRequest,
				MessageContains: "stable client failure",
			}},
			message: `{"error":{"message":"Stable client failure: bad image settings","type":"other_error","code":"bad_input"}}`,
		},
	}
	for _, tc := range testCases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			manager, executor := newCredentialRetryLimitTestManagerWithAuthCount(t, 0, 2)
			manager.SetRetryConfig(2, 0, 0)
			manager.SetConfig(&internalconfig.Config{NonRetryableErrors: tc.rules})
			executor.err = &Error{HTTPStatus: http.StatusBadRequest, Message: tc.message}

			_, errExecute := manager.Execute(context.Background(), []string{"claude"}, request, cliproxyexecutor.Options{})
			if errExecute == nil {
				t.Fatalf("Execute() error = nil, want configured non-retryable error")
			}
			if calls := executor.Calls(); calls != 1 {
				t.Fatalf("execute calls = %d, want 1 without credential or request retry", calls)
			}
		})
	}
}

func TestManager_EmptyNonRetryableErrorRulesDisablesDefaultImageRules(t *testing.T) {
	request := cliproxyexecutor.Request{Model: "test-model"}
	manager, executor := newCredentialRetryLimitTestManagerWithAuthCount(t, 0, 2)
	manager.SetRetryConfig(0, 0, 0)
	manager.SetConfig(&internalconfig.Config{NonRetryableErrors: []internalconfig.NonRetryableErrorRule{}})
	executor.err = &Error{
		HTTPStatus: http.StatusBadRequest,
		Message:    `{"error":{"message":"Invalid size","type":"image_generation_user_error","code":"invalid_value"}}`,
	}

	_, errExecute := manager.Execute(context.Background(), []string{"claude"}, request, cliproxyexecutor.Options{})
	if errExecute == nil {
		t.Fatalf("Execute() error = nil, want image generation user error")
	}
	if calls := executor.Calls(); calls != 2 {
		t.Fatalf("execute calls = %d, want 2 when default image rules are disabled", calls)
	}
}

func TestManager_PriorityMaxRetryCredentialsFallsThroughToLowerPriority(t *testing.T) {
	request := cliproxyexecutor.Request{Model: "test-model"}
	manager := NewManager(nil, nil, nil)
	manager.SetRetryConfig(0, 0, 0)
	highPriorityLimit := 2
	manager.SetConfig(&internalconfig.Config{
		Routing: internalconfig.RoutingConfig{
			PriorityOverrides: []internalconfig.RoutingPriorityOverride{
				{Priority: 0, MaxRetryCredentials: &highPriorityLimit},
			},
		},
	})

	executor := &credentialRetryLimitExecutor{id: "claude"}
	manager.RegisterExecutor(executor)

	reg := registry.GetGlobalRegistry()
	baseID := uuid.NewString()
	auths := []*Auth{
		{ID: baseID + "-high-1", Provider: "claude", Attributes: map[string]string{"priority": "0"}},
		{ID: baseID + "-high-2", Provider: "claude", Attributes: map[string]string{"priority": "0"}},
		{ID: baseID + "-high-3", Provider: "claude", Attributes: map[string]string{"priority": "0"}},
		{ID: baseID + "-low-1", Provider: "claude", Attributes: map[string]string{"priority": "-1"}},
		{ID: baseID + "-low-2", Provider: "claude", Attributes: map[string]string{"priority": "-1"}},
	}
	for _, auth := range auths {
		reg.RegisterClient(auth.ID, "claude", []*registry.ModelInfo{{ID: "test-model"}})
		if _, errRegister := manager.Register(context.Background(), auth); errRegister != nil {
			t.Fatalf("register %s: %v", auth.ID, errRegister)
		}
	}
	t.Cleanup(func() {
		for _, auth := range auths {
			reg.UnregisterClient(auth.ID)
		}
	})

	if _, errExecute := manager.Execute(context.Background(), []string{"claude"}, request, cliproxyexecutor.Options{}); errExecute == nil {
		t.Fatalf("expected error for retry limit execution")
	}

	callIDs := executor.CallAuthIDs()
	if len(callIDs) != 4 {
		t.Fatalf("call auth IDs = %v, want 4 calls", callIDs)
	}
	highCalls := 0
	lowCalls := 0
	for _, authID := range callIDs {
		switch {
		case strings.Contains(authID, "-high-"):
			highCalls++
		case strings.Contains(authID, "-low-"):
			lowCalls++
		}
	}
	if highCalls != 2 || lowCalls != 2 {
		t.Fatalf("call auth IDs = %v, want 2 high-priority and 2 low-priority calls", callIDs)
	}
}

func TestManager_StrictSessionAffinityDoesNotTryAnotherAuthAfterFailure(t *testing.T) {
	failover := false
	selector := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{
		Fallback: &RoundRobinSelector{},
		TTL:      time.Minute,
		Failover: &failover,
	})
	t.Cleanup(selector.Stop)
	m := NewManager(nil, selector, nil)
	m.SetConfig(&internalconfig.Config{
		Routing: internalconfig.RoutingConfig{
			SessionAffinity:         true,
			SessionAffinityFailover: &failover,
		},
	})
	m.SetRetryConfig(0, 0, 0)

	executor := &authFallbackExecutor{
		id:            "claude",
		executeErrors: map[string]error{"auth-a": &Error{HTTPStatus: http.StatusInternalServerError, Message: "boom"}},
	}
	m.RegisterExecutor(executor)

	reg := registry.GetGlobalRegistry()
	for _, authID := range []string{"auth-a", "auth-b"} {
		reg.RegisterClient(authID, "claude", []*registry.ModelInfo{{ID: "test-model"}})
		if _, errRegister := m.Register(context.Background(), &Auth{ID: authID, Provider: "claude"}); errRegister != nil {
			t.Fatalf("register %s: %v", authID, errRegister)
		}
	}
	t.Cleanup(func() {
		reg.UnregisterClient("auth-a")
		reg.UnregisterClient("auth-b")
	})

	payload := []byte(`{"metadata":{"user_id":"user_xxx_account__session_manager-strict"}}`)
	_, errExecute := m.Execute(context.Background(), []string{"claude"}, cliproxyexecutor.Request{
		Model:   "test-model",
		Payload: payload,
	}, cliproxyexecutor.Options{OriginalRequest: payload})
	if errExecute == nil {
		t.Fatalf("Execute() error = nil, want auth-a failure")
	}

	executor.mu.Lock()
	defer executor.mu.Unlock()
	if len(executor.executeCalls) != 1 {
		t.Fatalf("execute calls = %v, want only auth-a", executor.executeCalls)
	}
	if executor.executeCalls[0] != "auth-a" {
		t.Fatalf("first execute auth = %q, want auth-a", executor.executeCalls[0])
	}
}

func TestManager_ModelSupportBadRequest_FallsBackAndSuspendsAuth(t *testing.T) {
	m := NewManager(nil, nil, nil)
	executor := &authFallbackExecutor{
		id: "claude",
		executeErrors: map[string]error{
			"aa-bad-auth": &Error{
				HTTPStatus: http.StatusBadRequest,
				Message:    "invalid_request_error: The requested model is not supported.",
			},
		},
	}
	m.RegisterExecutor(executor)

	model := "claude-opus-4-6"
	badAuth := &Auth{ID: "aa-bad-auth", Provider: "claude"}
	goodAuth := &Auth{ID: "bb-good-auth", Provider: "claude"}

	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(badAuth.ID, "claude", []*registry.ModelInfo{{ID: model}})
	reg.RegisterClient(goodAuth.ID, "claude", []*registry.ModelInfo{{ID: model}})
	t.Cleanup(func() {
		reg.UnregisterClient(badAuth.ID)
		reg.UnregisterClient(goodAuth.ID)
	})

	if _, errRegister := m.Register(context.Background(), badAuth); errRegister != nil {
		t.Fatalf("register bad auth: %v", errRegister)
	}
	if _, errRegister := m.Register(context.Background(), goodAuth); errRegister != nil {
		t.Fatalf("register good auth: %v", errRegister)
	}

	request := cliproxyexecutor.Request{Model: model}
	for i := 0; i < 2; i++ {
		resp, errExecute := m.Execute(context.Background(), []string{"claude"}, request, cliproxyexecutor.Options{})
		if errExecute != nil {
			t.Fatalf("execute %d error = %v, want success", i, errExecute)
		}
		if string(resp.Payload) != goodAuth.ID {
			t.Fatalf("execute %d payload = %q, want %q", i, string(resp.Payload), goodAuth.ID)
		}
	}

	got := executor.ExecuteCalls()
	want := []string{badAuth.ID, goodAuth.ID, goodAuth.ID}
	if len(got) != len(want) {
		t.Fatalf("execute calls = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("execute call %d auth = %q, want %q", i, got[i], want[i])
		}
	}

	updatedBad, ok := m.GetByID(badAuth.ID)
	if !ok || updatedBad == nil {
		t.Fatalf("expected bad auth to remain registered")
	}
	state := updatedBad.ModelStates[model]
	if state == nil {
		t.Fatalf("expected model state for %q", model)
	}
	if !state.Unavailable {
		t.Fatalf("expected bad auth model state to be unavailable")
	}
	if state.NextRetryAfter.IsZero() {
		t.Fatalf("expected bad auth model state cooldown to be set")
	}
}

func TestManagerExecuteStream_ModelSupportBadRequestFallsBackAndSuspendsAuth(t *testing.T) {
	m := NewManager(nil, nil, nil)
	executor := &authFallbackExecutor{
		id: "claude",
		streamFirstErrors: map[string]error{
			"aa-bad-auth": &Error{
				HTTPStatus: http.StatusBadRequest,
				Message:    "invalid_request_error: The requested model is not supported.",
			},
		},
	}
	m.RegisterExecutor(executor)

	model := "claude-opus-4-6"
	badAuth := &Auth{ID: "aa-bad-auth", Provider: "claude"}
	goodAuth := &Auth{ID: "bb-good-auth", Provider: "claude"}

	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(badAuth.ID, "claude", []*registry.ModelInfo{{ID: model}})
	reg.RegisterClient(goodAuth.ID, "claude", []*registry.ModelInfo{{ID: model}})
	t.Cleanup(func() {
		reg.UnregisterClient(badAuth.ID)
		reg.UnregisterClient(goodAuth.ID)
	})

	if _, errRegister := m.Register(context.Background(), badAuth); errRegister != nil {
		t.Fatalf("register bad auth: %v", errRegister)
	}
	if _, errRegister := m.Register(context.Background(), goodAuth); errRegister != nil {
		t.Fatalf("register good auth: %v", errRegister)
	}

	request := cliproxyexecutor.Request{Model: model}
	for i := 0; i < 2; i++ {
		streamResult, errExecute := m.ExecuteStream(context.Background(), []string{"claude"}, request, cliproxyexecutor.Options{})
		if errExecute != nil {
			t.Fatalf("execute stream %d error = %v, want success", i, errExecute)
		}
		var payload []byte
		for chunk := range streamResult.Chunks {
			if chunk.Err != nil {
				t.Fatalf("execute stream %d chunk error = %v, want success", i, chunk.Err)
			}
			payload = append(payload, chunk.Payload...)
		}
		if string(payload) != goodAuth.ID {
			t.Fatalf("execute stream %d payload = %q, want %q", i, string(payload), goodAuth.ID)
		}
	}

	got := executor.StreamCalls()
	want := []string{badAuth.ID, goodAuth.ID, goodAuth.ID}
	if len(got) != len(want) {
		t.Fatalf("stream calls = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("stream call %d auth = %q, want %q", i, got[i], want[i])
		}
	}

	updatedBad, ok := m.GetByID(badAuth.ID)
	if !ok || updatedBad == nil {
		t.Fatalf("expected bad auth to remain registered")
	}
	state := updatedBad.ModelStates[model]
	if state == nil {
		t.Fatalf("expected model state for %q", model)
	}
	if !state.Unavailable {
		t.Fatalf("expected bad auth model state to be unavailable")
	}
	if state.NextRetryAfter.IsZero() {
		t.Fatalf("expected bad auth model state cooldown to be set")
	}
}

func TestManagerExecute_RandomRetryDropsToLowerPriority(t *testing.T) {
	m := NewManager(nil, &RandomSelector{}, nil)
	m.SetRetryConfig(1, 0, 1)

	executor := &authFallbackExecutor{
		id: "claude",
		executeErrors: map[string]error{
			"high-a": &Error{HTTPStatus: http.StatusTooManyRequests, Message: "high-a exhausted"},
			"high-b": &Error{HTTPStatus: http.StatusTooManyRequests, Message: "high-b exhausted"},
		},
	}
	m.RegisterExecutor(executor)

	auths := []*Auth{
		{ID: "high-a", Provider: "claude", Attributes: map[string]string{"priority": "10"}},
		{ID: "high-b", Provider: "claude", Attributes: map[string]string{"priority": "10"}},
		{ID: "low", Provider: "claude", Attributes: map[string]string{"priority": "0"}},
	}
	for _, auth := range auths {
		if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
			t.Fatalf("register auth %q: %v", auth.ID, errRegister)
		}
	}

	resp, errExecute := m.Execute(context.Background(), []string{"claude"}, cliproxyexecutor.Request{}, cliproxyexecutor.Options{})
	if errExecute != nil {
		t.Fatalf("Execute() error = %v", errExecute)
	}
	if string(resp.Payload) != "low" {
		t.Fatalf("Execute() payload = %q, want %q", string(resp.Payload), "low")
	}

	got := executor.ExecuteCalls()
	if len(got) != 2 {
		t.Fatalf("execute calls = %v, want exactly 2 calls", got)
	}
	if got[0] == "low" {
		t.Fatalf("first execute call = %q, want a highest-priority auth", got[0])
	}
	if got[1] != "low" {
		t.Fatalf("second execute call = %q, want %q", got[1], "low")
	}
}

func TestManagerExecute_RequestRetryDropsPriorityForBuiltInSelectors(t *testing.T) {
	selectors := map[string]Selector{
		"round_robin": &RoundRobinSelector{},
		"fill_first":  &FillFirstSelector{},
		"random":      &RandomSelector{rnd: rand.New(rand.NewPCG(1, 2))},
	}

	for name, selector := range selectors {
		t.Run(name, func(t *testing.T) {
			m := NewManager(nil, selector, nil)
			m.SetRetryConfig(1, 0, 2)
			m.SetConfig(&internalconfig.Config{NoCooldownStatusCodes: []int{http.StatusInternalServerError}})

			executor := &authFallbackExecutor{
				id: "claude",
				executeErrors: map[string]error{
					"high-a": &Error{HTTPStatus: http.StatusInternalServerError, Message: "high-a failed"},
					"high-b": &Error{HTTPStatus: http.StatusInternalServerError, Message: "high-b failed"},
				},
			}
			m.RegisterExecutor(executor)

			auths := []*Auth{
				{ID: "high-a", Provider: "claude", Attributes: map[string]string{"priority": "10"}},
				{ID: "high-b", Provider: "claude", Attributes: map[string]string{"priority": "10"}},
				{ID: "low", Provider: "claude", Attributes: map[string]string{"priority": "0"}},
			}
			for _, auth := range auths {
				if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
					t.Fatalf("register auth %q: %v", auth.ID, errRegister)
				}
			}

			resp, errExecute := m.Execute(context.Background(), []string{"claude"}, cliproxyexecutor.Request{}, cliproxyexecutor.Options{})
			if errExecute != nil {
				t.Fatalf("Execute() error = %v", errExecute)
			}
			if string(resp.Payload) != "low" {
				t.Fatalf("Execute() payload = %q, want low", string(resp.Payload))
			}

			got := executor.ExecuteCalls()
			if len(got) != 3 {
				t.Fatalf("execute calls = %v, want 3", got)
			}
			if got[0] == "low" || got[1] == "low" {
				t.Fatalf("first request round should stay in highest priority, calls = %v", got)
			}
			if got[2] != "low" {
				t.Fatalf("second request round call = %q, want low", got[2])
			}
		})
	}
}

func TestManagerRequestRetryZeroFallsBackWhenHigherPriorityUnavailableWithinRound(t *testing.T) {
	selectors := map[string]Selector{
		"round_robin": &RoundRobinSelector{},
		"fill_first":  &FillFirstSelector{},
		"random":      &RandomSelector{rnd: rand.New(rand.NewPCG(3, 4))},
	}
	modes := []struct {
		name   string
		invoke func(*Manager) error
		calls  func(*authFallbackExecutor) []string
	}{
		{
			name: "execute",
			invoke: func(m *Manager) error {
				_, errExecute := m.Execute(context.Background(), []string{"claude"}, cliproxyexecutor.Request{}, cliproxyexecutor.Options{})
				return errExecute
			},
			calls: func(e *authFallbackExecutor) []string { return e.ExecuteCalls() },
		},
		{
			name: "count",
			invoke: func(m *Manager) error {
				_, errExecute := m.ExecuteCount(context.Background(), []string{"claude"}, cliproxyexecutor.Request{}, cliproxyexecutor.Options{})
				return errExecute
			},
			calls: func(e *authFallbackExecutor) []string { return e.CountCalls() },
		},
		{
			name: "stream",
			invoke: func(m *Manager) error {
				result, errExecute := m.ExecuteStream(context.Background(), []string{"claude"}, cliproxyexecutor.Request{}, cliproxyexecutor.Options{})
				if errExecute != nil {
					return errExecute
				}
				for chunk := range result.Chunks {
					if chunk.Err != nil {
						return chunk.Err
					}
				}
				return nil
			},
			calls: func(e *authFallbackExecutor) []string { return e.StreamCalls() },
		},
	}

	for selectorName, selector := range selectors {
		selector := selector
		for _, mode := range modes {
			mode := mode
			t.Run(selectorName+"/"+mode.name, func(t *testing.T) {
				m := NewManager(nil, selector, nil)
				m.SetRetryConfig(0, 0, 0)
				m.SetConfig(&internalconfig.Config{NoCooldownStatusCodes: []int{http.StatusInternalServerError}})

				errByAuth := map[string]error{
					"high-a": &Error{HTTPStatus: http.StatusInternalServerError, Message: "high-a failed"},
					"high-b": &Error{HTTPStatus: http.StatusInternalServerError, Message: "high-b failed"},
					"low":    &Error{HTTPStatus: http.StatusInternalServerError, Message: "low failed"},
				}
				executor := &authFallbackExecutor{
					id:                "claude",
					executeErrors:     errByAuth,
					countErrors:       errByAuth,
					streamFirstErrors: errByAuth,
				}
				m.RegisterExecutor(executor)

				auths := []*Auth{
					{ID: "high-a", Provider: "claude", Attributes: map[string]string{"priority": "10"}},
					{ID: "high-b", Provider: "claude", Attributes: map[string]string{"priority": "10"}},
					{ID: "low", Provider: "claude", Attributes: map[string]string{"priority": "0"}},
				}
				for _, auth := range auths {
					if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
						t.Fatalf("register auth %q: %v", auth.ID, errRegister)
					}
				}

				if errInvoke := mode.invoke(m); errInvoke == nil {
					t.Fatal("Execute path returned nil error, want retry exhaustion failure")
				}
				got := mode.calls(executor)
				if len(got) != 3 {
					t.Fatalf("calls = %v, want high priority credentials followed by low priority credential", got)
				}
				if got[0] == "low" || got[1] == "low" || got[2] != "low" {
					t.Fatalf("calls = %v, want low priority only after higher priority is unavailable", got)
				}
			})
		}
	}
}

func TestManagerExecute_FallsBackWhenHigherPriorityCooling(t *testing.T) {
	m := NewManager(nil, &RoundRobinSelector{}, nil)
	m.SetRetryConfig(1, 100*time.Millisecond, 1)

	executor := &authFallbackExecutor{id: "claude"}
	m.RegisterExecutor(executor)

	next := time.Now().Add(20 * time.Millisecond)
	auths := []*Auth{
		{
			ID:         "high",
			Provider:   "claude",
			Attributes: map[string]string{"priority": "10"},
			ModelStates: map[string]*ModelState{
				"test-model": {
					Status:         StatusError,
					Unavailable:    true,
					NextRetryAfter: next,
				},
			},
		},
		{ID: "low", Provider: "claude", Attributes: map[string]string{"priority": "0"}},
	}
	reg := registry.GetGlobalRegistry()
	for _, auth := range auths {
		reg.RegisterClient(auth.ID, "claude", []*registry.ModelInfo{{ID: "test-model"}})
		if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
			t.Fatalf("register auth %q: %v", auth.ID, errRegister)
		}
	}
	t.Cleanup(func() {
		for _, auth := range auths {
			reg.UnregisterClient(auth.ID)
		}
	})

	resp, errExecute := m.Execute(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: "test-model"}, cliproxyexecutor.Options{})
	if errExecute != nil {
		t.Fatalf("Execute() error = %v", errExecute)
	}
	if string(resp.Payload) != "low" {
		t.Fatalf("Execute() payload = %q, want low", string(resp.Payload))
	}
	if got := executor.ExecuteCalls(); len(got) != 1 || got[0] != "low" {
		t.Fatalf("execute calls = %v, want [low]", got)
	}
}

func TestManagerFallsBackAfterSameRoundFailureWhenHigherPriorityCooling(t *testing.T) {
	modes := []struct {
		name   string
		invoke func(*Manager) (string, error)
		calls  func(*authFallbackExecutor) []string
	}{
		{
			name: "execute",
			invoke: func(m *Manager) (string, error) {
				resp, errExecute := m.Execute(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: "test-model"}, cliproxyexecutor.Options{})
				return string(resp.Payload), errExecute
			},
			calls: func(e *authFallbackExecutor) []string { return e.ExecuteCalls() },
		},
		{
			name: "count",
			invoke: func(m *Manager) (string, error) {
				resp, errExecute := m.ExecuteCount(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: "test-model"}, cliproxyexecutor.Options{})
				return string(resp.Payload), errExecute
			},
			calls: func(e *authFallbackExecutor) []string { return e.CountCalls() },
		},
		{
			name: "stream",
			invoke: func(m *Manager) (string, error) {
				result, errExecute := m.ExecuteStream(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: "test-model"}, cliproxyexecutor.Options{})
				if errExecute != nil {
					return "", errExecute
				}
				var payload []byte
				for chunk := range result.Chunks {
					if chunk.Err != nil {
						return "", chunk.Err
					}
					payload = append(payload, chunk.Payload...)
				}
				return string(payload), nil
			},
			calls: func(e *authFallbackExecutor) []string { return e.StreamCalls() },
		},
	}

	for _, mode := range modes {
		mode := mode
		t.Run(mode.name, func(t *testing.T) {
			m := NewManager(nil, &RoundRobinSelector{}, nil)
			m.SetRetryConfig(1, 100*time.Millisecond, 2)
			m.SetConfig(&internalconfig.Config{NoCooldownStatusCodes: []int{http.StatusInternalServerError}})

			baseID := uuid.NewString()
			highFailID := baseID + "-high-fail"
			highCoolID := baseID + "-high-cool"
			lowID := baseID + "-low"
			errByAuth := map[string]error{
				highFailID: &Error{HTTPStatus: http.StatusInternalServerError, Message: "high failed"},
			}
			executor := &authFallbackExecutor{
				id:                "claude",
				executeErrors:     errByAuth,
				countErrors:       errByAuth,
				streamFirstErrors: errByAuth,
			}
			m.RegisterExecutor(executor)

			next := time.Now().Add(20 * time.Millisecond)
			auths := []*Auth{
				{ID: highFailID, Provider: "claude", Attributes: map[string]string{"priority": "10"}},
				{
					ID:         highCoolID,
					Provider:   "claude",
					Attributes: map[string]string{"priority": "10"},
					ModelStates: map[string]*ModelState{
						"test-model": {
							Status:         StatusError,
							Unavailable:    true,
							NextRetryAfter: next,
						},
					},
				},
				{ID: lowID, Provider: "claude", Attributes: map[string]string{"priority": "0"}},
			}
			reg := registry.GetGlobalRegistry()
			for _, auth := range auths {
				reg.RegisterClient(auth.ID, "claude", []*registry.ModelInfo{{ID: "test-model"}})
				if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
					t.Fatalf("register auth %q: %v", auth.ID, errRegister)
				}
			}
			t.Cleanup(func() {
				for _, auth := range auths {
					reg.UnregisterClient(auth.ID)
				}
			})

			payload, errExecute := mode.invoke(m)
			if errExecute != nil {
				t.Fatalf("Execute path error = %v", errExecute)
			}
			if payload != lowID {
				t.Fatalf("payload = %q, want %q", payload, lowID)
			}
			if got := mode.calls(executor); len(got) != 2 || got[0] != highFailID || got[1] != lowID {
				t.Fatalf("calls = %v, want [%s %s]", got, highFailID, lowID)
			}
		})
	}
}

func TestManagerExecute_WaitsForMultipleCooldownsInSameRoundWithoutResettingCredentials(t *testing.T) {
	m := NewManager(nil, &RoundRobinSelector{}, nil)
	m.SetRetryConfig(0, 200*time.Millisecond, 3)
	m.SetConfig(&internalconfig.Config{NoCooldownStatusCodes: []int{http.StatusInternalServerError}})

	baseID := uuid.NewString()
	failID := baseID + "-high-fail"
	coolOneID := baseID + "-high-cool-1"
	coolTwoID := baseID + "-high-cool-2"
	errByAuth := map[string]error{
		failID:    &Error{HTTPStatus: http.StatusInternalServerError, Message: "first failed"},
		coolOneID: &Error{HTTPStatus: http.StatusInternalServerError, Message: "second failed"},
	}
	executor := &authFallbackExecutor{
		id:            "claude",
		executeErrors: errByAuth,
	}
	m.RegisterExecutor(executor)

	now := time.Now()
	auths := []*Auth{
		{ID: failID, Provider: "claude", Attributes: map[string]string{"priority": "10"}},
		{
			ID:         coolOneID,
			Provider:   "claude",
			Attributes: map[string]string{"priority": "10"},
			ModelStates: map[string]*ModelState{
				"test-model": {
					Status:         StatusError,
					Unavailable:    true,
					NextRetryAfter: now.Add(20 * time.Millisecond),
				},
			},
		},
		{
			ID:         coolTwoID,
			Provider:   "claude",
			Attributes: map[string]string{"priority": "10"},
			ModelStates: map[string]*ModelState{
				"test-model": {
					Status:         StatusError,
					Unavailable:    true,
					NextRetryAfter: now.Add(60 * time.Millisecond),
				},
			},
		},
	}
	reg := registry.GetGlobalRegistry()
	for _, auth := range auths {
		reg.RegisterClient(auth.ID, "claude", []*registry.ModelInfo{{ID: "test-model"}})
		if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
			t.Fatalf("register auth %q: %v", auth.ID, errRegister)
		}
	}
	t.Cleanup(func() {
		for _, auth := range auths {
			reg.UnregisterClient(auth.ID)
		}
	})

	resp, errExecute := m.Execute(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: "test-model"}, cliproxyexecutor.Options{})
	if errExecute != nil {
		t.Fatalf("Execute() error = %v", errExecute)
	}
	if string(resp.Payload) != coolTwoID {
		t.Fatalf("Execute() payload = %q, want %q", string(resp.Payload), coolTwoID)
	}
	if got := executor.ExecuteCalls(); len(got) != 3 || got[0] != failID || got[1] != coolOneID || got[2] != coolTwoID {
		t.Fatalf("execute calls = %v, want [%s %s %s]", got, failID, coolOneID, coolTwoID)
	}
}

func TestManagerExecuteStream_RequestRetryDropsPriorityAfterBootstrapFailureAtCredentialLimit(t *testing.T) {
	m := NewManager(nil, &RoundRobinSelector{}, nil)
	m.SetRetryConfig(1, 0, 1)
	m.SetConfig(&internalconfig.Config{NoCooldownStatusCodes: []int{http.StatusInternalServerError}})

	baseID := uuid.NewString()
	highID := baseID + "-high"
	lowID := baseID + "-low"
	executor := &authFallbackExecutor{
		id:                "claude",
		streamFirstErrors: map[string]error{highID: &Error{HTTPStatus: http.StatusInternalServerError, Message: "bootstrap failed"}},
	}
	m.RegisterExecutor(executor)

	auths := []*Auth{
		{ID: highID, Provider: "claude", Attributes: map[string]string{"priority": "10"}},
		{ID: lowID, Provider: "claude", Attributes: map[string]string{"priority": "0"}},
	}
	reg := registry.GetGlobalRegistry()
	for _, auth := range auths {
		reg.RegisterClient(auth.ID, "claude", []*registry.ModelInfo{{ID: "test-model"}})
		if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
			t.Fatalf("register auth %q: %v", auth.ID, errRegister)
		}
	}
	t.Cleanup(func() {
		for _, auth := range auths {
			reg.UnregisterClient(auth.ID)
		}
	})

	result, errExecute := m.ExecuteStream(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: "test-model"}, cliproxyexecutor.Options{})
	if errExecute != nil {
		t.Fatalf("ExecuteStream() error = %v", errExecute)
	}
	var payload []byte
	for chunk := range result.Chunks {
		if chunk.Err != nil {
			t.Fatalf("stream chunk error = %v", chunk.Err)
		}
		payload = append(payload, chunk.Payload...)
	}
	if string(payload) != lowID {
		t.Fatalf("stream payload = %q, want %q", string(payload), lowID)
	}
	if got := executor.StreamCalls(); len(got) != 2 || got[0] != highID || got[1] != lowID {
		t.Fatalf("stream calls = %v, want [%s %s]", got, highID, lowID)
	}
}

func TestManagerExecute_FinalCooldownReturnsAuthUnavailable(t *testing.T) {
	m := NewManager(nil, &RoundRobinSelector{}, nil)
	m.SetRetryConfig(0, 0, 1)

	executor := &authFallbackExecutor{id: "claude"}
	m.RegisterExecutor(executor)

	auth := &Auth{
		ID:         "cooling",
		Provider:   "claude",
		Attributes: map[string]string{"priority": "10"},
		ModelStates: map[string]*ModelState{
			"test-model": {
				Status:         StatusError,
				Unavailable:    true,
				NextRetryAfter: time.Now().Add(time.Minute),
			},
		},
	}
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(auth.ID, "claude", []*registry.ModelInfo{{ID: "test-model"}})
	t.Cleanup(func() {
		reg.UnregisterClient(auth.ID)
	})
	if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("register auth: %v", errRegister)
	}

	_, errExecute := m.Execute(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: "test-model"}, cliproxyexecutor.Options{})
	if errExecute == nil {
		t.Fatal("Execute() error = nil, want auth_unavailable")
	}
	var authErr *Error
	if !errors.As(errExecute, &authErr) || authErr.Code != "auth_unavailable" {
		t.Fatalf("Execute() error = %T %[1]v, want auth_unavailable", errExecute)
	}
	var cooldownErr *modelCooldownError
	if errors.As(errExecute, &cooldownErr) {
		t.Fatalf("Execute() returned model cooldown directly: %v", errExecute)
	}
	if got := executor.ExecuteCalls(); len(got) != 0 {
		t.Fatalf("execute calls = %v, want none", got)
	}
}

func TestManagerExecute_SessionAffinityCodexWebsocketPrefersReadyWebsocketAuth(t *testing.T) {
	failover := true
	selector := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{
		Fallback: &RoundRobinSelector{},
		TTL:      time.Minute,
		Failover: &failover,
	})
	t.Cleanup(selector.Stop)
	m := NewManager(nil, selector, nil)
	m.SetConfig(&internalconfig.Config{
		Routing: internalconfig.RoutingConfig{
			SessionAffinity:         true,
			SessionAffinityFailover: &failover,
		},
	})

	executor := &authFallbackExecutor{id: "codex"}
	m.RegisterExecutor(executor)

	baseID := uuid.NewString()
	httpID := baseID + "-http"
	wsID := baseID + "-ws"
	auths := []*Auth{
		{ID: httpID, Provider: "codex", Attributes: map[string]string{"priority": "10"}},
		{ID: wsID, Provider: "codex", Attributes: map[string]string{"priority": "0", "websockets": "true"}},
	}
	reg := registry.GetGlobalRegistry()
	for _, auth := range auths {
		reg.RegisterClient(auth.ID, "codex", []*registry.ModelInfo{{ID: "test-model"}})
		if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
			t.Fatalf("register auth %q: %v", auth.ID, errRegister)
		}
	}
	t.Cleanup(func() {
		for _, auth := range auths {
			reg.UnregisterClient(auth.ID)
		}
	})

	ctx := cliproxyexecutor.WithDownstreamWebsocket(context.Background())
	opts := cliproxyexecutor.Options{OriginalRequest: []byte(`{"metadata":{"user_id":"user_xxx_account__session_` + uuid.NewString() + `"}}`)}
	resp, errExecute := m.Execute(ctx, []string{"codex"}, cliproxyexecutor.Request{Model: "test-model"}, opts)
	if errExecute != nil {
		t.Fatalf("Execute() error = %v", errExecute)
	}
	if string(resp.Payload) != wsID {
		t.Fatalf("Execute() payload = %q, want websocket auth %q", string(resp.Payload), wsID)
	}
	if got := executor.ExecuteCalls(); len(got) != 1 || got[0] != wsID {
		t.Fatalf("execute calls = %v, want [%s]", got, wsID)
	}
}

func TestManagerExecute_SessionAffinityCodexWebsocketFallsBackWhenHigherPriorityCooling(t *testing.T) {
	failover := true
	selector := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{
		Fallback: &RoundRobinSelector{},
		TTL:      time.Minute,
		Failover: &failover,
	})
	t.Cleanup(selector.Stop)
	m := NewManager(nil, selector, nil)
	m.SetConfig(&internalconfig.Config{
		Routing: internalconfig.RoutingConfig{
			SessionAffinity:         true,
			SessionAffinityFailover: &failover,
		},
	})

	executor := &authFallbackExecutor{id: "codex"}
	m.RegisterExecutor(executor)

	baseID := uuid.NewString()
	wsCoolingID := baseID + "-ws-cooling"
	wsReadyID := baseID + "-ws-ready"
	next := time.Now().Add(time.Minute)
	auths := []*Auth{
		{
			ID:         wsCoolingID,
			Provider:   "codex",
			Attributes: map[string]string{"priority": "10", "websockets": "true"},
			ModelStates: map[string]*ModelState{
				"test-model": {
					Status:         StatusError,
					Unavailable:    true,
					NextRetryAfter: next,
					Quota:          QuotaState{Exceeded: true},
				},
			},
		},
		{ID: wsReadyID, Provider: "codex", Attributes: map[string]string{"priority": "0", "websockets": "true"}},
	}
	reg := registry.GetGlobalRegistry()
	for _, auth := range auths {
		reg.RegisterClient(auth.ID, "codex", []*registry.ModelInfo{{ID: "test-model"}})
		if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
			t.Fatalf("register auth %q: %v", auth.ID, errRegister)
		}
	}
	t.Cleanup(func() {
		for _, auth := range auths {
			reg.UnregisterClient(auth.ID)
		}
	})

	ctx := cliproxyexecutor.WithDownstreamWebsocket(context.Background())
	opts := cliproxyexecutor.Options{OriginalRequest: []byte(`{"metadata":{"user_id":"user_xxx_account__session_` + uuid.NewString() + `"}}`)}
	resp, errExecute := m.Execute(ctx, []string{"codex"}, cliproxyexecutor.Request{Model: "test-model"}, opts)
	if errExecute != nil {
		t.Fatalf("Execute() error = %v", errExecute)
	}
	if string(resp.Payload) != wsReadyID {
		t.Fatalf("Execute() payload = %q, want %q", string(resp.Payload), wsReadyID)
	}
	if got := executor.ExecuteCalls(); len(got) != 1 || got[0] != wsReadyID {
		t.Fatalf("execute calls = %v, want [%s]", got, wsReadyID)
	}
}

func TestManagerExecute_CodexWebsocketFallsBackToHTTPAfterWebsocketTried(t *testing.T) {
	selector := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{
		Fallback: &RoundRobinSelector{},
		TTL:      time.Minute,
	})
	t.Cleanup(selector.Stop)
	m := NewManager(nil, selector, nil)
	m.SetConfig(&internalconfig.Config{NoCooldownStatusCodes: []int{http.StatusInternalServerError}})

	baseID := uuid.NewString()
	wsID := baseID + "-ws"
	httpID := baseID + "-http"
	executor := &codexHTTPFallbackPayloadExecutor{
		executeErrors: map[string]error{wsID: &Error{HTTPStatus: http.StatusInternalServerError, Message: "websocket failed"}},
	}
	m.RegisterExecutor(executor)

	auths := []*Auth{
		{ID: wsID, Provider: "codex", Attributes: map[string]string{"priority": "10", "websockets": "true"}},
		{ID: httpID, Provider: "codex", Attributes: map[string]string{"priority": "10"}},
	}
	reg := registry.GetGlobalRegistry()
	for _, auth := range auths {
		reg.RegisterClient(auth.ID, "codex", []*registry.ModelInfo{{ID: "test-model"}})
		if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
			t.Fatalf("register auth %q: %v", auth.ID, errRegister)
		}
	}
	t.Cleanup(func() {
		for _, auth := range auths {
			reg.UnregisterClient(auth.ID)
		}
	})

	ctx := cliproxyexecutor.WithDownstreamWebsocket(context.Background())
	req := cliproxyexecutor.Request{
		Model:   "test-model",
		Payload: []byte(`{"model":"test-model","generate":true,"messages":[]}`),
	}
	resp, errExecute := m.Execute(ctx, []string{"codex"}, req, cliproxyexecutor.Options{})
	if errExecute != nil {
		t.Fatalf("Execute() error = %v", errExecute)
	}
	if string(resp.Payload) != httpID {
		t.Fatalf("Execute() payload = %q, want HTTP auth %q", string(resp.Payload), httpID)
	}
	if got := executor.Calls(); len(got) != 2 || got[0] != wsID || got[1] != httpID {
		t.Fatalf("execute calls = %v, want [%s %s]", got, wsID, httpID)
	}
	if payload := string(executor.PayloadFor(httpID)); strings.Contains(payload, `"generate"`) {
		t.Fatalf("HTTP fallback payload still contains generate: %s", payload)
	}
}

func TestManagerExecute_SessionAffinityBindsSuccessfulAuthAfterFailover(t *testing.T) {
	failover := true
	selector := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{
		Fallback: &RoundRobinSelector{},
		TTL:      time.Minute,
		Failover: &failover,
	})
	t.Cleanup(selector.Stop)
	m := NewManager(nil, selector, nil)
	m.SetConfig(&internalconfig.Config{
		NoCooldownStatusCodes: []int{http.StatusInternalServerError},
		Routing: internalconfig.RoutingConfig{
			SessionAffinity:         true,
			SessionAffinityFailover: &failover,
		},
	})
	m.SetRetryConfig(0, 0, 2)

	executor := &authFallbackExecutor{
		id:            "claude",
		executeErrors: map[string]error{"auth-a": &Error{HTTPStatus: http.StatusInternalServerError, Message: "boom"}},
	}
	m.RegisterExecutor(executor)

	auths := []*Auth{
		{ID: "auth-a", Provider: "claude"},
		{ID: "auth-b", Provider: "claude"},
	}
	reg := registry.GetGlobalRegistry()
	for _, auth := range auths {
		reg.RegisterClient(auth.ID, "claude", []*registry.ModelInfo{{ID: "test-model"}})
		if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
			t.Fatalf("register auth %q: %v", auth.ID, errRegister)
		}
	}
	t.Cleanup(func() {
		for _, auth := range auths {
			reg.UnregisterClient(auth.ID)
		}
	})

	opts := cliproxyexecutor.Options{OriginalRequest: []byte(`{"metadata":{"user_id":"user_xxx_account__session_success-rebind"}}`)}
	req := cliproxyexecutor.Request{Model: "test-model"}
	resp, errExecute := m.Execute(context.Background(), []string{"claude"}, req, opts)
	if errExecute != nil {
		t.Fatalf("first Execute() error = %v", errExecute)
	}
	if string(resp.Payload) != "auth-b" {
		t.Fatalf("first Execute() payload = %q, want auth-b", string(resp.Payload))
	}

	resp, errExecute = m.Execute(context.Background(), []string{"claude"}, req, opts)
	if errExecute != nil {
		t.Fatalf("second Execute() error = %v", errExecute)
	}
	if string(resp.Payload) != "auth-b" {
		t.Fatalf("second Execute() payload = %q, want auth-b", string(resp.Payload))
	}
	if got := executor.ExecuteCalls(); len(got) != 3 || got[0] != "auth-a" || got[1] != "auth-b" || got[2] != "auth-b" {
		t.Fatalf("execute calls = %v, want [auth-a auth-b auth-b]", got)
	}
}

func TestManagerExecute_SessionAffinityUsesPriorityStrategyOverride(t *testing.T) {
	failover := true
	selector := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{
		Fallback: &RoundRobinSelector{},
		TTL:      time.Minute,
		Failover: &failover,
	})
	t.Cleanup(selector.Stop)
	m := NewManager(nil, selector, nil)
	m.SetConfig(&internalconfig.Config{
		Routing: internalconfig.RoutingConfig{
			SessionAffinity:         true,
			SessionAffinityFailover: &failover,
			PriorityOverrides: []internalconfig.RoutingPriorityOverride{
				{Priority: 0, Strategy: "fill-first"},
			},
		},
	})
	m.SetRetryConfig(0, 0, 0)

	executor := &authFallbackExecutor{id: "claude"}
	m.RegisterExecutor(executor)

	baseID := uuid.NewString()
	authA := baseID + "-a"
	authB := baseID + "-b"
	auths := []*Auth{
		{ID: authA, Provider: "claude", Attributes: map[string]string{"priority": "0"}},
		{ID: authB, Provider: "claude", Attributes: map[string]string{"priority": "0"}},
	}
	reg := registry.GetGlobalRegistry()
	for _, auth := range auths {
		reg.RegisterClient(auth.ID, "claude", []*registry.ModelInfo{{ID: "test-model"}})
		if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
			t.Fatalf("register auth %q: %v", auth.ID, errRegister)
		}
	}
	t.Cleanup(func() {
		for _, auth := range auths {
			reg.UnregisterClient(auth.ID)
		}
	})

	req := cliproxyexecutor.Request{Model: "test-model"}
	for index, sessionID := range []string{"user_xxx_account__priority_override_a", "user_xxx_account__priority_override_b"} {
		payload := []byte(fmt.Sprintf(`{"metadata":{"user_id":%q}}`, sessionID))
		resp, errExecute := m.Execute(context.Background(), []string{"claude"}, req, cliproxyexecutor.Options{OriginalRequest: payload})
		if errExecute != nil {
			t.Fatalf("Execute() #%d error = %v", index, errExecute)
		}
		if string(resp.Payload) != authA {
			t.Fatalf("Execute() #%d payload = %q, want %s", index, string(resp.Payload), authA)
		}
	}

	if calls := executor.ExecuteCalls(); len(calls) != 2 || calls[0] != authA || calls[1] != authA {
		t.Fatalf("execute calls = %v, want [%s %s]", calls, authA, authA)
	}
}

func TestManagerExecuteCount_SessionAffinityBindsSuccessfulAuthAfterFailover(t *testing.T) {
	failover := true
	selector := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{
		Fallback: &RoundRobinSelector{},
		TTL:      time.Minute,
		Failover: &failover,
	})
	t.Cleanup(selector.Stop)
	m := NewManager(nil, selector, nil)
	m.SetConfig(&internalconfig.Config{
		NoCooldownStatusCodes: []int{http.StatusInternalServerError},
		Routing: internalconfig.RoutingConfig{
			SessionAffinity:         true,
			SessionAffinityFailover: &failover,
		},
	})
	m.SetRetryConfig(0, 0, 2)

	baseID := uuid.NewString()
	authA := baseID + "-auth-a"
	authB := baseID + "-auth-b"
	executor := &authFallbackExecutor{
		id:          "claude",
		countErrors: map[string]error{authA: &Error{HTTPStatus: http.StatusInternalServerError, Message: "boom"}},
	}
	m.RegisterExecutor(executor)

	auths := []*Auth{
		{ID: authA, Provider: "claude"},
		{ID: authB, Provider: "claude"},
	}
	reg := registry.GetGlobalRegistry()
	for _, auth := range auths {
		reg.RegisterClient(auth.ID, "claude", []*registry.ModelInfo{{ID: "test-model"}})
		if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
			t.Fatalf("register auth %q: %v", auth.ID, errRegister)
		}
	}
	t.Cleanup(func() {
		for _, auth := range auths {
			reg.UnregisterClient(auth.ID)
		}
	})

	opts := cliproxyexecutor.Options{OriginalRequest: []byte(`{"metadata":{"user_id":"user_xxx_account__session_` + uuid.NewString() + `"}}`)}
	req := cliproxyexecutor.Request{Model: "test-model"}
	resp, errExecute := m.ExecuteCount(context.Background(), []string{"claude"}, req, opts)
	if errExecute != nil {
		t.Fatalf("first ExecuteCount() error = %v", errExecute)
	}
	if string(resp.Payload) != authB {
		t.Fatalf("first ExecuteCount() payload = %q, want %q", string(resp.Payload), authB)
	}

	resp, errExecute = m.ExecuteCount(context.Background(), []string{"claude"}, req, opts)
	if errExecute != nil {
		t.Fatalf("second ExecuteCount() error = %v", errExecute)
	}
	if string(resp.Payload) != authB {
		t.Fatalf("second ExecuteCount() payload = %q, want %q", string(resp.Payload), authB)
	}
	if got := executor.CountCalls(); len(got) != 3 || got[0] != authA || got[1] != authB || got[2] != authB {
		t.Fatalf("count calls = %v, want [%s %s %s]", got, authA, authB, authB)
	}
}

func TestManagerExecuteCount_StrictSessionAffinityDoesNotEnterNextRequestRound(t *testing.T) {
	failover := false
	selector := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{
		Fallback: &RoundRobinSelector{},
		TTL:      time.Minute,
		Failover: &failover,
	})
	t.Cleanup(selector.Stop)
	m := NewManager(nil, selector, nil)
	m.SetConfig(&internalconfig.Config{
		NoCooldownStatusCodes: []int{http.StatusInternalServerError},
		Routing: internalconfig.RoutingConfig{
			SessionAffinity:         true,
			SessionAffinityFailover: &failover,
		},
	})
	m.SetRetryConfig(1, 0, 1)

	authID := "auth-strict-count-" + uuid.NewString()
	executor := &authFallbackExecutor{
		id:          "claude",
		countErrors: map[string]error{authID: &Error{HTTPStatus: http.StatusInternalServerError, Message: "boom"}},
	}
	m.RegisterExecutor(executor)

	auth := &Auth{ID: authID, Provider: "claude"}
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(auth.ID, "claude", []*registry.ModelInfo{{ID: "test-model"}})
	t.Cleanup(func() { reg.UnregisterClient(auth.ID) })
	if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("register auth: %v", errRegister)
	}

	opts := cliproxyexecutor.Options{OriginalRequest: []byte(`{"metadata":{"user_id":"user_xxx_account__session_` + uuid.NewString() + `"}}`)}
	_, errExecute := m.ExecuteCount(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: "test-model"}, opts)
	if errExecute == nil {
		t.Fatal("ExecuteCount() error = nil, want strict session auth failure")
	}
	if got := executor.CountCalls(); len(got) != 1 {
		t.Fatalf("count calls = %v, want one call without request-round retry", got)
	}
}

func TestManagerExecuteStream_SessionAffinityBindsSuccessfulAuthAfterFailover(t *testing.T) {
	failover := true
	selector := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{
		Fallback: &RoundRobinSelector{},
		TTL:      time.Minute,
		Failover: &failover,
	})
	t.Cleanup(selector.Stop)
	m := NewManager(nil, selector, nil)
	m.SetConfig(&internalconfig.Config{
		NoCooldownStatusCodes: []int{http.StatusInternalServerError},
		Routing: internalconfig.RoutingConfig{
			SessionAffinity:         true,
			SessionAffinityFailover: &failover,
		},
	})
	m.SetRetryConfig(0, 0, 2)

	baseID := uuid.NewString()
	authA := baseID + "-auth-a"
	authB := baseID + "-auth-b"
	executor := &authFallbackExecutor{
		id:                "claude",
		streamFirstErrors: map[string]error{authA: &Error{HTTPStatus: http.StatusInternalServerError, Message: "boom"}},
	}
	m.RegisterExecutor(executor)

	auths := []*Auth{
		{ID: authA, Provider: "claude"},
		{ID: authB, Provider: "claude"},
	}
	reg := registry.GetGlobalRegistry()
	for _, auth := range auths {
		reg.RegisterClient(auth.ID, "claude", []*registry.ModelInfo{{ID: "test-model"}})
		if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
			t.Fatalf("register auth %q: %v", auth.ID, errRegister)
		}
	}
	t.Cleanup(func() {
		for _, auth := range auths {
			reg.UnregisterClient(auth.ID)
		}
	})

	drain := func(result *cliproxyexecutor.StreamResult) (string, error) {
		var payload []byte
		for chunk := range result.Chunks {
			if chunk.Err != nil {
				return "", chunk.Err
			}
			payload = append(payload, chunk.Payload...)
		}
		return string(payload), nil
	}

	opts := cliproxyexecutor.Options{OriginalRequest: []byte(`{"metadata":{"user_id":"user_xxx_account__session_` + uuid.NewString() + `"}}`)}
	req := cliproxyexecutor.Request{Model: "test-model"}
	result, errExecute := m.ExecuteStream(context.Background(), []string{"claude"}, req, opts)
	if errExecute != nil {
		t.Fatalf("first ExecuteStream() error = %v", errExecute)
	}
	payload, errDrain := drain(result)
	if errDrain != nil {
		t.Fatalf("first stream error = %v", errDrain)
	}
	if payload != authB {
		t.Fatalf("first ExecuteStream() payload = %q, want %q", payload, authB)
	}

	result, errExecute = m.ExecuteStream(context.Background(), []string{"claude"}, req, opts)
	if errExecute != nil {
		t.Fatalf("second ExecuteStream() error = %v", errExecute)
	}
	payload, errDrain = drain(result)
	if errDrain != nil {
		t.Fatalf("second stream error = %v", errDrain)
	}
	if payload != authB {
		t.Fatalf("second ExecuteStream() payload = %q, want %q", payload, authB)
	}
	if got := executor.StreamCalls(); len(got) != 3 || got[0] != authA || got[1] != authB || got[2] != authB {
		t.Fatalf("stream calls = %v, want [%s %s %s]", got, authA, authB, authB)
	}
}

func TestManagerExecute_RandomRetryDoesNotDropPriorityWhenAuthHasNoExecutableModels(t *testing.T) {
	m := NewManager(nil, &RandomSelector{rnd: rand.New(rand.NewPCG(1, 1))}, nil)
	m.SetRetryConfig(0, 0, 2)
	m.SetOAuthModelAlias(map[string][]internalconfig.OAuthModelAlias{
		"claude": {
			{Name: "upstream-model", Alias: "route-model"},
		},
	})

	executor := &authFallbackExecutor{id: "claude"}
	m.RegisterExecutor(executor)

	blockedUntil := time.Now().Add(5 * time.Minute)
	auths := []*Auth{
		{
			ID:       "high-empty",
			Provider: "claude",
			Attributes: map[string]string{
				"priority": "10",
			},
			ModelStates: map[string]*ModelState{
				"upstream-model": {
					Unavailable:    true,
					Status:         StatusError,
					NextRetryAfter: blockedUntil,
				},
			},
		},
		{
			ID:       "high-good",
			Provider: "claude",
			Attributes: map[string]string{
				"priority": "10",
			},
		},
		{
			ID:       "low",
			Provider: "claude",
			Attributes: map[string]string{
				"priority": "0",
			},
		},
	}
	reg := registry.GetGlobalRegistry()
	for _, auth := range auths {
		if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
			t.Fatalf("register auth %q: %v", auth.ID, errRegister)
		}
		reg.RegisterClient(auth.ID, "claude", []*registry.ModelInfo{{ID: "upstream-model"}})
	}
	t.Cleanup(func() {
		for _, auth := range auths {
			reg.UnregisterClient(auth.ID)
		}
	})

	resp, errExecute := m.Execute(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: "route-model"}, cliproxyexecutor.Options{})
	if errExecute != nil {
		t.Fatalf("Execute() error = %v", errExecute)
	}
	if string(resp.Payload) != "high-good" {
		t.Fatalf("Execute() payload = %q, want %q", string(resp.Payload), "high-good")
	}

	got := executor.ExecuteCalls()
	want := []string{"high-good"}
	if len(got) != len(want) {
		t.Fatalf("execute calls = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("execute call %d = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestManager_MarkResult_RespectsAuthDisableCoolingOverride(t *testing.T) {
	prev := quotaCooldownDisabled.Load()
	quotaCooldownDisabled.Store(false)
	t.Cleanup(func() { quotaCooldownDisabled.Store(prev) })

	m := NewManager(nil, nil, nil)

	auth := &Auth{
		ID:       "auth-1",
		Provider: "claude",
		Metadata: map[string]any{
			"disable_cooling": true,
		},
	}
	if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("register auth: %v", errRegister)
	}

	model := "test-model"
	m.MarkResult(context.Background(), Result{
		AuthID:   "auth-1",
		Provider: "claude",
		Model:    model,
		Success:  false,
		Error:    &Error{HTTPStatus: 500, Message: "boom"},
	})

	updated, ok := m.GetByID("auth-1")
	if !ok || updated == nil {
		t.Fatalf("expected auth to be present")
	}
	state := updated.ModelStates[model]
	if state == nil {
		t.Fatalf("expected model state to be present")
	}
	if !state.NextRetryAfter.IsZero() {
		t.Fatalf("expected NextRetryAfter to be zero when disable_cooling=true, got %v", state.NextRetryAfter)
	}
}

func TestManager_MarkResult_RespectsAuthDisableCoolingOverride_On403(t *testing.T) {
	prev := quotaCooldownDisabled.Load()
	quotaCooldownDisabled.Store(false)
	t.Cleanup(func() { quotaCooldownDisabled.Store(prev) })

	m := NewManager(nil, nil, nil)

	auth := &Auth{
		ID:       "auth-403",
		Provider: "claude",
		Metadata: map[string]any{
			"disable_cooling": true,
		},
	}
	if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("register auth: %v", errRegister)
	}

	model := "test-model-403"
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(auth.ID, "claude", []*registry.ModelInfo{{ID: model}})
	t.Cleanup(func() { reg.UnregisterClient(auth.ID) })

	m.MarkResult(context.Background(), Result{
		AuthID:   auth.ID,
		Provider: "claude",
		Model:    model,
		Success:  false,
		Error:    &Error{HTTPStatus: http.StatusForbidden, Message: "forbidden"},
	})

	updated, ok := m.GetByID(auth.ID)
	if !ok || updated == nil {
		t.Fatalf("expected auth to be present")
	}
	state := updated.ModelStates[model]
	if state == nil {
		t.Fatalf("expected model state to be present")
	}
	if !state.NextRetryAfter.IsZero() {
		t.Fatalf("expected NextRetryAfter to be zero when disable_cooling=true, got %v", state.NextRetryAfter)
	}

	if count := reg.GetModelCount(model); count <= 0 {
		t.Fatalf("expected model count > 0 when disable_cooling=true, got %d", count)
	}
}

func TestManager_MarkResult_NoCooldownStatusCodeSkipsModelCooldown(t *testing.T) {
	prev := quotaCooldownDisabled.Load()
	quotaCooldownDisabled.Store(false)
	t.Cleanup(func() { quotaCooldownDisabled.Store(prev) })

	m := NewManager(nil, nil, nil)
	m.SetConfig(&internalconfig.Config{NoCooldownStatusCodes: []int{http.StatusUnauthorized}})

	auth := &Auth{
		ID:       "auth-no-cooldown-401",
		Provider: "claude",
	}
	if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("register auth: %v", errRegister)
	}

	model := "test-model-no-cooldown-401"
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(auth.ID, "claude", []*registry.ModelInfo{{ID: model}})
	t.Cleanup(func() { reg.UnregisterClient(auth.ID) })

	m.MarkResult(context.Background(), Result{
		AuthID:   auth.ID,
		Provider: "claude",
		Model:    model,
		Success:  false,
		Error:    &Error{HTTPStatus: http.StatusUnauthorized, Message: "unauthorized"},
	})

	updated, ok := m.GetByID(auth.ID)
	if !ok || updated == nil {
		t.Fatalf("expected auth to be present")
	}
	if updated.Unavailable {
		t.Fatal("expected auth to remain available")
	}
	state := updated.ModelStates[model]
	if state == nil {
		t.Fatalf("expected model state to be present")
	}
	if state.Unavailable {
		t.Fatal("expected model state to remain available")
	}
	if !state.NextRetryAfter.IsZero() {
		t.Fatalf("expected NextRetryAfter to be zero, got %v", state.NextRetryAfter)
	}
	if state.Quota.Exceeded {
		t.Fatalf("expected quota state to remain clear, got %#v", state.Quota)
	}
	if state.LastError == nil {
		t.Fatal("expected LastError to be recorded")
	}
	if count := reg.GetModelCount(model); count <= 0 {
		t.Fatalf("expected model count > 0 when cooldown is skipped, got %d", count)
	}
}

func TestManager_MarkResult_MessageTooBigDoesNotCooldownModel(t *testing.T) {
	prev := quotaCooldownDisabled.Load()
	quotaCooldownDisabled.Store(false)
	t.Cleanup(func() { quotaCooldownDisabled.Store(prev) })

	m := NewManager(nil, nil, nil)
	auth := &Auth{
		ID:       "auth-message-too-big",
		Provider: "codex",
	}
	if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("register auth: %v", errRegister)
	}

	model := "gpt-test-message-too-big"
	m.MarkResult(context.Background(), Result{
		AuthID:   auth.ID,
		Provider: "codex",
		Model:    model,
		Success:  false,
		Error:    &Error{HTTPStatus: http.StatusRequestEntityTooLarge, Message: "message too big"},
	})

	updated, ok := m.GetByID(auth.ID)
	if !ok || updated == nil {
		t.Fatal("expected auth to be present")
	}
	if updated.Unavailable {
		t.Fatal("expected auth to remain available")
	}
	state := updated.ModelStates[model]
	if state == nil {
		t.Fatal("expected model state to be present")
	}
	if !state.NextRetryAfter.IsZero() {
		t.Fatalf("expected NextRetryAfter to be zero, got %v", state.NextRetryAfter)
	}
	blocked, _, _ := isAuthBlockedForModel(updated, model, time.Now())
	if blocked {
		t.Fatal("expected model to remain immediately selectable")
	}
}

func TestManager_MarkResult_FixedErrorCooldownScopesAuth(t *testing.T) {
	prev := quotaCooldownDisabled.Load()
	quotaCooldownDisabled.Store(false)
	t.Cleanup(func() { quotaCooldownDisabled.Store(prev) })

	m := NewManager(nil, nil, nil)
	m.SetConfig(&internalconfig.Config{FixedErrorCooldowns: []internalconfig.FixedErrorCooldownRule{
		{
			StatusCode:      http.StatusUnauthorized,
			MessageContains: "authentication token has been invalidated",
			CooldownSeconds: 7200,
			Scope:           "auth",
		},
	}})
	auth := &Auth{
		ID:       "auth-fixed-error-auth-scope",
		Provider: "codex",
	}
	if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("register auth: %v", errRegister)
	}

	m.MarkResult(context.Background(), Result{
		AuthID:   auth.ID,
		Provider: "codex",
		Model:    "gpt-5-codex",
		Success:  false,
		Error: &Error{
			Message:    `{"error":{"message":"Your authentication token has been invalidated."}}`,
			HTTPStatus: http.StatusUnauthorized,
		},
	})

	updated, ok := m.GetByID(auth.ID)
	if !ok || updated == nil {
		t.Fatal("updated auth missing")
	}
	if updated.CooldownScope != cooldownScopeAuth {
		t.Fatalf("cooldown scope = %q, want %q", updated.CooldownScope, cooldownScopeAuth)
	}
	if updated.NextRetryAfter.IsZero() {
		t.Fatal("expected auth next retry time")
	}
	remaining := time.Until(updated.NextRetryAfter)
	if remaining < 7190*time.Second || remaining > 7210*time.Second {
		t.Fatalf("auth cooldown remaining = %s, want about 2h", remaining)
	}
	blocked, _, _ := isAuthBlockedForModel(updated, "other-model", time.Now())
	if !blocked {
		t.Fatal("expected auth-wide cooldown to block other model")
	}
	state := updated.ModelStates["gpt-5-codex"]
	if state == nil {
		t.Fatal("expected current model state")
	}
	if state.Unavailable {
		t.Fatal("expected auth-scoped fixed cooldown not to mark only the current model unavailable")
	}
}

func TestManager_MarkResult_FixedErrorCooldownMatchesMessageWithoutStatusCode(t *testing.T) {
	prev := quotaCooldownDisabled.Load()
	quotaCooldownDisabled.Store(false)
	t.Cleanup(func() { quotaCooldownDisabled.Store(prev) })

	m := NewManager(nil, nil, nil)
	m.SetConfig(&internalconfig.Config{FixedErrorCooldowns: []internalconfig.FixedErrorCooldownRule{
		{
			MessageContains: "authentication token has been invalidated",
			CooldownSeconds: 7200,
			Scope:           "auth",
		},
	}})
	auth := &Auth{
		ID:       "auth-fixed-error-message-only",
		Provider: "codex",
	}
	if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("register auth: %v", errRegister)
	}

	m.MarkResult(context.Background(), Result{
		AuthID:   auth.ID,
		Provider: "codex",
		Model:    "gpt-5-codex",
		Success:  false,
		Error: &Error{
			Message:    `{"error":{"message":"Your authentication token has been invalidated."}}`,
			HTTPStatus: http.StatusInternalServerError,
		},
	})

	updated, ok := m.GetByID(auth.ID)
	if !ok || updated == nil {
		t.Fatal("updated auth missing")
	}
	if updated.CooldownScope != cooldownScopeAuth {
		t.Fatalf("cooldown scope = %q, want %q", updated.CooldownScope, cooldownScopeAuth)
	}
	if updated.NextRetryAfter.IsZero() {
		t.Fatal("expected message-only fixed cooldown to set auth next retry time")
	}
}

func TestManager_MarkResult_ModelSuccessPreservesActiveAuthWideCooldown(t *testing.T) {
	prev := quotaCooldownDisabled.Load()
	quotaCooldownDisabled.Store(false)
	t.Cleanup(func() { quotaCooldownDisabled.Store(prev) })

	m := NewManager(nil, nil, nil)
	m.SetConfig(&internalconfig.Config{FixedErrorCooldowns: []internalconfig.FixedErrorCooldownRule{
		{
			StatusCode:      http.StatusUnauthorized,
			MessageContains: "authentication token has been invalidated",
			CooldownSeconds: 7200,
			Scope:           "auth",
		},
	}})
	auth := &Auth{
		ID:       "auth-fixed-error-auth-preserve",
		Provider: "codex",
	}
	if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("register auth: %v", errRegister)
	}

	m.MarkResult(context.Background(), Result{
		AuthID:   auth.ID,
		Provider: "codex",
		Model:    "gpt-5-codex",
		Success:  false,
		Error: &Error{
			Message:    `{"error":{"message":"Your authentication token has been invalidated."}}`,
			HTTPStatus: http.StatusUnauthorized,
		},
	})

	afterFailure, ok := m.GetByID(auth.ID)
	if !ok || afterFailure == nil {
		t.Fatal("updated auth missing after failure")
	}
	authWideRetry := afterFailure.NextRetryAfter
	if afterFailure.CooldownScope != cooldownScopeAuth || authWideRetry.IsZero() {
		t.Fatalf("auth-wide cooldown = scope %q retry %s, want active auth cooldown", afterFailure.CooldownScope, authWideRetry)
	}

	m.MarkResult(context.Background(), Result{
		AuthID:   auth.ID,
		Provider: "codex",
		Model:    "other-model",
		Success:  true,
	})

	updated, ok := m.GetByID(auth.ID)
	if !ok || updated == nil {
		t.Fatal("updated auth missing after success")
	}
	if updated.CooldownScope != cooldownScopeAuth {
		t.Fatalf("cooldown scope = %q, want %q", updated.CooldownScope, cooldownScopeAuth)
	}
	if !updated.Unavailable {
		t.Fatal("expected auth to remain unavailable")
	}
	if !updated.NextRetryAfter.Equal(authWideRetry) {
		t.Fatalf("next retry = %s, want preserved %s", updated.NextRetryAfter, authWideRetry)
	}
	if updated.Status != StatusError {
		t.Fatalf("status = %q, want %q", updated.Status, StatusError)
	}
	if updated.LastError == nil {
		t.Fatal("expected auth-wide error to remain recorded")
	}
	if blocked, _, _ := isAuthBlockedForModel(updated, "third-model", time.Now()); !blocked {
		t.Fatal("expected preserved auth-wide cooldown to block other models")
	}
}

func TestManager_MarkResult_FixedErrorCooldownScopesModel(t *testing.T) {
	prev := quotaCooldownDisabled.Load()
	quotaCooldownDisabled.Store(false)
	t.Cleanup(func() { quotaCooldownDisabled.Store(prev) })

	m := NewManager(nil, nil, nil)
	m.SetConfig(&internalconfig.Config{FixedErrorCooldowns: []internalconfig.FixedErrorCooldownRule{
		{
			StatusCode:      http.StatusUnauthorized,
			MessageContains: "temporary model credential issue",
			CooldownSeconds: 180,
			Scope:           "model",
		},
	}})
	auth := &Auth{
		ID:       "auth-fixed-error-model-scope",
		Provider: "codex",
	}
	if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("register auth: %v", errRegister)
	}

	m.MarkResult(context.Background(), Result{
		AuthID:   auth.ID,
		Provider: "codex",
		Model:    "gpt-5-codex",
		Success:  false,
		Error: &Error{
			Message:    "temporary model credential issue",
			HTTPStatus: http.StatusUnauthorized,
		},
	})

	updated, ok := m.GetByID(auth.ID)
	if !ok || updated == nil {
		t.Fatal("updated auth missing")
	}
	if updated.CooldownScope == cooldownScopeAuth {
		t.Fatalf("cooldown scope = %q, want non-auth scope", updated.CooldownScope)
	}
	if blocked, _, _ := isAuthBlockedForModel(updated, "other-model", time.Now()); blocked {
		t.Fatal("expected model-scoped cooldown not to block other model")
	}
	state := updated.ModelStates["gpt-5-codex"]
	if state == nil || !state.Unavailable || state.NextRetryAfter.IsZero() {
		t.Fatalf("expected current model cooldown state, got %#v", state)
	}
	remaining := time.Until(state.NextRetryAfter)
	if remaining < 170*time.Second || remaining > 190*time.Second {
		t.Fatalf("model cooldown remaining = %s, want about 3m", remaining)
	}
}

func TestManager_MarkResult_NoCooldownStatusCodeSkipsAuthCooldown(t *testing.T) {
	prev := quotaCooldownDisabled.Load()
	quotaCooldownDisabled.Store(false)
	t.Cleanup(func() { quotaCooldownDisabled.Store(prev) })

	m := NewManager(nil, nil, nil)
	m.SetConfig(&internalconfig.Config{NoCooldownStatusCodes: []int{http.StatusTooManyRequests}})

	auth := &Auth{
		ID:       "auth-no-cooldown-429",
		Provider: "claude",
	}
	if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("register auth: %v", errRegister)
	}

	retryAfter := 2 * time.Minute
	m.MarkResult(context.Background(), Result{
		AuthID:     auth.ID,
		Provider:   "claude",
		Success:    false,
		RetryAfter: &retryAfter,
		Error:      &Error{HTTPStatus: http.StatusTooManyRequests, Message: "quota exhausted"},
	})

	updated, ok := m.GetByID(auth.ID)
	if !ok || updated == nil {
		t.Fatalf("expected auth to be present")
	}
	if updated.Unavailable {
		t.Fatal("expected auth to remain available")
	}
	if !updated.NextRetryAfter.IsZero() {
		t.Fatalf("expected NextRetryAfter to be zero, got %v", updated.NextRetryAfter)
	}
	if updated.Quota.Exceeded || updated.Quota.StrikeCount != 0 {
		t.Fatalf("expected quota state to remain clear, got %#v", updated.Quota)
	}
	if updated.LastError == nil {
		t.Fatal("expected LastError to be recorded")
	}
}

func TestManager_Execute_DisableCooling_DoesNotBlackoutAfter403(t *testing.T) {
	prev := quotaCooldownDisabled.Load()
	quotaCooldownDisabled.Store(false)
	t.Cleanup(func() { quotaCooldownDisabled.Store(prev) })

	m := NewManager(nil, nil, nil)
	executor := &authFallbackExecutor{
		id: "claude",
		executeErrors: map[string]error{
			"auth-403-exec": &Error{
				HTTPStatus: http.StatusForbidden,
				Message:    "forbidden",
			},
		},
	}
	m.RegisterExecutor(executor)

	auth := &Auth{
		ID:       "auth-403-exec",
		Provider: "claude",
		Metadata: map[string]any{
			"disable_cooling": true,
		},
	}
	if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("register auth: %v", errRegister)
	}

	model := "test-model-403-exec"
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(auth.ID, "claude", []*registry.ModelInfo{{ID: model}})
	t.Cleanup(func() { reg.UnregisterClient(auth.ID) })

	req := cliproxyexecutor.Request{Model: model}
	_, errExecute1 := m.Execute(context.Background(), []string{"claude"}, req, cliproxyexecutor.Options{})
	if errExecute1 == nil {
		t.Fatal("expected first execute error")
	}
	if statusCodeFromError(errExecute1) != http.StatusForbidden {
		t.Fatalf("first execute status = %d, want %d", statusCodeFromError(errExecute1), http.StatusForbidden)
	}

	_, errExecute2 := m.Execute(context.Background(), []string{"claude"}, req, cliproxyexecutor.Options{})
	if errExecute2 == nil {
		t.Fatal("expected second execute error")
	}
	if statusCodeFromError(errExecute2) != http.StatusForbidden {
		t.Fatalf("second execute status = %d, want %d", statusCodeFromError(errExecute2), http.StatusForbidden)
	}
}

func TestManager_Execute_DisableCooling_DoesNotBlackoutAfter429RetryAfter(t *testing.T) {
	prev := quotaCooldownDisabled.Load()
	quotaCooldownDisabled.Store(false)
	t.Cleanup(func() { quotaCooldownDisabled.Store(prev) })

	m := NewManager(nil, nil, nil)
	executor := &authFallbackExecutor{
		id: "claude",
		executeErrors: map[string]error{
			"auth-429-exec": &retryAfterStatusError{
				status:     http.StatusTooManyRequests,
				message:    "quota exhausted",
				retryAfter: 2 * time.Minute,
			},
		},
	}
	m.RegisterExecutor(executor)

	auth := &Auth{
		ID:       "auth-429-exec",
		Provider: "claude",
		Metadata: map[string]any{
			"disable_cooling": true,
		},
	}
	if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("register auth: %v", errRegister)
	}

	model := "test-model-429-exec"
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(auth.ID, "claude", []*registry.ModelInfo{{ID: model}})
	t.Cleanup(func() { reg.UnregisterClient(auth.ID) })

	req := cliproxyexecutor.Request{Model: model}
	_, errExecute1 := m.Execute(context.Background(), []string{"claude"}, req, cliproxyexecutor.Options{})
	if errExecute1 == nil {
		t.Fatal("expected first execute error")
	}
	if statusCodeFromError(errExecute1) != http.StatusTooManyRequests {
		t.Fatalf("first execute status = %d, want %d", statusCodeFromError(errExecute1), http.StatusTooManyRequests)
	}

	_, errExecute2 := m.Execute(context.Background(), []string{"claude"}, req, cliproxyexecutor.Options{})
	if errExecute2 == nil {
		t.Fatal("expected second execute error")
	}
	if statusCodeFromError(errExecute2) != http.StatusTooManyRequests {
		t.Fatalf("second execute status = %d, want %d", statusCodeFromError(errExecute2), http.StatusTooManyRequests)
	}

	calls := executor.ExecuteCalls()
	if len(calls) != 2 {
		t.Fatalf("execute calls = %d, want 2", len(calls))
	}

	updated, ok := m.GetByID(auth.ID)
	if !ok || updated == nil {
		t.Fatalf("expected auth to be present")
	}
	state := updated.ModelStates[model]
	if state == nil {
		t.Fatalf("expected model state to be present")
	}
	if !state.NextRetryAfter.IsZero() {
		t.Fatalf("expected NextRetryAfter to be zero when disable_cooling=true, got %v", state.NextRetryAfter)
	}
}

func TestManager_Execute_DisableCooling_RetriesAfter429RetryAfter(t *testing.T) {
	prev := quotaCooldownDisabled.Load()
	quotaCooldownDisabled.Store(false)
	t.Cleanup(func() { quotaCooldownDisabled.Store(prev) })

	m := NewManager(nil, nil, nil)
	m.SetRetryConfig(3, 100*time.Millisecond, 0)

	executor := &authFallbackExecutor{
		id: "claude",
		executeErrors: map[string]error{
			"auth-429-retryafter-exec": &retryAfterStatusError{
				status:     http.StatusTooManyRequests,
				message:    "quota exhausted",
				retryAfter: 5 * time.Millisecond,
			},
		},
	}
	m.RegisterExecutor(executor)

	auth := &Auth{
		ID:       "auth-429-retryafter-exec",
		Provider: "claude",
		Metadata: map[string]any{
			"disable_cooling": true,
		},
	}
	if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("register auth: %v", errRegister)
	}

	model := "test-model-429-retryafter-exec"
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(auth.ID, "claude", []*registry.ModelInfo{{ID: model}})
	t.Cleanup(func() { reg.UnregisterClient(auth.ID) })

	req := cliproxyexecutor.Request{Model: model}
	_, errExecute := m.Execute(context.Background(), []string{"claude"}, req, cliproxyexecutor.Options{})
	if errExecute == nil {
		t.Fatal("expected execute error")
	}
	if statusCodeFromError(errExecute) != http.StatusTooManyRequests {
		t.Fatalf("execute status = %d, want %d", statusCodeFromError(errExecute), http.StatusTooManyRequests)
	}

	calls := executor.ExecuteCalls()
	if len(calls) != 4 {
		t.Fatalf("execute calls = %d, want 4 (initial + 3 retries)", len(calls))
	}
}

func TestManager_MarkResult_RequestScopedNotFoundDoesNotCooldownAuth(t *testing.T) {
	m := NewManager(nil, nil, nil)

	auth := &Auth{
		ID:       "auth-1",
		Provider: "openai",
	}
	if _, errRegister := m.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("register auth: %v", errRegister)
	}

	model := "gpt-4.1"
	m.MarkResult(context.Background(), Result{
		AuthID:   auth.ID,
		Provider: auth.Provider,
		Model:    model,
		Success:  false,
		Error: &Error{
			HTTPStatus: http.StatusNotFound,
			Message:    requestScopedNotFoundMessage,
		},
	})

	updated, ok := m.GetByID(auth.ID)
	if !ok || updated == nil {
		t.Fatalf("expected auth to be present")
	}
	if updated.Unavailable {
		t.Fatalf("expected request-scoped 404 to keep auth available")
	}
	if !updated.NextRetryAfter.IsZero() {
		t.Fatalf("expected request-scoped 404 to keep auth cooldown unset, got %v", updated.NextRetryAfter)
	}
	if state := updated.ModelStates[model]; state != nil {
		t.Fatalf("expected request-scoped 404 to avoid model cooldown state, got %#v", state)
	}
}

func TestManager_RequestScopedNotFoundStopsRetryWithoutSuspendingAuth(t *testing.T) {
	m := NewManager(nil, nil, nil)
	executor := &authFallbackExecutor{
		id: "openai",
		executeErrors: map[string]error{
			"aa-bad-auth": &Error{
				HTTPStatus: http.StatusNotFound,
				Message:    requestScopedNotFoundMessage,
			},
		},
	}
	m.RegisterExecutor(executor)

	model := "gpt-4.1"
	badAuth := &Auth{ID: "aa-bad-auth", Provider: "openai"}
	goodAuth := &Auth{ID: "bb-good-auth", Provider: "openai"}

	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(badAuth.ID, "openai", []*registry.ModelInfo{{ID: model}})
	reg.RegisterClient(goodAuth.ID, "openai", []*registry.ModelInfo{{ID: model}})
	t.Cleanup(func() {
		reg.UnregisterClient(badAuth.ID)
		reg.UnregisterClient(goodAuth.ID)
	})

	if _, errRegister := m.Register(context.Background(), badAuth); errRegister != nil {
		t.Fatalf("register bad auth: %v", errRegister)
	}
	if _, errRegister := m.Register(context.Background(), goodAuth); errRegister != nil {
		t.Fatalf("register good auth: %v", errRegister)
	}

	_, errExecute := m.Execute(context.Background(), []string{"openai"}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{})
	if errExecute == nil {
		t.Fatal("expected request-scoped not-found error")
	}
	errResult, ok := errExecute.(*Error)
	if !ok {
		t.Fatalf("expected *Error, got %T", errExecute)
	}
	if errResult.HTTPStatus != http.StatusNotFound {
		t.Fatalf("status = %d, want %d", errResult.HTTPStatus, http.StatusNotFound)
	}
	if errResult.Message != requestScopedNotFoundMessage {
		t.Fatalf("message = %q, want %q", errResult.Message, requestScopedNotFoundMessage)
	}

	got := executor.ExecuteCalls()
	want := []string{badAuth.ID}
	if len(got) != len(want) {
		t.Fatalf("execute calls = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("execute call %d auth = %q, want %q", i, got[i], want[i])
		}
	}

	updatedBad, ok := m.GetByID(badAuth.ID)
	if !ok || updatedBad == nil {
		t.Fatalf("expected bad auth to remain registered")
	}
	if updatedBad.Unavailable {
		t.Fatalf("expected request-scoped 404 to keep bad auth available")
	}
	if !updatedBad.NextRetryAfter.IsZero() {
		t.Fatalf("expected request-scoped 404 to keep bad auth cooldown unset, got %v", updatedBad.NextRetryAfter)
	}
	if state := updatedBad.ModelStates[model]; state != nil {
		t.Fatalf("expected request-scoped 404 to avoid bad auth model cooldown state, got %#v", state)
	}
}
