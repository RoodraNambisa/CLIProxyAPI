package helps

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"

	geminicommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/gemini/common"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// RequestBodyRefs keeps executor-local request body references releasable while
// preserving the small metadata translators need after a timed release.
func RequestBodyRefs(ctx context.Context, opts cliproxyexecutor.Options, original, translated []byte) (*cliproxyexecutor.ReleasableBytes, *cliproxyexecutor.ReleasableBytes, func()) {
	originalRef := cliproxyexecutor.NewReleasableBytes(original)
	translatedRef := cliproxyexecutor.NewReleasableBytes(translated)
	unregister := cliproxyexecutor.RegisterRequestBodyReleaseCallback(ctx, opts, func([]byte) {
		originalRef.Replace(SlimRequestBodyForTranslation(original))
		translatedRef.Replace(SlimRequestBodyForTranslation(translated))
	})
	return originalRef, translatedRef, unregister
}

// RequestBodyReplayable reports whether the request body may still be replayed.
func RequestBodyReplayable(ctx context.Context, opts cliproxyexecutor.Options) bool {
	if ctrl := cliproxyexecutor.RequestBodyReleaseControllerFromOptions(opts); ctrl != nil {
		return ctrl.Replayable()
	}
	if ctrl := cliproxyexecutor.RequestBodyReleaseControllerFromContext(ctx); ctrl != nil {
		return ctrl.Replayable()
	}
	return true
}

// ReleaseRequestBodyAfterStreamEstablished releases request body references once
// an upstream stream is established and later replay is no longer needed.
func ReleaseRequestBodyAfterStreamEstablished(ctx context.Context, opts cliproxyexecutor.Options) bool {
	if ctrl := cliproxyexecutor.RequestBodyReleaseControllerFromOptions(opts); ctrl != nil {
		return ctrl.ReleaseWithPlaceholder(cliproxyexecutor.RequestBodyReleaseStreamPlaceholder(ctrl.OriginalSize(), ctrl.LogOnly()))
	}
	if ctrl := cliproxyexecutor.RequestBodyReleaseControllerFromContext(ctx); ctrl != nil {
		return ctrl.ReleaseWithPlaceholder(cliproxyexecutor.RequestBodyReleaseStreamPlaceholder(ctrl.OriginalSize(), ctrl.LogOnly()))
	}
	return false
}

// SlimRequestBodyForTranslation drops prompt/content payloads and keeps only
// request metadata used by response translators.
func SlimRequestBodyForTranslation(body []byte) []byte {
	if len(body) == 0 || !gjson.ValidBytes(body) {
		return nil
	}
	out := []byte(`{}`)
	copied := false
	for _, path := range []string{
		"model",
		"stream",
		"parallel_tool_calls",
		"tool_choice",
		"response_format",
		"reasoning",
		"include",
		"thinking",
	} {
		if result := gjson.GetBytes(body, path); result.Exists() {
			out, _ = sjson.SetRawBytes(out, path, []byte(result.Raw))
			copied = true
		}
	}
	// Keep the projected count for the Responses image assembler without
	// retaining input images, masks or the generation configuration.
	if geminicommon.IsNanoBanana3(gjson.GetBytes(out, "model").Str) {
		const path = "generationConfig.candidateCount"
		if n := gjson.GetBytes(body, path); n.Type == gjson.Number && n.Int() > 1 {
			out, _ = sjson.SetBytes(out, path, n.Int())
		}
	}
	if tools := slimRequestTools(gjson.GetBytes(body, "tools")); len(tools) > 0 {
		out, _ = sjson.SetRawBytes(out, "tools", tools)
		copied = true
	}
	var additionalTools []json.RawMessage
	var reserved map[string]bool
	for _, item := range gjson.GetBytes(body, "input").Array() {
		kind := item.Get("type").Str
		// Search aliases skip names used by earlier calls, even when those
		// tools are no longer declared. Keep only distinct candidate names.
		if kind == "function_call" || kind == "custom_tool_call" {
			name := item.Get("name").Str
			if item.Get("namespace").Str != "" || !searchAliasCandidate(name) || reserved[name] {
				continue
			}
			if reserved == nil {
				reserved = make(map[string]bool)
			}
			reserved[name] = true
			additionalTools = append(additionalTools, json.RawMessage(`{"type":"`+kind+`","name":"`+name+`"}`))
			continue
		}
		if kind != "additional_tools" && !(kind == "tool_search_output" && (item.Get("execution").Str == "" || item.Get("execution").Str == "client")) {
			continue
		}
		if tools := slimRequestTools(item.Get("tools")); len(tools) > 0 {
			declaration, _ := sjson.SetRawBytes([]byte(`{"type":"`+kind+`"}`), "tools", tools)
			additionalTools = append(additionalTools, declaration)
		}
	}
	if len(additionalTools) > 0 {
		encoded, _ := json.Marshal(additionalTools)
		out, _ = sjson.SetRawBytes(out, "input", encoded)
		copied = true
	}
	if nested := gjson.GetBytes(body, "request"); nested.IsObject() {
		if slim := SlimRequestBodyForTranslation([]byte(nested.Raw)); len(slim) > 0 {
			out, _ = sjson.SetRawBytes(out, "request", slim)
			copied = true
		}
	}
	if !copied {
		return nil
	}
	return out
}

func searchAliasCandidate(name string) bool {
	if name == "tool_search" {
		return true
	}
	suffix, ok := strings.CutPrefix(name, "tool_search_")
	if !ok || suffix == "" || suffix[0] < '1' || suffix[0] > '9' {
		return false
	}
	_, err := strconv.Atoi(suffix)
	return err == nil
}

func slimRequestTools(tools gjson.Result) []byte {
	if !tools.IsArray() {
		return nil
	}
	type slimDeclaration struct {
		Name string `json:"name,omitempty"`
	}
	type slimFunction struct {
		Name string `json:"name,omitempty"`
	}
	type slimTool struct {
		Execution            string            `json:"execution,omitempty"`
		Tools                json.RawMessage   `json:"tools,omitempty"`
		Children             json.RawMessage   `json:"children,omitempty"`
		Type                 string            `json:"type,omitempty"`
		Name                 string            `json:"name,omitempty"`
		Function             *slimFunction     `json:"function,omitempty"`
		FunctionDeclarations []slimDeclaration `json:"functionDeclarations,omitempty"`
	}
	out := make([]slimTool, 0, len(tools.Array()))
	tools.ForEach(func(_, tool gjson.Result) bool {
		item := slimTool{
			Type: strings.TrimSpace(tool.Get("type").String()),
			Name: strings.TrimSpace(tool.Get("name").String()),
		}
		if item.Type == "tool_search" {
			item.Execution = tool.Get("execution").Str
		}
		if name := strings.TrimSpace(tool.Get("function.name").String()); name != "" {
			item.Function = &slimFunction{Name: name}
		}
		if item.Type == "namespace" {
			item.Tools = slimRequestTools(tool.Get("tools"))
			if children := tool.Get("children"); children.IsArray() {
				item.Children = slimRequestTools(children)
				if len(item.Children) == 0 {
					item.Children = json.RawMessage(`[]`)
				}
			}
		}
		if declarations := tool.Get("functionDeclarations"); declarations.IsArray() {
			for _, declaration := range declarations.Array() {
				if name := strings.TrimSpace(declaration.Get("name").String()); name != "" {
					item.FunctionDeclarations = append(item.FunctionDeclarations, slimDeclaration{Name: name})
				}
			}
		}
		if item.Type != "" || item.Name != "" || item.Function != nil || len(item.FunctionDeclarations) > 0 {
			out = append(out, item)
		}
		return true
	})
	if len(out) == 0 {
		return nil
	}
	data, err := json.Marshal(out)
	if err != nil {
		return nil
	}
	return data
}
