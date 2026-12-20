package executor

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"strings"

	codexauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

const codexDefaultImageToolModel = "gpt-image-2"

func (e *CodexExecutor) applyDisabledImageGenerationToolPolicy(auth *cliproxyauth.Auth, body []byte, alt string) ([]byte, error) {
	return e.applyCodexImageToolPolicy(auth, body, cliproxyexecutor.Options{Alt: alt})
}

func (e *CodexExecutor) applyCodexImageToolPolicy(auth *cliproxyauth.Auth, body []byte, opts cliproxyexecutor.Options) ([]byte, error) {
	policy := cliproxyauth.ResolveCodexImageToolPolicy(e.cfg, auth)
	if helps.IsCodexStandaloneImage(opts) {
		if policy.Mode == config.DisableImageGenerationAll {
			return nil, disabledImageGenerationToolError(e.cfg)
		}
		return body, nil
	}
	return filterCodexChatImageTools(body, opts.Alt, policy)
}

func filterCodexChatImageTools(body []byte, alt string, policy cliproxyauth.CodexImageToolPolicy) ([]byte, error) {
	if (policy.Mode != config.DisableImageGenerationAll && policy.Mode != config.DisableImageGenerationChat) || !cliproxyauth.PayloadHasImageGenerationTool(body) {
		return body, nil
	}
	// Compaction replays declarations; disabling generation must not block it.
	if cliproxyexecutor.IsResponsesCompaction(body, alt) {
		return removeCodexImageGenerationTool(body), nil
	}
	action, ok := config.NormalizeDisabledImageGenerationToolAction(policy.Action)
	if !ok || action == config.DisabledImageGenerationToolActionRemove {
		return removeCodexImageGenerationTool(body), nil
	}
	return nil, codexImageToolError(policy.ToolError)
}

// Validate only the actual native hosted route, after payload and header overrides.
func (e *CodexExecutor) validateCodexHostedImage(auth *cliproxyauth.Auth, body []byte, model string, headers http.Header, opts cliproxyexecutor.Options) error {
	if helps.IsCodexStandaloneImage(opts) || !codexHostedImageOnLite(auth, body, model, headers, opts.Alt) {
		return nil
	}
	return validateCodexLiteImageMode(cliproxyauth.CodexImageGenerationPolicy(e.cfg, auth, e.Identifier()))
}

func codexHostedImageOnLite(auth *cliproxyauth.Auth, body []byte, model string, headers http.Header, alt string) bool {
	return !codexAuthUsesAPIKey(auth) && !codexauth.IsAgentIdentityMetadata(authMetadata(auth)) && helps.ForcesHostedImageOnLite(body, model, headers, alt)
}

func validateCodexLiteImageMode(mode config.DisableImageGenerationMode) error {
	if mode == config.DisableImageGenerationPassthrough {
		return nil
	}
	invalid := codexStreamStatusErr(http.StatusBadRequest, "Hosted image_generation cannot be forced on Codex Responses Lite. Use /v1/images/generations or /v1/images/edits.", "unsupported_hosted_image_generation", "invalid_request_error", nil)
	invalid.skipAuthResult = true
	invalid.localPolicy = "unsupported_hosted_image_generation"
	return invalid
}

func disabledImageGenerationToolError(cfg *config.Config) statusErr {
	var errCfg config.DisabledImageGenerationToolErrorConfig
	if cfg != nil {
		errCfg = cfg.DisabledImageGenerationToolError
	}
	return codexImageToolError(errCfg)
}

func codexImageToolError(errCfg config.DisabledImageGenerationToolErrorConfig) statusErr {
	errCfg = config.NormalizeDisabledImageGenerationToolError(errCfg)
	body := []byte(`{"error":{}}`)
	body, _ = sjson.SetBytes(body, "error.message", errCfg.Message)
	body, _ = sjson.SetBytes(body, "error.type", errCfg.Type)
	body, _ = sjson.SetBytes(body, "error.code", errCfg.Code)
	return statusErr{code: errCfg.StatusCode, msg: string(body), skipAuthResult: true, localPolicy: "disabled_image_generation_tool"}
}

func removeCodexImageGenerationTool(body []byte) []byte {
	paths := []string{"tools"}
	if input := gjson.GetBytes(body, "input"); input.IsArray() {
		for index, item := range input.Array() {
			if item.Get("type").String() == "additional_tools" {
				paths = append(paths, fmt.Sprintf("input.%d.tools", index))
			}
		}
	}
	for _, path := range paths {
		tools := gjson.GetBytes(body, path)
		if !tools.IsArray() {
			continue
		}
		var retained bytes.Buffer
		retained.WriteByte('[')
		retainedCount := 0
		for _, tool := range tools.Array() {
			toolRaw, keep := removeCodexImageGenerationFromTool(tool)
			if !keep {
				continue
			}
			if retainedCount > 0 {
				retained.WriteByte(',')
			}
			retained.Write(toolRaw)
			retainedCount++
		}
		retained.WriteByte(']')
		if retainedCount == 0 && path == "tools" {
			body, _ = sjson.DeleteBytes(body, path)
		} else {
			body, _ = sjson.SetRawBytes(body, path, retained.Bytes())
		}
	}
	if !helps.HasCodexToolDeclarations(body) {
		body, _ = sjson.DeleteBytes(body, "tool_choice")
		body, _ = sjson.DeleteBytes(body, "parallel_tool_calls")
	}
	if codexToolChoiceSelectsImageGeneration(gjson.GetBytes(body, "tool_choice")) {
		body, _ = sjson.DeleteBytes(body, "tool_choice")
	}
	return helps.PruneCodexAllowedImageTools(body)
}

func removeCodexImageGenerationFromTool(tool gjson.Result) ([]byte, bool) {
	if tool.Get("type").String() != "namespace" {
		if cliproxyauth.ToolHasImageGeneration(tool) {
			return nil, false
		}
		return []byte(tool.Raw), true
	}
	if strings.TrimSpace(tool.Get("name").String()) != "image_gen" || !tool.Get("tools").IsArray() {
		return []byte(tool.Raw), true
	}

	nested := []byte(`[]`)
	nestedCount := 0
	for _, candidate := range tool.Get("tools").Array() {
		if cliproxyauth.IsImageGenerationNamespaceMember(candidate) {
			continue
		}
		nested, _ = sjson.SetRawBytes(nested, fmt.Sprintf("%d", nestedCount), []byte(candidate.Raw))
		nestedCount++
	}
	if nestedCount == 0 {
		return nil, false
	}
	updated, errSet := sjson.SetRawBytes([]byte(tool.Raw), "tools", nested)
	if errSet != nil {
		return []byte(tool.Raw), true
	}
	return updated, true
}

func codexToolChoiceSelectsImageGeneration(choice gjson.Result) bool {
	if !choice.Exists() || !choice.IsObject() {
		return false
	}
	choiceType := strings.TrimSpace(choice.Get("type").String())
	switch choiceType {
	case "image_generation":
		return true
	case "function":
		name := strings.TrimSpace(choice.Get("name").String())
		if name == "" {
			name = strings.TrimSpace(choice.Get("function.name").String())
		}
		return name == "image_gen.imagegen"
	case "namespace":
		return strings.TrimSpace(choice.Get("name").String()) == "image_gen"
	default:
		return false
	}
}

func codexImageGenerationToolModel(body []byte) string {
	declarations := []gjson.Result{gjson.GetBytes(body, "tools")}
	if input := gjson.GetBytes(body, "input"); input.IsArray() {
		for _, item := range input.Array() {
			if item.Get("type").String() == "additional_tools" {
				declarations = append(declarations, item.Get("tools"))
			}
		}
	}
	for _, tools := range declarations {
		if !tools.IsArray() {
			continue
		}
		for _, tool := range tools.Array() {
			if tool.Get("type").String() != "image_generation" {
				continue
			}
			if model := strings.TrimSpace(tool.Get("model").String()); model != "" {
				return model
			}
			return codexDefaultImageToolModel
		}
	}
	return codexDefaultImageToolModel
}

func publishCodexImageToolUsage(ctx context.Context, reporter *helps.UsageReporter, body []byte, completedData []byte) {
	detail, ok := helps.ParseCodexImageToolUsage(completedData)
	if !ok {
		return
	}
	reporter.EnsurePublished(ctx)
	reporter.PublishAdditionalModel(ctx, codexImageGenerationToolModel(body), detail)
}

func observeCodexImageToolUsage(reporter *helps.UsageReporter, body []byte, completedData []byte) {
	detail, ok := helps.ParseCodexImageToolUsage(completedData)
	if !ok {
		return
	}
	reporter.ObserveAdditionalModel(codexImageGenerationToolModel(body), detail)
}

func publishCodexStreamUsage(reporter *helps.UsageReporter, body []byte, data []byte) {
	if !isCodexSuccessfulCompletion(data) && !helps.IsCodexPartialResponse(data) {
		return
	}
	if detail, ok := helps.ParseCodexUsage(data); ok {
		reporter.Observe(detail)
	}
	observeCodexImageToolUsage(reporter, body, data)
}
