package executor

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	internalsignature "github.com/router-for-me/CLIProxyAPI/v6/internal/signature"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func (e *DevinExecutor) prepareDevinHTTPRequest(ctx context.Context, auth *cliproxyauth.Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (*http.Request, string, []byte, error) {
	apiKey, baseURL, deviceSeed := devinAuthCredentials(auth)
	if apiKey == "" {
		return nil, "", nil, fmt.Errorf("devin credentials missing: api_key or session_token required")
	}

	payload := req.Payload
	isInteractionsSource := opts.SourceFormat == "" || opts.SourceFormat == sdktranslator.FormatInteractions
	if !isInteractionsSource {
		if !sdktranslator.HasRequestTransformer(opts.SourceFormat, sdktranslator.FormatInteractions) {
			return nil, "", nil, statusErr{code: 400, msg: "devin: unsupported protocol"}
		}
		wire, err := sdktranslator.TranslateRequestChecked(opts.SourceFormat, sdktranslator.FormatInteractions, req.Model, payload, opts.Stream)
		if err != nil {
			return nil, "", nil, err
		}
		payload = wire
	}
	if opts.Alt == "responses/compact" {
		return nil, "", nil, statusErr{code: 400, msg: "devin: compact is not supported"}
	}
	systemPrompt, prompts, tools, temp, maxTokens, sessionID, cascadeID, thinkingLevel, budgetTokens := parseInteractionsPayload(payload, opts.OriginalRequest)
	if opts.SourceFormat == sdktranslator.FormatClaude {
		if directive := thinking.ClaudeEffortDirective(req.Payload); directive != "" {
			thinkingLevel = directive
		}
	}
	// Devin cannot fetch a remote uri or take audio, video or documents. A user turn left
	// with nothing else to send is refused here, before any upstream call.
	prompts, errTurns := helps.CheckDevinUserTurns(prompts)
	if errTurns != nil {
		return nil, "", nil, errTurns
	}
	sessionID, cascadeID = resolveDevinSessionAndCascadeIDs(ctx, sessionID, cascadeID, opts)

	baseModel := thinking.ParseSuffix(req.Model).ModelName
	if modelInfo := registry.LookupModelInfo(baseModel, "devin"); modelInfo != nil && modelInfo.MaxCompletionTokens > 0 {
		if maxTokens > modelInfo.MaxCompletionTokens || maxTokens <= 0 {
			maxTokens = modelInfo.MaxCompletionTokens
		}
	}

	chatModelUID := helps.ResolveDevinChatModelUID(req.Model, thinkingLevel, budgetTokens)

	helps.RestoreDevinToolCallIDs(prompts)
	var matcher *helps.SensitiveWordMatcher

	protoBytes := helps.BuildDevinGetChatMessageRequest(
		apiKey,
		deviceSeed,
		chatModelUID,
		systemPrompt,
		prompts,
		tools,
		temp,
		maxTokens,
		sessionID,
		cascadeID,
		matcher,
	)

	var logBody []byte
	var errPayload error
	protoBytes, logBody, errPayload = helps.FinalizeDevinPayload(protoBytes, func(body []byte) []byte {
		original := helps.DevinPayloadDefaultsSource(body, payload)
		return helps.ApplyPayloadConfigWithRequest(e.cfg, baseModel, "devin", opts.SourceFormat.String(), "", body, original, helps.PayloadRequestedModel(opts, req.Model), helps.PayloadRequestPath(opts), opts.Headers)
	})
	if errPayload != nil {
		return nil, "", nil, errPayload
	}

	framed := helps.WrapConnectEnvelope(protoBytes)
	url := strings.TrimRight(baseURL, "/") + helps.DevinChatPath

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(framed))
	if err != nil {
		return nil, "", nil, err
	}

	if err := e.PrepareRequest(httpReq, auth); err != nil {
		return nil, "", nil, err
	}

	return httpReq, chatModelUID, logBody, nil
}

const maxDevinToolCalls = 128

func (e *DevinExecutor) streamDevinFrames(
	ctx context.Context,
	body io.Reader,
	req cliproxyexecutor.Request,
	opts cliproxyexecutor.Options,
	chatModelUID string,
	responseFormat sdktranslator.Format,
	reporter *helps.UsageReporter,
	out chan<- cliproxyexecutor.StreamChunk,
) {
	e.streamDevinFramesForAuth(ctx, body, req, opts, chatModelUID, responseFormat, reporter, out, nil)
}

func consumeDevinFramesToInteractions(body io.Reader, model, chatModelUID string, original ...[]byte) ([]byte, *helps.DevinUpstreamResponseLog, error) {
	return consumeDevinFramesToInteractionsForAuth(body, model, chatModelUID, nil, original...)
}

func parseInteractionsPayload(payload, originalRequest []byte) (
	systemPrompt string,
	prompts []helps.DevinPrompt,
	tools []helps.DevinTool,
	temperature *float64,
	maxTokens int,
	sessionID string,
	cascadeID string,
	thinkingLevel string,
	budgetTokens int,
) {
	root := gjson.ParseBytes(payload)

	// 1. System prompt
	systemPrompt = strings.TrimSpace(root.Get("system_instruction").String())
	if systemPrompt == "" {
		systemPrompt = strings.TrimSpace(root.Get("systemInstruction").String())
	}

	// 2. Generation config
	temperature, maxTokens, thinkingLevel, budgetTokens = helps.DevinInteractionGeneration(root, originalRequest)

	// 3. Session and Cascade ID
	// Prioritize stable session identifiers across turns (session_id, sessionId, conversation_id)
	// to ensure upstream session ID and cascade ID remain stable, preserving prompt caching.
	// Fall back to previous_interaction_id only when no stable session identifier exists.
	sessionID = strings.TrimSpace(firstNonEmpty(
		root.Get("session_id").String(),
		root.Get("sessionId").String(),
		root.Get("conversation_id").String(),
		root.Get("previous_interaction_id").String(),
	))
	if sessionID == "" && len(originalRequest) > 0 {
		origRoot := gjson.ParseBytes(originalRequest)
		sessionID = strings.TrimSpace(firstNonEmpty(
			origRoot.Get("session_id").String(),
			origRoot.Get("sessionId").String(),
			origRoot.Get("conversation_id").String(),
			origRoot.Get("previous_interaction_id").String(),
		))
	}
	cascadeID = sessionID

	// 4. Repeated History Prompts
	var pendingToolCalls []string
	matchPendingToolCall := func(id string) (bool, string) {
		matchedIdx := -1
		if id != "" {
			for idx, pendingID := range pendingToolCalls {
				if pendingID == id {
					matchedIdx = idx
					break
				}
			}
		} else if len(pendingToolCalls) > 0 {
			matchedIdx = 0
		}
		if matchedIdx >= 0 {
			matchedID := pendingToolCalls[matchedIdx]
			pendingToolCalls = append(pendingToolCalls[:matchedIdx], pendingToolCalls[matchedIdx+1:]...)
			finalID := id
			if finalID == "" {
				finalID = matchedID
			}
			return true, finalID
		}
		return false, ""
	}

	inputRes := root.Get("input")
	if inputRes.IsArray() {
		for _, step := range inputRes.Array() {
			stepType := strings.ToLower(strings.TrimSpace(step.Get("type").String()))
			switch stepType {
			case "user_input":
				text, images, droppedPart := extractInteractionsStepContent(step)
				prompts = append(prompts, helps.DevinPrompt{
					MessageID:   uuid.New().String(),
					Source:      1,
					Content:     text,
					Images:      images,
					DroppedPart: droppedPart,
				})

			case "model_output":
				text := extractInteractionsStepText(step)
				sigStr := firstNonEmpty(step.Get("signature").String(), step.Get("thought_signature").String())
				sigBytes, sigType := parseSignatureBytes(sigStr)
				if len(prompts) > 0 && prompts[len(prompts)-1].Source == 2 {
					if prompts[len(prompts)-1].Content != "" {
						prompts[len(prompts)-1].Content += "\n" + text
					} else {
						prompts[len(prompts)-1].Content = text
					}
					if len(sigBytes) > 0 && len(prompts[len(prompts)-1].Signature) == 0 {
						prompts[len(prompts)-1].Signature = sigBytes
						prompts[len(prompts)-1].SignatureType = sigType
					}
				} else {
					prompts = append(prompts, helps.DevinPrompt{
						MessageID:     uuid.New().String(),
						Source:        2,
						Content:       text,
						Signature:     sigBytes,
						SignatureType: sigType,
					})
				}

			case "thought":
				// If previous prompt was assistant, attach thinking; otherwise append assistant prompt
				text := extractInteractionsStepText(step)
				sigStr := firstNonEmpty(step.Get("signature").String(), step.Get("thought_signature").String())
				var sigBytes []byte
				var sigType string
				openAI := step.Get("signature_type").String() == "openai" && internalsignature.IsDevinOpenAIReasoningSignature(sigStr)
				if openAI {
					sigBytes, sigType = []byte(sigStr), "openai"
				} else {
					sigBytes, sigType = parseSignatureBytes(sigStr)
				}
				if len(prompts) > 0 && prompts[len(prompts)-1].Source == 2 && !(openAI && len(prompts[len(prompts)-1].Signature) > 0) {
					if prompts[len(prompts)-1].Thinking != "" {
						prompts[len(prompts)-1].Thinking += "\n\n" + text
					} else {
						prompts[len(prompts)-1].Thinking = text
					}
					if len(sigBytes) > 0 && len(prompts[len(prompts)-1].Signature) == 0 {
						prompts[len(prompts)-1].Signature = sigBytes
						prompts[len(prompts)-1].SignatureType = sigType
					}
				} else {
					prompts = append(prompts, helps.DevinPrompt{
						MessageID:     uuid.New().String(),
						Source:        2,
						Thinking:      text,
						Signature:     sigBytes,
						SignatureType: sigType,
					})
				}

			case "function_call":
				name := step.Get("name").String()
				id := firstNonEmpty(step.Get("id").String(), step.Get("call_id").String())
				argsRes := step.Get("arguments")
				var args string
				if argsRes.Type == gjson.String {
					args = argsRes.String()
				} else if argsRes.Exists() {
					args = argsRes.Raw
				}
				tc := helps.DevinToolCall{ID: id, Name: name, Arguments: args}
				if len(prompts) > 0 && prompts[len(prompts)-1].Source == 2 {
					prompts[len(prompts)-1].ToolCalls = append(prompts[len(prompts)-1].ToolCalls, tc)
				} else {
					prompts = append(prompts, helps.DevinPrompt{
						MessageID: uuid.New().String(),
						Source:    2,
						ToolCalls: []helps.DevinToolCall{tc},
					})
				}
				pendingToolCalls = append(pendingToolCalls, id)

			case "function_result":
				id := firstNonEmpty(step.Get("call_id").String(), step.Get("id").String())
				resText, resImages := extractFunctionResultContent(step)
				if matched, matchedID := matchPendingToolCall(id); matched {
					prompts = append(prompts, helps.DevinPrompt{
						MessageID:  uuid.New().String(),
						Source:     4,
						ToolCallID: matchedID,
						Content:    resText,
						Images:     resImages,
					})
				} else {
					prompts = append(prompts, helps.DevinPrompt{
						MessageID:          uuid.New().String(),
						Source:             1,
						OriginalToolCallID: id,
						IsOrphanedTool:     true,
						Content:            resText,
						Images:             resImages,
					})
				}
			}
		}
	} else if messagesRes := root.Get("messages"); messagesRes.IsArray() {
		// Fallback for direct OpenAI format if not translated
		for _, m := range messagesRes.Array() {
			role := strings.ToLower(strings.TrimSpace(m.Get("role").String()))
			switch role {
			case "system", "developer":
				if systemPrompt == "" {
					systemPrompt = m.Get("content").String()
				}
			case "user":
				text, images, droppedPart := extractInteractionsStepContent(m)
				prompts = append(prompts, helps.DevinPrompt{
					MessageID:   uuid.New().String(),
					Source:      1,
					Content:     text,
					Images:      images,
					DroppedPart: droppedPart,
				})
			case "assistant":
				text := extractInteractionsStepText(m)
				var toolCalls []helps.DevinToolCall
				if tcRes := m.Get("tool_calls"); tcRes.IsArray() {
					for _, tcItem := range tcRes.Array() {
						tcID := firstNonEmpty(tcItem.Get("id").String(), tcItem.Get("call_id").String())
						tcName := tcItem.Get("function.name").String()
						if tcName == "" {
							tcName = tcItem.Get("name").String()
						}
						var tcArgs string
						fnArgs := tcItem.Get("function.arguments")
						if !fnArgs.Exists() {
							fnArgs = tcItem.Get("arguments")
						}
						if fnArgs.Type == gjson.String {
							tcArgs = fnArgs.String()
						} else if fnArgs.Exists() {
							tcArgs = fnArgs.Raw
						}
						toolCalls = append(toolCalls, helps.DevinToolCall{
							ID:        tcID,
							Name:      tcName,
							Arguments: tcArgs,
						})
						pendingToolCalls = append(pendingToolCalls, tcID)
					}
				}
				prompts = append(prompts, helps.DevinPrompt{
					MessageID: uuid.New().String(),
					Source:    2,
					Content:   text,
					ToolCalls: toolCalls,
				})
			case "tool":
				id := firstNonEmpty(m.Get("tool_call_id").String(), m.Get("id").String(), m.Get("call_id").String())
				resText, resImages := extractFunctionResultContent(m)
				if matched, matchedID := matchPendingToolCall(id); matched {
					prompts = append(prompts, helps.DevinPrompt{
						MessageID:  uuid.New().String(),
						Source:     4,
						ToolCallID: matchedID,
						Content:    resText,
						Images:     resImages,
					})
				} else {
					prompts = append(prompts, helps.DevinPrompt{
						MessageID:          uuid.New().String(),
						Source:             1,
						OriginalToolCallID: id,
						IsOrphanedTool:     true,
						Content:            resText,
						Images:             resImages,
					})
				}
			}
		}
	}

	// 5. Bypass from OriginalRequest if signatures, reasoning, or images were lost in translator
	if len(originalRequest) > 0 {
		supplementSignaturesFromOriginal(originalRequest, prompts)
		supplementImagesFromOriginal(originalRequest, prompts)
	}

	// 6. Tools
	tools = helps.DevinInteractionTools(root)

	return
}

func parseDataURL(raw string) (mimeType string, data string, ok bool) {
	raw = strings.TrimSpace(raw)
	if !strings.HasPrefix(raw, "data:") {
		return "", "", false
	}
	idxComma := strings.Index(raw, ",")
	if idxComma < 0 {
		return "", "", false
	}
	header := raw[5:idxComma]
	data = raw[idxComma+1:]
	parts := strings.Split(header, ";")
	mimeType = strings.TrimSpace(parts[0])
	if mimeType == "" {
		mimeType = "image/png"
	}
	return mimeType, data, true
}

func mimeExtension(mime string) string {
	switch strings.ToLower(strings.TrimSpace(mime)) {
	case "image/jpeg", "image/jpg":
		return "jpg"
	case "image/webp":
		return "webp"
	case "image/gif":
		return "gif"
	default:
		return "png"
	}
}

func extractDevinImage(part gjson.Result) (helps.DevinImage, bool) {
	partType := strings.ToLower(strings.TrimSpace(part.Get("type").String()))
	if partType != "image" && partType != "input_image" && partType != "image_url" {
		return helps.DevinImage{}, false
	}
	base64Data := strings.TrimSpace(part.Get("data").String())
	mimeType := strings.TrimSpace(part.Get("mime_type").String())

	if base64Data == "" {
		base64Data = strings.TrimSpace(part.Get("source.data").String())
		if mimeType == "" {
			mimeType = strings.TrimSpace(part.Get("source.media_type").String())
		}
	}

	if base64Data == "" {
		// uri and file_uri are Interactions spellings of url; only a data URL is usable.
		url := firstNonEmpty(part.Get("image_url.url").String(), part.Get("image_url").String(), part.Get("url").String(), part.Get("uri").String(), part.Get("file_uri").String(), part.Get("fileUri").String())
		if m, d, ok := parseDataURL(url); ok {
			base64Data = d
			if mimeType == "" {
				mimeType = m
			}
		}
	}

	if base64Data == "" {
		base64Data = strings.TrimSpace(part.Get("inline_data.data").String())
		if mimeType == "" {
			mimeType = strings.TrimSpace(part.Get("inline_data.mime_type").String())
		}
	}

	if base64Data == "" {
		return helps.DevinImage{}, false
	}
	if mimeType == "" {
		mimeType = "image/png"
	}
	return helps.DevinImage{
		Base64Data: base64Data,
		MimeType:   mimeType,
	}, true
}

const devinEmptyToolResultPlaceholder = "{}"

func isProtocolWrapperObject(obj gjson.Result, wrapperKey string) bool {
	if !obj.IsObject() {
		return false
	}
	targetVal := obj.Get(wrapperKey)
	if !targetVal.Exists() {
		return false
	}

	// Case 1: Explicit tool_result protocol block (e.g. Claude tool_result)
	if strings.EqualFold(strings.TrimSpace(obj.Get("type").String()), "tool_result") {
		allAllowed := true
		obj.ForEach(func(k, _ gjson.Result) bool {
			key := k.String()
			if key == wrapperKey || key == "type" || key == "tool_use_id" || key == "id" || key == "is_error" || key == "cache_control" {
				return true
			}
			allAllowed = false
			return false
		})
		return allAllowed
	}

	// Case 2: Pure single-key envelope containing only wrapperKey (and optional cache_control)
	allAllowed := true
	hasWrapper := false
	obj.ForEach(func(k, _ gjson.Result) bool {
		key := k.String()
		if key == wrapperKey {
			hasWrapper = true
			return true
		}
		if key == "cache_control" {
			return true
		}
		allAllowed = false
		return false
	})
	return hasWrapper && allAllowed
}

func extractFunctionResultTarget(target gjson.Result) (string, []helps.DevinImage) {
	if !target.Exists() {
		return "", nil
	}
	if target.Type == gjson.String {
		return target.String(), nil
	}
	if img, ok := extractDevinImage(target); ok {
		return "", []helps.DevinImage{img}
	}
	if target.IsObject() {
		if isProtocolWrapperObject(target, "content") {
			return extractFunctionResultTarget(target.Get("content"))
		}
		if isProtocolWrapperObject(target, "output") {
			return extractFunctionResultTarget(target.Get("output"))
		}
		if isProtocolWrapperObject(target, "result") {
			return extractFunctionResultTarget(target.Get("result"))
		}
		itemType := strings.ToLower(strings.TrimSpace(target.Get("type").String()))
		if itemType == "text" {
			isPureTextPart := true
			target.ForEach(func(k, _ gjson.Result) bool {
				key := k.String()
				if key != "type" && key != "text" && key != "cache_control" {
					isPureTextPart = false
					return false
				}
				return true
			})
			if isPureTextPart {
				return target.Get("text").String(), nil
			}
		}
		return target.Raw, nil
	}
	if target.IsArray() {
		var textParts []string
		var images []helps.DevinImage
		hasStructuredParts := false

		for _, item := range target.Array() {
			if img, ok := extractDevinImage(item); ok {
				images = append(images, img)
				hasStructuredParts = true
				continue
			}
			if item.IsObject() {
				if isProtocolWrapperObject(item, "content") {
					hasStructuredParts = true
					txt, imgs := extractFunctionResultTarget(item.Get("content"))
					if txt != "" {
						textParts = append(textParts, txt)
					}
					if len(imgs) > 0 {
						images = append(images, imgs...)
					}
					continue
				}
				if isProtocolWrapperObject(item, "output") {
					hasStructuredParts = true
					txt, imgs := extractFunctionResultTarget(item.Get("output"))
					if txt != "" {
						textParts = append(textParts, txt)
					}
					if len(imgs) > 0 {
						images = append(images, imgs...)
					}
					continue
				}
				if isProtocolWrapperObject(item, "result") {
					hasStructuredParts = true
					txt, imgs := extractFunctionResultTarget(item.Get("result"))
					if txt != "" {
						textParts = append(textParts, txt)
					}
					if len(imgs) > 0 {
						images = append(images, imgs...)
					}
					continue
				}
				itemType := strings.ToLower(strings.TrimSpace(item.Get("type").String()))
				if itemType == "text" {
					isPureTextPart := true
					item.ForEach(func(k, _ gjson.Result) bool {
						key := k.String()
						if key != "type" && key != "text" && key != "cache_control" {
							isPureTextPart = false
							return false
						}
						return true
					})
					if isPureTextPart {
						hasStructuredParts = true
						if t := item.Get("text").String(); t != "" {
							textParts = append(textParts, t)
						}
						continue
					} else {
						if raw := strings.TrimSpace(item.Raw); raw != "" {
							textParts = append(textParts, raw)
						}
					}
					continue
				}
			}
			// Preserve unconsumed array items (e.g. arbitrary business JSON or string parts)
			if raw := strings.TrimSpace(item.Raw); raw != "" {
				textParts = append(textParts, raw)
			}
		}

		if hasStructuredParts || len(images) > 0 {
			return strings.Join(textParts, "\n"), images
		}

		return target.Raw, nil
	}

	return target.Raw, nil
}

func extractFunctionResultContent(step gjson.Result) (string, []helps.DevinImage) {
	target := step.Get("result")
	if !target.Exists() {
		target = step.Get("output")
	}
	if !target.Exists() {
		target = step.Get("content")
	}

	if !target.Exists() {
		return devinEmptyToolResultPlaceholder, nil
	}

	resText, images := extractFunctionResultTarget(target)
	if len(images) > 0 && !strings.Contains(resText, "[Image ") {
		var imgHeaders []string
		for i, img := range images {
			ext := mimeExtension(img.MimeType)
			imgHeaders = append(imgHeaders, fmt.Sprintf("[Image %d: pasted_image_%d.%s]", i+1, i+1, ext))
		}
		header := strings.Join(imgHeaders, "\n")
		if resText != "" {
			resText = header + "\n\n" + resText
		} else {
			resText = header
		}
	}

	if strings.TrimSpace(resText) == "" && len(images) == 0 {
		resText = devinEmptyToolResultPlaceholder
	}

	return resText, images
}

// devinUnsendableMediaType names the type of a media part that Devin cannot send, or
// returns "" for text and for parts that are not media. Devin only takes inline images,
// so a remote uri or any audio, video or document part is unsendable.
func devinUnsendableMediaType(part gjson.Result) string {
	if part.Get("text").String() != "" {
		return ""
	}
	switch partType := strings.ToLower(strings.TrimSpace(part.Get("type").String())); partType {
	case "image", "input_image", "image_url", "audio", "input_audio", "video", "document", "file", "input_file":
		return partType
	}
	return ""
}

// extractInteractionsStepContent returns the text and inline images of a user step. The
// third result is the type of the first media part Devin could not send, or "".
func extractInteractionsStepContent(step gjson.Result) (string, []helps.DevinImage, string) {
	content := step.Get("content")
	var textParts []string
	var images []helps.DevinImage
	droppedPart := ""

	extractFromPart := func(p gjson.Result) {
		if img, ok := extractDevinImage(p); ok {
			images = append(images, img)
			return
		}
		if t := p.Get("text").String(); t != "" {
			textParts = append(textParts, t)
		}
		if droppedPart == "" {
			droppedPart = devinUnsendableMediaType(p)
		}
	}

	if content.Type == gjson.String {
		textParts = append(textParts, content.String())
	} else if content.IsArray() {
		for _, p := range content.Array() {
			extractFromPart(p)
		}
	} else if step.Get("text").Exists() {
		textParts = append(textParts, step.Get("text").String())
	}

	text := strings.Join(textParts, "\n")

	if len(images) > 0 && !strings.Contains(text, "[Image ") {
		var imgHeaders []string
		for i, img := range images {
			ext := mimeExtension(img.MimeType)
			imgHeaders = append(imgHeaders, fmt.Sprintf("[Image %d: pasted_image_%d.%s]", i+1, i+1, ext))
		}
		header := strings.Join(imgHeaders, "\n")
		if text != "" {
			text = header + "\n\n" + text
		} else {
			text = header
		}
	}

	return text, images, droppedPart
}

func extractInteractionsStepText(step gjson.Result) string {
	content := step.Get("content")
	if content.Type == gjson.String {
		return content.String()
	}
	if content.IsArray() {
		var parts []string
		for _, p := range content.Array() {
			if t := p.Get("text").String(); t != "" {
				parts = append(parts, t)
			}
		}
		return strings.Join(parts, "\n")
	}
	return step.Get("text").String()
}
