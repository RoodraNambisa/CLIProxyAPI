package executor

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"slices"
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
	in := parseInteractionsPayload(payload, opts.OriginalRequest)
	if opts.SourceFormat == sdktranslator.FormatClaude {
		if directive := thinking.ClaudeEffortDirective(req.Payload); directive != "" {
			in.thinkingLevel = directive
		}
	}
	// Devin cannot fetch a remote uri or take audio, video or documents. A user turn left
	// with nothing else to send is refused here, before any upstream call.
	prompts, errTurns := helps.CheckDevinUserTurns(in.prompts)
	if errTurns != nil {
		return nil, "", nil, errTurns
	}
	sessionID, cascadeID := resolveDevinSessionAndCascadeIDs(ctx, in.sessionID, in.cascadeID, opts)

	baseModel := thinking.ParseSuffix(req.Model).ModelName
	if modelInfo := registry.LookupModelInfo(baseModel, "devin"); modelInfo != nil && modelInfo.MaxCompletionTokens > 0 {
		if in.maxTokens > modelInfo.MaxCompletionTokens || in.maxTokens <= 0 {
			in.maxTokens = modelInfo.MaxCompletionTokens
		}
	}

	chatModelUID := helps.ResolveDevinChatModelUID(req.Model, in.thinkingLevel, in.budgetTokens)

	helps.RestoreDevinToolCallIDs(prompts)
	var matcher *helps.SensitiveWordMatcher

	protoBytes := helps.BuildDevinGetChatMessageRequest(
		apiKey,
		deviceSeed,
		chatModelUID,
		in.systemPrompt,
		prompts,
		in.tools,
		in.temperature,
		in.maxTokens,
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

type devinInteractionRequest struct {
	systemPrompt                        string
	prompts                             []helps.DevinPrompt
	tools                               []helps.DevinTool
	temperature                         *float64
	maxTokens                           int
	sessionID, cascadeID, thinkingLevel string
	budgetTokens                        int
}

func parseInteractionsPayload(payload, originalRequest []byte) devinInteractionRequest {
	root := gjson.ParseBytes(payload)
	var result devinInteractionRequest
	result.systemPrompt = strings.TrimSpace(firstNonEmpty(root.Get("system_instruction").String(), root.Get("systemInstruction").String()))
	result.temperature, result.maxTokens, result.thinkingLevel, result.budgetTokens = helps.DevinInteractionGeneration(root, originalRequest)
	result.sessionID = devinInteractionSession(root, originalRequest)
	result.cascadeID = result.sessionID

	var history devinHistory
	if input := root.Get("input"); input.IsArray() {
		input.ForEach(func(_, step gjson.Result) bool {
			history.appendStep(step)
			return true
		})
	} else if messages := root.Get("messages"); messages.IsArray() {
		messages.ForEach(func(_, message gjson.Result) bool {
			history.appendMessage(message, &result.systemPrompt)
			return true
		})
	}
	result.prompts = history.prompts
	if len(originalRequest) > 0 {
		supplementSignaturesFromOriginal(originalRequest, result.prompts)
		supplementImagesFromOriginal(originalRequest, result.prompts)
	}
	result.tools = helps.DevinInteractionTools(root)
	return result
}

func devinInteractionSession(root gjson.Result, original []byte) string {
	keys := [...]string{"session_id", "sessionId", "conversation_id"}
	for _, key := range keys {
		if id := strings.TrimSpace(root.Get(key).String()); id != "" {
			return id
		}
	}
	// Prefer the client's stable session over a translated, per-turn
	// previous_interaction_id. Read only the scalar values from the original.
	for _, key := range keys {
		if id := strings.TrimSpace(gjson.GetBytes(original, key).String()); id != "" {
			return id
		}
	}
	if id := strings.TrimSpace(root.Get("previous_interaction_id").String()); id != "" {
		return id
	}
	return strings.TrimSpace(gjson.GetBytes(original, "previous_interaction_id").String())
}

type devinHistory struct {
	prompts []helps.DevinPrompt
	pending []string
}

func (h *devinHistory) appendUser(step gjson.Result) {
	text, images, dropped := extractInteractionsStepContent(step)
	h.prompts = append(h.prompts, helps.DevinPrompt{MessageID: uuid.NewString(), Source: 1, Content: text, Images: images, DroppedPart: dropped})
}

func (h *devinHistory) assistant(separateSigned bool) *helps.DevinPrompt {
	if n := len(h.prompts); n > 0 {
		last := &h.prompts[n-1]
		if last.Source == 2 && (!separateSigned || len(last.Signature) == 0) {
			return last
		}
	}
	h.prompts = append(h.prompts, helps.DevinPrompt{MessageID: uuid.NewString(), Source: 2})
	return &h.prompts[len(h.prompts)-1]
}

func (h *devinHistory) appendStep(step gjson.Result) {
	kind := strings.ToLower(strings.TrimSpace(step.Get("type").String()))
	switch kind {
	case "user_input":
		h.appendUser(step)
	case "model_output", "thought":
		h.appendOutput(step, kind == "thought")
	case "function_call":
		h.addTool(h.assistant(false), step, false)
	case "function_result":
		h.appendResult(step, firstNonEmpty(step.Get("call_id").String(), step.Get("id").String()))
	}
}

func (h *devinHistory) appendOutput(step gjson.Result, thought bool) {
	sig := firstNonEmpty(step.Get("signature").String(), step.Get("thought_signature").String())
	openAI := thought && step.Get("signature_type").String() == "openai" && internalsignature.IsDevinOpenAIReasoningSignature(sig)
	prompt := h.assistant(openAI)
	dst, sep := &prompt.Content, "\n"
	if thought {
		dst, sep = &prompt.Thinking, "\n\n"
	}
	text := extractInteractionsStepText(step)
	if *dst == "" {
		*dst = text
	} else {
		*dst += sep + text
	}
	if len(prompt.Signature) > 0 {
		return
	}
	if openAI {
		prompt.Signature, prompt.SignatureType = []byte(sig), "openai"
		return
	}
	prompt.Signature, prompt.SignatureType = parseSignatureBytes(sig)
}

// Direct Chat Completions messages keep explicit assistant boundaries.
func (h *devinHistory) appendMessage(message gjson.Result, system *string) {
	switch strings.ToLower(strings.TrimSpace(message.Get("role").String())) {
	case "system", "developer":
		if *system == "" {
			*system = message.Get("content").String()
		}
	case "user":
		h.appendUser(message)
	case "assistant":
		p := helps.DevinPrompt{MessageID: uuid.NewString(), Source: 2, Content: extractInteractionsStepText(message)}
		if calls := message.Get("tool_calls"); calls.IsArray() {
			calls.ForEach(func(_, call gjson.Result) bool {
				h.addTool(&p, call, true)
				return true
			})
		}
		h.prompts = append(h.prompts, p)
	case "tool":
		h.appendResult(message, firstNonEmpty(message.Get("tool_call_id").String(), message.Get("id").String(), message.Get("call_id").String()))
	}
}

func (h *devinHistory) addTool(p *helps.DevinPrompt, call gjson.Result, nested bool) {
	id := firstNonEmpty(call.Get("id").String(), call.Get("call_id").String())
	var name string
	var args gjson.Result
	if nested {
		name = call.Get("function.name").String()
		args = call.Get("function.arguments")
	}
	if name == "" {
		name = call.Get("name").String()
	}
	if !args.Exists() {
		args = call.Get("arguments")
	}
	arguments := args.Raw
	if args.Type == gjson.String {
		arguments = args.String()
	}
	p.ToolCalls = append(p.ToolCalls, helps.DevinToolCall{ID: id, Name: name, Arguments: arguments})
	h.pending = append(h.pending, id)
}

func (h *devinHistory) appendResult(step gjson.Result, id string) {
	content, images := extractFunctionResultContent(step)
	p := helps.DevinPrompt{MessageID: uuid.NewString(), Content: content, Images: images}
	index := 0
	if id != "" {
		index = slices.Index(h.pending, id)
	}
	if index < 0 || len(h.pending) == 0 {
		p.Source, p.OriginalToolCallID, p.IsOrphanedTool = 1, id, true
	} else {
		p.Source, p.ToolCallID = 4, h.pending[index]
		if index == 0 {
			h.pending[0] = ""
			h.pending = h.pending[1:]
		} else {
			h.pending = slices.Delete(h.pending, index, index+1)
		}
	}
	h.prompts = append(h.prompts, p)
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
