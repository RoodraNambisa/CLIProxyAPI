package helps

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	internalcache "github.com/router-for-me/CLIProxyAPI/v6/internal/cache"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// AntigravityReasoningReplayScope identifies one replay cache boundary.
type AntigravityReasoningReplayScope struct {
	owner      *internalcache.Conversations
	modelName  string
	sessionKey string
}

func (s AntigravityReasoningReplayScope) valid() bool {
	return strings.TrimSpace(s.modelName) != "" && strings.TrimSpace(s.sessionKey) != ""
}

func antigravityReasoningReplayScopeFromPayload(modelName string, payload []byte) AntigravityReasoningReplayScope {
	sessionID := antigravityReplaySessionIDFromPayload(payload)
	if sessionID == "" {
		return AntigravityReasoningReplayScope{}
	}
	return AntigravityReasoningReplayScope{
		modelName:  strings.TrimSpace(modelName),
		sessionKey: "session:" + sessionID,
	}
}

func antigravityReasoningReplayScopeFromRequest(ctx context.Context, modelName string, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, payload []byte) AntigravityReasoningReplayScope {
	if value := antigravityReplayMetadataString(opts.Metadata, cliproxyexecutor.ExecutionSessionMetadataKey); value != "" {
		return AntigravityReasoningReplayScope{modelName: modelName, sessionKey: "execution:" + value}
	}
	if value := antigravityReplayMetadataString(req.Metadata, cliproxyexecutor.ExecutionSessionMetadataKey); value != "" {
		return AntigravityReasoningReplayScope{modelName: modelName, sessionKey: "execution:" + value}
	}
	if scope := antigravityReasoningReplayScopeFromPayload(modelName, payload); scope.valid() {
		return scope
	}
	if scope := antigravityReasoningReplayScopeFromPayload(modelName, req.Payload); scope.valid() {
		return scope
	}
	_ = ctx
	return AntigravityReasoningReplayScope{}
}

func antigravityReplayMetadataString(metadata map[string]any, key string) string {
	if len(metadata) == 0 {
		return ""
	}
	raw, ok := metadata[key]
	if !ok || raw == nil {
		return ""
	}
	switch value := raw.(type) {
	case string:
		return strings.TrimSpace(value)
	case []byte:
		return strings.TrimSpace(string(value))
	default:
		return ""
	}
}

func antigravityReplaySessionIDFromPayload(payload []byte) string {
	if len(payload) == 0 {
		return ""
	}
	for _, path := range []string{"sessionId", "session_id", "request.sessionId", "request.session_id"} {
		if id := strings.TrimSpace(gjson.GetBytes(payload, path).String()); id != "" {
			return id
		}
	}
	return ""
}

func antigravityReasoningReplayPendingModelContentIndex(payload []byte) (contentIndex int, basePartIndex int) {
	contents := gjson.GetBytes(payload, "request.contents")
	if !contents.IsArray() {
		return 0, 0
	}
	arr := contents.Array()
	if len(arr) == 0 {
		return 0, 0
	}
	last := arr[len(arr)-1]
	if strings.EqualFold(strings.TrimSpace(last.Get("role").String()), "model") {
		ci := len(arr) - 1
		parts := last.Get("parts")
		base := 0
		if parts.IsArray() {
			base = len(parts.Array())
		}
		return ci, base
	}
	return len(arr), 0
}

func antigravityReasoningReplayResolveContentIndex(payload []byte, cached int) (int, bool) {
	contents := gjson.GetBytes(payload, "request.contents")
	if !contents.IsArray() {
		return 0, false
	}
	arr := contents.Array()
	if cached >= 0 && cached < len(arr) && strings.EqualFold(strings.TrimSpace(arr[cached].Get("role").String()), "model") {
		return cached, true
	}
	for i := len(arr) - 1; i >= 0; i-- {
		if strings.EqualFold(strings.TrimSpace(arr[i].Get("role").String()), "model") {
			return i, true
		}
	}
	return 0, false
}

// PrepareAntigravityGeminiReasoningReplayPayload restores cached reasoning data when required.
func PrepareAntigravityGeminiReasoningReplayPayload(ctx context.Context, modelName string, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, payload []byte) ([]byte, AntigravityReasoningReplayScope, error) {
	if !AntigravityUsesReasoningReplayCache(modelName) {
		return payload, AntigravityReasoningReplayScope{}, nil
	}
	return applyAntigravityReasoningReplayCache(ctx, modelName, req, opts, payload)
}

// ClearAntigravityReasoningReplayOnInvalidSignature removes invalid cached signatures.
func ClearAntigravityReasoningReplayOnInvalidSignature(ctx context.Context, scope AntigravityReasoningReplayScope, statusCode int, body []byte) error {
	if !scope.valid() {
		return nil
	}
	if statusCode != http.StatusBadRequest {
		return nil
	}
	bodyText := strings.ToLower(string(body))
	if !strings.Contains(bodyText, "thoughtsignature") && !strings.Contains(bodyText, "thought_signature") && !strings.Contains(bodyText, "signature") {
		return nil
	}
	return internalcache.DeleteAntigravityReasoningReplayItemRequired(internalcache.WithConversations(ctx, scope.owner), scope.modelName, scope.sessionKey)
}

func applyAntigravityReasoningReplayCache(ctx context.Context, modelName string, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, payload []byte) ([]byte, AntigravityReasoningReplayScope, error) {
	scope := antigravityReasoningReplayScopeFromRequest(ctx, modelName, req, opts, payload)
	if !scope.valid() {
		return payload, scope, nil
	}
	// A tool result may be retried with another upstream credential. Keep
	// that continuity inside the original caller and service boundary.
	scope.owner = internalcache.FromContext(ctx)
	if caller := ReasoningReplayNamespace(ctx, "antigravity", ""); caller != "" {
		scope.sessionKey = caller + "\x00" + scope.sessionKey
	}
	items, ok, err := internalcache.GetAntigravityReasoningReplayItemsRequired(ctx, scope.modelName, scope.sessionKey)
	if err != nil || !ok || len(items) == 0 {
		return payload, scope, err
	}
	items = filterAntigravityReasoningReplayItemsForRequest(payload, items)
	if len(items) == 0 {
		return payload, scope, nil
	}
	updated, okApply := insertAntigravityReasoningReplayItems(payload, items)
	if !okApply {
		return payload, scope, nil
	}
	return updated, scope, nil
}

func filterAntigravityReasoningReplayItemsForRequest(payload []byte, items [][]byte) [][]byte {
	existing := antigravityExistingToolCallKeys(payload)
	filtered := make([][]byte, 0, len(items))
	for _, item := range items {
		itemResult := gjson.ParseBytes(item)
		switch strings.TrimSpace(itemResult.Get("type").String()) {
		case "function_call_part":
			keys := antigravityReplayToolCallKeys(itemResult)
			if len(keys) == 0 {
				continue
			}
			if antigravityAnyKeyExists(existing, keys) {
				if !antigravityNeedsSignatureReplayForExistingFunctionCall(payload, itemResult) {
					continue
				}
			}
			if !antigravityRequestHasMatchingFunctionResponse(payload, itemResult) {
				continue
			}
		case "thought_signature":
			if antigravityRequestHasThoughtSignatureAt(payload, itemResult) {
				continue
			}
		default:
			continue
		}
		filtered = append(filtered, item)
	}
	return filtered
}

func antigravityExistingToolCallKeys(payload []byte) map[string]bool {
	existing := make(map[string]bool)
	contents := gjson.GetBytes(payload, "request.contents")
	if !contents.IsArray() {
		return existing
	}
	for _, content := range contents.Array() {
		parts := content.Get("parts")
		if !parts.IsArray() {
			continue
		}
		for _, part := range parts.Array() {
			if fc := part.Get("functionCall"); fc.Exists() {
				for _, key := range antigravityReplayToolCallKeysFromPart(fc) {
					existing[key] = true
				}
			}
		}
	}
	return existing
}

func antigravityReplayToolCallKeys(itemResult gjson.Result) []string {
	callID := strings.TrimSpace(itemResult.Get("call_id").String())
	if callID == "" {
		callID = strings.TrimSpace(itemResult.Get("id").String())
	}
	name := strings.TrimSpace(itemResult.Get("name").String())
	if name == "" {
		return nil
	}
	args := itemResult.Get("args").Raw
	key := antigravityFunctionCallKey(name, args, callID)
	if key == "" {
		return nil
	}
	return []string{key}
}

func antigravityReplayToolCallKeysFromPart(fc gjson.Result) []string {
	return antigravityReplayToolCallKeys(gjson.Parse(fc.Raw))
}

func antigravityFunctionCallKey(name, argsRaw, callID string) string {
	name = strings.TrimSpace(name)
	if name == "" {
		return ""
	}
	h := sha256.Sum256([]byte(strings.Join([]string{name, argsRaw, callID}, "\x00")))
	return fmt.Sprintf("fc:%x", h[:8])
}

func antigravityAnyKeyExists(existing map[string]bool, keys []string) bool {
	for _, key := range keys {
		if existing[key] {
			return true
		}
	}
	return false
}

func antigravityNeedsSignatureReplayForExistingFunctionCall(payload []byte, itemResult gjson.Result) bool {
	callID := strings.TrimSpace(itemResult.Get("call_id").String())
	if callID == "" {
		callID = strings.TrimSpace(itemResult.Get("id").String())
	}
	sig := strings.TrimSpace(itemResult.Get("thoughtSignature").String())
	if callID == "" || sig == "" {
		return false
	}
	ci, pi, ok := antigravityFunctionCallPartLocation(payload, callID)
	if !ok {
		return false
	}
	pathSig := fmt.Sprintf("request.contents.%d.parts.%d.thoughtSignature", ci, pi)
	return strings.TrimSpace(gjson.GetBytes(payload, pathSig).String()) == ""
}

func antigravityRequestHasMatchingFunctionResponse(payload []byte, itemResult gjson.Result) bool {
	callID := strings.TrimSpace(itemResult.Get("call_id").String())
	if callID == "" {
		return true
	}
	_, ok := antigravityFunctionResponseContentIndex(payload, callID)
	return ok
}

func antigravityFunctionResponseContentIndex(payload []byte, callID string) (int, bool) {
	callID = strings.TrimSpace(callID)
	if callID == "" {
		return -1, false
	}
	contents := gjson.GetBytes(payload, "request.contents")
	if !contents.IsArray() {
		return -1, false
	}
	for i, content := range contents.Array() {
		parts := content.Get("parts")
		if !parts.IsArray() {
			continue
		}
		for _, part := range parts.Array() {
			fr := part.Get("functionResponse")
			if fr.Exists() && strings.TrimSpace(fr.Get("id").String()) == callID {
				return i, true
			}
		}
	}
	return -1, false
}

func antigravityPayloadHasFunctionCallID(payload []byte, callID string) bool {
	_, _, ok := antigravityFunctionCallPartLocation(payload, callID)
	return ok
}

func antigravityFunctionCallPartLocation(payload []byte, callID string) (contentIndex int, partIndex int, ok bool) {
	callID = strings.TrimSpace(callID)
	if callID == "" {
		return -1, -1, false
	}
	contents := gjson.GetBytes(payload, "request.contents")
	if !contents.IsArray() {
		return -1, -1, false
	}
	for ci, content := range contents.Array() {
		parts := content.Get("parts")
		if !parts.IsArray() {
			continue
		}
		for pi, part := range parts.Array() {
			fc := part.Get("functionCall")
			if fc.Exists() && strings.TrimSpace(fc.Get("id").String()) == callID {
				return ci, pi, true
			}
		}
	}
	return -1, -1, false
}

func insertAntigravityModelFunctionCallBeforeContent(payload []byte, beforeIndex int, name, callID, thoughtSig string, args gjson.Result) ([]byte, bool) {
	contents := gjson.GetBytes(payload, "request.contents")
	if !contents.IsArray() {
		return payload, false
	}
	arr := contents.Array()
	if beforeIndex < 0 || beforeIndex > len(arr) {
		return payload, false
	}
	fc := []byte(`{"name":""}`)
	fc, _ = sjson.SetBytes(fc, "name", name)
	if callID != "" {
		fc, _ = sjson.SetBytes(fc, "id", callID)
	}
	if args.Exists() {
		if args.Type == gjson.String {
			fc, _ = sjson.SetBytes(fc, "args", args.String())
		} else if json.Valid([]byte(args.Raw)) {
			fc, _ = sjson.SetRawBytes(fc, "args", []byte(args.Raw))
		}
	}
	part := []byte(`{"functionCall":{}}`)
	part, _ = sjson.SetRawBytes(part, "functionCall", fc)
	if thoughtSig != "" {
		part, _ = sjson.SetBytes(part, "thoughtSignature", thoughtSig)
	}
	newContent := []byte(`{"role":"model","parts":[]}`)
	newContent, _ = sjson.SetRawBytes(newContent, "parts.-1", part)
	newArr := make([]json.RawMessage, 0, len(arr)+1)
	for i := 0; i < beforeIndex; i++ {
		newArr = append(newArr, json.RawMessage(arr[i].Raw))
	}
	newArr = append(newArr, json.RawMessage(newContent))
	for i := beforeIndex; i < len(arr); i++ {
		newArr = append(newArr, json.RawMessage(arr[i].Raw))
	}
	newArrJSON, err := json.Marshal(newArr)
	if err != nil {
		return payload, false
	}
	updated, err := sjson.SetRawBytes(payload, "request.contents", newArrJSON)
	if err != nil {
		return payload, false
	}
	return updated, true
}

func antigravityRequestHasThoughtSignatureAt(payload []byte, itemResult gjson.Result) bool {
	ci := int(itemResult.Get("contentIndex").Int())
	pi := int(itemResult.Get("partIndex").Int())
	partPath, ok := antigravityExistingReplayPartPath(payload, ci, pi)
	if !ok {
		return false
	}
	path := partPath + ".thoughtSignature"
	return strings.TrimSpace(gjson.GetBytes(payload, path).String()) != ""
}

func antigravityExistingReplayPartPath(payload []byte, contentIndex int, partIndex int) (string, bool) {
	if contentIndex < 0 || partIndex < 0 {
		return "", false
	}
	partsPath := fmt.Sprintf("request.contents.%d.parts", contentIndex)
	parts := gjson.GetBytes(payload, partsPath)
	if !parts.IsArray() {
		return "", false
	}
	arr := parts.Array()
	if partIndex >= len(arr) || arr[partIndex].Type == gjson.Null {
		return "", false
	}
	return fmt.Sprintf("%s.%d", partsPath, partIndex), true
}

func antigravityReplayPartWritePath(payload []byte, contentIndex int, partIndex int) string {
	if path, ok := antigravityExistingReplayPartPath(payload, contentIndex, partIndex); ok {
		return path
	}
	partsPath := fmt.Sprintf("request.contents.%d.parts", contentIndex)
	if gjson.GetBytes(payload, partsPath).IsArray() {
		return partsPath + ".-1"
	}
	return partsPath + ".0"
}

func insertAntigravityReasoningReplayItems(payload []byte, items [][]byte) ([]byte, bool) {
	out := payload
	changed := false
	for _, item := range items {
		itemResult := gjson.ParseBytes(item)
		switch strings.TrimSpace(itemResult.Get("type").String()) {
		case "thought_signature":
			ci, okResolve := antigravityReasoningReplayResolveContentIndex(out, int(itemResult.Get("contentIndex").Int()))
			if !okResolve {
				continue
			}
			pi := int(itemResult.Get("partIndex").Int())
			sig := strings.TrimSpace(itemResult.Get("thoughtSignature").String())
			if sig == "" {
				continue
			}
			partPath, exists := antigravityExistingReplayPartPath(out, ci, pi)
			if exists {
				path := partPath + ".thoughtSignature"
				if strings.TrimSpace(gjson.GetBytes(out, path).String()) != "" {
					continue
				}
			}
			path := antigravityReplayPartWritePath(out, ci, pi) + ".thoughtSignature"
			updated, err := sjson.SetBytes(out, path, sig)
			if err != nil {
				continue
			}
			out = updated
			changed = true
		case "function_call_part":
			updated, ok := mergeAntigravityFunctionCallPartReplay(out, itemResult)
			if ok {
				out = updated
				changed = true
			}
		}
	}
	return out, changed
}

func mergeAntigravityFunctionCallPartReplay(payload []byte, itemResult gjson.Result) ([]byte, bool) {
	name := strings.TrimSpace(itemResult.Get("name").String())
	args := itemResult.Get("args")
	callID := strings.TrimSpace(itemResult.Get("call_id").String())
	sig := strings.TrimSpace(itemResult.Get("thoughtSignature").String())
	if name == "" || !args.Exists() {
		return payload, false
	}
	if callID != "" {
		if ci, pi, exists := antigravityFunctionCallPartLocation(payload, callID); exists {
			if sig != "" {
				pathSig := fmt.Sprintf("request.contents.%d.parts.%d.thoughtSignature", ci, pi)
				if strings.TrimSpace(gjson.GetBytes(payload, pathSig).String()) == "" {
					if updated, err := sjson.SetBytes(payload, pathSig, sig); err == nil {
						return updated, true
					}
				}
			}
			return payload, false
		}
		if frIndex, ok := antigravityFunctionResponseContentIndex(payload, callID); ok {
			return insertAntigravityModelFunctionCallBeforeContent(payload, frIndex, name, callID, sig, args)
		}
	}

	ci, okResolve := antigravityReasoningReplayResolveContentIndex(payload, int(itemResult.Get("contentIndex").Int()))
	if !okResolve {
		return payload, false
	}
	pi := int(itemResult.Get("partIndex").Int())
	out := payload
	changed := false

	partPath, exists := antigravityExistingReplayPartPath(out, ci, pi)
	if !exists {
		fc := map[string]any{"name": name}
		if callID != "" {
			fc["id"] = callID
		}
		if args.Type == gjson.String {
			fc["args"] = args.String()
		} else if json.Valid([]byte(args.Raw)) {
			fc["args"] = json.RawMessage(args.Raw)
		}
		part := map[string]any{"functionCall": fc}
		if sig != "" {
			part["thoughtSignature"] = sig
		}
		if updated, err := sjson.SetBytes(out, antigravityReplayPartWritePath(out, ci, pi), part); err == nil {
			return updated, true
		}
		return payload, false
	}

	pathSig := partPath + ".thoughtSignature"
	if sig != "" && strings.TrimSpace(gjson.GetBytes(out, pathSig).String()) == "" {
		if updated, err := sjson.SetBytes(out, pathSig, sig); err == nil {
			out = updated
			changed = true
		}
	}
	pathFC := partPath + ".functionCall"
	if !gjson.GetBytes(out, pathFC).Exists() {
		fc := map[string]any{"name": name}
		if callID != "" {
			fc["id"] = callID
		}
		if args.Type == gjson.String {
			fc["args"] = args.String()
		} else if json.Valid([]byte(args.Raw)) {
			fc["args"] = json.RawMessage(args.Raw)
		}
		if updated, err := sjson.SetBytes(out, pathFC, fc); err == nil {
			out = updated
			changed = true
		}
	}
	return out, changed
}

// AntigravityReasoningReplayAccumulator collects replay items from one response stream.
type AntigravityReasoningReplayAccumulator struct {
	scope          AntigravityReasoningReplayScope
	requestPayload []byte
	items          [][]byte
	seenFC         map[string]bool
	contentIndex   int
	nextPartIndex  int
}

// NewAntigravityReasoningReplayAccumulator creates a stream replay collector.
func NewAntigravityReasoningReplayAccumulator(scope AntigravityReasoningReplayScope, requestPayload []byte) *AntigravityReasoningReplayAccumulator {
	if !scope.valid() {
		return nil
	}
	contentIndex, basePartIndex := antigravityReasoningReplayPendingModelContentIndex(requestPayload)
	return &AntigravityReasoningReplayAccumulator{
		scope:          scope,
		requestPayload: append([]byte(nil), requestPayload...),
		seenFC:         make(map[string]bool),
		contentIndex:   contentIndex,
		nextPartIndex:  basePartIndex,
	}
}

func (a *AntigravityReasoningReplayAccumulator) ObserveSSELine(line []byte) {
	if a == nil {
		return
	}
	payload := JSONPayload(line)
	if payload == nil {
		return
	}
	a.observeResponsePayload(payload)
}

func (a *AntigravityReasoningReplayAccumulator) observeResponsePayload(payload []byte) {
	parts := gjson.GetBytes(payload, "response.candidates.0.content.parts")
	if !parts.IsArray() {
		return
	}
	parts.ForEach(func(_, part gjson.Result) bool {
		pi := a.nextPartIndex
		a.nextPartIndex++
		sig := antigravityNativePartThoughtSignature(part)
		if fc := part.Get("functionCall"); fc.Exists() {
			keys := antigravityReplayToolCallKeysFromPart(fc)
			for _, k := range keys {
				if a.seenFC[k] {
					return true
				}
			}
			for _, k := range keys {
				a.seenFC[k] = true
			}
			item := buildAntigravityFunctionCallPartItem(a.contentIndex, pi, fc, sig)
			if len(item) > 0 {
				a.items = append(a.items, item)
			}
			return true
		}
		if sig != "" {
			item := buildAntigravityThoughtSignatureItem(a.contentIndex, pi, sig)
			a.items = append(a.items, item)
		}
		return true
	})
}

func buildAntigravityThoughtSignatureItem(contentIndex, partIndex int, signature string) []byte {
	return []byte(fmt.Sprintf(`{"type":"thought_signature","thoughtSignature":%q,"contentIndex":%d,"partIndex":%d}`,
		signature, contentIndex, partIndex))
}

func buildAntigravityFunctionCallPartItem(contentIndex, partIndex int, fc gjson.Result, signature string) []byte {
	item := map[string]any{
		"type":         "function_call_part",
		"contentIndex": contentIndex,
		"partIndex":    partIndex,
		"name":         fc.Get("name").String(),
	}
	if id := strings.TrimSpace(fc.Get("id").String()); id != "" {
		item["call_id"] = id
	}
	if args := fc.Get("args"); args.Exists() {
		if args.Type == gjson.String {
			item["args"] = args.String()
		} else {
			item["args"] = json.RawMessage(args.Raw)
		}
	}
	if signature != "" {
		item["thoughtSignature"] = signature
	}
	raw, err := json.Marshal(item)
	if err != nil {
		return nil
	}
	return raw
}

func (a *AntigravityReasoningReplayAccumulator) Flush(ctx context.Context) {
	if a == nil || !a.scope.valid() {
		return
	}
	ctx = internalcache.WithConversations(ctx, a.scope.owner)
	if len(a.items) == 0 {
		_ = internalcache.DeleteAntigravityReasoningReplayItemRequired(ctx, a.scope.modelName, a.scope.sessionKey)
		return
	}
	if !internalcache.CacheAntigravityReasoningReplayItemsBestEffort(ctx, a.scope.modelName, a.scope.sessionKey, a.items) {
		_ = internalcache.DeleteAntigravityReasoningReplayItemRequired(ctx, a.scope.modelName, a.scope.sessionKey)
	}
}

// CacheAntigravityReasoningReplayFromResponse stores replay items from a complete response.
func CacheAntigravityReasoningReplayFromResponse(ctx context.Context, scope AntigravityReasoningReplayScope, requestPayload, body []byte) {
	if !scope.valid() || len(body) == 0 {
		return
	}
	acc := NewAntigravityReasoningReplayAccumulator(scope, requestPayload)
	acc.observeResponsePayload(body)
	acc.Flush(ctx)
}

func applyAntigravityNativeSignatureReplayIfNeeded(modelName string, payload []byte) []byte {
	if AntigravityUsesReasoningReplayCache(modelName) {
		return payload
	}
	// Native per-part signature replay is not on upstream/dev; Gemini uses HOME replay only.
	return payload
}

// AntigravityUsesReasoningReplayCache reports whether a model uses HOME-style replay.
func AntigravityUsesReasoningReplayCache(modelName string) bool {
	modelName = strings.ToLower(modelName)
	if strings.Contains(modelName, "claude") {
		return false
	}
	return strings.Contains(modelName, "gemini") || strings.Contains(modelName, "flash") || strings.Contains(modelName, "agent")
}

func antigravityNativePartThoughtSignature(part gjson.Result) string {
	for _, path := range []string{"thoughtSignature", "thought_signature", "extra_content.google.thought_signature"} {
		if signature := strings.TrimSpace(part.Get(path).String()); signature != "" {
			return signature
		}
	}
	return ""
}
