package codexvideo

import (
	"bytes"
	"encoding/json"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/tidwall/gjson"
)

func (b *ClientBridge) publicCall(item gjson.Result, added bool) (string, error) {
	id := item.Get("call_id").Str
	if !clientID(id) || !clientObject(item) {
		return "", errClientCall
	}
	kind, prefix := "video_read_call", "vrc_"
	if item.Get("name").Str == b.metadata {
		kind, prefix = "video_metadata_call", "vmc_"
	}
	status := "completed"
	var args clientArgs
	if added {
		// The upstream added event precedes arguments. Never guess which
		// attachment the model selected when there are several.
		status = "in_progress"
		if len(b.videos) == 1 {
			for video := range b.videos {
				args.VideoID = video
			}
		}
	} else {
		if s := item.Get("status"); s.Exists() && s.Str != "completed" {
			return "", errClientCall
		}
		call, err := b.parseCall(kind, id, item.Get("arguments").Str, false)
		if err != nil {
			return "", err
		}
		args = call.args
	}
	raw, _ := json.Marshal(struct {
		Type      string `json:"type"`
		ID        string `json:"id"`
		CallID    string `json:"call_id"`
		Execution string `json:"execution"`
		Status    string `json:"status"`
		clientArgs
	}{kind, prefix + id, id, "client", status, args})
	return string(raw), nil
}

// Upstream errors can legitimately discuss authorization, private models,
// base64 formats or documentation URLs. Require concrete evidence of private
// data instead of applying the stricter client-to-model diagnostic policy.
func (b *ClientBridge) privateDiagnostic(text string) bool {
	lower := strings.ToLower(text)
	for _, marker := range []string{";base64,", "file:/", ":\\", "token=", "sig=", "api_key=", "api-key="} {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	bearer := false
	for word := range strings.FieldsFuncSeq(lower, func(r rune) bool {
		return unicode.IsSpace(r) || strings.ContainsRune("=,;'`\"[]()<>", r)
	}) {
		word = strings.TrimRight(word, ".:!?")
		if bearer && word != "" && word != "token" && word != "authentication" && word != "scheme" {
			return true
		}
		bearer = word == "bearer"
		if word == b.metadata || word == b.read || strings.HasPrefix(word, "sk-") || strings.HasPrefix(word, "~/") ||
			strings.HasPrefix(word, "./") || strings.HasPrefix(word, "../") || strings.HasPrefix(word, `\\`) {
			return true
		}
		if strings.HasPrefix(word, "/") && !strings.HasPrefix(word, "/v1/") && strings.ContainsAny(word[1:], "/.") {
			return true
		}
	}
	return false
}

// Keep error codes, parameters, sequence numbers and envelope shape intact.
func (b *ClientBridge) redactClientError(root gjson.Result, edits *clientEdits, direct bool) {
	redact := func(value gjson.Result) {
		if value.Type == gjson.String && b.privateDiagnostic(value.Str) {
			edits.replace(value, `"Video request failed."`)
		}
	}
	diagnostics := func(failure gjson.Result) {
		if !failure.IsObject() {
			redact(failure)
			return
		}
		failure.ForEach(func(key, value gjson.Result) bool {
			switch key.Str {
			case "message", "detail", "details":
				redact(value)
			}
			return true
		})
	}
	diagnostics(root.Get("error"))
	if kind := root.Get("type").Str; direct || kind == "error" || kind == "response.failed" {
		diagnostics(root)
	}
}

// SanitizeError handles early HTTP, SSE and WebSocket failures without
// validating or rewriting any output items in a failed response.
func (b *ClientBridge) SanitizeError(body []byte) []byte {
	if b == nil || len(body) == 0 {
		return body
	}
	data := bytes.TrimLeft(body, " \r\n\t")
	if event, ok := bytes.CutPrefix(data, []byte("data:")); ok {
		data = event
	}
	if !json.Valid(data) {
		if b.privateDiagnostic(string(data)) {
			return []byte("Video request failed.")
		}
		return body
	}
	root := clientView(data)
	root.Index += len(body) - len(data)
	var edits clientEdits
	b.redactClientError(root, &edits, true)
	for _, key := range []string{"response", "body"} {
		if nested := root.Get(key); nested.IsObject() {
			b.redactClientError(nested, &edits, true)
		}
	}
	out, err := edits.apply(body)
	if err != nil {
		return []byte("Video request failed.")
	}
	return out
}

func (b *ClientBridge) restoreResponse(root gjson.Result, edits *clientEdits) error {
	if !clientObject(root) {
		return errClientCall
	}
	b.redactClientError(root, edits, false)
	if err := b.restoreTools(root, edits); err != nil {
		return err
	}
	output := root.Get("output")
	if !output.IsArray() {
		return nil
	}
	items, err := clientList(output, 4096)
	if err != nil {
		return err
	}
	seen := make(map[string]bool)
	for _, item := range items {
		if item.Get("type").Str != "function_call" || !b.internal(item) {
			continue
		}
		id := item.Get("call_id").Str
		if b.calls[id] || seen[id] || len(seen) >= clientCallLimit {
			return errClientCall
		}
		seen[id] = true
		raw, err := b.publicCall(item, false)
		if err != nil {
			return err
		}
		edits.replace(item, raw)
	}
	return nil
}

// Restore converts a complete native Responses object, including echoed tools.
func (b *ClientBridge) Restore(body []byte) ([]byte, error) {
	if b == nil {
		return body, nil
	}
	if len(body) > clientBodyLimit || !json.Valid(body) || !utf8.Valid(body) {
		return nil, errClientCall
	}
	var edits clientEdits
	if err := b.restoreResponse(clientView(body), &edits); err != nil {
		return nil, err
	}
	return edits.apply(body)
}

func clientStreamKeys(event, item gjson.Result) []string {
	var keys []string
	if index := event.Get("output_index"); index.Type == gjson.Number && len(index.Raw) <= 12 {
		keys = append(keys, "index:"+index.Raw)
	}
	for _, id := range []string{item.Get("id").Str, event.Get("item_id").Str} {
		if clientID(id) {
			keys = append(keys, "item:"+id)
		}
	}
	for _, id := range []string{item.Get("call_id").Str, event.Get("call_id").Str} {
		if clientID(id) {
			keys = append(keys, "call:"+id)
		}
	}
	return keys
}

// RestoreEvent takes exactly one JSON event without SSE framing. It never
// accumulates argument fragments. The done item and terminal response each
// carry complete arguments and can be converted independently.
func (b *ClientBridge) RestoreEvent(body []byte) ([]byte, error) {
	if b == nil {
		return body, nil
	}
	if len(body) > clientBodyLimit || !json.Valid(body) || !utf8.Valid(body) {
		return nil, errClientCall
	}
	event := clientView(body)
	if !clientObject(event) {
		return nil, errClientCall
	}
	var edits clientEdits
	kind := event.Get("type").Str
	switch kind {
	case "response.output_item.added", "response.output_item.done":
		item := event.Get("item")
		if item.Get("type").Str != "function_call" || !b.internal(item) {
			return body, nil
		}
		if b.stream == nil {
			b.stream = make(map[string]bool)
		}
		for _, key := range clientStreamKeys(event, item) {
			if !b.stream[key] && len(b.stream) >= clientCallLimit*5 {
				return nil, errClientLimit
			}
			b.stream[key] = true
		}
		added := kind == "response.output_item.added"
		if added && !item.Get("call_id").Exists() {
			return nil, nil
		}
		if b.calls[item.Get("call_id").Str] {
			return nil, errClientCall
		}
		raw, err := b.publicCall(item, added)
		if err != nil {
			return nil, err
		}
		edits.replace(item, raw)
	case "response.function_call_arguments.delta", "response.function_call_arguments.done":
		if b.internal(event) {
			return nil, nil
		}
		for _, key := range clientStreamKeys(event, gjson.Result{}) {
			if b.stream[key] {
				return nil, nil
			}
		}
	default:
		b.redactClientError(event, &edits, false)
		if response := event.Get("response"); response.IsObject() {
			if err := b.restoreResponse(response, &edits); err != nil {
				return nil, err
			}
		}
	}
	return edits.apply(body)
}
