package helps

import (
	"bufio"
	"bytes"
	"io"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/copilot/jsondoc"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

const (
	copilotResponsesToolSearchType            = "tool_search"
	copilotResponsesToolSearchCallType        = "tool_search_call"
	copilotResponsesToolSearchOutputType      = "tool_search_output"
	copilotResponsesToolSearchExecutionClient = "client"
)

func NewCopilotScanner(r io.Reader, maxBytes int) *bufio.Scanner {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(nil, maxBytes)
	return scanner
}
func copilotDiagnostic(text string) string {
	if len(text) > 1200 {
		text = text[:1200]
	}
	chars := []rune(text)
	return string(chars[:min(len(chars), 300)])
}

// ObserveCopilotFailure retains earlier usage if the error event has no counters.
func (b *StreamUsageBuffer) ObserveCopilotFailure(format translator.Format, data []byte) {
	if format == translator.FormatClaude {
		b.ObserveCopilotClaude(data)
		return
	}
	// The same parser accepts bare JSON and nested response.usage.
	b.Observe(ParseOpenAIStreamUsage(data))
}

func (b *StreamUsageBuffer) ObserveCopilotClaude(line []byte) {
	if detail, ok := ParseClaudeStreamUsage(line); ok {
		b.detail = mergeObservedUsageDetail(b.detail, detail, false)
		b.ok = true
	}
}
func (b *StreamUsageBuffer) ObserveCopilotResponses(data []byte) {
	b.Observe(ParseCodexUsage(data))
}
func copilotSetRawArrayItemsDoc(doc *jsondoc.Doc, path string, items [][]byte) {
	if doc == nil || len(items) == 0 {
		return
	}
	_ = doc.SetRawBytes(path, common.JoinRawArray(items))
}
func copilotIsGeminiThoughtPart(part gjson.Result) bool {
	return part.Get("thought").Bool()
}
func copilotGeminiPartsHaveFunctionCall(parts gjson.Result) bool {
	if !parts.IsArray() {
		return false
	}
	hasFC := false
	parts.ForEach(func(_, part gjson.Result) bool {
		if copilotGeminiPartFunctionCall(part).IsObject() {
			hasFC = true
			return false
		}
		return true
	})
	return hasFC
}
func copilotGeminiPartsHaveFunctionResponse(parts gjson.Result) bool {
	if !parts.IsArray() {
		return false
	}
	hasFR := false
	parts.ForEach(func(_, part gjson.Result) bool {
		if copilotGeminiPartFunctionResponse(part).IsObject() {
			hasFR = true
			return false
		}
		return true
	})
	return hasFR
}
func copilotGeminiPartFunctionCall(part gjson.Result) gjson.Result {
	if !part.IsObject() {
		return gjson.Result{}
	}
	if fc := part.Get("functionCall"); fc.IsObject() {
		return fc
	}
	if fc := part.Get("function_call"); fc.IsObject() {
		return fc
	}
	return gjson.Result{}
}
func copilotGeminiPartFunctionResponse(part gjson.Result) gjson.Result {
	if !part.IsObject() {
		return gjson.Result{}
	}
	if fr := part.Get("functionResponse"); fr.IsObject() {
		return fr
	}
	if fr := part.Get("function_response"); fr.IsObject() {
		return fr
	}
	return gjson.Result{}
}
func copilotNormalizeGeminiTurnRole(rawRole string, parts gjson.Result, previousRole string) string {
	switch strings.ToLower(strings.TrimSpace(rawRole)) {
	case "model", "assistant":
		return "assistant"
	case "user", "function", "tool":
		return "user"
	default:
		if copilotGeminiPartsHaveFunctionCall(parts) {
			return "assistant"
		}
		if copilotGeminiPartsHaveFunctionResponse(parts) {
			return "user"
		}
		if previousRole == "user" {
			return "assistant"
		}
		return "user"
	}
}
func copilotExtractResponsesCallID(node gjson.Result) string {
	if callID := strings.TrimSpace(node.Get("call_id").String()); callID != "" {
		return callID
	}
	if toolCallID := strings.TrimSpace(node.Get("tool_call_id").String()); toolCallID != "" {
		return toolCallID
	}
	if callId := strings.TrimSpace(node.Get("callId").String()); callId != "" {
		return callId
	}
	id := strings.TrimSpace(node.Get("id").String())
	if strings.HasPrefix(id, "fco_") {
		return ""
	}
	return id
}
func copilotWrapResponsesTerminalEvent(body []byte) []byte {
	status := gjson.GetBytes(body, "status").String()
	if status != "completed" && status != "incomplete" {
		return nil
	}
	doc := jsondoc.NewDocString(`{}`)
	_ = doc.Set("type", "response."+status)
	_ = doc.SetRawBytes("response", body)
	return doc.Bytes()
}
func copilotIsResponsesClientToolSearchDeclaration(tool gjson.Result) bool {
	return strings.TrimSpace(tool.Get("type").String()) == copilotResponsesToolSearchType &&
		strings.TrimSpace(tool.Get("execution").String()) == copilotResponsesToolSearchExecutionClient
}
func copilotIsResponsesClientToolSearchItem(item gjson.Result) bool {
	execution := strings.TrimSpace(item.Get("execution").String())
	return execution == "" || execution == copilotResponsesToolSearchExecutionClient
}
func copilotResponsesToolDescription(tool gjson.Result) string {
	if description := tool.Get("description").String(); description != "" {
		return description
	}
	return tool.Get("function.description").String()
}
func copilotResponsesToolParameters(tool gjson.Result) gjson.Result {
	for _, path := range []string{
		"parameters",
		"parametersJsonSchema",
		"input_schema",
		"function.parameters",
		"function.parametersJsonSchema",
	} {
		if parameters := tool.Get(path); parameters.Exists() {
			return parameters
		}
	}
	return gjson.Result{}
}
func copilotDeleteJSONDocIfExists(doc *jsondoc.Doc, path string) error {
	if doc == nil {
		return nil
	}
	if !doc.Get(path).Exists() {
		return nil
	}
	return doc.Delete(path)
}
func CopilotIterateStreamLines(payload []byte, fn func(line []byte)) {
	for _, line := range bytes.Split(payload, []byte("\n")) {
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 {
			continue
		}
		fn(trimmed)
	}
}
func CopilotExtractStreamJSONPayload(line []byte) []byte {
	trimmed := bytes.TrimSpace(line)
	if len(trimmed) == 0 {
		return nil
	}
	if bytes.Equal(trimmed, []byte("[DONE]")) {
		return nil
	}
	if bytes.HasPrefix(trimmed, []byte("event:")) {
		return nil
	}
	if bytes.HasPrefix(trimmed, []byte("data:")) {
		trimmed = bytes.TrimSpace(bytes.TrimPrefix(trimmed, []byte("data:")))
	}
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("[DONE]")) {
		return nil
	}
	return trimmed
}
