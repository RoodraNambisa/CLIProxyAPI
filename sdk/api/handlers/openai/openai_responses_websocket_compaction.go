package openai

import (
	"strings"
	"unsafe"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

const codexLocalCompactionSummaryPrefix = "Another language model started to solve this problem and produced a summary of its thinking process. You also have access to the state of the tools that were used by that language model. Use this to build on the work that has already been done and avoid duplicating work. Here is the summary produced by the other language model, use the information in this summary to assist with your own analysis:"

func inputHasCodexLocalCompactionSummary(input gjson.Result) bool {
	if !input.IsArray() {
		return false
	}
	hasSummary := false
	for index, item := range input.Array() {
		itemType := item.Get("type").String()
		role := item.Get("role").String()
		if itemType == "additional_tools" {
			tools := item.Get("tools")
			if index != 0 || role != "developer" || !tools.IsArray() {
				return false
			}
			for _, tool := range tools.Array() {
				if !tool.IsObject() || strings.TrimSpace(tool.Get("type").String()) == "" {
					return false
				}
			}
			continue
		}
		if (itemType != "" && itemType != "message") || (role != "user" && role != "developer") {
			return false
		}
		if role == "user" && strings.HasPrefix(codexLocalCompactionMessageText(item), codexLocalCompactionSummaryPrefix+"\n") {
			hasSummary = true
		}
	}
	return hasSummary
}

func codexLocalCompactionMessageText(message gjson.Result) string {
	content := message.Get("content")
	if content.Type == gjson.String {
		return content.String()
	}
	if !content.IsArray() {
		return ""
	}
	var text strings.Builder
	for _, part := range content.Array() {
		if part.Get("type").String() == "input_text" && part.Get("text").Type == gjson.String {
			text.WriteString(part.Get("text").String())
		}
	}
	return text.String()
}

// Only a successful compaction result consumes earlier triggers. Current input
// is appended later and must retain any newly requested trigger.
func dropConsumedWebsocketCompactionTriggers(previous, output gjson.Result) string {
	if !previous.IsArray() || !output.IsArray() {
		return previous.Raw
	}
	compacted := false
	for _, item := range output.Array() {
		typ := item.Get("type").String()
		if executor.IsLocalCompaction(item) {
			return localCompactionDeclarations(previous)
		}
		if typ == "compaction" || typ == "compaction_summary" {
			compacted = true
			break
		}
	}
	if !compacted {
		return previous.Raw
	}
	items := previous.Array()
	var retained strings.Builder
	retained.Grow(len(previous.Raw))
	retained.WriteByte('[')
	count := 0
	for _, item := range items {
		if item.Get("type").String() == "compaction_trigger" {
			continue
		}
		if count > 0 {
			retained.WriteByte(',')
		}
		retained.WriteString(item.Raw)
		count++
	}
	retained.WriteByte(']')
	return retained.String()
}

func localCompactionDeclarations(input gjson.Result) string {
	var declarations []string
	input.ForEach(func(_, item gjson.Result) bool {
		if item.Get("type").Str == "additional_tools" {
			declarations = append(declarations, item.Raw)
		}
		return true
	})
	return "[" + strings.Join(declarations, ",") + "]"
}

// Commit only successful responses. Detach the compact history before the
// socket's byte budget is evaluated, even if the next turn never arrives.
func (state *responsesWebsocketConversation) commitResponse(request, output []byte, responseID string) {
	if strings.HasPrefix(responseID, executor.LocalCompactionResponsePrefix) && executor.IsLocalCompaction(gjson.GetBytes(output, "0")) {
		// Borrow the transcript for this scan only. Building a new envelope
		// avoids keeping a large backing array after removing the old input.
		root := gjson.Parse(unsafe.String(unsafe.SliceData(request), len(request)))
		kept := []byte(`{}`)
		for _, path := range []string{"model", "instructions", "client_metadata.cpa_session_instructions"} {
			if value := root.Get(path); value.Exists() {
				kept, _ = sjson.SetRawBytes(kept, path, []byte(value.Raw))
			}
		}
		request, _ = sjson.SetRawBytes(kept, "input", []byte(localCompactionDeclarations(root.Get("input"))))
	}
	state.lastRequest = request
	state.lastResponseOutput = output
	state.lastResponseID = responseID
}
