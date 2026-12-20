package responses

import (
	"bytes"
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/signature"
	translatorcommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

type interactionsToResponsesStreamState struct {
	ToolIdentities     map[string]interactionsResponsesToolIdentity
	FunctionCalls      map[int]*interactionsFunctionCallState
	ItemIDs            map[int]string
	ItemTypes          map[int]string
	ReasoningEncrypted map[int]string
	ReasoningSummaries map[int][]string
	TextOutputs        map[int]*strings.Builder
	Seq                int
	Completed          bool
	Done               bool
}

type interactionsFunctionCallState struct {
	ID        string
	Name      string
	Arguments strings.Builder
	Done      bool
}

type responsesToInteractionsStreamState struct {
	ID                  string
	Created             bool
	StatusUpdated       bool
	Completed           bool
	Done                bool
	StepIndex           int
	ActiveStepIndex     int
	ActiveStepType      string
	ActiveStepOpen      bool
	SentText            map[string]bool
	UnkeyedTextDelta    bool
	FunctionCallIndexes map[string]int
	FunctionArgsSent    map[string]bool
}

func ConvertInteractionsResponseToOpenAIResponses(ctx context.Context, modelName string, originalRequestRawJSON, requestRawJSON, rawJSON []byte, param *any) [][]byte {
	_ = ctx
	if param == nil {
		var local any
		param = &local
	}
	if *param == nil {
		*param = &interactionsToResponsesStreamState{ToolIdentities: interactionsResponsesToolIdentities(originalRequestRawJSON, requestRawJSON)}
	}
	st := (*param).(*interactionsToResponsesStreamState)
	if st.FunctionCalls == nil {
		st.FunctionCalls = make(map[int]*interactionsFunctionCallState)
	}
	if st.ItemIDs == nil {
		st.ItemIDs = make(map[int]string)
	}
	if st.ItemTypes == nil {
		st.ItemTypes = make(map[int]string)
	}
	if st.ReasoningEncrypted == nil {
		st.ReasoningEncrypted = make(map[int]string)
	}
	if st.ReasoningSummaries == nil {
		st.ReasoningSummaries = make(map[int][]string)
	}
	if st.TextOutputs == nil {
		st.TextOutputs = make(map[int]*strings.Builder)
	}
	return convertInteractionsEventToResponses(modelName, rawJSON, st)
}

func ConvertInteractionsResponseToOpenAIResponsesNonStream(ctx context.Context, modelName string, originalRequestRawJSON, requestRawJSON, rawJSON []byte, _ *any) []byte {
	_ = ctx
	root := gjson.ParseBytes(rawJSON)
	out := []byte(`{"id":"","object":"response","status":"completed","model":"","output":[]}`)
	out, _ = sjson.SetBytes(out, "id", firstNonEmpty(root.Get("id").String(), root.Get("interaction.id").String()))
	out, _ = sjson.SetBytes(out, "model", responseModel(modelName, root))
	steps := root.Get("steps")
	if !steps.Exists() {
		steps = root.Get("interaction.steps")
	}
	identities := interactionsResponsesToolIdentities(originalRequestRawJSON, requestRawJSON)
	steps.ForEach(func(_, step gjson.Result) bool {
		if item, ok := interactionsStepToResponsesOutput(step); ok {
			if step.Get("type").String() == "function_call" {
				item = buildInteractionsResponsesToolItem(identities, translatorcommon.InteractionsToolName(modelName, step.Get("name").String(), false), step.Get("id").String(), firstNonEmpty(step.Get("call_id").String(), step.Get("id").String()), jsonStringValue(step.Get("arguments"), "{}"), "completed")
			}
			out, _ = sjson.SetRawBytes(out, "output.-1", item)
		}
		return true
	})
	out = setResponsesUsageFromInteractions(out, "usage", translatorcommon.InteractionsUsage(root))
	return out
}

func convertInteractionsEventToResponses(modelName string, rawJSON []byte, st *interactionsToResponsesStreamState) [][]byte {
	if st.Done {
		return nil
	}
	payload := interactionsSSEPayload(rawJSON)
	if len(payload) == 0 {
		return nil
	}
	if bytes.Equal(bytes.TrimSpace(payload), []byte("[DONE]")) {
		if st.Done {
			return nil
		}
		st.Done = true
		return [][]byte{[]byte("data: [DONE]")}
	}
	root := gjson.ParseBytes(payload)
	if !root.Exists() {
		return nil
	}
	eventType := root.Get("event_type").String()
	if st.Completed && eventType != "done" {
		return nil
	}
	switch eventType {
	case "interaction.created":
		return [][]byte{responsesCreatedEvent(modelName, root, st)}
	case "step.start":
		return interactionsStepStartToResponses(modelName, root, st)
	case "step.delta":
		return interactionsStepDeltaToResponses(root, st)
	case "step.stop":
		return interactionsStepStopToResponses(root, st)
	case "interaction.completed", "finish":
		var out [][]byte
		for _, index := range interactionsResponsesOutputIndexes(st) {
			if call := st.FunctionCalls[index]; call != nil && !call.Done {
				stop := gjson.Parse(fmt.Sprintf(`{"index":%d}`, index))
				out = append(out, interactionsStepStopToResponses(stop, st)...)
			}
		}
		st.Completed = true
		return append(out, responsesCompletedEvent(modelName, root, st))
	case "done":
		if st.Done {
			return nil
		}
		st.Done = true
		return [][]byte{[]byte("data: [DONE]")}
	}
	return nil
}

func interactionsStepToResponsesOutput(step gjson.Result) ([]byte, bool) {
	switch step.Get("type").String() {
	case "model_output":
		item := []byte(`{"type":"message","role":"assistant","content":[]}`)
		if id := firstNonEmpty(step.Get("id").String(), step.Get("step_id").String()); id != "" {
			item, _ = sjson.SetBytes(item, "id", id)
		}
		content := step.Get("content")
		if content.Type == gjson.String {
			part := []byte(`{"type":"output_text","text":""}`)
			part, _ = sjson.SetBytes(part, "text", content.String())
			item, _ = sjson.SetRawBytes(item, "content.-1", part)
		} else {
			content.ForEach(func(_, part gjson.Result) bool {
				if converted, ok := interactionsContentPartToResponses(part, "assistant"); ok {
					item, _ = sjson.SetRawBytes(item, "content.-1", converted)
				}
				return true
			})
		}
		return item, true
	case "thought":
		item := []byte(`{"type":"reasoning","summary":[]}`)
		if signature := interactionsThoughtSignature(step); signature != "" {
			item, _ = sjson.SetBytes(item, "encrypted_content", signature)
		}
		for _, text := range interactionsContentTexts(step.Get("content")) {
			part := []byte(`{"type":"summary_text","text":""}`)
			part, _ = sjson.SetBytes(part, "text", text)
			item, _ = sjson.SetRawBytes(item, "summary.-1", part)
		}
		return item, true
	case "function_call":
		return interactionsFunctionCallToResponses(step), true
	}
	return nil, false
}

func responsesCreatedEvent(modelName string, root gjson.Result, st *interactionsToResponsesStreamState) []byte {
	payload := []byte(`{"type":"response.created","response":{"id":"","object":"response","status":"in_progress","model":""}}`)
	payload, _ = sjson.SetBytes(payload, "sequence_number", nextResponsesSeq(st))
	payload, _ = sjson.SetBytes(payload, "response.id", firstNonEmpty(root.Get("interaction.id").String(), root.Get("id").String()))
	payload, _ = sjson.SetBytes(payload, "response.model", modelName)
	return emitResponsesEvent("response.created", payload)
}

func interactionsStepStartToResponses(modelName string, root gjson.Result, st *interactionsToResponsesStreamState) [][]byte {
	index := int(root.Get("index").Int())
	step := root.Get("step")
	stepType := step.Get("type").String()
	if stepType == "function_call" {
		var valid bool
		index, valid = interactionsResponsesIndex(root.Get("index"))
		if !valid {
			return nil
		}
	}
	if _, exists := st.ItemTypes[index]; exists {
		return nil
	}
	itemID := firstNonEmpty(step.Get("id").String(), step.Get("call_id").String(), fmt.Sprintf("item_%d", index))
	st.ItemIDs[index] = itemID
	st.ItemTypes[index] = stepType
	switch stepType {
	case "model_output":
		added := []byte(`{"type":"response.output_item.added","output_index":0,"item":{"id":"","type":"message","status":"in_progress","role":"assistant","content":[]}}`)
		added, _ = sjson.SetBytes(added, "sequence_number", nextResponsesSeq(st))
		added, _ = sjson.SetBytes(added, "output_index", index)
		added, _ = sjson.SetBytes(added, "item.id", itemID)
		part := []byte(`{"type":"response.content_part.added","output_index":0,"content_index":0,"item_id":"","part":{"type":"output_text","text":""}}`)
		part, _ = sjson.SetBytes(part, "sequence_number", nextResponsesSeq(st))
		part, _ = sjson.SetBytes(part, "output_index", index)
		part, _ = sjson.SetBytes(part, "item_id", itemID)
		return [][]byte{emitResponsesEvent("response.output_item.added", added), emitResponsesEvent("response.content_part.added", part)}
	case "thought":
		added := []byte(`{"type":"response.output_item.added","output_index":0,"item":{"id":"","type":"reasoning","status":"in_progress","encrypted_content":"","summary":[]}}`)
		added, _ = sjson.SetBytes(added, "sequence_number", nextResponsesSeq(st))
		added, _ = sjson.SetBytes(added, "output_index", index)
		added, _ = sjson.SetBytes(added, "item.id", itemID)
		if signature := st.ReasoningEncrypted[index]; signature != "" {
			added, _ = sjson.SetBytes(added, "item.encrypted_content", signature)
		}
		return [][]byte{emitResponsesEvent("response.output_item.added", added)}
	case "function_call":
		call := &interactionsFunctionCallState{
			ID:   firstNonEmpty(step.Get("call_id").String(), itemID),
			Name: translatorcommon.InteractionsToolName(modelName, step.Get("name").String(), false),
		}
		if args := step.Get("arguments"); args.Exists() && strings.TrimSpace(args.Raw) != "{}" {
			call.Arguments.WriteString(jsonStringValue(args, "{}"))
		}
		st.FunctionCalls[index] = call
		item := buildInteractionsResponsesToolItem(st.ToolIdentities, call.Name, itemID, call.ID, "", "in_progress")
		st.ItemIDs[index] = gjson.GetBytes(item, "id").String()
		added := []byte(`{"type":"response.output_item.added","output_index":0}`)
		added, _ = sjson.SetBytes(added, "sequence_number", nextResponsesSeq(st))
		added, _ = sjson.SetBytes(added, "output_index", index)
		added, _ = sjson.SetRawBytes(added, "item", item)
		out := [][]byte{emitResponsesEvent("response.output_item.added", added)}
		if call.Arguments.Len() > 0 && !st.ToolIdentities[call.Name].custom {
			out = append(out, interactionsFunctionArgumentsDelta(index, st.ItemIDs[index], call.Arguments.String(), st))
		}
		return out
	}
	return nil
}

func interactionsFunctionArgumentsDelta(index int, itemID, arguments string, st *interactionsToResponsesStreamState) []byte {
	payload := []byte(`{"type":"response.function_call_arguments.delta","output_index":0,"delta":""}`)
	payload, _ = sjson.SetBytes(payload, "sequence_number", nextResponsesSeq(st))
	payload, _ = sjson.SetBytes(payload, "output_index", index)
	payload, _ = sjson.SetBytes(payload, "item_id", itemID)
	payload, _ = sjson.SetBytes(payload, "delta", arguments)
	return emitResponsesEvent("response.function_call_arguments.delta", payload)
}

func interactionsStepDeltaToResponses(root gjson.Result, st *interactionsToResponsesStreamState) [][]byte {
	index := int(root.Get("index").Int())
	delta := root.Get("delta")
	if st.ItemTypes[index] == "function_call" && delta.Get("type").String() != "arguments_delta" {
		return nil
	}
	switch delta.Get("type").String() {
	case "thought_summary":
		text := firstNonEmpty(delta.Get("content.text").String(), delta.Get("text").String())
		recordResponsesReasoningSummary(st, index, text)
		payload := []byte(`{"type":"response.reasoning_summary_text.delta","output_index":0,"delta":""}`)
		payload, _ = sjson.SetBytes(payload, "sequence_number", nextResponsesSeq(st))
		payload, _ = sjson.SetBytes(payload, "output_index", index)
		payload, _ = sjson.SetBytes(payload, "delta", text)
		return [][]byte{emitResponsesEvent("response.reasoning_summary_text.delta", payload)}
	case "thought_signature":
		if signature := interactionsReasoningEncryptedContent(delta.Get("signature").String()); signature != "" {
			st.ReasoningEncrypted[index] = signature
		}
		return nil
	case "arguments_delta":
		var valid bool
		index, valid = interactionsResponsesIndex(root.Get("index"))
		call := st.FunctionCalls[index]
		if !valid || call == nil || call.Done {
			return nil
		}
		call.Arguments.WriteString(delta.Get("arguments").String())
		if st.ToolIdentities[call.Name].custom {
			return nil
		}
		return [][]byte{interactionsFunctionArgumentsDelta(index, st.ItemIDs[index], delta.Get("arguments").String(), st)}
	default:
		payload := []byte(`{"type":"response.output_text.delta","output_index":0,"content_index":0,"item_id":"","delta":""}`)
		payload, _ = sjson.SetBytes(payload, "sequence_number", nextResponsesSeq(st))
		payload, _ = sjson.SetBytes(payload, "output_index", index)
		payload, _ = sjson.SetBytes(payload, "item_id", st.ItemIDs[index])
		text := delta.Get("text").String()
		recordResponsesTextOutput(st, index, text)
		payload, _ = sjson.SetBytes(payload, "delta", text)
		return [][]byte{emitResponsesEvent("response.output_text.delta", payload)}
	}
}

func interactionsStepStopToResponses(root gjson.Result, st *interactionsToResponsesStreamState) [][]byte {
	index := int(root.Get("index").Int())
	if len(st.FunctionCalls) != 0 {
		var valid bool
		index, valid = interactionsResponsesIndex(root.Get("index"))
		if !valid {
			return nil
		}
	}
	itemID := st.ItemIDs[index]
	itemType := st.ItemTypes[index]
	if itemType == "" && (len(st.ReasoningSummaries[index]) != 0 || st.ReasoningEncrypted[index] != "") {
		itemType = "thought"
	}
	switch itemType {
	case "model_output":
		text := ""
		if builder := st.TextOutputs[index]; builder != nil {
			text = builder.String()
		}
		textDone := []byte(`{"type":"response.output_text.done","output_index":0,"content_index":0,"item_id":"","text":"","logprobs":[]}`)
		textDone, _ = sjson.SetBytes(textDone, "sequence_number", nextResponsesSeq(st))
		textDone, _ = sjson.SetBytes(textDone, "output_index", index)
		textDone, _ = sjson.SetBytes(textDone, "item_id", itemID)
		textDone, _ = sjson.SetBytes(textDone, "text", text)
		part := []byte(`{"type":"response.content_part.done","output_index":0,"content_index":0,"item_id":"","part":{"type":"output_text","text":""}}`)
		part, _ = sjson.SetBytes(part, "sequence_number", nextResponsesSeq(st))
		part, _ = sjson.SetBytes(part, "output_index", index)
		part, _ = sjson.SetBytes(part, "item_id", itemID)
		part, _ = sjson.SetBytes(part, "part.text", text)
		done := []byte(`{"type":"response.output_item.done","output_index":0,"item":{"id":"","type":"message","status":"completed","role":"assistant","content":[]}}`)
		done, _ = sjson.SetBytes(done, "sequence_number", nextResponsesSeq(st))
		done, _ = sjson.SetBytes(done, "output_index", index)
		done, _ = sjson.SetBytes(done, "item.id", itemID)
		outputText := []byte(`{"type":"output_text","text":""}`)
		outputText, _ = sjson.SetBytes(outputText, "text", text)
		done, _ = sjson.SetRawBytes(done, "item.content.-1", outputText)
		return [][]byte{emitResponsesEvent("response.output_text.done", textDone), emitResponsesEvent("response.content_part.done", part), emitResponsesEvent("response.output_item.done", done)}
	case "function_call":
		call := st.FunctionCalls[index]
		if call == nil || call.Done {
			return nil
		}
		call.Done = true
		event, field, value := interactionsResponsesToolArguments(st.ToolIdentities, call.Name, call.arguments())
		var out [][]byte
		if st.ToolIdentities[call.Name].custom && value != "" {
			delta := []byte(`{}`)
			delta, _ = sjson.SetBytes(delta, "type", event+".delta")
			delta, _ = sjson.SetBytes(delta, "sequence_number", nextResponsesSeq(st))
			delta, _ = sjson.SetBytes(delta, "output_index", index)
			delta, _ = sjson.SetBytes(delta, "item_id", itemID)
			delta, _ = sjson.SetBytes(delta, "delta", value)
			out = append(out, emitResponsesEvent(event+".delta", delta))
		}
		argsDone := []byte(`{}`)
		argsDone, _ = sjson.SetBytes(argsDone, "type", event+".done")
		argsDone, _ = sjson.SetBytes(argsDone, "sequence_number", nextResponsesSeq(st))
		argsDone, _ = sjson.SetBytes(argsDone, "output_index", index)
		argsDone, _ = sjson.SetBytes(argsDone, "item_id", itemID)
		argsDone, _ = sjson.SetBytes(argsDone, field, value)
		done := []byte(`{"type":"response.output_item.done","output_index":0}`)
		done, _ = sjson.SetBytes(done, "sequence_number", nextResponsesSeq(st))
		done, _ = sjson.SetBytes(done, "output_index", index)
		done, _ = sjson.SetRawBytes(done, "item", buildInteractionsResponsesToolItem(st.ToolIdentities, call.Name, itemID, call.ID, call.arguments(), "completed"))
		return append(out, emitResponsesEvent(event+".done", argsDone), emitResponsesEvent("response.output_item.done", done))
	case "thought":
		done := []byte(`{"type":"response.output_item.done","output_index":0,"item":{}}`)
		done, _ = sjson.SetBytes(done, "sequence_number", nextResponsesSeq(st))
		done, _ = sjson.SetBytes(done, "output_index", index)
		done, _ = sjson.SetRawBytes(done, "item", responsesReasoningItem(index, st))
		return [][]byte{emitResponsesEvent("response.output_item.done", done)}
	}
	return nil
}

func interactionsResponsesIndex(value gjson.Result) (int, bool) {
	if value.Type != gjson.Number {
		return 0, false
	}
	index, err := strconv.Atoi(value.Raw)
	return index, err == nil && index >= 0
}

func (call *interactionsFunctionCallState) arguments() string {
	if call.Arguments.Len() == 0 {
		return "{}"
	}
	return call.Arguments.String()
}

func responsesCompletedEvent(modelName string, root gjson.Result, st *interactionsToResponsesStreamState) []byte {
	payload := []byte(`{"type":"response.completed","response":{"id":"","object":"response","status":"completed","model":"","output":[]}}`)
	payload, _ = sjson.SetBytes(payload, "sequence_number", nextResponsesSeq(st))
	interaction := root.Get("interaction")
	payload, _ = sjson.SetBytes(payload, "response.id", firstNonEmpty(interaction.Get("id").String(), root.Get("id").String()))
	payload, _ = sjson.SetBytes(payload, "response.model", firstNonEmpty(interaction.Get("model").String(), modelName))
	payload = setResponsesCompletedOutput(payload, st)
	payload = setResponsesUsageFromInteractions(payload, "response.usage", translatorcommon.InteractionsUsage(root))
	return emitResponsesEvent("response.completed", payload)
}

func interactionsThoughtSignature(step gjson.Result) string {
	for _, path := range []string{
		"encrypted_content",
		"signature",
		"thought_signature",
		"thoughtSignature",
		"extra_content.google.thought_signature",
	} {
		if signature := interactionsReasoningEncryptedContent(step.Get(path).String()); signature != "" {
			return signature
		}
	}
	content := step.Get("content")
	if content.IsArray() {
		var signature string
		content.ForEach(func(_, part gjson.Result) bool {
			for _, path := range []string{"signature", "thought_signature", "thoughtSignature", "extra_content.google.thought_signature"} {
				if valid := interactionsReasoningEncryptedContent(part.Get(path).String()); valid != "" {
					signature = valid
					return false
				}
			}
			return true
		})
		return signature
	}
	return ""
}

// Only the Codex transport envelope can populate Responses encrypted_content.
// This validates shape, not decryptability. Stream state stores validated values
// so emitting added, done and completed events does not decode them repeatedly.
func interactionsReasoningEncryptedContent(raw string) string {
	candidate := strings.TrimSpace(raw)
	if candidate == "" || !signature.IsValidGPTReasoningSignature(candidate) {
		return ""
	}
	return candidate
}

func recordResponsesReasoningSummary(st *interactionsToResponsesStreamState, index int, text string) {
	if text == "" {
		return
	}
	st.ReasoningSummaries[index] = append(st.ReasoningSummaries[index], text)
}

func recordResponsesTextOutput(st *interactionsToResponsesStreamState, index int, text string) {
	if text == "" {
		return
	}
	if st.TextOutputs[index] == nil {
		st.TextOutputs[index] = &strings.Builder{}
	}
	st.TextOutputs[index].WriteString(text)
}

func interactionsResponsesOutputIndexes(st *interactionsToResponsesStreamState) []int {
	indexes := make([]int, 0, len(st.ItemTypes))
	for index := range st.ItemTypes {
		indexes = append(indexes, index)
	}
	sort.Ints(indexes)
	return indexes
}

func setResponsesCompletedOutput(payload []byte, st *interactionsToResponsesStreamState) []byte {
	for _, index := range interactionsResponsesOutputIndexes(st) {
		itemType := st.ItemTypes[index]
		item, ok := responsesCompletedOutputItem(index, itemType, st)
		if ok {
			payload, _ = sjson.SetRawBytes(payload, "response.output.-1", item)
		}
	}
	return payload
}

func responsesCompletedOutputItem(index int, itemType string, st *interactionsToResponsesStreamState) ([]byte, bool) {
	switch itemType {
	case "model_output":
		item := []byte(`{"id":"","type":"message","status":"completed","role":"assistant","content":[]}`)
		item, _ = sjson.SetBytes(item, "id", st.ItemIDs[index])
		if builder := st.TextOutputs[index]; builder != nil && builder.String() != "" {
			part := []byte(`{"type":"output_text","text":""}`)
			part, _ = sjson.SetBytes(part, "text", builder.String())
			item, _ = sjson.SetRawBytes(item, "content.-1", part)
		}
		return item, true
	case "thought":
		return responsesReasoningItem(index, st), true
	case "function_call":
		if call := st.FunctionCalls[index]; call != nil {
			return buildInteractionsResponsesToolItem(st.ToolIdentities, call.Name, st.ItemIDs[index], call.ID, call.arguments(), "completed"), true
		}
	}
	return nil, false
}

func responsesReasoningItem(index int, st *interactionsToResponsesStreamState) []byte {
	item := []byte(`{"id":"","type":"reasoning","encrypted_content":"","summary":[]}`)
	item, _ = sjson.SetBytes(item, "id", st.ItemIDs[index])
	if signature := st.ReasoningEncrypted[index]; signature != "" {
		item, _ = sjson.SetBytes(item, "encrypted_content", signature)
	}
	for _, text := range st.ReasoningSummaries[index] {
		part := []byte(`{"type":"summary_text","text":""}`)
		part, _ = sjson.SetBytes(part, "text", text)
		item, _ = sjson.SetRawBytes(item, "summary.-1", part)
	}
	return item
}

func setResponsesUsageFromInteractions(out []byte, path string, usage gjson.Result) []byte {
	if !usage.Exists() {
		return out
	}
	if v, ok := translatorcommon.InteractionsInputTokens(usage); ok {
		out, _ = sjson.SetBytes(out, path+".input_tokens", v)
	}
	if v, ok := translatorcommon.InteractionsOutputTokens(usage); ok {
		out, _ = sjson.SetBytes(out, path+".output_tokens", v)
	}
	if v, ok := firstUsageInt(usage, "total_tokens"); ok {
		out, _ = sjson.SetBytes(out, path+".total_tokens", v)
	}
	if v, ok := firstUsageInt(usage, "cached_tokens", "total_cached_tokens"); ok {
		out, _ = sjson.SetBytes(out, path+".input_tokens_details.cached_tokens", v)
	}
	if v, ok := firstUsageInt(usage, "reasoning_tokens", "total_thought_tokens"); ok {
		out, _ = sjson.SetBytes(out, path+".output_tokens_details.reasoning_tokens", v)
	}
	return translatorcommon.EnsureResponsesUsageDetails(out)
}
