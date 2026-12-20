package helps

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
)

// ChatGPTWebImageAccumulator captures generated image IDs from explicit tool
// output and tracks whether the current turn ended with assistant text.
type ChatGPTWebImageAccumulator struct {
	ConversationID        string
	Turn                  ChatGPTWebImageTurn
	TaskIDs               []string
	ResponseMessageIDs    []string
	FileIDs               []string
	SedimentIDs           []string
	References            []ChatGPTWebImageReference
	Terminal              bool
	StreamTerminal        bool
	FailureStatus         string
	ToolUsage             map[string]any
	PendingOutput         bool
	HiddenOutputSeen      bool
	IncompleteOutputSeen  bool
	PlaceholderOutputSeen bool
	FinalMessageSeen      bool
	role                  string
	imageTool             bool
	assistantTextValue    string
	assistantTextSeen     bool
	assistantTextPatch    bool
	assistantTerminalSeen bool
	terminalAssistantText bool
	taskSet               map[string]struct{}
	responseMessageSet    map[string]struct{}
	pendingReferenceSet   map[string]struct{}
	referenceSet          map[string]struct{}
	usageMessageID        string
	usageParts            map[int]chatGPTWebImageUsagePart
}

// ChatGPTWebImageTurn identifies the user message that started one image
// generation turn. It prevents historical tasks and conversation messages
// from being attached to a later request that reuses the same conversation.
type ChatGPTWebImageTurn struct {
	MessageID string
	CreatedAt float64
}

// ChatGPTWebImageReference preserves the upstream order of file-service and
// sediment image outputs.
type ChatGPTWebImageReference struct {
	Kind               string
	ID                 string
	GenerationIndex    int
	HasGenerationIndex bool
	Animation          ChatGPTWebImageAnimation
}

// ChatGPTWebImageTaskState summarizes image tasks associated with one
// conversation. A terminal task result is authoritative only when every
// matching task has reached a terminal state.
type ChatGPTWebImageTaskState struct {
	Matched     int
	Terminal    int
	Targets     []ChatGPTWebImageTaskTarget
	Diagnostics ChatGPTWebImageTaskPageDiagnostics
}

// ChatGPTWebImageTaskPageDiagnostics describes parsing without retaining IDs or
// payloads. Record counts are per page observation, not unique task counts.
type ChatGPTWebImageTaskPageDiagnostics struct {
	Recognized               bool
	Records                  int
	InvalidRecords           int
	ImageRecords             int
	MatchedRecords           int
	OtherConversationRecords int
	IdentityMismatchRecords  int
	MissingTaskIDRecords     int
	MissingResponseIDRecords int
}

// ChatGPTWebImageTaskTarget identifies one exact official image task stream.
type ChatGPTWebImageTaskTarget struct {
	TaskID            string
	ResponseMessageID string
	Terminal          bool
}

// AllTerminal reports whether at least one task matched and all matched tasks
// reached a terminal state.
func (state ChatGPTWebImageTaskState) AllTerminal() bool {
	return state.Matched > 0 && state.Terminal == state.Matched
}

// HasPending reports whether any matching task has not reached a terminal
// state yet.
func (state ChatGPTWebImageTaskState) HasPending() bool {
	return state.Matched > state.Terminal
}

// MergeChatGPTWebImageAccumulators combines independently observed image
// outputs while preserving the same reference bound enforced during parsing.
func MergeChatGPTWebImageAccumulators(primary, secondary *ChatGPTWebImageAccumulator) (*ChatGPTWebImageAccumulator, error) {
	if primary == nil && secondary == nil {
		return &ChatGPTWebImageAccumulator{}, nil
	}
	merged := &ChatGPTWebImageAccumulator{}
	for _, source := range []*ChatGPTWebImageAccumulator{primary, secondary} {
		if source == nil {
			continue
		}
		if merged.ConversationID == "" {
			merged.ConversationID = source.ConversationID
		}
		if merged.Turn.MessageID == "" && merged.Turn.CreatedAt == 0 {
			merged.Turn = source.Turn
		}
		merged.Terminal = merged.Terminal || source.Terminal
		merged.StreamTerminal = merged.StreamTerminal || source.StreamTerminal
		merged.FailureStatus = chatGPTWebPreferredImageFailure(merged.FailureStatus, source.FailureStatus)
		merged.HiddenOutputSeen = merged.HiddenOutputSeen || source.HiddenOutputSeen
		merged.IncompleteOutputSeen = merged.IncompleteOutputSeen || source.IncompleteOutputSeen
		merged.PlaceholderOutputSeen = merged.PlaceholderOutputSeen || source.PlaceholderOutputSeen
		merged.FinalMessageSeen = merged.FinalMessageSeen || source.FinalMessageSeen
		if len(merged.ToolUsage) == 0 && len(source.ToolUsage) > 0 {
			merged.ToolUsage = source.ToolUsage
		}
		if merged.role == "" {
			merged.role = source.role
		}
		merged.imageTool = merged.imageTool || source.imageTool
		if source.assistantTextSeen {
			if !merged.assistantTextSeen || len(source.assistantTextValue) > len(merged.assistantTextValue) {
				merged.assistantTextValue = source.assistantTextValue
			}
			merged.assistantTextSeen = true
		} else if merged.assistantTextValue == "" {
			// Preserve a control envelope only when no user-visible assistant
			// text has been observed. A longer control payload must never hide
			// a shorter real reply while task and conversation snapshots merge.
			merged.assistantTextValue = source.assistantTextValue
		}
		merged.assistantTerminalSeen = merged.assistantTerminalSeen || source.assistantTerminalSeen
		for _, taskID := range source.TaskIDs {
			if err := merged.appendTaskID(taskID); err != nil {
				return nil, err
			}
		}
		for _, messageID := range source.ResponseMessageIDs {
			if err := merged.appendResponseMessageID(messageID); err != nil {
				return nil, err
			}
		}
		for key := range source.pendingReferenceSet {
			merged.markPendingReferenceKey(key)
		}
		for _, reference := range chatGPTWebImageAccumulatorReferences(source) {
			if err := merged.appendReferenceWithMetadata(reference); err != nil {
				return nil, err
			}
		}
	}
	for _, reference := range merged.References {
		merged.clearPendingReferenceKey(reference.Kind + "\x00" + reference.ID)
	}
	merged.PendingOutput = len(merged.pendingReferenceSet) > 0
	merged.sortReferences()
	if merged.FailureStatus != "" {
		merged.assistantTerminalSeen = false
		merged.terminalAssistantText = false
	} else {
		merged.terminalAssistantText = false
		merged.updateTerminalAssistantText()
	}
	return merged, nil
}

// HasTerminalAssistantText reports whether the current image turn completed
// successfully with non-empty assistant text.
func (accumulator *ChatGPTWebImageAccumulator) HasTerminalAssistantText() bool {
	return accumulator != nil && accumulator.terminalAssistantText
}

func chatGPTWebImageAccumulatorReferences(accumulator *ChatGPTWebImageAccumulator) []ChatGPTWebImageReference {
	if accumulator == nil {
		return nil
	}
	if len(accumulator.References) > 0 {
		return accumulator.References
	}
	references := make([]ChatGPTWebImageReference, 0, len(accumulator.FileIDs)+len(accumulator.SedimentIDs))
	for _, id := range accumulator.FileIDs {
		references = append(references, ChatGPTWebImageReference{Kind: "file", ID: id})
	}
	for _, id := range accumulator.SedimentIDs {
		references = append(references, ChatGPTWebImageReference{Kind: "sediment", ID: id})
	}
	return references
}

// Apply consumes one image-generation SSE data payload.
func (accumulator *ChatGPTWebImageAccumulator) Apply(payload []byte) (bool, error) {
	trimmed := bytes.TrimSpace(payload)
	if bytes.Equal(trimmed, []byte("[DONE]")) {
		accumulator.updateTerminalAssistantText()
		accumulator.StreamTerminal = true
		return true, nil
	}
	var decoded any
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.UseNumber()
	if err := decoder.Decode(&decoded); err != nil {
		return false, fmt.Errorf("decode chatgpt web image event: %w", err)
	}
	event, ok := decoded.(map[string]any)
	if !ok {
		return false, nil
	}
	if usage := chatGPTWebFindImageToolUsage(event, 0); len(usage) > 0 {
		accumulator.ToolUsage = usage
	}
	if err := accumulator.captureImageTaskIDs(event, 0); err != nil {
		return false, err
	}
	if chatGPTWebImageOuterModeration(event) {
		accumulator.mergeTerminalState(true, "content_filter")
		return chatGPTWebImageStreamTerminal(event), nil
	}
	if failed, detail := chatGPTWebImageOuterFailure(event); failed {
		if detail == "" {
			return false, JSONStreamProtocolError("chatgpt web image", trimmed)
		}
		return false, streamProtocolError{provider: "chatgpt web image", message: detail}
	}
	accumulator.captureConversationID(event)
	if message := messageFromWebEvent(event); message != nil {
		accumulator.FinalMessageSeen = accumulator.FinalMessageSeen || chatGPTWebEventHasFinalMessage(event)
		role, imageTool := webMessageImageContext(message)
		accumulator.role = role
		accumulator.imageTool = imageTool
		accumulator.assistantTextPatch = false
		if role == "assistant" && !imageTool {
			text := chatGPTWebImageMessageText(message)
			accumulator.replaceAssistantText(text)
		}
		streamTerminal := chatGPTWebImageStreamTerminal(event)
		accumulator.StreamTerminal = accumulator.StreamTerminal || streamTerminal
		explicitFailure, failureStatus := chatGPTWebImageStreamMessageFailure(message)
		if role == "assistant" && !imageTool && !explicitFailure {
			terminal, _ := chatGPTWebImageTerminalTextReply(message)
			accumulator.assistantTerminalSeen = accumulator.assistantTerminalSeen || terminal
			accumulator.updateTerminalAssistantText()
		}
		if webMessageCanContainGeneratedImage(role) && (imageTool || explicitFailure) {
			if explicitFailure {
				accumulator.mergeTerminalState(true, failureStatus)
			} else {
				accumulator.mergeTerminalState(chatGPTWebImageConversationState(message))
			}
			if imageTool {
				if err := accumulator.captureReferences(message); err != nil {
					return false, err
				}
				if accumulator.PendingOutput {
					accumulator.Terminal = false
				}
			}
			return streamTerminal, nil
		}
		if role == "assistant" {
			terminal, _ := chatGPTWebImageTerminalTextReply(message)
			if terminal {
				accumulator.mergeTerminalState(true, "")
			}
		}
		return streamTerminal, nil
	}
	if taskStatus := strings.ToLower(strings.TrimSpace(stringFromAny(event["task_status"]))); taskStatus != "" {
		switch {
		case chatGPTWebFailureMessageStatus(taskStatus):
			accumulator.mergeTerminalState(true, taskStatus)
		case chatGPTWebTerminalMessageStatus(taskStatus):
			accumulator.mergeTerminalState(true, "")
		}
	}
	if err := accumulator.applyImagePatch(event); err != nil {
		return false, err
	}
	streamTerminal := chatGPTWebImageStreamTerminal(event)
	if streamTerminal {
		accumulator.updateTerminalAssistantText()
	}
	accumulator.StreamTerminal = accumulator.StreamTerminal || streamTerminal
	return streamTerminal, nil
}

func chatGPTWebEventHasFinalMessage(event map[string]any) bool {
	if event == nil {
		return false
	}
	if _, ok := event["final_message"].(map[string]any); ok {
		return true
	}
	value, _ := event["v"].(map[string]any)
	_, ok := value["final_message"].(map[string]any)
	return ok
}

func (accumulator *ChatGPTWebImageAccumulator) captureAssistantPatchState(event map[string]any) {
	if accumulator == nil {
		return
	}
	if operations, ok := event["v"].([]any); ok && strings.EqualFold(stringFromAny(event["o"]), "patch") {
		for _, rawOperation := range operations {
			if operation, okOperation := rawOperation.(map[string]any); okOperation {
				accumulator.captureAssistantPatchState(operation)
			}
		}
		return
	}
	if accumulator.role != "assistant" || accumulator.imageTool {
		accumulator.assistantTextPatch = false
		return
	}

	path := strings.ToLower(strings.TrimSpace(stringFromAny(event["p"])))
	if path == "/message/content/parts/0" || path == "/message/content/text" {
		accumulator.assistantTextPatch = true
		if value, ok := event["v"].(string); ok {
			if strings.EqualFold(strings.TrimSpace(stringFromAny(event["o"])), "replace") {
				accumulator.replaceAssistantText(value)
			} else {
				accumulator.appendAssistantText(value)
			}
		}
	} else if path != "" {
		accumulator.assistantTextPatch = false
	} else if event["p"] == nil && event["o"] == nil && accumulator.assistantTextPatch {
		if value, ok := event["v"].(string); ok {
			accumulator.appendAssistantText(value)
		}
	}

	if strings.HasSuffix(path, "/status") {
		status := strings.TrimSpace(stringFromAny(event["v"]))
		switch {
		case chatGPTWebFailureMessageStatus(status):
			accumulator.mergeTerminalState(true, status)
		case chatGPTWebTerminalMessageStatus(status):
			accumulator.assistantTerminalSeen = true
		}
	}
	if strings.Contains(path, "/finish_details") {
		finishType := strings.TrimSpace(stringFromAny(event["v"]))
		if details, ok := event["v"].(map[string]any); ok {
			finishType = strings.TrimSpace(stringFromAny(details["type"]))
		}
		switch {
		case chatGPTWebFailureMessageStatus(finishType):
			accumulator.mergeTerminalState(true, finishType)
		case chatGPTWebTerminalMessageStatus(finishType):
			accumulator.assistantTerminalSeen = true
		}
	}
	if strings.HasSuffix(path, "/end_turn") && event["v"] == true {
		accumulator.assistantTerminalSeen = true
	}
	if strings.Contains(path, "/metadata") {
		if metadata, ok := event["v"].(map[string]any); ok {
			if failure := chatGPTWebConversationTerminalError(map[string]any{"metadata": metadata}); failure != "" {
				accumulator.mergeTerminalState(true, failure)
			} else if chatGPTWebImageCompletionMetadata(metadata) {
				accumulator.assistantTerminalSeen = true
			}
		}
	}
	accumulator.updateTerminalAssistantText()
}

func (accumulator *ChatGPTWebImageAccumulator) updateTerminalAssistantText() {
	if accumulator == nil || accumulator.FailureStatus != "" {
		return
	}
	if accumulator.assistantTerminalSeen {
		accumulator.recordAssistantText(accumulator.assistantTextValue)
	}
	if accumulator.assistantTextSeen && accumulator.assistantTerminalSeen {
		accumulator.terminalAssistantText = true
		accumulator.Terminal = true
	}
}

func (accumulator *ChatGPTWebImageAccumulator) replaceAssistantText(value string) {
	if accumulator == nil {
		return
	}
	accumulator.assistantTextValue = value
	accumulator.recordAssistantText(value)
}

func (accumulator *ChatGPTWebImageAccumulator) appendAssistantText(value string) {
	if accumulator == nil {
		return
	}
	accumulator.assistantTextValue += value
	accumulator.recordAssistantText(accumulator.assistantTextValue)
}

func (accumulator *ChatGPTWebImageAccumulator) recordAssistantText(value string) {
	if accumulator == nil {
		return
	}
	value = strings.TrimSpace(value)
	accumulator.assistantTextSeen = value != "" && !chatGPTWebSkippedMainlineControl(value)
}

func chatGPTWebImageCompletionMetadata(metadata map[string]any) bool {
	if metadata == nil || metadata["is_complete"] != true {
		return false
	}
	finishDetails, _ := metadata["finish_details"].(map[string]any)
	finishType := strings.ToLower(strings.TrimSpace(stringFromAny(finishDetails["type"])))
	return finishType == "stop" || chatGPTWebTerminalMessageStatus(finishType)
}

func chatGPTWebFindImageToolUsage(value any, depth int) map[string]any {
	if depth > 10 {
		return nil
	}
	switch typed := value.(type) {
	case map[string]any:
		if rawToolUsage, ok := typed["tool_usage"].(map[string]any); ok {
			for _, key := range []string{"image_gen", "image_generation"} {
				if usage, okUsage := rawToolUsage[key].(map[string]any); okUsage && len(usage) > 0 {
					return usage
				}
			}
		}
		for _, child := range typed {
			if usage := chatGPTWebFindImageToolUsage(child, depth+1); len(usage) > 0 {
				return usage
			}
		}
	case []any:
		for _, child := range typed {
			if usage := chatGPTWebFindImageToolUsage(child, depth+1); len(usage) > 0 {
				return usage
			}
		}
	}
	return nil
}

func (accumulator *ChatGPTWebImageAccumulator) mergeTerminalState(terminal bool, failureStatus string) {
	if failureStatus != "" {
		accumulator.FailureStatus = chatGPTWebPreferredImageFailure(accumulator.FailureStatus, failureStatus)
		accumulator.assistantTerminalSeen = false
		accumulator.terminalAssistantText = false
		accumulator.Terminal = true
		return
	}
	if terminal {
		accumulator.Terminal = true
	}
}

func chatGPTWebPreferredImageFailure(current, incoming string) string {
	current = strings.TrimSpace(current)
	incoming = strings.TrimSpace(incoming)
	if incoming == "" {
		return current
	}
	currentQuota := strings.EqualFold(current, "image_generation_limit_reached")
	incomingQuota := strings.EqualFold(incoming, "image_generation_limit_reached")
	if incomingQuota {
		return "image_generation_limit_reached"
	}
	if currentQuota {
		return "image_generation_limit_reached"
	}
	currentModeration := chatGPTWebImageModerationStatus(current)
	incomingModeration := chatGPTWebImageModerationStatus(incoming)
	if incomingModeration && !currentModeration {
		return "content_filter"
	}
	if currentModeration {
		return "content_filter"
	}
	if current == "" || (chatGPTWebGenericImageFailure(current) && !chatGPTWebGenericImageFailure(incoming)) {
		return incoming
	}
	if !chatGPTWebGenericImageFailure(current) && chatGPTWebGenericImageFailure(incoming) {
		return current
	}
	currentNormalized := strings.ToLower(current)
	incomingNormalized := strings.ToLower(incoming)
	if incomingNormalized < currentNormalized || incomingNormalized == currentNormalized && incoming < current {
		return incoming
	}
	return current
}

func chatGPTWebGenericImageFailure(value string) bool {
	value = strings.ToLower(strings.TrimSpace(value))
	if chatGPTWebFailureMessageStatus(value) {
		return true
	}
	switch value {
	case "image_tool_error", "response failed", "response incomplete",
		"content_filter", "max_tokens", "max_output_tokens", "length",
		"expired", "interrupted", "incomplete":
		return true
	default:
		return false
	}
}

func (accumulator *ChatGPTWebImageAccumulator) captureConversationID(event map[string]any) {
	if accumulator.ConversationID == "" {
		accumulator.ConversationID = strings.TrimSpace(stringFromAny(event["conversation_id"]))
	}
	if accumulator.ConversationID == "" {
		if value, ok := event["v"].(map[string]any); ok {
			accumulator.ConversationID = strings.TrimSpace(stringFromAny(value["conversation_id"]))
		}
	}
}

func (accumulator *ChatGPTWebImageAccumulator) applyImagePatch(event map[string]any) error {
	operations, ok := event["v"].([]any)
	if strings.EqualFold(stringFromAny(event["o"]), "patch") && ok {
		for _, rawOperation := range operations {
			operation, okOperation := rawOperation.(map[string]any)
			if okOperation {
				if err := accumulator.applyImageContextPatch(operation); err != nil {
					return err
				}
			}
		}
		accumulator.captureAssistantPatchState(event)
		if webMessageCanContainGeneratedImage(accumulator.role) &&
			(accumulator.imageTool || chatGPTWebRelevantImageReference(accumulator.role, accumulator.imageTool, event)) {
			accumulator.mergeTerminalState(chatGPTWebImageConversationState(event))
			if err := accumulator.captureReferences(event); err != nil {
				return err
			}
			if accumulator.PendingOutput {
				accumulator.Terminal = false
			}
			return nil
		}
		return nil
	}
	if err := accumulator.applyImageContextPatch(event); err != nil {
		return err
	}
	accumulator.captureAssistantPatchState(event)
	if webMessageCanContainGeneratedImage(accumulator.role) &&
		(accumulator.imageTool || chatGPTWebRelevantImageReference(accumulator.role, accumulator.imageTool, event)) {
		accumulator.mergeTerminalState(chatGPTWebImageConversationState(event))
		if err := accumulator.captureReferences(event); err != nil {
			return err
		}
		if accumulator.PendingOutput {
			accumulator.Terminal = false
		}
		return nil
	}
	return nil
}

func (accumulator *ChatGPTWebImageAccumulator) applyImageContextPatch(event map[string]any) error {
	path := strings.ToLower(strings.TrimSpace(stringFromAny(event["p"])))
	value := strings.ToLower(strings.TrimSpace(stringFromAny(event["v"])))
	if strings.Contains(path, "/author/role") {
		accumulator.role = value
	}
	if strings.Contains(path, "/author/name") && value == "image_gen" {
		accumulator.imageTool = true
	}
	if strings.Contains(path, "/metadata/async_task_type") && value == "image_gen" {
		accumulator.imageTool = true
	}
	if strings.Contains(path, "/metadata/image_gen_async") ||
		strings.Contains(path, "/metadata/image_gen_multi_stream") {
		accumulator.imageTool = accumulator.imageTool || chatGPTWebTruthy(event["v"])
	}
	if strings.Contains(path, "/metadata/image_gen_task_id") && strings.TrimSpace(stringFromAny(event["v"])) != "" {
		accumulator.imageTool = true
		if err := accumulator.appendTaskID(stringFromAny(event["v"])); err != nil {
			return err
		}
	}
	accumulator.captureImageUsagePatch(event)
	return nil
}
