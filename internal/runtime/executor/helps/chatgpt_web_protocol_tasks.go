package helps

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// CaptureChatGPTWebImageTasks extracts image outputs from task records that
// belong to one conversation.
func CaptureChatGPTWebImageTasks(payload []byte, conversationID string, accumulator *ChatGPTWebImageAccumulator) (ChatGPTWebImageTaskState, error) {
	if accumulator == nil {
		return ChatGPTWebImageTaskState{}, errors.New("chatgpt web image accumulator is nil")
	}
	conversationID = strings.TrimSpace(conversationID)
	if conversationID == "" {
		return ChatGPTWebImageTaskState{}, nil
	}
	var root map[string]any
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.UseNumber()
	if err := decoder.Decode(&root); err != nil {
		return ChatGPTWebImageTaskState{}, fmt.Errorf("decode chatgpt web image tasks: %w", err)
	}
	tasks, recognized := root["tasks"].([]any)
	state := ChatGPTWebImageTaskState{Diagnostics: ChatGPTWebImageTaskPageDiagnostics{
		Recognized: recognized, Records: len(tasks),
	}}
	fallbackCreatedAt, hasFallbackCreatedAt := chatGPTWebImageTaskTurnBoundary(tasks, conversationID, accumulator)
	snapshot := &ChatGPTWebImageAccumulator{ConversationID: conversationID, Turn: accumulator.Turn}
	for _, taskID := range accumulator.TaskIDs {
		if err := snapshot.appendTaskID(taskID); err != nil {
			return ChatGPTWebImageTaskState{}, err
		}
	}
	for _, messageID := range accumulator.ResponseMessageIDs {
		if err := snapshot.appendResponseMessageID(messageID); err != nil {
			return ChatGPTWebImageTaskState{}, err
		}
	}
	for _, rawTask := range tasks {
		task, _ := rawTask.(map[string]any)
		if task == nil {
			state.Diagnostics.InvalidRecords++
			continue
		}
		message, imageTask := chatGPTWebImageTaskMessage(task)
		if !imageTask {
			continue
		}
		state.Diagnostics.ImageRecords++
		if !chatGPTWebImageTaskMatchesCurrent(task, conversationID, accumulator, fallbackCreatedAt, hasFallbackCreatedAt) {
			if chatGPTWebImageTaskMatchesConversation(task, conversationID) {
				state.Diagnostics.IdentityMismatchRecords++
			} else {
				state.Diagnostics.OtherConversationRecords++
			}
			continue
		}
		state.Matched++
		state.Diagnostics.MatchedRecords++
		taskID := chatGPTWebImageTaskID(task)
		responseMessageID := chatGPTWebImageTaskResponseMessageID(task)
		if taskID == "" {
			state.Diagnostics.MissingTaskIDRecords++
		} else if responseMessageID == "" {
			state.Diagnostics.MissingResponseIDRecords++
		}
		if err := snapshot.appendTaskID(taskID); err != nil {
			return ChatGPTWebImageTaskState{}, err
		}
		if err := snapshot.appendResponseMessageID(responseMessageID); err != nil {
			return ChatGPTWebImageTaskState{}, err
		}
		taskTerminal := false
		taskFailureStatus := ""
		taskStatus := strings.ToLower(strings.TrimSpace(stringFromAny(task["status"])))
		if chatGPTWebConversationStatusFailed(taskStatus) {
			taskTerminal = true
			taskFailureStatus = taskStatus
		} else if chatGPTWebTerminalMessageStatus(taskStatus) {
			taskTerminal = true
		}
		if message == nil {
			state.appendTarget(ChatGPTWebImageTaskTarget{TaskID: taskID, ResponseMessageID: responseMessageID, Terminal: taskTerminal})
			if taskTerminal {
				state.Terminal++
				if taskFailureStatus != "" {
					snapshot.FailureStatus = chatGPTWebPreferredImageFailure(snapshot.FailureStatus, taskFailureStatus)
				}
			}
			continue
		}
		role, _ := webMessageImageContext(message)
		if role != "" && !webMessageCanContainGeneratedImage(role) {
			state.appendTarget(ChatGPTWebImageTaskTarget{TaskID: taskID, ResponseMessageID: responseMessageID, Terminal: taskTerminal})
			if taskTerminal {
				state.Terminal++
				if taskFailureStatus != "" {
					snapshot.FailureStatus = chatGPTWebPreferredImageFailure(snapshot.FailureStatus, taskFailureStatus)
				}
			}
			continue
		}
		messageSnapshot := &ChatGPTWebImageAccumulator{}
		if err := messageSnapshot.captureImageTaskIDs(message, 0); err != nil {
			return ChatGPTWebImageTaskState{}, err
		}
		if err := messageSnapshot.captureReferences(message); err != nil {
			return ChatGPTWebImageTaskState{}, err
		}
		if terminalText, terminalTextValue := chatGPTWebImageTerminalTextReply(message); terminalText && strings.TrimSpace(terminalTextValue) != "" {
			messageSnapshot.replaceAssistantText(terminalTextValue)
			messageSnapshot.assistantTerminalSeen = true
			messageSnapshot.updateTerminalAssistantText()
		}
		mergedSnapshot, err := MergeChatGPTWebImageAccumulators(snapshot, messageSnapshot)
		if err != nil {
			return ChatGPTWebImageTaskState{}, err
		}
		snapshot = mergedSnapshot
		messageTerminal, failureStatus := chatGPTWebImageConversationState(message)
		messageStatus := strings.ToLower(strings.TrimSpace(stringFromAny(message["status"])))
		if failureStatus == "" && chatGPTWebFailureMessageStatus(messageStatus) {
			failureStatus = messageStatus
			messageTerminal = true
		}
		terminal := taskTerminal
		if taskStatus == "" {
			terminal = messageTerminal
		}
		if messageSnapshot.PendingOutput || chatGPTWebImageConversationPending(message) {
			terminal = false
		}
		state.appendTarget(ChatGPTWebImageTaskTarget{TaskID: taskID, ResponseMessageID: responseMessageID, Terminal: terminal})
		if terminal {
			state.Terminal++
			if failureStatus == "" {
				failureStatus = taskFailureStatus
			}
			if failureStatus != "" {
				snapshot.FailureStatus = chatGPTWebPreferredImageFailure(snapshot.FailureStatus, failureStatus)
			}
		}
	}
	snapshot.Terminal = state.AllTerminal()
	accumulator.FileIDs = snapshot.FileIDs
	accumulator.SedimentIDs = snapshot.SedimentIDs
	accumulator.References = snapshot.References
	accumulator.TaskIDs = snapshot.TaskIDs
	accumulator.ResponseMessageIDs = snapshot.ResponseMessageIDs
	accumulator.taskSet = snapshot.taskSet
	accumulator.responseMessageSet = snapshot.responseMessageSet
	accumulator.pendingReferenceSet = snapshot.pendingReferenceSet
	accumulator.referenceSet = snapshot.referenceSet
	accumulator.ConversationID = snapshot.ConversationID
	accumulator.Terminal = snapshot.Terminal
	accumulator.FailureStatus = snapshot.FailureStatus
	accumulator.PendingOutput = snapshot.PendingOutput
	accumulator.HiddenOutputSeen = snapshot.HiddenOutputSeen
	accumulator.IncompleteOutputSeen = snapshot.IncompleteOutputSeen
	accumulator.PlaceholderOutputSeen = snapshot.PlaceholderOutputSeen
	accumulator.FinalMessageSeen = snapshot.FinalMessageSeen
	accumulator.assistantTextValue = snapshot.assistantTextValue
	accumulator.assistantTextSeen = snapshot.assistantTextSeen
	accumulator.assistantTerminalSeen = snapshot.assistantTerminalSeen
	accumulator.terminalAssistantText = snapshot.terminalAssistantText
	return state, nil
}

func (state *ChatGPTWebImageTaskState) appendTarget(target ChatGPTWebImageTaskTarget) {
	if state == nil {
		return
	}
	target.TaskID = strings.TrimSpace(target.TaskID)
	target.ResponseMessageID = strings.TrimSpace(target.ResponseMessageID)
	if target.TaskID == "" {
		return
	}
	for index := range state.Targets {
		if state.Targets[index].TaskID == target.TaskID {
			if state.Targets[index].ResponseMessageID == "" {
				state.Targets[index].ResponseMessageID = target.ResponseMessageID
			}
			if target.Terminal && !state.Targets[index].Terminal {
				state.Targets[index].Terminal = true
			}
			return
		}
	}
	state.Targets = append(state.Targets, target)
}

// ChatGPTWebImageTasksNextCursor returns the next cursor from one official
// paginated task response. An absent cursor terminates pagination.
func ChatGPTWebImageTasksNextCursor(payload []byte) (string, bool, error) {
	var root map[string]any
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.UseNumber()
	if err := decoder.Decode(&root); err != nil {
		return "", false, fmt.Errorf("decode chatgpt web image task cursor: %w", err)
	}
	for _, candidate := range []map[string]any{root, mapFromAny(root["pagination"]), mapFromAny(root["page_info"])} {
		if candidate == nil {
			continue
		}
		for _, key := range []string{"next_cursor", "nextCursor", "cursor"} {
			if cursor := strings.TrimSpace(stringFromAny(candidate[key])); cursor != "" {
				return cursor, true, nil
			}
		}
	}
	return "", false, nil
}

func mapFromAny(value any) map[string]any {
	result, _ := value.(map[string]any)
	return result
}

func chatGPTWebImageTaskMessage(task map[string]any) (map[string]any, bool) {
	message, _ := task["image_gen_message"].(map[string]any)
	if message != nil {
		return message, true
	}
	// The official web client classifies pending image tasks by their ID before
	// image_gen_message is available in the paginated task response.
	if strings.HasPrefix(strings.ToLower(chatGPTWebImageTaskID(task)), "imagegen_") {
		return nil, true
	}
	for _, key := range []string{"type", "task_type"} {
		if strings.EqualFold(strings.TrimSpace(stringFromAny(task[key])), "image_gen") {
			return nil, true
		}
	}
	if chatGPTWebImageMetadataActivity(task) {
		return nil, true
	}
	metadata, _ := task["metadata"].(map[string]any)
	if chatGPTWebImageMetadataActivity(metadata) {
		return nil, true
	}
	return nil, false
}

func chatGPTWebImageTaskMatchesConversation(task map[string]any, conversationID string) bool {
	for _, key := range []string{"conversation_id", "original_conversation_id"} {
		if strings.TrimSpace(stringFromAny(task[key])) == conversationID {
			return true
		}
	}
	return false
}

func chatGPTWebImageTaskTurnBoundary(tasks []any, conversationID string, accumulator *ChatGPTWebImageAccumulator) (float64, bool) {
	if accumulator == nil || accumulator.Turn.CreatedAt <= 0 {
		return 0, false
	}
	messageID := strings.TrimSpace(accumulator.Turn.MessageID)
	// Legacy callers without a message ID can only use time. Keep the earliest
	// timestamp cohort so later task batches are not merged into the same turn.
	fallbackCreatedAt := 0.0
	hasFallbackCreatedAt := false
	for _, rawTask := range tasks {
		task, _ := rawTask.(map[string]any)
		if task == nil || !chatGPTWebImageTaskMatchesConversation(task, conversationID) ||
			chatGPTWebImageTaskHasExplicitMismatch(task, accumulator) {
			continue
		}
		if _, imageTask := chatGPTWebImageTaskMessage(task); !imageTask {
			continue
		}
		if messageID != "" {
			_, relationSeen := chatGPTWebImageTaskRelation(task, messageID)
			if relationSeen {
				continue
			}
		}
		createdAt, ok := chatGPTWebImageTaskCreatedAt(task)
		if !ok || createdAt < accumulator.Turn.CreatedAt {
			continue
		}
		if !hasFallbackCreatedAt || createdAt < fallbackCreatedAt {
			fallbackCreatedAt = createdAt
			hasFallbackCreatedAt = true
		}
	}
	return fallbackCreatedAt, hasFallbackCreatedAt
}

func chatGPTWebImageTaskMatchesCurrent(task map[string]any, conversationID string, accumulator *ChatGPTWebImageAccumulator, fallbackCreatedAt float64, hasFallbackCreatedAt bool) bool {
	if task == nil || accumulator == nil {
		return false
	}
	if taskID := chatGPTWebImageTaskID(task); taskID != "" && len(accumulator.TaskIDs) > 0 {
		return imageIdentityContains(accumulator.TaskIDs, taskID)
	}
	messageID := strings.TrimSpace(accumulator.Turn.MessageID)
	if messageID != "" {
		relationMatch, relationSeen := chatGPTWebImageTaskRelation(task, messageID)
		if relationSeen {
			return relationMatch
		}
	}
	if !chatGPTWebImageTaskMatchesConversation(task, conversationID) {
		return false
	}
	return chatGPTWebImageTaskMatchesTurn(task, accumulator.Turn, fallbackCreatedAt, hasFallbackCreatedAt)
}

func chatGPTWebImageTaskHasExplicitMismatch(task map[string]any, accumulator *ChatGPTWebImageAccumulator) bool {
	if task == nil || accumulator == nil {
		return false
	}
	if taskID := chatGPTWebImageTaskID(task); taskID != "" && len(accumulator.TaskIDs) > 0 {
		return !imageIdentityContains(accumulator.TaskIDs, taskID)
	}
	messageID := strings.TrimSpace(accumulator.Turn.MessageID)
	if messageID == "" {
		return false
	}
	matched, seen := chatGPTWebImageTaskRelation(task, messageID)
	return seen && !matched
}

func imageIdentityContains(values []string, value string) bool {
	value = strings.TrimSpace(value)
	for _, candidate := range values {
		if candidate == value {
			return true
		}
	}
	return false
}

func chatGPTWebImageTaskMatchesTurn(task map[string]any, turn ChatGPTWebImageTurn, fallbackCreatedAt float64, hasFallbackCreatedAt bool) bool {
	messageID := strings.TrimSpace(turn.MessageID)
	if messageID != "" {
		relationMatch, relationSeen := chatGPTWebImageTaskRelation(task, messageID)
		if relationSeen {
			return relationMatch
		}
	}
	if turn.CreatedAt <= 0 {
		return true
	}
	if !hasFallbackCreatedAt {
		return false
	}
	createdAt, ok := chatGPTWebImageTaskCreatedAt(task)
	return ok && createdAt == fallbackCreatedAt
}

func chatGPTWebImageTaskRelation(task map[string]any, messageID string) (bool, bool) {
	relationSeen := false
	for _, candidate := range chatGPTWebImageTaskObjects(task) {
		for _, key := range []string{"original_conversation_user_message_id", "parent_message_id", "request_message_id", "source_message_id", "original_message_id"} {
			relationID := strings.TrimSpace(stringFromAny(candidate[key]))
			if relationID == "" {
				continue
			}
			relationSeen = true
			if messageID != "" && relationID == messageID {
				return true, true
			}
		}
	}
	return false, relationSeen
}

func chatGPTWebImageTaskID(task map[string]any) string {
	for _, candidate := range chatGPTWebImageTaskObjects(task) {
		for _, key := range []string{"task_id", "image_gen_task_id"} {
			if value := strings.TrimSpace(stringFromAny(candidate[key])); value != "" {
				return value
			}
		}
	}
	return ""
}

func chatGPTWebImageTaskResponseMessageID(task map[string]any) string {
	for _, candidate := range chatGPTWebImageTaskObjects(task) {
		if value := strings.TrimSpace(stringFromAny(candidate["response_message_id"])); value != "" {
			return value
		}
	}
	return ""
}

func chatGPTWebImageTaskCreatedAt(task map[string]any) (float64, bool) {
	for _, candidate := range chatGPTWebImageTaskObjects(task) {
		for _, key := range []string{"create_time", "created_at", "created_time", "created_ts"} {
			if createdAt, ok := chatGPTWebConversationCreateTime(candidate[key]); ok {
				return createdAt, true
			}
		}
	}
	return 0, false
}

func chatGPTWebImageTaskObjects(task map[string]any) []map[string]any {
	objects := []map[string]any{task}
	if metadata, _ := task["metadata"].(map[string]any); metadata != nil {
		objects = append(objects, metadata)
	}
	message, _ := task["image_gen_message"].(map[string]any)
	if message == nil {
		return objects
	}
	objects = append(objects, message)
	if metadata, _ := message["metadata"].(map[string]any); metadata != nil {
		objects = append(objects, metadata)
	}
	return objects
}
