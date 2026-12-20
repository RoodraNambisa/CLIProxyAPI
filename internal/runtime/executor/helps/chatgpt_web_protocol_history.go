package helps

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
)

// CaptureChatGPTWebImageConversation extracts image outputs from a fetched
// conversation document using the same explicit tool-output boundary.
func CaptureChatGPTWebImageConversation(payload []byte, accumulator *ChatGPTWebImageAccumulator) error {
	if accumulator == nil {
		return errors.New("chatgpt web image accumulator is nil")
	}
	var root map[string]any
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.UseNumber()
	if err := decoder.Decode(&root); err != nil {
		return fmt.Errorf("decode chatgpt web conversation: %w", err)
	}
	mapping, _ := root["mapping"].(map[string]any)
	messages, turnPresent := chatGPTWebCurrentConversationTurn(root, mapping, accumulator.Turn)
	snapshot := &ChatGPTWebImageAccumulator{Turn: accumulator.Turn}
	for _, taskID := range accumulator.TaskIDs {
		if err := snapshot.appendTaskID(taskID); err != nil {
			return err
		}
	}
	for _, messageID := range accumulator.ResponseMessageIDs {
		if err := snapshot.appendResponseMessageID(messageID); err != nil {
			return err
		}
	}
	hasRelevantMessage := false
	hasImageMessage := false
	hasPendingImage := false
	imageTurnTerminal := false
	turnTerminal := false
	rootFailureDetected := false
	for _, message := range messages {
		if err := snapshot.captureImageTaskIDs(message, 0); err != nil {
			return err
		}
		role, imageTool := webMessageImageContext(message)
		terminalText, terminalTextValue := chatGPTWebImageTerminalTextReply(message)
		terminal, failureStatus := chatGPTWebImageConversationState(message)
		if !webMessageCanContainGeneratedImage(role) || (!imageTool && !terminalText && failureStatus == "") {
			continue
		}
		hasRelevantMessage = true
		if imageTool {
			imageTurnTerminal = terminal
			hasImageMessage = true
			if err := snapshot.captureReferences(message); err != nil {
				return err
			}
		}
		if failureStatus != "" {
			snapshot.FailureStatus = chatGPTWebPreferredImageFailure(snapshot.FailureStatus, failureStatus)
		} else if imageTool {
			hasPendingImage = hasPendingImage || snapshot.PendingOutput || chatGPTWebImageConversationPending(message)
		} else if terminalText {
			turnTerminal = turnTerminal || terminal
			if strings.TrimSpace(terminalTextValue) != "" {
				snapshot.replaceAssistantText(terminalTextValue)
				snapshot.assistantTerminalSeen = snapshot.assistantTerminalSeen || terminal
				snapshot.updateTerminalAssistantText()
			}
		}
	}
	if len(mapping) == 0 || turnPresent {
		rootState := make(map[string]any, len(root))
		for key, value := range root {
			if key != "mapping" {
				rootState[key] = value
			}
		}
		rootTerminal, rootFailure := chatGPTWebImageConversationState(rootState)
		if rootFailure != "" {
			snapshot.FailureStatus = chatGPTWebPreferredImageFailure(snapshot.FailureStatus, rootFailure)
			rootFailureDetected = true
		} else if !hasRelevantMessage {
			snapshot.Terminal = rootTerminal
		}
	}
	if snapshot.FailureStatus != "" {
		snapshot.assistantTerminalSeen = false
		snapshot.terminalAssistantText = false
		snapshot.Terminal = rootFailureDetected || !hasPendingImage
	} else if hasRelevantMessage {
		hasPendingImage = hasPendingImage || snapshot.PendingOutput
		snapshot.Terminal = !hasPendingImage && (turnTerminal || hasImageMessage && imageTurnTerminal)
	}
	accumulator.TaskIDs = snapshot.TaskIDs
	accumulator.ResponseMessageIDs = snapshot.ResponseMessageIDs
	accumulator.FileIDs = snapshot.FileIDs
	accumulator.SedimentIDs = snapshot.SedimentIDs
	accumulator.References = snapshot.References
	accumulator.taskSet = snapshot.taskSet
	accumulator.responseMessageSet = snapshot.responseMessageSet
	accumulator.pendingReferenceSet = snapshot.pendingReferenceSet
	accumulator.referenceSet = snapshot.referenceSet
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
	return nil
}

func chatGPTWebImageConversationPending(root map[string]any) bool {
	pending := false
	var visit func(any)
	visit = func(value any) {
		if pending {
			return
		}
		switch typed := value.(type) {
		case map[string]any:
			if chatGPTWebImageGhostriderStatus(typed) == "intermediate" {
				pending = true
				return
			}
			for key, item := range typed {
				switch strings.ToLower(strings.TrimSpace(key)) {
				case "status", "state":
					switch strings.ToLower(strings.TrimSpace(stringFromAny(item))) {
					case "pending", "queued", "running", "in_progress", "processing", "started",
						"created", "intermediate", "finalizing", "undetermined", "skipping":
						pending = true
						return
					}
				}
				switch item.(type) {
				case map[string]any, []any:
					visit(item)
				}
			}
		case []any:
			for _, item := range typed {
				visit(item)
			}
		}
	}
	visit(root)
	return pending
}

type chatGPTWebConversationMessage struct {
	id           string
	parent       string
	createdAt    float64
	hasCreatedAt bool
	message      map[string]any
}

func chatGPTWebCurrentConversationTurn(root, mapping map[string]any, turn ChatGPTWebImageTurn) ([]map[string]any, bool) {
	currentNode := strings.TrimSpace(stringFromAny(root["current_node"]))
	turnMessageID := strings.TrimSpace(turn.MessageID)
	ordered := make([]chatGPTWebConversationMessage, 0, len(mapping))
	if currentNode != "" {
		if _, ok := mapping[currentNode]; ok {
			visited := make(map[string]struct{}, len(mapping))
			for nodeID := currentNode; nodeID != "" && len(visited) < len(mapping); {
				if _, seen := visited[nodeID]; seen {
					break
				}
				visited[nodeID] = struct{}{}
				node, _ := mapping[nodeID].(map[string]any)
				if node == nil {
					break
				}
				if message, _ := node["message"].(map[string]any); message != nil {
					ordered = append(ordered, chatGPTWebConversationMessage{
						id:      nodeID,
						parent:  strings.TrimSpace(stringFromAny(node["parent"])),
						message: message,
					})
				}
				nodeID = strings.TrimSpace(stringFromAny(node["parent"]))
			}
			for left, right := 0, len(ordered)-1; left < right; left, right = left+1, right-1 {
				ordered[left], ordered[right] = ordered[right], ordered[left]
			}
			turnStart := chatGPTWebConversationTurnStart(ordered, turnMessageID)
			if turnMessageID != "" && turnStart < 0 {
				return nil, false
			}
			if turnStart < 0 {
				messages := make([]map[string]any, 0, len(ordered))
				for _, candidate := range ordered {
					messages = append(messages, candidate.message)
				}
				return messages, true
			}
			messages := make([]map[string]any, 0, len(ordered)-turnStart-1)
			for _, candidate := range ordered[turnStart+1:] {
				if chatGPTWebConversationMessageRole(candidate.message) == "user" {
					break
				}
				messages = append(messages, candidate.message)
			}
			return messages, true
		}
	}
	for id, rawNode := range mapping {
		node, _ := rawNode.(map[string]any)
		message, _ := node["message"].(map[string]any)
		if message == nil {
			continue
		}
		createdAt, hasCreatedAt := chatGPTWebConversationCreateTime(message["create_time"])
		ordered = append(ordered, chatGPTWebConversationMessage{
			id:           id,
			parent:       strings.TrimSpace(stringFromAny(node["parent"])),
			createdAt:    createdAt,
			hasCreatedAt: hasCreatedAt,
			message:      message,
		})
	}
	sort.SliceStable(ordered, func(i, j int) bool {
		if ordered[i].hasCreatedAt != ordered[j].hasCreatedAt {
			return !ordered[i].hasCreatedAt
		}
		if ordered[i].createdAt == ordered[j].createdAt {
			leftTarget := chatGPTWebConversationMessageID(ordered[i]) == turnMessageID
			rightTarget := chatGPTWebConversationMessageID(ordered[j]) == turnMessageID
			if leftTarget != rightTarget {
				return leftTarget
			}
			return ordered[i].id < ordered[j].id
		}
		return ordered[i].createdAt < ordered[j].createdAt
	})

	turnStart := chatGPTWebConversationTurnStart(ordered, turnMessageID)
	if turnMessageID != "" {
		if turnStart < 0 {
			return nil, false
		}
		messages := make([]map[string]any, 0, len(ordered)-1)
		orderedFallbackOpen := false
		nearestUsers := make(map[string]string, len(mapping))
		for index, candidate := range ordered {
			candidateID := chatGPTWebConversationMessageID(candidate)
			if candidateID == turnMessageID {
				orderedFallbackOpen = true
				continue
			}
			role := chatGPTWebConversationMessageRole(candidate.message)
			nearestUser := chatGPTWebConversationNearestUser(mapping, candidate.id, nearestUsers)
			if nearestUser == turnMessageID {
				messages = append(messages, candidate.message)
				continue
			}
			if index < turnStart {
				continue
			}
			if role == "user" {
				orderedFallbackOpen = false
				continue
			}
			if nearestUser == "" && orderedFallbackOpen {
				messages = append(messages, candidate.message)
			}
		}
		return messages, true
	}
	if turnStart < 0 {
		messages := make([]map[string]any, 0, len(ordered))
		for _, candidate := range ordered {
			messages = append(messages, candidate.message)
		}
		return messages, true
	}
	messages := make([]map[string]any, 0, len(ordered)-turnStart-1)
	for _, candidate := range ordered[turnStart+1:] {
		if chatGPTWebConversationMessageRole(candidate.message) == "user" {
			break
		}
		messages = append(messages, candidate.message)
	}
	return messages, true
}

func chatGPTWebConversationMessageID(candidate chatGPTWebConversationMessage) string {
	if id := strings.TrimSpace(candidate.id); id != "" {
		return id
	}
	return strings.TrimSpace(stringFromAny(candidate.message["id"]))
}

func chatGPTWebConversationNearestUser(mapping map[string]any, nodeID string, cache map[string]string) string {
	nodeID = strings.TrimSpace(nodeID)
	if nearest, exists := cache[nodeID]; exists {
		return nearest
	}
	path := make([]string, 0, 8)
	visited := make(map[string]struct{}, 8)
	nearest := ""
	for nodeID != "" && len(visited) < len(mapping) {
		if cached, exists := cache[nodeID]; exists {
			nearest = cached
			break
		}
		if _, seen := visited[nodeID]; seen {
			break
		}
		visited[nodeID] = struct{}{}
		path = append(path, nodeID)
		node, _ := mapping[nodeID].(map[string]any)
		if node == nil {
			break
		}
		message, _ := node["message"].(map[string]any)
		if chatGPTWebConversationMessageRole(message) == "user" {
			nearest = strings.TrimSpace(stringFromAny(message["id"]))
			if nearest == "" {
				nearest = nodeID
			}
			break
		}
		nodeID = strings.TrimSpace(stringFromAny(node["parent"]))
	}
	for _, pathNode := range path {
		cache[pathNode] = nearest
	}
	return nearest
}

func chatGPTWebConversationTurnStart(messages []chatGPTWebConversationMessage, messageID string) int {
	messageID = strings.TrimSpace(messageID)
	lastUser := -1
	for index, candidate := range messages {
		author, _ := candidate.message["author"].(map[string]any)
		if !strings.EqualFold(strings.TrimSpace(stringFromAny(author["role"])), "user") {
			continue
		}
		candidateID := strings.TrimSpace(candidate.id)
		if candidateID == "" {
			candidateID = strings.TrimSpace(stringFromAny(candidate.message["id"]))
		}
		if messageID != "" && candidateID == messageID {
			return index
		}
		lastUser = index
	}
	if messageID != "" {
		return -1
	}
	return lastUser
}

func chatGPTWebConversationMessageRole(message map[string]any) string {
	author, _ := message["author"].(map[string]any)
	return strings.ToLower(strings.TrimSpace(stringFromAny(author["role"])))
}

func chatGPTWebConversationCreateTime(value any) (float64, bool) {
	var number float64
	var err error
	switch typed := value.(type) {
	case float64:
		number = typed
	case json.Number:
		number, err = typed.Float64()
	case string:
		trimmed := strings.TrimSpace(typed)
		number, err = strconv.ParseFloat(trimmed, 64)
		if err != nil {
			parsed, timeErr := time.Parse(time.RFC3339Nano, trimmed)
			if timeErr != nil {
				return 0, false
			}
			number = float64(parsed.UnixNano()) / 1e9
			err = nil
		}
	default:
		return 0, false
	}
	if err != nil || number <= 0 || math.IsNaN(number) || math.IsInf(number, 0) {
		return 0, false
	}
	return number, true
}

func chatGPTWebImageOuterFailure(event map[string]any) (bool, string) {
	eventType := strings.ToLower(strings.TrimSpace(stringFromAny(event["type"])))
	response, _ := event["response"].(map[string]any)
	for _, value := range []any{event["error"], response["error"]} {
		if chatGPTWebTruthy(value) {
			return true, chatGPTWebStructuredFailureText(value)
		}
	}
	if eventType == "response.failed" || eventType == "response.incomplete" {
		for _, value := range []any{response["error"], event["error"], response["incomplete_details"], event["incomplete_details"]} {
			if detail := chatGPTWebStructuredFailureText(value); detail != "" {
				return true, detail
			}
		}
		return true, strings.ReplaceAll(eventType, ".", " ")
	}
	if eventType == "error" {
		return true, chatGPTWebStructuredFailureText(event["error"])
	}
	return false, ""
}

func chatGPTWebImageOuterModeration(event map[string]any) bool {
	eventType := strings.ToLower(strings.TrimSpace(stringFromAny(event["type"])))
	if eventType == "moderation" {
		moderation, _ := event["moderation_response"].(map[string]any)
		if moderation["blocked"] == true {
			return true
		}
	}
	response, _ := event["response"].(map[string]any)
	for _, value := range []any{event["error"], response["error"], event["incomplete_details"], response["incomplete_details"]} {
		if chatGPTWebImageStructuredModeration(value, 0) {
			return true
		}
	}
	return false
}

func chatGPTWebStructuredFailureText(value any) string {
	switch typed := value.(type) {
	case string:
		return strings.TrimSpace(typed)
	case map[string]any:
		for _, key := range []string{"message", "detail", "reason", "code", "type", "error", "incomplete_details"} {
			if detail := chatGPTWebStructuredFailureText(typed[key]); detail != "" {
				return detail
			}
		}
		if len(typed) > 0 {
			if encoded, err := json.Marshal(typed); err == nil {
				return string(encoded)
			}
		}
	case []any:
		for _, item := range typed {
			if detail := chatGPTWebStructuredFailureText(item); detail != "" {
				return detail
			}
		}
	}
	return ""
}

func chatGPTWebTruthy(value any) bool {
	switch typed := value.(type) {
	case nil:
		return false
	case bool:
		return typed
	case string:
		return typed != ""
	case json.Number:
		valueFloat, err := typed.Float64()
		return err == nil && valueFloat != 0
	case float64:
		return typed != 0
	case map[string]any:
		return len(typed) > 0
	case []any:
		return len(typed) > 0
	default:
		return true
	}
}
