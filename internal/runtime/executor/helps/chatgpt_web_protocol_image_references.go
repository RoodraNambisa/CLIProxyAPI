package helps

import (
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
)

func (accumulator *ChatGPTWebImageAccumulator) captureReferences(value any) error {
	accumulator.captureImageUsageMessage(value)
	if err := accumulator.captureReferencesAt(value, "", 0, false); err != nil {
		return err
	}
	accumulator.applyImageUsageParts()
	accumulator.sortReferences()
	return nil
}

func (accumulator *ChatGPTWebImageAccumulator) captureReferencesAt(value any, field string, generationIndex int, hasGenerationIndex bool) error {
	switch typed := value.(type) {
	case map[string]any:
		if chatGPTWebAuxiliaryImagePath(stringFromAny(typed["p"])) {
			return nil
		}
		if chatGPTWebImageVisuallyHidden(typed) {
			accumulator.HiddenOutputSeen = true
			return nil
		}
		if index, ok := chatGPTWebImageGenerationIndex(typed); ok {
			generationIndex = index
			hasGenerationIndex = true
		}
		if pointer, ok := typed["asset_pointer"].(string); ok {
			if chatGPTWebImageNoAuthPlaceholder(typed) {
				accumulator.PlaceholderOutputSeen = true
				accumulator.clearPendingImagePointer(pointer)
			} else if chatGPTWebImagePointerIncomplete(typed) {
				accumulator.IncompleteOutputSeen = true
				accumulator.markPendingImagePointer(pointer)
			} else if err := accumulator.appendImagePointerWithGeneration(pointer, generationIndex, hasGenerationIndex, chatGPTWebImageAnimationFromPart(typed)); err != nil {
				return err
			}
			// An image part owns its output. Generation metadata may contain a
			// spritesheet and playback variants, which are not extra results.
			if stringFromAny(typed["content_type"]) == "image_asset_pointer" {
				return nil
			}
		}
		path := strings.ToLower(strings.TrimSpace(stringFromAny(typed["p"])))
		if strings.HasSuffix(path, "/asset_pointer") {
			if err := accumulator.appendImagePointerWithGeneration(stringFromAny(typed["v"]), generationIndex, hasGenerationIndex); err != nil {
				return err
			}
		}
		keys := make([]string, 0, len(typed))
		for key := range typed {
			if key != "asset_pointer" && !chatGPTWebAuxiliaryImageField(key) {
				keys = append(keys, key)
			}
		}
		sort.Strings(keys)
		for _, key := range keys {
			childField := ""
			if chatGPTWebImageReferenceField(key) {
				childField = strings.ToLower(strings.TrimSpace(key))
			}
			switch typed[key].(type) {
			case map[string]any, []any:
				if err := accumulator.captureReferencesAt(typed[key], childField, generationIndex, hasGenerationIndex); err != nil {
					return err
				}
			case string:
				if childField != "" {
					if err := accumulator.captureReferencesAt(typed[key], childField, generationIndex, hasGenerationIndex); err != nil {
						return err
					}
				}
			}
		}
	case []any:
		for _, item := range typed {
			if err := accumulator.captureReferencesAt(item, field, generationIndex, hasGenerationIndex); err != nil {
				return err
			}
		}
	case string:
		if kind := chatGPTWebImageReferenceKind(field); kind != "" {
			return accumulator.appendImageFieldReferenceWithGeneration(kind, typed, generationIndex, hasGenerationIndex)
		}
		if field != "" {
			return accumulator.appendImagePointerWithGeneration(typed, generationIndex, hasGenerationIndex)
		}
	}
	return nil
}

func chatGPTWebImageReferenceField(key string) bool {
	switch strings.ToLower(strings.TrimSpace(key)) {
	case "asset", "file_id", "image_id", "parts", "sediment_id":
		return true
	default:
		return false
	}
}

func chatGPTWebAuxiliaryImageField(key string) bool {
	switch key {
	case "spritesheet", "gif_speed_variants", "watermarked_gif_speed_variants":
		return true
	}
	return false
}

func chatGPTWebAuxiliaryImagePath(path string) bool {
	for _, segment := range strings.Split(path, "/") {
		if chatGPTWebAuxiliaryImageField(segment) {
			return true
		}
	}
	return false
}

func chatGPTWebImageReferenceKind(field string) string {
	switch strings.ToLower(strings.TrimSpace(field)) {
	case "file_id", "image_id":
		return "file"
	case "sediment_id":
		return "sediment"
	default:
		return ""
	}
}

func (accumulator *ChatGPTWebImageAccumulator) appendImageFieldReference(kind, value string) error {
	return accumulator.appendImageFieldReferenceWithGeneration(kind, value, 0, false)
}

func (accumulator *ChatGPTWebImageAccumulator) appendImageFieldReferenceWithGeneration(kind, value string, generationIndex int, hasGenerationIndex bool) error {
	if pointerKind, id := chatGPTWebImagePointerKindID(value); pointerKind != "" {
		return accumulator.appendReferenceWithMetadata(ChatGPTWebImageReference{Kind: pointerKind, ID: id, GenerationIndex: generationIndex, HasGenerationIndex: hasGenerationIndex})
	}
	value = strings.TrimSpace(value)
	if !chatGPTWebImageReferenceIDPattern.MatchString(value) {
		return nil
	}
	return accumulator.appendReferenceWithMetadata(ChatGPTWebImageReference{Kind: kind, ID: value, GenerationIndex: generationIndex, HasGenerationIndex: hasGenerationIndex})
}

func (accumulator *ChatGPTWebImageAccumulator) appendImagePointer(pointer string) error {
	return accumulator.appendImagePointerWithGeneration(pointer, 0, false)
}

func (accumulator *ChatGPTWebImageAccumulator) appendImagePointerWithGeneration(pointer string, generationIndex int, hasGenerationIndex bool, animation ...ChatGPTWebImageAnimation) error {
	kind, id := chatGPTWebImagePointerKindID(pointer)
	if kind == "" {
		return nil
	}
	reference := ChatGPTWebImageReference{Kind: kind, ID: id, GenerationIndex: generationIndex, HasGenerationIndex: hasGenerationIndex}
	if len(animation) > 0 {
		reference.Animation = animation[0]
	}
	return accumulator.appendReferenceWithMetadata(reference)
}

func (accumulator *ChatGPTWebImageAccumulator) appendReference(kind, id string) error {
	return accumulator.appendReferenceWithMetadata(ChatGPTWebImageReference{Kind: kind, ID: id})
}

func (accumulator *ChatGPTWebImageAccumulator) appendReferenceWithMetadata(reference ChatGPTWebImageReference) error {
	reference.ID = strings.TrimSpace(reference.ID)
	reference.Kind = strings.TrimSpace(reference.Kind)
	id := reference.ID
	if id == "" {
		return nil
	}
	accumulator.clearPendingReferenceKey(reference.Kind + "\x00" + id)
	if accumulator.referenceSet == nil {
		accumulator.referenceSet = make(map[string]struct{}, len(accumulator.References)+1)
		for _, existing := range accumulator.References {
			accumulator.referenceSet[existing.Kind+"\x00"+existing.ID] = struct{}{}
		}
	}
	key := reference.Kind + "\x00" + id
	if _, exists := accumulator.referenceSet[key]; exists {
		for index := range accumulator.References {
			existing := &accumulator.References[index]
			if existing.Kind != reference.Kind || existing.ID != id {
				continue
			}
			if reference.HasGenerationIndex && !existing.HasGenerationIndex {
				existing.GenerationIndex, existing.HasGenerationIndex = reference.GenerationIndex, true
			}
			existing.Animation = mergeChatGPTWebImageAnimation(existing.Animation, reference.Animation)
			break
		}
		return nil
	}
	if len(accumulator.References) >= chatGPTWebMaxImageOutputReferences {
		return &ChatGPTWebResponseLimitError{
			Message: fmt.Sprintf("chatgpt web image output exceeds %d references", chatGPTWebMaxImageOutputReferences),
		}
	}
	accumulator.referenceSet[key] = struct{}{}
	accumulator.References = append(accumulator.References, reference)
	if reference.Kind == "sediment" {
		appendUniqueString(&accumulator.SedimentIDs, id)
		return nil
	}
	appendUniqueString(&accumulator.FileIDs, id)
	return nil
}

func (accumulator *ChatGPTWebImageAccumulator) markPendingImagePointer(pointer string) {
	kind, id := chatGPTWebImagePointerKindID(pointer)
	if kind == "" {
		return
	}
	accumulator.markPendingReferenceKey(kind + "\x00" + id)
}

func (accumulator *ChatGPTWebImageAccumulator) clearPendingImagePointer(pointer string) {
	kind, id := chatGPTWebImagePointerKindID(pointer)
	if kind == "" {
		return
	}
	accumulator.clearPendingReferenceKey(kind + "\x00" + id)
}

func (accumulator *ChatGPTWebImageAccumulator) markPendingReferenceKey(key string) {
	if accumulator == nil || key == "" {
		return
	}
	if accumulator.pendingReferenceSet == nil {
		accumulator.pendingReferenceSet = make(map[string]struct{})
	}
	accumulator.pendingReferenceSet[key] = struct{}{}
	accumulator.PendingOutput = true
}

func (accumulator *ChatGPTWebImageAccumulator) clearPendingReferenceKey(key string) {
	if accumulator == nil || key == "" || accumulator.pendingReferenceSet == nil {
		return
	}
	delete(accumulator.pendingReferenceSet, key)
	accumulator.PendingOutput = len(accumulator.pendingReferenceSet) > 0
}

func (accumulator *ChatGPTWebImageAccumulator) sortReferences() {
	if accumulator == nil || len(accumulator.References) == 0 {
		return
	}
	sort.SliceStable(accumulator.References, func(left, right int) bool {
		leftReference := accumulator.References[left]
		rightReference := accumulator.References[right]
		if leftReference.HasGenerationIndex != rightReference.HasGenerationIndex {
			return leftReference.HasGenerationIndex
		}
		return leftReference.HasGenerationIndex && leftReference.GenerationIndex < rightReference.GenerationIndex
	})
	accumulator.FileIDs = accumulator.FileIDs[:0]
	accumulator.SedimentIDs = accumulator.SedimentIDs[:0]
	for _, reference := range accumulator.References {
		if reference.Kind == "sediment" {
			appendUniqueString(&accumulator.SedimentIDs, reference.ID)
		} else {
			appendUniqueString(&accumulator.FileIDs, reference.ID)
		}
	}
}

func (accumulator *ChatGPTWebImageAccumulator) captureImageTaskIDs(value any, depth int) error {
	if accumulator == nil || depth > 10 {
		return nil
	}
	switch typed := value.(type) {
	case map[string]any:
		if taskID := strings.TrimSpace(stringFromAny(typed["image_gen_task_id"])); taskID != "" {
			if err := accumulator.appendTaskID(taskID); err != nil {
				return err
			}
		}
		if typed["task_status"] != nil || typed["final_message"] != nil || typed["image_gen_message"] != nil {
			if err := accumulator.appendTaskID(stringFromAny(typed["task_id"])); err != nil {
				return err
			}
		}
		if err := accumulator.appendResponseMessageID(stringFromAny(typed["response_message_id"])); err != nil {
			return err
		}
		for _, child := range typed {
			switch child.(type) {
			case map[string]any, []any:
				if err := accumulator.captureImageTaskIDs(child, depth+1); err != nil {
					return err
				}
			}
		}
	case []any:
		for _, child := range typed {
			if err := accumulator.captureImageTaskIDs(child, depth+1); err != nil {
				return err
			}
		}
	}
	return nil
}

func (accumulator *ChatGPTWebImageAccumulator) appendTaskID(taskID string) error {
	return appendBoundedImageIdentity(&accumulator.TaskIDs, &accumulator.taskSet, taskID, "tasks")
}

func (accumulator *ChatGPTWebImageAccumulator) appendResponseMessageID(messageID string) error {
	return appendBoundedImageIdentity(&accumulator.ResponseMessageIDs, &accumulator.responseMessageSet, messageID, "response messages")
}

func appendBoundedImageIdentity(values *[]string, valueSet *map[string]struct{}, value, label string) error {
	value = strings.TrimSpace(value)
	if value == "" {
		return nil
	}
	if *valueSet == nil {
		*valueSet = make(map[string]struct{}, len(*values)+1)
		for _, existing := range *values {
			(*valueSet)[existing] = struct{}{}
		}
	}
	if _, exists := (*valueSet)[value]; exists {
		return nil
	}
	if len(*values) >= chatGPTWebMaxImageOutputReferences {
		return &ChatGPTWebResponseLimitError{
			Message: fmt.Sprintf("chatgpt web image output exceeds %d %s", chatGPTWebMaxImageOutputReferences, label),
		}
	}
	(*valueSet)[value] = struct{}{}
	*values = append(*values, value)
	return nil
}

func chatGPTWebImageVisuallyHidden(value map[string]any) bool {
	if value == nil {
		return false
	}
	if value["is_visually_hidden_from_conversation"] == true {
		return true
	}
	metadata, _ := value["metadata"].(map[string]any)
	return metadata != nil && metadata["is_visually_hidden_from_conversation"] == true
}

func chatGPTWebImageGenerationIndex(value map[string]any) (int, bool) {
	if value == nil {
		return 0, false
	}
	if index, ok := chatGPTWebNonnegativeInteger(value["generation_index"]); ok {
		return index, true
	}
	metadata, _ := value["metadata"].(map[string]any)
	if metadata == nil {
		return 0, false
	}
	return chatGPTWebNonnegativeInteger(metadata["generation_index"])
}

func chatGPTWebImageNoAuthPlaceholder(value map[string]any) bool {
	if value == nil {
		return false
	}
	if value["is_no_auth_placeholder"] == true {
		return true
	}
	metadata, _ := value["metadata"].(map[string]any)
	return metadata != nil && metadata["is_no_auth_placeholder"] == true
}

func chatGPTWebImagePointerIncomplete(value map[string]any) bool {
	height, hasHeight := chatGPTWebPositiveNumber(value["height"])
	metadata, _ := value["metadata"].(map[string]any)
	generation, _ := metadata["generation"].(map[string]any)
	generatedHeight, hasGeneratedHeight := chatGPTWebPositiveNumber(generation["height"])
	return hasHeight && hasGeneratedHeight && generatedHeight < height
}

func chatGPTWebNonnegativeInteger(value any) (int, bool) {
	number, ok := chatGPTWebNumber(value)
	if !ok || number < 0 || math.Trunc(number) != number || number > float64(int(^uint(0)>>1)) {
		return 0, false
	}
	return int(number), true
}

func chatGPTWebPositiveNumber(value any) (float64, bool) {
	number, ok := chatGPTWebNumber(value)
	return number, ok && number > 0
}

func chatGPTWebNumber(value any) (float64, bool) {
	var number float64
	var err error
	switch typed := value.(type) {
	case json.Number:
		number, err = typed.Float64()
	case float64:
		number = typed
	case string:
		number, err = strconv.ParseFloat(strings.TrimSpace(typed), 64)
	default:
		return 0, false
	}
	if err != nil || math.IsNaN(number) || math.IsInf(number, 0) {
		return 0, false
	}
	return number, true
}

func chatGPTWebImagePointerKindID(pointer string) (string, string) {
	pointer = strings.TrimSpace(pointer)
	for _, candidate := range []struct {
		prefix string
		kind   string
	}{
		{prefix: "file-service://", kind: "file"},
		{prefix: "sediment://", kind: "sediment"},
	} {
		if strings.HasPrefix(strings.ToLower(pointer), candidate.prefix) {
			id := strings.TrimSpace(pointer[len(candidate.prefix):])
			if chatGPTWebImageReferenceIDPattern.MatchString(id) {
				return candidate.kind, id
			}
			return "", ""
		}
	}
	if chatGPTWebImageFileIDPattern.MatchString(pointer) {
		return "file", pointer
	}
	return "", ""
}

func chatGPTWebContainsImageReference(value any) bool {
	return chatGPTWebContainsImageReferenceAt(value, "")
}

func chatGPTWebContainsImageReferenceAt(value any, field string) bool {
	switch typed := value.(type) {
	case string:
		if chatGPTWebImageReferenceKind(field) != "" {
			if kind, _ := chatGPTWebImagePointerKindID(typed); kind != "" {
				return true
			}
			return chatGPTWebImageReferenceIDPattern.MatchString(strings.TrimSpace(typed))
		}
		if field == "" {
			return false
		}
		kind, _ := chatGPTWebImagePointerKindID(typed)
		return kind != ""
	case map[string]any:
		if chatGPTWebAuxiliaryImagePath(stringFromAny(typed["p"])) {
			return false
		}
		if pointer, ok := typed["asset_pointer"].(string); ok {
			kind, _ := chatGPTWebImagePointerKindID(pointer)
			if kind != "" {
				return true
			}
		}
		path := strings.ToLower(strings.TrimSpace(stringFromAny(typed["p"])))
		if strings.HasSuffix(path, "/asset_pointer") {
			kind, _ := chatGPTWebImagePointerKindID(stringFromAny(typed["v"]))
			if kind != "" {
				return true
			}
		}
		for key, item := range typed {
			childField := ""
			if chatGPTWebImageReferenceField(key) {
				childField = strings.ToLower(strings.TrimSpace(key))
			}
			if key != "asset_pointer" && !chatGPTWebAuxiliaryImageField(key) && chatGPTWebContainsImageReferenceAt(item, childField) {
				return true
			}
		}
	case []any:
		for _, item := range typed {
			if chatGPTWebContainsImageReferenceAt(item, field) {
				return true
			}
		}
	}
	return false
}

func chatGPTWebRelevantImageReference(role string, imageTool bool, value any) bool {
	if !chatGPTWebContainsImageReference(value) {
		return false
	}
	if !strings.EqualFold(strings.TrimSpace(role), "assistant") || imageTool {
		return true
	}
	return chatGPTWebContainsStructuredImageReference(value)
}

func chatGPTWebContainsStructuredImageReference(value any) bool {
	switch typed := value.(type) {
	case map[string]any:
		if pointer, ok := typed["asset_pointer"].(string); ok {
			kind, _ := chatGPTWebImagePointerKindID(pointer)
			if kind != "" {
				return true
			}
		}
		path := strings.ToLower(strings.TrimSpace(stringFromAny(typed["p"])))
		if strings.HasSuffix(path, "/asset_pointer") {
			kind, _ := chatGPTWebImagePointerKindID(stringFromAny(typed["v"]))
			if kind != "" {
				return true
			}
		}
		for key, item := range typed {
			if kind := chatGPTWebImageReferenceKind(key); kind != "" {
				value, ok := item.(string)
				if !ok {
					continue
				}
				if pointerKind, _ := chatGPTWebImagePointerKindID(value); pointerKind != "" || chatGPTWebImageReferenceIDPattern.MatchString(strings.TrimSpace(value)) {
					return true
				}
			}
		}
		for key, item := range typed {
			if key != "asset_pointer" && chatGPTWebContainsStructuredImageReference(item) {
				return true
			}
		}
	case []any:
		for _, item := range typed {
			if chatGPTWebContainsStructuredImageReference(item) {
				return true
			}
		}
	}
	return false
}
