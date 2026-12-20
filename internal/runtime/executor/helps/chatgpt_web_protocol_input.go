package helps

import (
	"fmt"
	"strings"
)

func validateChatGPTWebRequestControls(root map[string]any) error {
	for _, field := range []string{
		"previous_response_id",
		"conversation",
		"max_output_tokens",
		"max_tool_calls",
		"temperature",
		"top_p",
		"truncation",
	} {
		value, exists := root[field]
		if !exists || value == nil {
			continue
		}
		if text, ok := value.(string); ok && strings.TrimSpace(text) == "" {
			continue
		}
		return &ChatGPTWebUnsupportedRequestError{
			Message: fmt.Sprintf("chatgpt web does not support Responses field %q", field),
		}
	}
	if background, exists := root["background"].(bool); exists && background {
		return &ChatGPTWebUnsupportedRequestError{
			Message: `chatgpt web does not support Responses field "background"`,
		}
	}
	if serviceTier := strings.ToLower(strings.TrimSpace(stringFromAny(root["service_tier"]))); serviceTier != "" &&
		serviceTier != "auto" && serviceTier != "default" {
		return &ChatGPTWebUnsupportedRequestError{
			Message: fmt.Sprintf("chatgpt web does not support service_tier %q", serviceTier),
		}
	}
	if reasoning, ok := root["reasoning"].(map[string]any); ok {
		if summary := strings.TrimSpace(stringFromAny(reasoning["summary"])); summary != "" && !strings.EqualFold(summary, "auto") {
			return &ChatGPTWebUnsupportedRequestError{
				Message: fmt.Sprintf("chatgpt web does not support reasoning summary %q", summary),
			}
		}
	}
	if text, ok := root["text"].(map[string]any); ok {
		if verbosity := strings.TrimSpace(stringFromAny(text["verbosity"])); verbosity != "" {
			return &ChatGPTWebUnsupportedRequestError{
				Message: fmt.Sprintf("chatgpt web does not support text verbosity %q", verbosity),
			}
		}
	}
	return nil
}

func chatGPTWebSpecialToolChoice(choice map[string]any) string {
	typeName := strings.ToLower(strings.TrimSpace(stringFromAny(choice["type"])))
	switch typeName {
	case "image_generation":
		return "image"
	case "web_search", "web_search_preview", "web_search_preview_2025_03_11":
		return "search"
	case "function":
		if chatGPTWebFunctionName(choice) == "image_gen.imagegen" {
			return "image"
		}
		return ""
	case "namespace":
		if strings.EqualFold(strings.TrimSpace(stringFromAny(choice["name"])), "image_gen") {
			return "image"
		}
		return ""
	default:
		return ""
	}
}

func chatGPTWebFunctionName(tool map[string]any) string {
	name := strings.ToLower(strings.TrimSpace(stringFromAny(tool["name"])))
	if function, ok := tool["function"].(map[string]any); ok {
		name = strings.ToLower(strings.TrimSpace(stringFromAny(function["name"])))
	}
	return name
}

func chatGPTWebImageNamespaceMember(tool map[string]any) map[string]any {
	members, _ := tool["tools"].([]any)
	for _, rawMember := range members {
		member, ok := rawMember.(map[string]any)
		if !ok || !strings.EqualFold(strings.TrimSpace(stringFromAny(member["type"])), "function") {
			continue
		}
		if chatGPTWebFunctionName(member) == "imagegen" {
			return member
		}
	}
	return nil
}

func messagesFromResponsesInput(input any) ([]ChatGPTWebMessage, error) {
	switch value := input.(type) {
	case string:
		if strings.TrimSpace(value) == "" {
			return nil, nil
		}
		return []ChatGPTWebMessage{{Role: "user", Parts: []ChatGPTWebContentPart{{Text: value}}}}, nil
	case map[string]any:
		if message, ok := messageFromResponsesItem(value); ok {
			return []ChatGPTWebMessage{message}, nil
		}
		return nil, unsupportedChatGPTWebInputItem(value)
	case []any:
		if allContentParts(value) {
			parts := contentPartsFromAny(value)
			if len(parts) > 0 {
				return []ChatGPTWebMessage{{Role: "user", Parts: parts}}, nil
			}
			return nil, nil
		}
		messages := make([]ChatGPTWebMessage, 0, len(value))
		for _, rawItem := range value {
			item, ok := rawItem.(map[string]any)
			if !ok {
				return nil, &ChatGPTWebUnsupportedRequestError{
					Message: fmt.Sprintf("chatgpt web does not support Responses input item %T", rawItem),
				}
			}
			if message, okMessage := messageFromResponsesItem(item); okMessage {
				messages = append(messages, message)
				continue
			}
			return nil, unsupportedChatGPTWebInputItem(item)
		}
		return messages, nil
	case nil:
		return nil, nil
	default:
		return nil, &ChatGPTWebUnsupportedRequestError{
			Message: fmt.Sprintf("chatgpt web does not support Responses input type %T", input),
		}
	}
}

func unsupportedChatGPTWebInputItem(item map[string]any) error {
	typeName := strings.TrimSpace(stringFromAny(item["type"]))
	if typeName == "" {
		typeName = "unknown"
	}
	return &ChatGPTWebUnsupportedRequestError{
		Message: fmt.Sprintf("chatgpt web does not support Responses input item type %q", typeName),
	}
}

func messageFromResponsesItem(item map[string]any) (ChatGPTWebMessage, bool) {
	typeName := strings.ToLower(strings.TrimSpace(stringFromAny(item["type"])))
	if typeName != "" && typeName != "message" && typeName != "input_text" && typeName != "text" && typeName != "input_image" && typeName != "image_url" {
		return ChatGPTWebMessage{}, false
	}
	if content, exists := item["content"]; exists && content != nil && !chatGPTWebContentPartsSupported(content) {
		return ChatGPTWebMessage{}, false
	}
	role := strings.ToLower(strings.TrimSpace(stringFromAny(item["role"])))
	if role == "" {
		role = "user"
	}
	parts := contentPartsFromAny(item["content"])
	if len(parts) == 0 {
		parts = contentPartsFromAny(item)
	}
	if len(parts) == 0 {
		return ChatGPTWebMessage{}, false
	}
	return ChatGPTWebMessage{ID: strings.TrimSpace(stringFromAny(item["id"])), Role: role, Parts: parts}, true
}

func chatGPTWebContentPartsSupported(value any) bool {
	switch typed := value.(type) {
	case string:
		return true
	case []any:
		for _, item := range typed {
			if !chatGPTWebContentPartsSupported(item) {
				return false
			}
		}
		return true
	case map[string]any:
		switch strings.ToLower(strings.TrimSpace(stringFromAny(typed["type"]))) {
		case "", "input_text", "text", "output_text":
			return true
		case "input_image", "image", "image_url":
			return imageURLFromAny(typed["image_url"]) != "" || imageURLFromAny(typed["url"]) != ""
		default:
			return false
		}
	case nil:
		return true
	default:
		return false
	}
}

func allContentParts(values []any) bool {
	if len(values) == 0 {
		return false
	}
	for _, rawValue := range values {
		value, ok := rawValue.(map[string]any)
		if !ok {
			return false
		}
		switch strings.ToLower(strings.TrimSpace(stringFromAny(value["type"]))) {
		case "input_text", "text", "output_text", "input_image", "image", "image_url":
		default:
			return false
		}
	}
	return true
}

func contentPartsFromAny(value any) []ChatGPTWebContentPart {
	switch typed := value.(type) {
	case string:
		if typed == "" {
			return nil
		}
		return []ChatGPTWebContentPart{{Text: typed}}
	case []any:
		parts := make([]ChatGPTWebContentPart, 0, len(typed))
		for _, item := range typed {
			parts = append(parts, contentPartsFromAny(item)...)
		}
		return parts
	case map[string]any:
		typeName := strings.ToLower(strings.TrimSpace(stringFromAny(typed["type"])))
		switch typeName {
		case "input_text", "text", "output_text":
			if text := stringFromAny(typed["text"]); text != "" {
				return []ChatGPTWebContentPart{{Text: text}}
			}
		case "input_image", "image", "image_url":
			imageURL := imageURLFromAny(typed["image_url"])
			if imageURL == "" {
				imageURL = imageURLFromAny(typed["url"])
			}
			if imageURL != "" {
				detail := strings.TrimSpace(stringFromAny(typed["detail"]))
				if detail == "" {
					if imageObject, ok := typed["image_url"].(map[string]any); ok {
						detail = strings.TrimSpace(stringFromAny(imageObject["detail"]))
					}
				}
				return []ChatGPTWebContentPart{{ImageURL: imageURL, ImageDetail: detail}}
			}
		default:
			if text := stringFromAny(typed["text"]); text != "" {
				return []ChatGPTWebContentPart{{Text: text}}
			}
		}
	}
	return nil
}

func imageURLFromAny(value any) string {
	if text, ok := value.(string); ok {
		return strings.TrimSpace(text)
	}
	if object, ok := value.(map[string]any); ok {
		return strings.TrimSpace(stringFromAny(object["url"]))
	}
	return ""
}

func imageRequestFromMessages(messages []ChatGPTWebMessage, tool map[string]any) (*ChatGPTWebImageRequest, error) {
	request := &ChatGPTWebImageRequest{
		Model:             strings.TrimSpace(stringFromAny(tool["model"])),
		N:                 1,
		Size:              strings.TrimSpace(stringFromAny(tool["size"])),
		Quality:           strings.TrimSpace(stringFromAny(tool["quality"])),
		Action:            strings.ToLower(strings.TrimSpace(stringFromAny(tool["action"]))),
		OutputFormat:      strings.ToLower(strings.TrimSpace(stringFromAny(tool["output_format"]))),
		OutputCompression: 100,
		MaskImageIndex:    -1,
	}
	if n, ok := integerFromAny(tool["n"]); ok && n > 0 {
		request.N = n
	}
	request.FrameCount, _ = integerFromAny(tool["frame_count"])
	request.ExplicitModel = request.Model != ""
	request.FrameDurationMS, _ = integerFromAny(tool["frame_duration_ms"])
	if compression, ok := integerFromAny(tool["output_compression"]); ok && compression >= 0 && compression <= 100 {
		request.OutputCompression = compression
	}
	if mask, ok := tool["input_image_mask"].(map[string]any); ok {
		request.MaskURL = imageURLFromAny(mask["image_url"])
	}
	var instructions []string
	var currentText []string
	var transcript []string
	hasHistoricalText := false
	lastUserIndex := -1
	for index := range messages {
		if strings.EqualFold(strings.TrimSpace(messages[index].Role), "user") {
			lastUserIndex = index
		}
	}
	for index, message := range messages {
		role := strings.ToLower(strings.TrimSpace(message.Role))
		if role != "developer" && role != "system" && role != "user" && role != "assistant" {
			continue
		}
		messageText := make([]string, 0, len(message.Parts))
		for _, part := range message.Parts {
			if strings.TrimSpace(part.Text) != "" {
				if role == "developer" || role == "system" {
					instructions = append(instructions, strings.TrimSpace(part.Text))
				} else {
					messageText = append(messageText, strings.TrimSpace(part.Text))
					if index == lastUserIndex {
						currentText = append(currentText, strings.TrimSpace(part.Text))
					}
				}
			}
			if (role == "user" || role == "assistant") && strings.TrimSpace(part.ImageURL) != "" {
				if index == lastUserIndex && request.MaskImageIndex < 0 {
					request.MaskImageIndex = len(request.Images)
				}
				request.Images = append(request.Images, strings.TrimSpace(part.ImageURL))
			}
		}
		if len(messageText) > 0 && (role == "user" || role == "assistant") {
			transcript = append(transcript, strings.ToUpper(role[:1])+role[1:]+": "+strings.Join(messageText, "\n"))
			if index != lastUserIndex {
				hasHistoricalText = true
			}
		}
	}
	if request.MaskImageIndex < 0 {
		request.MaskImageIndex = 0
	}
	if hasHistoricalText {
		promptSections := make([]string, 0, 2)
		if len(instructions) > 0 {
			promptSections = append(promptSections, "Instructions:\n"+strings.Join(instructions, "\n\n"))
		}
		if len(transcript) > 0 {
			promptSections = append(promptSections, "Transcript:\n"+strings.Join(transcript, "\n"))
		}
		request.Prompt = strings.Join(promptSections, "\n\n")
	} else {
		promptParts := make([]string, 0, len(instructions)+len(currentText))
		promptParts = append(promptParts, instructions...)
		promptParts = append(promptParts, currentText...)
		request.Prompt = strings.Join(promptParts, "\n\n")
	}
	if request.Action == "" || request.Action == "auto" {
		if len(request.Images) > 0 {
			request.Action = "edit"
		} else {
			request.Action = "generate"
		}
	}
	switch request.Action {
	case "generate":
		if len(request.Images) > 0 || request.MaskURL != "" {
			return nil, &ChatGPTWebUnsupportedToolError{
				Message: "chatgpt web cannot preserve image_generation action \"generate\" with input images",
			}
		}
	case "edit":
		if len(request.Images) == 0 {
			return nil, &ChatGPTWebUnsupportedToolError{
				Message: "chatgpt web image_generation action \"edit\" requires an input image",
			}
		}
	}
	if request.Quality == "" {
		request.Quality = "auto"
	}
	return request, nil
}

func normalizeChatGPTWebToolOutputFormat(value string) string {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "", "png":
		return "png"
	case "jpg", "jpeg":
		return "jpeg"
	case "webp", "gif":
		return strings.ToLower(strings.TrimSpace(value))
	default:
		return ""
	}
}
