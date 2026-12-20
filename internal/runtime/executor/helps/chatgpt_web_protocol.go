package helps

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
)

var (
	chatGPTWebImageReferenceIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)
	chatGPTWebImageFileIDPattern      = regexp.MustCompile(`^file_00000000[a-f0-9]{24}$`)
)

const (
	// ChatGPTWebMaxImageInputs bounds the number of upstream upload operations
	// created by one request.
	ChatGPTWebMaxImageInputs = 16
	// ChatGPTWebMaxImageBytes is the per-image decoded size accepted by the
	// ChatGPT Web runtime.
	ChatGPTWebMaxImageBytes = 50 << 20
	// ChatGPTWebMaxImageRequestBytes is the total decoded image input size.
	ChatGPTWebMaxImageRequestBytes = 100 << 20
	// ChatGPTWebMaxEncodedImageRequestBytes bounds a canonical image request
	// before translation and JSON decoding multiply its memory footprint.
	ChatGPTWebMaxEncodedImageRequestBytes = ((ChatGPTWebMaxImageRequestBytes + 2) / 3 * 4) + (8 << 20)
	// ChatGPTWebMaxRequestBytes bounds every raw request before translation,
	// cloning, and JSON decoding multiply its memory footprint.
	ChatGPTWebMaxRequestBytes = ChatGPTWebMaxEncodedImageRequestBytes
	// ChatGPTWebMaxTextRequestBytes bounds requests that do not contain image
	// inputs.
	ChatGPTWebMaxTextRequestBytes       = 16 << 20
	chatGPTWebMaxConversationTextBytes  = 16 << 20
	chatGPTWebMaxConversationEventBytes = 32 << 20
	chatGPTWebMaxConversationEvents     = 32_768
	chatGPTWebMaxImageOutputReferences  = 32
)

// ChatGPTWebUnsupportedToolError reports a tool declaration that this provider
// cannot execute but another provider may support.
type ChatGPTWebUnsupportedToolError struct {
	Message string
}

func (err *ChatGPTWebUnsupportedToolError) Error() string {
	if err == nil {
		return "chatgpt web does not support the selected tool"
	}
	return err.Message
}

// ChatGPTWebUnsupportedRequestError reports a valid request feature that this
// provider cannot execute but another provider may support.
type ChatGPTWebUnsupportedRequestError struct {
	Message string
}

func (err *ChatGPTWebUnsupportedRequestError) Error() string {
	if err == nil {
		return "chatgpt web does not support the request"
	}
	return err.Message
}

// IsChatGPTWebProviderUnsupported reports whether another provider may support
// the rejected request feature.
func IsChatGPTWebProviderUnsupported(err error) bool {
	var unsupportedTool *ChatGPTWebUnsupportedToolError
	if errors.As(err, &unsupportedTool) {
		return true
	}
	var unsupportedRequest *ChatGPTWebUnsupportedRequestError
	return errors.As(err, &unsupportedRequest)
}

// ChatGPTWebResponseLimitError reports an upstream response that exceeds a
// bounded runtime representation.
type ChatGPTWebResponseLimitError struct {
	Message string
}

func (err *ChatGPTWebResponseLimitError) Error() string {
	if err == nil {
		return "chatgpt web response exceeds the configured limit"
	}
	return err.Message
}

func (*ChatGPTWebResponseLimitError) StatusCode() int      { return 502 }
func (*ChatGPTWebResponseLimitError) SkipAuthResult() bool { return true }
func (*ChatGPTWebResponseLimitError) RetryOtherAuth() bool { return false }

// ChatGPTWebContentPart is a normalized text or image input part.
type ChatGPTWebContentPart struct {
	Text        string
	ImageURL    string
	ImageDetail string
}

// ChatGPTWebMessage is a normalized Responses message used by the web client.
type ChatGPTWebMessage struct {
	ID    string
	Role  string
	Parts []ChatGPTWebContentPart
}

// ChatGPTWebImageRequest describes an image_generation request embedded in a
// canonical Responses payload.
type ChatGPTWebImageRequest struct {
	Model             string
	Prompt            string
	N                 int
	Images            []string
	MaskURL           string
	MaskImageIndex    int
	Size              string
	Quality           string
	Action            string
	OutputFormat      string
	OutputCompression int
	FrameCount        int
	FrameDurationMS   int
	ExplicitModel     bool
}

// ChatGPTWebRequest is the subset of canonical Responses understood by the
// ChatGPT Web upstream.
type ChatGPTWebRequest struct {
	Model           string
	Messages        []ChatGPTWebMessage
	ReasoningEffort string
	WebSearch       bool
	Image           *ChatGPTWebImageRequest
}

// ChatGPTWebParseOptions controls provider-specific compatibility parsing.
type ChatGPTWebParseOptions struct {
	ForcedTool                   string
	IgnoreUnsupportedImageParams bool
}

// ChatGPTWebSSEDecoder reconstructs SSE data payloads across arbitrary network
// chunk boundaries. Event, id, retry and comment fields are ignored.
type ChatGPTWebSSEDecoder struct {
	pendingLine []byte
	frame       []byte
	hasData     bool
	maxBytes    int
	feedErr     error
}

// NewChatGPTWebSSEDecoder creates a bounded decoder. The default limit is 50 MiB
// because generated image and conversation patch events can be large.
func NewChatGPTWebSSEDecoder(maxBytes int) *ChatGPTWebSSEDecoder {
	if maxBytes <= 0 {
		maxBytes = 50 << 20
	}
	return &ChatGPTWebSSEDecoder{maxBytes: maxBytes}
}

// Feed consumes bytes and emits every complete SSE data payload.
func (decoder *ChatGPTWebSSEDecoder) Feed(chunk []byte, flush bool) ([][]byte, error) {
	if decoder == nil {
		return nil, errors.New("chatgpt web SSE decoder is nil")
	}
	decoder.feedErr = nil
	var payloads [][]byte
	err := ObserveSSELines(&decoder.pendingLine, chunk, flush, decoder.maxBytes, func(line []byte) {
		line = bytes.TrimSuffix(line, []byte{'\r'})
		if len(line) == 0 {
			if decoder.hasData {
				payloads = append(payloads, decoder.frame)
			}
			decoder.frame = nil
			decoder.hasData = false
			return
		}
		if line[0] == ':' {
			return
		}
		field, value, found := bytes.Cut(line, []byte{':'})
		if !found || !bytes.Equal(field, []byte("data")) {
			return
		}
		value = bytes.TrimPrefix(value, []byte{' '})
		additionalBytes := len(value)
		if decoder.hasData {
			additionalBytes++
		}
		if additionalBytes > decoder.maxBytes-len(decoder.frame) {
			decoder.feedErr = &ChatGPTWebResponseLimitError{
				Message: fmt.Sprintf("chatgpt web SSE frame exceeds %d bytes", decoder.maxBytes),
			}
			return
		}
		if decoder.hasData {
			decoder.frame = append(decoder.frame, '\n')
		}
		decoder.frame = append(decoder.frame, value...)
		decoder.hasData = true
	})
	if err != nil {
		return nil, &ChatGPTWebResponseLimitError{Message: err.Error()}
	}
	if decoder.feedErr != nil {
		err = decoder.feedErr
		decoder.frame = nil
		decoder.hasData = false
		return nil, err
	}
	if flush && decoder.hasData {
		payloads = append(payloads, decoder.frame)
		decoder.frame = nil
		decoder.hasData = false
	}
	return payloads, nil
}

// ParseChatGPTWebRequest parses a canonical OpenAI Responses request.
func ParseChatGPTWebRequest(payload []byte) (ChatGPTWebRequest, error) {
	return ParseChatGPTWebRequestWithOptions(payload, ChatGPTWebParseOptions{})
}

// ParseChatGPTWebRequestWithForcedTool parses a canonical request while
// selecting a provider-specific tool required by the route.
func ParseChatGPTWebRequestWithForcedTool(payload []byte, forcedTool string) (ChatGPTWebRequest, error) {
	return ParseChatGPTWebRequestWithOptions(payload, ChatGPTWebParseOptions{ForcedTool: forcedTool})
}

// ParseChatGPTWebRequestWithOptions parses a canonical request with explicit compatibility options.
func ParseChatGPTWebRequestWithOptions(payload []byte, options ChatGPTWebParseOptions) (ChatGPTWebRequest, error) {
	var root map[string]any
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.UseNumber()
	if err := decoder.Decode(&root); err != nil {
		return ChatGPTWebRequest{}, fmt.Errorf("decode canonical Responses request: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			return ChatGPTWebRequest{}, errors.New("decode canonical Responses request: multiple JSON values")
		}
		return ChatGPTWebRequest{}, fmt.Errorf("decode canonical Responses request trailing data: %w", err)
	}
	if err := validateChatGPTWebTextFormat(root); err != nil {
		return ChatGPTWebRequest{}, err
	}
	if err := validateChatGPTWebRequestControls(root); err != nil {
		return ChatGPTWebRequest{}, err
	}
	request := ChatGPTWebRequest{
		Model:           strings.TrimSpace(stringFromAny(root["model"])),
		ReasoningEffort: strings.TrimSpace(nestedString(root, "reasoning", "effort")),
	}
	if instructions := strings.TrimSpace(textFromAny(root["instructions"])); instructions != "" {
		request.Messages = append(request.Messages, ChatGPTWebMessage{
			Role:  "developer",
			Parts: []ChatGPTWebContentPart{{Text: instructions}},
		})
	}
	inputMessages, err := messagesFromResponsesInput(root["input"])
	if err != nil {
		return ChatGPTWebRequest{}, err
	}
	request.Messages = append(request.Messages, inputMessages...)

	var imageTool map[string]any
	webSearchTool := false
	var unsupportedTool *ChatGPTWebUnsupportedToolError
	if tools, ok := root["tools"].([]any); ok {
		for _, rawTool := range tools {
			tool, okTool := rawTool.(map[string]any)
			if !okTool {
				continue
			}
			typeName := strings.ToLower(strings.TrimSpace(stringFromAny(tool["type"])))
			switch typeName {
			case "web_search", "web_search_preview", "web_search_preview_2025_03_11":
				webSearchTool = true
			case "image_generation":
				if imageTool == nil {
					imageTool = tool
				}
			case "function":
				name := chatGPTWebFunctionName(tool)
				if name == "image_gen.imagegen" {
					if imageTool == nil {
						imageTool = tool
					}
					continue
				}
				if unsupportedTool == nil {
					unsupportedTool = &ChatGPTWebUnsupportedToolError{
						Message: fmt.Sprintf("chatgpt web does not support function tool %q", name),
					}
				}
			case "namespace":
				name := strings.ToLower(strings.TrimSpace(stringFromAny(tool["name"])))
				if member := chatGPTWebImageNamespaceMember(tool); name == "image_gen" && member != nil {
					if imageTool == nil {
						imageTool = member
					}
					continue
				}
				if unsupportedTool == nil {
					unsupportedTool = &ChatGPTWebUnsupportedToolError{
						Message: fmt.Sprintf("chatgpt web does not support namespace tool %q", name),
					}
				}
			default:
				if unsupportedTool == nil {
					unsupportedTool = &ChatGPTWebUnsupportedToolError{
						Message: fmt.Sprintf("chatgpt web does not support tool type %q", typeName),
					}
				}
			}
		}
	}
	choiceMode := "auto"
	selectedTool := ""
	explicitImageRequiresDeclaration := false
	if rawChoice, exists := root["tool_choice"]; exists {
		switch choice := rawChoice.(type) {
		case string:
			switch strings.ToLower(strings.TrimSpace(choice)) {
			case "":
			case "auto":
			case "none":
				choiceMode = "none"
			case "required":
				choiceMode = "required"
			default:
				return ChatGPTWebRequest{}, fmt.Errorf("chatgpt web does not support tool_choice %q", choice)
			}
		case map[string]any:
			choiceMode = "explicit"
			switch selected := chatGPTWebSpecialToolChoice(choice); selected {
			case "image":
				selectedTool = selected
				explicitImageRequiresDeclaration = strings.EqualFold(strings.TrimSpace(stringFromAny(choice["type"])), "namespace")
			case "search":
				selectedTool = selected
			default:
				return ChatGPTWebRequest{}, &ChatGPTWebUnsupportedToolError{
					Message: "chatgpt web does not support the selected tool",
				}
			}
		default:
			return ChatGPTWebRequest{}, fmt.Errorf("chatgpt web does not support tool_choice type %T", rawChoice)
		}
	}
	if forced := normalizeChatGPTWebForcedTool(options.ForcedTool); forced != "" {
		choiceMode = "explicit"
		selectedTool = forced
	}
	if selectedTool == "" {
		selectedTool = chatGPTWebModelForcedTool(request.Model)
		if selectedTool != "" {
			choiceMode = "explicit"
		}
	}
	switch choiceMode {
	case "none":
		selectedTool = ""
	case "explicit":
		if selectedTool == "image" && imageTool == nil {
			if explicitImageRequiresDeclaration {
				return ChatGPTWebRequest{}, &ChatGPTWebUnsupportedToolError{
					Message: "chatgpt web image_gen namespace does not declare imagegen",
				}
			}
			imageTool = map[string]any{"type": "image_generation"}
		}
	case "required":
		count := 0
		if webSearchTool {
			count++
			selectedTool = "search"
		}
		if imageTool != nil {
			count++
			selectedTool = "image"
		}
		if count != 1 || unsupportedTool != nil {
			return ChatGPTWebRequest{}, &ChatGPTWebUnsupportedToolError{
				Message: "chatgpt web cannot preserve required tool selection",
			}
		}
	case "auto":
		if unsupportedTool != nil || imageTool != nil || webSearchTool {
			return ChatGPTWebRequest{}, &ChatGPTWebUnsupportedToolError{
				Message: "chatgpt web cannot preserve automatic tool selection",
			}
		}
	}
	request.WebSearch = selectedTool == "search"
	if request.WebSearch && chatGPTWebReasoningControlsRequested(root) {
		return ChatGPTWebRequest{}, &ChatGPTWebUnsupportedRequestError{
			Message: "chatgpt web search does not support reasoning controls",
		}
	}
	if selectedTool != "image" {
		imageTool = nil
	}
	if imageTool != nil {
		if err := validateChatGPTWebImageTool(imageTool, options.IgnoreUnsupportedImageParams); err != nil {
			return ChatGPTWebRequest{}, err
		}
		request.Image, err = imageRequestFromMessages(request.Messages, imageTool)
		if err != nil {
			return ChatGPTWebRequest{}, err
		}
		if request.Image.Model == "" {
			if ChatGPTWebModelUsesImageGeneration(request.Model) {
				request.Image.Model = request.Model
			} else {
				request.Image.Model = "gpt-image-2"
			}
		}
	}
	if len(request.Messages) == 0 {
		return ChatGPTWebRequest{}, errors.New("chatgpt web request has no input messages")
	}
	return request, nil
}

func chatGPTWebReasoningControlsRequested(root map[string]any) bool {
	reasoning, ok := root["reasoning"].(map[string]any)
	if !ok {
		return false
	}
	for _, value := range reasoning {
		if value == nil {
			continue
		}
		if text, okText := value.(string); okText && strings.TrimSpace(text) == "" {
			continue
		}
		return true
	}
	return false
}

func normalizeChatGPTWebForcedTool(value string) string {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "image", "search":
		return strings.ToLower(strings.TrimSpace(value))
	default:
		return ""
	}
}

func chatGPTWebModelForcedTool(model string) string {
	if ChatGPTWebModelUsesImageGeneration(model) {
		return "image"
	}
	model = strings.ToLower(strings.TrimSpace(model))
	switch {
	case strings.HasPrefix(model, "gpt-4o-search-preview"),
		strings.HasPrefix(model, "gpt-4o-mini-search-preview"),
		strings.HasPrefix(model, "gpt-5-search-api"):
		return "search"
	default:
		return ""
	}
}

// ChatGPTWebModelUsesImageGeneration reports whether a model route implicitly
// selects the ChatGPT Web image generation tool.
func ChatGPTWebModelUsesImageGeneration(model string) bool {
	model = strings.ToLower(strings.TrimSpace(model))
	return strings.HasPrefix(model, "gpt-image-") || model == "chatgpt-image-latest"
}

// ValidateChatGPTWebImageReferences checks encoded data URLs without decoding
// their full payloads.
func ValidateChatGPTWebImageReferences(references []string, maxImageBytes, maxTotalBytes int) error {
	if maxImageBytes < 1 || maxTotalBytes < 1 {
		return errors.New("chatgpt web image size limit is invalid")
	}
	if len(references) > ChatGPTWebMaxImageInputs {
		return fmt.Errorf("chatgpt web image inputs exceed %d items", ChatGPTWebMaxImageInputs)
	}
	totalBytes := 0
	for _, reference := range references {
		size, err := ChatGPTWebEncodedImageSize(reference, maxImageBytes)
		if err != nil {
			return err
		}
		if totalBytes > maxTotalBytes-size {
			return fmt.Errorf("chatgpt web image inputs exceed %d bytes", maxTotalBytes)
		}
		totalBytes += size
	}
	return nil
}

// ChatGPTWebEncodedImageSize returns the decoded base64 size without allocating
// the decoded image.
func ChatGPTWebEncodedImageSize(value string, maxBytes int) (int, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, errors.New("image reference is empty")
	}
	payload := value
	if strings.HasPrefix(strings.ToLower(value), "data:") {
		comma := strings.IndexByte(value, ',')
		if comma < 0 {
			return 0, errors.New("invalid image data URL")
		}
		metadata := strings.Split(strings.ToLower(value[len("data:"):comma]), ";")
		if len(metadata) == 0 || !strings.HasPrefix(strings.TrimSpace(metadata[0]), "image/") {
			return 0, errors.New("image data URL has an invalid MIME type")
		}
		base64Encoded := false
		for _, parameter := range metadata[1:] {
			if strings.TrimSpace(parameter) == "base64" {
				base64Encoded = true
				break
			}
		}
		if !base64Encoded {
			return 0, errors.New("image data URL must use base64 encoding")
		}
		payload = value[comma+1:]
	}
	if strings.TrimSpace(payload) == "" {
		return 0, errors.New("image base64 payload is empty")
	}
	decoder := base64.NewDecoder(base64.StdEncoding.Strict(), strings.NewReader(payload))
	var buffer [32 * 1024]byte
	decodedBytes := 0
	for {
		n, err := decoder.Read(buffer[:])
		if n > 0 {
			if maxBytes > 0 && decodedBytes > maxBytes-n {
				return 0, fmt.Errorf("chatgpt web image exceeds %d bytes", maxBytes)
			}
			decodedBytes += n
		}
		if err == io.EOF {
			return decodedBytes, nil
		}
		if err != nil {
			return 0, fmt.Errorf("invalid base64 image data: %w", err)
		}
	}
}

func validateChatGPTWebImageTool(tool map[string]any, ignoreUnsupportedParams bool) error {
	format := normalizeChatGPTWebToolOutputFormat(stringFromAny(tool["output_format"]))
	var frames, duration int
	for _, field := range []string{"frame_count", "frame_duration_ms"} {
		if value, exists := tool[field]; exists && value != nil {
			number, ok := integerFromAny(value)
			if !ok || number <= 0 {
				return &ChatGPTWebUnsupportedToolError{Message: field + " must be a positive integer"}
			}
			if field == "frame_count" {
				frames = number
			} else {
				duration = number
			}
		}
	}
	if err := ValidateChatGPTWebAnimationControls(format, frames, duration); err != nil {
		return &ChatGPTWebUnsupportedToolError{Message: err.Error()}
	}
	if format == "gif" {
		if value, exists := tool["partial_images"]; exists && value != nil && stringFromAny(value) != "0" {
			return &ChatGPTWebUnsupportedToolError{Message: "chatgpt web GIF output does not support partial_images"}
		}
		if mask, ok := tool["input_image_mask"].(map[string]any); ok && len(mask) > 0 {
			return &ChatGPTWebUnsupportedToolError{Message: "chatgpt web GIF output does not support masks"}
		}
		if value, exists := tool["output_compression"]; exists && value != nil {
			compression, ok := integerFromAny(value)
			if !ok || compression != 100 {
				return &ChatGPTWebUnsupportedToolError{Message: "chatgpt web GIF output does not support custom output_compression"}
			}
		}
	}
	if value, exists := tool["n"]; exists && value != nil {
		n, ok := integerFromAny(value)
		if !ok || n < 1 {
			return &ChatGPTWebUnsupportedToolError{
				Message: "chatgpt web image_generation field \"n\" must be a positive integer",
			}
		}
	}
	if !ignoreUnsupportedParams {
		for _, field := range []string{"complexity", "prompt_rewriter", "markup", "svg"} {
			if value, exists := tool[field]; exists && value != nil {
				return &ChatGPTWebUnsupportedToolError{
					Message: fmt.Sprintf("chatgpt web does not support image_generation field %q", field),
				}
			}
		}
		for _, candidate := range []struct {
			field        string
			defaultValue string
		}{
			{field: "background", defaultValue: "auto"},
			{field: "moderation", defaultValue: "auto"},
		} {
			if value, exists := tool[candidate.field]; exists {
				normalized := strings.ToLower(strings.TrimSpace(stringFromAny(value)))
				if normalized != "" && normalized != candidate.defaultValue {
					return &ChatGPTWebUnsupportedToolError{
						Message: fmt.Sprintf("chatgpt web does not support image_generation field %q", candidate.field),
					}
				}
			}
		}
		if value, exists := tool["input_fidelity"]; exists && strings.TrimSpace(stringFromAny(value)) != "" {
			return &ChatGPTWebUnsupportedToolError{
				Message: "chatgpt web does not support image_generation field \"input_fidelity\"",
			}
		}
		outputFormat := normalizeChatGPTWebToolOutputFormat(stringFromAny(tool["output_format"]))
		if outputFormat == "" {
			return &ChatGPTWebUnsupportedToolError{
				Message: fmt.Sprintf("chatgpt web cannot guarantee image_generation output_format %q", stringFromAny(tool["output_format"])),
			}
		}
		if value, exists := tool["output_compression"]; exists && value != nil {
			compression, ok := integerFromAny(value)
			if !ok || compression < 0 || compression > 100 || (outputFormat == "png" && compression != 100) {
				return &ChatGPTWebUnsupportedToolError{
					Message: "chatgpt web does not support this image_generation output_compression",
				}
			}
		}
		if value, exists := tool["partial_images"]; exists && strings.TrimSpace(stringFromAny(value)) != "" &&
			strings.TrimSpace(stringFromAny(value)) != "0" {
			return &ChatGPTWebUnsupportedToolError{
				Message: "chatgpt web does not support image_generation partial_images",
			}
		}
	}
	switch value := strings.ToLower(strings.TrimSpace(stringFromAny(tool["action"]))); value {
	case "", "auto", "generate", "edit":
	default:
		return &ChatGPTWebUnsupportedToolError{
			Message: fmt.Sprintf("chatgpt web does not support image_generation action %q", value),
		}
	}
	return nil
}

func validateChatGPTWebTextFormat(root map[string]any) error {
	text, ok := root["text"].(map[string]any)
	if !ok || text == nil {
		return nil
	}
	format, exists := text["format"]
	if !exists || format == nil {
		return nil
	}
	formatObject, ok := format.(map[string]any)
	if !ok {
		return &ChatGPTWebUnsupportedRequestError{
			Message: "chatgpt web does not support the requested text format",
		}
	}
	formatType := strings.ToLower(strings.TrimSpace(stringFromAny(formatObject["type"])))
	if formatType == "" || formatType == "text" {
		return nil
	}
	return &ChatGPTWebUnsupportedRequestError{
		Message: fmt.Sprintf("chatgpt web does not support text format %q", formatType),
	}
}
