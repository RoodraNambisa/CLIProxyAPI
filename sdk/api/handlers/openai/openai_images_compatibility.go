package openai

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/constant"
	executorhelps "github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	sdkaccess "github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
	coreexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
	"github.com/tidwall/gjson"
)

type imageUnsupportedError struct {
	err error
}

type chatGPTWebImageCompatibilityError struct {
	parameter        string
	message          string
	payload          []byte
	providerFiltered bool
}

type chatGPTWebImageCompatibilityPayloadError struct {
	cause   *chatGPTWebImageCompatibilityError
	payload []byte
}

type chatGPTWebImageProcessingError struct {
	cause error
}

func (e *chatGPTWebImageCompatibilityError) Error() string {
	if e == nil {
		return "chatgpt web does not support this image request"
	}
	if strings.TrimSpace(e.message) != "" {
		return e.message
	}
	return fmt.Sprintf("chatgpt web does not support image parameter %q", e.parameter)
}

func (e *chatGPTWebImageCompatibilityError) ChatGPTWebImageErrorParameter() string {
	if e == nil {
		return ""
	}
	return e.parameter
}

func (e *chatGPTWebImageCompatibilityError) ChatGPTWebImageErrorClass() string {
	if e == nil {
		return "unsupported_parameter"
	}
	lower := strings.ToLower(e.Error())
	if len(e.payload) > 0 && gjson.GetBytes(e.payload, "error.code").String() == "invalid_value" {
		if strings.EqualFold(strings.TrimSpace(e.parameter), "size") {
			return "size"
		}
		if strings.EqualFold(strings.TrimSpace(e.parameter), "n") {
			return "image_count"
		}
		return "invalid_value"
	}
	if strings.Contains(lower, "image mask reference") {
		return "mask_reference"
	}
	if strings.Contains(lower, "webp mask") || strings.Contains(lower, "with a mask") {
		return "mask"
	}
	if strings.Contains(lower, "image reference") {
		return "image_reference"
	}
	if strings.Contains(lower, "base64") {
		return "base64"
	}
	if strings.Contains(lower, "mime") || strings.Contains(lower, "format") {
		return "unsupported_format"
	}
	if strings.Contains(lower, "exceed") {
		return "image_too_large"
	}
	return "unsupported_parameter"
}

func (e *chatGPTWebImageCompatibilityPayloadError) Error() string {
	if e == nil {
		return ""
	}
	return string(e.payload)
}

func (e *chatGPTWebImageCompatibilityPayloadError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

func (e *chatGPTWebImageProcessingError) Error() string {
	if e == nil || e.cause == nil {
		return ""
	}
	return e.cause.Error()
}

func (e *chatGPTWebImageProcessingError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

func (*chatGPTWebImageProcessingError) ChatGPTWebImageErrorClass() string {
	return "processing"
}

func (e imageUnsupportedError) Error() string {
	return e.err.Error()
}

func (e imageUnsupportedError) Unwrap() error {
	return e.err
}

func normalizeChatGPTWebImageRequestMIME(req *openAIImageRequest) error {
	if req == nil {
		return nil
	}
	for i := range req.Images {
		imageURL, err := imageURLFromReference(req.Images[i])
		if err != nil {
			return fmt.Errorf("invalid images[%d]: %w", i, err)
		}
		normalized, err := executorhelps.NormalizeChatGPTWebImageDataURLMIME(imageURL, executorhelps.ChatGPTWebMaxImageBytes)
		if err != nil {
			return fmt.Errorf("invalid images[%d]: %w", i, err)
		}
		req.Images[i].ImageURL = normalized
	}
	if req.Mask != nil {
		maskURL, err := imageURLFromReference(*req.Mask)
		if err != nil {
			return fmt.Errorf("invalid mask: %w", err)
		}
		normalized, err := executorhelps.NormalizeChatGPTWebImageDataURLMIME(maskURL, executorhelps.ChatGPTWebMaxImageBytes)
		if err != nil {
			return fmt.Errorf("invalid mask: %w", err)
		}
		req.Mask.ImageURL = normalized
	}
	return nil
}

func markChatGPTWebImageProcessingError(err error, enabled bool) error {
	if err == nil || !enabled {
		return err
	}
	var classified interface{ ChatGPTWebImageErrorClass() string }
	if errors.As(err, &classified) && strings.TrimSpace(classified.ChatGPTWebImageErrorClass()) != "" {
		return err
	}
	return &chatGPTWebImageProcessingError{cause: err}
}

func chatGPTWebImageRequestCompatibilityError(req openAIImageRequest, ignoreUnsupportedParams bool, imageConfig coreexecutor.ChatGPTWebImageConfigSnapshot) *chatGPTWebImageCompatibilityError {
	effectiveFormat := req.OutputFormat
	if ignoreUnsupportedParams && normalizeChatGPTWebRequestedOutputFormat(effectiveFormat) == "" {
		effectiveFormat = "png"
	}
	if errFormat := executorhelps.ValidateChatGPTWebImageOutputFormat(imageConfig, req.Model, "", "", effectiveFormat); errFormat != nil {
		return &chatGPTWebImageCompatibilityError{parameter: "output_format", payload: []byte(errFormat.Error())}
	}
	if !ignoreUnsupportedParams {
		for _, field := range []struct {
			name  string
			value json.RawMessage
		}{{"complexity", req.Complexity}, {"prompt_rewriter", req.PromptRewriter}, {"markup", req.Markup}, {"svg", req.SVG}} {
			if value := bytes.TrimSpace(field.value); len(value) > 0 && !bytes.Equal(value, []byte("null")) {
				return &chatGPTWebImageCompatibilityError{parameter: field.name}
			}
		}
	}
	format := normalizeChatGPTWebRequestedOutputFormat(req.OutputFormat)
	frames, duration := 0, 0
	if req.FrameCount != nil {
		frames = *req.FrameCount
	}
	if req.FrameDurationMS != nil {
		duration = *req.FrameDurationMS
	}
	if (req.FrameCount != nil && frames <= 0) || (req.FrameDurationMS != nil && duration <= 0) {
		return &chatGPTWebImageCompatibilityError{parameter: "frame_count/frame_duration_ms", message: "GIF frame controls must be positive integers", providerFiltered: true}
	}
	if err := executorhelps.ValidateChatGPTWebAnimationControls(format, frames, duration); err != nil {
		return &chatGPTWebImageCompatibilityError{parameter: "frame_count/frame_duration_ms", message: err.Error(), providerFiltered: true}
	}
	if format == "gif" && (req.Mask != nil || (req.PartialImages != nil && *req.PartialImages > 0) || (req.OutputCompression != nil && *req.OutputCompression != 100)) {
		return &chatGPTWebImageCompatibilityError{parameter: "output_format", message: "chatgpt web GIF output does not support masks, partial images, or custom output_compression", providerFiltered: true}
	}
	maxN := imageConfig.MaxN
	if maxN <= 0 {
		maxN = sdkconfig.DefaultChatGPTWebMaxN
	}
	if count := imageRequestCount(req); count > maxN {
		return &chatGPTWebImageCompatibilityError{
			parameter:        "n",
			message:          fmt.Sprintf("Invalid value for 'n': %d exceeds the chatgpt web image generation limit of %d.", count, maxN),
			payload:          executorhelps.ChatGPTWebImageNErrorPayload(count, maxN),
			providerFiltered: true,
		}
	}
	size := strings.ToLower(strings.TrimSpace(req.Size))
	if imageConfig.AdaptSizeToAspectRatio && imageConfig.StrictSize {
		_, disposition := executorhelps.ResolveChatGPTWebImageSize(size, imageConfig.MaxResizeEdgePixels)
		if disposition != executorhelps.ChatGPTWebImageSizeUnspecified && disposition != executorhelps.ChatGPTWebImageSizeMatched {
			payload := executorhelps.ChatGPTWebStrictImageSizeErrorPayload(size, imageConfig.MaxResizeEdgePixels)
			return &chatGPTWebImageCompatibilityError{
				parameter:        "size",
				message:          string(payload),
				payload:          payload,
				providerFiltered: true,
			}
		}
	}
	if !ignoreUnsupportedParams {
		defaultSize := size == "" || size == "auto" ||
			(size == "1024x1024" && (len(req.Images) > 0 || req.Mask != nil))
		if imageConfig.AdaptSizeToAspectRatio {
			_, disposition := executorhelps.ResolveChatGPTWebImageSize(size, imageConfig.MaxResizeEdgePixels)
			defaultSize = disposition != executorhelps.ChatGPTWebImageSizeInvalid
		}
		background := strings.ToLower(strings.TrimSpace(req.Background))
		moderation := strings.ToLower(strings.TrimSpace(req.Moderation))
		outputFormat := normalizeChatGPTWebRequestedOutputFormat(req.OutputFormat)
		validOutputFormat := outputFormat == "png" || outputFormat == "jpeg" || outputFormat == "webp" || outputFormat == "gif"
		unsupported := []struct {
			parameter string
			present   bool
		}{
			{parameter: "size", present: !defaultSize},
			{parameter: "quality", present: strings.TrimSpace(req.Quality) != "" && !strings.EqualFold(strings.TrimSpace(req.Quality), "auto")},
			{parameter: "background", present: background != "" && background != "auto"},
			{parameter: "output_format", present: !validOutputFormat},
			{parameter: "input_fidelity", present: strings.TrimSpace(req.InputFidelity) != ""},
			{parameter: "moderation", present: moderation != "" && moderation != "auto"},
			{parameter: "output_compression", present: outputFormat == "png" && req.OutputCompression != nil && *req.OutputCompression != 100},
			{parameter: "partial_images", present: req.PartialImages != nil && *req.PartialImages > 0},
		}
		for _, candidate := range unsupported {
			if candidate.present {
				return &chatGPTWebImageCompatibilityError{parameter: candidate.parameter}
			}
		}
	}
	references := make([]string, 0, len(req.Images)+1)
	for _, reference := range req.Images {
		if !chatGPTWebSupportsImageReference(reference, imageConfig.RemoteImageURLEnabled) {
			return &chatGPTWebImageCompatibilityError{
				parameter: "images",
				message:   "chatgpt web does not support this image reference",
			}
		}
		imageURL, _ := imageURLFromReference(reference)
		if !executorhelps.IsChatGPTWebRemoteImageURL(imageURL) {
			references = append(references, imageURL)
		}
	}
	if req.Mask != nil {
		if !chatGPTWebSupportsImageReference(*req.Mask, imageConfig.RemoteImageURLEnabled) {
			return &chatGPTWebImageCompatibilityError{
				parameter: "mask",
				message:   "chatgpt web does not support this image mask reference",
			}
		}
		maskURL, err := imageURLFromReference(*req.Mask)
		if err != nil || (!executorhelps.IsChatGPTWebRemoteImageURL(maskURL) && strings.HasPrefix(strings.ToLower(maskURL), "data:image/webp")) {
			return &chatGPTWebImageCompatibilityError{
				parameter: "mask",
				message:   "chatgpt web does not support WebP masks",
			}
		}
		if !executorhelps.IsChatGPTWebRemoteImageURL(maskURL) {
			references = append(references, maskURL)
		}
		for _, reference := range req.Images {
			imageURL, errImage := imageURLFromReference(reference)
			if errImage != nil || (!executorhelps.IsChatGPTWebRemoteImageURL(imageURL) && strings.HasPrefix(strings.ToLower(imageURL), "data:image/webp")) {
				return &chatGPTWebImageCompatibilityError{
					parameter: "images",
					message:   "chatgpt web does not support WebP image inputs with a mask",
				}
			}
		}
	}
	if len(req.Images)+boolToInt(req.Mask != nil) > executorhelps.ChatGPTWebMaxImageInputs {
		return &chatGPTWebImageCompatibilityError{
			parameter: "images",
			message:   fmt.Sprintf("chatgpt web image inputs exceed %d items", executorhelps.ChatGPTWebMaxImageInputs),
		}
	}
	if err := executorhelps.ValidateChatGPTWebImageReferences(
		references,
		executorhelps.ChatGPTWebMaxImageBytes,
		executorhelps.ChatGPTWebMaxImageRequestBytes,
	); err != nil {
		return &chatGPTWebImageCompatibilityError{
			parameter: "images",
			message:   err.Error(),
		}
	}
	return nil
}

func normalizeChatGPTWebRequestedOutputFormat(value string) string {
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

func chatGPTWebAllowedWithoutCodex(c *gin.Context) bool {
	if c == nil {
		return false
	}
	rawMetadata, exists := c.Get("accessMetadata")
	if !exists {
		return false
	}
	metadata, ok := rawMetadata.(map[string]string)
	if !ok {
		return false
	}
	rawProviders := strings.TrimSpace(metadata[sdkaccess.MetadataAllowedProviders])
	if rawProviders == "" {
		return false
	}
	webAllowed := false
	codexAllowed := false
	for _, rawProvider := range strings.Split(rawProviders, ",") {
		switch strings.ToLower(strings.TrimSpace(rawProvider)) {
		case constant.ChatGPTWeb:
			webAllowed = true
		case constant.Codex:
			codexAllowed = true
		}
	}
	return webAllowed && !codexAllowed
}

func chatGPTWebUnsupportedParameterError(compatibilityErr *chatGPTWebImageCompatibilityError) error {
	message := "chatgpt web does not support this image request"
	parameter := ""
	if compatibilityErr != nil {
		if len(compatibilityErr.payload) > 0 {
			return &chatGPTWebImageCompatibilityPayloadError{cause: compatibilityErr, payload: bytes.Clone(compatibilityErr.payload)}
		}
		message = compatibilityErr.Error()
		parameter = strings.TrimSpace(compatibilityErr.parameter)
	}
	payload, err := json.Marshal(map[string]any{
		"error": map[string]any{
			"message": message,
			"type":    "invalid_request_error",
			"param":   parameter,
			"code":    "unsupported_parameter",
		},
	})
	if err != nil {
		return compatibilityErr
	}
	return &chatGPTWebImageCompatibilityPayloadError{cause: compatibilityErr, payload: payload}
}

func chatGPTWebSupportsImageReference(reference imageReference, remoteEnabled ...bool) bool {
	if strings.TrimSpace(reference.FileID) != "" {
		return false
	}
	imageURL, err := imageURLFromReference(reference)
	if err != nil {
		return false
	}
	imageURL = strings.TrimSpace(imageURL)
	if strings.HasPrefix(strings.ToLower(imageURL), "data:image/") {
		return true
	}
	return len(remoteEnabled) > 0 && remoteEnabled[0] && executorhelps.ValidateChatGPTWebRemoteImageURL(imageURL) == nil
}

func boolToInt(value bool) int {
	if value {
		return 1
	}
	return 0
}
