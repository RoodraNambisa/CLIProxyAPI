package openai

import (
	"encoding/json"
	"fmt"
	"strings"

	sdkconfig "github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

func buildCodexImageResponsesPayload(req openAIImageRequest, op imageOperation, codexModel, imageModel string, overrideInputFidelity bool) (map[string]any, error) {
	imageModel = strings.TrimSpace(imageModel)
	if imageModel == "" {
		imageModel = (sdkconfig.ImagesConfig{}).ResolvedImageModel()
	}
	content := []map[string]any{{
		"type": "input_text",
		"text": req.Prompt,
	}}
	for i := range req.Images {
		imageURL, err := imageURLFromReference(req.Images[i])
		if err != nil {
			return nil, fmt.Errorf("invalid image reference: %w", err)
		}
		content = append(content, map[string]any{
			"type":      "input_image",
			"image_url": imageURL,
		})
	}

	tool := map[string]any{
		"type":   "image_generation",
		"model":  imageModel,
		"action": op.action,
	}
	setOptionalString(tool, "size", req.Size)
	setOptionalString(tool, "quality", req.Quality)
	setOptionalString(tool, "background", req.Background)
	setOptionalString(tool, "output_format", req.OutputFormat)
	if req.FrameCount != nil {
		tool["frame_count"] = *req.FrameCount
	}
	if req.FrameDurationMS != nil {
		tool["frame_duration_ms"] = *req.FrameDurationMS
	}
	if shouldForwardInputFidelity(overrideInputFidelity) {
		setOptionalString(tool, "input_fidelity", req.InputFidelity)
	}
	setOptionalString(tool, "moderation", req.Moderation)
	if req.OutputCompression != nil {
		tool["output_compression"] = *req.OutputCompression
	}
	if req.Stream && req.PartialImages != nil {
		tool["partial_images"] = *req.PartialImages
	}
	if req.Mask != nil {
		maskURL, err := imageURLFromReference(*req.Mask)
		if err != nil {
			return nil, fmt.Errorf("invalid mask reference: %w", err)
		}
		tool["input_image_mask"] = map[string]any{"image_url": maskURL}
	}

	return map[string]any{
		"model":        codexModel,
		"instructions": "",
		"store":        false,
		"stream":       true,
		"input": []map[string]any{{
			"type":    "message",
			"role":    "user",
			"content": content,
		}},
		"tools":       []map[string]any{tool},
		"tool_choice": map[string]any{"type": "image_generation"},
	}, nil
}

func buildNativeImageRequestJSON(req openAIImageRequest) ([]byte, error) {
	body := map[string]any{}
	setOptionalString(body, "model", req.Model)
	setOptionalString(body, "prompt", req.Prompt)
	setOptionalString(body, "size", req.Size)
	setOptionalString(body, "quality", req.Quality)
	setOptionalString(body, "background", req.Background)
	setOptionalString(body, "output_format", req.OutputFormat)
	if req.FrameCount != nil {
		body["frame_count"] = *req.FrameCount
	}
	if req.FrameDurationMS != nil {
		body["frame_duration_ms"] = *req.FrameDurationMS
	}
	setOptionalString(body, "input_fidelity", req.InputFidelity)
	setOptionalString(body, "moderation", req.Moderation)
	setOptionalString(body, "response_format", req.ResponseFormat)
	if req.N != nil {
		body["n"] = *req.N
	}
	if req.OutputCompression != nil {
		body["output_compression"] = *req.OutputCompression
	}
	if req.PartialImages != nil {
		body["partial_images"] = *req.PartialImages
	}
	if req.Stream {
		body["stream"] = true
	}
	if len(req.Images) > 0 {
		images := make([]map[string]any, 0, len(req.Images))
		for i := range req.Images {
			ref, err := nativeImageReferenceMap(req.Images[i])
			if err != nil {
				return nil, fmt.Errorf("invalid images[%d]: %w", i, err)
			}
			images = append(images, ref)
		}
		body["images"] = images
	}
	if req.Mask != nil {
		mask, err := nativeImageReferenceMap(*req.Mask)
		if err != nil {
			return nil, fmt.Errorf("invalid mask: %w", err)
		}
		body["mask"] = mask
	}
	return json.Marshal(body)
}

func nativeImageReferenceMap(ref imageReference) (map[string]any, error) {
	if fileID := strings.TrimSpace(ref.FileID); fileID != "" {
		return map[string]any{"file_id": fileID}, nil
	}
	imageURL, err := imageURLFromReference(ref)
	if err != nil {
		return nil, err
	}
	return map[string]any{"image_url": imageURL}, nil
}

func shouldForwardInputFidelity(overrideInputFidelity bool) bool {
	return !overrideInputFidelity
}

func imageRequestCount(req openAIImageRequest) int {
	if req.N == nil || *req.N < 1 {
		return 1
	}
	return *req.N
}
