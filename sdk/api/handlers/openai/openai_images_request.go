package openai

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
)

type openAIImageRequest struct {
	Model             string           `json:"model"`
	Prompt            string           `json:"prompt"`
	N                 *int             `json:"n"`
	Size              string           `json:"size"`
	Quality           string           `json:"quality"`
	Background        string           `json:"background"`
	OutputFormat      string           `json:"output_format"`
	OutputCompression *int             `json:"output_compression"`
	FrameCount        *int             `json:"frame_count,omitempty"`
	FrameDurationMS   *int             `json:"frame_duration_ms,omitempty"`
	Complexity        json.RawMessage  `json:"complexity,omitempty"`
	PromptRewriter    json.RawMessage  `json:"prompt_rewriter,omitempty"`
	Markup            json.RawMessage  `json:"markup,omitempty"`
	SVG               json.RawMessage  `json:"svg,omitempty"`
	InputFidelity     string           `json:"input_fidelity"`
	Moderation        string           `json:"moderation"`
	Stream            bool             `json:"stream"`
	PartialImages     *int             `json:"partial_images"`
	ResponseFormat    string           `json:"response_format"`
	Images            []imageReference `json:"images,omitempty"`
	Mask              *imageReference  `json:"mask,omitempty"`
	XAIAspectRatio    string           `json:"-"`
	XAIResolution     string           `json:"-"`
}

type imageReference struct {
	ImageURL any    `json:"image_url,omitempty"`
	FileID   string `json:"file_id,omitempty"`
}

func (reference *imageReference) UnmarshalJSON(payload []byte) error {
	if reference == nil {
		return errors.New("image reference is nil")
	}
	var directURL string
	if errString := json.Unmarshal(payload, &directURL); errString == nil {
		if strings.TrimSpace(directURL) == "" {
			return errors.New("image URL is empty")
		}
		reference.ImageURL = strings.TrimSpace(directURL)
		reference.FileID = ""
		return nil
	}
	type imageReferenceAlias imageReference
	var object imageReferenceAlias
	if errObject := json.Unmarshal(payload, &object); errObject != nil {
		return errObject
	}
	*reference = imageReference(object)
	return nil
}

func parseImageGenerationRequestBytes(rawJSON []byte) (openAIImageRequest, error) {
	var req openAIImageRequest
	if err := json.Unmarshal(rawJSON, &req); err != nil {
		return req, fmt.Errorf("invalid request: %w", err)
	}
	return req, nil
}

func parseImageEditRequest(c *gin.Context) (openAIImageRequest, error) {
	contentType := c.GetHeader("Content-Type")
	mediaType, _, err := mime.ParseMediaType(contentType)
	if err == nil && strings.EqualFold(mediaType, "multipart/form-data") {
		return parseMultipartImageEditRequest(c)
	}
	rawJSON, err := readOpenAIImageJSONRequestBody(c)
	if err != nil {
		return openAIImageRequest{}, fmt.Errorf("invalid request: %w", err)
	}
	return parseJSONImageEditRequest(rawJSON, false)
}

func (h *OpenAIImagesAPIHandler) parseNativeImageEditRequest(c *gin.Context) (openAIImageRequest, []byte, error) {
	contentType := c.GetHeader("Content-Type")
	mediaType, _, err := mime.ParseMediaType(contentType)
	if err == nil && strings.EqualFold(mediaType, "multipart/form-data") {
		req, errParse := parseMultipartImageEditRequest(c)
		if errParse != nil {
			return req, nil, errParse
		}
		rawJSON, errBuild := buildNativeImageRequestJSON(req)
		if errBuild != nil {
			return req, nil, errBuild
		}
		return req, rawJSON, nil
	}

	rawJSON, err := readOpenAIImageJSONRequestBody(c)
	if err != nil {
		return openAIImageRequest{}, nil, fmt.Errorf("invalid request: %w", err)
	}
	req, err := parseJSONImageEditRequest(rawJSON, true)
	return req, rawJSON, err
}

func parseJSONImageEditRequest(rawJSON []byte, allowFileID bool) (openAIImageRequest, error) {
	var req openAIImageRequest
	if err := json.Unmarshal(rawJSON, &req); err != nil {
		return req, fmt.Errorf("invalid request: %w", err)
	}
	for i := range req.Images {
		if strings.TrimSpace(req.Images[i].FileID) != "" && !allowFileID {
			return req, unsupportedImageErrorf("JSON image file_id is not supported")
		}
		if strings.TrimSpace(req.Images[i].FileID) != "" {
			continue
		}
		imageURL, err := imageURLFromReference(req.Images[i])
		if err != nil {
			return req, fmt.Errorf("invalid images[%d]: %w", i, err)
		}
		req.Images[i].ImageURL = imageURL
	}
	if req.Mask != nil {
		if strings.TrimSpace(req.Mask.FileID) != "" && !allowFileID {
			return req, unsupportedImageErrorf("JSON mask file_id is not supported")
		}
		if strings.TrimSpace(req.Mask.FileID) != "" {
			return req, nil
		}
		maskURL, err := imageURLFromReference(*req.Mask)
		if err != nil {
			return req, fmt.Errorf("invalid mask: %w", err)
		}
		req.Mask.ImageURL = maskURL
	}
	return req, nil
}

func parseMultipartImageEditRequest(c *gin.Context) (openAIImageRequest, error) {
	var req openAIImageRequest
	form, err := ensureImageMultipartForm(c)
	if err != nil {
		return req, err
	}
	defer releaseOpenAIMultipartRequest(c)
	req.Model = multipartValue(form, "model")
	req.Prompt = multipartValue(form, "prompt")
	req.Size = multipartValue(form, "size")
	req.Quality = multipartValue(form, "quality")
	req.Background = multipartValue(form, "background")
	req.OutputFormat = multipartValue(form, "output_format")
	req.InputFidelity = multipartValue(form, "input_fidelity")
	req.Moderation = multipartValue(form, "moderation")
	req.ResponseFormat = multipartValue(form, "response_format")
	req.XAIAspectRatio = multipartValue(form, "aspect_ratio")
	req.XAIResolution = multipartValue(form, "resolution")
	req.Stream = parseBoolValue(multipartValue(form, "stream"))
	for _, field := range []struct {
		name  string
		value *json.RawMessage
	}{{"complexity", &req.Complexity}, {"prompt_rewriter", &req.PromptRewriter}, {"markup", &req.Markup}, {"svg", &req.SVG}} {
		if value := multipartValue(form, field.name); value != "" {
			*field.value, _ = json.Marshal(value)
		} else if len(multipartFiles(form, field.name)) > 0 {
			// Remember unsupported upload presence without loading its bytes.
			*field.value = json.RawMessage(`true`)
		}
	}
	if frames, ok, err := parseOptionalInt(multipartValue(form, "frame_count")); err != nil {
		return req, err
	} else if ok {
		req.FrameCount = &frames
	}
	if duration, ok, err := parseOptionalInt(multipartValue(form, "frame_duration_ms")); err != nil {
		return req, err
	} else if ok {
		req.FrameDurationMS = &duration
	}
	if n, ok, err := parseOptionalInt(multipartValue(form, "n")); err != nil {
		return req, err
	} else if ok {
		req.N = &n
	}
	if compression, ok, err := parseOptionalInt(multipartValue(form, "output_compression")); err != nil {
		return req, err
	} else if ok {
		req.OutputCompression = &compression
	}
	if partialImages, ok, err := parseOptionalInt(multipartValue(form, "partial_images")); err != nil {
		return req, err
	} else if ok {
		req.PartialImages = &partialImages
	}

	files := append([]*multipart.FileHeader(nil), multipartFiles(form, "image")...)
	files = append(files, multipartFiles(form, "image[]")...)
	for _, fh := range files {
		dataURL, err := dataURLFromFileHeader(fh)
		if err != nil {
			return req, err
		}
		req.Images = append(req.Images, imageReference{ImageURL: dataURL})
	}
	if isXAIImagesModel(req.Model) {
		for _, key := range []string{"image", "image[]", "images", "images[]"} {
			for _, value := range form.Value[key] {
				refs, err := parseXAIMultipartReferences(value)
				if err != nil {
					return req, err
				}
				req.Images = append(req.Images, refs...)
			}
		}
	}
	if masks := multipartFiles(form, "mask"); len(masks) > 0 {
		if len(masks) > 1 {
			return req, errors.New("only one mask file is supported")
		}
		maskURL, err := dataURLFromFileHeader(masks[0])
		if err != nil {
			return req, err
		}
		req.Mask = &imageReference{ImageURL: maskURL}
	}
	return req, nil
}

func ensureImageMultipartForm(c *gin.Context) (*multipart.Form, error) {
	if c == nil || c.Request == nil {
		return nil, errors.New("request is nil")
	}
	if c.Request.MultipartForm != nil {
		requestcapture.ObserveInput(c.Writer, nil)
		return c.Request.MultipartForm, nil
	}
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxImageMultipartBytes)
	if err := c.Request.ParseMultipartForm(maxImageUploadBytes); err != nil {
		releaseOpenAIMultipartRequest(c)
		return nil, fmt.Errorf("invalid multipart request: %w", err)
	}
	requestcapture.ObserveInput(c.Writer, nil)
	return c.Request.MultipartForm, nil
}

func (h *OpenAIImagesAPIHandler) validateImageRequest(req *openAIImageRequest, op imageOperation) error {
	if req == nil {
		return errors.New("request is required")
	}
	model := strings.TrimSpace(req.Model)
	if model == "" {
		model = h.imagesImageModel()
	}
	if !h.imageModelSupported(model, op) {
		return unsupportedImageErrorf("unsupported image model %q; configured image models are %s", req.Model, strings.Join(h.configuredImageModels(), ", "))
	}
	req.Model = model
	if strings.TrimSpace(req.Prompt) == "" {
		return errors.New("prompt is required")
	}
	if strings.EqualFold(strings.TrimSpace(req.ResponseFormat), "url") {
		if h.imagesResponseFormatURLDataURLEnabled() {
			req.ResponseFormat = "url"
		} else if h.imagesOverrideResponseFormatURLEnabled() {
			req.ResponseFormat = "b64_json"
		} else {
			return unsupportedImageErrorf("response_format=url is not supported; use b64_json")
		}
	}
	if rf := strings.TrimSpace(req.ResponseFormat); rf != "" && rf != "b64_json" && rf != "url" {
		return unsupportedImageErrorf("unsupported response_format %q", rf)
	}
	if strings.TrimSpace(req.OutputFormat) == "" {
		req.OutputFormat = "png"
	}
	if strings.EqualFold(strings.TrimSpace(req.Background), "transparent") && h.imagesOverrideTransparentBackgroundEnabled() {
		req.Background = "auto"
	}
	if err := validateImageRequestCount(req); err != nil {
		return err
	}
	if req.OutputCompression != nil && (*req.OutputCompression < 0 || *req.OutputCompression > 100) {
		return errors.New("output_compression must be between 0 and 100")
	}
	if req.PartialImages != nil && (*req.PartialImages < 0 || *req.PartialImages > 3) {
		return errors.New("partial_images must be between 0 and 3")
	}
	if op.action == imageEditOperation.action && len(req.Images) == 0 {
		return errors.New("at least one image is required")
	}
	applyOpenAIImageRequestDefaults(req)
	return nil
}

func applyOpenAIImageRequestDefaults(req *openAIImageRequest) {
	if req == nil {
		return
	}
	if req.N == nil {
		n := 1
		req.N = &n
	}
	if strings.TrimSpace(req.Quality) == "" {
		req.Quality = "auto"
	}
	if strings.TrimSpace(req.Background) == "" {
		req.Background = "auto"
	}
	if strings.TrimSpace(req.OutputFormat) == "" {
		req.OutputFormat = "png"
	}
	if req.OutputCompression == nil {
		compression := 100
		req.OutputCompression = &compression
	}
	if strings.TrimSpace(req.Moderation) == "" {
		req.Moderation = "auto"
	}
}

func validateImageRequestCount(req *openAIImageRequest) error {
	if req == nil {
		return errors.New("request is required")
	}
	n := 1
	if req.N != nil {
		n = *req.N
	}
	if n < 1 {
		return errors.New("n must be at least 1")
	}
	if n > maxImageRequestCount {
		return fmt.Errorf("n must be at most %d", maxImageRequestCount)
	}
	return nil
}

func validateImageRequestCountJSON(rawJSON []byte) error {
	var requestCount struct {
		N *int `json:"n"`
	}
	if err := json.Unmarshal(rawJSON, &requestCount); err != nil {
		return fmt.Errorf("invalid request: %w", err)
	}
	return validateImageRequestCount(&openAIImageRequest{N: requestCount.N})
}

func setOptionalString(dst map[string]any, key, value string) {
	if trimmed := strings.TrimSpace(value); trimmed != "" {
		dst[key] = trimmed
	}
}

func imageURLFromReference(ref imageReference) (string, error) {
	switch v := ref.ImageURL.(type) {
	case string:
		if strings.TrimSpace(v) == "" {
			return "", errors.New("image_url is empty")
		}
		return strings.TrimSpace(v), nil
	case map[string]any:
		raw, ok := v["url"]
		if !ok {
			return "", errors.New("image_url.url is required")
		}
		url, ok := raw.(string)
		if !ok || strings.TrimSpace(url) == "" {
			return "", errors.New("image_url.url must be a non-empty string")
		}
		return strings.TrimSpace(url), nil
	default:
		return "", errors.New("image_url is required")
	}
}

func dataURLFromFileHeader(fh *multipart.FileHeader) (string, error) {
	return dataURLFromFileHeaderWithLimit(fh, maxImageUploadBytes)
}

func dataURLFromFileHeaderWithLimit(fh *multipart.FileHeader, maxBytes int64) (string, error) {
	if fh == nil {
		return "", errors.New("image file is required")
	}
	if maxBytes < 1 {
		return "", errors.New("image file limit is invalid")
	}
	if fh.Size > maxBytes {
		return "", fmt.Errorf("image file %q exceeds %d bytes", fh.Filename, maxBytes)
	}
	file, err := fh.Open()
	if err != nil {
		return "", fmt.Errorf("open image file: %w", err)
	}
	defer func() { _ = file.Close() }()
	limited := io.LimitReader(file, maxBytes+1)
	var header [512]byte
	headerBytes, err := io.ReadFull(limited, header[:])
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return "", fmt.Errorf("read image file: %w", err)
	}
	if headerBytes == 0 {
		return "", errors.New("image file is empty")
	}
	mimeType := strings.TrimSpace(fh.Header.Get("Content-Type"))
	if mimeType == "" || mimeType == "application/octet-stream" {
		mimeType = http.DetectContentType(header[:headerBytes])
	}
	prefix := "data:" + mimeType + ";base64,"
	var dataURL strings.Builder
	if fh.Size > 0 {
		encodedBytes := ((fh.Size + 2) / 3) * 4
		dataURL.Grow(len(prefix) + int(encodedBytes))
	}
	dataURL.WriteString(prefix)
	encoder := base64.NewEncoder(base64.StdEncoding, &dataURL)
	if _, err = encoder.Write(header[:headerBytes]); err != nil {
		_ = encoder.Close()
		return "", fmt.Errorf("encode image file: %w", err)
	}
	copied, copyErr := io.Copy(encoder, limited)
	closeErr := encoder.Close()
	if copyErr != nil {
		return "", fmt.Errorf("read image file: %w", copyErr)
	}
	if closeErr != nil {
		return "", fmt.Errorf("encode image file: %w", closeErr)
	}
	if int64(headerBytes)+copied > maxBytes {
		return "", fmt.Errorf("image file %q exceeds %d bytes", fh.Filename, maxBytes)
	}
	return dataURL.String(), nil
}

func multipartValue(form *multipart.Form, key string) string {
	if form == nil || form.Value == nil {
		return ""
	}
	values := form.Value[key]
	if len(values) == 0 {
		return ""
	}
	return strings.TrimSpace(values[0])
}

func multipartFiles(form *multipart.Form, key string) []*multipart.FileHeader {
	if form == nil || form.File == nil {
		return nil
	}
	return form.File[key]
}

func parseOptionalInt(value string) (int, bool, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, false, nil
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return 0, false, fmt.Errorf("invalid integer value %q", value)
	}
	return parsed, true, nil
}

func parseBoolValue(value string) bool {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "1", "t", "true", "yes", "y", "on":
		return true
	default:
		return false
	}
}
