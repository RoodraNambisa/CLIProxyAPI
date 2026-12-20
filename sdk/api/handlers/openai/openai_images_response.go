package openai

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"
	"net/http"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	executorhelps "github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/tidwall/gjson"
	_ "golang.org/x/image/webp"
)

type imageOutputItem struct {
	Type          string          `json:"type"`
	Result        string          `json:"result"`
	RevisedPrompt string          `json:"revised_prompt,omitempty"`
	OutputFormat  string          `json:"output_format,omitempty"`
	Size          string          `json:"size,omitempty"`
	Background    string          `json:"background,omitempty"`
	Quality       string          `json:"quality,omitempty"`
	Usage         json.RawMessage `json:"usage,omitempty"`
	InputTokens   json.RawMessage `json:"input_tokens,omitempty"`
	OutputTokens  json.RawMessage `json:"output_tokens,omitempty"`
	TotalTokens   json.RawMessage `json:"total_tokens,omitempty"`

	InputTokensDetails  json.RawMessage `json:"input_tokens_details,omitempty"`
	OutputTokensDetails json.RawMessage `json:"output_tokens_details,omitempty"`
}

type imageResult struct {
	B64JSON       string `json:"b64_json,omitempty"`
	URL           string `json:"url,omitempty"`
	RevisedPrompt string `json:"revised_prompt,omitempty"`
	OutputFormat  string `json:"-"`
	Size          string `json:"-"`
	Background    string `json:"-"`
	Quality       string `json:"-"`
}

type imagesResponse struct {
	Aggregation  *webImageAggregationSummary `json:"aggregation,omitempty"`
	Created      int64                       `json:"created"`
	Data         []imageResult               `json:"data"`
	Usage        json.RawMessage             `json:"usage,omitempty"`
	Background   string                      `json:"background,omitempty"`
	OutputFormat string                      `json:"output_format,omitempty"`
	Quality      string                      `json:"quality,omitempty"`
	Size         string                      `json:"size,omitempty"`
}

type responsesImageObject struct {
	CreatedAt int64                      `json:"created_at"`
	Output    []imageOutputItem          `json:"output"`
	Usage     json.RawMessage            `json:"usage,omitempty"`
	ToolUsage map[string]json.RawMessage `json:"tool_usage,omitempty"`
}

type responseCompletedEvent struct {
	Type     string               `json:"type"`
	Response responsesImageObject `json:"response"`
}

type responseOutputItemDoneEvent struct {
	Type string          `json:"type"`
	Item imageOutputItem `json:"item"`
}

type responsePartialImageEvent struct {
	Type              string `json:"type"`
	PartialImageB64   string `json:"partial_image_b64"`
	PartialImageIndex *int   `json:"partial_image_index,omitempty"`
	OutputFormat      string `json:"output_format,omitempty"`
}

type imageStreamEvent struct {
	Type              string          `json:"type"`
	B64JSON           string          `json:"b64_json,omitempty"`
	URL               string          `json:"url,omitempty"`
	RevisedPrompt     string          `json:"revised_prompt,omitempty"`
	PartialImageIndex *int            `json:"partial_image_index,omitempty"`
	ImageIndex        *int            `json:"image_index,omitempty"`
	AttemptIndex      *int            `json:"attempt_index,omitempty"`
	Usage             json.RawMessage `json:"usage,omitempty"`
}

func mimeTypeFromOutputFormat(outputFormat string) string {
	outputFormat = strings.ToLower(strings.TrimSpace(outputFormat))
	if outputFormat == "" {
		return "image/png"
	}
	if strings.Contains(outputFormat, "/") {
		return outputFormat
	}
	switch outputFormat {
	case "png":
		return "image/png"
	case "jpg", "jpeg":
		return "image/jpeg"
	case "webp":
		return "image/webp"
	case "gif":
		return "image/gif"
	default:
		return "image/png"
	}
}

func imageDataURL(b64JSON, outputFormat string) string {
	return "data:" + mimeTypeFromOutputFormat(outputFormat) + ";base64," + b64JSON
}

func imageResponseFormatIsURL(responseFormat string) bool {
	return strings.EqualFold(strings.TrimSpace(responseFormat), "url")
}

func applyImageResponseFormat(out *imagesResponse, responseFormat string) {
	if out == nil || !imageResponseFormatIsURL(responseFormat) {
		return
	}
	for i := range out.Data {
		if strings.TrimSpace(out.Data[i].B64JSON) == "" {
			continue
		}
		out.Data[i].URL = imageDataURL(out.Data[i].B64JSON, out.Data[i].OutputFormat)
		out.Data[i].B64JSON = ""
	}
}

func convertResponsesToImagesResponse(raw []byte, fallbackCreated int64) ([]byte, error) {
	out, err := parseResponsesToImagesResponse(raw, fallbackCreated)
	if err != nil {
		return nil, err
	}
	return json.Marshal(out)
}

func imageConversionErrorMessage(err error) *interfaces.ErrorMessage {
	status := http.StatusBadGateway
	var statusError interface{ StatusCode() int }
	if errors.As(err, &statusError) && statusError != nil && statusError.StatusCode() > 0 {
		status = statusError.StatusCode()
	}
	return &interfaces.ErrorMessage{StatusCode: status, Error: err}
}

func parseResponsesToImagesResponse(raw []byte, fallbackCreated int64) (imagesResponse, error) {
	respObj := responsesImageResult(raw)
	if !respObj.Exists() || !respObj.IsObject() {
		return imagesResponse{}, errors.New("invalid Codex response")
	}
	created := respObj.Get("created_at").Int()
	if created == 0 {
		created = fallbackCreated
	}
	out := imagesResponse{
		Created: created,
		Data:    imageResultsFromOutputResult(respObj.Get("output")),
	}
	if len(out.Data) == 0 {
		if responsesImageCompletedWithText(respObj) {
			return imagesResponse{}, executorhelps.NewOpenAIImageModerationError()
		}
		return imagesResponse{}, errors.New("upstream did not return image output")
	}
	out.applyMetadataFromFirstImage()
	if usage := imageUsageFromResponseResult(respObj); len(bytes.TrimSpace(usage)) > 0 && string(bytes.TrimSpace(usage)) != "null" {
		out.Usage = usage
	}
	return out, nil
}

func responsesImageResult(raw []byte) gjson.Result {
	root := gjson.ParseBytes(raw)
	if response := root.Get("response"); response.IsObject() {
		return response
	}
	return root
}

func responsesImageCompletedWithText(response gjson.Result) bool {
	if !response.Exists() || !response.IsObject() || !responsesImageCompletedSuccessfully(response) {
		return false
	}
	return responsesOutputHasAssistantText(response.Get("output"))
}

func responsesImageCompletedSuccessfully(response gjson.Result) bool {
	if responseError := response.Get("error"); responseError.Exists() && responseError.Type != gjson.Null {
		raw := strings.TrimSpace(responseError.Raw)
		if raw != "" && raw != "null" && raw != "{}" {
			return false
		}
	}
	status := strings.ToLower(strings.TrimSpace(response.Get("status").String()))
	if status == "" {
		return true
	}
	switch status {
	case "complete", "completed", "done", "finished", "finished_successfully", "success", "succeeded":
		return true
	default:
		return false
	}
}

func responsesOutputHasAssistantText(output gjson.Result) bool {
	if !output.IsArray() {
		return false
	}
	for _, item := range output.Array() {
		if responseMessageHasAssistantText(item) {
			return true
		}
	}
	return false
}

func responseMessageHasAssistantText(item gjson.Result) bool {
	if !strings.EqualFold(strings.TrimSpace(item.Get("type").String()), "message") {
		return false
	}
	role := strings.TrimSpace(item.Get("role").String())
	if role != "" && !strings.EqualFold(role, "assistant") {
		return false
	}
	for _, content := range item.Get("content").Array() {
		switch strings.ToLower(strings.TrimSpace(content.Get("type").String())) {
		case "output_text":
			if strings.TrimSpace(content.Get("text").String()) != "" {
				return true
			}
		case "refusal":
			if strings.TrimSpace(content.Get("refusal").String()) != "" || strings.TrimSpace(content.Get("text").String()) != "" {
				return true
			}
		}
	}
	return false
}

func imageResultsFromOutputResult(output gjson.Result) []imageResult {
	if !output.IsArray() {
		return nil
	}
	items := output.Array()
	results := make([]imageResult, 0, len(items))
	for i := range items {
		result, ok := imageResultFromOutputItemResult(items[i])
		if ok {
			results = append(results, result)
		}
	}
	return results
}

func imageResultFromOutputItemResult(item gjson.Result) (imageResult, bool) {
	if item.Get("type").String() != "image_generation_call" {
		return imageResult{}, false
	}
	b64 := strings.TrimSpace(item.Get("result").String())
	if b64 == "" {
		return imageResult{}, false
	}
	result := imageResult{
		B64JSON:       b64,
		RevisedPrompt: item.Get("revised_prompt").String(),
		OutputFormat:  item.Get("output_format").String(),
		Size:          item.Get("size").String(),
		Background:    item.Get("background").String(),
		Quality:       item.Get("quality").String(),
	}
	inferImageResultMetadata(&result)
	return result, true
}

func imageRawMessageFromResult(result gjson.Result) json.RawMessage {
	if !result.Exists() || strings.TrimSpace(result.Raw) == "" || strings.TrimSpace(result.Raw) == "null" {
		return nil
	}
	return json.RawMessage([]byte(result.Raw))
}

func imageResultsFromOutput(items []imageOutputItem) []imageResult {
	results := make([]imageResult, 0, len(items))
	for i := range items {
		if items[i].Type != "image_generation_call" || strings.TrimSpace(items[i].Result) == "" {
			continue
		}
		result := imageResult{
			B64JSON:       items[i].Result,
			RevisedPrompt: items[i].RevisedPrompt,
			OutputFormat:  items[i].OutputFormat,
			Size:          items[i].Size,
			Background:    items[i].Background,
			Quality:       items[i].Quality,
		}
		inferImageResultMetadata(&result)
		results = append(results, result)
	}
	return results
}

func inferImageResultMetadata(result *imageResult) {
	if result == nil || strings.TrimSpace(result.B64JSON) == "" {
		return
	}
	if strings.EqualFold(strings.TrimSpace(result.OutputFormat), "auto") {
		result.OutputFormat = ""
	}
	if strings.EqualFold(strings.TrimSpace(result.Size), "auto") {
		result.Size = ""
	}
	if strings.EqualFold(strings.TrimSpace(result.Quality), "auto") {
		result.Quality = ""
	}
	if strings.EqualFold(strings.TrimSpace(result.Background), "auto") {
		result.Background = ""
	}
	if strings.TrimSpace(result.OutputFormat) != "" && strings.TrimSpace(result.Size) != "" {
		return
	}
	imageConfig, format, errDecode := image.DecodeConfig(base64.NewDecoder(
		base64.StdEncoding,
		strings.NewReader(result.B64JSON),
	))
	if errDecode != nil {
		return
	}
	if strings.TrimSpace(result.OutputFormat) == "" {
		result.OutputFormat = normalizeDecodedImageFormat(format)
	}
	if strings.TrimSpace(result.Size) == "" && imageConfig.Width > 0 && imageConfig.Height > 0 {
		result.Size = fmt.Sprintf("%dx%d", imageConfig.Width, imageConfig.Height)
	}
}

func normalizeDecodedImageFormat(format string) string {
	switch strings.ToLower(strings.TrimSpace(format)) {
	case "jpg":
		return "jpeg"
	case "png", "jpeg", "gif", "webp":
		return strings.ToLower(strings.TrimSpace(format))
	default:
		return ""
	}
}

func (r *imagesResponse) applyMetadataFromFirstImage() {
	if r == nil || len(r.Data) == 0 {
		return
	}
	first := r.Data[0]
	r.Background = first.Background
	r.OutputFormat = first.OutputFormat
	r.Quality = first.Quality
	r.Size = first.Size
}

func applyRequestedImageMetadata(response *imagesResponse, request openAIImageRequest) {
	if response == nil {
		return
	}
	quality := strings.ToLower(strings.TrimSpace(request.Quality))
	background := strings.ToLower(strings.TrimSpace(request.Background))
	if quality == "auto" {
		quality = ""
	}
	if background == "auto" {
		background = ""
	}
	for index := range response.Data {
		inferImageResultMetadata(&response.Data[index])
		if strings.TrimSpace(response.Data[index].Quality) == "" {
			response.Data[index].Quality = quality
		}
		if strings.TrimSpace(response.Data[index].Background) == "" {
			response.Data[index].Background = background
		}
	}
	response.applyMetadataFromFirstImage()
}
