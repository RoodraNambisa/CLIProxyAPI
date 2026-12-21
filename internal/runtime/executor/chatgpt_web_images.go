package executor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	fhttp "github.com/bogdanfinn/fhttp"
	"github.com/google/uuid"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/imagetasks"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
	_ "golang.org/x/image/webp"
)

const (
	chatGPTWebMaxImageBytes             = helps.ChatGPTWebMaxImageBytes
	chatGPTWebMaxImageRequestBytes      = helps.ChatGPTWebMaxImageRequestBytes
	chatGPTWebMaxImageResponseBytes     = config.DefaultChatGPTWebMaxImageResponseMegabytes << 20
	chatGPTWebMaxImageEditDecodedBytes  = 96 << 20
	chatGPTWebDecodedImageBytesPerPixel = 8
	chatGPTWebImageEditBytesPerPixel    = 16
	chatGPTWebMaxImagePixels            = chatGPTWebMaxImageEditDecodedBytes / chatGPTWebDecodedImageBytesPerPixel
	chatGPTWebMaxOutputImagePixels      = config.MaxChatGPTWebMaxResizeEdgePixels * config.MaxChatGPTWebMaxResizeEdgePixels
	chatGPTWebImageDownloadAccept       = "image/png,image/jpeg,image/gif,image/webp,application/octet-stream;q=0.8"
	chatGPTWebMaxAssetRedirects         = 5
	chatGPTWebAssetSettleAttempts       = 4
	chatGPTWebImageMaxPollAttempts      = 180
	chatGPTWebImageStreamMaxBytes       = 128 << 20
	chatGPTWebImageStreamMaxEvents      = 65_536
	chatGPTWebPollResponseMaxBytes      = 128 << 20
	chatGPTWebImageTaskMaxPages         = 8
	chatGPTWebImageResponseJSONOverhead = 8 << 20
	chatGPTWebImageRateLimitClientBody  = `{"error":{"message":"Rate limit reached for requests. Please try again later.","type":"rate_limit_error","code":"rate_limit_exceeded"}}`
	chatGPTWebImageNoOutputMessage      = "chatgpt web image generation completed without an image"
)

var chatGPTWebAssetHostSuffixes = []string{
	"blob.core.windows.net",
	"chatgpt.com",
	"oaiusercontent.com",
	"oaistatic.com",
	"openai.com",
}

var chatGPTWebImagePollMetrics struct {
	attempts atomic.Uint64
	acquired atomic.Uint64
}

var chatGPTWebImageProtocolMetrics struct {
	taskIDsObserved                  atomic.Uint64
	exactStreamsStarted              atomic.Uint64
	exactStreamsCompleted            atomic.Uint64
	exactStreamFallbacks             atomic.Uint64
	finalMessagesCaptured            atomic.Uint64
	taskPagesFetched                 atomic.Uint64
	hiddenOutputsIgnored             atomic.Uint64
	incompletePointersObserved       atomic.Uint64
	allSourcesExhaustedWithoutOutput atomic.Uint64
	taskPagesEmpty                   atomic.Uint64
	taskPagesUnrecognized            atomic.Uint64
	taskPageParseErrors              atomic.Uint64
	taskRecords                      atomic.Uint64
	taskInvalidRecords               atomic.Uint64
	taskImageRecords                 atomic.Uint64
	taskMatchedRecords               atomic.Uint64
	taskOtherConversationRecords     atomic.Uint64
	taskIdentityMismatchRecords      atomic.Uint64
	taskMissingIDRecords             atomic.Uint64
	taskMissingResponseIDRecords     atomic.Uint64
}

var errChatGPTWebImageResponseBudgetExceeded = errors.New("chatgpt web image response budget exceeded")

var (
	errChatGPTWebImageStreamClosedByWatcher = errors.New("chatgpt web image stream closed by task watcher")
	errChatGPTWebImageIncompleteStream      = errors.New("chatgpt web image incomplete stream")
)

type chatGPTWebUploadedImage struct {
	FileID   string
	FileName string
	MIMEType string
	Size     int
	Width    int
	Height   int
}

type chatGPTWebImageExecution struct {
	response *fhttp.Response
	headers  http.Header
	inputIDs map[string]struct{}
	turn     helps.ChatGPTWebImageTurn
}

func (e *ChatGPTWebExecutor) buildChatGPTWebConversationMessages(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, messages []helps.ChatGPTWebMessage, projections ...*helps.ChatGPTWebUsageProjection) ([]map[string]any, error) {
	var projection *helps.ChatGPTWebUsageProjection
	if len(projections) > 0 {
		projection = projections[0]
	}
	output := make([]map[string]any, 0, len(messages))
	for index := range messages {
		message := &messages[index]
		if strings.TrimSpace(message.ID) == "" {
			message.ID = uuid.NewString()
		}
		parts := make([]any, 0, len(message.Parts))
		uploads := make([]chatGPTWebUploadedImage, 0, len(message.Parts))
		for index, part := range message.Parts {
			if part.Text != "" {
				parts = append(parts, part.Text)
			}
			if strings.TrimSpace(part.ImageURL) == "" {
				continue
			}
			uploaded, err := e.uploadChatGPTWebImage(ctx, client, credential, part.ImageURL, fmt.Sprintf("image_%d.png", index+1))
			if err != nil {
				return nil, err
			}
			uploads = append(uploads, uploaded)
			projection.AddImage(helps.ChatGPTWebUsageImage{
				Model: messageUsageModel(projection), Detail: part.ImageDetail, Use: "input",
				Width: uploaded.Width, Height: uploaded.Height,
			})
			parts = append(parts, map[string]any{
				"content_type":  "image_asset_pointer",
				"asset_pointer": "file-service://" + uploaded.FileID,
				"width":         uploaded.Width,
				"height":        uploaded.Height,
				"size_bytes":    uploaded.Size,
			})
		}
		item := map[string]any{
			"id":     message.ID,
			"author": map[string]any{"role": message.Role},
		}
		if len(uploads) == 0 {
			item["content"] = map[string]any{
				"content_type": "text",
				"parts":        []string{chatGPTWebTextParts(parts)},
			}
		} else {
			attachments := make([]any, 0, len(uploads))
			for _, uploaded := range uploads {
				attachments = append(attachments, chatGPTWebAttachment(uploaded))
			}
			item["content"] = map[string]any{"content_type": "multimodal_text", "parts": parts}
			item["metadata"] = map[string]any{"attachments": attachments}
		}
		output = append(output, item)
	}
	return output, nil
}

func messageUsageModel(projection *helps.ChatGPTWebUsageProjection) string {
	if projection == nil {
		return ""
	}
	return projection.Model()
}

func chatGPTWebTextParts(parts []any) string {
	var text strings.Builder
	for _, part := range parts {
		if value, ok := part.(string); ok {
			text.WriteString(value)
		}
	}
	return text.String()
}

func (e *ChatGPTWebExecutor) executeChatGPTWebImage(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, prepared *chatGPTWebPreparedRequest) ([]byte, http.Header, error) {
	execution, err := e.beginChatGPTWebImage(ctx, client, credential, prepared)
	if err != nil {
		return nil, nil, err
	}
	completed, err := e.finishChatGPTWebImage(ctx, client, credential, prepared, execution)
	return completed, execution.headers, chatGPTWebCommittedRequestError(ctx, chatGPTWebImageRequestError(err))
}

func (e *ChatGPTWebExecutor) beginChatGPTWebImage(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, prepared *chatGPTWebPreparedRequest) (*chatGPTWebImageExecution, error) {
	imageRequest := prepared.request.Image
	if imageRequest == nil {
		return nil, errors.New("chatgpt web image request is nil")
	}
	upstreamPrompt := chatGPTWebImageUpstreamPrompt(imageRequest.Prompt, imageRequest.Action, prepared.imageSizeMatch)
	if normalizeChatGPTWebImageOutputFormat(imageRequest.OutputFormat) == "gif" {
		upstreamPrompt = helps.ChatGPTWebGIFPrompt(upstreamPrompt, imageRequest.FrameCount, imageRequest.FrameDurationMS)
	}
	imageInputs := append([]string(nil), imageRequest.Images...)
	uploads := make([]chatGPTWebUploadedImage, 0, len(imageInputs))
	inputIDs := make(map[string]struct{}, len(imageInputs))
	uploadStarted := time.Now()
	imagetasks.SetStage(ctx, "uploading_inputs")
	var uploadObserved sync.Once
	finishUploadObservation := func() {
		uploadObserved.Do(func() {
			cliproxyexecutor.ObserveRequestPhaseContext(ctx, cliproxyexecutor.ImagePhaseInputUpload, uploadStarted)
		})
	}
	defer finishUploadObservation()
	for index, imageURL := range imageInputs {
		uploaded, err := e.uploadChatGPTWebImage(ctx, client, credential, imageURL, fmt.Sprintf("image_%d.png", index+1))
		if err != nil {
			return nil, err
		}
		uploads = append(uploads, uploaded)
		prepared.usageProjection.AddImage(helps.ChatGPTWebUsageImage{
			Model: chatgptwebauth.ImageModel, Detail: "high", Use: "image_generation_input",
			Width: uploaded.Width, Height: uploaded.Height,
		})
		inputIDs[uploaded.FileID] = struct{}{}
	}
	finishUploadObservation()

	requirementsStarted := time.Now()
	imagetasks.SetStage(ctx, "fetching_requirements")
	bootstrapCtx := cliproxyexecutor.WithImageBootstrapPolicy(ctx, prepared.bootstrapPolicy)
	requirements, err := e.chatGPTWebRequirements(chatgptwebauth.WithSentinelComputeScope(bootstrapCtx, "images"), client, credential, prepared.sentinelPolicy)
	cliproxyexecutor.ObserveRequestPhaseContext(ctx, cliproxyexecutor.ImagePhaseRequirements, requirementsStarted)
	if err != nil {
		return nil, err
	}
	upstreamModel := prepared.imageUpstreamModel
	if upstreamModel == "" {
		upstreamModel = e.chatGPTWebImageUpstreamModel()
	}
	prepareStarted := time.Now()
	imagetasks.SetStage(ctx, "preparing_conversation")
	conduit, err := e.prepareChatGPTWebImageConversation(ctx, client, credential, requirements, upstreamModel, prepared.imageThinkingEffort, upstreamPrompt)
	cliproxyexecutor.ObserveRequestPhaseContext(ctx, cliproxyexecutor.ImagePhaseConversationPrepare, prepareStarted)
	if err != nil {
		return nil, err
	}
	upstreamStarted := time.Now()
	imagetasks.SetStage(ctx, "starting_generation")
	response, turn, err := e.openChatGPTWebImageConversation(ctx, client, credential, requirements, upstreamModel, prepared.imageThinkingEffort, conduit, upstreamPrompt, uploads)
	cliproxyexecutor.ObserveRequestPhaseContext(ctx, cliproxyexecutor.ImagePhaseUpstreamInitial, upstreamStarted)
	if err != nil {
		return nil, err
	}
	prepared.releaseRequestBody()
	return &chatGPTWebImageExecution{
		response: response,
		headers:  cloneChatGPTWebHeaders(response.Header),
		inputIDs: inputIDs,
		turn:     turn,
	}, nil
}

func chatGPTWebImageUpstreamPrompt(prompt, action string, match *helps.ChatGPTWebImageSizeMatch) string {
	prompt = strings.TrimSpace(prompt)
	if match == nil || strings.TrimSpace(match.Ratio) == "" {
		return prompt
	}
	if strings.EqualFold(strings.TrimSpace(action), "edit") {
		return prompt + "\n\n" + fmt.Sprintf(
			"Recompose, crop, or extend the edited image so the final canvas is exactly %d×%d pixels (width × height), with an aspect ratio of %s. Preserve the subject's natural proportions; do not stretch or distort the subject. If exact pixel dimensions are unavailable, preserve the %s aspect ratio exactly.",
			match.Width, match.Height, match.Ratio, match.Ratio,
		)
	}
	return prompt + "\n\n" + fmt.Sprintf(
		"Set the final image canvas to exactly %d×%d pixels (width × height), with an aspect ratio of %s. If exact pixel dimensions are unavailable, preserve the %s aspect ratio exactly.",
		match.Width, match.Height, match.Ratio, match.Ratio,
	)
}

func (e *ChatGPTWebExecutor) prepareChatGPTWebImageConversation(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, requirements chatGPTWebRequirements, upstreamModel, thinkingEffort, prompt string) (string, error) {
	path := "/backend-api/f/conversation/prepare"
	prepareRequirements := requirements
	prepareRequirements.SOToken = ""
	headers := chatGPTWebRequirementsHeaders(e.chatGPTWebHeaders(credential, path, nil), prepareRequirements)
	headers["accept"] = "*/*"
	headers["content-type"] = "application/json"
	timezone := e.chatGPTWebTimezoneForClient(client)
	prompt, metadata := helps.ChatGPTWebImageToolInput(prompt)
	partialQuery := chatGPTWebUserTextMessage(prompt)
	partialQuery["metadata"] = metadata
	body := map[string]any{
		"action":                 "next",
		"fork_from_shared_post":  false,
		"parent_message_id":      uuid.NewString(),
		"model":                  upstreamModel,
		"client_prepare_state":   "success",
		"timezone_offset_min":    timezone.OffsetMinutes,
		"timezone":               timezone.Timezone,
		"conversation_mode":      map[string]any{"kind": "primary_assistant"},
		"system_hints":           []string{"picture_v2"},
		"partial_query":          partialQuery,
		"supports_buffering":     true,
		"supported_encodings":    []string{"v1"},
		"client_contextual_info": map[string]any{"app_name": "chatgpt.com"},
	}
	if thinkingEffort != "" {
		body["thinking_effort"] = thinkingEffort
	}
	_, data, err := e.doChatGPTWebJSONWithHeaders(ctx, client, credential, path, headers, body)
	if err != nil {
		return "", err
	}
	token := strings.TrimSpace(gjsonString(data, "conduit_token"))
	if token == "" {
		return "", chatGPTWebLocalProtocolError(
			http.StatusBadGateway,
			"chatgpt web image prepare response is missing conduit token",
		)
	}
	return token, nil
}

func (e *ChatGPTWebExecutor) openChatGPTWebImageConversation(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, requirements chatGPTWebRequirements, upstreamModel, thinkingEffort, conduit, prompt string, uploads []chatGPTWebUploadedImage) (*fhttp.Response, helps.ChatGPTWebImageTurn, error) {
	path := "/backend-api/f/conversation"
	headers := chatGPTWebRequirementsHeaders(e.chatGPTWebHeaders(credential, path, nil), requirements)
	headers["accept"] = "text/event-stream"
	headers["content-type"] = "application/json"
	headers["x-conduit-token"] = conduit
	headers["x-oai-turn-trace-id"] = uuid.NewString()
	prompt, metadata := helps.ChatGPTWebImageToolInput(prompt)
	parts := make([]any, 0, len(uploads)+1)
	attachments := make([]any, 0, len(uploads))
	for _, uploaded := range uploads {
		parts = append(parts, map[string]any{
			"content_type":  "image_asset_pointer",
			"asset_pointer": "file-service://" + uploaded.FileID,
			"width":         uploaded.Width,
			"height":        uploaded.Height,
			"size_bytes":    uploaded.Size,
		})
		attachments = append(attachments, chatGPTWebAttachment(uploaded))
	}
	parts = append(parts, prompt)
	content := map[string]any{"content_type": "text", "parts": []string{prompt}}
	if len(uploads) > 0 {
		content = map[string]any{"content_type": "multimodal_text", "parts": parts}
	}
	metadata["developer_mode_connector_ids"] = []any{}
	metadata["selected_github_repos"] = []any{}
	metadata["selected_all_github_repos"] = false
	if len(attachments) > 0 {
		metadata["attachments"] = attachments
	}
	turn := helps.ChatGPTWebImageTurn{
		MessageID: uuid.NewString(),
		CreatedAt: float64(time.Now().UnixNano()) / 1e9,
	}
	timezone := e.chatGPTWebTimezoneForClient(client)
	body := map[string]any{
		"action": "next",
		"messages": []any{map[string]any{
			"id": turn.MessageID, "author": map[string]any{"role": "user"}, "create_time": turn.CreatedAt,
			"content": content, "metadata": metadata,
		}},
		"parent_message_id":                    uuid.NewString(),
		"model":                                upstreamModel,
		"client_prepare_state":                 "sent",
		"timezone_offset_min":                  timezone.OffsetMinutes,
		"timezone":                             timezone.Timezone,
		"conversation_mode":                    map[string]any{"kind": "primary_assistant"},
		"enable_message_followups":             true,
		"system_hints":                         []string{"picture_v2"},
		"supports_buffering":                   true,
		"supported_encodings":                  []string{"v1"},
		"client_contextual_info":               chatGPTWebClientContext(),
		"paragen_cot_summary_display_override": "allow",
		"force_parallel_switch":                "auto",
	}
	if thinkingEffort != "" {
		body["thinking_effort"] = thinkingEffort
	}
	response, err := e.doChatGPTWebJSONStream(ctx, client, credential, path, headers, body)
	return response, turn, err
}

func (e *ChatGPTWebExecutor) uploadChatGPTWebImage(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, imageURL, fileName string) (chatGPTWebUploadedImage, error) {
	data, mimeType, err := decodeChatGPTWebImageReference(imageURL)
	if err != nil {
		return chatGPTWebUploadedImage{}, statusErr{code: http.StatusBadRequest, msg: err.Error(), skipAuthResult: true}
	}
	config, err := chatGPTWebReferenceImageConfig(data, mimeType)
	if err != nil {
		return chatGPTWebUploadedImage{}, statusErr{code: http.StatusBadRequest, msg: "decode image: " + err.Error(), skipAuthResult: true}
	}
	if extension := extensionForChatGPTWebMIME(mimeType); extension != "" {
		fileName = strings.TrimSuffix(fileName, filepath.Ext(fileName)) + extension
	}
	path := "/backend-api/files"
	_, metadataData, err := e.doChatGPTWebJSON(ctx, client, credential, path, map[string]any{
		"file_name":                 fileName,
		"file_size":                 len(data),
		"use_case":                  "multimodal",
		"width":                     config.Width,
		"height":                    config.Height,
		"mime_type":                 mimeType,
		"client_resolved_mime_type": mimeType,
		"timezone_offset_min":       e.chatGPTWebTimezoneForClient(client).OffsetMinutes,
		"store_in_library":          false,
	})
	if err != nil {
		return chatGPTWebUploadedImage{}, chatGPTWebAssetNetworkError(ctx, "signing", chatGPTWebLibraryUploadSize(err, len(data)))
	}
	var metadata map[string]any
	if err := json.Unmarshal(metadataData, &metadata); err != nil {
		return chatGPTWebUploadedImage{}, chatGPTWebLocalProtocolError(
			http.StatusBadGateway,
			"decode chatgpt web upload metadata: "+err.Error(),
		)
	}
	fileID := strings.TrimSpace(fmt.Sprint(metadata["file_id"]))
	uploadURL := strings.TrimSpace(fmt.Sprint(metadata["upload_url"]))
	if fileID == "" || fileID == "<nil>" || uploadURL == "" || uploadURL == "<nil>" {
		return chatGPTWebUploadedImage{}, chatGPTWebLocalProtocolError(
			http.StatusBadGateway,
			"chatgpt web upload response is incomplete",
		)
	}
	uploadHeaders := map[string]string{
		"content-type":    mimeType,
		"x-ms-blob-type":  "BlockBlob",
		"x-ms-version":    "2020-04-08",
		"origin":          e.chatGPTWebBaseURL(),
		"referer":         e.chatGPTWebBaseURL() + "/",
		"accept":          "application/json, text/plain, */*",
		"accept-language": credential.Persona.AcceptLanguage,
	}
	response, finalUploadURL, err := e.doChatGPTWebAssetRequest(ctx, client, credential, http.MethodPut, uploadURL, uploadHeaders, data, true)
	if err != nil {
		sanitizedErr := newChatGPTWebAssetTransportError(ctx, "upload", err)
		helps.RecordAPIResponseError(ctx, e.configSnapshot(), sanitizedErr)
		return chatGPTWebUploadedImage{}, sanitizedErr
	}
	payload, errRead := readChatGPTWebErrorBody(response.Body)
	errClose := response.Body.Close()
	if errRead != nil || errClose != nil {
		cause := errRead
		if cause == nil {
			cause = errClose
		}
		sanitizedErr := newChatGPTWebAssetTransportError(ctx, "upload response", cause)
		helps.RecordAPIResponseError(ctx, e.configSnapshot(), sanitizedErr)
		return chatGPTWebUploadedImage{}, sanitizedErr
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return chatGPTWebUploadedImage{}, newChatGPTWebAssetStatusError(response.StatusCode, finalUploadURL, payload, response.Header, "file_upload")
	}
	if err := e.confirmChatGPTWebImageUpload(ctx, client, credential, fileID, fileName); err != nil {
		return chatGPTWebUploadedImage{}, chatGPTWebAssetNetworkError(ctx, "confirmation", chatGPTWebLibraryUploadSize(err, len(data)))
	}
	return chatGPTWebUploadedImage{
		FileID: fileID, FileName: fileName, MIMEType: mimeType, Size: len(data), Width: config.Width, Height: config.Height,
	}, nil
}

func (e *ChatGPTWebExecutor) confirmChatGPTWebImageUpload(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, fileID, fileName string) error {
	const path = "/backend-api/files/process_upload_stream"
	headers := e.chatGPTWebHeaders(credential, path, map[string]string{"accept": "text/event-stream", "content-type": "application/json"})
	body := map[string]any{
		"file_id": fileID, "file_name": fileName, "use_case": "multimodal", "index_for_retrieval": false,
		"metadata": map[string]any{"store_in_library": false},
	}
	payload, _ := json.Marshal(body)
	e.recordChatGPTWebRequest(ctx, credential, http.MethodPost, path, headers, payload)
	response, err := client.DoJSONStream(ctx, http.MethodPost, e.chatGPTWebBaseURL()+path, headers, body)
	if err != nil {
		return chatGPTWebTransportDiagnosticError(err, path)
	}
	helps.RecordAPIResponseMetadata(ctx, e.configSnapshot(), response.StatusCode, chatGPTWebResponseLogHeaders(response.Header))
	if response.StatusCode == http.StatusNotFound || response.StatusCode == http.StatusMethodNotAllowed {
		_ = readAndCloseChatGPTWebErrorBody(response.Body)
		if err := ctx.Err(); err != nil {
			return err
		}
		// Only a definitive unsupported endpoint can use legacy confirmation.
		// Never repeat the binary upload or fall back after an ambiguous stream.
		legacyPath := "/backend-api/files/" + url.PathEscape(fileID) + "/uploaded"
		_, _, err := e.doChatGPTWebJSON(ctx, client, credential, legacyPath, map[string]any{})
		return err
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		data := readAndCloseChatGPTWebErrorBody(response.Body)
		return newChatGPTWebStatusError(response.StatusCode, path, data, response.Header)
	}
	defer func() {
		if errClose := response.Body.Close(); errClose != nil {
			log.Debug("chatgpt web upload processing response close failed")
		}
	}()
	wrapChatGPTWebChallengeInspectingBody(response, path)
	if err := helps.ConsumeChatGPTWebUploadProcessing(ctx, response.Body, fileID); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var processing *helps.UploadProcessingError
		if errors.As(err, &processing) && processing.StorageRejected {
			return chatGPTWebHTTPError{statusErr: chatGPTWebLocalProtocolError(http.StatusBadGateway, err.Error()), path: path, libraryStorageRejected: true}
		}
		return chatGPTWebLocalProtocolError(http.StatusBadGateway, "image upload processing did not complete: "+err.Error())
	}
	return nil
}

func (e *ChatGPTWebExecutor) doChatGPTWebAssetRequest(
	ctx context.Context,
	client *chatgptwebauth.Client,
	credential *chatgptwebauth.Credential,
	method string,
	targetURL string,
	headers map[string]string,
	data []byte,
	signedUpload bool,
) (*fhttp.Response, string, error) {
	if client == nil {
		return nil, "", errors.New("chatgpt web asset client is nil")
	}
	currentURL, err := e.validateChatGPTWebAssetURL(targetURL)
	if err != nil {
		return nil, "", err
	}
	for redirects := 0; ; redirects++ {
		var body io.Reader
		if len(data) > 0 {
			body = bytes.NewReader(data)
		}
		requestHeaders := e.chatGPTWebAssetRequestHeaders(credential, method, currentURL, headers, signedUpload)
		e.recordChatGPTWebRequest(ctx, credential, method, currentURL.String(), requestHeaders, nil)
		response, errRequest := client.DoNoRedirectStream(ctx, method, currentURL.String(), requestHeaders, body)
		if errRequest != nil {
			return nil, currentURL.String(), errRequest
		}
		helps.RecordAPIResponseMetadata(ctx, e.configSnapshot(), response.StatusCode, chatGPTWebResponseLogHeaders(response.Header))
		if !chatGPTWebAssetRedirectStatus(method, response.StatusCode, signedUpload) {
			return response, currentURL.String(), nil
		}
		if redirects >= chatGPTWebMaxAssetRedirects {
			_ = response.Body.Close()
			return nil, currentURL.String(), errors.New("chatgpt web asset redirect limit exceeded")
		}
		location := strings.TrimSpace(response.Header.Get("Location"))
		_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, chatGPTWebMaxErrorBodyBytes))
		if errClose := response.Body.Close(); errClose != nil {
			return nil, currentURL.String(), fmt.Errorf("close chatgpt web asset redirect response: %w", errClose)
		}
		if location == "" {
			return nil, currentURL.String(), errors.New("chatgpt web asset redirect is missing location")
		}
		locationURL, errLocation := url.Parse(location)
		if errLocation != nil {
			return nil, currentURL.String(), errors.New("chatgpt web asset redirect is invalid")
		}
		nextURL, errValidate := e.validateChatGPTWebAssetURL(currentURL.ResolveReference(locationURL).String())
		if errValidate != nil {
			return nil, currentURL.String(), errValidate
		}
		if signedUpload {
			if errRedirect := validateChatGPTWebSignedUploadRedirect(currentURL, nextURL); errRedirect != nil {
				return nil, currentURL.String(), errRedirect
			}
		}
		currentURL = nextURL
	}
}

func (e *ChatGPTWebExecutor) chatGPTWebAssetRequestHeaders(credential *chatgptwebauth.Credential, method string, targetURL *url.URL, headers map[string]string, signedUpload bool) map[string]string {
	requestHeaders := make(map[string]string, len(headers)+16)
	if !signedUpload && strings.EqualFold(strings.TrimSpace(method), http.MethodGet) {
		baseURL, _ := url.Parse(e.chatGPTWebBaseURL())
		if sameChatGPTWebAssetOrigin(baseURL, targetURL) {
			path := targetURL.EscapedPath()
			if path == "" {
				path = "/"
			}
			requestHeaders = e.chatGPTWebHeaders(credential, path, nil)
		}
	}
	for key, value := range headers {
		requestHeaders[key] = value
	}
	return requestHeaders
}

func chatGPTWebAssetRedirectStatus(method string, status int, signedUpload bool) bool {
	if signedUpload || !strings.EqualFold(strings.TrimSpace(method), http.MethodGet) {
		return status == http.StatusTemporaryRedirect || status == http.StatusPermanentRedirect
	}
	switch status {
	case http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther,
		http.StatusTemporaryRedirect, http.StatusPermanentRedirect:
		return true
	default:
		return false
	}
}

func (e *ChatGPTWebExecutor) validateChatGPTWebAssetURL(rawURL string) (*url.URL, error) {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" {
		return nil, errors.New("chatgpt web asset URL is invalid")
	}
	parsed, err := url.Parse(rawURL)
	if err != nil || parsed == nil {
		return nil, errors.New("chatgpt web asset URL is invalid")
	}
	baseURL, _ := url.Parse(e.chatGPTWebBaseURL())
	if parsed.Host == "" {
		parsed = baseURL.ResolveReference(parsed)
	}
	if parsed.Host == "" || parsed.Hostname() == "" {
		return nil, errors.New("chatgpt web asset URL is invalid")
	}
	if parsed.User != nil {
		return nil, errors.New("chatgpt web asset URL credentials are not allowed")
	}
	scheme := strings.ToLower(strings.TrimSpace(parsed.Scheme))
	if scheme != "http" && scheme != "https" {
		return nil, errors.New("chatgpt web asset URL scheme is invalid")
	}
	if sameChatGPTWebAssetOrigin(baseURL, parsed) {
		return parsed, nil
	}
	if scheme != "https" {
		return nil, errors.New("chatgpt web asset URL must use HTTPS")
	}
	if port := parsed.Port(); port != "" && port != "443" {
		return nil, errors.New("chatgpt web asset URL port is not allowed")
	}
	host := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(parsed.Hostname()), "."))
	if net.ParseIP(host) != nil || !chatGPTWebAssetHostAllowed(host) {
		return nil, errors.New("chatgpt web asset URL host is not allowed")
	}
	return parsed, nil
}

func sameChatGPTWebAssetOrigin(left, right *url.URL) bool {
	if left == nil || right == nil {
		return false
	}
	leftScheme := strings.ToLower(strings.TrimSpace(left.Scheme))
	rightScheme := strings.ToLower(strings.TrimSpace(right.Scheme))
	return leftScheme == rightScheme &&
		strings.EqualFold(strings.TrimSuffix(strings.TrimSpace(left.Hostname()), "."), strings.TrimSuffix(strings.TrimSpace(right.Hostname()), ".")) &&
		chatGPTWebEffectivePort(leftScheme, left.Port()) == chatGPTWebEffectivePort(rightScheme, right.Port())
}

func chatGPTWebEffectivePort(scheme, port string) string {
	if port != "" {
		return port
	}
	switch scheme {
	case "http":
		return "80"
	case "https":
		return "443"
	default:
		return ""
	}
}

func chatGPTWebAssetHostAllowed(host string) bool {
	host = strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
	for _, suffix := range chatGPTWebAssetHostSuffixes {
		if host == suffix || strings.HasSuffix(host, "."+suffix) {
			return true
		}
	}
	return false
}

func validateChatGPTWebSignedUploadRedirect(currentURL, nextURL *url.URL) error {
	if currentURL == nil || nextURL == nil {
		return errors.New("chatgpt web upload redirect is invalid")
	}
	nextScheme := strings.ToLower(strings.TrimSpace(nextURL.Scheme))
	if nextScheme != "http" && nextScheme != "https" {
		return errors.New("chatgpt web upload redirect scheme is invalid")
	}
	currentScheme := strings.ToLower(strings.TrimSpace(currentURL.Scheme))
	if currentScheme == "https" && nextScheme != "https" {
		return errors.New("chatgpt web upload redirect HTTPS downgrade is not allowed")
	}
	if !strings.EqualFold(strings.TrimSpace(currentURL.Host), strings.TrimSpace(nextURL.Host)) {
		return errors.New("chatgpt web upload redirect host is not allowed")
	}
	return nil
}

func (e *ChatGPTWebExecutor) consumeChatGPTWebExactImageTaskStream(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, conversationID string, target helps.ChatGPTWebImageTaskTarget, budget *chatGPTWebPollResponseBudget) (_ *helps.ChatGPTWebImageAccumulator, err error) {
	conversationID = strings.TrimSpace(conversationID)
	taskID := strings.TrimSpace(target.TaskID)
	messageID := strings.TrimSpace(target.ResponseMessageID)
	if conversationID == "" || taskID == "" || messageID == "" {
		return nil, errors.New("chatgpt web exact image task stream identity is incomplete")
	}
	releasePoll, errPoll := acquireChatGPTWebImagePollSlot(ctx)
	if errPoll != nil {
		return nil, errPoll
	}
	defer releasePoll()
	finishTaskPoll := imagetasks.BeginPoll(ctx)
	defer func() {
		canceled := errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
		if ctx != nil && ctx.Err() != nil {
			canceled = true
		}
		finishTaskPoll(canceled)
		cliproxyexecutor.ObserveChatGPTWebImagePollCompletion(canceled)
	}()

	query := url.Values{}
	query.Set("parent_conversation_id", conversationID)
	query.Set("message_id", messageID)
	path := "/backend-api/tasks/" + url.PathEscape(taskID) + "/stream?" + query.Encode()
	safePath := "/backend-api/tasks/{task_id}/stream"
	headers := e.chatGPTWebHeaders(credential, safePath, map[string]string{"accept": "text/event-stream"})
	e.recordChatGPTWebRequest(ctx, credential, http.MethodGet, safePath, headers, nil)
	chatGPTWebImageProtocolMetrics.exactStreamsStarted.Add(1)
	started := time.Now()
	response, errRequest := client.DoPollNoRedirectStream(ctx, http.MethodGet, e.chatGPTWebBaseURL()+path, headers, nil)
	if errRequest != nil {
		cliproxyexecutor.ObserveRequestPhaseContext(ctx, cliproxyexecutor.ImagePhasePollRequest, started)
		helps.RecordAPIResponseError(ctx, e.configSnapshot(), errRequest)
		return nil, chatGPTWebTransportDiagnosticError(errRequest, safePath)
	}
	defer func() { _ = response.Body.Close() }()
	helps.RecordAPIResponseMetadata(ctx, e.configSnapshot(), response.StatusCode, chatGPTWebResponseLogHeaders(response.Header))
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		payload, releaseMemory, errRead := readChatGPTWebPollResponseBody(ctx, response, chatGPTWebMaxErrorBodyBytes)
		cliproxyexecutor.ObserveRequestPhaseContext(ctx, cliproxyexecutor.ImagePhasePollRequest, started)
		if releaseMemory != nil {
			defer releaseMemory()
		}
		if errRead != nil {
			return nil, errRead
		}
		if errBudget := budget.consume(len(payload)); errBudget != nil {
			return nil, errBudget
		}
		if challengeErr := newChatGPTWebChallengeResponseError(response.StatusCode, safePath, payload, response.Header); challengeErr != nil {
			return nil, challengeErr
		}
		return nil, newChatGPTWebStatusError(response.StatusCode, safePath, payload, response.Header)
	}
	contentType := strings.TrimSpace(response.Header.Get("Content-Type"))
	if parsed, _, errParse := mime.ParseMediaType(contentType); errParse == nil {
		contentType = parsed
	}
	if !strings.EqualFold(contentType, "text/event-stream") {
		cliproxyexecutor.ObserveRequestPhaseContext(ctx, cliproxyexecutor.ImagePhasePollRequest, started)
		return nil, errors.New("chatgpt web exact image task stream did not return SSE")
	}

	accumulator := &helps.ChatGPTWebImageAccumulator{
		ConversationID: conversationID,
		Turn:           helps.ChatGPTWebImageTurn{MessageID: messageID},
		TaskIDs:        []string{taskID},
	}
	streamReader := &chatGPTWebImageBudgetReader{reader: response.Body, budget: budget}
	errStream := consumeChatGPTWebImageStreamWithLimits(ctx, streamReader, accumulator, chatGPTWebImageStreamMaxBytes, chatGPTWebImageStreamMaxEvents)
	observeChatGPTWebImageProtocolAccumulator(accumulator)
	cliproxyexecutor.ObserveRequestPhaseContext(ctx, cliproxyexecutor.ImagePhasePollRequest, started)
	helps.AppendAPIResponseChunk(ctx, e.configSnapshot(), []byte("<chatgpt web exact task stream body omitted>"))
	if errors.Is(errStream, errChatGPTWebImageIncompleteStream) && (accumulator.Terminal || accumulator.StreamTerminal || accumulator.FailureStatus != "") {
		errStream = nil
	}
	if errStream != nil {
		return accumulator, errStream
	}
	if !accumulator.Terminal && !accumulator.StreamTerminal && accumulator.FailureStatus == "" {
		return accumulator, errors.New("chatgpt web exact image task stream ended without a terminal event")
	}
	chatGPTWebImageProtocolMetrics.exactStreamsCompleted.Add(1)
	return accumulator, nil
}

func (e *ChatGPTWebExecutor) consumeChatGPTWebImageStreamWithTaskPolling(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, response *fhttp.Response, budgets ...*chatGPTWebPollResponseBudget) (*helps.ChatGPTWebImageAccumulator, error) {
	return e.consumeChatGPTWebImageStreamWithTaskPollingForTurn(ctx, client, credential, response, helps.ChatGPTWebImageTurn{}, budgets...)
}

func (e *ChatGPTWebExecutor) consumeChatGPTWebImageStreamWithTaskPollingForTurn(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, response *fhttp.Response, turn helps.ChatGPTWebImageTurn, budgets ...*chatGPTWebPollResponseBudget) (*helps.ChatGPTWebImageAccumulator, error) {
	ctx, exactStreams := withChatGPTWebImageExactStreamRegistry(ctx)
	accumulator := &helps.ChatGPTWebImageAccumulator{Turn: turn}
	streamBody := &chatGPTWebImageWatchBody{ReadCloser: response.Body}
	stopContextRead := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = streamBody.Close()
		case <-stopContextRead:
		}
	}()
	defer close(stopContextRead)
	watchCtx, cancelWatch := context.WithCancel(newChatGPTWebImageTaskPollContext(ctx))
	defer cancelWatch()
	result := make(chan chatGPTWebImageTaskWatchResult, 1)
	watchDone := make(chan struct{})
	watchProgress := make(chan struct{}, 1)
	var lastStreamProgress atomic.Int64
	pollBudget := chatGPTWebSharedPollResponseBudget(budgets)
	watchStarted := false
	onProgress := func() {
		exactStreams.observePrimary(accumulator.TaskIDs)
		conversationID := strings.TrimSpace(accumulator.ConversationID)
		if conversationID == "" {
			return
		}
		wasStarted := watchStarted
		if !wasStarted {
			watchStarted = true
			go func() {
				defer close(watchDone)
				e.watchChatGPTWebImageTasks(watchCtx, client, credential, conversationID, turn, streamBody, result, watchProgress, &lastStreamProgress, pollBudget)
			}()
		}
		if wasStarted {
			lastStreamProgress.Store(time.Now().UnixNano())
		}
		select {
		case watchProgress <- struct{}{}:
		default:
		}
	}
	errStream := consumeChatGPTWebImageStreamWithLimitsAndProgress(
		ctx,
		streamBody,
		accumulator,
		chatGPTWebImageStreamMaxBytes,
		chatGPTWebImageStreamMaxEvents,
		onProgress,
	)
	observeChatGPTWebImageProtocolAccumulator(accumulator)
	exactStreams.observePrimary(accumulator.TaskIDs)
	cancelWatch()
	if watchStarted {
		<-watchDone
	}
	if err := ctx.Err(); err != nil {
		return accumulator, err
	}
	if challengeErr := chatGPTWebStreamChallengeError(response); challengeErr != nil {
		return accumulator, challengeErr
	}
	if errStream != nil && !errors.Is(errStream, errChatGPTWebImageStreamClosedByWatcher) {
		return accumulator, errStream
	}
	select {
	case taskResult := <-result:
		if taskResult.err != nil {
			return accumulator, taskResult.err
		}
		if taskResult.accumulator != nil {
			merged, errMerge := helps.MergeChatGPTWebImageAccumulators(taskResult.accumulator, accumulator)
			if errMerge != nil {
				return accumulator, errMerge
			}
			return merged, nil
		}
	default:
	}
	return accumulator, errStream
}

func chatGPTWebImagePollAuthenticationError(err error) bool {
	statusCode := statusCodeFromError(err)
	if statusCode == http.StatusUnauthorized {
		return true
	}
	if statusCode != http.StatusForbidden {
		return false
	}
	return chatGPTWebLifecycleError(err) != nil
}

func (e *ChatGPTWebExecutor) doChatGPTWebGET(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, path string, extra map[string]string) (*fhttp.Response, []byte, func(), error) {
	return e.doChatGPTWebGETWithBudget(ctx, client, credential, path, extra, nil, true, false)
}

func (e *ChatGPTWebExecutor) doChatGPTWebGETWithBudget(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, path string, extra map[string]string, budget *chatGPTWebPollResponseBudget, logBody, usePollTransport bool) (*fhttp.Response, []byte, func(), error) {
	headers := e.chatGPTWebHeaders(credential, path, extra)
	logPath := chatGPTWebRequestLogPath(path)
	e.recordChatGPTWebRequest(ctx, credential, http.MethodGet, logPath, headers, nil)
	var response *fhttp.Response
	var err error
	if usePollTransport {
		response, err = client.DoPollNoRedirectStream(ctx, http.MethodGet, e.chatGPTWebBaseURL()+path, headers, nil)
	} else {
		response, err = client.DoNoRedirectStream(ctx, http.MethodGet, e.chatGPTWebBaseURL()+path, headers, nil)
	}
	if err != nil {
		helps.RecordAPIResponseError(ctx, e.configSnapshot(), err)
		return nil, nil, nil, chatGPTWebTransportDiagnosticError(err, logPath)
	}
	helps.RecordAPIResponseMetadata(ctx, e.configSnapshot(), response.StatusCode, chatGPTWebResponseLogHeaders(response.Header))
	data, releaseMemory, err := readChatGPTWebPollResponseBody(ctx, response, chatGPTWebMaxJSONBodyBytes)
	if err != nil {
		helps.RecordAPIResponseError(ctx, e.configSnapshot(), err)
		var memoryErr *chatGPTWebImageMemoryCapacityError
		if errors.As(err, &memoryErr) {
			return response, nil, nil, err
		}
		return response, nil, nil, chatGPTWebTransportDiagnosticError(err, logPath)
	}
	if err = budget.consume(len(data)); err != nil {
		releaseMemory()
		helps.RecordAPIResponseError(ctx, e.configSnapshot(), err)
		return response, nil, nil, err
	}
	sanitizedData := chatGPTWebResponseLogBody(logPath, data)
	if logBody {
		helps.AppendAPIResponseChunk(ctx, e.configSnapshot(), sanitizedData)
	} else {
		helps.AppendAPIResponseChunk(ctx, e.configSnapshot(), []byte("<chatgpt web polling response body omitted>"))
	}
	if challengeErr := newChatGPTWebChallengeResponseError(response.StatusCode, logPath, data, response.Header); challengeErr != nil {
		releaseMemory()
		return response, nil, nil, challengeErr
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		statusErr := newChatGPTWebStatusError(response.StatusCode, logPath, data, response.Header)
		releaseMemory()
		return response, nil, nil, statusErr
	}
	return response, data, releaseMemory, nil
}

func chatGPTWebRequestLogPath(path string) string {
	parsed, err := url.Parse(strings.TrimSpace(path))
	if err != nil || parsed == nil || strings.TrimSpace(parsed.Path) == "" {
		return "/"
	}
	return parsed.EscapedPath()
}

func chatGPTWebRequirementsHeaders(headers map[string]string, requirements chatGPTWebRequirements) map[string]string {
	headers["openai-sentinel-chat-requirements-token"] = requirements.Token
	if requirements.ProofToken != "" {
		headers["openai-sentinel-proof-token"] = requirements.ProofToken
	}
	if requirements.TurnstileToken != "" {
		headers["openai-sentinel-turnstile-token"] = requirements.TurnstileToken
	}
	if requirements.SOToken != "" {
		headers["openai-sentinel-so-token"] = requirements.SOToken
	}
	return headers
}

func chatGPTWebUserTextMessage(prompt string) map[string]any {
	return map[string]any{
		"id": uuid.NewString(), "author": map[string]any{"role": "user"},
		"content": map[string]any{"content_type": "text", "parts": []string{prompt}},
	}
}

func chatGPTWebAttachment(uploaded chatGPTWebUploadedImage) map[string]any {
	return map[string]any{
		"id": uploaded.FileID, "mimeType": uploaded.MIMEType, "name": uploaded.FileName,
		"size": uploaded.Size, "width": uploaded.Width, "height": uploaded.Height,
	}
}

func (e *ChatGPTWebExecutor) chatGPTWebImageUpstreamModel() string {
	if cfg := e.configSnapshot(); cfg != nil {
		return cfg.Images.ChatGPTWeb.ResolvedUpstreamModel()
	}
	return config.DefaultChatGPTWebImageUpstreamModel
}

func gjsonString(payload []byte, path string) string {
	var root map[string]any
	if err := json.Unmarshal(payload, &root); err != nil {
		return ""
	}
	value := root[path]
	if value == nil {
		return ""
	}
	return strings.TrimSpace(fmt.Sprint(value))
}
