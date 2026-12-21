package executor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/gif"
	"io"
	"mime"
	"net/http"
	"os"
	"strings"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
)

type chatGPTWebSpooledImage struct {
	path        string
	size        int
	contentType string
	format      string
	width       int
	height      int
	gifInfo     *helps.ChatGPTWebGIFInfo
	tracker     *helps.ChatGPTWebImageSpoolFile
}

func (image *chatGPTWebSpooledImage) remove() error {
	if image == nil || image.path == "" {
		return nil
	}
	err := os.Remove(image.path)
	image.path = ""
	image.tracker.FinishCleanup(err)
	return err
}

func removeChatGPTWebSpooledImages(images []*chatGPTWebSpooledImage) {
	for _, image := range images {
		if err := image.remove(); err != nil && !errors.Is(err, os.ErrNotExist) {
			log.WithError(err).Warn("chatgpt web image: remove completion spool")
		}
	}
}

func (e *ChatGPTWebExecutor) downloadChatGPTWebImages(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, accumulator *helps.ChatGPTWebImageAccumulator) ([][]byte, error) {
	return e.downloadChatGPTWebImagesLimited(ctx, client, credential, accumulator, 0)
}

func (e *ChatGPTWebExecutor) downloadChatGPTWebImagesLimited(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, accumulator *helps.ChatGPTWebImageAccumulator, maxResults int) ([][]byte, error) {
	return e.downloadChatGPTWebImagesLimitedWithBudget(ctx, client, credential, accumulator, maxResults, chatGPTWebMaxImageResponseBytes)
}

func (e *ChatGPTWebExecutor) downloadChatGPTWebImagesLimitedWithBudget(
	ctx context.Context,
	client *chatgptwebauth.Client,
	credential *chatgptwebauth.Credential,
	accumulator *helps.ChatGPTWebImageAccumulator,
	maxResults int,
	responseByteLimit int,
) ([][]byte, error) {
	if responseByteLimit <= 0 {
		responseByteLimit = chatGPTWebMaxImageResponseBytes
	}
	urls, errURLs := e.chatGPTWebImageDownloadURLs(ctx, client, credential, accumulator, maxResults)
	if errURLs != nil {
		return nil, errURLs
	}
	images := make([][]byte, 0, len(urls))
	totalBytes := 0
	for _, downloadURL := range urls {
		remainingBytes := responseByteLimit - totalBytes
		if remainingBytes <= 0 {
			return images, chatGPTWebImageResponseLimitError(responseByteLimit)
		}
		payload, err := e.downloadChatGPTWebImageAsset(ctx, client, credential, downloadURL, remainingBytes)
		if err != nil {
			var limitErr *chatGPTWebImageBodyLimitError
			if errors.As(err, &limitErr) {
				return images, chatGPTWebImageResponseLimitError(responseByteLimit)
			}
			return images, err
		}
		if totalBytes > responseByteLimit-len(payload) {
			return images, chatGPTWebImageResponseLimitError(responseByteLimit)
		}
		totalBytes += len(payload)
		images = append(images, payload)
	}
	return images, nil
}

func (e *ChatGPTWebExecutor) chatGPTWebImageDownloadURLs(
	ctx context.Context,
	client *chatgptwebauth.Client,
	credential *chatgptwebauth.Credential,
	accumulator *helps.ChatGPTWebImageAccumulator,
	maxResults int,
) ([]string, error) {
	references := accumulator.OutputReferences(maxResults)
	urls := make([]string, 0, len(references))
	for _, reference := range references {
		if maxResults > 0 && len(urls) >= maxResults {
			break
		}
		var path string
		switch reference.Kind {
		case "file":
			if reference.ID == "file_upload" {
				continue
			}
			path = "/backend-api/files/" + reference.ID + "/download"
		case "sediment":
			if strings.TrimSpace(accumulator.ConversationID) == "" {
				return nil, chatGPTWebImageOutputProtocolError("chatgpt web sediment image output is missing a conversation ID")
			}
			path = "/backend-api/conversation/" + accumulator.ConversationID + "/attachment/" + reference.ID + "/download"
		default:
			continue
		}
		downloadURL, err := e.resolveChatGPTWebImageDownloadURL(ctx, client, credential, path)
		if err != nil {
			return nil, err
		}
		urls = append(urls, downloadURL)
	}
	return urls, nil
}

func (e *ChatGPTWebExecutor) downloadChatGPTWebImagesWithWholeFinalization(
	ctx context.Context,
	client *chatgptwebauth.Client,
	credential *chatgptwebauth.Credential,
	accumulator *helps.ChatGPTWebImageAccumulator,
	maxResults int,
	responseByteLimit int,
	request *helps.ChatGPTWebImageRequest,
	imageSizeMatch *helps.ChatGPTWebImageSizeMatch,
	imageConfig cliproxyexecutor.ChatGPTWebImageConfigSnapshot,
	leases *helps.ChatGPTWebImageMemoryLeaseSet,
) ([][]byte, context.Context, error) {
	if leases == nil {
		return nil, ctx, errors.New("chatgpt web image finalization memory lease is unavailable")
	}
	if responseByteLimit <= 0 {
		responseByteLimit = chatGPTWebMaxImageResponseBytes
	}
	urls, errURLs := e.chatGPTWebImageDownloadURLs(ctx, client, credential, accumulator, maxResults)
	if errURLs != nil {
		return nil, ctx, errURLs
	}
	spooled := make([]*chatGPTWebSpooledImage, 0, len(urls))
	defer func() { removeChatGPTWebSpooledImages(spooled) }()
	totalBytes := 0
	for _, downloadURL := range urls {
		remainingBytes := responseByteLimit - totalBytes
		if remainingBytes <= 0 {
			return nil, ctx, chatGPTWebImageResponseLimitError(responseByteLimit)
		}
		image, errDownload := e.downloadChatGPTWebImageAssetToSpool(ctx, client, credential, downloadURL, remainingBytes)
		if errDownload != nil {
			var limitErr *chatGPTWebImageBodyLimitError
			if errors.As(errDownload, &limitErr) {
				return nil, ctx, chatGPTWebImageResponseLimitError(responseByteLimit)
			}
			return nil, ctx, errDownload
		}
		if totalBytes > responseByteLimit-image.size {
			_ = image.remove()
			return nil, ctx, chatGPTWebImageResponseLimitError(responseByteLimit)
		}
		totalBytes += image.size
		spooled = append(spooled, image)
	}
	workspaceBytes, errEstimate := estimateChatGPTWebWholeFinalizationBytes(
		spooled,
		request,
		imageSizeMatch,
		imageConfig,
		responseByteLimit,
	)
	if errEstimate != nil {
		return nil, ctx, errEstimate
	}
	if capacity := helps.RequestImageResources(ctx).Memory.Snapshot().CapacityBytes; capacity < 1 || workspaceBytes > capacity {
		return nil, ctx, &chatGPTWebImageMemoryCapacityError{stage: "download"}
	}
	releaseTurn, errBegin := leases.BeginFinalization(ctx)
	if errBegin != nil {
		return nil, ctx, errBegin
	}
	turnReleased := false
	defer func() {
		if !turnReleased {
			releaseTurn()
		}
	}()
	if errAcquire := leases.AcquireExact(ctx, workspaceBytes); errAcquire != nil {
		return nil, ctx, chatGPTWebWholeFinalizationMemoryError(errAcquire)
	}
	releaseTurn()
	turnReleased = true
	workspaceContext := helps.WithChatGPTWebImageWholeFinalization(ctx)
	images := make([][]byte, 0, len(spooled))
	for _, image := range spooled {
		payload, errRead := os.ReadFile(image.path)
		if errRead != nil {
			return nil, workspaceContext, fmt.Errorf("read chatgpt web image completion spool: %w", errRead)
		}
		if len(payload) != image.size {
			return nil, workspaceContext, errors.New("chatgpt web image completion spool size changed")
		}
		if errValidate := validateChatGPTWebDownloadedImageWithAdmission(
			workspaceContext,
			payload,
			image.contentType,
			helps.AcquireChatGPTWebImageMemory,
		); errValidate != nil {
			return nil, workspaceContext, chatGPTWebImageOutputProtocolError("chatgpt web image download is invalid: " + errValidate.Error())
		}
		images = append(images, payload)
	}
	return images, workspaceContext, nil
}

func chatGPTWebWholeFinalizationMemoryError(err error) error {
	if errors.Is(err, helps.ErrChatGPTWebImageMemoryQueueFull) || errors.Is(err, helps.ErrChatGPTWebImageMemoryWorkingSetTooLarge) {
		return &chatGPTWebImageMemoryCapacityError{stage: "download"}
	}
	return err
}

func (e *ChatGPTWebExecutor) downloadChatGPTWebImageAssetToSpool(
	ctx context.Context,
	client *chatgptwebauth.Client,
	credential *chatgptwebauth.Credential,
	downloadURL string,
	maxBytes int,
) (*chatGPTWebSpooledImage, error) {
	var lastErr error
	for attempt := 0; attempt < chatGPTWebAssetSettleAttempts; attempt++ {
		image, err, retryable := e.downloadChatGPTWebImageAssetToSpoolOnce(ctx, client, credential, downloadURL, maxBytes)
		if err == nil {
			return image, nil
		}
		lastErr = err
		if !retryable {
			return nil, err
		}
		if attempt+1 >= chatGPTWebAssetSettleAttempts {
			return nil, chatGPTWebFinalAssetError(err)
		}
		delay, _ := chatGPTWebAssetRetryDelay(err, e.imageSettleWait)
		if errWait := waitForChatGPTWebPoll(ctx, delay); errWait != nil {
			return nil, errWait
		}
	}
	return nil, chatGPTWebFinalAssetError(lastErr)
}

func (e *ChatGPTWebExecutor) downloadChatGPTWebImageAssetToSpoolOnce(
	ctx context.Context,
	client *chatgptwebauth.Client,
	credential *chatgptwebauth.Credential,
	downloadURL string,
	maxBytes int,
) (*chatGPTWebSpooledImage, error, bool) {
	downloadHeaders := map[string]string{"accept": chatGPTWebImageDownloadAccept}
	response, finalDownloadURL, errRequest := e.doChatGPTWebAssetRequest(ctx, client, credential, http.MethodGet, downloadURL, downloadHeaders, nil, false)
	if errRequest != nil {
		sanitizedErr := newChatGPTWebAssetTransportError(ctx, "download", errRequest)
		helps.RecordAPIResponseError(ctx, e.configSnapshot(), sanitizedErr)
		return nil, sanitizedErr, true
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		payload := readAndCloseChatGPTWebErrorBody(response.Body)
		statusErr := newChatGPTWebAssetStatusError(response.StatusCode, finalDownloadURL, payload, response.Header, "image_download")
		return nil, statusErr, chatGPTWebAssetSettleStatusRetryable(response.StatusCode)
	}
	contentType := response.Header.Get("Content-Type")
	temporary, errCreate := os.CreateTemp("", "cliproxy-web-image-completion-*")
	if errCreate != nil {
		_ = response.Body.Close()
		return nil, fmt.Errorf("create chatgpt web image completion spool: %w", errCreate), false
	}
	spooled := &chatGPTWebSpooledImage{
		path:        temporary.Name(),
		contentType: contentType,
		tracker:     helps.RequestImageResources(ctx).BeginSpool(),
	}
	keep := false
	defer func() {
		if !keep {
			_ = temporary.Close()
			_ = spooled.remove()
		}
	}()
	copied, errCopy := io.Copy(temporary, io.LimitReader(response.Body, int64(maxBytes)+1))
	spooled.tracker.SetBytes(copied)
	errCloseBody := response.Body.Close()
	if errCopy != nil {
		return nil, newChatGPTWebAssetTransportError(ctx, "download response", errCopy), false
	}
	if errCloseBody != nil {
		return nil, newChatGPTWebAssetTransportError(ctx, "download response", errCloseBody), false
	}
	if copied > int64(maxBytes) {
		return nil, &chatGPTWebImageBodyLimitError{maxBytes: maxBytes}, false
	}
	if copied == 0 {
		return nil, chatGPTWebImageOutputProtocolError("chatgpt web image download is empty"), true
	}
	if _, errSeek := temporary.Seek(0, io.SeekStart); errSeek != nil {
		return nil, fmt.Errorf("rewind chatgpt web image completion spool: %w", errSeek), false
	}
	decodedConfig, format, errConfig := image.DecodeConfig(temporary)
	if errConfig != nil {
		return nil, chatGPTWebImageOutputProtocolError("chatgpt web image download is invalid: " + errConfig.Error()), true
	}
	if format == "gif" {
		if _, err := temporary.Seek(0, io.SeekStart); err != nil {
			return nil, err, false
		}
		info, err := helps.InspectChatGPTWebGIF(ctx, temporary, int64(chatGPTWebMaxOutputImagePixels))
		if err != nil {
			return nil, chatGPTWebImageAnimationError(err), false
		}
		spooled.gifInfo = &info
	}
	if errClose := temporary.Close(); errClose != nil {
		return nil, fmt.Errorf("close chatgpt web image completion spool: %w", errClose), false
	}
	spooled.size = int(copied)
	spooled.format = normalizeChatGPTWebImageOutputFormat(format)
	spooled.width = decodedConfig.Width
	spooled.height = decodedConfig.Height
	keep = true
	return spooled, nil, false
}

func estimateChatGPTWebWholeFinalizationBytes(
	images []*chatGPTWebSpooledImage,
	request *helps.ChatGPTWebImageRequest,
	imageSizeMatch *helps.ChatGPTWebImageSizeMatch,
	imageConfig cliproxyexecutor.ChatGPTWebImageConfigSnapshot,
	responseByteLimit int,
) (int64, error) {
	if request == nil {
		return 0, errors.New("chatgpt web image request is unavailable during finalization")
	}
	requestedFormat := normalizeChatGPTWebImageOutputFormat(request.OutputFormat)
	if requestedFormat != "png" && requestedFormat != "jpeg" && requestedFormat != "webp" && requestedFormat != "gif" {
		return 0, statusErr{code: http.StatusBadRequest, msg: "chatgpt web does not support the requested image output format", skipAuthResult: true, retryOtherAuth: true}
	}
	resizeEnabled := imageConfig.ResizeToRequestedSize && imageSizeMatch != nil
	inputBytes := int64(0)
	outputBytes := int64(0)
	transientPeak := int64(1)
	changed := false
	for _, image := range images {
		if image == nil || image.size <= 0 || image.width <= 0 || image.height <= 0 {
			return 0, errors.New("chatgpt web image completion spool metadata is invalid")
		}
		inputBytes = saturatingChatGPTWebImageAdd(inputBytes, int64(image.size))
		validationBytes := saturatingChatGPTWebImageMultiply(
			saturatingChatGPTWebImagePixels(image.width, image.height),
			chatGPTWebDecodedImageBytesPerPixel,
		)
		if image.gifInfo != nil {
			validationBytes = chatGPTWebGIFWorkingBytes(*image.gifInfo, image.width, image.height)
		}
		if validationBytes > transientPeak {
			transientPeak = validationBytes
		}
		needsResize := resizeEnabled && (image.width != imageSizeMatch.Width || image.height != imageSizeMatch.Height)
		if needsResize && requestedFormat == "gif" {
			needsResize = helps.ChatGPTWebImageRatioMatches(image.width, image.height, imageSizeMatch.RatioWidth, imageSizeMatch.RatioHeight, imageConfig.OutputAspectRatioTolerance(requestedFormat))
		}
		needsEncoding := image.format != requestedFormat || requestedFormat == "jpeg" || requestedFormat == "webp"
		if requestedFormat == "gif" && request.FrameDurationMS > 0 {
			needsEncoding = true
		}
		if !needsResize && !needsEncoding {
			outputBytes = saturatingChatGPTWebImageAdd(outputBytes, int64(image.size))
			continue
		}
		changed = true
		targetWidth, targetHeight := image.width, image.height
		if needsResize {
			targetWidth, targetHeight = imageSizeMatch.Width, imageSizeMatch.Height
		}
		processingBytes := estimateChatGPTWebImagePostProcessingBytes(
			image.width,
			image.height,
			targetWidth,
			targetHeight,
			needsResize,
			requestedFormat,
		)
		if image.gifInfo != nil && requestedFormat == "gif" {
			processingBytes = chatGPTWebGIFWorkingBytes(*image.gifInfo, targetWidth, targetHeight)
		}
		if !imageConfig.StrictSize && requestedFormat != "gif" {
			processingBytes = max(processingBytes, estimateChatGPTWebImagePostProcessingBytes(image.width, image.height, image.width, image.height, false, requestedFormat))
		}
		if processingBytes > transientPeak {
			transientPeak = processingBytes
		}
		encodedUpperBound := chatGPTWebImageEncodedOutputUpperBound(targetWidth, targetHeight)
		if !imageConfig.StrictSize && requestedFormat != "gif" {
			encodedUpperBound = max(encodedUpperBound, chatGPTWebImageEncodedOutputUpperBound(image.width, image.height))
		}
		if image.gifInfo != nil && requestedFormat == "gif" {
			encodedUpperBound = saturatingChatGPTWebImageMultiply(encodedUpperBound, image.gifInfo.Frames)
		}
		outputBytes = saturatingChatGPTWebImageAdd(outputBytes, encodedUpperBound)
	}
	if outputBytes > int64(responseByteLimit) {
		outputBytes = int64(responseByteLimit)
	}
	base64Bytes := saturatingChatGPTWebImageMultiply(saturatingChatGPTWebImageAdd(outputBytes, 2)/3, 4)
	workspaceBytes := saturatingChatGPTWebImageAdd(inputBytes, transientPeak)
	if changed {
		workspaceBytes = saturatingChatGPTWebImageAdd(workspaceBytes, outputBytes)
	}
	workspaceBytes = saturatingChatGPTWebImageAdd(workspaceBytes, saturatingChatGPTWebImageMultiply(base64Bytes, 2))
	workspaceBytes = saturatingChatGPTWebImageAdd(workspaceBytes, chatGPTWebImageResponseJSONOverhead)
	return max(workspaceBytes, int64(1)), nil
}

func chatGPTWebImageEncodedOutputUpperBound(width, height int) int64 {
	// All supported encoders receive at most four bytes of source color data per
	// pixel. Twice that raw size plus one MiB covers PNG scanline/DEFLATE and
	// container overhead as well as the JPEG/WebP encoder output buffers. The
	// response byte limit remains the final hard cap across all images.
	return saturatingChatGPTWebImageAdd(
		saturatingChatGPTWebImageMultiply(saturatingChatGPTWebImagePixels(width, height), 8),
		1<<20,
	)
}

func (e *ChatGPTWebExecutor) resolveChatGPTWebImageDownloadURL(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, path string) (string, error) {
	var lastErr error
	for attempt := 0; attempt < chatGPTWebAssetSettleAttempts; attempt++ {
		_, payload, releaseMemory, err := e.doChatGPTWebGET(ctx, client, credential, path, nil)
		if err == nil {
			downloadURL := firstChatGPTWebURL(payload)
			if releaseMemory != nil {
				releaseMemory()
			}
			if downloadURL != "" {
				return downloadURL, nil
			}
			err = chatGPTWebImageOutputProtocolError("chatgpt web image output metadata is missing a download URL")
		} else {
			var memoryErr *chatGPTWebImageMemoryCapacityError
			if errors.As(err, &memoryErr) {
				return "", err
			}
			err = chatGPTWebAssetNetworkError(ctx, "download URL", err)
		}
		lastErr = err
		delay, retryable := chatGPTWebAssetRetryDelay(err, e.imageSettleWait)
		if !retryable {
			return "", err
		}
		if attempt+1 >= chatGPTWebAssetSettleAttempts {
			return "", chatGPTWebFinalAssetError(err)
		}
		if errWait := waitForChatGPTWebPoll(ctx, delay); errWait != nil {
			return "", errWait
		}
	}
	return "", chatGPTWebFinalAssetError(lastErr)
}

func (e *ChatGPTWebExecutor) downloadChatGPTWebImageAsset(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, downloadURL string, maxBytes int) ([]byte, error) {
	var lastErr error
	for attempt := 0; attempt < chatGPTWebAssetSettleAttempts; attempt++ {
		payload, err, retryable := e.downloadChatGPTWebImageAssetOnce(ctx, client, credential, downloadURL, maxBytes)
		if err == nil {
			return payload, nil
		}
		lastErr = err
		if !retryable {
			return nil, err
		}
		if attempt+1 >= chatGPTWebAssetSettleAttempts {
			return nil, chatGPTWebFinalAssetError(err)
		}
		delay, _ := chatGPTWebAssetRetryDelay(err, e.imageSettleWait)
		if errWait := waitForChatGPTWebPoll(ctx, delay); errWait != nil {
			return nil, errWait
		}
	}
	return nil, chatGPTWebFinalAssetError(lastErr)
}

func (e *ChatGPTWebExecutor) downloadChatGPTWebImageAssetOnce(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, downloadURL string, maxBytes int) ([]byte, error, bool) {
	downloadHeaders := map[string]string{"accept": chatGPTWebImageDownloadAccept}
	response, finalDownloadURL, err := e.doChatGPTWebAssetRequest(ctx, client, credential, http.MethodGet, downloadURL, downloadHeaders, nil, false)
	if err != nil {
		sanitizedErr := newChatGPTWebAssetTransportError(ctx, "download", err)
		helps.RecordAPIResponseError(ctx, e.configSnapshot(), sanitizedErr)
		return nil, sanitizedErr, true
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		payload := readAndCloseChatGPTWebErrorBody(response.Body)
		statusErr := newChatGPTWebAssetStatusError(response.StatusCode, finalDownloadURL, payload, response.Header, "image_download")
		return nil, statusErr, chatGPTWebAssetSettleStatusRetryable(response.StatusCode)
	}
	contentType := response.Header.Get("Content-Type")
	payload, errRead := readChatGPTWebImageDownloadBody(ctx, response.Body, response.ContentLength, maxBytes)
	errClose := response.Body.Close()
	if errRead != nil {
		var memoryErr *chatGPTWebImageMemoryCapacityError
		if errors.As(errRead, &memoryErr) {
			return nil, errRead, false
		}
		return nil, newChatGPTWebAssetTransportError(ctx, "download response", errRead), false
	}
	if errClose != nil {
		return nil, newChatGPTWebAssetTransportError(ctx, "download response", errClose), false
	}
	if len(payload) == 0 {
		return nil, chatGPTWebImageOutputProtocolError("chatgpt web image download is empty"), true
	}
	if errValidate := validateChatGPTWebDownloadedImageWithAdmission(ctx, payload, contentType, helps.AcquireChatGPTWebImageMemory); errValidate != nil {
		if errors.Is(errValidate, context.Canceled) || errors.Is(errValidate, context.DeadlineExceeded) {
			return nil, errValidate, false
		}
		var memoryErr *chatGPTWebImageMemoryCapacityError
		if errors.As(errValidate, &memoryErr) {
			return nil, errValidate, false
		}
		return nil, chatGPTWebImageOutputProtocolError("chatgpt web image download is invalid: " + errValidate.Error()), true
	}
	return payload, nil, false
}

func readChatGPTWebImageDownloadBody(ctx context.Context, body io.Reader, contentLength int64, maxBytes int) ([]byte, error) {
	leases := helps.ChatGPTWebImageMemoryLeaseSetFromContext(ctx)
	if leases == nil {
		return readChatGPTWebBoundedBody(body, maxBytes)
	}
	return readChatGPTWebBoundedBodyWithAdmission(ctx, body, contentLength, maxBytes, func(size int64) (func(), error) {
		base64Bytes := saturatingChatGPTWebImageMultiply(saturatingChatGPTWebImageAdd(size, 2)/3, 4)
		estimatedBytes := saturatingChatGPTWebImageAdd(size, saturatingChatGPTWebImageMultiply(base64Bytes, 2))
		if errAcquire := leases.Acquire(ctx, max(estimatedBytes, int64(1))); errAcquire != nil {
			if errors.Is(errAcquire, context.Canceled) || errors.Is(errAcquire, context.DeadlineExceeded) {
				return nil, errAcquire
			}
			return nil, &chatGPTWebImageMemoryCapacityError{stage: "download"}
		}
		return func() {}, nil
	})
}

func validateChatGPTWebDownloadedImage(data []byte, contentType string) error {
	return validateChatGPTWebDownloadedImageWithAdmission(
		context.Background(),
		data,
		contentType,
		helps.AcquireChatGPTWebImageMemory,
	)
}

func validateChatGPTWebDownloadedImageWithAdmission(
	ctx context.Context,
	data []byte,
	contentType string,
	acquire func(context.Context, int64) (func(), error),
) error {
	mimeType := strings.TrimSpace(contentType)
	if parsed, _, err := mime.ParseMediaType(mimeType); err == nil {
		mimeType = parsed
	}
	imageConfig, errConfig := chatGPTWebOutputImageConfig(data, mimeType)
	if errConfig != nil {
		return errConfig
	}
	estimatedBytes := saturatingChatGPTWebImageMultiply(
		saturatingChatGPTWebImagePixels(imageConfig.Width, imageConfig.Height),
		chatGPTWebDecodedImageBytesPerPixel,
	)
	isGIF := chatGPTWebImageOutputFormat(data) == "gif"
	if isGIF {
		info, err := helps.InspectChatGPTWebGIF(ctx, bytes.NewReader(data), int64(chatGPTWebMaxOutputImagePixels))
		if err != nil {
			return err
		}
		estimatedBytes = chatGPTWebGIFWorkingBytes(info, info.Width, info.Height)
	}
	var releaseMemory func()
	var errAcquire error
	if helps.ChatGPTWebImageMemoryLeaseSetFromContext(ctx) != nil {
		releaseMemory, errAcquire = acquireChatGPTWebTransientImageMemory(ctx, max(estimatedBytes, int64(1)))
	} else {
		releaseMemory, errAcquire = acquire(ctx, max(estimatedBytes, int64(1)))
	}
	if errAcquire != nil {
		return fmt.Errorf("wait for chatgpt web image validation memory: %w", errAcquire)
	}
	defer releaseMemory()

	if isGIF {
		_, err := gif.DecodeAll(bytes.NewReader(data))
		return err
	}
	_, errDecode := decodeAndValidateChatGPTWebImageAgainstConfig(data, imageConfig)
	return errDecode
}

func acquireChatGPTWebTransientImageMemory(ctx context.Context, estimatedBytes int64) (func(), error) {
	if helps.ChatGPTWebImageWholeFinalizationFromContext(ctx) {
		return func() {}, nil
	}
	leases := helps.ChatGPTWebImageMemoryLeaseSetFromContext(ctx)
	if leases == nil {
		return helps.AcquireChatGPTWebImageMemory(ctx, estimatedBytes)
	}
	release, err := leases.AcquireTransient(ctx, estimatedBytes)
	if errors.Is(err, helps.ErrChatGPTWebImageMemoryQueueFull) || errors.Is(err, helps.ErrChatGPTWebImageMemoryWorkingSetTooLarge) {
		return nil, &chatGPTWebImageMemoryCapacityError{}
	}
	return release, err
}

func chatGPTWebImageOutputProtocolError(message string) error {
	return statusErr{
		code:           http.StatusBadGateway,
		msg:            message,
		skipAuthResult: true,
		retryOtherAuth: true,
	}
}

func readChatGPTWebBoundedBody(body io.Reader, maxBytes int) ([]byte, error) {
	if body == nil {
		return nil, errors.New("chatgpt web response body is nil")
	}
	if maxBytes < 1 {
		return nil, errors.New("chatgpt web response body limit is invalid")
	}
	payload, err := io.ReadAll(io.LimitReader(body, int64(maxBytes)+1))
	if err != nil {
		return nil, fmt.Errorf("read chatgpt web response body: %w", err)
	}
	if len(payload) > maxBytes {
		return nil, &chatGPTWebImageBodyLimitError{maxBytes: maxBytes}
	}
	return payload, nil
}

func readChatGPTWebBoundedBodyWithAdmission(
	ctx context.Context,
	body io.Reader,
	contentLength int64,
	maxBytes int,
	acquire func(int64) (func(), error),
) ([]byte, error) {
	if body == nil {
		return nil, errors.New("chatgpt web response body is nil")
	}
	if maxBytes < 1 {
		return nil, errors.New("chatgpt web response body limit is invalid")
	}
	if contentLength > int64(maxBytes) {
		return nil, &chatGPTWebImageBodyLimitError{maxBytes: maxBytes}
	}
	if contentLength > 0 {
		release, errAcquire := acquire(contentLength)
		if errAcquire != nil {
			return nil, errAcquire
		}
		if release != nil {
			defer release()
		}
		return readChatGPTWebBoundedBody(body, maxBytes)
	}

	temporary, errCreate := os.CreateTemp("", "cliproxy-chatgpt-web-image-*")
	if errCreate != nil {
		return nil, fmt.Errorf("create bounded image spool: %w", errCreate)
	}
	path := temporary.Name()
	spoolTracker := helps.RequestImageResources(ctx).BeginSpool()
	defer func() {
		errRemove := os.Remove(path)
		spoolTracker.FinishCleanup(errRemove)
	}()
	defer func() { _ = temporary.Close() }()
	copied, errCopy := io.Copy(temporary, io.LimitReader(body, int64(maxBytes)+1))
	spoolTracker.SetBytes(copied)
	if errCopy != nil {
		return nil, fmt.Errorf("spool chatgpt web response body: %w", errCopy)
	}
	if copied > int64(maxBytes) {
		return nil, &chatGPTWebImageBodyLimitError{maxBytes: maxBytes}
	}
	release, errAcquire := acquire(copied)
	if errAcquire != nil {
		return nil, errAcquire
	}
	if release != nil {
		defer release()
	}
	if _, errSeek := temporary.Seek(0, io.SeekStart); errSeek != nil {
		return nil, fmt.Errorf("rewind bounded image spool: %w", errSeek)
	}
	payload := make([]byte, copied)
	if _, errRead := io.ReadFull(temporary, payload); errRead != nil {
		return nil, fmt.Errorf("read bounded image spool: %w", errRead)
	}
	return payload, nil
}

func firstChatGPTWebURL(payload []byte) string {
	var root map[string]any
	if err := json.Unmarshal(payload, &root); err != nil {
		return ""
	}
	for _, key := range []string{"download_url", "url"} {
		if value := strings.TrimSpace(fmt.Sprint(root[key])); value != "" && value != "<nil>" {
			return value
		}
	}
	return ""
}
