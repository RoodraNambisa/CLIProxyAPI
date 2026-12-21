package executor

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/imagetasks"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
)

func (e *ChatGPTWebExecutor) finishChatGPTWebImage(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, prepared *chatGPTWebPreparedRequest, execution *chatGPTWebImageExecution) (payload []byte, err error) {
	ctx, _ = withChatGPTWebImageExactStreamRegistry(ctx)
	failureStage := "settle"
	settleStarted := time.Now()
	settleObserved := false
	defer func() {
		if !settleObserved {
			cliproxyexecutor.ObserveRequestPhaseContext(ctx, cliproxyexecutor.ImagePhaseStreamSettle, settleStarted)
		}
		if err != nil {
			err = withChatGPTWebFailureStage(failureStage, err)
		}
	}()
	if execution == nil || execution.response == nil {
		return nil, errors.New("chatgpt web image execution is nil")
	}
	imageRequest := prepared.request.Image
	response := execution.response
	imagetasks.SetStage(ctx, "settling_stream")
	pollBudget := newChatGPTWebPollResponseBudget(chatGPTWebPollResponseMaxBytes)
	accumulator, errStream := e.consumeChatGPTWebImageStreamWithTaskPollingForTurn(ctx, client, credential, response, execution.turn, pollBudget)
	if errClose := response.Body.Close(); errClose != nil {
		log.Errorf("chatgpt web executor: close image response body: %v", errClose)
	}
	streamIncomplete := errors.Is(errStream, errChatGPTWebImageIncompleteStream)
	if errStream != nil && (!streamIncomplete || strings.TrimSpace(accumulator.ConversationID) == "") {
		return nil, errStream
	}
	filterChatGPTWebInputImageIDs(accumulator, execution.inputIDs)
	hasStreamOutput := len(accumulator.FileIDs) > 0 || len(accumulator.SedimentIDs) > 0
	if accumulator.FailureStatus != "" {
		return nil, chatGPTWebImageFailureError(accumulator.FailureStatus)
	}
	if !hasStreamOutput && accumulator.HasTerminalAssistantText() && strings.TrimSpace(accumulator.ConversationID) == "" {
		chatGPTWebImageProtocolMetrics.allSourcesExhaustedWithoutOutput.Add(1)
		return nil, newChatGPTWebImageModerationResultError()
	}
	hasTerminal := accumulator.Terminal
	hasDownloadableSediment := strings.TrimSpace(accumulator.ConversationID) != "" && len(accumulator.SedimentIDs) > 0
	if strings.TrimSpace(accumulator.ConversationID) == "" {
		if !hasTerminal {
			return nil, newChatGPTWebImageSettleStatusError(
				chatGPTWebImageErrorMissingTerminal,
				"chatgpt web image stream ended without an explicit terminal state or conversation ID",
			)
		}
		if !hasStreamOutput {
			chatGPTWebImageProtocolMetrics.allSourcesExhaustedWithoutOutput.Add(1)
			return nil, newChatGPTWebImageNoOutputResultError()
		}
	} else if streamIncomplete || !hasTerminal || !hasStreamOutput {
		if err := e.pollChatGPTWebImageConversation(ctx, client, credential, accumulator, execution.inputIDs, hasStreamOutput, pollBudget); err != nil {
			var memoryErr *chatGPTWebImageMemoryCapacityError
			if errors.As(err, &memoryErr) {
				return nil, err
			}
			var noOutputErr *chatGPTWebImageNoOutputResultError
			if errors.As(err, &noOutputErr) {
				chatGPTWebImageProtocolMetrics.allSourcesExhaustedWithoutOutput.Add(1)
				if accumulator.HasTerminalAssistantText() {
					return nil, newChatGPTWebImageModerationResultError()
				}
			}
			var moderationErr *helps.OpenAIImageModerationError
			if errors.As(err, &moderationErr) {
				return nil, err
			}
			if chatGPTWebImagePollAuthenticationError(err) {
				return nil, err
			}
			if hasStreamOutput {
				return nil, newChatGPTWebImageSettleError(err)
			}
			return nil, err
		}
	}
	hasDownloadableSediment = strings.TrimSpace(accumulator.ConversationID) != "" && len(accumulator.SedimentIDs) > 0
	if accumulator.FailureStatus != "" {
		return nil, chatGPTWebImageFailureError(accumulator.FailureStatus)
	}
	if chatGPTWebImageOutputCount(accumulator) == 0 && accumulator.HasTerminalAssistantText() {
		chatGPTWebImageProtocolMetrics.allSourcesExhaustedWithoutOutput.Add(1)
		return nil, newChatGPTWebImageModerationResultError()
	}
	if !accumulator.Terminal && !hasDownloadableSediment {
		return nil, newChatGPTWebImageSettleStatusError(
			chatGPTWebImageErrorMissingTerminal,
			"chatgpt web image conversation ended without an explicit terminal state",
		)
	}
	cliproxyexecutor.ObserveRequestPhaseContext(ctx, cliproxyexecutor.ImagePhaseStreamSettle, settleStarted)
	settleObserved = true
	finalizerStarted := time.Now()
	imagetasks.SetStage(ctx, "waiting_finalizer")
	releaseFinalizer, errFinalizer := cliproxyexecutor.AcquireChatGPTWebImageFinalizer(ctx)
	if errFinalizer != nil {
		cliproxyexecutor.ObserveRequestPhaseContext(ctx, cliproxyexecutor.ImagePhaseFinalizerWait, finalizerStarted)
		return nil, errFinalizer
	}
	defer releaseFinalizer()
	releaseMemoryFinalizer, errMemoryFinalizer := cliproxyexecutor.AcquireChatGPTWebImageMemoryFinalizer(ctx)
	if errMemoryFinalizer != nil {
		cliproxyexecutor.ObserveRequestPhaseContext(ctx, cliproxyexecutor.ImagePhaseFinalizerWait, finalizerStarted)
		return nil, errMemoryFinalizer
	}
	defer releaseMemoryFinalizer()
	failureStage = "download"
	imagetasks.SetStage(ctx, "downloading")
	parallelMemoryFinalization := cliproxyexecutor.ChatGPTWebImageMemoryFinalizerAdmissionSnapshot().Limit > 1
	if prepared.imageMemoryLeases != nil && !parallelMemoryFinalization {
		releaseCompletionTurn, errFinalization := prepared.imageMemoryLeases.BeginFinalization(ctx)
		if errFinalization != nil {
			cliproxyexecutor.ObserveRequestPhaseContext(ctx, cliproxyexecutor.ImagePhaseFinalizerWait, finalizerStarted)
			return nil, errFinalization
		}
		defer releaseCompletionTurn()
	}
	cliproxyexecutor.ObserveRequestPhaseContext(ctx, cliproxyexecutor.ImagePhaseFinalizerWait, finalizerStarted)
	responseByteLimit := chatGPTWebImageResponseByteLimit(prepared.imageConfigSnapshot)
	downloadStarted := time.Now()
	var images [][]byte
	if parallelMemoryFinalization && prepared.imageMemoryLeases != nil {
		images, ctx, err = e.downloadChatGPTWebImagesWithWholeFinalization(
			ctx,
			client,
			credential,
			accumulator,
			prepared.maxImageResults,
			responseByteLimit,
			imageRequest,
			prepared.imageSizeMatch,
			prepared.imageConfigSnapshot,
			prepared.imageMemoryLeases,
		)
	} else {
		images, err = e.downloadChatGPTWebImagesLimitedWithBudget(ctx, client, credential, accumulator, prepared.maxImageResults, responseByteLimit)
	}
	cliproxyexecutor.ObserveRequestPhaseContext(ctx, cliproxyexecutor.ImagePhaseDownload, downloadStarted)
	if prepared.imageResultState != nil && len(images) > 0 {
		prepared.imageResultState.AddProduced(len(images))
	}
	if err != nil {
		return nil, err
	}
	if len(images) == 0 {
		return nil, statusErr{code: http.StatusBadGateway, msg: "chatgpt web did not return image output"}
	}
	outputCompression := imageRequest.OutputCompression
	if normalizeChatGPTWebImageOutputFormat(imageRequest.OutputFormat) == "png" && outputCompression == 0 {
		outputCompression = 100
	}
	encodeStarted := time.Now()
	imagetasks.SetStage(ctx, "encoding")
	// The frozen accounting profile does not change the upstream engine or response alias.
	outputImages, err := prepareChatGPTWebImageOutputsWithContextAndCompression(
		ctx,
		imageRequest.OutputFormat,
		outputCompression,
		prepared.imageUsageProfile,
		imageRequest.Quality,
		images,
		prepared.imageSizeMatch,
		prepared.imageConfigSnapshot,
		helps.ChatGPTWebGIFControls{FrameCount: imageRequest.FrameCount, FrameDurationMS: imageRequest.FrameDurationMS},
	)
	if err != nil {
		return nil, err
	}
	references := accumulator.OutputReferences(prepared.maxImageResults)
	for index := range outputImages {
		output := &outputImages[index]
		if output.Animation.FrameCount > 1 && index < len(references) {
			output.Animation = references[index].Animation.ForFrames(output.Animation.FrameCount, output.Width, output.Height)
		}
	}
	usage := e.completeChatGPTWebUpstreamImageUsage(prepared, accumulator.ToolUsage)
	if usage == nil {
		usage = e.completeChatGPTWebUsage(prepared, "", outputImages)
	}
	completed, err := buildPreparedChatGPTWebImageCompletedEvent(prepared.routeModel, imageRequest.OutputFormat, images, outputImages, usage)
	cliproxyexecutor.ObserveRequestPhaseContext(ctx, cliproxyexecutor.ImagePhaseWebResponseEncode, encodeStarted)
	if err != nil {
		return nil, err
	}
	if prepared.imageResultState != nil {
		prepared.imageResultState.AddSucceeded(len(outputImages))
	}
	return completed, nil
}

func prepareChatGPTWebImageOutputs(requestedFormat, model, quality string, images [][]byte) ([]helps.ChatGPTWebUsageImage, error) {
	return prepareChatGPTWebImageOutputsWithConfig(
		requestedFormat,
		model,
		quality,
		images,
		nil,
		cliproxyexecutor.ChatGPTWebImageConfigSnapshot{MaxImageResponseBytes: chatGPTWebMaxImageResponseBytes},
	)
}

func prepareChatGPTWebImageOutputsWithConfig(
	requestedFormat, model, quality string,
	images [][]byte,
	imageSizeMatch *helps.ChatGPTWebImageSizeMatch,
	imageConfig cliproxyexecutor.ChatGPTWebImageConfigSnapshot,
) ([]helps.ChatGPTWebUsageImage, error) {
	return prepareChatGPTWebImageOutputsWithConfigAndCompression(
		requestedFormat,
		100,
		model,
		quality,
		images,
		imageSizeMatch,
		imageConfig,
	)
}

func prepareChatGPTWebImageOutputsWithConfigAndCompression(
	requestedFormat string,
	outputCompression int,
	model, quality string,
	images [][]byte,
	imageSizeMatch *helps.ChatGPTWebImageSizeMatch,
	imageConfig cliproxyexecutor.ChatGPTWebImageConfigSnapshot,
) ([]helps.ChatGPTWebUsageImage, error) {
	return prepareChatGPTWebImageOutputsWithContextAndCompression(
		context.Background(),
		requestedFormat,
		outputCompression,
		model,
		quality,
		images,
		imageSizeMatch,
		imageConfig,
	)
}

func prepareChatGPTWebImageOutputsWithContextAndCompression(
	ctx context.Context,
	requestedFormat string,
	outputCompression int,
	model, quality string,
	images [][]byte,
	imageSizeMatch *helps.ChatGPTWebImageSizeMatch,
	imageConfig cliproxyexecutor.ChatGPTWebImageConfigSnapshot,
	animationControls ...helps.ChatGPTWebGIFControls,
) ([]helps.ChatGPTWebUsageImage, error) {
	requestedFormat = normalizeChatGPTWebImageOutputFormat(requestedFormat)
	if requestedFormat != "png" && requestedFormat != "jpeg" && requestedFormat != "webp" && requestedFormat != "gif" {
		return nil, statusErr{code: http.StatusBadRequest, msg: "chatgpt web does not support the requested image output format", skipAuthResult: true, retryOtherAuth: true}
	}
	if outputCompression < 0 || outputCompression > 100 || ((requestedFormat == "png" || requestedFormat == "gif") && outputCompression != 100) {
		return nil, statusErr{code: http.StatusBadRequest, msg: "chatgpt web does not support the requested image output compression", skipAuthResult: true, retryOtherAuth: true}
	}
	responseByteLimit := chatGPTWebImageResponseByteLimit(imageConfig)
	originalOutputs := make([]helps.ChatGPTWebUsageImage, 0, len(images))
	originalTotalBytes := 0
	for _, imageData := range images {
		if len(imageData) > responseByteLimit-originalTotalBytes {
			return nil, chatGPTWebImageResponseLimitError(responseByteLimit)
		}
		outputFormat := chatGPTWebImageOutputFormat(imageData)
		if outputFormat == "" {
			return nil, statusErr{code: http.StatusBadGateway, msg: "chatgpt web returned an unrecognized image format", skipAuthResult: true, retryOtherAuth: true}
		}
		decodedConfig, _, errConfig := image.DecodeConfig(bytes.NewReader(imageData))
		if errConfig != nil {
			return nil, statusErr{code: http.StatusBadGateway, msg: "chatgpt web returned an invalid image", skipAuthResult: true, retryOtherAuth: true}
		}
		animation := helps.ChatGPTWebImageAnimation{}
		if requestedFormat == "gif" {
			info, errGIF := helps.InspectChatGPTWebGIF(ctx, bytes.NewReader(imageData), int64(chatGPTWebMaxOutputImagePixels))
			if errGIF != nil {
				return nil, chatGPTWebImageAnimationError(errGIF)
			}
			animation.FrameCount = info.Frames
		}
		originalOutputs = append(originalOutputs, helps.ChatGPTWebUsageImage{
			Model: model, Use: "image_generation_output", Width: decodedConfig.Width, Height: decodedConfig.Height, Quality: quality, Animation: animation,
		})
		originalTotalBytes += len(imageData)
	}

	resizeEnabled := imageConfig.ResizeToRequestedSize && imageSizeMatch != nil
	if resizeEnabled {
		for _, output := range originalOutputs {
			if !helps.ChatGPTWebImageRatioMatches(
				output.Width,
				output.Height,
				imageSizeMatch.RatioWidth,
				imageSizeMatch.RatioHeight,
				imageConfig.OutputAspectRatioTolerance(requestedFormat),
			) {
				if imageConfig.StrictSize && !(requestedFormat == "gif" && imageConfig.GIFAllowAspectRatioMismatch) {
					return nil, chatGPTWebImageSizeMismatchError()
				}
				if requestedFormat != "gif" {
					resizeEnabled = false
					break
				}
			}
		}
	}

	candidates := make([][]byte, len(images))
	// Size fallback may retain dimensions, but must preserve the requested format.
	fallback := func() ([]helps.ChatGPTWebUsageImage, error) {
		if imageConfig.StrictSize {
			return nil, chatGPTWebImagePostProcessingBudgetError()
		}
		clear(candidates)
		for _, data := range images {
			if chatGPTWebImageOutputFormat(data) != requestedFormat {
				native := imageConfig
				native.ResizeToRequestedSize = false
				native.StrictSize = true
				return prepareChatGPTWebImageOutputsWithContextAndCompression(ctx, requestedFormat, outputCompression, model, quality, images, nil, native, animationControls...)
			}
		}
		return originalOutputs, nil
	}
	candidateOutputs := make([]helps.ChatGPTWebUsageImage, 0, len(images))
	candidateTotalBytes := 0
	changed := false
	var animation helps.ChatGPTWebGIFControls
	if len(animationControls) > 0 {
		animation = animationControls[0]
	}
	for index, imageData := range images {
		originalFormat := chatGPTWebImageOutputFormat(imageData)
		if requestedFormat == "gif" {
			candidate, width, height, errGIF := processChatGPTWebGIFOutput(ctx, imageData, animation, imageSizeMatch, imageConfig, responseByteLimit-candidateTotalBytes)
			if errGIF != nil {
				return nil, errGIF
			}
			candidates[index] = candidate
			candidateTotalBytes += len(candidate)
			changed = changed || !bytes.Equal(candidate, imageData)
			candidateOutputs = append(candidateOutputs, helps.ChatGPTWebUsageImage{Model: model, Use: "image_generation_output", Width: width, Height: height, Quality: quality, Animation: originalOutputs[index].Animation})
			continue
		}
		needsResize := resizeEnabled &&
			(originalOutputs[index].Width != imageSizeMatch.Width || originalOutputs[index].Height != imageSizeMatch.Height)
		needsEncoding := originalFormat != requestedFormat || requestedFormat == "jpeg" || requestedFormat == "webp"
		if !needsResize && !needsEncoding {
			if len(imageData) > responseByteLimit-candidateTotalBytes {
				return fallback()
			}
			candidates[index] = imageData
			candidateOutputs = append(candidateOutputs, originalOutputs[index])
			candidateTotalBytes += len(imageData)
			continue
		}

		encoded, processedWidth, processedHeight, errEncode := processChatGPTWebOutputImage(
			ctx,
			imageData,
			originalFormat,
			requestedFormat,
			outputCompression,
			responseByteLimit-candidateTotalBytes,
			originalOutputs[index].Width,
			originalOutputs[index].Height,
			needsResize,
			imageSizeMatch,
			imageConfig,
		)
		if errors.Is(errEncode, errChatGPTWebImageResponseBudgetExceeded) {
			return fallback()
		}
		if errEncode != nil {
			return nil, fmt.Errorf("encode chatgpt web image as %s: %w", requestedFormat, errEncode)
		}
		if len(encoded) > responseByteLimit-candidateTotalBytes {
			encoded = nil
			return fallback()
		}
		candidates[index] = encoded
		candidateTotalBytes += len(encoded)
		candidateOutputs = append(candidateOutputs, helps.ChatGPTWebUsageImage{
			Model: model, Use: "image_generation_output", Width: processedWidth, Height: processedHeight, Quality: quality,
		})
		changed = true
	}
	if changed {
		copy(images, candidates)
	}
	return candidateOutputs, nil
}

func chatGPTWebImageResponseByteLimit(snapshot cliproxyexecutor.ChatGPTWebImageConfigSnapshot) int {
	maxBytes := config.MaxChatGPTWebMaxImageResponseMegabytes << 20
	if snapshot.MaxImageResponseBytes <= 0 || snapshot.MaxImageResponseBytes > maxBytes {
		return chatGPTWebMaxImageResponseBytes
	}
	return snapshot.MaxImageResponseBytes
}

func chatGPTWebImageResponseLimitError(limit int) error {
	return statusErr{
		code:           http.StatusBadGateway,
		msg:            fmt.Sprintf("chatgpt web image response exceeds %d bytes", limit),
		skipAuthResult: true,
	}
}

func chatGPTWebImageSizeMismatchError() error {
	return statusErr{
		code:           http.StatusBadGateway,
		msg:            `{"error":{"message":"chatgpt web image aspect ratio exceeds the configured tolerance for the requested size.","type":"server_error","code":"image_size_mismatch"}}`,
		skipAuthResult: true,
	}
}

func chatGPTWebImagePostProcessingBudgetError() error {
	return statusErr{
		code:           http.StatusBadGateway,
		msg:            `{"error":{"message":"chatgpt web image post-processing exceeds the configured response budget.","type":"server_error","code":"image_response_budget_exceeded"}}`,
		skipAuthResult: true,
	}
}

func buildChatGPTWebImageCompletedEvent(routeModel, requestedFormat string, images [][]byte, usage map[string]any) ([]byte, error) {
	outputImages, err := prepareChatGPTWebImageOutputs(requestedFormat, routeModel, "", images)
	if err != nil {
		return nil, err
	}
	return buildPreparedChatGPTWebImageCompletedEvent(routeModel, requestedFormat, images, outputImages, usage)
}

func buildPreparedChatGPTWebImageCompletedEvent(routeModel, requestedFormat string, images [][]byte, outputImages []helps.ChatGPTWebUsageImage, usage map[string]any) ([]byte, error) {
	requestedFormat = normalizeChatGPTWebImageOutputFormat(requestedFormat)
	totalBytes := 0
	for _, imageData := range images {
		totalBytes += len(imageData)
	}
	var output bytes.Buffer
	output.Grow(base64.StdEncoding.EncodedLen(totalBytes) + 1024*len(images) + 256)
	output.WriteString(`{"type":"response.completed","response":{"id":`)
	writeChatGPTWebJSONString(&output, "resp_"+strings.ReplaceAll(uuid.NewString(), "-", ""))
	output.WriteString(`,"object":"response","created_at":`)
	_, _ = fmt.Fprintf(&output, "%d", time.Now().Unix())
	output.WriteString(`,"status":"completed","model":`)
	writeChatGPTWebJSONString(&output, routeModel)
	output.WriteString(`,"output":[`)

	for index, imageData := range images {
		outputFormat := chatGPTWebImageOutputFormat(imageData)
		if index > 0 {
			output.WriteByte(',')
		}
		output.WriteString(`{"type":"image_generation_call","id":`)
		writeChatGPTWebJSONString(&output, "ig_"+strings.ReplaceAll(uuid.NewString(), "-", ""))
		output.WriteString(`,"status":"completed","result":"`)
		encoder := base64.NewEncoder(base64.StdEncoding, &output)
		if _, err := encoder.Write(imageData); err != nil {
			return nil, fmt.Errorf("encode chatgpt web image result: %w", err)
		}
		if err := encoder.Close(); err != nil {
			return nil, fmt.Errorf("finish chatgpt web image result: %w", err)
		}
		images[index] = nil
		output.WriteString(`","output_format":`)
		writeChatGPTWebJSONString(&output, outputFormat)
		if index < len(outputImages) {
			imageOutput := outputImages[index]
			if imageOutput.Width > 0 && imageOutput.Height > 0 {
				output.WriteString(`,"size":`)
				writeChatGPTWebJSONString(&output, fmt.Sprintf("%dx%d", imageOutput.Width, imageOutput.Height))
			}
			quality := strings.ToLower(strings.TrimSpace(imageOutput.Quality))
			if quality != "" && quality != "auto" {
				output.WriteString(`,"quality":`)
				writeChatGPTWebJSONString(&output, quality)
			}
		}
		output.WriteByte('}')
	}
	responseUsage := chatGPTWebUsageOrZero(usage)
	toolUsage := responseUsage["tool_usage"]
	if toolUsage != nil {
		responseUsage = cloneChatGPTWebUsage(responseUsage)
		delete(responseUsage, "tool_usage")
	}
	usageJSON, err := json.Marshal(responseUsage)
	if err != nil {
		return nil, fmt.Errorf("encode chatgpt web image usage: %w", err)
	}
	output.WriteString(`],"usage":`)
	_, _ = output.Write(usageJSON)
	if toolUsage != nil {
		toolUsageJSON, errToolUsage := json.Marshal(toolUsage)
		if errToolUsage != nil {
			return nil, fmt.Errorf("encode chatgpt web image tool usage: %w", errToolUsage)
		}
		output.WriteString(`,"tool_usage":`)
		_, _ = output.Write(toolUsageJSON)
	}
	output.WriteString(`}}`)
	return output.Bytes(), nil
}

func cloneChatGPTWebUsage(usage map[string]any) map[string]any {
	cloned := make(map[string]any, len(usage))
	for key, value := range usage {
		cloned[key] = value
	}
	return cloned
}

func writeChatGPTWebJSONString(output *bytes.Buffer, value string) {
	encoded, _ := json.Marshal(value)
	_, _ = output.Write(encoded)
}

func chatGPTWebImageOutputCount(accumulator *helps.ChatGPTWebImageAccumulator) int {
	if accumulator == nil {
		return 0
	}
	if len(accumulator.References) > 0 {
		count := 0
		for _, reference := range accumulator.References {
			if reference.Kind == "file" && reference.ID == "file_upload" {
				continue
			}
			count++
		}
		return count
	}
	count := len(accumulator.SedimentIDs)
	for _, fileID := range accumulator.FileIDs {
		if fileID != "file_upload" {
			count++
		}
	}
	return count
}

func chatGPTWebImageReferenceSignature(accumulator *helps.ChatGPTWebImageAccumulator) string {
	if accumulator == nil {
		return ""
	}
	var signature strings.Builder
	appendReference := func(kind, id string) {
		if kind == "file" && id == "file_upload" {
			return
		}
		signature.WriteString(kind)
		signature.WriteByte(':')
		signature.WriteString(id)
		signature.WriteByte('\n')
	}
	if len(accumulator.References) > 0 {
		for _, reference := range accumulator.References {
			appendReference(reference.Kind, reference.ID)
		}
		return signature.String()
	}
	for _, fileID := range accumulator.FileIDs {
		appendReference("file", fileID)
	}
	for _, sedimentID := range accumulator.SedimentIDs {
		appendReference("sediment", sedimentID)
	}
	return signature.String()
}

func chatGPTWebImageHasUniqueReferences(accumulator, baseline *helps.ChatGPTWebImageAccumulator) bool {
	if chatGPTWebImageOutputCount(accumulator) == 0 {
		return false
	}
	baselineReferences := make(map[string]struct{}, chatGPTWebImageOutputCount(baseline))
	visitChatGPTWebImageReferences(baseline, func(kind, id string) bool {
		baselineReferences[kind+"\x00"+id] = struct{}{}
		return true
	})
	hasUnique := false
	visitChatGPTWebImageReferences(accumulator, func(kind, id string) bool {
		_, exists := baselineReferences[kind+"\x00"+id]
		hasUnique = !exists
		return exists
	})
	return hasUnique
}

func visitChatGPTWebImageReferences(accumulator *helps.ChatGPTWebImageAccumulator, visit func(kind, id string) bool) {
	if accumulator == nil || visit == nil {
		return
	}
	visitReference := func(kind, id string) bool {
		if kind == "file" && id == "file_upload" {
			return true
		}
		return visit(kind, id)
	}
	if len(accumulator.References) > 0 {
		for _, reference := range accumulator.References {
			if !visitReference(reference.Kind, reference.ID) {
				return
			}
		}
		return
	}
	for _, fileID := range accumulator.FileIDs {
		if !visitReference("file", fileID) {
			return
		}
	}
	for _, sedimentID := range accumulator.SedimentIDs {
		if !visitReference("sediment", sedimentID) {
			return
		}
	}
}

func filterChatGPTWebInputImageIDs(accumulator *helps.ChatGPTWebImageAccumulator, inputIDs map[string]struct{}) {
	filtered := accumulator.FileIDs[:0]
	for _, fileID := range accumulator.FileIDs {
		if _, input := inputIDs[fileID]; input {
			continue
		}
		filtered = append(filtered, fileID)
	}
	accumulator.FileIDs = filtered
	filteredReferences := accumulator.References[:0]
	for _, reference := range accumulator.References {
		if reference.Kind == "file" {
			if _, input := inputIDs[reference.ID]; input {
				continue
			}
		}
		filteredReferences = append(filteredReferences, reference)
	}
	accumulator.References = filteredReferences
}
