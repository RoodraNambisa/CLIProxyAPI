package openai

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/constant"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	coreexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/sjson"
)

func (h *OpenAIImagesAPIHandler) handleCodexNativeImagesRequest(c *gin.Context, rawJSON []byte, req openAIImageRequest, op imageOperation) {
	cfg := h.nativeImageEndpointConfig(op)
	imageModel := strings.TrimSpace(req.Model)
	if imageModel == "" {
		imageModel = h.imagesImageModel()
	}
	if !nativeImageModelAllowed(cfg.Models, imageModel) {
		h.writeImagesError(c, cfg.UnsupportedModelStatusCode, errors.New(nativeImageUnsupportedModelMessage(cfg.UnsupportedModelMessage, imageModel)))
		return
	}
	if strings.TrimSpace(req.Prompt) == "" {
		h.writeImagesError(c, http.StatusBadRequest, errors.New("prompt is required"))
		return
	}
	if op.action == imageEditOperation.action && len(req.Images) == 0 {
		h.writeImagesError(c, http.StatusBadRequest, errors.New("at least one image is required"))
		return
	}
	rawJSON, _ = sjson.SetBytes(rawJSON, "model", imageModel)
	rawJSON = applyNativeImageParamRules(rawJSON, cfg.ParamRules)
	if req.Stream {
		h.handleNativeStreamingImagesResponse(c, rawJSON, imageModel, op)
		return
	}
	h.handleNativeNonStreamingImagesResponse(c, rawJSON, imageModel, op)
}

func (h *OpenAIImagesAPIHandler) handleNativeNonStreamingImagesResponse(c *gin.Context, rawJSON []byte, imageModel string, op imageOperation) {
	c.Header("Content-Type", "application/json")
	cliCtx, cliCancel := h.GetContextWithCancel(h, c, context.Background())
	stopKeepAlive := h.StartNonStreamingKeepAlive(c, cliCtx)
	resp, headers, errMsg := h.ExecuteWithProvidersAndExecutionModel(cliCtx, []string{constant.Codex}, nativeImagesHandlerType, imageModel, "", rawJSON, nativeImagesAlt(op))
	stopKeepAlive()
	if errMsg != nil {
		h.WriteErrorResponse(c, errMsg)
		cliCancel(errMsg.Error)
		return
	}
	handlers.WriteUpstreamHeaders(c.Writer.Header(), headers)
	observeImageResponseWrite(c, func() { _, _ = c.Writer.Write(resp) })
	cliCancel(resp)
}

func (h *OpenAIImagesAPIHandler) handleNativeStreamingImagesResponse(c *gin.Context, rawJSON []byte, imageModel string, op imageOperation) {
	flusher, ok := c.Writer.(http.Flusher)
	if !ok {
		h.writeImagesError(c, http.StatusInternalServerError, errors.New("streaming not supported"))
		return
	}
	c.Header("Content-Type", "text/event-stream")
	c.Header("Cache-Control", "no-cache")
	c.Header("Connection", "keep-alive")
	c.Header("Access-Control-Allow-Origin", "*")

	cliCtx, cliCancel := h.GetContextWithCancel(h, c, context.Background())
	dataChan, upstreamHeaders, errChan := h.ExecuteStreamWithProvidersAndExecutionModel(cliCtx, []string{constant.Codex}, nativeImagesHandlerType, imageModel, "", rawJSON, nativeImagesAlt(op))
	handlers.WriteUpstreamHeaders(c.Writer.Header(), upstreamHeaders)
	h.ForwardStream(c, flusher, func(err error) { cliCancel(err) }, dataChan, errChan, handlers.StreamForwardOptions{
		FlushInterval: imageStreamFlushInterval(h.Cfg),
		FlushMinBytes: imageStreamFlushMinBytes(h.Cfg),
		WriteChunk: func(chunk []byte) {
			observeImageResponseWrite(c, func() { _, _ = c.Writer.Write(chunk) })
		},
		WriteTerminalError: func(errMsg *interfaces.ErrorMessage) {
			if errMsg == nil {
				return
			}
			body, _ := h.BuildPublicErrorResponseBody(c, errMsg)
			observeImageResponseWrite(c, func() {
				_, _ = fmt.Fprintf(c.Writer, "\nevent: error\ndata: %s\n\n", string(body))
			})
		},
	})
}

func (h *OpenAIImagesAPIHandler) handleNonStreamingImagesResponse(c *gin.Context, rawJSON []byte, imageModel, codexModel string, req openAIImageRequest, count int, responseFormat string, providers []string, ignoreUnsupportedImageParams bool, imageConfig coreexecutor.ChatGPTWebImageConfigSnapshot) {
	c.Header("Content-Type", "application/json")
	var combined imagesResponse
	var upstreamHeaders http.Header
	webImageRoute := imageProvidersContain(providers, constant.ChatGPTWeb)
	responseByteLimit := 0
	remainingResponseBytes := 0
	if webImageRoute {
		responseByteLimit = imageResponseByteLimit(imageConfig)
		remainingResponseBytes = responseByteLimit
	}
	if count < 1 {
		count = 1
	}
	for i := 0; i < count && len(combined.Data) < count; i++ {
		if timeout := h.ImageRequestTimeoutResponseForGin(c); timeout != nil {
			h.WriteErrorResponse(c, timeout)
			return
		}
		remaining := count - len(combined.Data)
		iterationImageConfig := imageConfig
		if responseByteLimit > 0 {
			if remainingResponseBytes <= 0 {
				h.writeImagesError(c, http.StatusBadGateway, markChatGPTWebImageProcessingError(imageResponseBudgetError(responseByteLimit), webImageRoute))
				return
			}
			iterationImageConfig.MaxImageResponseBytes = remainingResponseBytes
		}
		cliCtx, cliCancel := h.GetContextWithCancel(h, c, context.Background())
		if count > 1 {
			cliCtx = requestcapture.ImageCall(cliCtx, false)
		}
		cliCtx = handlers.WithChatGPTWebImageRequestCount(cliCtx, count)
		cliCtx = handlers.WithImageGenerationMaxResults(cliCtx, remaining)
		cliCtx = handlers.WithChatGPTWebIgnoreUnsupportedImageParams(cliCtx, ignoreUnsupportedImageParams)
		cliCtx = handlers.WithChatGPTWebImageConfigSnapshot(cliCtx, iterationImageConfig)
		cliCtx = coreexecutor.WithCodexNativeImageRequest(cliCtx, nativeImageRequest(c))
		stopKeepAlive := h.StartNonStreamingKeepAlive(c, cliCtx)
		resp, headers, errMsg := h.ExecuteWithProvidersAndExecutionModel(cliCtx, providers, h.HandlerType(), imageModel, codexModel, rawJSON, "")
		stopKeepAlive()
		if errMsg != nil {
			h.WriteErrorResponse(c, errMsg)
			cliCancel(errMsg.Error)
			return
		}
		if nativeImageRequest(c).NativeResponse() {
			handlers.WriteUpstreamHeaders(c.Writer.Header(), headers)
			observeImageResponseWrite(c, func() { _, _ = c.Writer.Write(resp) })
			cliCancel(resp)
			return
		}
		parsed, err := parseResponsesToImagesResponse(resp, time.Now().Unix())
		if timeout := h.ImageRequestTimeoutResponse(cliCtx); timeout != nil {
			h.WriteErrorResponse(c, timeout)
			cliCancel(timeout.Error)
			return
		}
		if err != nil {
			h.WriteErrorResponse(c, h.RewriteExecutionErrorResponseForContext(cliCtx, imageConversionErrorMessage(markChatGPTWebImageProcessingError(err, webImageRoute))))
			cliCancel(err)
			return
		}
		applyRequestedImageMetadata(&parsed, req)
		if combined.Created == 0 {
			combined.Created = parsed.Created
			combined.Background = parsed.Background
			combined.OutputFormat = parsed.OutputFormat
			combined.Quality = parsed.Quality
			combined.Size = parsed.Size
			upstreamHeaders = headers
		}
		if len(parsed.Data) > remaining {
			parsed.Data = parsed.Data[:remaining]
		}
		if responseByteLimit > 0 {
			parsedBytes, errSize := imageResultsBinaryBytes(parsed.Data)
			if errSize != nil || parsedBytes > remainingResponseBytes {
				if errSize == nil {
					errSize = imageResponseBudgetError(responseByteLimit)
				}
				h.writeImagesError(c, http.StatusBadGateway, markChatGPTWebImageProcessingError(errSize, webImageRoute))
				cliCancel(errSize)
				return
			}
			remainingResponseBytes -= parsedBytes
		}
		requestcapture.From(cliCtx).IncludeResult()
		combined.Data = append(combined.Data, parsed.Data...)
		combined.Usage = mergeImageUsageForNAggregation(combined.Usage, parsed.Usage)
		cliCancel(resp)
		if nativeImageRequest(c) != nil {
			// Once Web output exists, keep its n-aggregation contract instead of
			// mixing synthesized results with native passthrough responses.
			providers = []string{constant.ChatGPTWeb}
		}
	}
	applyImageResponseFormat(&combined, responseFormat)
	encodeStarted := time.Now()
	imagesPayload, err := json.Marshal(combined)
	observeImageRequestPhase(c, coreexecutor.ImagePhaseResponseEncode, encodeStarted)
	if timeout := h.ImageRequestTimeoutResponseForGin(c); timeout != nil {
		h.WriteErrorResponse(c, timeout)
		return
	}
	if err != nil {
		h.writeImagesError(c, http.StatusInternalServerError, markChatGPTWebImageProcessingError(err, webImageRoute))
		return
	}
	handlers.WriteUpstreamHeaders(c.Writer.Header(), upstreamHeaders)
	observeImageResponseWrite(c, func() { _, _ = c.Writer.Write(imagesPayload) })
}

func (h *OpenAIImagesAPIHandler) handleStreamingImagesResponse(c *gin.Context, rawJSON []byte, imageModel, codexModel string, op imageOperation, count int, responseFormat string, providers []string, ignoreUnsupportedImageParams bool, imageConfig coreexecutor.ChatGPTWebImageConfigSnapshot) {
	flusher, ok := c.Writer.(http.Flusher)
	if !ok {
		h.writeImagesError(c, http.StatusInternalServerError, errors.New("streaming not supported"))
		return
	}
	if count > 1 {
		h.handleMultiStreamingImagesResponse(c, flusher, rawJSON, imageModel, codexModel, op, count, responseFormat, providers, ignoreUnsupportedImageParams, imageConfig)
		return
	}
	cliCtx, cliCancel := h.GetContextWithCancel(h, c, context.Background())
	cliCtx = handlers.WithChatGPTWebImageRequestCount(cliCtx, count)
	cliCtx = handlers.WithImageGenerationStreamPassthrough(cliCtx, true)
	cliCtx = handlers.WithImageGenerationMaxResults(cliCtx, 1)
	cliCtx = handlers.WithChatGPTWebIgnoreUnsupportedImageParams(cliCtx, ignoreUnsupportedImageParams)
	cliCtx = handlers.WithChatGPTWebImageConfigSnapshot(cliCtx, imageConfig)
	cliCtx = coreexecutor.WithCodexNativeImageRequest(cliCtx, nativeImageRequest(c))
	dataChan, upstreamHeaders, errChan := h.ExecuteStreamWithProvidersAndExecutionModel(cliCtx, providers, h.HandlerType(), imageModel, codexModel, rawJSON, "")

	setSSEHeaders := func() {
		c.Header("Content-Type", "text/event-stream")
		c.Header("Cache-Control", "no-cache")
		c.Header("Connection", "keep-alive")
		c.Header("Access-Control-Allow-Origin", "*")
	}

	webImageRoute := imageProvidersContain(providers, constant.ChatGPTWeb)
	responseByteLimit := 0
	if webImageRoute {
		responseByteLimit = imageResponseByteLimit(imageConfig)
	}
	mapper := &imageStreamMapper{
		requestContext:        cliCtx,
		nativeRequest:         nativeImageRequest(c),
		operation:             op,
		responseFormat:        responseFormat,
		maxResults:            1,
		parser:                imageSSEParser{maxPendingBytes: imageSSEPendingByteLimit(imageConfig)},
		maxBinaryBytes:        responseByteLimit,
		projectWebImageErrors: webImageRoute,
	}
	var firstFrame bytes.Buffer
	for {
		select {
		case <-c.Request.Context().Done():
			cliCancel(c.Request.Context().Err())
			return
		case errMsg, ok := <-errChan:
			if !ok {
				errChan = nil
				continue
			}
			h.WriteErrorResponse(c, errMsg)
			if errMsg != nil {
				cliCancel(errMsg.Error)
			} else {
				cliCancel(nil)
			}
			return
		case chunk, ok := <-dataChan:
			if !ok {
				select {
				case errMsg, okErr := <-errChan:
					if okErr && errMsg != nil {
						h.WriteErrorResponse(c, errMsg)
						cliCancel(errMsg.Error)
						return
					}
				default:
				}
				mapper.flush(&firstFrame)
				if errMapper := mapper.fatalError(); errMapper != nil {
					h.WriteErrorResponse(c, h.RewriteExecutionErrorResponseForContext(cliCtx, imageConversionErrorMessage(errMapper)))
					cliCancel(errMapper)
					return
				}
				setSSEHeaders()
				handlers.WriteUpstreamHeaders(c.Writer.Header(), upstreamHeaders)
				observeImageResponseWrite(c, func() {
					_, _ = c.Writer.Write(firstFrame.Bytes())
					if !mapper.nativeRequest.NativeResponse() {
						_, _ = c.Writer.Write([]byte("\n"))
					}
					flusher.Flush()
				})
				cliCancel(nil)
				return
			}
			mapper.writeChunk(&firstFrame, chunk)
			if errMapper := mapper.fatalError(); errMapper != nil {
				h.WriteErrorResponse(c, h.RewriteExecutionErrorResponseForContext(cliCtx, imageConversionErrorMessage(errMapper)))
				cliCancel(errMapper)
				return
			}
			if firstFrame.Len() == 0 {
				continue
			}
			setSSEHeaders()
			handlers.WriteUpstreamHeaders(c.Writer.Header(), upstreamHeaders)
			observeImageResponseWrite(c, func() {
				_, _ = c.Writer.Write(firstFrame.Bytes())
				flusher.Flush()
			})
			_ = mapper.consumeForceFlush()
			h.forwardImagesStream(c, flusher, func(err error) { cliCancel(err) }, dataChan, errChan, mapper)
			return
		}
	}
}

func (h *OpenAIImagesAPIHandler) handleMultiStreamingImagesResponse(c *gin.Context, flusher http.Flusher, rawJSON []byte, imageModel, codexModel string, op imageOperation, count int, responseFormat string, providers []string, ignoreUnsupportedImageParams bool, imageConfig coreexecutor.ChatGPTWebImageConfigSnapshot) {
	c.Header("Content-Type", "text/event-stream")
	c.Header("Cache-Control", "no-cache")
	c.Header("Connection", "keep-alive")
	c.Header("Access-Control-Allow-Origin", "*")
	webImageRoute := imageProvidersContain(providers, constant.ChatGPTWeb)
	responseByteLimit := 0
	remainingResponseBytes := 0
	if webImageRoute {
		responseByteLimit = imageResponseByteLimit(imageConfig)
		remainingResponseBytes = responseByteLimit
	}
	for i := 0; i < count; i++ {
		iterationImageConfig := imageConfig
		if responseByteLimit > 0 {
			if remainingResponseBytes <= 0 {
				errMsg := imageConversionErrorMessage(markChatGPTWebImageProcessingError(imageResponseBudgetError(responseByteLimit), webImageRoute))
				body, _ := h.BuildPublicErrorResponseBody(c, errMsg)
				observeImageResponseWrite(c, func() {
					_, _ = fmt.Fprintf(c.Writer, "\nevent: error\ndata: %s\n\n", string(body))
					flusher.Flush()
				})
				return
			}
			iterationImageConfig.MaxImageResponseBytes = remainingResponseBytes
		}
		cliCtx, cliCancel := h.GetContextWithCancel(h, c, context.Background())
		if count > 1 {
			cliCtx = requestcapture.ImageCall(cliCtx, false)
		}
		cliCtx = handlers.WithChatGPTWebImageRequestCount(cliCtx, count)
		cliCtx = handlers.WithImageGenerationStreamPassthrough(cliCtx, true)
		cliCtx = handlers.WithImageGenerationMaxResults(cliCtx, 1)
		cliCtx = handlers.WithChatGPTWebIgnoreUnsupportedImageParams(cliCtx, ignoreUnsupportedImageParams)
		cliCtx = handlers.WithChatGPTWebImageConfigSnapshot(cliCtx, iterationImageConfig)
		cliCtx = coreexecutor.WithCodexNativeImageRequest(cliCtx, nativeImageRequest(c))
		dataChan, upstreamHeaders, errChan := h.ExecuteStreamWithProvidersAndExecutionModel(cliCtx, providers, h.HandlerType(), imageModel, codexModel, rawJSON, "")
		if i == 0 {
			handlers.WriteUpstreamHeaders(c.Writer.Header(), upstreamHeaders)
		}
		mapper := &imageStreamMapper{
			requestContext:        cliCtx,
			nativeRequest:         nativeImageRequest(c),
			operation:             op,
			omitInputUsage:        i > 0,
			responseFormat:        responseFormat,
			maxResults:            1,
			parser:                imageSSEParser{maxPendingBytes: imageSSEPendingByteLimit(iterationImageConfig)},
			maxBinaryBytes:        remainingResponseBytes,
			projectWebImageErrors: webImageRoute,
		}
		var streamErr error
		h.ForwardStream(c, flusher, func(err error) {
			streamErr = err
			cliCancel(err)
		}, dataChan, errChan, handlers.StreamForwardOptions{
			FlushInterval: imageStreamFlushInterval(h.Cfg),
			FlushMinBytes: imageStreamFlushMinBytes(h.Cfg),
			WriteChunk: func(chunk []byte) {
				observeImageResponseWrite(c, func() { mapper.writeChunk(c.Writer, chunk) })
			},
			ChunkError: mapper.fatalError,
			FlushChunk: func([]byte) bool {
				return mapper.consumeForceFlush()
			},
			WriteTerminalError: func(errMsg *interfaces.ErrorMessage) {
				if errMsg == nil {
					return
				}
				body, _ := h.BuildPublicErrorResponseBody(c, errMsg)
				observeImageResponseWrite(c, func() {
					_, _ = fmt.Fprintf(c.Writer, "\nevent: error\ndata: %s\n\n", string(body))
				})
			},
			WriteDone: func() {
				observeImageResponseWrite(c, func() { mapper.flush(c.Writer) })
			},
		})
		if streamErr == nil {
			streamErr = mapper.fatalError()
		}
		if streamErr != nil {
			return
		}
		if nativeImageRequest(c).NativeResponse() {
			return
		}
		if nativeImageRequest(c) != nil {
			providers = []string{constant.ChatGPTWeb}
		}
		if responseByteLimit > 0 {
			remainingResponseBytes -= mapper.completedBinaryBytes
		}
	}
	observeImageResponseWrite(c, func() {
		_, _ = c.Writer.Write([]byte("\n"))
		flusher.Flush()
	})
}

func (h *OpenAIImagesAPIHandler) forwardImagesStream(c *gin.Context, flusher http.Flusher, cancel func(error), data <-chan []byte, errs <-chan *interfaces.ErrorMessage, mapper *imageStreamMapper) {
	if mapper == nil {
		mapper = &imageStreamMapper{operation: imageGenerationOperation}
	}
	h.ForwardStream(c, flusher, cancel, data, errs, handlers.StreamForwardOptions{
		FlushInterval: imageStreamFlushInterval(h.Cfg),
		FlushMinBytes: imageStreamFlushMinBytes(h.Cfg),
		WriteChunk: func(chunk []byte) {
			observeImageResponseWrite(c, func() { mapper.writeChunk(c.Writer, chunk) })
		},
		ChunkError: mapper.fatalError,
		FlushChunk: func([]byte) bool {
			return mapper.consumeForceFlush()
		},
		WriteTerminalError: func(errMsg *interfaces.ErrorMessage) {
			if errMsg == nil {
				return
			}
			body, _ := h.BuildPublicErrorResponseBody(c, errMsg)
			observeImageResponseWrite(c, func() {
				_, _ = fmt.Fprintf(c.Writer, "\nevent: error\ndata: %s\n\n", string(body))
			})
		},
		WriteDone: func() {
			observeImageResponseWrite(c, func() {
				mapper.flush(c.Writer)
				if mapper.fatalError() == nil && !mapper.nativeRequest.NativeResponse() {
					_, _ = c.Writer.Write([]byte("\n"))
				}
			})
		},
	})
}
