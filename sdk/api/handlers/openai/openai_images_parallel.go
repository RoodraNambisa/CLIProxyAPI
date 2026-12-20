package openai

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	. "github.com/router-for-me/CLIProxyAPI/v6/internal/constant"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
	helps "github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/sjson"
)

// Mixed-provider and native routes keep their existing aggregation semantics.
func (h *OpenAIImagesAPIHandler) webImageAggregationConcurrency(c *gin.Context, providers []string, count int, snapshot core.ChatGPTWebImageConfigSnapshot) int {
	if count < 2 || h.AuthManager == nil || nativeImageRequest(c) != nil || !imageProvidersContain(providers, ChatGPTWeb) {
		return 0
	}
	if !chatGPTWebAllowedWithoutCodex(c) {
		for _, provider := range providers {
			if provider != ChatGPTWeb {
				if h.AuthManager.HasProviderCredentials(provider) {
					return 0
				}
			}
		}
	}
	return min(count, max(1, snapshot.NAggregationConcurrency))
}

type parallelWebImageEvent struct {
	index        int
	ctx          context.Context
	chunk        []byte
	headers      http.Header
	path         string
	size         int64
	binaryBytes  int
	metadata     imagesResponse
	spoolTracker *helps.ChatGPTWebImageSpoolFile
	done         bool
	err          *interfaces.ErrorMessage
	ack          chan struct{}
}

type parallelWebImageResult struct {
	path         string
	size         int64
	headers      http.Header
	metadata     imagesResponse
	spoolTracker *helps.ChatGPTWebImageSpoolFile
}

func removeWebImageSpool(path string, tracker *helps.ChatGPTWebImageSpoolFile) {
	var err error
	if path != "" {
		err = os.Remove(path)
		if errors.Is(err, os.ErrNotExist) {
			err = nil
		}
		if err != nil {
			log.WithError(err).Warn("remove Web image aggregation spool")
		}
	}
	if tracker != nil {
		tracker.FinishCleanup(err)
	}
}

func sendParallelWebImageEvent(ctx context.Context, events chan<- parallelWebImageEvent, event parallelWebImageEvent) bool {
	event.ack = make(chan struct{})
	select {
	case events <- event:
	case <-ctx.Done():
		return false
	}
	// The receiver owns a spool once the event has been delivered, even if the
	// batch is canceled while its acknowledgement is pending.
	select {
	case <-event.ack:
	case <-ctx.Done():
	}
	return true
}

func (b *webImageBatch) run(count int, op imageOperation, responseFormat string) {
	h, c := b.h, b.c
	batchCtx, cancel := context.WithCancel(auth.WithChatGPTWebImageAggregation(c.Request.Context()))
	defer cancel()
	b.slots = make([]webImageAggregationSlot, count)
	b.accounting = newWebImageBatchAccounting(count, uuid.NewString(), b.imageModel)
	accountingCtx, finishAccounting := h.GetContextWithCancel(h, c, batchCtx)
	defer finishAccounting()
	defer b.cleanup(accountingCtx)
	batchCtx = usage.WithImageAggregationObserver(accountingCtx, b.accounting.observe)
	if !b.startDelivery(batchCtx, op, responseFormat) {
		return
	}
	defer b.delivery.close()
	pending := make([]int, count)
	for i := range pending {
		pending[i] = i
	}
	for attempt := 0; len(pending) > 0; attempt++ {
		if err := b.runRound(batchCtx, cancel, pending, attempt); err != nil {
			b.writeError(err)
			return
		}
		if batchCtx.Err() != nil {
			return
		}
		pending = pending[:0]
		for i := range b.slots {
			if !b.slots[i].generated {
				pending = append(pending, i)
			}
		}
		if attempt >= b.snapshot.NAggregationMaxRetries || (attempt == 0 && !webImageCanRefill(count, count-len(pending))) {
			break
		}
	}
	b.finishDelivery(batchCtx)
}

func (h *OpenAIImagesAPIHandler) writeWebImageBatch(c *gin.Context, batchCtx context.Context, results []parallelWebImageResult, summary *webImageAggregationSummary, writeError func(*interfaces.ErrorMessage)) bool {
	processingError := func(ctx context.Context, err error) *interfaces.ErrorMessage {
		return h.RewriteExecutionErrorResponseForContext(ctx, imageConversionErrorMessage(markChatGPTWebImageProcessingError(err, true)))
	}
	// Assemble directly from bounded spools. Re-decoding all base64 strings
	// would duplicate the entire batch several times before writing HTTP.
	finalCtx, finish := h.GetContextWithCancel(h, c, batchCtx)
	defer finish()
	leases := helps.NewChatGPTWebImageChildMemoryLeaseSet(estimateImageRequestResidentBytes(c.Request))
	defer leases.Release()
	releaseTurn, err := leases.BeginFinalization(finalCtx)
	if err != nil {
		writeError(processingError(finalCtx, err))
		return false
	}
	defer releaseTurn()
	if err = leases.Acquire(finalCtx, 64<<10); err != nil {
		writeError(processingError(finalCtx, err))
		return false
	}
	// Streaming disk bytes to a slow client must not hold the global finalizer turn.
	releaseTurn()
	combined := results[0].metadata
	combined.Usage = nil
	combined.Aggregation = summary
	files := make([]*os.File, 0, len(results))
	defer func() {
		for _, file := range files {
			if errClose := file.Close(); errClose != nil {
				log.Warn("close Web image aggregation spool failed")
			}
		}
	}()
	for _, result := range results {
		combined.Usage = mergeImageUsageForNAggregation(combined.Usage, result.metadata.Usage)
		file, errOpen := os.Open(result.path)
		if errOpen != nil {
			writeError(processingError(finalCtx, errors.New("read image aggregation spool failed")))
			return false
		}
		files = append(files, file)
		stat, errStat := file.Stat()
		if errStat != nil || stat.Size() != result.size {
			writeError(processingError(finalCtx, errors.New("invalid image aggregation spool")))
			return false
		}
	}
	started := time.Now()
	header, err := json.Marshal(combined)
	if err == nil {
		header, err = sjson.DeleteBytes(header, "data")
	}
	observeImageRequestPhase(c, core.ImagePhaseResponseEncode, started)
	if err != nil {
		writeError(processingError(finalCtx, err))
		return false
	}
	if timeout := h.ImageRequestTimeoutResponseForGin(c); timeout != nil {
		writeError(timeout)
		return false
	}
	readers := []io.Reader{bytes.NewReader(header[:len(header)-1]), strings.NewReader(",\"data\":[")}
	for i, file := range files {
		if i > 0 {
			readers = append(readers, strings.NewReader(","))
		}
		readers = append(readers, file)
	}
	readers = append(readers, strings.NewReader("]}"))
	handlers.WriteUpstreamHeaders(c.Writer.Header(), results[0].headers)
	observeImageResponseWrite(c, func() {
		_, err = io.CopyBuffer(webImageContextWriter{finalCtx, c.Writer}, io.MultiReader(readers...), make([]byte, 32<<10))
	})
	if err != nil {
		log.Warn("Web image aggregation response write interrupted")
		return false
	}
	return true
}

func (b *webImageBatch) executeItem(item *webImageRoundItem, events chan<- parallelWebImageEvent, snapshot core.ChatGPTWebImageConfigSnapshot) {
	h, child, index := b.h, item.child, item.index
	batchCtx := child.Request.Context()
	leases := helps.NewChatGPTWebImageChildMemoryLeaseSet(max(estimateImageRequestResidentBytes(child.Request), int64(len(b.raw))))
	child.Set(helps.ChatGPTWebImageMemoryLeaseSetMetadataKey, leases)
	defer leases.Release()
	ctx, finish := h.GetContextWithCancel(h, child, batchCtx)
	ctx = requestcapture.ImageCall(ctx, true)
	var finishOnce sync.Once
	finishChild := func() { finishOnce.Do(func() { finish() }) }
	defer finishChild()
	ctx = handlers.WithChatGPTWebImageRequestCount(ctx, len(b.slots))
	ctx = handlers.WithImageGenerationMaxResults(ctx, 1)
	ctx = handlers.WithChatGPTWebIgnoreUnsupportedImageParams(ctx, b.ignoreUnsupported)
	ctx = handlers.WithChatGPTWebImageConfigSnapshot(ctx, snapshot.Clone())
	fail := func(err *interfaces.ErrorMessage) {
		sendParallelWebImageEvent(batchCtx, events, parallelWebImageEvent{index: index, ctx: ctx, err: err})
	}
	localError := func(err error) {
		fail(h.RewriteExecutionErrorResponseForContext(ctx, imageConversionErrorMessage(markChatGPTWebImageProcessingError(err, true))))
	}
	if b.req.Stream {
		ctx = handlers.WithImageGenerationStreamPassthrough(ctx, true)
		data, headers, errs := h.ExecuteStreamWithProvidersAndExecutionModel(ctx, []string{ChatGPTWeb}, h.HandlerType(), b.imageModel, b.codexModel, b.raw, "")
		defer func() {
			finishChild()
			// Drain the request-owned forwarding goroutines before releasing their buffers.
			for data != nil || errs != nil {
				select {
				case _, ok := <-data:
					if !ok {
						data = nil
					}
				case _, ok := <-errs:
					if !ok {
						errs = nil
					}
				}
			}
		}()
		for data != nil || errs != nil {
			select {
			case <-ctx.Done():
				fail(handlers.ExecutionErrorMessage(core.ImageRequestContextError(ctx, ctx.Err())))
				return
			case err, ok := <-errs:
				if !ok {
					errs = nil
					continue
				}
				if err != nil {
					fail(err)
					return
				}
			case chunk, ok := <-data:
				if !ok {
					data = nil
					continue
				}
				if !sendParallelWebImageEvent(batchCtx, events, parallelWebImageEvent{index: index, ctx: ctx, chunk: chunk, headers: headers}) {
					return
				}
			}
		}
		sendParallelWebImageEvent(batchCtx, events, parallelWebImageEvent{index: index, ctx: ctx, headers: headers, done: true})
		return
	}
	payload, headers, errMsg := h.ExecuteWithProvidersAndExecutionModel(ctx, []string{ChatGPTWeb}, h.HandlerType(), b.imageModel, b.codexModel, b.raw, "")
	if errMsg != nil {
		fail(errMsg)
		return
	}
	parsed, err := parseResponsesToImagesResponse(payload, time.Now().Unix())
	if err != nil {
		localError(err)
		return
	}
	if len(parsed.Data) == 0 {
		localError(errors.New("upstream did not return image output"))
		return
	}
	if len(parsed.Data) > 1 {
		parsed.Data = parsed.Data[:1]
	}
	applyRequestedImageMetadata(&parsed, b.req)
	bytes, err := imageResultsBinaryBytes(parsed.Data)
	if err != nil {
		localError(err)
		return
	}
	file, err := os.CreateTemp("", "cpa-web-image-aggregate-*")
	if err != nil {
		localError(errors.New("create image aggregation spool failed"))
		return
	}
	path := file.Name()
	spoolTracker := helps.BeginChatGPTWebImageSpool()
	transferred := false
	defer func() {
		if !transferred {
			removeWebImageSpool(path, spoolTracker)
		}
	}()
	applyImageResponseFormat(&parsed, b.req.ResponseFormat)
	errEncode := json.NewEncoder(file).Encode(parsed.Data[0])
	parsed.Data = nil
	stat, errStat := file.Stat()
	errClose := file.Close()
	if errEncode != nil || errStat != nil || errClose != nil {
		localError(errors.New("write image aggregation spool failed"))
		return
	}
	spoolTracker.SetBytes(stat.Size())
	transferred = sendParallelWebImageEvent(batchCtx, events, parallelWebImageEvent{index: index, ctx: ctx, path: path, size: stat.Size(), binaryBytes: bytes, headers: headers, done: true, metadata: parsed, spoolTracker: spoolTracker})
}

// webImageContextWriter checks the existing logical budget between disk chunks.
type webImageContextWriter struct {
	ctx    context.Context
	writer io.Writer
}

func (w webImageContextWriter) Write(p []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	return w.writer.Write(p)
}
