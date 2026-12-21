package openai

import (
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"math"
	"mime"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	executorhelps "github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	coreexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

type imageRequestSpoolBody struct {
	file    *os.File
	path    string
	tracker *executorhelps.ChatGPTWebImageSpoolFile
	once    sync.Once
}

func (body *imageRequestSpoolBody) Read(data []byte) (int, error) {
	if body == nil || body.file == nil {
		return 0, io.EOF
	}
	return body.file.Read(data)
}

func (body *imageRequestSpoolBody) Close() error {
	if body == nil {
		return nil
	}
	var closeErr error
	body.once.Do(func() {
		if body.file != nil {
			closeErr = body.file.Close()
		}
		var removeErr error
		if body.path != "" {
			removeErr = os.Remove(body.path)
		}
		body.tracker.FinishCleanup(removeErr)
		closeErr = errors.Join(closeErr, removeErr)
	})
	return closeErr
}

const imageResourcesKey = "cpa.image-resources"

// Retain the resource owner without copying the HTTP request. Multipart
// cleanup must release the original body's references before dispatch.
func imageResources(c *gin.Context) *executorhelps.ImageResources {
	if c != nil {
		value, _ := c.Get(imageResourcesKey)
		if r, ok := value.(*executorhelps.ImageResources); ok && r != nil {
			return r
		}
	}
	return executorhelps.DefaultImageResources()
}

func (h *OpenAIImagesAPIHandler) beginImageRequestTrace(c *gin.Context) func() {
	resources := executorhelps.ImageResourcesFor(h.AuthManager)
	observer := resources.Admissions.PhaseObserver()
	if c != nil {
		c.Set(imageResourcesKey, resources)
		c.Set(coreexecutor.RequestPhaseObserverMetadataKey, observer)
	}
	started := time.Now()
	return func() { observer.ObserveRequestPhase(coreexecutor.ImagePhaseRequestTotal, time.Since(started)) }
}

func beginImageRequestPhase(c *gin.Context, name string) func() {
	started := time.Now()
	var once sync.Once
	return func() {
		once.Do(func() { observeImageRequestPhase(c, name, started) })
	}
}

func observeImageRequestPhase(c *gin.Context, name string, started time.Time) {
	if c == nil {
		return
	}
	value, ok := c.Get(coreexecutor.RequestPhaseObserverMetadataKey)
	if !ok {
		return
	}
	observer, _ := value.(coreexecutor.RequestPhaseObserver)
	if observer != nil {
		observer.ObserveRequestPhase(name, time.Since(started))
	}
}

func observeImageResponseWrite(c *gin.Context, write func()) {
	started := time.Now()
	write()
	observeImageRequestPhase(c, coreexecutor.ImagePhaseResponseWriteOperation, started)
}

func (h *OpenAIImagesAPIHandler) admitImageRequest(c *gin.Context) bool {
	if c == nil || c.Request == nil {
		return false
	}
	started := time.Now()
	defer func() { observeImageRequestPhase(c, coreexecutor.ImagePhaseInputAdmission, started) }()
	if c.Request.ContentLength < 0 {
		if errSpool := spoolUnknownImageRequestBody(c.Request, imageResources(c)); errSpool != nil {
			var maxBytesErr *http.MaxBytesError
			if errors.As(errSpool, &maxBytesErr) {
				h.writeImagesRequestError(c, errSpool)
				return false
			}
			h.PinChatGPTWebImageErrorSanitization(c, true)
			h.WriteErrorResponse(c, &interfaces.ErrorMessage{
				StatusCode: http.StatusServiceUnavailable,
				Error:      errors.New(`{"error":{"code":"image_memory_capacity","failure_stage":"admission","message":"image request spool capacity is temporarily exhausted","type":"server_error"}}`),
				Addon:      http.Header{"Retry-After": []string{"1"}},
			})
			return false
		}
	}
	leases := imageResources(c).NewLeaseSet()
	estimatedBytes := estimateImageRequestResidentBytes(c.Request)
	if !leases.TryAcquireInput(estimatedBytes) {
		leases.Release()
		releaseOpenAIMultipartRequest(c)
		h.PinChatGPTWebImageErrorSanitization(c, true)
		h.WriteErrorResponse(c, &interfaces.ErrorMessage{
			StatusCode: http.StatusServiceUnavailable,
			Error:      errors.New(`{"error":{"code":"image_memory_capacity","failure_stage":"admission","message":"image request memory capacity is temporarily exhausted","type":"server_error"}}`),
			Addon:      http.Header{"Retry-After": []string{"1"}},
		})
		return false
	}
	c.Set(executorhelps.ChatGPTWebImageMemoryLeaseSetMetadataKey, leases)
	return true
}

func spoolUnknownImageRequestBody(request *http.Request, resources *executorhelps.ImageResources) error {
	if request == nil || request.ContentLength >= 0 {
		return nil
	}
	release, ok := resources.TryAcquireSpool()
	if !ok {
		return executorhelps.ErrChatGPTWebImageMemoryQueueFull
	}
	defer release()
	original := request.Body
	if original == nil {
		original = http.NoBody
	}
	defer func() { _ = original.Close() }()
	temporary, errCreate := os.CreateTemp("", "cliproxy-image-request-*")
	if errCreate != nil {
		return fmt.Errorf("create image request spool: %w", errCreate)
	}
	body := &imageRequestSpoolBody{
		file:    temporary,
		path:    temporary.Name(),
		tracker: resources.BeginSpool(),
	}
	keep := false
	defer func() {
		if !keep {
			_ = body.Close()
		}
	}()
	copied, errCopy := io.Copy(temporary, io.LimitReader(original, int64(maxImageMultipartBytes)+1))
	body.tracker.SetBytes(copied)
	if errCopy != nil {
		return fmt.Errorf("spool image request body: %w", errCopy)
	}
	if copied > int64(maxImageMultipartBytes) {
		return &http.MaxBytesError{Limit: int64(maxImageMultipartBytes)}
	}
	if _, errSeek := temporary.Seek(0, io.SeekStart); errSeek != nil {
		return fmt.Errorf("rewind image request spool: %w", errSeek)
	}
	request.Body = body
	request.ContentLength = copied
	keep = true
	return nil
}

func releaseImageRequestMemory(c *gin.Context) {
	if c == nil {
		return
	}
	value, ok := c.Get(executorhelps.ChatGPTWebImageMemoryLeaseSetMetadataKey)
	if !ok {
		return
	}
	if leases, _ := value.(*executorhelps.ChatGPTWebImageMemoryLeaseSet); leases != nil {
		leases.Release()
	}
}

func estimateImageRequestResidentBytes(request *http.Request) int64 {
	if request == nil {
		return 1
	}
	rawBytes := request.ContentLength
	if rawBytes < 0 {
		rawBytes = maxImageMultipartBytes
	}
	if rawBytes < 1 {
		rawBytes = 1
	}
	mediaType, _, _ := mime.ParseMediaType(request.Header.Get("Content-Type"))
	if strings.EqualFold(mediaType, "multipart/form-data") {
		encodedBytes := saturatingImageRequestMultiply(saturatingImageRequestAdd(rawBytes, 2), 4) / 3
		return saturatingImageRequestAdd(rawBytes, saturatingImageRequestMultiply(encodedBytes, 2))
	}
	return saturatingImageRequestMultiply(rawBytes, 3)
}

func saturatingImageRequestAdd(left, right int64) int64 {
	if left > math.MaxInt64-right {
		return math.MaxInt64
	}
	return left + right
}

func saturatingImageRequestMultiply(value, factor int64) int64 {
	if value <= 0 || factor <= 0 {
		return 0
	}
	if value > math.MaxInt64/factor {
		return math.MaxInt64
	}
	return value * factor
}

func imageResultsBinaryBytes(results []imageResult) (int, error) {
	total := int64(0)
	for i := range results {
		encoded := strings.TrimSpace(results[i].B64JSON)
		if encoded == "" {
			continue
		}
		decoded, err := io.Copy(io.Discard, base64.NewDecoder(base64.StdEncoding, strings.NewReader(encoded)))
		if err != nil {
			return 0, fmt.Errorf("decode image result %d: %w", i, err)
		}
		if decoded > int64(^uint(0)>>1)-total {
			return 0, errors.New("image response byte count overflows int")
		}
		total += decoded
	}
	return int(total), nil
}

func imageResponseByteLimit(snapshot coreexecutor.ChatGPTWebImageConfigSnapshot) int {
	maxBytes := sdkconfig.MaxChatGPTWebMaxImageResponseMegabytes << 20
	if snapshot.MaxImageResponseBytes <= 0 || snapshot.MaxImageResponseBytes > maxBytes {
		return sdkconfig.DefaultChatGPTWebMaxImageResponseMegabytes << 20
	}
	return snapshot.MaxImageResponseBytes
}

func imageResponseBudgetError(limit int) error {
	return fmt.Errorf("image response exceeds %d bytes", limit)
}
