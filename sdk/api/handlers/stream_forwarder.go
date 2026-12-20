package handlers

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
)

const sseDataJSONMaxPendingBytes = 50 << 20

type sseDataJSONFramer struct {
	pending         []byte
	maxPendingBytes int
}

func (framer *sseDataJSONFramer) Feed(chunk []byte) ([][]byte, error) {
	if framer == nil || len(chunk) == 0 {
		return nil, nil
	}
	var frames [][]byte
	appendData := func(data []byte) error {
		limit := framer.maxPendingBytes
		if limit <= 0 {
			limit = sseDataJSONMaxPendingBytes
		}
		consumeComplete := func() error {
			consumed := 0
			for consumed < len(framer.pending) {
				frameLen := SSEFrameLen(framer.pending[consumed:])
				if frameLen == 0 {
					break
				}
				frame := framer.pending[consumed : consumed+frameLen]
				if len(bytes.TrimSpace(frame)) == 0 {
					consumed += frameLen
					continue
				}
				if err := validateSSEDataJSONFrame(frame); err != nil {
					return err
				}
				// Transfer sole ownership of an exact frame. Aggregated reads
				// still need an independent copy before sliding the tail.
				if consumed == 0 && frameLen == len(framer.pending) {
					frames = append(frames, frame)
					framer.pending = nil
					return nil
				}
				frames = append(frames, bytes.Clone(frame))
				consumed += frameLen
			}
			if consumed > 0 {
				copy(framer.pending, framer.pending[consumed:])
				framer.pending = framer.pending[:len(framer.pending)-consumed]
			}
			return nil
		}
		if err := consumeComplete(); err != nil {
			return err
		}
		for len(data) > 0 {
			room := limit - len(framer.pending)
			if room <= 0 {
				return fmt.Errorf("upstream Responses SSE event exceeds %d bytes", limit)
			}
			take := len(data)
			if take > room {
				take = room
			}
			framer.pending = append(framer.pending, data[:take]...)
			data = data[take:]
			if err := consumeComplete(); err != nil {
				return err
			}
		}
		return nil
	}
	if SSEDataNeedsLineBreak(framer.pending, chunk) {
		if err := appendData([]byte{'\n'}); err != nil {
			return nil, err
		}
	}
	if err := appendData(chunk); err != nil {
		return nil, err
	}
	if sseDataJSONCanEmitWithoutDelimiter(framer.pending) {
		frames = append(frames, framer.pending)
		framer.pending = nil
	}
	return frames, nil
}

func (framer *sseDataJSONFramer) Finish() ([][]byte, error) {
	if framer == nil || len(framer.pending) == 0 {
		return nil, nil
	}
	if len(bytes.TrimSpace(framer.pending)) == 0 {
		framer.pending = framer.pending[:0]
		return nil, nil
	}
	if err := validateSSEDataJSONFrame(framer.pending); err != nil {
		return nil, err
	}
	frame := framer.pending
	framer.pending = nil
	return [][]byte{frame}, nil
}

// SSEFrameLen returns the first complete SSE frame length. SSE permits CR,
// LF, and CRLF line endings.
func SSEFrameLen(data []byte) int {
	lineStart := 0
	for index := 0; index < len(data); {
		if data[index] != '\r' && data[index] != '\n' {
			index++
			continue
		}
		if data[index] == '\r' && index+1 == len(data) {
			return 0
		}
		lineEnd := index + 1
		if data[index] == '\r' && lineEnd < len(data) && data[lineEnd] == '\n' {
			lineEnd++
		}
		if index == lineStart {
			return lineEnd
		}
		lineStart = lineEnd
		index = lineEnd
	}
	return 0
}

// SplitSSELines splits SSE data on CR, LF, or CRLF without retaining endings.
func SplitSSELines(data []byte) [][]byte {
	lines := make([][]byte, 0, bytes.Count(data, []byte{'\n'})+bytes.Count(data, []byte{'\r'})+1)
	lineStart := 0
	for index := 0; index < len(data); {
		if data[index] != '\r' && data[index] != '\n' {
			index++
			continue
		}
		lines = append(lines, data[lineStart:index])
		index++
		if data[index-1] == '\r' && index < len(data) && data[index] == '\n' {
			index++
		}
		lineStart = index
	}
	lines = append(lines, data[lineStart:])
	return lines
}

// SSEDataPayload returns the data fields in an SSE frame. Single-line
// payloads borrow the input until the caller releases the frame. Cap the
// slice so a second data field cannot overwrite the original wire bytes.
func SSEDataPayload(frame []byte) ([]byte, bool) {
	var payload []byte
	found := false
	for len(frame) > 0 {
		line := frame
		if i := bytes.IndexAny(frame, "\r\n"); i >= 0 {
			line, frame = frame[:i], frame[i+1:]
		} else {
			frame = nil
		}
		data, ok := bytes.CutPrefix(bytes.TrimSpace(line), []byte("data:"))
		if !ok {
			continue
		}
		data = bytes.TrimSpace(data)
		if !found {
			payload = data[:len(data):len(data)]
			found = true
			continue
		}
		payload = append(payload, '\n')
		payload = append(payload, data...)
	}
	return payload, found
}

func validateSSEDataJSONFrame(frame []byte) error {
	payload, found := SSEDataPayload(frame)
	if !found || len(payload) == 0 || bytes.Equal(payload, []byte("[DONE]")) || json.Valid(payload) {
		return nil
	}
	const maxPreviewBytes = 512
	preview := payload
	if len(preview) > maxPreviewBytes {
		preview = preview[:maxPreviewBytes]
	}
	return fmt.Errorf("invalid upstream Responses SSE data JSON (len=%d): %q", len(payload), preview)
}

func sseDataJSONCanEmitWithoutDelimiter(frame []byte) bool {
	if len(frame) > 0 && frame[len(frame)-1] == '\r' {
		return false
	}
	payload, found := SSEDataPayload(frame)
	// A read may end exactly after "data:" or its optional space.
	return found && len(payload) != 0 && (bytes.Equal(payload, []byte("[DONE]")) || json.Valid(payload))
}

func sseDataJSONFrameHasSemanticData(frame []byte) bool {
	payload, found := SSEDataPayload(frame)
	return found && len(bytes.TrimSpace(payload)) > 0
}

// SSEDataNeedsLineBreak separates fields emitted as individual lines by
// translators, without splitting JSON fragments that look like SSE fields.
func SSEDataNeedsLineBreak(pending, chunk []byte) bool {
	if len(pending) == 0 || len(chunk) == 0 ||
		bytes.HasSuffix(pending, []byte("\n")) || bytes.HasSuffix(pending, []byte("\r")) ||
		chunk[0] == '\n' || chunk[0] == '\r' {
		return false
	}
	trimmed := bytes.TrimLeft(chunk, " \t")
	// A split between a field name and its colon is not a comment.
	if len(trimmed) > 0 && trimmed[0] == ':' {
		last := bytes.TrimSpace(pending[bytes.LastIndexAny(pending, "\r\n")+1:])
		if !bytes.Contains(last, []byte(":")) {
			return false
		}
	}
	if payload, found := SSEDataPayload(pending); found &&
		len(payload) > 0 && !bytes.Equal(payload, []byte("[DONE]")) && !json.Valid(payload) {
		return false
	}
	for _, prefix := range [][]byte{[]byte("data:"), []byte("event:"), []byte("id:"), []byte("retry:"), []byte(":")} {
		if !bytes.HasPrefix(trimmed, prefix) {
			continue
		}
		return true
	}
	return false
}

// Some SDK executors return individual lines with the delimiters removed.
// Track only the boundary, never the body. Raw HTTP byte fragments, including
// a new chunk starting with "data:" inside a JSON string, stay untouched.
type trustedSSEBoundary uint8

const (
	sseLineStart trustedSSEBoundary = iota
	sseFragment
	sseBareEvent
	sseBareData
)

func (b *trustedSSEBoundary) forward(chunk []byte, send func([]byte, bool, bool) bool) bool {
	separator, semantic := b.observe(chunk)
	if separator != "" && !send([]byte(separator), false, false) {
		return false
	}
	if !send(chunk, false, semantic) {
		return false
	}
	// A stripped label followed by a complete data line is unambiguous.
	// Dispatch it now even when the upstream pauses before its next event.
	if separator == "\n" && semantic {
		*b = sseLineStart
		return send([]byte("\n\n"), false, false)
	}
	return true
}

func (b *trustedSSEBoundary) observe(chunk []byte) (separator string, semantic bool) {
	if len(chunk) == 0 {
		return "", false
	}
	prev := *b
	*b = sseLineStart
	terminated := chunk[len(chunk)-1] == '\n' || chunk[len(chunk)-1] == '\r'
	if terminated && prev == sseLineStart {
		return "", false
	}
	event := bytes.HasPrefix(chunk, []byte("event:"))
	data := bytes.HasPrefix(chunk, []byte("data:"))
	if event || data {
		switch prev {
		case sseBareEvent:
			separator = "\n"
		case sseBareData:
			separator = "\n\n"
		}
	}
	if !terminated {
		*b = sseFragment
		if prev == sseLineStart || separator != "" {
			switch {
			case event && bytes.IndexAny(chunk, "\r\n") < 0:
				*b = sseBareEvent
			case (event || data) && sseDataJSONCanEmitWithoutDelimiter(chunk):
				*b = sseBareData
				semantic = true
			}
		}
	}
	return separator, semantic
}

// SSECommentsOnly reports whether a chunk contains only SSE comment lines.
func SSECommentsOnly(chunk []byte) bool {
	if SSEFrameLen(chunk) != len(chunk) {
		return false
	}
	found := false
	for _, line := range SplitSSELines(chunk) {
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			continue
		}
		if line[0] != ':' {
			return false
		}
		found = true
	}
	return found
}

// SSEBootstrapDetector reports whether an arbitrary stream chunk contains
// non-comment SSE data while preserving line state across chunk boundaries.
type SSEBootstrapDetector struct {
	lineKind     uint8
	linePrefix   []byte
	lineHasValue bool
	frameHasData bool
	previousCR   bool
	committed    bool
}

// Feed reports whether the stream has emitted non-comment data.
func (detector *SSEBootstrapDetector) Feed(chunk []byte) bool {
	if detector == nil || detector.committed {
		return detector != nil && detector.committed
	}
	for _, value := range chunk {
		if detector.previousCR {
			detector.previousCR = false
			if value == '\n' {
				continue
			}
		}
		switch value {
		case '\r':
			if detector.finishLine() {
				return true
			}
			detector.previousCR = true
		case '\n':
			if detector.finishLine() {
				return true
			}
		default:
			if detector.consumeLineByte(value) {
				return true
			}
		}
	}
	return false
}

const (
	sseBootstrapLineUnknown uint8 = iota
	sseBootstrapLineComment
	sseBootstrapLineData
	sseBootstrapLineControl
	sseBootstrapLineGeneric
)

func (detector *SSEBootstrapDetector) consumeLineByte(value byte) bool {
	switch detector.lineKind {
	case sseBootstrapLineComment, sseBootstrapLineControl:
		return false
	case sseBootstrapLineData:
		if value != ' ' && value != '\t' {
			detector.lineHasValue = true
		}
		return false
	case sseBootstrapLineGeneric:
		return true
	}
	if len(detector.linePrefix) == 0 && (value == ' ' || value == '\t') {
		return false
	}
	detector.linePrefix = append(detector.linePrefix, value)
	switch {
	case bytes.Equal(detector.linePrefix, []byte(":")):
		detector.lineKind = sseBootstrapLineComment
		detector.linePrefix = detector.linePrefix[:0]
	case bytes.Equal(detector.linePrefix, []byte("data:")):
		detector.lineKind = sseBootstrapLineData
		detector.linePrefix = detector.linePrefix[:0]
	case bytes.Equal(detector.linePrefix, []byte("event:")),
		bytes.Equal(detector.linePrefix, []byte("id:")),
		bytes.Equal(detector.linePrefix, []byte("retry:")):
		detector.lineKind = sseBootstrapLineControl
		detector.linePrefix = detector.linePrefix[:0]
	case sseBootstrapKnownPrefix(detector.linePrefix):
		return false
	default:
		detector.lineKind = sseBootstrapLineGeneric
		detector.committed = true
		return true
	}
	return false
}

func (detector *SSEBootstrapDetector) finishLine() bool {
	lineEmpty := detector.lineKind == sseBootstrapLineUnknown && len(detector.linePrefix) == 0
	if detector.lineKind == sseBootstrapLineData && detector.lineHasValue {
		detector.frameHasData = true
	}
	detector.lineKind = sseBootstrapLineUnknown
	detector.linePrefix = detector.linePrefix[:0]
	detector.lineHasValue = false
	if !lineEmpty {
		return false
	}
	if detector.frameHasData {
		detector.committed = true
		return true
	}
	detector.frameHasData = false
	return false
}

func sseBootstrapKnownPrefix(prefix []byte) bool {
	for _, candidate := range [][]byte{
		[]byte("data:"),
		[]byte("event:"),
		[]byte("id:"),
		[]byte("retry:"),
	} {
		if bytes.HasPrefix(candidate, prefix) {
			return true
		}
	}
	return false
}

// SSECommentDetector tracks SSE frame boundaries across arbitrary stream chunks.
type SSECommentDetector struct {
	frameBytes      int
	lineBytes       int
	lineKind        uint8
	frameHasComment bool
	frameHasOther   bool
	previousCR      bool
	oversized       bool
}

// Feed reports whether chunk completes a comment-only SSE frame or exceeds the
// bounded frame-tracking buffer and should be flushed defensively.
func (detector *SSECommentDetector) Feed(chunk []byte) bool {
	if detector == nil || len(chunk) == 0 {
		return false
	}
	forceFlush := false
	for _, value := range chunk {
		if detector.previousCR {
			detector.previousCR = false
			if value == '\n' {
				continue
			}
		}
		detector.frameBytes++
		switch value {
		case '\r':
			if detector.finishLine() {
				forceFlush = true
			}
			detector.previousCR = true
		case '\n':
			if detector.finishLine() {
				forceFlush = true
			}
		default:
			detector.lineBytes++
			if detector.lineKind == 0 && value != ' ' && value != '\t' {
				if value == ':' {
					detector.lineKind = 1
				} else {
					detector.lineKind = 2
				}
			}
		}
		if detector.frameBytes > 64<<10 && !detector.oversized {
			detector.oversized = true
			forceFlush = true
		}
	}
	return forceFlush
}

func (detector *SSECommentDetector) finishLine() bool {
	if detector.lineBytes == 0 {
		foundComment := !detector.oversized && detector.frameHasComment && !detector.frameHasOther
		detector.frameBytes = 0
		detector.frameHasComment = false
		detector.frameHasOther = false
		detector.oversized = false
		return foundComment
	}
	switch detector.lineKind {
	case 1:
		detector.frameHasComment = true
	case 2:
		detector.frameHasOther = true
	}
	detector.lineBytes = 0
	detector.lineKind = 0
	return false
}

type StreamForwardOptions struct {
	// KeepAliveInterval overrides the configured streaming keep-alive interval.
	// If nil, the configured default is used. If set to <= 0, keep-alives are disabled.
	KeepAliveInterval *time.Duration

	// FlushInterval batches response flushes for up to this duration.
	// If nil or <= 0, every chunk is flushed immediately.
	FlushInterval *time.Duration

	// FlushMinBytes flushes once at least this many bytes have been written
	// since the previous flush. <= 0 disables the byte threshold.
	FlushMinBytes int

	// ResolveFlushPolicy optionally supplies a dynamic flush policy. It is
	// evaluated before each data chunk and overrides FlushInterval/FlushMinBytes.
	ResolveFlushPolicy func() (*time.Duration, int)

	// WriteChunk writes a single data chunk to the response body. It should not flush.
	WriteChunk func(chunk []byte)

	// ChunkError reports a fatal transformation error produced by WriteChunk.
	// When non-nil, forwarding stops and the execution context is canceled.
	ChunkError func() error

	// FlushChunk reports whether a data chunk must bypass configured flush batching.
	FlushChunk func(chunk []byte) bool

	// WriteTerminalError writes an error payload to the response body when streaming fails
	// after headers have already been committed. It should not flush.
	WriteTerminalError func(errMsg *interfaces.ErrorMessage)

	// CloseError validates a clean data-channel close before WriteDone. The
	// returned error retains its status, headers, and any presentation metadata.
	CloseError func() *interfaces.ErrorMessage

	// WriteDone optionally writes a terminal marker when the upstream data channel closes
	// without an error (e.g. OpenAI's `[DONE]`). It should not flush.
	WriteDone func()

	// WriteKeepAlive optionally writes a keep-alive heartbeat. It should not flush.
	// When nil, a standard SSE comment heartbeat is used.
	WriteKeepAlive func()
}

func (h *BaseAPIHandler) ForwardStream(c *gin.Context, flusher http.Flusher, cancel func(error), data <-chan []byte, errs <-chan *interfaces.ErrorMessage, opts StreamForwardOptions) {
	if c == nil {
		return
	}
	if cancel == nil {
		return
	}

	writeChunk := opts.WriteChunk
	if writeChunk == nil {
		writeChunk = func([]byte) {}
	}

	writeKeepAlive := opts.WriteKeepAlive
	if writeKeepAlive == nil {
		writeKeepAlive = func() {
			_, _ = c.Writer.Write([]byte(": keep-alive\n\n"))
		}
	}

	keepAliveInterval := StreamingKeepAliveInterval(h.Cfg)
	if opts.KeepAliveInterval != nil {
		keepAliveInterval = *opts.KeepAliveInterval
	}
	var keepAlive *time.Ticker
	var keepAliveC <-chan time.Time
	if keepAliveInterval > 0 {
		keepAlive = time.NewTicker(keepAliveInterval)
		defer keepAlive.Stop()
		keepAliveC = keepAlive.C
	}

	var terminalErr *interfaces.ErrorMessage
	var flushTimer *time.Timer
	var flushC <-chan time.Time
	unflushedBytes := 0

	stopFlushTimer := func() {
		if flushTimer == nil {
			return
		}
		if !flushTimer.Stop() {
			select {
			case <-flushTimer.C:
			default:
			}
		}
		flushTimer = nil
		flushC = nil
	}
	defer stopFlushTimer()

	resolveFlushPolicy := func() (time.Duration, int) {
		interval := time.Duration(0)
		minBytes := opts.FlushMinBytes
		intervalPtr := opts.FlushInterval
		if opts.ResolveFlushPolicy != nil {
			intervalPtr, minBytes = opts.ResolveFlushPolicy()
		}
		if intervalPtr != nil {
			interval = *intervalPtr
		}
		return interval, minBytes
	}
	flushInterval, flushMinBytes := resolveFlushPolicy()
	batchedFlush := flushInterval > 0 || flushMinBytes > 0

	flushPending := func() {
		if unflushedBytes <= 0 {
			stopFlushTimer()
			return
		}
		flusher.Flush()
		unflushedBytes = 0
		stopFlushTimer()
	}

	writeTerminalError := func(errMsg *interfaces.ErrorMessage) {
		if !c.Writer.Written() && IsErrorResponseRewritten(errMsg) {
			h.WriteErrorResponse(c, errMsg)
			flusher.Flush()
			return
		}
		flushPending()
		if opts.WriteTerminalError != nil {
			h.recordResponseError(c, errMsg)
			opts.WriteTerminalError(errMsg)
		}
		flusher.Flush()
	}
	chunkErrorMessage := func(err error) *interfaces.ErrorMessage {
		status := statusFromError(err)
		if status == 0 {
			status = http.StatusBadGateway
		}
		return h.RewriteExecutionErrorResponseForGin(c, &interfaces.ErrorMessage{
			StatusCode: status,
			Error:      err,
		})
	}

	refreshFlushPolicy := func() {
		nextInterval, nextMinBytes := resolveFlushPolicy()
		if nextInterval == flushInterval && nextMinBytes == flushMinBytes {
			return
		}
		stopFlushTimer()
		flushInterval = nextInterval
		flushMinBytes = nextMinBytes
		batchedFlush = flushInterval > 0 || flushMinBytes > 0
		if unflushedBytes <= 0 {
			return
		}
		if !batchedFlush || (flushMinBytes > 0 && unflushedBytes >= flushMinBytes) {
			flusher.Flush()
			unflushedBytes = 0
			return
		}
		if flushInterval > 0 {
			flushTimer = time.NewTimer(flushInterval)
			flushC = flushTimer.C
		}
	}

	noteWrite := func(size int) {
		if size <= 0 {
			return
		}
		refreshFlushPolicy()
		if !batchedFlush {
			flusher.Flush()
			return
		}
		unflushedBytes += size
		if flushMinBytes > 0 && unflushedBytes >= flushMinBytes {
			flushPending()
			return
		}
		if flushInterval <= 0 || flushTimer != nil {
			return
		}
		flushTimer = time.NewTimer(flushInterval)
		flushC = flushTimer.C
	}

	for {
		select {
		case <-c.Request.Context().Done():
			cancel(c.Request.Context().Err())
			return
		case chunk, ok := <-data:
			if !ok {
				// Prefer surfacing a terminal error if one is pending.
				if terminalErr == nil {
					select {
					case errMsg, ok := <-errs:
						if ok && errMsg != nil {
							terminalErr = errMsg
						}
					default:
					}
				}
				if terminalErr == nil && opts.CloseError != nil {
					terminalErr = opts.CloseError()
				}
				if terminalErr != nil {
					writeTerminalError(terminalErr)
					cancel(terminalErr.Error)
					return
				}
				if opts.WriteDone != nil {
					opts.WriteDone()
				}
				if opts.ChunkError != nil {
					if errChunk := opts.ChunkError(); errChunk != nil {
						writeTerminalError(chunkErrorMessage(errChunk))
						cancel(errChunk)
						return
					}
				}
				flushPending()
				flusher.Flush()
				cancel(nil)
				return
			}
			beforeWrite := c.Writer.Size()
			writeChunk(chunk)
			afterWrite := c.Writer.Size()
			writtenBytes := 0
			if afterWrite >= 0 {
				writtenBytes = afterWrite
				if beforeWrite >= 0 {
					writtenBytes -= beforeWrite
				}
			}
			noteWrite(writtenBytes)
			if opts.FlushChunk != nil && opts.FlushChunk(chunk) {
				flushPending()
			}
		case errMsg, ok := <-errs:
			if !ok {
				errs = nil
				continue
			}
			if errMsg != nil {
				terminalErr = errMsg
				writeTerminalError(errMsg)
			}
			var execErr error
			if errMsg != nil {
				execErr = errMsg.Error
			}
			cancel(execErr)
			return
		case <-keepAliveC:
			flushPending()
			writeKeepAlive()
			flusher.Flush()
		case <-flushC:
			flushPending()
		}
		// A batched write can fail on a timer or keep-alive flush, with
		// no further upstream event to wake the forwarding loop.
		if opts.ChunkError != nil {
			if errChunk := opts.ChunkError(); errChunk != nil {
				writeTerminalError(chunkErrorMessage(errChunk))
				cancel(errChunk)
				return
			}
		}
	}
}
