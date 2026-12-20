package openai

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	"github.com/tidwall/gjson"
)

// responsesStreamWriter observes the actual client writes, including the
// compressor's flush. A buffered or merely parsed terminal is not delivered.
type responsesStreamWriter struct {
	out         io.Writer
	flusher     http.Flusher
	framer      *responsesSSEFramer
	err         error
	last        byte
	trustedTail []byte
	trustedDone bool
}

func (w *responsesStreamWriter) Write(p []byte) (int, error) {
	if w.err != nil {
		return 0, w.err
	}
	n, err := w.out.Write(p)
	if err == nil && n != len(p) {
		err = io.ErrShortWrite
	}
	w.err = err
	if n > 0 && err == nil {
		w.last = p[n-1]
		if w.framer.passthrough && !w.trustedDone && w.framer.delivery != nil {
			w.observeTrusted(p)
		}
	}
	return n, err
}

// Trust skips response repair, not delivery accounting. Inspect only
// candidate terminals. The usual complete frame borrows the written bytes.
func (w *responsesStreamWriter) observeTrusted(p []byte) {
	for len(w.trustedTail) == 0 && len(p) > 0 {
		n := handlers.SSEFrameLen(p)
		if n == 0 {
			break
		}
		if !w.observeTrustedFrame(p[:n]) {
			return
		}
		p = p[n:]
	}
	if len(p) > 0 && !appendBoundedSSEFrames(&w.trustedTail, p, responsesSSEMaxPendingBytes, w.observeTrustedFrame) {
		w.trustedTail = nil
	}
}

func (w *responsesStreamWriter) observeTrustedFrame(frame []byte) bool {
	data, ok := handlers.SSEDataPayload(frame)
	if !ok {
		return true
	}
	kind := gjson.GetBytes(data, "type").Str
	if w.framer.imagePassthroughEnabled() && (kind == "image_generation.completed" || bytes.Equal(data, []byte("[DONE]"))) {
		w.trustedDone = true
	} else if (responsesWebsocketCompletionEvent(kind) || kind == wsEventTypeIncomplete) && json.Valid(data) {
		// Observe errors without mutating the passthrough framer or its wire output.
		var probe responsesSSEFramer
		probe.observeTerminal(frame, data)
		w.trustedDone = probe.terminalSeen && probe.terminalError == nil
	}
	return !w.trustedDone
}

func (w *responsesStreamWriter) Flush() {
	if w.err != nil {
		return
	}
	w.err = util.FlushResponse(w.flusher)
	// A late disconnect after successful terminal delivery must not reverse it.
	f := w.framer
	if w.err == nil && (f.terminalSeen || w.trustedDone) && f.terminalError == nil && f.err == nil {
		f.delivery.Finish(0)
	}
}

// A trusted stream can end immediately after its final JSON object.
// A single LF there would leave the last event undispatched at EOF.
func (w *responsesStreamWriter) endStream() {
	switch w.last {
	case '\r':
		_, _ = w.Write([]byte("\r\n"))
	case '\n', 0:
		_, _ = w.Write([]byte("\n"))
	default:
		_, _ = w.Write([]byte("\n\n"))
	}
}

func (w *responsesStreamWriter) finish(err error) error {
	if w.err != nil {
		err = w.err
	}
	switch {
	case err == nil && w.framer.passthrough && !w.trustedDone:
		// Keep passthrough bytes unchanged even when the usage report was premature.
		w.framer.delivery.Finish(http.StatusBadGateway)
	case err == nil:
		w.framer.delivery.Finish(0)
	case errors.Is(err, context.Canceled):
		w.framer.delivery.Finish(499)
	default:
		w.framer.delivery.Finish(http.StatusBadGateway)
	}
	return err
}
