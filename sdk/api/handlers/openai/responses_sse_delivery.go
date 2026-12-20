package openai

import (
	"context"
	"errors"
	"io"
	"net/http"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
)

// responsesStreamWriter observes the actual client writes, including the
// compressor's flush. A buffered or merely parsed terminal is not delivered.
type responsesStreamWriter struct {
	out     io.Writer
	flusher http.Flusher
	framer  *responsesSSEFramer
	err     error
	last    byte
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
	}
	return n, err
}

func (w *responsesStreamWriter) Flush() {
	if w.err != nil {
		return
	}
	w.err = util.FlushResponse(w.flusher)
	// A late disconnect after successful terminal delivery must not reverse it.
	f := w.framer
	if w.err == nil && f.terminalSeen && f.terminalError == nil && f.err == nil {
		f.delivery.Finish(0)
	}
}

// A trusted stream can end immediately after its final JSON object.
// A single LF there would leave the last event undispatched at EOF.
func (w *responsesStreamWriter) endStream() {
	switch w.last {
	case '\r':
		_, _ = w.Write([]byte("\r"))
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
	case err == nil:
		w.framer.delivery.Finish(0)
	case errors.Is(err, context.Canceled):
		w.framer.delivery.Finish(499)
	default:
		w.framer.delivery.Finish(http.StatusBadGateway)
	}
	return err
}
