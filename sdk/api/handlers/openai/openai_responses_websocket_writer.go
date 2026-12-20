package openai

import (
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/tidwall/gjson"
)

type responsesWebsocketOutput interface {
	WriteMessage(int, []byte) error
	WriteControl(int, []byte, time.Time) error
	Close() error
}

type responsesWebsocketWriter struct {
	conn            responsesWebsocketOutput
	writeMu         sync.Mutex
	terminalMu      sync.Mutex
	closing         atomic.Bool
	terminalWritten bool
	controlEventID  string // Accessed only by the forwarding goroutine.
	capture         responsesWebsocketCapture
	delivery        *usage.StreamDelivery // Owned by the forwarding goroutine.
}

func newResponsesWebsocketWriter(conn responsesWebsocketOutput) *responsesWebsocketWriter {
	if writer, ok := conn.(*responsesWebsocketWriter); ok {
		return writer
	}
	return &responsesWebsocketWriter{conn: conn}
}

func (w *responsesWebsocketWriter) WriteMessage(kind int, payload []byte) error {
	return w.writeMessage(kind, payload, false)
}

func (w *responsesWebsocketWriter) beginTurn() {
	w.controlEventID = ""
	w.writeMu.Lock()
	w.terminalWritten = false
	if !w.closing.Load() {
		w.capture.terminal = ""
	}
	w.writeMu.Unlock()
}

func (w *responsesWebsocketWriter) writeMessage(kind int, payload []byte, terminal bool) error {
	w.writeMu.Lock()
	defer w.writeMu.Unlock()
	if terminal {
		w.terminalMu.Lock()
		defer w.terminalMu.Unlock()
	}
	if w.closing.Load() {
		return websocket.ErrCloseSent
	}
	errWrite := w.conn.WriteMessage(kind, payload)
	w.capture.written(payload, errWrite)
	if errWrite == nil && terminal {
		w.terminalWritten = true
	}
	return errWrite
}

func (w *responsesWebsocketWriter) WriteControl(kind int, payload []byte, deadline time.Time) error {
	w.writeMu.Lock()
	defer w.writeMu.Unlock()
	if w.closing.Load() {
		return websocket.ErrCloseSent
	}
	return w.conn.WriteControl(kind, payload, deadline)
}

// Graceful disconnect waits only for an in-flight terminal frame. A blocked
// data or Ping write must still be interrupted immediately.
func (w *responsesWebsocketWriter) Close() error {
	w.closing.Store(true)
	return w.closeAfterTerminal()
}

func (w *responsesWebsocketWriter) closeAfterTerminal() error {
	w.terminalMu.Lock()
	defer w.terminalMu.Unlock()
	return w.conn.Close()
}

// A downstream cancellation must unblock even a stalled terminal write.
func (w *responsesWebsocketWriter) abort() error {
	w.closing.Store(true)
	return w.conn.Close()
}

func responsesWebsocketMessageTooBig(err error) bool {
	if err == nil {
		return false
	}
	var closed *websocket.CloseError
	if errors.As(err, &closed) && closed != nil && closed.Code == websocket.CloseMessageTooBig {
		return true
	}
	var status interface{ StatusCode() int }
	return errors.As(err, &status) && status.StatusCode() == http.StatusRequestEntityTooLarge && gjson.Get(err.Error(), "error.code").String() == "message_too_big"
}

// closeForUpstreamError preserves the transport code when the writer is idle.
// If output is blocked, closing the socket takes precedence over a close frame.
func (w *responsesWebsocketWriter) closeForUpstreamError(err error) (bool, error) {
	if !responsesWebsocketMessageTooBig(err) {
		return false, nil
	}
	if !w.closing.CompareAndSwap(false, true) {
		return true, nil
	}
	if !w.writeMu.TryLock() {
		return true, w.conn.Close()
	}
	defer w.writeMu.Unlock()
	// Use the existing public reason instead of exposing arbitrary upstream text.
	payload := websocket.FormatCloseMessage(websocket.CloseMessageTooBig, "upstream websocket message too big")
	errWrite := w.conn.WriteControl(websocket.CloseMessage, payload, time.Time{})
	errClose := w.conn.Close()
	if errWrite != nil {
		return true, errWrite
	}
	return true, errClose
}

// closeWithPayload never competes with a blocked writer or adds a second terminal event.
func (w *responsesWebsocketWriter) closeWithPayload(payload []byte) error {
	if !w.closing.CompareAndSwap(false, true) {
		return nil
	}
	if !w.writeMu.TryLock() {
		return w.closeAfterTerminal()
	}
	defer w.writeMu.Unlock()
	w.terminalMu.Lock()
	defer w.terminalMu.Unlock()
	var errWrite error
	if !w.terminalWritten {
		errWrite = w.conn.WriteMessage(websocket.TextMessage, payload)
		w.capture.written(payload, errWrite)
		if errWrite == nil && w.capture.record != nil {
			w.capture.terminal = "failed"
		}
	}
	errClose := w.conn.Close()
	if errWrite != nil {
		return errWrite
	}
	return errClose
}

func (w *responsesWebsocketWriter) closeForUpstreamDisconnect(err error, projections ...func(error) ([]byte, error)) {
	if matched, _ := w.closeForUpstreamError(err); matched {
		return
	}
	if coreauth.IsRequestFaultError(err) {
		project := func(err error) ([]byte, error) {
			return buildResponsesWebsocketErrorPayload(handlers.ExecutionErrorMessage(err))
		}
		if len(projections) > 0 && projections[0] != nil {
			project = projections[0]
		}
		if payload, errBuild := project(err); errBuild == nil {
			_ = w.closeWithPayload(payload)
			return
		}
	}
	_ = w.Close()
}
