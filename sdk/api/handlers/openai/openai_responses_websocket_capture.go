package openai

import (
	"net/http"
	"strings"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
)

// Only the handler attaches and detaches a record. The disconnect writer
// observes the same turn under writeMu, including a projected final error.
type responsesWebsocketCapture struct {
	record   *requestcapture.Record
	headers  http.Header
	started  bool
	terminal string
}

func (w *responsesWebsocketWriter) beginCapture(session *requestcapture.Session, seed requestcapture.Seed, message responsesWebsocketRequestMessage, headers, upgrade http.Header) {
	seed.Model = strings.TrimSpace(seed.Model)
	r := session.Begin(seed)
	if r == nil {
		return
	}
	// The original frame excludes inherited scope, replay history and any
	// synthetic envelope used to dispatch an idle steer.
	if message.kind == websocket.BinaryMessage {
		r.ClientRequest(headers, nil)
		r.ClientRequestGap(len(message.payload), "binary")
	} else {
		r.ClientRequest(headers, message.payload)
	}
	w.writeMu.Lock()
	w.capture = responsesWebsocketCapture{record: r, headers: upgrade}
	w.writeMu.Unlock()
}

// Delay response admission until the selected upstream attempt is known.
// The successful HTTP upgrade is the only downstream HTTP status on a socket.
func (c *responsesWebsocketCapture) start() {
	if !c.started {
		c.record.ClientStart(c.headers, http.StatusSwitchingProtocols)
		c.headers = nil
		c.started = true
	}
}

func (c *responsesWebsocketCapture) written(payload []byte, err error) {
	if c.record == nil {
		return
	}
	c.start()
	if err != nil {
		c.record.ClientShortWrite()
		c.terminal = "cancelled"
		return
	}
	c.record.ClientWrite(payload)
}

func (w *responsesWebsocketWriter) captureTerminal(eventType, status string) {
	if w.capture.record == nil {
		return
	}
	w.writeMu.Lock()
	defer w.writeMu.Unlock()
	switch {
	case eventType == wsEventTypeFailed || eventType == wsEventTypeError || eventType == "response.steer.failed" || status == "failed":
		w.capture.terminal = "failed"
	case eventType == "response.cancelled" || eventType == "response.canceled" || status == "cancelled" || status == "canceled":
		w.capture.terminal = "cancelled"
	case eventType == wsEventTypeIncomplete || eventType == "response.steer.pending" || status == "incomplete":
		w.capture.terminal = "incomplete"
	case responsesWebsocketCompletionEvent(eventType):
		w.capture.terminal = "completed"
	}
}

func (w *responsesWebsocketWriter) finishCapture(state string) {
	if w.capture.record == nil {
		return
	}
	w.writeMu.Lock()
	capture := w.capture
	w.capture = responsesWebsocketCapture{}
	w.writeMu.Unlock()

	capture.start()
	// A late peer close cannot change the outcome of a written completion.
	if capture.terminal != "" && (state != "failed" || capture.terminal == "cancelled") {
		state = capture.terminal
	}
	if state != "" && state != "completed" {
		capture.record.Terminal(state)
	}
	capture.record.Finish(http.StatusSwitchingProtocols, "")
}
