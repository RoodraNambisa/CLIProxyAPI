package openai

import (
	"errors"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

type terminalGateOutput struct {
	*blockedResponsesWebsocketOutput
	release chan struct{}
}

func (o *terminalGateOutput) WriteMessage(_ int, _ []byte) error {
	o.startOnce.Do(func() { close(o.started) })
	select {
	case <-o.release:
		return nil
	case <-o.closed:
		return errors.New("closed during write")
	}
}

func TestResponsesWebsocketWaitsForTerminalWrite(t *testing.T) {
	for _, cancel := range []bool{false, true} {
		output := &terminalGateOutput{&blockedResponsesWebsocketOutput{started: make(chan struct{}), closed: make(chan struct{})}, make(chan struct{})}
		writer := newResponsesWebsocketWriter(output)
		sent := make(chan error, 1)
		go func() {
			sent <- writer.writeMessage(websocket.TextMessage, []byte(`{"type":"response.completed"}`), true)
		}()
		<-output.started
		done := make(chan struct{})
		go func() { writer.closeForUpstreamDisconnect(nil); close(done) }()
		select {
		case <-done:
			t.Fatal("disconnect interrupted terminal")
		case <-time.After(15 * time.Millisecond):
		}
		if cancel {
			_ = writer.abort()
		} else {
			close(output.release)
		}
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("close deadlocked")
		}
		if err := <-sent; (err != nil) != cancel {
			t.Fatalf("cancel=%v write=%v", cancel, err)
		}
	}
}
