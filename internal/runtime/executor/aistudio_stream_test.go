package executor

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"testing"
	"testing/synctest"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/wsrelay"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

func testAIStudioStream(out chan<- core.StreamChunk) *aiStudioStream {
	return &aiStudioStream{
		executor: &AIStudioExecutor{cfg: &config.Config{}}, model: "gemini-2.5-flash",
		client: translator.FormatGemini, upstream: translator.FormatGemini,
		out: out, markerRequested: true,
	}
}

func TestAIStudioStreamCancellationUnblocksDelivery(t *testing.T) {
	for _, test := range []string{"payload", "terminal", "waiting for relay"} {
		t.Run(test, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				out := make(chan core.StreamChunk)
				s := testAIStudioStream(out)
				result := make(chan error, 1)
				go func() {
					switch test {
					case "payload":
						result <- s.observe(ctx, []byte("data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"hello\"}]}}]}\n\n"), false)
					case "terminal":
						result <- s.send(ctx, core.SuccessfulStreamTerminalChunk())
					case "waiting for relay":
						result <- s.forward(ctx, wsrelay.StreamEvent{Type: wsrelay.MessageTypeStreamStart, Status: http.StatusOK}, make(chan wsrelay.StreamEvent))
					}
				}()
				synctest.Wait()
				if len(result) != 0 {
					t.Fatal("operation should wait for a reader or a relay message")
				}
				cancel()
				if err := <-result; !errors.Is(err, context.Canceled) {
					t.Fatalf("cancellation error: %v", err)
				}
			})
		})
	}
}

func TestAIStudioRelayFrameBoundaries(t *testing.T) {
	const start = "data: " + `{"candidates":[{"content":{"parts":[{"text":"hello"}]}}]}` + "\r\n\r\n"
	const end = "data: " + `{"candidates":[{"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":2,"candidatesTokenCount":3,"totalTokenCount":5}}`
	for _, suffix := range []string{"", "\n\n"} {
		raw := []byte(start + end + suffix)
		for pos := 0; pos <= len(raw); pos++ {
			out := make(chan core.StreamChunk, 8)
			s := testAIStudioStream(out)
			events := make(chan wsrelay.StreamEvent, 2)
			events <- wsrelay.StreamEvent{Type: wsrelay.MessageTypeStreamChunk, Payload: raw[pos:]}
			events <- wsrelay.StreamEvent{Type: wsrelay.MessageTypeStreamEnd}
			close(events)
			first := wsrelay.StreamEvent{Type: wsrelay.MessageTypeStreamChunk, Payload: raw[:pos]}
			if err := s.forward(t.Context(), first, events); err != nil {
				t.Fatalf("split at %d: %v", pos, err)
			}
			close(out)
			var buf bytes.Buffer
			markers := 0
			for chunk := range out {
				buf.Write(chunk.Payload)
				if core.IsSuccessfulStreamTerminalChunk(chunk) {
					markers++
				}
			}
			if markers != 1 || bytes.Count(buf.Bytes(), []byte("hello")) != 1 || bytes.Count(buf.Bytes(), []byte("STOP")) != 1 {
				t.Fatalf("split at %d, markers %d: %q", pos, markers, buf.String())
			}
		}
	}
}

func TestAIStudioRelayStatusBeforeStream(t *testing.T) {
	e := &AIStudioExecutor{cfg: &config.Config{}}
	events := make(chan wsrelay.StreamEvent, 3)
	events <- wsrelay.StreamEvent{Type: wsrelay.MessageTypeStreamChunk, Payload: []byte(" two")}
	events <- wsrelay.StreamEvent{Type: wsrelay.MessageTypeStreamEnd}
	events <- wsrelay.StreamEvent{Type: wsrelay.MessageTypeStreamChunk, Payload: []byte(" late")}
	close(events)
	err := e.streamStatusError(t.Context(), wsrelay.StreamEvent{Status: 429, Payload: []byte("one")}, events)
	var failure statusErr
	if !errors.As(err, &failure) || failure.code != 429 || failure.msg != "one two" {
		t.Fatalf("status and error body: %v", err)
	}
}
