package openai

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

func checkWebsocketDeliveryCount(t *testing.T, stats *socketUsage, want int) {
	t.Helper()
	if err := usage.DefaultManager().Barrier(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := len(stats.events); got != want {
		t.Fatalf("got %d usage records, want %d", got, want)
	}
}

func TestResponsesWebsocketDeliveryWriteBeforeReaderCancel(t *testing.T) {
	stats := &socketUsage{id: t.Name(), events: make(chan usage.Record, 2)}
	usage.RegisterPlugin(stats)
	for _, tc := range []struct {
		c      *gin.Context
		err    error
		status int
	}{
		{nil, io.ErrClosedPipe, 499},
		{&gin.Context{}, &net.OpError{Op: "write", Err: net.ErrClosed}, 499},
		{nil, io.ErrShortWrite, http.StatusBadGateway},
	} {
		writer := newResponsesWebsocketWriter(&recordedResponsesWebsocketOutput{writeErr: tc.err})
		ctx, delivery := usage.WithStreamDelivery(t.Context())
		writer.delivery = delivery
		usage.StreamSuccessPublisher(ctx, usage.Record{AuthID: stats.id, Stream: true}, nil, 0)()
		data := make(chan []byte, 1)
		data <- []byte(`{"type":"response.completed","response":{"status":"completed","output":[]}}`)
		close(data)
		_, msg, err := (*OpenAIResponsesAPIHandler)(nil).forwardResponsesWebsocket(tc.c, writer, func(...any) {}, data, nil, nil, "test", nil)
		if !errors.Is(err, tc.err) || ctx.Err() != nil {
			t.Fatalf("unexpected write error %v, context error %v", err, ctx.Err())
		}
		writer.finishDelivery(ctx, msg, err)
		checkWebsocketDeliveryCount(t, stats, 1)
		if r := <-stats.events; !r.Failed || r.StatusCode != tc.status || writer.delivery != nil {
			t.Fatalf("write %v: failed=%v status=%d, want %d", tc.err, r.Failed, r.StatusCode, tc.status)
		}
	}
}

func TestResponsesWebsocketDeliverySteeringDisconnect(t *testing.T) {
	f := newSteeringFixture(t, true, 3)
	f.control(`{"type":"response.steer","previous_response_id":"r1","input":"next"}`)
	f.forward(`{"type":"response.steer.accepted","steer":{"id":"s1","previous_response_id":"r1"}}`)
	f.forward(`{"type":"response.incomplete","response":{"id":"r1","status":"incomplete","incomplete_details":{"reason":"steered"},"usage":{"total_tokens":3}}}`)
	f.forward(`{"type":"response.created","response":{"id":"r2"}}`)
	f.closeAndWait()
	f.checkTraffic(0, 2)
	// The canceled executor may report after the socket handler has exited.
	var records [2]usage.Record
	for i := range records {
		select {
		case records[i] = <-f.stats.events:
		case <-time.After(3 * time.Second):
			t.Fatalf("missing steering record %d", i+1)
		}
	}
	checkWebsocketDeliveryCount(t, f.stats, 0)
	parent, next := records[0], records[1]
	if parent.Failed || parent.Detail.TotalTokens != 3 || parent.Execution.Status != usage.StatusIncomplete {
		t.Fatalf("delivered parent: failed=%t status=%d tokens=%d upstream=%v", parent.Failed, parent.StatusCode, parent.Detail.TotalTokens, parent.Execution.Status)
	}
	if !next.Failed || next.Detail.TotalTokens != 0 || next.FailureStage == "delivery" {
		t.Fatalf("disconnected successor: failed=%t stage=%q tokens=%d", next.Failed, next.FailureStage, next.Detail.TotalTokens)
	}
}

type websocketDeliveryExecutor struct {
	websocketCaptureExecutor
	readAhead bool
}

func (e *websocketDeliveryExecutor) ExecuteStream(ctx context.Context, a *auth.Auth, req executor.Request, _ executor.Options) (*executor.StreamResult, error) {
	e.streamCalls++
	const terminal = `{"type":"response.completed","response":{"id":"done","status":"completed","output":[]}}`
	chunks := make(chan executor.StreamChunk, 4)
	send := func(event string) { chunks <- executor.StreamChunk{Payload: []byte("data: " + event + "\n\n")} }
	reporter := helps.NewExecutorUsageReporter(ctx, e, req.Model, a, true)
	if e.readAhead {
		// The executor can settle both responses before either write returns.
		const parent = `{"type":"response.incomplete","response":{"id":"parent","status":"incomplete","incomplete_details":{"reason":"steered"}}}`
		reporter.ObserveCodexResponse([]byte(parent), "")
		reporter.Publish(ctx, usage.Detail{TotalTokens: 3})
		send(`{"type":"response.created","response":{"id":"parent"}}`)
		send(parent)
		reporter = helps.NewExecutorUsageReporter(ctx, e, req.Model, a, true)
		reporter.SetRequestUsageOutcome(nil)
	}
	reporter.ObserveCodexResponse([]byte(terminal), "")
	reporter.Publish(ctx, usage.Detail{TotalTokens: int64(e.streamCalls)})

	// On the first ordinary request, lose the terminal after upstream success.
	send(`{"type":"response.created","response":{"id":"done"}}`)
	if e.readAhead || e.streamCalls > 1 {
		send(terminal)
	}
	close(chunks)
	return &executor.StreamResult{Chunks: chunks}, nil
}

func newWebsocketDeliveryPipe(t *testing.T, readAhead bool) (*socketUsage, func(string, ...string), func()) {
	t.Helper()
	exec := &websocketDeliveryExecutor{readAhead: readAhead}
	manager := auth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(exec)
	a := &auth.Auth{ID: t.Name(), Provider: exec.Identifier(), Status: auth.StatusActive}
	if _, err := manager.Register(auth.WithSkipPersist(t.Context()), a); err != nil {
		t.Fatal(err)
	}
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(a.ID, a.Provider, []*registry.ModelInfo{{ID: "delivery-test"}})
	t.Cleanup(func() { reg.UnregisterClient(a.ID) })
	stats := &socketUsage{id: a.ID, events: make(chan usage.Record, 4)}
	usage.RegisterPlugin(stats)
	h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&config.SDKConfig{CodexResponseSteering: readAhead}, manager))
	exchange, closePipe := openResponsesCapturePipe(t, h)
	return stats, exchange, closePipe
}

func TestResponsesWebsocketDeliverySteeringReadAhead(t *testing.T) {
	stats, exchange, closePipe := newWebsocketDeliveryPipe(t, true)
	exchange(`{"type":"response.create","model":"delivery-test","input":[]}`, "response.created", "response.incomplete", "response.created")
	checkWebsocketDeliveryCount(t, stats, 1)
	closePipe()
	checkWebsocketDeliveryCount(t, stats, 2)
	parent, next := <-stats.events, <-stats.events
	if parent.Failed || parent.Detail.TotalTokens != 3 || parent.Execution.Status != usage.StatusIncomplete ||
		!next.Failed || next.FailureStage != "delivery" || next.Detail.TotalTokens != 1 || next.Execution.Status != usage.StatusCompleted {
		t.Fatalf("parent failed=%t tokens=%d, successor failed=%t tokens=%d stage=%q", parent.Failed, parent.Detail.TotalTokens, next.Failed, next.Detail.TotalTokens, next.FailureStage)
	}
}

func TestResponsesWebsocketDeliveryPerRequest(t *testing.T) {
	stats, exchange, closePipe := newWebsocketDeliveryPipe(t, false)
	const create = `{"type":"response.create","model":"delivery-test","input":[]}`
	exchange(create, "response.created", "error")
	exchange(create, "response.created", "response.completed")
	// net.Pipe cannot complete the third terminal write without a reader.
	exchange(create, "response.created")
	checkWebsocketDeliveryCount(t, stats, 2)
	closePipe()
	checkWebsocketDeliveryCount(t, stats, 3)
	for i, status := range []int{http.StatusRequestTimeout, 0, 499} {
		r := <-stats.events
		if r.Failed != (status != 0) || r.StatusCode != status || r.Detail.TotalTokens != int64(i+1) || r.Execution.Status != usage.StatusCompleted {
			t.Errorf("turn %d: failed=%t status=%d tokens=%d upstream=%v", i+1, r.Failed, r.StatusCode, r.Detail.TotalTokens, r.Execution.Status)
		}
	}
}
