package helps

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/gorilla/websocket"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func TestCodexWebsocketTransportLossBoundaries(t *testing.T) {
	for _, cause := range []error{io.EOF, io.ErrUnexpectedEOF, io.ErrClosedPipe, net.ErrClosed,
		syscall.ECONNRESET, syscall.ECONNABORTED, syscall.EPIPE, &websocket.CloseError{Code: 1006}} {
		if !IsCodexWebsocketTransportLoss(fmt.Errorf("read: %w", cause)) {
			t.Errorf("missed loss: %v", cause)
		}
	}
	for _, err := range []error{nil, context.Canceled, context.DeadlineExceeded, errors.New("EOF"),
		errors.Join(context.Canceled, io.EOF), core.NewUpstreamWebsocketReplayRequiredError(io.EOF),
		&websocket.CloseError{Code: 1000}, &websocket.CloseError{Code: 1008}, &websocket.CloseError{Code: 1009}} {
		if IsCodexWebsocketTransportLoss(err) {
			t.Errorf("misclassified %v", err)
		}
	}
}

func TestCodexWebsocketCommittedError(t *testing.T) {
	sdk := core.WithDownstreamWebsocket(t.Context())
	native := core.WithWebsocketTurn(sdk, &core.WebsocketTurn{})
	steering := core.WithWebsocketTurn(sdk, &core.WebsocketTurn{Steering: true})
	for _, ctx := range []context.Context{sdk, native, steering} {
		cause := errors.New("ambiguous write")
		err := CodexWebsocketCommittedError(ctx, cause)
		var replay *core.UpstreamWebsocketReplayRequiredError
		var committed interface{ RequestCommitted() bool }
		if !errors.Is(err, cause) || !errors.As(err, &committed) || !committed.RequestCommitted() ||
			errors.As(err, &replay) != (ctx == native) || CanRedialCodexWebsocket(err) {
			t.Errorf("unexpected write classification: %v", err)
		}
	}
	ctx, cancel := context.WithCancel(native)
	cancel()
	if got := CodexWebsocketCommittedError(ctx, io.EOF); got != context.Canceled {
		t.Fatalf("cancellation replaced with %v", got)
	}
	var replay *core.UpstreamWebsocketReplayRequiredError
	for _, err := range []error{&websocket.CloseError{Code: 1008}, &websocket.CloseError{Code: 1009}, context.DeadlineExceeded} {
		got := CodexWebsocketCommittedError(native, err)
		if errors.As(got, &replay) || !errors.Is(got, err) || CanRedialCodexWebsocket(got) {
			t.Fatalf("explicit error replaced with %v", got)
		}
	}
}

func TestCodexWebsocketInputEpoch(t *testing.T) {
	var epoch atomic.Uint64
	old := CodexWebsocketInputFromContext(WithCodexWebsocketInputEpoch(t.Context(), &epoch, 0))
	if old.Stale() {
		t.Fatal("new input was rejected")
	}
	old.Lost()
	fresh := CodexWebsocketInputFromContext(WithCodexWebsocketInputEpoch(t.Context(), &epoch, epoch.Load()))
	old.Lost()
	if !old.Stale() || fresh.Stale() || CodexWebsocketInputFromContext(nil).Stale() {
		t.Fatal("loss did not fence only the old frame")
	}
}
