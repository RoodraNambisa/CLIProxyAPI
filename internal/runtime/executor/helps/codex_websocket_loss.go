package helps

import (
	"context"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"syscall"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

type codexWebsocketInputKey struct{}

// CodexWebsocketInput holds only the downstream loss counter and the epoch at
// which the request was read. Never retain a request context on an idle socket.
type CodexWebsocketInput struct {
	epoch *atomic.Uint64
	read  uint64
}

// WithCodexWebsocketInputEpoch associates one downstream frame with its socket's
// loss counter. Frames queued before a disconnect must not start a new turn.
func WithCodexWebsocketInputEpoch(ctx context.Context, epoch *atomic.Uint64, messageEpoch uint64) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, codexWebsocketInputKey{}, CodexWebsocketInput{epoch, messageEpoch})
}

func CodexWebsocketInputFromContext(ctx context.Context) CodexWebsocketInput {
	if ctx == nil {
		return CodexWebsocketInput{}
	}
	input, _ := ctx.Value(codexWebsocketInputKey{}).(CodexWebsocketInput)
	return input
}

func (i CodexWebsocketInput) Stale() bool {
	return i.epoch != nil && i.read != i.epoch.Load()
}

func (i CodexWebsocketInput) Lost() {
	if i.epoch != nil {
		i.epoch.CompareAndSwap(i.read, i.read+1)
	}
}

// CodexWebsocketNotSent marks a failed connection check or Gorilla refusing
// a message after close. A generic transport error cannot prove non-delivery.
type CodexWebsocketNotSent struct{ Cause error }

func (e CodexWebsocketNotSent) Error() string { return e.Cause.Error() }
func (e CodexWebsocketNotSent) Unwrap() error { return e.Cause }

func CanRedialCodexWebsocket(err error) bool {
	var unsent CodexWebsocketNotSent
	return errors.As(err, &unsent)
}

// Only the native Responses handler can keep serving turns after a loss.
// Legacy SDK callers can set DownstreamWebsocket without owning a turn.
func RecoverCodexWebsocketTurn(ctx context.Context) bool {
	turn := executor.WebsocketTurnFromContext(ctx)
	return turn != nil && !turn.Steering && executor.DownstreamWebsocket(ctx)
}

// IsCodexWebsocketTransportLoss excludes explicit protocol and policy errors.
func IsCodexWebsocketTransportLoss(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var status interface{ StatusCode() int }
	if errors.As(err, &status) && status.StatusCode() != 0 {
		return false
	}
	var closeErr *websocket.CloseError
	if errors.As(err, &closeErr) {
		return closeErr != nil && closeErr.Code == websocket.CloseAbnormalClosure
	}
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, net.ErrClosed) || errors.Is(err, io.ErrClosedPipe) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.ECONNABORTED) ||
		errors.Is(err, syscall.EPIPE)
}

// The scheduler and the outer bootstrap retry policy both honor this marker.
type codexWebsocketCommitted struct{ error }

func (e codexWebsocketCommitted) Unwrap() error        { return e.error }
func (codexWebsocketCommitted) RequestCommitted() bool { return true }

// CodexWebsocketCommittedError prevents replay after delivery became possible.
// A failed WriteMessage cannot tell us how many bytes reached the peer.
func CodexWebsocketCommittedError(ctx context.Context, err error) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if IsWebsocketMessageTooBig(err) {
		var mapped websocketMessageTooBigError
		if errors.As(err, &mapped) {
			return err
		}
		return MapWebsocketMessageTooBigError(err)
	}
	committed := codexWebsocketCommitted{err}
	if RecoverCodexWebsocketTurn(ctx) {
		var closed *websocket.CloseError
		if errors.As(err, &closed) && !IsCodexWebsocketTransportLoss(err) {
			return committed
		}
		return CodexWebsocketReplayError(ctx, committed)
	}
	return committed
}
