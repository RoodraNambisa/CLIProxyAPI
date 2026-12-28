package live

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
)

const (
	realtimeCaptureDuration = 30 * time.Second
	realtimeCaptureBytes    = 1 << 20
	realtimeCaptureMessage  = 16 << 10
)

// Keep only routing metadata on the connection. Both relay workers share
// the current segment, but neither holds mu while reading or writing a socket.
type realtimeCapture struct {
	projectInput           func([]byte) bool
	transcription          *transcriptionInput
	quicksilver            *quicksilverInput
	usage                  *sessionUsage // Independent of optional request capture and its segment lifetime.
	store                  *requestcapture.Store
	seed                   requestcapture.Seed
	index, provider, model string

	mu      sync.Mutex
	current *realtimeSegment
}

type realtimeSegment struct {
	session  *requestcapture.Session
	record   *requestcapture.Record
	dispatch *requestcapture.Dispatch
	send     *requestcapture.Send
	timer    *time.Timer
	bytes    int64
	pending  int
	err      error
	started  bool
}

func (c *realtimeCapture) setup(store *requestcapture.Store, seed requestcapture.Seed, model, index, provider, routed string, client, upstream http.Header) {
	c.store, c.seed = store, seed
	if c.store == nil {
		return
	}
	c.seed.Protocol, c.seed.Model = "Realtime", model
	c.index, c.provider, c.model = index, provider, routed
	if session := c.store.Active(); session != nil {
		c.open(session, client, upstream)
	}
}

func (c *realtimeCapture) open(session *requestcapture.Session, client, upstream http.Header) {
	c.seed.Turn++
	r := session.Begin(c.seed)
	if r == nil {
		return
	}
	r.ClientRequest(client, nil)
	ctx, dispatch := requestcapture.WithAttempt(requestcapture.WithRecord(context.Background(), r), c.index, c.provider, c.model)
	c.current = &realtimeSegment{
		session: session, record: r, dispatch: dispatch,
		send: requestcapture.OpenSend(ctx, "Realtime", upstream, nil),
	}
}

// Setup runs on the handler goroutine before either direction starts copying.
func (c *realtimeCapture) handshake(resp *http.Response, body []byte, err error) {
	if seg := c.current; seg != nil {
		if resp != nil {
			seg.send.Response(resp.StatusCode, resp.Header)
		} else if err == nil {
			seg.send.Response(http.StatusSwitchingProtocols, nil)
		}
		seg.send.Write(body)
		seg.err = err
	}
}

// Only the failed setup path uses a Gin writer. Observe the public HTTP
// response after error projection, separately from the upstream rejection.
type realtimeSetupWriter struct {
	gin.ResponseWriter
	segment *realtimeSegment
}

func (w *realtimeSetupWriter) Write(b []byte) (int, error) {
	n, err := w.ResponseWriter.Write(b)
	if !w.segment.started {
		w.segment.record.ClientStart(w.Header(), w.Status())
		w.segment.started = true
	}
	if n > 0 {
		w.segment.record.ClientWrite(b[:min(n, len(b))])
	}
	if n != len(b) || err != nil {
		w.segment.record.ClientShortWrite()
	}
	return n, err
}

func (c *realtimeCapture) setupFailed(w gin.ResponseWriter) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if seg := c.current; seg != nil && seg.timer == nil {
		status := w.Status()
		if !seg.started {
			seg.record.ClientStart(w.Header(), status)
		}
		if seg.err == nil {
			seg.err = errors.New("realtime websocket setup failed")
		}
		c.current = nil
		seg.finish(status)
	}
}

func (c *realtimeCapture) upgraded(headers http.Header) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if seg := c.current; seg != nil {
		seg.record.ClientStart(headers, http.StatusSwitchingProtocols)
		c.arm(seg)
	}
}

// An idle connection must release a "next" capture even if no more messages
// arrive. The timer only cuts the diagnostic segment, never a network operation.
func (c *realtimeCapture) arm(seg *realtimeSegment) {
	seg.timer = time.AfterFunc(realtimeCaptureDuration, func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.current == seg {
			c.retireLocked()
		}
	})
}

func (c *realtimeCapture) acquire() *realtimeSegment {
	if c == nil || c.store == nil {
		return nil
	}
	session := c.store.Active()
	if session == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.store.Active() != session {
		return nil
	}
	if c.current != nil && (c.current.session != session || !c.current.record.Active()) {
		c.retireLocked()
	}
	if c.current == nil {
		// The upgrade happened earlier. Do not copy its headers into a
		// capture that started later on the same connection.
		c.open(session, nil, nil)
		if c.current == nil {
			return nil
		}
		c.current.send.Response(http.StatusSwitchingProtocols, nil)
		c.current.record.ClientStart(nil, http.StatusSwitchingProtocols)
		c.arm(c.current)
	}
	c.current.pending++
	return c.current
}

func (c *realtimeCapture) release(seg *realtimeSegment, n int64, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	seg.pending--
	seg.bytes += n
	if err != nil && seg.err == nil {
		seg.err = err
	}
	if c.current != seg {
		if seg.pending == 0 {
			seg.finish(http.StatusSwitchingProtocols)
		}
	} else if seg.bytes >= realtimeCaptureBytes && seg.err == nil {
		c.retireLocked()
	}
}

func (c *realtimeCapture) retireLocked() {
	seg := c.current
	c.current = nil
	seg.timer.Stop()
	// At most one in-flight message per relay direction can still own
	// this segment. Each completes against the record it started with.
	if seg.pending == 0 {
		seg.finish(http.StatusSwitchingProtocols)
	}
}

func (c *realtimeCapture) close(err error) {
	if c == nil || c.store == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if seg := c.current; seg != nil {
		// Closing a socket to interrupt the other worker can produce a
		// secondary write error. Preserve the relay's first cancellation cause.
		if err != nil {
			seg.err = err
			if websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway, websocket.CloseNoStatusReceived) {
				seg.err = nil
			}
		}
		c.retireLocked()
	}
}

func (seg *realtimeSegment) finish(status int) {
	seg.send.Finish(seg.err)
	seg.dispatch.End(seg.err)
	if errors.Is(seg.err, context.Canceled) || status == 499 {
		seg.record.Finish(status, "cancelled")
		return
	}
	if seg.err != nil {
		seg.record.Terminal("failed")
	}
	seg.record.Finish(status, "")
}
