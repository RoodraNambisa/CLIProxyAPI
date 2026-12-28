package live

import (
	"context"
	"errors"
	"io"
	"net/http"
	"slices"
	"sync"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

// Serialize the client's streaming frames with an authenticated hangup.
// A hangup never waits for a partial or stalled client message.
func (link *controlLink) NextWriter(kind int) (io.WriteCloser, error) {
	link.writer.Lock()
	w, err := link.conn.NextWriter(kind)
	if err != nil {
		link.writer.Unlock()
		return nil, err
	}
	return &controlWriter{WriteCloser: w, link: link}, nil
}

type controlWriter struct {
	io.WriteCloser
	link *controlLink
}

func (w *controlWriter) Close() error {
	defer w.link.writer.Unlock()
	return w.WriteCloser.Close()
}

// The call store enforces ownership and one client at a time. The monitor
// remains the sole reader of the upstream socket, even while a client joins.
type controlPeer struct {
	control  *autoControl
	ctx      context.Context
	conn     *websocket.Conn
	capture  *realtimeCapture
	ready    chan struct{}
	writes   sync.WaitGroup
	activity chan struct{}
}

// A reader cannot resume a frame on a different socket. Only commands
// that have not started writing can wait for reattachment.
func (p *controlPeer) NextWriter(kind int) (io.WriteCloser, error) {
	link := p.control.currentLink(p.ctx)
	if link == nil {
		return nil, errControlUnavailable
	}
	return link.NextWriter(kind)
}

func (a *autoControl) currentLink(ctx context.Context) *controlLink {
	for ctx.Err() == nil && a.ctx.Err() == nil {
		a.mu.Lock()
		wait, link := a.recovering, a.link
		a.mu.Unlock()
		if wait == nil {
			return link
		}
		select {
		case <-wait:
		case <-ctx.Done():
			return nil
		case <-a.ctx.Done():
			return nil
		}
	}
	return nil
}

func (a *autoControl) serve(c *gin.Context, r *liveRequest, ctx context.Context, call *liveCall) bool {
	if link := a.currentLink(ctx); link != nil {
		a.join(c, r, ctx, call, link)
		return true
	}
	if !call.usage.upstreamClosed() && a.ctx.Err() == nil && ctx.Err() == nil {
		// Automatic recovery stopped. A new manual join can still be attempted.
		return false
	}
	r.fail(c, nil, nil, http.StatusServiceUnavailable, "Realtime control connection ended", "server_error", "realtime_sideband_unavailable", nil, nil)
	return true
}

func (a *autoControl) join(c *gin.Context, r *liveRequest, ctx context.Context, call *liveCall, link *controlLink) {
	if err := r.commitWith(func() error { return context.Cause(a.ctx) }); err != nil {
		r.fail(c, err, nil, http.StatusServiceUnavailable, "Realtime setup is unavailable", "server_error", "realtime_setup_unavailable", nil, nil)
		return
	}
	headers := make(http.Header)
	if slices.Contains(websocket.Subprotocols(c.Request), "realtime") {
		headers.Set("Sec-WebSocket-Protocol", "realtime")
	}
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	conn, err := upgrader.Upgrade(c.Writer, c.Request, headers)
	if err != nil {
		return
	}
	defer closeRealtimeSocket(conn)
	r.capture.handshake(nil, nil, nil)
	r.capture.upgraded(headers)
	peer := &controlPeer{conn: conn, control: a, ctx: ctx, capture: &r.capture, ready: make(chan struct{})}
	if r.keepalive > 0 {
		peer.activity = make(chan struct{}, 1)
	}
	a.mu.Lock()
	if a.link != link || a.peer != nil || a.ending || a.ctx.Err() != nil {
		a.mu.Unlock()
		r.capture.close(errControlUnavailable)
		return
	}
	a.peer = peer
	a.mu.Unlock()

	call.usage.clientJoined()
	relay, cancel := context.WithCancelCause(ctx)
	stop := context.AfterFunc(relay, func() { closeRealtimeSocket(conn) })
	defer stop()
	if r.keepalive > 0 {
		go websocketHeartbeat(relay, cancel, conn, peer.activity, r.keepalive)
	}
	if len(a.greeting) > 0 {
		err = conn.WriteMessage(websocket.TextMessage, a.greeting)
	}
	close(peer.ready)
	if err == nil && call.project != nil {
		err = readProjectCommands(conn, func(data []byte) error {
			link := a.currentLink(relay)
			if link == nil {
				return errControlUnavailable
			}
			link.writer.Lock()
			defer link.writer.Unlock()
			return link.conn.WriteMessage(websocket.TextMessage, data)
		}, call.project.allows)
	} else if err == nil {
		err = copyWebsocket(peer, conn, nil, cancel, &r.capture, true)
	}
	cancel(err)
	closeRealtimeSocket(conn)
	a.mu.Lock()
	a.peer = nil
	a.mu.Unlock()
	// No writer can now acquire this client. Wait only for a frame already
	// being delivered before releasing its diagnostic capture.
	peer.writes.Wait()
	r.capture.close(err)
}

func (p *controlPeer) forward(kind int, reader io.Reader, buf []byte) {
	<-p.ready
	w, err := p.conn.NextWriter(kind)
	if err != nil {
		closeRealtimeSocket(p.conn)
		return
	}
	seg := p.capture.acquire()
	var frame *realtimeFrame
	if seg != nil {
		frame = seg.observe(reader, kind, false)
		reader = frame
	}
	var out io.Writer = w
	if p.activity != nil {
		out = websocketActivityWriter{Writer: w, activity: p.activity}
	}
	_, copyErr := io.CopyBuffer(out, reader, buf)
	closeErr := w.Close()
	if frame != nil {
		frame.complete(seg, false, copyErr, closeErr)
		p.capture.release(seg, frame.size, errors.Join(copyErr, closeErr))
	}
	if copyErr != nil || closeErr != nil {
		closeRealtimeSocket(p.conn)
	}
}
