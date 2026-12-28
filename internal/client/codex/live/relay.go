package live

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	log "github.com/sirupsen/logrus"
)

// relayWebsockets streams message bodies with one data writer per connection.
// Control frames use gorilla's serialized WriteControl path, so they can pass
// between fragments without blocking a reader behind the opposite data stream.
// Cancellation closes the transport directly instead of waiting for a peer's
// close handshake; no post-connect network deadline is installed.
func relayWebsockets(ctx context.Context, downstream, upstream *websocket.Conn, keepalive time.Duration, captures ...*realtimeCapture) error {
	if downstream == nil || upstream == nil {
		return errors.New("realtime relay requires both connections")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithCancelCause(ctx)
	var closeOnce sync.Once
	closeConnections := func() {
		closeOnce.Do(func() {
			for _, conn := range []*websocket.Conn{downstream, upstream} {
				if errClose := conn.Close(); errClose != nil && !errors.Is(errClose, net.ErrClosed) {
					log.WithError(errClose).Debug("codex realtime: close relay connection")
				}
			}
		})
	}
	stop := context.AfterFunc(ctx, closeConnections)
	defer func() { cancel(nil); stop(); closeConnections() }()
	for _, conn := range []*websocket.Conn{downstream, upstream} {
		conn.SetPingHandler(func(data string) error {
			return conn.WriteControl(websocket.PongMessage, []byte(data), time.Time{})
		})
		conn.SetCloseHandler(func(code int, text string) error {
			return &websocket.CloseError{Code: code, Text: text}
		})
	}
	var activity chan struct{}
	if keepalive > 0 {
		activity = make(chan struct{}, 1)
	}
	var capture *realtimeCapture
	if len(captures) > 0 {
		capture = captures[0]
	}
	var workers sync.WaitGroup
	workers.Go(func() { cancel(copyWebsocket(upstream, downstream, nil, cancel, capture, true)) })
	workers.Go(func() { cancel(copyWebsocket(downstream, upstream, activity, cancel, capture, false)) })
	if keepalive > 0 {
		workers.Go(func() { websocketHeartbeat(ctx, cancel, downstream, activity, keepalive) })
	}
	workers.Wait()
	capture.close(context.Cause(ctx))
	return context.Cause(ctx)
}

func websocketHeartbeat(ctx context.Context, cancel context.CancelCauseFunc, downstream *websocket.Conn, activity <-chan struct{}, keepalive time.Duration) {
	timer := time.NewTimer(keepalive)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-activity:
			timer.Reset(keepalive)
		case <-timer.C:
			select {
			case <-activity:
				timer.Reset(keepalive)
				continue
			default:
			}
			if errPing := downstream.WriteControl(websocket.PingMessage, nil, time.Time{}); errPing != nil {
				cancel(errPing)
				return
			}
			timer.Reset(keepalive)
		}
	}
}

type websocketWriter interface {
	NextWriter(int) (io.WriteCloser, error)
}

func copyWebsocket(destination websocketWriter, source *websocket.Conn, activity chan<- struct{}, cancel context.CancelCauseFunc, capture *realtimeCapture, toUpstream bool) error {
	if toUpstream && capture != nil && capture.projectInput != nil {
		return readProjectCommands(source, func(data []byte) error {
			writer, err := destination.NextWriter(websocket.TextMessage)
			if err != nil {
				return err
			}
			if _, err = writer.Write(data); err != nil {
				return err
			}
			if err = writer.Close(); err == nil && capture.usage != nil && capture.usage.speech != nil {
				capture.usage.mu.Lock()
				capture.usage.speech.sent(data)
				capture.usage.mu.Unlock()
			}
			return err
		}, capture.projectInput)
	}
	var meter *sessionUsage
	if !toUpstream && capture != nil {
		meter = capture.usage
	}
	var translate *speechUsage
	if toUpstream && capture != nil && capture.usage != nil && capture.transcription == nil {
		translate = capture.usage.speech
	}
	var sample usageFrame
	var sent bytes.Buffer
	for {
		kind, reader, errRead := source.NextReader()
		if errRead != nil {
			return errRead
		}
		if toUpstream && capture != nil && capture.transcription != nil {
			checked, err := capture.transcription.check(kind, reader, capture.usage)
			if err != nil {
				_ = source.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.ClosePolicyViolation, "Invalid transcription session or model"), time.Now().Add(time.Second))
				return err
			}
			reader = checked
		}
		if toUpstream && capture != nil && capture.quicksilver != nil {
			converted, err := capture.quicksilver.adapt(kind, reader)
			if err != nil {
				return err
			}
			reader = converted
		}
		seg := capture.acquire()
		writer, errWriter := destination.NextWriter(kind)
		if errWriter != nil {
			if seg != nil {
				if !toUpstream {
					seg.record.ClientShortWrite()
				}
				capture.release(seg, 0, errWriter)
			}
			return errWriter
		}
		var output io.Writer = writer
		if translate != nil {
			sent.Reset()
			output = io.MultiWriter(writer, speechSample{&sent})
		}
		if activity != nil {
			output = websocketActivityWriter{Writer: writer, activity: activity}
		}
		var frame *realtimeFrame
		if seg != nil {
			frame = seg.observe(reader, kind, toUpstream)
			reader = frame
		}
		if meter != nil {
			sample.source = reader
			reader = &sample
		}
		_, errCopy := io.Copy(output, reader)
		if toUpstream && capture != nil && capture.transcription != nil {
			buf := &capture.transcription.frame
			clear(buf.Bytes())
			if buf.Cap() > mediaDataMessageMaxSize {
				*buf = bytes.Buffer{}
			}
		}
		if errCopy != nil {
			cancel(errCopy)
		}
		errClose := writer.Close()
		if translate != nil && errCopy == nil && errClose == nil {
			capture.usage.mu.Lock()
			translate.sent(sent.Bytes())
			capture.usage.mu.Unlock()
			clear(sent.Bytes())
		}
		if meter != nil && errCopy == nil {
			sample.complete(meter)
		}
		err := errors.Join(errCopy, errClose)
		if frame != nil {
			frame.complete(seg, toUpstream, errCopy, errClose)
			capture.release(seg, frame.size, err)
		}
		if err != nil {
			return err
		}
		if meter != nil && meter.project && meter.upstreamClosed() {
			return nil // The primary Live socket owns exactly one session.
		}
	}
}

type websocketActivityWriter struct {
	io.Writer
	activity chan<- struct{}
}

func (w websocketActivityWriter) Write(data []byte) (int, error) {
	n, err := w.Writer.Write(data)
	if n > 0 {
		select {
		case w.activity <- struct{}{}:
		default:
		}
	}
	return n, err
}
