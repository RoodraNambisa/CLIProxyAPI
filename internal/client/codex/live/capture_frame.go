package live

import (
	"bytes"
	"io"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
	"github.com/tidwall/gjson"
)

// A WS event must reach the redactor as a complete message. The reader
// delegates each read exactly once and never changes the relay's buffer.
type realtimeFrame struct {
	source   io.Reader
	capture  *requestcapture.Record
	release  func()
	metadata bool
	body     []byte
	size     int64
	gap      string
}

func (seg *realtimeSegment) observe(reader io.Reader, kind int, toUpstream bool) *realtimeFrame {
	frame := &realtimeFrame{source: reader, capture: seg.record}
	if kind != websocket.TextMessage {
		frame.gap = "binary"
	} else if selection := seg.record; selection != nil {
		in, out := requestcapture.UpstreamResponse, requestcapture.ClientResponse
		if toUpstream {
			in, out = requestcapture.ClientRequest, requestcapture.UpstreamRequest
		}
		if !selection.WantsBody(in) && !selection.WantsBody(out) {
			frame.gap = "not_selected"
			frame.metadata = !toUpstream
		}
	}
	return frame
}

func (f *realtimeFrame) discard() {
	if f.release != nil {
		f.release()
		f.release = nil
	}
	f.body = nil
}

func (f *realtimeFrame) Read(p []byte) (int, error) {
	n, err := f.source.Read(p)
	f.size += int64(n)
	if n == 0 || f.gap != "" && !f.metadata {
		return n, err
	}
	b := p[:n]
	maximum := realtimeCaptureMessage
	if f.metadata {
		// Only the upstream protocol envelope is needed for outcome filters.
		maximum = 2048
		b = b[:min(len(b), maximum-len(f.body))]
	} else if f.size > realtimeCaptureMessage {
		f.gap = "too_large"
		f.discard()
		return n, err
	}
	size := len(f.body) + len(b)
	if cap(f.body) < size {
		next, release := f.capture.FrameBuffer(min(maximum, max(256, size, 2*cap(f.body))))
		if release == nil {
			f.discard()
			f.metadata = false
			f.gap = "memory_limit"
			return n, err
		}
		next = append(next, f.body...)
		f.discard()
		f.body, f.release = next, release
	}
	f.body = append(f.body, b...)
	return n, err
}

func (seg *realtimeSegment) observeOutcome(raw []byte) {
	if len(raw) == 0 {
		return
	}
	var state string
	switch gjson.GetBytes(raw, "type").Str {
	case "error", "response.failed", "response.error":
		state = "failed"
	case "response.incomplete":
		state = "incomplete"
	case "response.done":
		switch status := gjson.GetBytes(raw, "response.status").Str; status {
		case "failed", "incomplete", "cancelled":
			state = status
		}
	}
	if state != "" {
		seg.send.Terminal(state)
		seg.record.Terminal(state)
	}
}

func (f *realtimeFrame) complete(seg *realtimeSegment, toUpstream bool, copyErr, closeErr error) {
	defer f.discard()
	if !toUpstream && copyErr == nil {
		seg.observeOutcome(f.body)
	}
	if copyErr != nil {
		f.gap = "incomplete"
	} else if f.gap == "" && (bytes.Contains(f.body, []byte("audio.delta")) || bytes.Contains(f.body, []byte("audio_buffer.append"))) {
		f.gap = "audio"
	}
	// A failed final flush cannot undo a complete source read. Only the
	// destination side requires both a successful copy and a successful close.
	n := int(f.size)
	if toUpstream {
		if f.gap != "" {
			seg.record.ClientRequestGap(n, f.gap)
		} else {
			seg.record.ClientRequestWrite(f.body)
		}
		if closeErr != nil && copyErr == nil {
			f.gap = "short_write"
		}
		seg.request(f.body, n, f.gap)
		return
	}
	if f.gap == "" {
		seg.send.Write(f.body)
	} else {
		seg.send.ResponseGap(n, f.gap)
	}
	if copyErr != nil || closeErr != nil {
		seg.record.ClientShortWrite()
	} else if f.gap == "" {
		seg.record.ClientWrite(f.body)
	} else {
		seg.record.ClientWriteGap(n, f.gap)
	}
}

func (seg *realtimeSegment) request(data []byte, n int, reason string) {
	if reason == "" {
		seg.send.RequestWrite(data)
	} else {
		seg.send.RequestGap(n, reason)
	}
}

// The generated session update belongs solely to the provider direction.
func (seg *realtimeSegment) initialUpdate(update []byte, err error) {
	seg.bytes += int64(len(update))
	seg.err = err
	reason := ""
	if err != nil {
		reason = "short_write"
	} else if len(update) > realtimeCaptureMessage {
		reason = "too_large"
	}
	seg.request(update, len(update), reason)
}
