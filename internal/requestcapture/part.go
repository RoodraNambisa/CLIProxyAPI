package requestcapture

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/logpreview"
	"github.com/tidwall/gjson"
)

var wsSeparator = []byte{'\n'}

type block struct {
	offset int64
	data   []byte
}

type packet struct {
	next   *packet
	raw    []byte
	at     int64
	charge int64
}

type part struct {
	terminal                   string
	pendingBytes, pendingCount int64
	revoked                    bool
	r                          *Record
	info                       Part
	blocks                     []block
	raw                        []byte
	head, tail                 *packet
	queued, done, halted       bool
	// Newline state belongs to this direction, including split CRLF pairs.
	lastCR, blank, hasLine bool
}

func (r *Record) addPart(kind string, send int, media string) *part {
	if !r.s.wants(kind) {
		return nil
	}
	if len(r.parts) >= 4*(maxAttempts+1) {
		r.gap("attempt_limit")
		return nil
	}
	if !r.reserve(640, true) {
		return nil
	}
	p := &part{r: r, info: Part{ID: strconv.Itoa(len(r.parts) + 1), Kind: kind, Send: send, ContentType: media}}
	r.parts = append(r.parts, p)
	return p
}

func (r *Record) headers(root string, send int, h http.Header) {
	if h == nil {
		return
	}
	p := r.addPart(root+".headers", send, "application/json")
	if p == nil {
		return
	}
	p.done = true
	data, err := json.Marshal(logpreview.Headers(h))
	if err != nil {
		p.omit("invalid_headers")
		return
	}
	p.info.Observed = int64(len(data))
	if !r.allowance(len(data)) {
		p.omit("record_limit")
		return
	}
	p.store(data)
}

func (r *Record) newPart(root string, send int, typ string) *part {
	if !r.s.wants(root + ".body") {
		return nil
	}
	// Do not retain arbitrary MIME parameters, boundaries or untrusted strings.
	media, _, _ := strings.Cut(typ, ";")
	if len(media) > 96 {
		media = "application/octet-stream"
	}
	media = strings.ToLower(strings.TrimSpace(media))
	switch media {
	case "application/json", "application/websocket", "text/json", "text/plain", "text/event-stream", "application/x-www-form-urlencoded", "":
	default:
		switch {
		case strings.HasPrefix(media, "application/") && strings.HasSuffix(media, "+json"):
			media = "application/json"
		case strings.HasPrefix(media, "multipart/"):
			media = "multipart/form-data"
		default:
			media = "application/octet-stream"
		}
	}
	p := r.addPart(root+".body", send, strings.Clone(media))
	if p != nil {
		if r.released && p.requestBody() {
			p.omit("released")
			return p
		}
		switch media {
		case "application/octet-stream", "multipart/form-data":
			p.omit("binary")
		case "text/event-stream":
			if !r.s.events {
				p.omit("events_disabled")
			}
		}
	}
	return p
}

func (p *part) omit(reason string) {
	if p == nil {
		return
	}
	p.halted = true
	if len(p.info.Reason) == 0 {
		p.info.Reason = reason
	}
	p.info.Truncated = true
	p.r.gap(reason)
	p.dropRaw()
}

func packetCost(size int) int64 {
	if size == 0 {
		return 0
	}
	// Reserve detached input and output before acquiring bytes from the caller.
	return int64(2*size) + 384
}

func (p *part) dropRaw() {
	p.r.free(packetCost(cap(p.raw)))
	p.raw = nil
}

// Reserve the exact document size before copying the first chunk. Otherwise
// a 16 MiB + 1 byte upload can keep a 32 MiB backing array after redaction.
func (p *part) prepareDocument(n int64) {
	if n <= 0 || cap(p.raw) != 0 {
		return
	}
	if n > maxDocument {
		p.omit("too_large")
		return
	}
	if limit := int64(p.r.s.limits.RecordKiB) << 10; limit > 0 && n > limit-p.r.content {
		p.omit("record_limit")
		return
	}
	if !p.r.reserve(packetCost(int(n)), false) {
		p.omit("memory_limit")
		return
	}
	p.raw = make([]byte, 0, int(n))
}

func (p *part) appendRaw(b []byte) bool {
	if len(b) == 0 {
		return true
	}
	if len(b) > maxDocument-len(p.raw) {
		p.omit("too_large")
		return false
	}
	if !p.r.allowance(len(b)) {
		p.omit("record_limit")
		return false
	}
	if len(b) > cap(p.raw)-len(p.raw) {
		size := max(len(p.raw)+len(b), min(maxDocument, 2*cap(p.raw)))
		if p.info.ContentType == "application/websocket" {
			size++
		}
		if !p.r.reserve(packetCost(size), false) {
			p.omit("memory_limit")
			return false
		}
		v := make([]byte, len(p.raw), size)
		copy(v, p.raw)
		p.dropRaw()
		p.raw = v
	}
	p.raw = append(p.raw, b...)
	return true
}

// While event storage is off, inspect only a small protocol envelope so
// an intentional close after [DONE] is distinguishable from truncation.
// The scratch prefix is never enqueued or included in a readable block.
func (p *part) appendEvent(b []byte) bool {
	if p.info.Reason != "events_disabled" {
		return p.appendRaw(b)
	}
	if len(b) == 0 {
		return true
	}
	const head = 512
	if p.raw == nil {
		if !p.r.reserve(packetCost(head), false) {
			return false
		}
		p.raw = make([]byte, 0, head)
	}
	p.raw = append(p.raw, b[:min(len(b), head-len(p.raw))]...)
	return true
}

func (p *part) write(data []byte) {
	if p == nil || p.done || len(data) == 0 {
		return
	}
	p.info.Observed += int64(len(data))
	if p.halted && p.info.Reason != "events_disabled" {
		return
	}
	switch p.info.ContentType {
	case "text/event-stream":
		p.sse(data)
	case "application/websocket":
		if p.appendRaw(data) {
			p.submit()
		}
	default:
		p.appendRaw(data)
	}
}

// sse handles incremental reads, CR, LF, CRLF, split UTF-8 and multiline data.
// A pending CR is resolved by the next byte, including at a read boundary.
func (p *part) sse(b []byte) {
	start := 0
	for i, c := range b {
		if p.lastCR {
			p.lastCR = false
			if p.blank {
				end := i
				if c == '\n' {
					end++
				}
				if !p.appendEvent(b[start:end]) || !p.submit() {
					return
				}
				start = end
				p.blank = false
			}
			if c == '\n' {
				continue
			}
		}
		if c != '\n' && c != '\r' {
			p.hasLine = true
			continue
		}
		p.blank = !p.hasLine
		p.hasLine = false
		if c == '\r' {
			p.lastCR = true
			continue
		}
		if p.blank {
			if !p.appendEvent(b[start:i+1]) || !p.submit() {
				return
			}
			p.blank = false
			start = i + 1
		}
	}
	p.appendEvent(b[start:])
}

func (p *part) finish() {
	if p == nil || p.done {
		return
	}
	p.done = true
	if p.info.Reason == "events_disabled" {
		if p.lastCR && p.blank {
			p.submit()
		}
		p.dropRaw()
		return
	}
	if p.halted || len(p.raw) == 0 {
		return
	}
	if p.info.ContentType == "text/event-stream" {
		if len(bytes.TrimSpace(p.raw)) == 0 {
			p.dropRaw()
			return
		}
		if !p.lastCR || !p.blank {
			p.omit("incomplete")
			if p.terminal == "" {
				p.terminal = "incomplete"
			}
			return
		}
	}
	p.submit()
}

func (p *part) submit() bool {
	if len(p.raw) == 0 {
		return true
	}
	if p.info.ContentType == "text/event-stream" {
		if len(bytes.TrimSpace(p.raw)) == 0 {
			p.dropRaw()
			return true
		}
		if state := streamTerminal(p.raw); state != "" {
			p.terminal = state
		}
		if p.info.Reason == "events_disabled" {
			clear(p.raw)
			p.raw = p.raw[:0]
			return true
		}
	}
	cost := packetCost(cap(p.raw))
	// A stalled long stream must leave queue space for unrelated requests.
	// A single complete document is admitted against the shared byte ceiling.
	if p.pendingCount >= maxQueuedPackets/4 || p.pendingCount > 0 && p.pendingBytes+cost > min(p.r.s.limit/4, 64<<20) || !p.r.s.enqueueBytes(cost) {
		p.omit("queue_full")
		return false
	}
	if !p.queued {
		select {
		case p.r.s.jobs <- p:
			p.queued = true
			p.info.Processing = true
		default:
			p.r.s.returnQueue(1, cost)
			p.omit("queue_full")
			return false
		}
	}
	p.pendingCount++
	p.pendingBytes += cost
	item := &packet{raw: p.raw, at: time.Since(p.r.info.Started).Milliseconds(), charge: packetCost(cap(p.raw))}
	p.raw = nil
	if p.tail != nil {
		p.tail.next = item
	} else {
		p.head = item
	}
	p.tail = item
	return true
}

func (p *part) store(clean []byte) bool {
	if len(clean) == 0 {
		return true
	}
	if !p.r.reserve(int64(cap(clean))+96, false) {
		p.omit("memory_limit")
		return false
	}
	p.appendClean(clean)
	return true
}

func (p *part) appendClean(clean []byte) {
	p.blocks = append(p.blocks, block{offset: p.info.Retained, data: clean})
	p.info.Retained += int64(len(clean))
	p.r.info.Bytes += int64(len(clean))
}

func (s *Session) process() {
	for {
		select {
		case <-s.done:
			return
		case p := <-s.jobs:
			p.process()
		}
	}
}

func (p *part) process() {
	r := p.r
	// Work is serialized per part. Never parse JSON or redact while holding
	// a record or session lock. Yield to other directions after short batches.
	for i := 0; ; i++ {
		r.mu.Lock()
		if r.dead {
			r.mu.Unlock()
			return
		}
		pkt := p.head
		if pkt == nil {
			p.queued = false
			p.info.Processing = false
			r.detachRelease()
			r.s.version.Add(1)
			r.mu.Unlock()
			return
		}
		if i == 32 {
			select {
			case r.s.jobs <- p:
				r.mu.Unlock()
				return
			default:
				i = 0
			}
		}
		p.head = pkt.next
		pkt.next = nil
		if p.head == nil {
			p.tail = nil
		}
		p.pendingCount--
		p.pendingBytes -= pkt.charge
		r.charge -= pkt.charge
		media := p.info.ContentType
		r.mu.Unlock()

		scratch := min(int64(12<<20), r.s.limit/8, max(int64(32<<10), 4*int64(len(pkt.raw))+(8<<10)))
		var clean []byte
		reason := "workspace_limit"
		if r.s.reserve(scratch, false) {
			clean, reason = logpreview.OwnedBodyBounded(pkt.raw, media, scratch)
			r.s.release(scratch)
		}
		var typ string
		if reason == "" && r.s.events && (media == "text/event-stream" || media == "application/websocket") {
			typ = eventName(clean)
		}
		retained := int64(cap(clean) + 96)
		length := len(clean)
		newline := media == "application/websocket" && length > 0
		if newline {
			retained += 97
			length++
		}
		extra := length - len(pkt.raw)
		pkt.raw = nil
		r.mu.Lock()
		r.s.returnQueue(1, pkt.charge)
		if r.dead || p.revoked || r.released && p.requestBody() {
			r.s.release(pkt.charge)
			r.mu.Unlock()
			return
		}
		if extra > 0 && !r.allowance(extra) {
			reason = "record_limit"
		}
		if retained > pkt.charge {
			reason = "memory_limit"
		}
		if reason != "" || length == 0 {
			r.s.release(pkt.charge)
			if reason != "" {
				p.missing(0, reason)
			}
		} else {
			// The clean blocks inherit part of the input reservation. Other
			// producers cannot claim this memory between redaction and publication.
			r.charge += retained
			r.s.release(pkt.charge - retained)
			start := p.info.Retained
			p.appendClean(clean)
			if newline {
				p.appendClean(wsSeparator)
			}
			if typ != "" {
				r.event(Event{Part: p.info.ID, Kind: p.info.Kind, Send: p.info.Send, At: pkt.at, Type: typ, Bytes: length, Offset: start})
			}
		}
		r.s.version.Add(1)
		r.mu.Unlock()
	}
}

// Only the protocol envelope can signal an intentional short read. A word
// in arbitrary model output is never terminal evidence.
func streamTerminal(b []byte) string {
	head := b[:min(len(b), 512)]
	if !bytes.Contains(head, []byte("[DONE]")) && !bytes.Contains(head, []byte("completed")) && !bytes.Contains(head, []byte("incomplete")) && !bytes.Contains(head, []byte("error")) && !bytes.Contains(head, []byte("failed")) && !bytes.Contains(head, []byte("message_stop")) && !bytes.Contains(head, []byte("response.done")) {
		return ""
	}
	for len(head) > 0 {
		line, rest, _ := bytes.Cut(head, []byte("\n"))
		head = rest
		line = bytes.TrimSpace(line)
		var typ string
		if v, ok := bytes.CutPrefix(line, []byte("event:")); ok {
			typ = string(bytes.TrimSpace(v))
		} else if v, ok := bytes.CutPrefix(line, []byte("data:")); ok {
			v = bytes.TrimSpace(v)
			if bytes.Equal(v, []byte("[DONE]")) {
				return "completed"
			}
			typ = gjson.GetBytes(v, "type").Str
		}
		switch typ {
		case "response.completed", "response.done", "message_stop":
			return "completed"
		case "response.incomplete":
			return "incomplete"
		case "response.failed", "response.error", "error":
			return "failed"
		}
	}
	return ""
}

func eventName(raw []byte) string {
	var name string
	for len(raw) != 0 {
		b, rest, _ := bytes.Cut(raw, []byte("\n"))
		raw = rest
		b = bytes.TrimSpace(b)
		if bytes.HasPrefix(b, []byte("event:")) && len(b) <= 128 {
			name = meta(strings.TrimSpace(string(b[6:])))
			continue
		}
		if bytes.HasPrefix(b, []byte("data:")) {
			b = bytes.TrimSpace(b[5:])
		}
		if bytes.Equal(b, []byte("[DONE]")) {
			return "done"
		}
		if len(b) > 0 && b[0] == '{' {
			if v := gjson.GetBytes(b[:min(len(b), 4096)], "type").String(); len(v) > 0 && len(v) < 96 {
				return meta(v)
			}
		}
		if len(b) > 0 && b[0] == ':' {
			return "heartbeat"
		}
	}
	if name != "" {
		return name
	}
	return "message"
}

func (r *Record) event(e Event) {
	r.seq++
	e.Seq = r.seq
	if len(r.events) < maxEvents {
		if r.reserve(448, false) {
			r.events = append(r.events, e)
		}
		return
	}
	// Keep early events and a ring of the most recent terminal events.
	const first = maxEvents / 4
	r.events[first+(r.seq-1-first)%(maxEvents-first)] = e
}
