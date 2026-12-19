package requestcapture

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	"github.com/tidwall/gjson"
)

type recordKey struct{}
type attemptKey struct{}
type imageCallKey struct{}
type imageCall struct {
	parallel bool
	started  atomic.Bool
}

// ImageCall separates independent contributions to one client response from
// actual retries inside each contribution. It has no effect on dispatch.
func ImageCall(ctx context.Context, parallel bool) context.Context {
	if !From(ctx).live() {
		return ctx
	}
	return context.WithValue(ctx, imageCallKey{}, &imageCall{parallel: parallel})
}

func WithRecord(ctx context.Context, r *Record) context.Context {
	if r == nil {
		return ctx
	}
	return context.WithValue(ctx, recordKey{}, r)
}

func From(ctx context.Context) *Record {
	if ctx == nil || activeStores.Load() == 0 {
		return nil
	}
	r, _ := ctx.Value(recordKey{}).(*Record)
	return r
}

func Inherit(ctx, request context.Context) context.Context {
	if r := From(request); r != nil && From(ctx) == nil {
		return WithRecord(ctx, r)
	}
	return ctx
}

// One scheduling attempt can issue multiple actual sends, for example after
// a compression rejection. A short-circuit can also produce no send at all.
type Dispatch struct {
	parallel                       bool
	r                              *Record
	first, last                    *exchange
	number                         int
	matched                        bool
	bound                          atomic.Bool
	eligible                       bool
	index, provider, routed, model string
}

type exchange struct {
	attempt  Attempt
	started  time.Time
	ended    bool
	first    bool
	terminal string
}

type Send struct {
	r             *Record
	ex            *exchange
	input, output *part
}

func (r *Record) addExchange(a Attempt) *exchange {
	if len(r.attempts) < maxAttempts {
		if !r.reserve(1536, true) {
			return nil
		}
		e := &exchange{attempt: a, started: time.Now()}
		r.attempts = append(r.attempts, e)
		return e
	}
	r.gap("attempt_limit")
	e := &exchange{attempt: a, started: time.Now()}
	r.attempts[maxAttempts-1] = e
	return e
}

func WithAttempt(ctx context.Context, index, provider, model string) (context.Context, *Dispatch) {
	r := From(ctx)
	if !r.live() {
		return ctx, nil
	}
	s := r.s
	routed := thinking.ParseSuffix(model).ModelName
	if len(routed) > 512 {
		routed = "[omitted]"
	}
	d := &Dispatch{r: r, eligible: s.creds.match(index), routed: strings.Clone(routed)}
	if d.eligible {
		d.index = meta(index)
		d.provider = meta(provider)
	}
	r.mu.Lock()
	if r.closed.Load() {
		r.mu.Unlock()
		return ctx, nil
	}
	if child, ok := ctx.Value(imageCallKey{}).(*imageCall); ok {
		d.parallel = child.parallel
		if !child.started.Swap(true) {
			r.imageCalls++
		}
	}
	r.info.Attempts++
	d.number = r.info.Attempts
	d.first = r.addExchange(Attempt{Number: d.number, Outcome: "pending"})
	d.last = d.first
	r.lastMatch = false
	r.info.AuthIndex = ""
	r.mu.Unlock()
	// A provider can still replace the selected alias before the first send.
	if len(s.models) == 0 || !d.eligible {
		d.resolve(routed)
	}
	s.version.Add(1)
	return context.WithValue(ctx, attemptKey{}, d), d
}

// ObserveModel uses the existing outbound envelope. An explicit filter may
// require an exact lookup beyond the small prefix. No request bytes escape.
func ObserveModel(ctx context.Context, body []byte) {
	if len(body) == 0 {
		return
	}
	d := attemptFrom(ctx)
	if d == nil || !d.eligible || !d.r.live() {
		return
	}
	if len(d.r.s.models) == 0 {
		body = body[:min(len(body), 64<<10)]
	}
	if v := gjson.GetBytes(body, "model"); v.Type == gjson.String && len(v.Str) > 0 && len(v.Str) <= 512 {
		d.resolve(v.Str)
	}
}

// Metadata-only adapters may never send a document, e.g. local rejection.
// Use their resolved route as a fallback, only after the adapter has run.
func (d *Dispatch) resolveFallback() {
	if !d.bound.Load() {
		d.resolve(d.routed)
	}
}

func (d *Dispatch) resolve(model string) {
	r := d.r
	s := r.s
	match := d.eligible && s.models.match(model)
	if match && s.late() {
		s.mu.Lock()
		match = !r.closed.Load() && s.matchLocked(r)
		s.mu.Unlock()
	}
	var name string
	if match {
		name = meta(model)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed.Load() {
		return
	}
	// Parallel image results can be delivered out of scheduling order.
	// A later match cannot vouch for other contributors to the same output.
	if d.parallel && !match {
		r.mixedResponse = true
	}
	d.matched = match
	d.model = name
	d.bound.Store(true)
	if d.first != nil && d.first.attempt.Send == 0 {
		a := &d.first.attempt
		a.Model = name
		if match {
			a.AuthIndex = d.index
			a.Provider = d.provider
		} else {
			a.AuthIndex = ""
			a.Provider = ""
		}
	}
	// A late callback on a retired attempt cannot take over the client output.
	if r.info.Attempts != d.number {
		return
	}
	r.lastMatch = match
	if match {
		r.info.AuthIndex = d.index
		if r.info.Model == "" {
			r.info.Model = name
		}
	} else {
		r.info.AuthIndex = ""
	}
}

// StreamFailed updates the original scheduling attempt after ExecuteStream
// has returned and a first-chunk or terminal failure becomes known.
func StreamFailed(ctx context.Context, err error) {
	if err != nil {
		attemptFrom(ctx).End(err)
	}
}

// WithoutHTTPAttempt keeps ordinary attempt metadata but excludes derived
// internal HTTP exchanges, such as sampled frames from an uploaded video.
func WithoutHTTPAttempt(ctx context.Context) context.Context {
	if attemptFrom(ctx) == nil {
		return ctx
	}
	return context.WithValue(ctx, attemptKey{}, (*Dispatch)(nil))
}

func attemptFrom(ctx context.Context) *Dispatch {
	if ctx == nil || activeStores.Load() == 0 {
		return nil
	}
	d, _ := ctx.Value(attemptKey{}).(*Dispatch)
	return d
}

func (d *Dispatch) End(err error) {
	if d == nil || !d.r.live() {
		return
	}
	d.resolveFallback()
	r := d.r
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed.Load() || d.last == nil {
		return
	}
	ex := d.last
	if err != nil {
		ex.failure(err)
	}
	if ex.attempt.Send == 0 || err != nil {
		ex.endLocked(time.Now(), "")
	}
	r.s.version.Add(1)
}

// Do not expose arbitrary error messages, URLs or response snippets in lists.
func (e *exchange) failure(err error) {
	if err == nil || errors.Is(err, io.EOF) {
		return
	}
	code := "upstream_error"
	var sc interface{ StatusCode() int }
	switch {
	case errors.Is(err, context.Canceled):
		code = "cancelled"
	case errors.Is(err, context.DeadlineExceeded):
		code = "timeout"
	case errors.Is(err, io.ErrUnexpectedEOF):
		code = "unexpected_eof"
	case errors.As(err, &sc):
		if n := sc.StatusCode(); n >= 400 && n <= 599 {
			code = "http_" + strconv.Itoa(n)
			if e.attempt.Status == 0 {
				e.attempt.Status = n
			}
		}
	}
	e.attempt.Code = code
	e.attempt.Error = code
	e.attempt.Outcome = "failed"
	if code == "cancelled" {
		e.attempt.Outcome = code
	}
}

func (e *exchange) endLocked(now time.Time, state string) {
	if e.ended {
		return
	}
	e.ended = true
	e.attempt.Duration = max(0, now.Sub(e.started).Milliseconds())
	switch {
	case e.attempt.Error != "":
	case state != "":
		e.attempt.Outcome = state
	case e.attempt.Status >= 400:
		e.attempt.Code = "http_" + strconv.Itoa(e.attempt.Status)
		e.attempt.Error = e.attempt.Code
		e.attempt.Outcome = "failed"
	case e.terminal != "":
		e.attempt.Outcome = e.terminal
	case e.attempt.Send == 0:
		e.attempt.Outcome = "local"
	case e.attempt.Status == 0:
		e.attempt.Outcome = "unknown"
	default:
		e.attempt.Outcome = "completed"
	}
}

func OpenSend(ctx context.Context, transport string, h http.Header, body []byte) *Send {
	return openSend(ctx, transport, h, body, false)
}

// Control frames on the same transport are not retries of the model request.
func OpenControl(ctx context.Context, body []byte) *Send { return openSend(ctx, "WS", nil, body, true) }

func openSend(ctx context.Context, transport string, h http.Header, body []byte, control bool) *Send {
	d := attemptFrom(ctx)
	if d == nil || !d.r.live() {
		return nil
	}
	d.resolveFallback()
	r := d.r
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed.Load() {
		return nil
	}
	r.info.Sends++
	if !control && d.first != nil && d.first.attempt.Send != 0 && !d.first.attempt.Control {
		r.resent = true
	}
	r.s.version.Add(1)
	if d.first == nil {
		return nil
	}
	e := d.first
	if control || e.attempt.Send != 0 {
		a := Attempt{Number: d.number, Model: d.model, Outcome: "pending"}
		if d.matched {
			a.AuthIndex = d.index
			a.Provider = d.provider
		}
		e = r.addExchange(a)
		if e == nil {
			return nil
		}
	}
	if control {
		e.attempt.Control = true
	} else {
		d.last = e
		r.primary = e
	}
	e.started = time.Now()
	e.attempt.Send = r.info.Sends
	e.attempt.Transport = transport
	w := &Send{r: r, ex: e}
	if !d.matched {
		return w
	}
	r.headers(UpstreamRequest, e.attempt.Send, h)
	media := h.Get("Content-Type")
	if transport == "WS" || transport == "Realtime" {
		media = "application/websocket"
	}
	w.input = r.newPart(UpstreamRequest, e.attempt.Send, media)
	if w.input != nil && body != nil {
		w.input.write(body)
		if transport != "Realtime" {
			w.input.finish()
		}
	}
	return w
}

func (w *Send) RequestWrite(b []byte) {
	w.requestChunk(b, 0)
}

func (w *Send) requestChunk(b []byte, length int64) {
	if w == nil || w.input == nil || !w.r.live() {
		return
	}
	w.r.mu.Lock()
	if !w.r.closed.Load() {
		p := w.input
		// Only the CPA-created outbound document has a known length here.
		// Wait for the first actual read. Do not preallocate for headers,
		// incoming client sizes, provider responses or streaming envelopes.
		if length > int64(len(b)) && len(b) > 0 && p.info.Observed == 0 && !p.halted && !p.done && p.info.ContentType != "text/event-stream" && p.info.ContentType != "application/websocket" {
			p.prepareDocument(length)
		}
		p.write(b)
	}
	w.r.mu.Unlock()
}

func (w *Send) requestEnd(complete bool) {
	if w == nil || w.input == nil || !w.r.live() {
		return
	}
	w.r.mu.Lock()
	if !w.r.closed.Load() && !w.input.done {
		if !complete {
			w.input.omit("incomplete")
		}
		w.input.finish()
	}
	w.r.mu.Unlock()
}

func (w *Send) Response(status int, h http.Header) {
	if w == nil || !w.r.live() {
		return
	}
	r := w.r
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed.Load() || w.ex.ended {
		return
	}
	a := &w.ex.attempt
	a.Status = status
	if a.Provider != "" || !r.s.late() {
		a.UpstreamID = meta(h.Get("X-Request-ID"))
		r.headers(UpstreamResponse, a.Send, h)
		media := h.Get("Content-Type")
		if a.Transport == "WS" || a.Transport == "Realtime" {
			media = "application/websocket"
		}
		if v := h.Get("Content-Encoding"); v != "" && !strings.EqualFold(v, "identity") {
			media = "application/octet-stream"
		}
		w.output = r.newPart(UpstreamResponse, a.Send, media)
	}
	r.s.version.Add(1)
}

func (w *Send) Write(b []byte) {
	if w == nil || !w.r.live() || len(b) == 0 {
		return
	}
	w.r.mu.Lock()
	defer w.r.mu.Unlock()
	if w.r.closed.Load() || w.ex.ended {
		return
	}
	if !w.ex.first {
		w.ex.first = true
		w.ex.attempt.FirstByte = time.Since(w.ex.started).Milliseconds()
	}
	if w.output != nil {
		w.output.write(b)
	}
}

func (w *Send) Terminal(state string) {
	if w == nil || !w.r.live() {
		return
	}
	w.r.mu.Lock()
	if !w.r.closed.Load() && w.ex.terminal != "failed" {
		w.ex.terminal = state
	}
	w.r.mu.Unlock()
}

func (w *Send) Finish(err error) {
	if w == nil || !w.r.live() {
		return
	}
	r := w.r
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed.Load() || w.ex.ended {
		return
	}
	if err != nil && err != io.EOF {
		w.ex.failure(err)
		if w.output != nil && !w.output.done {
			w.output.omit("incomplete")
		}
	}
	w.output.finish()
	if w.output != nil && w.ex.terminal == "" {
		w.ex.terminal = w.output.terminal
	}
	if w.ex.attempt.Transport == "Realtime" {
		w.input.finish()
	}
	w.ex.endLocked(time.Now(), "")
	r.s.version.Add(1)
}
