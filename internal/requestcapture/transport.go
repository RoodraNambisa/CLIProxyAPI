package requestcapture

import (
	"bytes"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
)

// TrackHTTP returns the original client unless this particular inference has
// an observer. logical is supplied only for content encoded by the caller.
func TrackHTTP(client *http.Client, req *http.Request, logical []byte) *http.Client {
	if client == nil || req == nil {
		return client
	}
	d := attemptFrom(req.Context())
	if d == nil || !d.r.live() {
		return client
	}
	copyClient := *client
	base := client.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	copyClient.Transport = &observerTransport{base: base, logical: logical}
	return &copyClient
}

type observerTransport struct {
	// TrackHTTP scopes this transport to one Client.Do and its redirects.
	mu             sync.Mutex
	original, wire *http.Request
	base           http.RoundTripper
	logical        []byte
}

func (t *observerTransport) CancelRequest(req *http.Request) {
	if c, ok := t.base.(interface{ CancelRequest(*http.Request) }); ok {
		t.mu.Lock()
		if t.original == req && t.wire != nil {
			req = t.wire
		}
		t.mu.Unlock()
		c.CancelRequest(req)
	}
}

func (t *observerTransport) CloseIdleConnections() {
	if c, ok := t.base.(interface{ CloseIdleConnections() }); ok {
		c.CloseIdleConnections()
	}
}

func (t *observerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	t.mu.Lock()
	logical := t.logical
	t.logical = nil
	t.mu.Unlock()
	if req.Method != http.MethodPost && req.Method != http.MethodPut || req.URL == nil || excluded(req.URL.Path) {
		return t.base.RoundTrip(req)
	}
	w := OpenSend(req.Context(), "HTTP", req.Header, logical)
	if w == nil {
		return t.base.RoundTrip(req)
	}
	if w.input != nil && logical == nil {
		if req.Body == nil || req.Body == http.NoBody {
			w.requestEnd(true)
		} else if v := req.Header.Get("Content-Encoding"); v != "" && !strings.EqualFold(v, "identity") {
			w.requestEnd(false)
		} else {
			// The transport may close the original asynchronously. Keep GetBody,
			// cancellation, transport pooling and the original closer intact.
			original := req
			req = req.WithContext(req.Context())
			req.Body = &observedBody{ReadCloser: req.Body, w: w, input: true, expected: req.ContentLength}
			if _, ok := t.base.(interface{ CancelRequest(*http.Request) }); ok {
				t.mu.Lock()
				t.original, t.wire = original, req
				t.mu.Unlock()
			}
		}
	}
	logical = nil
	res, err := t.base.RoundTrip(req)
	if err != nil || res == nil {
		w.Finish(err)
		return res, err
	}
	w.Response(res.StatusCode, res.Header)
	if res.Body == nil || res.Body == http.NoBody || res.StatusCode == http.StatusSwitchingProtocols {
		w.Finish(nil)
	} else {
		res.Body = &observedBody{ReadCloser: res.Body, w: w, expected: res.ContentLength}
	}
	return res, nil
}

func excluded(path string) bool {
	path = strings.ToLower(path)
	for _, x := range []string{"/oauth", "/token", "/login", "/auth/", "/client_secrets", "/refresh", "/management/", "/credentials", "/session/refresh", "/upload", "/files/"} {
		if strings.Contains(path, x) {
			return true
		}
	}
	return false
}

type observedBody struct {
	io.ReadCloser
	w        *Send
	input    bool
	expected int64
	seen     atomic.Int64
	finished atomic.Bool
}

func (b *observedBody) Read(buf []byte) (int, error) {
	n, err := b.ReadCloser.Read(buf)
	if n > 0 {
		if b.input {
			b.w.requestChunk(buf[:n], b.expected)
		} else {
			b.w.Write(buf[:n])
		}
		seen := b.seen.Add(int64(n))
		// A transport may consume a fixed-length body with ReadFull, returning
		// headers and closing the request body asynchronously after the response.
		if b.input && err == nil && b.expected > 0 && seen == b.expected {
			b.end(nil)
		}
	}
	if err != nil {
		b.end(err)
	}
	return n, err
}

func (b *observedBody) Close() error {
	err := b.ReadCloser.Close()
	b.end(err)
	return err
}

func (b *observedBody) end(err error) {
	if b.finished.Swap(true) {
		return
	}
	complete := err == io.EOF && (b.expected <= 0 || b.seen.Load() == b.expected) || err == nil && b.expected > 0 && b.seen.Load() == b.expected
	if b.input {
		b.w.requestEnd(complete)
		return
	}
	if !complete && b.w.output != nil {
		r := b.w.r
		r.mu.Lock()
		p := b.w.output
		if !r.closed.Load() && !p.done && !(p.info.ContentType == "text/event-stream" && p.terminal != "" && len(bytes.TrimSpace(p.raw)) == 0) {
			p.omit("incomplete")
			b.w.ex.terminal = "incomplete"
		}
		r.mu.Unlock()
	}
	b.w.Finish(err)
}
