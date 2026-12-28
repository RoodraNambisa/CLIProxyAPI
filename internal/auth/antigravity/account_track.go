package antigravity

import (
	"net/http"
	"strings"
)

const accountTrackHeader = "X-Aicode-Account-Track"

// ClientForAccount scopes the account track to Cloud Code requests on a
// specific client. Neither the supplied transport nor the caller's headers
// are mutated. The request is checked again on each redirect.
func ClientForAccount(client *http.Client, metadata map[string]any) *http.Client {
	if client == nil {
		client = http.DefaultClient
	}
	track := accountTrack(metadata)
	if track == "" {
		return client
	}
	out := *client
	base := out.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	out.Transport = &accountTransport{base: base, track: track}
	return &out
}

type accountTransport struct {
	base  http.RoundTripper
	track string
}

func (t *accountTransport) CloseIdleConnections() {
	if closer, ok := t.base.(interface{ CloseIdleConnections() }); ok {
		closer.CloseIdleConnections()
	}
}

func (t *accountTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	set := allowsAccountTrack(r)
	var copyHeader bool
	for k := range r.Header {
		if strings.EqualFold(k, accountTrackHeader) {
			copyHeader = true
			break
		}
	}
	if !copyHeader && !set {
		return t.base.RoundTrip(r)
	}
	next := new(http.Request)
	*next = *r
	next.Header = r.Header.Clone()
	if next.Header == nil {
		next.Header = make(http.Header)
	}
	for k := range next.Header {
		if strings.EqualFold(k, accountTrackHeader) {
			delete(next.Header, k)
		}
	}
	if set {
		next.Header.Set(accountTrackHeader, t.track)
	}
	return t.base.RoundTrip(next)
}

func allowsAccountTrack(r *http.Request) bool {
	u := r.URL
	if u == nil || u.Scheme != "https" || u.User != nil || u.Opaque != "" || (u.Port() != "" && u.Port() != "443") || (r.Host != "" && !strings.EqualFold(r.Host, u.Host)) {
		return false
	}
	if !(strings.HasPrefix(u.EscapedPath(), "/v1internal:") || strings.HasPrefix(u.EscapedPath(), "/v1internal/")) {
		return false
	}
	host := strings.ToLower(u.Hostname())
	switch host {
	case "cloudcode-pa.googleapis.com", "cloudcode-pa.sandbox.googleapis.com":
		return true
	}
	for _, suffix := range [...]string{"-cloudcode-pa.googleapis.com", ".cloudcode-pa.googleapis.com", "-cloudcode-pa.sandbox.googleapis.com", ".cloudcode-pa.sandbox.googleapis.com"} {
		if strings.HasSuffix(host, suffix) && len(host) > len(suffix) {
			return true
		}
	}
	return false
}
