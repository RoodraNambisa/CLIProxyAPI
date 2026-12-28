package helps

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptrace"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// DoUpstreamHTTPRequest observes transport dispatch without replacing clients,
// transports, TLS profiles, proxy behavior, or timeout settings. An HTTP response
// also supplies evidence for custom transports that do not implement httptrace.
func DoUpstreamHTTPRequest(client *http.Client, req *http.Request) (response *http.Response, err error) {
	return doUpstreamHTTPRequest(client, req, nil, nil)
}

// DoUpstreamHTTPRequest reuses the dispatch trace to distinguish a completed
// write from a dial attempt, including when the server never sends headers.
func (r *UsageReporter) DoUpstreamHTTPRequest(client *http.Client, req *http.Request) (*http.Response, error) {
	return doUpstreamHTTPRequest(client, req, nil, r)
}

func doUpstreamHTTPRequest(client *http.Client, req *http.Request, logical []byte, r *UsageReporter) (response *http.Response, err error) {
	client = requestcapture.TrackHTTP(client, req, logical)
	logical = nil
	defer func() {
		if req != nil && response != nil {
			response.Body = executor.GuardImageResponseBody(req.Context(), response.Body)
		}
	}()
	trackSend := r.HasPersistentControls()
	if req == nil || !trackSend && !executor.TracksUpstreamAttempt(req.Context()) {
		return client.Do(req)
	}
	ctx := req.Context()
	executor.SetUpstreamTarget(ctx, req.URL)
	mark := func() { executor.MarkUpstreamAttempt(ctx) }
	trace := &httptrace.ClientTrace{
		DNSStart:     func(httptrace.DNSStartInfo) { mark() },
		ConnectStart: func(string, string) { mark() },
		GotConn:      func(httptrace.GotConnInfo) { mark() },
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			mark()
			if trackSend && info.Err == nil {
				r.mu.Lock()
				r.persistent.Sent = true
				r.mu.Unlock()
			}
		},
	}
	response, err = client.Do(req.WithContext(httptrace.WithClientTrace(ctx, trace)))
	if response != nil {
		if response.Request != nil && response.Request.URL != nil && response.Request.URL != req.URL {
			executor.SetUpstreamTarget(ctx, response.Request.URL)
		}
		executor.MarkHTTPResponse(ctx, response)
		mark()
	}
	return response, err
}

func ObserveUpstreamWebsocketWrite(ctx context.Context, err error) error {
	var networkError net.Error
	if err == nil || errors.As(err, &networkError) {
		executor.MarkUpstreamAttempt(ctx)
	}
	return err
}

func ObserveUpstreamWebsocketDial(ctx context.Context, response *http.Response, err error) {
	if err == nil {
		return
	}
	var networkError net.Error
	if response != nil || errors.As(err, &networkError) {
		executor.MarkUpstreamAttempt(ctx)
	}
}
