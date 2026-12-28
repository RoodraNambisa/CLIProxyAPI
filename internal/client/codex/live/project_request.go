package live

import (
	"context"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// MediaRoute makes a billable channel a deliberate caller choice on shared
// paths. A malformed selection must never fall through to a different provider.
// An endpoint without a legacy handler belongs exclusively to project media.
func MediaRoute(project, legacy gin.HandlerFunc) gin.HandlerFunc {
	return func(c *gin.Context) {
		q, err := url.ParseQuery(c.Request.URL.RawQuery)
		selectors := append(c.Request.Header.Values("X-CPA-Media-Channel"), q["cpa_channel"]...)
		if err != nil || len(selectors) > 1 || len(selectors) == 1 && selectors[0] != "project" {
			writeRealtimeError(c, 400, "Expected one project channel selector", "invalid_request_error", "invalid_media_channel")
			return
		}
		if legacy != nil && len(selectors) == 0 {
			legacy(c)
			return
		}
		// The local selector is never part of the wire protocol.
		if q.Has("cpa_channel") {
			q.Del("cpa_channel")
			c.Request.URL.RawQuery = q.Encode()
		}
		project(c)
	}
}

type projectRequest struct {
	*handlerRuntime
	handler   *Handler
	admission *liveAdmission
	owner     callOwner
	ctx       context.Context
	finish    func()
}

func (h *Handler) projectRequest(c *gin.Context, feature projectFeature) *projectRequest {
	runtime, admission, owner := h.beginProject(c, feature)
	if admission == nil {
		return nil
	}
	ctx, finish := runtime.base.GetContextWithCancel(h, c, admission.ctx)
	return &projectRequest{handlerRuntime: runtime, handler: h, owner: owner, admission: admission, ctx: ctx, finish: func() { finish(); admission.close() }}
}
func (p *projectRequest) fail(c *gin.Context, status int, code, message string) {
	liveSessionError(c, p.ctx, status, code, message)
}
func (p *projectRequest) reject(c *gin.Context, f *projectFailure) {
	if f.retry != "" {
		c.Header("Retry-After", f.retry)
	}
	p.fail(c, f.status, f.code, f.message)
}

func (p *projectRequest) acquire(c *gin.Context, request auth.ProjectMediaRequest) *auth.CodexLiveLease {
	lease, fail := p.handler.acquireProjectMedia(c, p.ctx, request)
	if fail != nil {
		p.reject(c, fail)
		return nil
	}
	return lease
}

func (p *projectRequest) readJSON(c *gin.Context) []byte {
	if kind, _, err := mime.ParseMediaType(c.ContentType()); err != nil || kind != "application/json" {
		p.fail(c, 415, "invalid_media_content", "Expected application/json")
		return nil
	}
	data, err := readLiveEnvelope(c.Request.Body)
	if errors.Is(err, errLiveTooLarge) {
		p.fail(c, 413, "invalid_media_request", "Request is too large")
		return nil
	}
	if err != nil || liveFields(data) == nil {
		p.fail(c, 400, "invalid_media_request", "Expected a JSON object without duplicate fields")
		return nil
	}
	return data
}

type projectHTTP struct {
	method, path, contentType, accept string
	body                              io.Reader
	length                            int64
	// Only an ephemeral token just minted on the same project may be used
	// instead of the selected project key for a translation SDP exchange.
	temporary string
	timeout   time.Duration
}

func (p *projectRequest) send(c *gin.Context, lease *auth.CodexLiveLease, s projectHTTP) (*http.Response, func()) {
	selected := lease.CloneAuth()
	target, ok := projectURL(selected.Attributes["base_url"], s.path)
	if !ok {
		p.fail(c, 503, "invalid_media_provider", "Invalid project base URL")
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(p.ctx, s.timeout)
	stop := context.AfterFunc(lease.Context(), cancel)
	done := func() { stop(); cancel() }
	req, err := http.NewRequestWithContext(ctx, s.method, target, s.body)
	if err != nil || lease.PrepareHttpRequest(req) != nil {
		done()
		p.fail(c, 503, "invalid_media_provider", "Project request could not be prepared")
		return nil, nil
	}
	// Neither caller-controlled headers nor redirects carry project authority.
	req.GetBody = nil
	if s.length > 0 {
		req.ContentLength = s.length
	}
	if s.contentType != "" {
		req.Header.Set("Content-Type", s.contentType)
	} else {
		req.Header.Del("Content-Type")
	}
	req.Header.Set("Accept", s.accept)
	req.Header.Del("Content-Encoding")
	req.Header.Del("Accept-Encoding")
	if s.temporary != "" {
		req.Header.Set("Authorization", "Bearer "+s.temporary)
	}
	if id := safetyIdentifier(c); id != "" && req.Header.Get("OpenAI-Safety-Identifier") == "" {
		req.Header.Set("OpenAI-Safety-Identifier", id)
	}
	started := time.Now()
	resp, status := p.handler.dispatchProjectHTTP(req, p.mediaProxyURL, lease, selected)
	if resp == nil {
		done()
		p.fail(c, status, "project_upstream_error", "Project media request failed")
		return nil, nil
	}
	closeResponse := func() { done(); _ = resp.Body.Close() }
	if status < 200 || status >= 300 {
		closeResponse()
		if strings.HasSuffix(s.path, "/calls") {
			p.handler.rejectedSession(p.ctx, lease, target, true, status, started)
		}
		if status < 400 || status > 599 {
			status = http.StatusBadGateway
		}
		p.fail(c, status, "project_upstream_error", "Project media request was rejected")
		return nil, nil
	}
	return resp, closeResponse
}

func (h *Handler) dispatchProjectHTTP(req *http.Request, proxy string, lease *auth.CodexLiveLease, selected *auth.Auth) (*http.Response, int) {
	cfg := &config.Config{SDKConfig: config.SDKConfig{ProxyURL: proxy}}
	client := helps.NewProxyAwareHTTPClient(lease.Context(), cfg, selected, 0)
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	if req.Context().Err() != nil || lease.CommitUpstream() != nil {
		return nil, http.StatusServiceUnavailable
	}
	resp, err := client.Do(req)
	if err != nil {
		if req.Context().Err() == nil {
			_ = h.manager.ReportProxyFailure(req.Context(), selected, err)
		}
		return nil, http.StatusBadGateway
	}
	return resp, resp.StatusCode
}

func safetyIdentifier(c *gin.Context) string {
	id := c.GetHeader("OpenAI-Safety-Identifier")
	if len(id) > 128 || strings.IndexFunc(id, func(r rune) bool { return r < 33 || r > 126 }) >= 0 {
		return ""
	}
	return id
}
