package executor

import (
	"bytes"
	"context"
	"net/http"
	"net/url"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/client/musecode"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
)

// Muse Code auxiliary requests use the origin of the configured API, without
// its /v1 prefix. Only fixed paths are accepted, including for SDK callers.
func (e *MetaExecutor) executeMuseCode(ctx context.Context, a *auth.Auth, req core.Request, opts core.Options) (core.Response, error) {
	method := musecode.Method(opts.Alt)
	if method == "" {
		return core.Response{}, statusErr{code: 404, msg: "unknown Muse Code operation"}
	}
	if len(req.Payload) > musecode.MaxBodySize {
		return core.Response{}, statusErr{code: 413, msg: musecode.ErrBodyTooLarge.Error()}
	}
	account, err := e.ensureAuth(ctx, a)
	if err != nil {
		return core.Response{}, err
	}
	base, _ := metaCreds(account)
	origin, errParse := url.Parse(base)
	if errParse != nil || origin.User != nil || (origin.Scheme != "http" && origin.Scheme != "https") || origin.Hostname() == "" {
		return core.Response{}, statusErr{code: 502, msg: "invalid Meta origin"}
	}
	target := url.URL{Scheme: origin.Scheme, Host: origin.Host, Path: opts.Alt, RawQuery: musecode.SanitizeQuery(opts.Query.Encode())}
	wire, err := http.NewRequestWithContext(ctx, method, target.String(), bytes.NewReader(req.Payload))
	if err != nil {
		return core.Response{}, err
	}
	wire.Header = musecode.RequestHeaders(opts.Headers)
	if errPrepare := e.PrepareRequest(wire, account); errPrepare != nil {
		return core.Response{}, errPrepare
	}
	helps.RecordAPIRequest(ctx, e.cfg, helps.UpstreamRequestLog{
		URL: target.String(), Method: method, Headers: musecode.RequestHeaders(wire.Header), Body: req.Payload,
		Provider: e.Identifier(), AuthID: account.ID, AuthLabel: account.Label,
	})
	resp, err := helps.MetaClient(ctx, e.cfg, account).Do(wire)
	if err != nil {
		helps.RecordAPIResponseError(ctx, e.cfg, err)
		return core.Response{}, err
	}
	defer func() {
		if errClose := resp.Body.Close(); errClose != nil {
			log.Debug("meta: auxiliary response close failed")
		}
	}()
	headers := make(http.Header)
	musecode.WriteResponseHeaders(headers, resp.Header)
	helps.RecordAPIResponseMetadata(ctx, e.cfg, resp.StatusCode, headers)
	payload, errRead := musecode.ReadLimitedBody(resp.Body)
	if errRead != nil {
		helps.RecordAPIResponseError(ctx, e.cfg, errRead)
		return core.Response{}, statusErr{code: 502, msg: "could not read Muse Code response"}
	}
	helps.AppendAPIResponseChunk(ctx, e.cfg, payload)
	if musecode.ShouldMarkCredentialFailure(resp.StatusCode) {
		if delay := musecode.ParseRetryAfterHeader(headers, time.Now()); delay != nil {
			return core.Response{}, statusErr{code: resp.StatusCode, msg: string(payload), retryAfter: delay}
		}
		return core.Response{}, wrapMetaUpstreamError(resp.StatusCode, payload)
	}
	return core.Response{Payload: payload, Headers: headers, StatusCode: resp.StatusCode}, nil
}
