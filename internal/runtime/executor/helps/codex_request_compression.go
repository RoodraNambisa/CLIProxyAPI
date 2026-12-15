package helps

import (
	"bufio"
	"bytes"
	"io"
	"net/http"
	"strings"
	"sync"

	"github.com/klauspost/compress/zstd"
	codexauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	coreexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
)

var codexRequestZstd struct {
	once    sync.Once
	encoder *zstd.Encoder
	err     error
}

// PrepareCodexRequestCompression runs after all body/header projection and logging.
// It never replays a request or changes a WebSocket frame.
func PrepareCodexRequestCompression(req *http.Request, body []byte, auth *coreauth.Auth, cfg *config.Config) bool {
	return prepareCodexRequest(req, body, auth, cfg) != nil
}

func prepareCodexRequest(req *http.Request, body []byte, auth *coreauth.Auth, cfg *config.Config) []byte {
	if cfg == nil || !strings.EqualFold(strings.TrimSpace(cfg.Codex.UpstreamRequestCompression), "zstd") ||
		auth == nil || codexUsesAPIKeyAuth(auth) || codexauth.IsAgentIdentityMetadata(auth.Metadata) ||
		!codexCompressionTarget(req) || len(body) < cfg.Codex.RequestCompressionThreshold() ||
		ResolveCodexUpstream(auth, cfg).Source != "official" ||
		(req.Header.Get("Content-Encoding") != "" && !strings.EqualFold(req.Header.Get("Content-Encoding"), "identity")) {
		return nil
	}
	codexRequestZstd.once.Do(func() {
		codexRequestZstd.encoder, codexRequestZstd.err = zstd.NewWriter(nil,
			zstd.WithEncoderLevel(zstd.EncoderLevelFromZstd(3)), zstd.WithEncoderConcurrency(1))
	})
	if codexRequestZstd.err != nil {
		log.WithError(codexRequestZstd.err).Warn("Codex request compression unavailable")
		return nil
	}
	encoded := codexRequestZstd.encoder.EncodeAll(body, nil)
	if len(encoded) >= len(body) {
		return nil
	}
	if req.Body != nil {
		if errClose := req.Body.Close(); errClose != nil {
			log.WithError(errClose).Debug("close uncompressed Codex request body")
		}
	}
	req.Body = coreexecutor.NewReleasableReadCloser(encoded, nil)
	// Preserve existing replay ownership. Native Codex bodies are non-replayable
	// and release their bytes at EOF rather than retaining them through the SSE.
	if req.GetBody != nil {
		req.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(encoded)), nil }
	}
	req.ContentLength = int64(len(encoded))
	if req.Header == nil {
		req.Header = make(http.Header)
	}
	req.Header.Del("Content-Length")
	req.Header.Del("Content-MD5")
	req.Header.Set("Content-Encoding", "zstd")
	log.WithFields(log.Fields{"original_bytes": len(body), "compressed_bytes": len(encoded)}).Debug("Codex HTTP request compressed")
	return encoded
}

func codexCompressionTarget(req *http.Request) bool {
	if req == nil || req.URL == nil || req.Method != http.MethodPost ||
		req.URL.Scheme != "https" || !strings.EqualFold(req.URL.Hostname(), "chatgpt.com") ||
		(req.URL.Port() != "" && req.URL.Port() != "443") || req.URL.User != nil ||
		(req.Host != "" && !strings.EqualFold(req.Host, req.URL.Host)) {
		return false
	}
	switch req.URL.EscapedPath() {
	case "/backend-api/codex/responses", "/backend-api/codex/responses/compact":
		return true
	default:
		return false
	}
}

// CodexCompressedHTTPClient prevents redirecting encoded credentials/body to a
// destination whose request-compression support has not been established.
func CodexCompressedHTTPClient(client *http.Client, compressed bool) *http.Client {
	if !compressed {
		return client
	}
	owned := *client
	owned.CheckRedirect = func(next *http.Request, via []*http.Request) error {
		if !codexCompressionTarget(next) {
			return http.ErrUseLastResponse
		}
		if client.CheckRedirect != nil {
			if err := client.CheckRedirect(next, via); err != nil {
				return err
			}
			if !codexCompressionTarget(next) {
				return http.ErrUseLastResponse
			}
		}
		if len(via) >= 10 {
			return http.ErrUseLastResponse
		}
		return nil
	}
	return &owned
}

func DoCodexHTTPRequest(client *http.Client, req *http.Request, body []byte, auth *coreauth.Auth, cfg *config.Config) (*http.Response, error) {
	return (*UsageReporter)(nil).DoCodexHTTPRequest(client, req, body, auth, cfg)
}

// DoCodexHTTPRequest keeps only the encoded representation until the response
// headers arrive. A rejection may be retried once, before exposing any output.
func (r *UsageReporter) DoCodexHTTPRequest(client *http.Client, req *http.Request, body []byte, auth *coreauth.Auth, cfg *config.Config) (*http.Response, error) {
	plainSize := len(body)
	encoded := prepareCodexRequest(req, body, auth, cfg)
	if encoded == nil {
		return r.DoUpstreamHTTPRequest(client, req)
	}
	client = CodexCompressedHTTPClient(client, true)
	resp, err := doUpstreamHTTPRequest(client, req, body, r)
	if err != nil || resp == nil || req.Context().Err() != nil || auth.RuntimeInstanceRetired() ||
		(resp.Request != nil && (resp.Request.Response != nil || !codexCompressionTarget(resp.Request) || resp.Request.URL.String() != req.URL.String())) ||
		!codexCompressionRejected(resp) {
		return resp, err
	}
	decoder, errDecoder := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecodeAllCapLimit(true))
	if errDecoder != nil {
		return resp, nil
	}
	plain, errDecode := decoder.DecodeAll(encoded, make([]byte, 0, plainSize))
	decoder.Close()
	if errDecode != nil || len(plain) != plainSize || req.Context().Err() != nil || auth.RuntimeInstanceRetired() {
		return resp, nil
	}
	if errClose := resp.Body.Close(); errClose != nil {
		log.WithError(errClose).Debug("close rejected Codex request")
	}
	retry := req.Clone(req.Context())
	retry.Header.Del("Content-Encoding")
	retry.Header.Del("Content-Length")
	retry.ContentLength = int64(len(plain))
	retry.Body = coreexecutor.NewReleasableReadCloser(plain, nil)
	retry.GetBody = nil
	return r.DoUpstreamHTTPRequest(client, retry)
}

func codexCompressionRejected(resp *http.Response) bool {
	if resp.Body == nil || (resp.StatusCode != http.StatusBadRequest && resp.StatusCode != http.StatusUnsupportedMediaType) {
		return false
	}
	if strings.HasPrefix(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream") {
		return false
	}
	if resp.StatusCode == http.StatusUnsupportedMediaType && strings.EqualFold(strings.TrimSpace(resp.Header.Get("Accept-Encoding")), "identity") {
		return true
	}
	const limit = 16 << 10
	if resp.ContentLength > limit {
		return false
	}
	// Peek leaves the original error body and read errors available to the
	// existing quota, error reporting, and response guard logic.
	r := bufio.NewReaderSize(resp.Body, limit+1)
	resp.Body = struct {
		io.Reader
		io.Closer
	}{r, resp.Body}
	data, err := r.Peek(limit + 1)
	if err != io.EOF || len(data) == 0 {
		return false
	}
	msg := string(data)
	if gjson.ValidBytes(data) {
		parsed := gjson.ParseBytes(data)
		if e := parsed.Get("error"); e.Exists() {
			parsed = e
		}
		for _, key := range []string{"code", "type"} {
			switch strings.ToLower(parsed.Get(key).String()) {
			case "unsupported_content_encoding", "invalid_content_encoding", "unsupported_compression", "unsupported_request_encoding":
				return true
			}
		}
		if parsed.Type == gjson.String {
			msg = parsed.String()
		} else {
			msg = parsed.Get("message").String()
		}
	}
	msg = strings.ToLower(strings.TrimSpace(msg))
	return strings.Contains(msg, "unsupported content-encoding") || strings.Contains(msg, "unsupported content encoding") ||
		strings.Contains(msg, "unsupported compression: zstd") || strings.Contains(msg, "unsupported request compression") ||
		((strings.Contains(msg, "content-encoding") || strings.Contains(msg, "content encoding") || strings.Contains(msg, "zstd compression") || strings.Contains(msg, "zstd encoding")) &&
			(strings.Contains(msg, "not supported") || strings.Contains(msg, "unsupported") || strings.Contains(msg, "not allowed")))
}
