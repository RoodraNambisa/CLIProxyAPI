package api

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/admission"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logpreview"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	coreexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/gjson"
)

// This is installed only on authenticated application routes. In particular
// generic logging, management, OAuth and credential-mint routes never opt in.
func (s *Server) captureMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		if s.mgmt == nil {
			c.Next()
			return
		}
		store := s.mgmt.CaptureStore()
		session := store.Active()
		if session == nil || c.Request.Method != http.MethodPost || c.FullPath() == "/v1/audio/speech" && (c.Request.Header.Get("X-CPA-Media-Channel") != "" || c.Request.URL.Query().Has("cpa_channel")) {
			c.Next()
			return
		}
		path := c.FullPath()
		switch path {
		case "/v1/chat/completions", "/v1/completions", "/v1/messages", "/v1/messages/count_tokens", "/v1/decisions",
			"/v1/responses", "/v1/responses/compact", "/v1/alpha/search", "/v1/interactions", "/v1/images/generations", "/v1/images/edits",
			"/v1/audio/speech", "/v1/tts", "/v1/videos", "/v1/videos/generations", "/v1/videos/edits", "/v1/videos/extensions", "/openai/v1/videos",
			"/backend-api/codex/alpha/search", "/backend-api/codex/responses", "/backend-api/codex/responses/compact",
			"/v1beta/interactions", "/v1beta/models/*action", "/muse-code/search", "/muse-code/browser_open":
		default:
			c.Next()
			return
		}
		seed := requestcapture.Seed{Path: path, Method: http.MethodPost, RequestID: logging.GetGinRequestID(c)}
		if session.NeedsKey() {
			if key := c.GetString("apiKey"); key != "" {
				seed.KeyID = admission.KeyID(key)
			}
		}
		if !session.Accepts(path, seed.KeyID) {
			c.Next()
			return
		}
		if path == "/v1beta/models/*action" {
			seed.Model, _, _ = strings.Cut(strings.TrimLeft(c.Param("action"), "/"), ":")
		}
		w := &captureWriter{ResponseWriter: c.Writer, c: c, session: session, seed: seed}
		// The decoder removes transport headers before the parser sees the
		// logical document. Preserve only the bounded, selected envelope.
		if session.WantsRequestHeaders() {
			if enc := c.Request.Header.Get("Content-Encoding"); enc != "" && len(enc) <= 128 {
				w.encoding = strings.Clone(enc)
				w.length = c.Request.ContentLength
			}
		}
		c.Writer = w
		returned := false
		defer func() {
			c.Writer = w.ResponseWriter
			w.begin()
			if r := w.r; r != nil {
				state := ""
				if w.Status() == 499 || c.Request.Context().Err() != nil && w.Status() < 400 {
					state = "cancelled"
				} else if !returned || logging.ResponseFailed(c) {
					state = "failed"
				}
				r.Finish(w.Status(), state)
			}
		}()
		c.Next()
		returned = true
	}
}

type captureWriter struct {
	gin.ResponseWriter
	c                 *gin.Context
	session           *requestcapture.Session
	seed              requestcapture.Seed
	r                 *requestcapture.Record
	observed, started bool
	encoding          string
	length            int64
}

func (w *captureWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *captureWriter) CaptureInput(data []byte) {
	if w.observed {
		return
	}
	w.observed = true
	req := w.c.Request
	if w.seed.Model == "" {
		switch {
		case req.MultipartForm != nil:
			if v := req.MultipartForm.Value["model"]; len(v) != 0 {
				w.seed.Model = v[0]
			}
		case len(data) > 0:
			// Only an explicit model filter warrants searching past the prefix.
			b := data
			if !w.session.NeedsModel() {
				b = data[:min(len(data), 64<<10)]
			}
			if v := gjson.GetBytes(b, "model"); v.Type == gjson.String && len(v.Str) <= 256 {
				w.seed.Model = v.Str
			}
		}
	}
	r := w.session.Begin(w.seed)
	if r == nil {
		return
	}
	w.r = r
	if current, ok := w.c.Get(coreexecutor.BodyReleaseControllerMetadataKey); ok {
		if ctrl, ok := current.(*coreexecutor.RequestBodyReleaseController); ok && ctrl != nil {
			r.BindRelease(ctrl)
		}
	}
	header := req.Header
	if w.encoding != "" && header.Get("Content-Encoding") == "" {
		header = logpreview.Headers(header)
		header.Set("Content-Encoding", w.encoding)
		if w.length >= 0 {
			header.Set("Content-Length", strconv.FormatInt(w.length, 10))
		}
	}
	r.ClientRequest(header, data)
	w.c.Request = req.WithContext(requestcapture.WithRecord(req.Context(), r))
}
func (w *captureWriter) begin() {
	if w.started {
		return
	}
	w.started = true
	if !w.observed {
		w.CaptureInput(nil)
		if w.r != nil {
			w.r.ClientRequestGap(0, "not_observed")
		}
	}
	if w.r != nil {
		w.r.ClientStart(w.Header(), w.Status())
	}
}
func (w *captureWriter) Write(b []byte) (int, error) {
	n, err := w.ResponseWriter.Write(b)
	w.begin()
	if w.r != nil {
		w.r.ClientWrite(b[:n])
		if n != len(b) || err != nil {
			w.r.ClientShortWrite()
		}
	}
	return n, err
}
func (w *captureWriter) WriteString(v string) (int, error) {
	n, err := w.ResponseWriter.WriteString(v)
	w.begin()
	if w.r != nil {
		for i := 0; i < n; i += 16 << 10 {
			w.r.ClientWrite([]byte(v[i:min(i+16<<10, n)]))
		}
		if n != len(v) || err != nil {
			w.r.ClientShortWrite()
		}
	}
	return n, err
}
func (w *captureWriter) WriteHeaderNow() { w.ResponseWriter.WriteHeaderNow(); w.begin() }
func (w *captureWriter) Flush()          { _ = w.FlushError() }
func (w *captureWriter) FlushError() error {
	err := util.FlushResponse(w.ResponseWriter)
	w.begin()
	if err != nil && w.r != nil {
		w.r.ClientShortWrite()
	}
	return err
}

// Preserve the optional file logger interfaces even while capturing to memory.
func (w *captureWriter) BindRequestBodyReleaseController(ctrl *coreexecutor.RequestBodyReleaseController) {
	if v, ok := w.ResponseWriter.(interface {
		BindRequestBodyReleaseController(*coreexecutor.RequestBodyReleaseController)
	}); ok {
		v.BindRequestBodyReleaseController(ctrl)
	}
}
func (w *captureWriter) SetPromptCacheLogRedactor(policy *util.PromptCacheLogRedactor) {
	if v, ok := w.ResponseWriter.(interface {
		SetPromptCacheLogRedactor(*util.PromptCacheLogRedactor)
	}); ok {
		v.SetPromptCacheLogRedactor(policy)
	}
}
