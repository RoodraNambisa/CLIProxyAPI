package middleware

import (
	"bytes"
	"compress/gzip"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"

	"github.com/gin-gonic/gin"
	"github.com/klauspost/compress/zstd"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	log "github.com/sirupsen/logrus"
)

// CompressResponse runs outside the request logger so it observes plaintext.
// Upgrades retain the original hijacker. Management responses may contain secrets.
func CompressResponse(c *gin.Context, cfg config.ResponseCompressionConfig) {
	if !cfg.Enabled || c.GetHeader("Upgrade") != "" || isManagementAPIPath(c.Request.URL.Path) {
		c.Next()
		return
	}
	original := c.Writer
	encoding, identity := responseEncoding(c.Request.Header.Values("Accept-Encoding"))
	if c.Request.Method == http.MethodHead || c.GetHeader("Range") != "" {
		encoding = ""
	}
	w := &compressionWriter{ResponseWriter: original, encoding: encoding, threshold: cfg.Threshold()}
	if !identity {
		w.threshold = 0
	}
	c.Writer = w
	defer func() {
		c.Writer = original
		// Let outer recovery replace uncommitted buffered output.
		if recovered := recover(); recovered != nil {
			w.release()
			panic(recovered)
		}
		w.finish()
	}()
	c.Next()
}

func responseEncoding(headers []string) (string, bool) {
	gzipQ, zstdQ, identityQ, wildcard := -1.0, -1.0, -1.0, -1.0
	for _, line := range headers {
		for token := range strings.SplitSeq(line, ",") {
			name, params, _ := strings.Cut(token, ";")
			q := 1.0
			for param := range strings.SplitSeq(params, ";") {
				k, v, _ := strings.Cut(param, "=")
				if strings.EqualFold(strings.TrimSpace(k), "q") {
					value, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
					if err != nil || !(value >= 0 && value <= 1) {
						q = 0
						break
					}
					q = value
				}
			}
			switch strings.ToLower(strings.TrimSpace(name)) {
			case "gzip":
				gzipQ = q
			case "zstd":
				zstdQ = q
			case "identity":
				identityQ = q
			case "*":
				wildcard = q
			}
		}
	}
	if gzipQ < 0 {
		gzipQ = wildcard
	}
	if zstdQ < 0 {
		zstdQ = wildcard
	}
	identity := identityQ > 0 || identityQ < 0 && wildcard != 0
	if zstdQ > 0 && zstdQ >= gzipQ && zstdQ >= identityQ {
		return "zstd", identity
	}
	if gzipQ > 0 && gzipQ >= identityQ {
		return "gzip", identity
	}
	return "", identity
}

type responseEncoder interface {
	io.WriteCloser
	Flush() error
	Reset(io.Writer)
}

// Long-lived streams hold the encoder until the last frame. Avoid an unbounded
// number of windows and never queue an inference request waiting for an encoder.
var encoderSlots = make(chan struct{}, 32)
var encoderPools = map[string]*sync.Pool{
	"gzip": {New: func() any { return gzip.NewWriter(io.Discard) }},
	"zstd": {New: func() any {
		w, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithWindowSize(256<<10), zstd.WithLowerEncoderMem(true), zstd.WithEncoderLevel(zstd.SpeedFastest))
		if err != nil {
			log.WithError(err).Warn("create response encoder")
			return nil
		}
		return w
	}},
}

func acquireEncoder(encoding string, dst io.Writer) responseEncoder {
	select {
	case encoderSlots <- struct{}{}:
	default:
		return nil
	}
	enc, ok := encoderPools[encoding].Get().(responseEncoder)
	if !ok {
		<-encoderSlots
		return nil
	}
	enc.Reset(dst)
	return enc
}

type compressionWriter struct {
	gin.ResponseWriter
	encoding  string
	threshold int
	pending   bytes.Buffer
	encoder   responseEncoder
	committed bool
	wrote     bool
	size      int
	err       error
}

func (w *compressionWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *compressionWriter) Written() bool { return w.wrote || w.ResponseWriter.Written() }

func (w *compressionWriter) Size() int {
	if !w.Written() {
		return -1
	}
	return w.size
}

func (w *compressionWriter) WriteHeader(code int) {
	if !w.Written() {
		w.ResponseWriter.WriteHeader(code)
	}
}

func headerToken(h http.Header, header, match string) bool {
	for _, line := range h.Values(header) {
		for token := range strings.SplitSeq(line, ",") {
			if strings.EqualFold(strings.TrimSpace(token), match) {
				return true
			}
		}
	}
	return false
}

// Only the prefix below the configured threshold can be buffered. A flush is
// always a commit, including before the first SSE heartbeat.
func (w *compressionWriter) commit(size int, force bool) {
	if w.committed {
		return
	}
	h := w.Header()
	media, _, _ := strings.Cut(h.Get("Content-Type"), ";")
	media = strings.ToLower(strings.TrimSpace(media))
	status := w.Status()
	eligible := w.encoding != "" && !w.ResponseWriter.Written() && status >= 200 && status != 204 && status != 205 && status != 206 && status != 304 &&
		h.Get("Content-Encoding") == "" && h.Get("Content-Range") == "" && !headerToken(h, "Cache-Control", "no-transform") &&
		(strings.HasPrefix(media, "text/") || media == "application/json" || strings.HasSuffix(media, "+json") || media == "application/javascript" || media == "image/svg+xml")
	if eligible && media != "text/event-stream" && (size < w.threshold || size == 0) {
		if !force {
			return
		}
		eligible = false
	}
	if !headerToken(h, "Vary", "Accept-Encoding") && !headerToken(h, "Vary", "*") {
		h.Add("Vary", "Accept-Encoding")
	}
	if eligible {
		w.encoder = acquireEncoder(w.encoding, w.ResponseWriter)
	}
	if w.encoder != nil {
		h.Del("Content-Length")
		h.Del("Content-MD5")
		h.Set("Content-Encoding", w.encoding)
		if tag := h.Get("ETag"); strings.HasPrefix(tag, "\"") {
			h.Set("ETag", "W/"+tag)
		}
	}
	w.committed = true
	w.ResponseWriter.WriteHeaderNow()
	if w.pending.Len() != 0 {
		_, w.err = w.destination().Write(w.pending.Bytes())
		w.pending = bytes.Buffer{}
	}
}

func (w *compressionWriter) destination() io.Writer {
	if w.encoder != nil {
		return w.encoder
	}
	return w.ResponseWriter
}

func (w *compressionWriter) Write(p []byte) (int, error) {
	if w.err != nil {
		return 0, w.err
	}
	w.wrote = true
	if !w.committed {
		if w.encoding != "" && w.Header().Get("Content-Type") == "" && len(p) > 0 {
			w.Header().Set("Content-Type", http.DetectContentType(p))
		}
		w.commit(w.pending.Len()+len(p), false)
		if w.err != nil {
			return 0, w.err
		}
		if !w.committed {
			n, err := w.pending.Write(p)
			w.size += n
			return n, err
		}
	}
	n, err := w.destination().Write(p)
	w.size += n
	w.err = err
	return n, err
}

func (w *compressionWriter) WriteString(s string) (int, error) { return w.Write([]byte(s)) }

func (w *compressionWriter) WriteHeaderNow() { w.commit(w.pending.Len(), true) }

func (w *compressionWriter) Flush() { _ = w.FlushError() }

func (w *compressionWriter) FlushError() error {
	w.WriteHeaderNow()
	if w.err == nil && w.encoder != nil {
		w.err = w.encoder.Flush()
	}
	if w.err == nil {
		w.err = util.FlushResponse(w.ResponseWriter)
	}
	return w.err
}

func (w *compressionWriter) release() {
	if w.encoder == nil {
		return
	}
	if err := w.encoder.Close(); err != nil {
		log.WithError(err).Debug("close response encoder")
	}
	w.encoder.Reset(io.Discard)
	encoderPools[w.encoding].Put(w.encoder)
	w.encoder = nil
	<-encoderSlots
	w.err = io.ErrClosedPipe
}

func (w *compressionWriter) finish() {
	w.WriteHeaderNow()
	w.release()
}
