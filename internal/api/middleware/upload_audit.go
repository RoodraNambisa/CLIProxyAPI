package middleware

import (
	"io"
	"math"
	"time"
	"unicode/utf8"

	"github.com/gin-gonic/gin"
)

// uploadAuditReader runs the same keyword policy as inference, including the
// one-byte oversize probe. The window is allocated on first read (after quota
// admission) and retained only until the end of the multipart request.
type uploadAuditReader struct {
	io.ReadCloser
	c       *gin.Context
	policy  *requestBodyAuditPolicy
	checked int64
	window  []byte
	done    bool
}

func (r *uploadAuditReader) Read(p []byte) (int, error) {
	if r.c.IsAborted() {
		return 0, io.ErrUnexpectedEOF
	}
	n, err := r.ReadCloser.Read(p)
	if r.done {
		return n, err
	}
	cfg := r.policy.config
	scan := p[:n]
	if limit := cfg.MaxBodyBytes; limit > 0 && limit < math.MaxInt64 && r.checked+int64(n) > limit {
		if cfg.RejectOversize {
			return r.reject()
		}
		scan = scan[:limit+1-r.checked]
		r.done = true
	}
	if err != nil {
		r.done = true
	}
	r.checked += int64(len(scan))
	requestBodyAuditCounters.scannedBytes.Add(uint64(len(scan)))
	for len(scan) > 0 {
		if r.window == nil {
			r.window = make([]byte, 0, max(32<<10, 2*r.policy.overlap+2*utf8.UTFMax))
		}
		take := min(len(scan), cap(r.window)-len(r.window))
		r.window = append(r.window, scan[:take]...)
		scan = scan[take:]
		if len(r.window) == cap(r.window) && !(r.done && len(scan) == 0) {
			if r.match(false) {
				return r.reject()
			}
		}
	}
	if r.done && r.match(true) {
		return r.reject()
	}
	return n, err
}
func (r *uploadAuditReader) reject() (int, error) {
	r.c.Header("Connection", "close")
	writeRequestBodyAuditError(r.c, r.policy.config.Error)
	return 0, io.ErrUnexpectedEOF
}
func (r *uploadAuditReader) match(final bool) bool {
	b := r.window
	if len(b) == 0 {
		return false
	}
	if !final && !r.policy.config.CaseSensitive {
		// Don't fold an incomplete UTF-8 suffix into a replacement character.
		for i := len(b) - 1; i >= max(0, len(b)-utf8.UTFMax); i-- {
			if utf8.RuneStart(b[i]) {
				if !utf8.FullRune(b[i:]) {
					b = b[:i]
				}
				break
			}
		}
	}
	start := time.Now()
	found := r.policy.matcher.match(b)
	requestBodyAuditCounters.matchNanos.Add(uint64(time.Since(start)))
	if found {
		requestBodyAuditCounters.matchedBodies.Add(1)
		return true
	}
	if !final {
		keep := max(0, len(b)-r.policy.overlap)
		if !r.policy.config.CaseSensitive {
			for i := 0; i < utf8.UTFMax-1 && keep > 0 && !utf8.RuneStart(b[keep]); i++ {
				keep--
			}
		}
		r.window = r.window[:copy(r.window, r.window[keep:])]
	} else {
		r.window = nil
	}
	return false
}
