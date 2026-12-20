package util

import (
	"net/http"

	"github.com/gin-gonic/gin"
)

// FlushResponse keeps error-aware middleware (compression, capture, logging)
// in the flush chain. Gin's own Flush commits the header but discards the
// error from net/http. Commit it here and call the underlying FlushError.
func FlushResponse(w http.Flusher) error {
	type errorFlusher interface{ FlushError() error }
	if f, ok := w.(errorFlusher); ok {
		return f.FlushError()
	}
	if g, ok := w.(interface {
		gin.ResponseWriter
		Unwrap() http.ResponseWriter
	}); ok {
		inner := g.Unwrap()
		if _, wrapped := inner.(gin.ResponseWriter); !wrapped {
			if f, ok := inner.(errorFlusher); ok {
				g.WriteHeaderNow()
				return f.FlushError()
			}
		}
	}
	w.Flush()
	return nil
}
