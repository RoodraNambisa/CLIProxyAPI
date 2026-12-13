package middleware

import (
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
)

const bodyLimitKey = "cliproxy.max-request-body-bytes"

// CheckBodyLimit runs before logging, which may itself consume the request.
func CheckBodyLimit(c *gin.Context, limit int64) bool {
	if limit <= 0 {
		return true
	}
	if status := LimitWireBody(c.Writer, c.Request, limit); status != 0 {
		c.AbortWithStatusJSON(status, gin.H{"error": gin.H{"type": "invalid_request_error", "message": http.StatusText(status)}})
		return false
	}
	if c.GetHeader("Content-Encoding") != "" {
		c.Set(bodyLimitKey, limit)
	}
	return true
}

// LimitWireBody keeps known-length uploads streaming. Only an unknown length
// needs preflight, since a handler may accept the first JSON value without
// reading the end of a chunked body.
func LimitWireBody(w http.ResponseWriter, r *http.Request, limit int64) int {
	if limit <= 0 {
		return 0
	}
	if r.ContentLength > limit {
		return http.StatusRequestEntityTooLarge
	}
	if r.Body == nil || r.Body == http.NoBody {
		return 0
	}
	r.Body = http.MaxBytesReader(w, r.Body, limit)
	if r.ContentLength > 0 && len(r.TransferEncoding) == 0 {
		return 0
	}
	data, err := util.ReadRequestBody(r.Body, r.ContentLength)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			return http.StatusRequestEntityTooLarge
		}
		return http.StatusBadRequest
	}
	if errClose := r.Body.Close(); errClose != nil {
		return http.StatusBadRequest
	}
	r.Body = util.NewBufferedRequestBody(data)
	r.GetBody = nil
	r.ContentLength = int64(len(data))
	r.TransferEncoding = nil
	return 0
}
