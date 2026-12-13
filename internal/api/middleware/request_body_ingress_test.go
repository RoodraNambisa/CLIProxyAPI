package middleware

import (
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
)

func TestIngressAuditPreservesProbeAndRemainder(t *testing.T) {
	for _, buffered := range []bool{false, true} {
		for _, tc := range []struct {
			input           string
			max             int64
			reject, blocked bool
		}{
			{"abcd", 4, true, false},
			{"abcd!", 4, false, true},
			{"abcde!tail", 4, false, false},
			{"abcde-tail", 4, true, true},
			{"abcde!", math.MaxInt64, false, true},
		} {
			cfg := config.RequestBodyAuditConfig{Enable: true, Keywords: []string{"!"}, MaxBodyBytes: tc.max, RejectOversize: tc.reject}
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(tc.input))
			c.Request = req
			if buffered {
				req.ContentLength = -1
				req.TransferEncoding = []string{"chunked"}
				if !CheckBodyLimit(c, int64(len(tc.input))) || len(req.TransferEncoding) != 0 {
					t.Fatal("chunked preflight failed")
				}
			}
			RequestBodyAuditMiddleware(func() config.RequestBodyAuditConfig { return cfg })(c)
			if c.IsAborted() != tc.blocked {
				t.Fatalf("buffered=%v input=%q: aborted=%v", buffered, tc.input, c.IsAborted())
			}
			want := tc.input
			if tc.blocked && tc.reject {
				want = want[tc.max+1:]
			}
			got, err := util.ReadDecodedRequestBody(req, 32)
			if err != nil || string(got) != want {
				t.Fatalf("buffered=%v input=%q: body=%q err=%v", buffered, tc.input, got, err)
			}
		}
	}
}

func TestIngressErrorLogRetainsOriginalBody(t *testing.T) {
	const input = `{"input":"fixture"}`
	logger := &testRequestLogger{}
	router := gin.New()
	router.Use(func(c *gin.Context) { CheckBodyLimit(c, 64) }, RequestLoggingMiddleware(logger),
		RequestBodyAuditMiddleware(func() config.RequestBodyAuditConfig {
			return config.RequestBodyAuditConfig{Enable: true, Keywords: []string{"blocked"}}
		}))
	router.POST("/v1/responses", func(c *gin.Context) {
		got, err := util.ReadDecodedRequestBody(c.Request, 64)
		if err != nil || string(got) != input {
			t.Fatalf("handler body=%q err=%v", got, err)
		}
		clear(got)
		c.Status(http.StatusBadRequest)
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(input))
	req.ContentLength = -1
	router.ServeHTTP(httptest.NewRecorder(), req)
	if logger.calls != 1 || string(logger.body) != input {
		t.Fatalf("error log calls=%d body=%q", logger.calls, logger.body)
	}
}
