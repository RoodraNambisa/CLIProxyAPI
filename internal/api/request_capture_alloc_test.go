//go:build !race

package api

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	mgmt "github.com/router-for-me/CLIProxyAPI/v6/internal/api/handlers/management"
)

// Race builds randomly drop sync.Pool entries. Gin retrieves its context
// from a pool, so allocation comparisons must use the normal runtime.
func disabledCaptureRoute(method string, installed bool) func() {
	s := &Server{mgmt: &mgmt.Handler{}}
	r := gin.New()
	r.Use(func(c *gin.Context) { c.Set("apiKey", "test-value"); c.Next() })
	if installed {
		r.Use(s.captureMiddleware())
	} else {
		r.Use(func(c *gin.Context) { c.Next() })
	}
	r.Handle(method, "/v1/responses", func(c *gin.Context) { c.Status(http.StatusOK) })
	w := httptest.NewRecorder()
	req := httptest.NewRequest(method, "/v1/responses", nil)

	return func() { r.ServeHTTP(w, req) }
}

func TestCaptureMiddlewareDisabled(t *testing.T) {
	for _, method := range []string{"POST", "GET"} {
		base := testing.AllocsPerRun(1000, disabledCaptureRoute(method, false))
		installed := testing.AllocsPerRun(1000, disabledCaptureRoute(method, true))
		if installed > base {
			t.Errorf("%s: %.0f allocations with capture disabled, baseline %.0f", method, installed, base)
		}
	}
}

func BenchmarkCaptureMiddlewareDisabled(b *testing.B) {
	for _, method := range []string{"POST", "GET"} {
		for _, installed := range []bool{false, true} {
			name := "baseline"
			if installed {
				name = "disabled"
			}
			b.Run(method+"/"+name, func(b *testing.B) {
				serve := disabledCaptureRoute(method, installed)
				b.ReportAllocs()
				for b.Loop() {
					serve()
				}
			})
		}
	}
}
