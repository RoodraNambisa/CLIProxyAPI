package api

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	mgmt "github.com/router-for-me/CLIProxyAPI/v6/internal/api/handlers/management"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/api/middleware"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
)

func TestCaptureMiddlewareNoInput(t *testing.T) {
	s := &Server{mgmt: &mgmt.Handler{}}
	st := s.mgmt.CaptureStore()
	defer st.Close()
	session, err := st.Start(strings.Repeat("fa", 32), requestcapture.Options{Mode: "continuous", Parts: []string{"client.request.body", "client.response.body"}}, config.RequestCapturePolicy{})
	if err != nil {
		t.Fatal(err)
	}
	router := gin.New()
	router.POST("/v1/responses", s.captureMiddleware(), func(c *gin.Context) { c.Status(413) })
	rec := httptest.NewRecorder()
	req := httptest.NewRequest("POST", "/v1/responses", strings.NewReader("unread"))
	req.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(rec, req)
	d, err := session.Detail("1")
	if err != nil {
		t.Fatal(err)
	}
	if d.Record.Status != 413 || d.Parts[0].Reason != "not_observed" {
		t.Errorf("status=%d observed=%d gap=%v reason=%q", d.Record.Status, d.Parts[0].Observed, d.Record.Truncated, d.Parts[0].Reason)
	}
}

func TestCaptureCancellation(t *testing.T) {
	srv := &Server{mgmt: &mgmt.Handler{}}
	st := srv.mgmt.CaptureStore()
	defer st.Close()
	session, err := st.Start(strings.Repeat("fa", 32), requestcapture.Options{Mode: "continuous", Filters: requestcapture.Filters{Outcome: "failed"}}, config.RequestCapturePolicy{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	r := gin.New()
	r.POST("/v1/responses", srv.captureMiddleware(), func(c *gin.Context) {
		requestcapture.ObserveInput(c.Writer, []byte("{}"))
		cancel()
		logging.RecordResponseError(c, 499, nil, context.Canceled)
		c.Status(499)
	})
	r.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(ctx, "POST", "/v1/responses", strings.NewReader("{}")))
	v, _ := session.List(requestcapture.Query{})
	if v.Total > 0 {
		t.Errorf("cancelled 499 count in failure-only=%d", v.Total)
	}
}

func TestCaptureEarlyDecodeRejection(t *testing.T) {
	s := &Server{mgmt: &mgmt.Handler{}}
	st := s.mgmt.CaptureStore()
	defer st.Close()
	session, err := st.Start(strings.Repeat("12", 32), requestcapture.Options{
		Parts:   []string{"client.request.body", "client.response.body"},
		Filters: requestcapture.Filters{Outcome: "failed"},
	}, config.RequestCapturePolicy{})
	if err != nil {
		t.Fatal(err)
	}
	router := gin.New()
	router.POST("/v1/responses", s.captureMiddleware(), middleware.RequestBodyDecodingMiddleware(4096), func(c *gin.Context) { t.Fatal("unexpected dispatch") })
	req := httptest.NewRequest("POST", "/v1/responses", strings.NewReader("invalid encoded data"))
	req.Header.Set("Content-Encoding", "zstd")
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	d, err := session.Detail("1")
	if err != nil || rec.Code != 400 || d.Record.Status != 400 || d.Record.State != "failed" || d.Record.Sends != 0 || len(d.Parts) != 2 || d.Parts[0].Reason != "not_observed" || d.Parts[0].Retained != 0 {
		t.Fatalf("decode rejection: %+v %v", d, err)
	}
}
