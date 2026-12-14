package logging

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
)

func TestResolveClientIPDirectConnection(t *testing.T) {
	gin.SetMode(gin.TestMode)

	tests := []struct {
		name       string
		remoteAddr string
		wantIP     string
	}{
		{name: "ipv4", remoteAddr: "203.0.113.10:54321", wantIP: "203.0.113.10"},
		{name: "ipv6", remoteAddr: "[2001:db8::1]:443", wantIP: "2001:db8::1"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			ctx, _ := gin.CreateTestContext(recorder)
			req := httptest.NewRequest(http.MethodGet, "/v1/chat/completions", nil)
			req.RemoteAddr = tt.remoteAddr
			ctx.Request = req

			if got := ResolveClientIP(ctx); got != tt.wantIP {
				t.Fatalf("ResolveClientIP() = %q, want %q", got, tt.wantIP)
			}
		})
	}
}

func TestResolveClientIPNilContext(t *testing.T) {
	if got := ResolveClientIP(nil); got != "" {
		t.Fatalf("ResolveClientIP(nil) = %q, want empty", got)
	}
}

func TestResolveClientIPMultipleFields(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, test := range []struct {
		name            string
		forwarded, real []string
		want            string
	}{
		{"separate chain", []string{"192.0.2.1", "203.0.113.8"}, nil, "203.0.113.8"},
		{"independent real headers", []string{"203.0.113.8"}, []string{"192.0.2.1", "192.0.2.2"}, "203.0.113.8"},
		{"ambiguous single IP", nil, []string{"192.0.2.1", "192.0.2.2"}, "10.42.0.1"},
		{"malformed tail", []string{"192.0.2.1", "invalid"}, nil, "10.42.0.1"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c, engine := gin.CreateTestContext(httptest.NewRecorder())
			if err := engine.SetTrustedProxies([]string{"10.42.0.1"}); err != nil {
				t.Fatal(err)
			}
			c.Request = httptest.NewRequest("GET", "/", nil)
			c.Request.RemoteAddr = "10.42.0.1:1234"
			for _, v := range test.forwarded {
				c.Request.Header.Add("X-Forwarded-For", v)
			}
			for _, v := range test.real {
				c.Request.Header.Add("X-Real-IP", v)
			}
			if got := ResolveClientIP(c); got != test.want {
				t.Fatalf("got %q, want %q", got, test.want)
			}
			if len(c.Request.Header.Values("X-Forwarded-For")) != len(test.forwarded) || len(c.Request.Header.Values("X-Real-IP")) != len(test.real) {
				t.Fatal("modified the original request")
			}
		})
	}
}
