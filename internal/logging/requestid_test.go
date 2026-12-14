package logging

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

func TestRequestIDV4AndContext(t *testing.T) {
	seen := make(map[string]bool)
	check := func(id string) {
		t.Helper()
		v, err := uuid.Parse(id)
		if err != nil || v.Version() != 4 || v.Variant() != uuid.RFC4122 || v.String() != id || seen[id] {
			t.Fatalf("unexpected request id %q", id)
		}
		seen[id] = true
	}
	for range 256 {
		check(GenerateRequestID())
	}
	r := gin.New()
	r.Use(GinLogrusLogger())
	r.POST("/v1/responses", func(c *gin.Context) {
		id := GetRequestID(c.Request.Context())
		check(id)
		if id != GetGinRequestID(c) || id == c.GetHeader("X-Request-Id") {
			t.Fatal("incorrect request identity")
		}
		c.Status(http.StatusOK)
	})
	in := httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	in.Header.Set("X-Request-Id", "client-supplied")
	r.ServeHTTP(httptest.NewRecorder(), in)
	if len(seen) != 257 {
		t.Fatal("missing local trace")
	}
}

func TestRequestIDLongLogNameAndExactLiveFilter(t *testing.T) {
	files := &FileRequestLogger{}
	for _, id := range []string{"0123abcd", GenerateRequestID()} {
		filter := LiveLogFilter{RequestID: id}
		if !filter.matches(LiveLogEvent{RequestID: id}) || filter.matches(LiveLogEvent{RequestID: id + "0"}) {
			t.Fatal("live ID match must be exact")
		}
		for _, path := range []string{"/v1/responses", "/v1beta/models/" + strings.Repeat("测", 150)} {
			for _, name := range []string{files.generateFilename(path, id), files.generateErrorFilename(path, id)} {
				if len(name) > 255 || !utf8.ValidString(name) || !strings.HasSuffix(name, "-"+id+".log") {
					t.Errorf("invalid log component %q", name)
				}
			}
		}
	}
}

func BenchmarkLocalRequestID(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		GenerateRequestID()
	}
}
