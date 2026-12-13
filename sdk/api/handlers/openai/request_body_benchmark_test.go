package openai

import (
	"bytes"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/klauspost/compress/zstd"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/api/middleware"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	executorhelps "github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
)

// BenchmarkResponsesBodyRead exercises only in-memory ingress, without a server or executor.
func BenchmarkResponsesBodyRead(b *testing.B) {
	gin.SetMode(gin.TestMode)
	encoder, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		b.Fatal(err)
	}
	defer encoder.Close()
	for _, size := range []struct {
		name string
		n    int
	}{{"4KiB", 4 << 10}, {"1MiB", 1 << 20}, {"16MiB", 16 << 20}} {
		// Use deterministic Base64 characters so compressed inputs still
		// exercise large wire reads. Build fixtures outside the timer.
		const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
		random := rand.New(rand.NewPCG(74, 381))
		plain := make([]byte, size.n)
		for i := range plain {
			plain[i] = alphabet[random.IntN(len(alphabet))]
		}
		copy(plain, `{"model":"fixture","input":"`)
		copy(plain[len(plain)-2:], `"}`)
		for _, mode := range []string{"known", "chunked", "audit", "zstd", "overflow"} {
			b.Run(mode+"/"+size.name, func(b *testing.B) {
				wire, limit := plain, int64(executorhelps.ChatGPTWebMaxRequestBytes)
				cfg := config.RequestBodyAuditConfig{Enable: true, Keywords: []string{"blocked"}}
				audit := middleware.RequestBodyAuditMiddleware(func() config.RequestBodyAuditConfig { return cfg })
				decode := middleware.RequestBodyDecodingMiddleware(limit)
				if mode == "zstd" {
					wire = encoder.EncodeAll(plain, nil)
				}
				if mode == "overflow" {
					limit = int64(size.n) - 1
				}
				b.SetBytes(int64(size.n))
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					rec := httptest.NewRecorder()
					ctx, _ := gin.CreateTestContext(rec)
					for pb.Next() {
						req := &http.Request{Method: http.MethodPost, URL: &url.URL{Path: "/v1/responses"},
							Body: io.NopCloser(bytes.NewReader(wire)), ContentLength: int64(len(wire))}
						c := &gin.Context{Request: req, Writer: ctx.Writer}
						switch mode {
						case "audit":
							audit(c)
						case "zstd":
							req.Header = http.Header{"Content-Encoding": {"zstd"}}
							decode(c)
						case "chunked", "overflow":
							req.ContentLength = -1
							req.TransferEncoding = []string{"chunked"}
							if mode == "chunked" && !middleware.CheckBodyLimit(c, limit) {
								b.Error("chunked body rejected")
								return
							}
						}
						if c.IsAborted() {
							b.Errorf("middleware rejected body: %s", rec.Body)
							return
						}
						got, errRead := readOpenAIJSONRequestBodyWithLimit(c, limit)
						if mode == "overflow" && openAIJSONRequestTooLarge(errRead) {
							continue
						}
						if errRead != nil || len(got) != size.n || mode == "overflow" {
							b.Errorf("read %d bytes: %v", len(got), errRead)
							return
						}
					}
				})
			})
		}
	}
}

func BenchmarkChatBodyFormat(b *testing.B) {
	body := bytes.Repeat([]byte("x"), 1<<20)
	copy(body, `{"model":"fixture","messages":[{"role":"user","content":"`)
	copy(body[len(body)-4:], `"}]}`)
	b.SetBytes(int64(len(body)))
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if shouldTreatAsResponsesFormat(body) {
				b.Error("Chat request classified as Responses")
				return
			}
		}
	})
}
