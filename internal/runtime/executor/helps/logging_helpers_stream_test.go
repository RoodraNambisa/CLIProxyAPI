package helps

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func upstreamLogFixture(t testing.TB) (*gin.Context, context.Context, *config.Config) {
	t.Helper()
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	ctx := context.WithValue(t.Context(), "gin", c)
	cfg := &config.Config{SDKConfig: config.SDKConfig{RequestLog: true}}
	return c, ctx, cfg
}

func upstreamLogSection(t testing.TB, c *gin.Context, key string) []byte {
	t.Helper()
	value, _ := c.Get(key)
	data, ok := value.([]byte)
	if !ok || len(data) == 0 {
		t.Fatalf("missing or invalid %s (%T)", key, value)
	}
	return data
}

func TestUpstreamLogCommercialAndFrozenOffKeepTrace(t *testing.T) {
	for _, commercial := range []bool{false, true} {
		c, ctx, cfg := upstreamLogFixture(t)
		cfg.CommercialMode = commercial
		c.Set(logging.RequestLogEnabledKey, commercial)
		requests, responses := 0, 0
		ctx = WithRequestTrace(ctx, func(url string, body []byte) {
			if url != "/fixture" || string(body) != "payload" {
				t.Error("unexpected request trace")
			}
			requests++
		}, func(status int, h http.Header) {
			if status != 503 || h.Get("X-Test") != "fixture" {
				t.Error("unexpected response trace")
			}
			responses++
		})
		info := UpstreamRequestLog{URL: "/fixture", Body: []byte("payload")}
		headers := http.Header{"X-Test": {"fixture"}}
		RecordAPIRequest(ctx, cfg, info)
		RecordAPIResponseMetadata(ctx, cfg, 503, headers)
		if requests != 1 || responses != 1 {
			t.Fatal("request trace was suppressed")
		}
		RecordAPIResponseError(ctx, cfg, errors.New("fixture"))
		AppendAPIResponseChunk(ctx, cfg, []byte("data: first"))
		RecordAPIWebsocketRequest(ctx, cfg, info)
		RecordAPIWebsocketHandshake(ctx, cfg, 101, headers)
		RecordAPIWebsocketUpgradeRejection(ctx, cfg, info, 503, headers, []byte("rejected"))
		AppendAPIWebsocketResponse(ctx, cfg, []byte("response"))
		RecordAPIWebsocketError(ctx, cfg, "receive", errors.New("closed"))
		for _, key := range []string{apiAttemptsKey, apiRequestKey, apiResponseKey, apiWebsocketTimelineKey, requestLogContextMutexKey, "API_RESPONSE_TIMESTAMP"} {
			if _, exists := c.Get(key); exists {
				t.Fatalf("commercial=%t retained %s", commercial, key)
			}
		}
	}
}

func TestUpstreamLogAppendPreservesSnapshotsAndAttempts(t *testing.T) {
	c, ctx, cfg := upstreamLogFixture(t)
	c.Set(logging.RequestLogEnabledKey, true)
	cfg.RequestLog = false
	RecordAPIRequest(ctx, cfg, UpstreamRequestLog{Body: []byte("first")})
	RecordAPIResponseMetadata(ctx, cfg, 503, nil)
	RecordAPIResponseError(ctx, cfg, errors.New("unavailable"))
	RecordAPIRequest(ctx, cfg, UpstreamRequestLog{Body: []byte("second")})
	RecordAPIResponseMetadata(ctx, cfg, 200, nil)
	AppendAPIResponseChunk(ctx, cfg, []byte(" event: message\n"))
	AppendAPIResponseChunk(ctx, cfg, []byte("data: a"))
	AppendAPIWebsocketResponse(ctx, cfg, []byte("first frame"))
	original := upstreamLogSection(t, c, apiResponseKey)
	originalWS := upstreamLogSection(t, c, apiWebsocketTimelineKey)
	want, wantWS := string(original), string(originalWS)
	if cap(original) != len(original) || cap(originalWS) != len(originalWS) {
		t.Fatal("published spare capacity could corrupt future appends")
	}
	for range 512 {
		AppendAPIResponseChunk(ctx, cfg, []byte("data: b"))
		AppendAPIWebsocketResponse(ctx, cfg, []byte("next frame"))
	}
	if string(original) != want || string(originalWS) != wantWS {
		t.Fatal("a later write modified a published section")
	}
	data := string(upstreamLogSection(t, c, apiResponseKey))
	if !strings.Contains(data, "Error: unavailable\n\n=== API RESPONSE 2 ===") ||
		!strings.Contains(data, "Body:\nevent: message\ndata: a\n\ndata: b\n") ||
		strings.Count(data, "data: b") != 512 || strings.Count(data, "Status: ") != 2 {
		t.Fatal("missing retry boundary, status or SSE event")
	}
	if timeline := string(upstreamLogSection(t, c, apiWebsocketTimelineKey)); strings.Count(timeline, "Event: api.websocket.response") != 513 || !strings.Contains(timeline, "first frame\n\nTimestamp: ") {
		t.Fatal("lost a websocket frame or separator")
	}
}

func TestUpstreamLogReleasesOnlyOwnedRanges(t *testing.T) {
	c, ctx, cfg := upstreamLogFixture(t)
	a := cliproxyexecutor.NewRequestBodyReleaseController(20, []byte("<first>"))
	b := cliproxyexecutor.NewRequestBodyReleaseControllerWithMode(20, []byte("<second>"), true)
	for _, ctrl := range []*cliproxyexecutor.RequestBodyReleaseController{a, b, a, b} {
		c.Set(cliproxyexecutor.BodyReleaseControllerMetadataKey, ctrl)
		request := UpstreamRequestLog{Body: []byte("identical request")}
		RecordAPIRequest(ctx, cfg, request)
		RecordAPIWebsocketRequest(ctx, cfg, request)
		AppendAPIWebsocketResponse(ctx, cfg, []byte("identical request"))
	}
	a.Release()
	for _, key := range []string{apiRequestKey, apiWebsocketTimelineKey} {
		data := string(upstreamLogSection(t, c, key))
		if strings.Count(data, "<first>") != 2 || strings.Count(data, "Body:\nidentical request") != 2 {
			t.Fatalf("first release affected unrelated bodies in %s", key)
		}
	}
	b.Release()
	for _, key := range []string{apiRequestKey, apiWebsocketTimelineKey} {
		data := string(upstreamLogSection(t, c, key))
		if strings.Count(data, "<first>") != 2 || strings.Count(data, "<second>") != 2 || strings.Contains(data, "Body:\nidentical request") {
			t.Fatalf("wrong placeholders in %s", key)
		}
		if key == apiWebsocketTimelineKey && strings.Count(data, "identical request") != 4 {
			t.Fatal("a response was replaced as a request")
		}
	}
}

func TestUpstreamLogConcurrentReleaseAndAppend(t *testing.T) {
	c, ctx, cfg := upstreamLogFixture(t)
	ctrl := cliproxyexecutor.NewRequestBodyReleaseController(42, []byte("<released>"))
	c.Set(cliproxyexecutor.BodyReleaseControllerMetadataKey, ctrl)
	var group sync.WaitGroup
	for range 4 {
		group.Go(func() {
			for range 24 {
				RecordAPIRequest(ctx, cfg, UpstreamRequestLog{Body: []byte("body before release")})
				RecordAPIWebsocketRequest(ctx, cfg, UpstreamRequestLog{Body: []byte("body before release")})
				AppendAPIResponseChunk(ctx, cfg, []byte("data: stream"))
				AppendAPIWebsocketResponse(ctx, cfg, []byte("frame"))
				if value, _ := c.Get(apiResponseKey); value != nil {
					_ = bytes.Count(value.([]byte), []byte("stream"))
				}
			}
		})
	}
	group.Go(func() { ctrl.Release() })
	group.Wait()
	for _, key := range []string{apiRequestKey, apiWebsocketTimelineKey} {
		body := string(upstreamLogSection(t, c, key))
		if strings.Contains(body, "body before release") || strings.Count(body, "<released>") != 96 {
			t.Fatalf("late request retained body or lost entries in %s", key)
		}
	}
}

func BenchmarkUpstreamLogFrames(b *testing.B) {
	gin.SetMode(gin.TestMode)
	for _, kind := range []string{"sse", "websocket", "commercial"} {
		for _, count := range []int{128, 512} {
			b.Run(fmt.Sprintf("%s/%d", kind, count), func(b *testing.B) {
				data := bytes.Repeat([]byte("x"), 256)
				b.ReportAllocs()
				for b.Loop() {
					_, ctx, cfg := upstreamLogFixture(b)
					cfg.CommercialMode = kind == "commercial"
					for range count {
						if kind == "websocket" {
							AppendAPIWebsocketResponse(ctx, cfg, data)
						} else {
							AppendAPIResponseChunk(ctx, cfg, data)
						}
					}
				}
			})
		}
	}
}
