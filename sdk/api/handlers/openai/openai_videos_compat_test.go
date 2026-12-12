package openai

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
	"github.com/tidwall/gjson"
)

type videoDownloadTransport func(*http.Request) (*http.Response, error)

func (f videoDownloadTransport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestOpenAIVideoLifecycle(t *testing.T) {
	capture := &xaiMediaCaptureExecutor{}
	model := "team/" + xaiVideos15LiteModel
	_, handler := newXAIMediaTestHandlers(t, capture, model, defaultXAIVideosModel)
	router := gin.New()
	router.Use(func(c *gin.Context) { c.Set("apiKey", "fixture-client") })
	router.POST("/openai/v1/videos", handler.VideosCreate)
	router.GET("/openai/v1/videos/:video_id", handler.VideosRetrieve)
	router.GET("/openai/v1/videos/:video_id/content", handler.VideosContent)
	router.GET("/v1/videos/:request_id", handler.XAIVideosRetrieve)
	router.POST("/v1/videos/generations", handler.XAIVideosGenerations)
	called := 0
	ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", videoDownloadTransport(func(r *http.Request) (*http.Response, error) {
		called++
		if r.URL.Host != "example.test" || r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" || r.Header.Get("Range") != "bytes=0-2" {
			t.Fatal("bad content request")
		}
		return &http.Response{StatusCode: 206, Header: http.Header{"Content-Type": {"video/mp4"}, "Content-Range": {"bytes 0-2/100"}, "Set-Cookie": {"private"}}, Body: io.NopCloser(strings.NewReader("\x00\x01\x02"))}, nil
	}))
	perform := func(method, path, body string, code int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequestWithContext(ctx, method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer fixture")
		req.Header.Set("Cookie", "test=fixture")
		req.Header.Set("Range", "bytes=0-2")
		rr := httptest.NewRecorder()
		router.ServeHTTP(rr, req)
		if rr.Code != code {
			t.Fatalf("%s %d: %s", path, rr.Code, rr.Body)
		}
		return rr
	}
	rr := perform("POST", openAIVideosPath, `{"model":"`+model+`","prompt":"fixture","seconds":"6","size":"1280x720","resolution":"1080p"}`, 200)
	id := gjson.Get(rr.Body.String(), "id").String()
	if id == "" || gjson.Get(rr.Body.String(), "object").String() != "video" || gjson.Get(rr.Body.String(), "model").String() != xaiVideos15LiteModel {
		t.Fatal(rr.Body)
	}
	path := openAIVideosPath + "/" + id
	rr = perform("GET", path, "", 200)
	if gjson.Get(rr.Body.String(), "status").String() != "completed" || gjson.Get(rr.Body.String(), "model").String() != xaiVideos15LiteModel {
		t.Fatal(rr.Body)
	}
	perform("GET", "/v1/videos/"+id, "", 200)
	perform("GET", path+"/content?variant=thumbnail", "", 400)
	rr = perform("GET", path+"/content", "", 206)
	if rr.Body.String() != "\x00\x01\x02" || rr.Header().Get("Content-Range") != "bytes 0-2/100" || rr.Header().Get("Set-Cookie") != "" || called != 1 {
		t.Fatal("download changed")
	}
	capture.mu.Lock()
	defer capture.mu.Unlock()
	if len(capture.authIDs) != 4 || capture.authIDs[0] == "" {
		t.Fatal("wrong request count")
	}
	for i, id := range capture.authIDs {
		if id != capture.authIDs[0] || capture.models[i] != model {
			t.Fatalf("lost binding %d", i)
		}
	}
	first := gjson.ParseBytes(capture.payloads[0])
	if first.Get("aspect_ratio").String() != "16:9" || first.Get("duration").Int() != 6 || first.Get("resolution").String() != "1080p" {
		t.Fatal("wrong projection")
	}
}

func TestOpenAIVideoTTLIsolation(t *testing.T) {
	_, handler := newXAIMediaTestHandlers(t, &xaiMediaCaptureExecutor{}, defaultXAIVideosModel)
	if handler.videoAuthBindingTTL() != 3*time.Hour {
		t.Fatal("legacy TTL lost")
	}
	cfg := &sdkconfig.SDKConfig{VideoResultAuthCacheTTL: "45m"}
	handler.UpdateClients(cfg)
	if handler.videoAuthBindingTTL() != 45*time.Minute {
		t.Fatal("config not reloaded")
	}
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Set("apiKey", "one")
	handler.bindVideoAuthID(c, "id", "a", defaultXAIVideosModel)
	key := videoKey(c, "id")
	binding, ok := handler.videoBindings.getBinding(key)
	if !ok || time.Until(binding.expiresAt) > 45*time.Minute || time.Until(binding.expiresAt) < 44*time.Minute {
		t.Fatal("TTL ignored")
	}
	c.Set("apiKey", "two")
	if _, ok = handler.videoBindings.getBinding(videoKey(c, "id")); ok {
		t.Fatal("cross-client binding")
	}
	binding.expiresAt = time.Now().Add(-time.Second)
	handler.videoBindings.put(binding)
	if _, ok = handler.videoBindings.getBinding(key); ok {
		t.Fatal("stale binding")
	}
	for i := range maxVideoBindings + 2 {
		handler.bindVideoAuthID(c, fmt.Sprint(i), "a", defaultXAIVideosModel)
	}
	if handler.videoBindings.order.Len() != maxVideoBindings || len(handler.videoBindings.entries) != maxVideoBindings {
		t.Fatal("unbounded bindings")
	}
}

func TestOpenAIVideoFormAndAliases(t *testing.T) {
	form := url.Values{"prompt": {"test"}, "model": {"sora-2"}, "reference_image_urls[]": {"data:image/png;base64,YWJj", `["https://fixture.invalid/a"]`}}
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("POST", openAIVideosPath, strings.NewReader(form.Encode()))
	c.Request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	raw, err := readVideosCreateRequest(c)
	if err != nil {
		t.Fatal(err)
	}
	data, meta, err := buildXAIVideosCreateRequest(raw, "sora-2")
	if err != nil || meta.UpstreamModel != defaultXAIVideosModel || gjson.GetBytes(data, "reference_images.#").Int() != 2 || gjson.GetBytes(data, "reference_images.0.url").String() != "data:image/png;base64,YWJj" {
		t.Fatalf("bad form %s %v", data, err)
	}
	for _, bad := range []string{"file:///test", "http://127.0.0.1/video", "https://[::1]/", "https://192.168.2.1/test", "https://user:pw@example.test/v", "javascript:test"} {
		if _, err := xaiVideoContentURLFromPayload([]byte(`{"video":{"url":"` + bad + `"}}`)); err == nil {
			t.Fatal("unsafe content URL accepted")
		}
	}
}
