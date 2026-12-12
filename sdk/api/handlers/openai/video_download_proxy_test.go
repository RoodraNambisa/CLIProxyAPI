package openai

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/gin-gonic/gin"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	coreexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

type videoPoolFixture struct {
	url         string
	selected    string
	unavailable bool
}

func (p *videoPoolFixture) Resolve(_ context.Context, a *coreauth.Auth) (coreauth.ResolvedProxy, error) {
	if p.selected == "" {
		p.selected = a.ID
	} else if a.ID != p.selected || p.unavailable {
		return coreauth.ResolvedProxy{}, errors.New("private proxy details")
	}
	return coreauth.ResolvedProxy{Source: "pool", BindingID: "video-fixture", URL: p.url}, nil
}

func (*videoPoolFixture) ReportFailure(_ context.Context, _ *coreauth.Auth, err error) error {
	return err
}

type videoPoolExecutor struct{ *xaiMediaCaptureExecutor }

func (e *videoPoolExecutor) Execute(ctx context.Context, a *coreauth.Auth, req coreexecutor.Request, opts coreexecutor.Options) (coreexecutor.Response, error) {
	if a.EffectiveProxyBindingID() != "video-fixture" {
		return coreexecutor.Response{}, errors.New("missing status lookup proxy")
	}
	resp, err := e.xaiMediaCaptureExecutor.Execute(ctx, a, req, opts)
	// Use plain HTTP only inside this test so the local forward proxy can inspect the request.
	resp.Payload = []byte(strings.ReplaceAll(string(resp.Payload), "https://example.test", "http://example.test"))
	return resp, err
}

func TestOpenAIVideoContentResolvesBoundProxy(t *testing.T) {
	for _, unavailable := range []bool{false, true} {
		name := "forward"
		if unavailable {
			name = "pool unavailable"
		}
		t.Run(name, func(t *testing.T) {
			var forwarded, direct atomic.Int32
			proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				forwarded.Add(1)
				if r.URL.Host != "example.test" || r.URL.Path != "/video.mp4" || r.Header.Get("Range") != "bytes=1-3" || r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" {
					t.Error("incorrect proxy request")
				}
				w.Header().Set("Content-Type", "video/mp4")
				w.Header().Set("Content-Range", "bytes 1-3/9")
				w.WriteHeader(206)
				_, _ = io.WriteString(w, "abc")
			}))
			defer proxy.Close()
			capture := &xaiMediaCaptureExecutor{}
			_, h := newXAIMediaTestHandlers(t, capture, defaultXAIVideosModel)
			h.AuthManager.RegisterExecutor(&videoPoolExecutor{capture})
			h.AuthManager.SetProxyResolver(&videoPoolFixture{url: proxy.URL, unavailable: unavailable})
			router := gin.New()
			router.GET("/openai/v1/videos/:video_id/content", h.VideosContent)
			ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", videoDownloadTransport(func(*http.Request) (*http.Response, error) {
				direct.Add(1)
				return nil, errors.New("unexpected direct download")
			}))
			req := httptest.NewRequestWithContext(ctx, "GET", "/openai/v1/videos/fixture/content", nil)
			req.Header.Set("Range", "bytes=1-3")
			req.Header.Set("Authorization", "Bearer fixture")
			req.Header.Set("Cookie", "fixture=1")
			w := httptest.NewRecorder()
			router.ServeHTTP(w, req)
			if direct.Load() != 0 {
				t.Fatalf("bypassed the credential proxy %d time(s)", direct.Load())
			}
			if unavailable {
				if w.Code != 503 || forwarded.Load() != 0 || strings.Contains(w.Body.String(), "private") {
					t.Fatalf("unexpected proxy error %d %s", w.Code, w.Body)
				}
			} else if w.Code != 206 || forwarded.Load() != 1 || w.Body.String() != "abc" || w.Header().Get("Content-Range") != "bytes 1-3/9" {
				t.Fatalf("wrong download via proxy %d %s", w.Code, w.Body)
			}
		})
	}
}
