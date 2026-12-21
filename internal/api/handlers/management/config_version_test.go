package management

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

const versionPath = "/prefix/v0/management"
const initialYAML = "# fixture\nrequest-retry: 1\nunknown-field: 'keep'\n"

func versionRouter(t *testing.T) (*Handler, *gin.Engine) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(initialYAML), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	h := NewHandler(cfg, path, nil)
	t.Cleanup(func() {
		if err := h.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	router := gin.New()
	group := router.Group(versionPath, h.ConfigMutationMiddleware())
	group.GET("/config.yaml", h.GetConfigYAML)
	group.GET("/config", h.GetConfig)
	group.PUT("/config.yaml", h.PutConfigYAML)
	group.PATCH("/request-retry", h.Settings().PutRequestRetry)
	return h, router
}

func versionRequest(router http.Handler, method, path, body string, tags ...string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	r := httptest.NewRequest(method, versionPath+path, strings.NewReader(body))
	for _, tag := range tags {
		r.Header.Add("If-Match", tag)
	}
	router.ServeHTTP(w, r)
	return w
}

func TestConfigETagProtectsYAMLAndFieldUpdates(t *testing.T) {
	h, router := versionRouter(t)
	read := func() string {
		w := versionRequest(router, "GET", "/config.yaml", "")
		want := fmt.Sprintf(`"%x"`, sha256.Sum256(w.Body.Bytes()))
		if w.Code != 200 || w.Header().Get("ETag") != want || !strings.Contains(w.Header().Get("Access-Control-Expose-Headers"), "ETag") {
			t.Fatal("missing strong, browser-visible YAML version")
		}
		if got := versionRequest(router, "GET", "/config", "").Header().Get("ETag"); got != want {
			t.Fatal("config versions differ")
		}
		return want
	}
	first := read()
	for _, tag := range []string{"", "W/" + first, strings.Trim(first, `"`), `"other"`, "*," + `"other"`} {
		w := versionRequest(router, "PATCH", "/request-retry", `{"value":4}`, tag)
		if w.Code != 412 || w.Header().Get("ETag") != first || h.settings.draft.RequestRetry != 1 || h.currentConfig().RequestRetry != 1 {
			t.Fatalf("precondition %q failed: %d", tag, w.Code)
		}
	}
	w := versionRequest(router, "PATCH", "/request-retry", `{"value":2}`, `"a,b"`, first)
	if w.Code != 200 || w.Header().Get("ETag") != read() || read() == first {
		t.Fatalf("multi-tag update failed: %d %s", w.Code, w.Body)
	}
	stale := versionRequest(router, "PUT", "/config.yaml", "request-retry: 8\n", first)
	if stale.Code != 412 || stale.Header().Get("ETag") != read() || h.currentConfig().RequestRetry != 2 || strings.Contains(stale.Body.String(), "unknown-field") {
		t.Fatal("stale full update was not rejected safely")
	}
	updated := strings.Replace(initialYAML, ": 1", ": 5", 1)
	w = versionRequest(router, "PUT", "/config.yaml", updated, "*")
	if w.Code != 200 || w.Header().Get("ETag") != read() || versionRequest(router, "GET", "/config.yaml", "").Body.String() != updated {
		t.Fatalf("YAML round trip changed content: %s", w.Body)
	}
	w = versionRequest(router, "PUT", "/config.yaml", initialYAML)
	if w.Code != 200 || read() != first || h.settings.draft.RequestRetry != 1 {
		t.Fatal("legacy unconditional save failed")
	}
	if err := os.WriteFile(h.settings.path, []byte("# changed\n"+initialYAML), 0600); err != nil {
		t.Fatal(err)
	}
	if w := versionRequest(router, "PUT", "/config.yaml", updated, first); w.Code != 412 || w.Header().Get("ETag") == first {
		t.Fatal("comment-only edit was missed")
	}
}

func TestConfigETagConcurrentEditors(t *testing.T) {
	h, router := versionRouter(t)
	first := versionRequest(router, "GET", "/config.yaml", "").Header().Get("ETag")
	start := make(chan struct{})
	responses := make(chan *httptest.ResponseRecorder, 2)
	for _, value := range []int{2, 3} {
		go func() {
			<-start
			responses <- versionRequest(router, "PUT", "/config.yaml", fmt.Sprintf("request-retry: %d\n", value), first)
		}()
	}
	close(start)
	a, b := <-responses, <-responses
	if a.Code == 412 {
		a, b = b, a
	}
	if a.Code != 200 || b.Code != 412 || a.Header().Get("ETag") != b.Header().Get("ETag") {
		t.Fatalf("got %d and %d", a.Code, b.Code)
	}
	persisted, err := config.LoadConfig(h.settings.path)
	if err != nil || persisted.RequestRetry != h.currentConfig().RequestRetry || persisted.RequestRetry == 1 {
		t.Fatal("runtime/file diverged")
	}
}

func TestConfigETagRollbackAndDirectYAML(t *testing.T) {
	h, router := versionRouter(t)
	first := configETag([]byte(initialYAML))
	h.SetRuntimeConfigApplier(func(_ context.Context, cfg *config.Config) (config.RuntimeApplyResult, error) {
		if cfg.RequestRetry != 1 {
			return config.RuntimeApplyResult{}, errors.New("fixture error")
		}
		return config.RuntimeApplyResult{Applied: true}, nil
	})
	w := versionRequest(router, "PUT", "/config.yaml", "request-retry: 3\n", first)
	if w.Code != 500 || versionRequest(router, "GET", "/config.yaml", "").Header().Get("ETag") != first {
		t.Fatal("rollback changed original version")
	}
	for _, conditional := range []bool{false, true} {
		if err := os.WriteFile(h.settings.path, []byte(initialYAML), 0600); err != nil {
			t.Fatal(err)
		}
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		reader := &versionEditReader{Reader: bytes.NewReader([]byte("request-retry: 4\n")), path: h.settings.path}
		c.Request = httptest.NewRequest("PUT", "/config.yaml", reader)
		want := 409
		if conditional {
			want = 412
			c.Request.Header.Set("If-Match", first)
		}
		h.PutConfigYAML(c)
		got, _ := os.ReadFile(h.settings.path)
		if rec.Code != want || string(got) != "# external\n"+initialYAML || rec.Header().Get("ETag") != configETag(got) {
			t.Fatalf("changed during upload: %d", rec.Code)
		}
	}
}

func TestConfigETagFailedApplyKeepsExternalEdit(t *testing.T) {
	h, router := versionRouter(t)
	external := []byte("# external edit\nrequest-retry: 7\n")
	h.SetRuntimeConfigApplier(func(_ context.Context, cfg *config.Config) (config.RuntimeApplyResult, error) {
		if cfg.RequestRetry == 2 {
			if err := os.WriteFile(h.settings.path, external, 0600); err != nil {
				t.Fatal(err)
			}
			return config.RuntimeApplyResult{}, errors.New("failed apply")
		}
		return config.RuntimeApplyResult{Applied: true}, nil
	})
	w := versionRequest(router, "PUT", "/config.yaml", "request-retry: 2\n", configETag([]byte(initialYAML)))
	actual, _ := os.ReadFile(h.settings.path)
	if w.Code != 500 || !bytes.Equal(actual, external) || h.currentConfig().RequestRetry != 1 {
		t.Fatal("rollback replaced newer config")
	}
}

type versionEditReader struct {
	*bytes.Reader
	path string
}

func (r *versionEditReader) Read(p []byte) (int, error) {
	if r.path != "" {
		if err := os.WriteFile(r.path, []byte("# external\n"+initialYAML), 0600); err != nil {
			return 0, err
		}
		r.path = ""
	}
	return r.Reader.Read(p)
}

func TestConfigETagExternalEditBeforeRefresh(t *testing.T) {
	h, router := versionRouter(t)
	previousTag := configETag([]byte(initialYAML))
	edited := []byte("debug: true\n" + initialYAML)
	if err := os.WriteFile(h.settings.path, edited, 0600); err != nil {
		t.Fatal(err)
	}
	disk := versionRequest(router, "GET", "/config.yaml", "")
	diskTag := disk.Header().Get("ETag")
	if diskTag != configETag(edited) || !bytes.Equal(disk.Body.Bytes(), edited) {
		t.Fatal("YAML does not reflect the external edit")
	}
	snapshot := versionRequest(router, "GET", "/config", "")
	if snapshot.Header().Get("ETag") != previousTag || !strings.Contains(snapshot.Body.String(), `"debug":false`) {
		t.Error("published JSON was not paired with its own version")
	}
	for _, tags := range [][]string{{previousTag}, {diskTag}, {"*"}, nil} {
		w := versionRequest(router, "PATCH", "/request-retry", `{"value":4}`, tags...)
		want := http.StatusPreconditionFailed
		if len(tags) == 0 {
			want = http.StatusConflict
		}
		if w.Code != want || w.Header().Get("ETag") != diskTag {
			t.Fatalf("stale draft write returned %d, want %d", w.Code, want)
		}
		if h.settings.draft.RequestRetry != 1 || h.currentConfig().RequestRetry != 1 {
			t.Fatal("rejected update leaked into editable or published state")
		}
	}
	if current, err := os.ReadFile(h.settings.path); err != nil || !bytes.Equal(edited, current) {
		t.Fatal("field update overwrote an external edit")
	}
	reloaded, err := config.LoadConfig(h.settings.path)
	if err != nil {
		t.Fatal(err)
	}
	if err = h.SetConfig(reloaded); err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{`{"value":4}`, `{"value":5}`} {
		w := versionRequest(router, "PATCH", "/request-retry", body, diskTag)
		if w.Code != 200 {
			t.Fatalf("current draft failed: %d %s", w.Code, w.Body)
		}
		diskTag = versionRequest(router, "GET", "/config.yaml", "").Header().Get("ETag")
		if w.Header().Get("ETag") != diskTag || versionRequest(router, "GET", "/config", "").Header().Get("ETag") != diskTag {
			t.Fatal("field save did not advance the published version")
		}
	}
	saved, err := config.LoadConfig(h.settings.path)
	if err != nil || !saved.Debug || saved.RequestRetry != 5 {
		t.Fatal("field updates after reload did not preserve the external edit")
	}
}

func TestConfigETagDelayedReloadSnapshot(t *testing.T) {
	h, router := versionRouter(t)
	intermediate := []byte("debug: true\n" + initialYAML)
	if err := os.WriteFile(h.settings.path, intermediate, 0600); err != nil {
		t.Fatal(err)
	}
	stale, err := config.LoadConfig(h.settings.path)
	if err != nil {
		t.Fatal(err)
	}
	newer := []byte("# newer\nrequest-retry: 9\n")
	if err = os.WriteFile(h.settings.path, newer, 0600); err != nil {
		t.Fatal(err)
	}
	if err = h.SetConfig(stale); err != nil {
		t.Fatal(err)
	}
	if got := versionRequest(router, "GET", "/config", "").Header().Get("ETag"); got != configETag(intermediate) {
		t.Error("late hot reload adopted the next editor's version")
	}
	if w := versionRequest(router, "PATCH", "/request-retry", `{"value":7}`, configETag(newer)); w.Code != 412 {
		t.Fatalf("stale reload accepted field write: %d", w.Code)
	}
	// A complete replacement is based on the disk snapshot, not the stale draft.
	w := versionRequest(router, "PUT", "/config.yaml", "request-retry: 4\n", configETag(newer))
	if w.Code != 200 || h.currentConfig().RequestRetry != 4 || versionRequest(router, "GET", "/config", "").Header().Get("ETag") != w.Header().Get("ETag") {
		t.Fatalf("could not replace latest YAML: %d", w.Code)
	}
}
