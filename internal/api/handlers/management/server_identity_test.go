package management

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"golang.org/x/crypto/bcrypt"
)

func checkServerIdentity(t *testing.T, identity serverIdentity, persistent bool) {
	t.Helper()
	parsed, errParse := uuid.Parse(identity.ID)
	if errParse != nil || parsed == uuid.Nil || parsed.Version() != 4 || parsed.Variant() != uuid.RFC4122 || parsed.String() != identity.ID || identity.Persistent != persistent {
		t.Fatalf("unexpected identity %+v", identity)
	}
}

func TestServerIdentityDoesNotAcceptAnotherTemporaryService(t *testing.T) {
	first, second := &Handler{}, &Handler{}
	previous := first.activeServerIdentity()
	checkServerIdentity(t, previous, false)
	if first.activeServerIdentity() != previous {
		t.Fatal("the same service changed identity")
	}
	var touched bool
	router := gin.New()
	router.POST("/v0/management/operation", second.serveAuthenticatedManagement, func(c *gin.Context) { touched = true; c.Status(204) })
	r := httptest.NewRequest("POST", "/v0/management/operation", nil)
	r.Header.Set(ExpectedServerIDHeader, previous.ID)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, r)
	if touched || w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), "server_id_mismatch") {
		t.Fatalf("foreign operation: status %d reached handler %v", w.Code, touched)
	}
	r.Header.Set(ExpectedServerIDHeader, second.activeServerIdentity().ID)
	w = httptest.NewRecorder()
	router.ServeHTTP(w, r)
	if !touched || w.Code != 204 {
		t.Fatal("matching request was refused")
	}
}

func TestServerIdentityConcurrentCreationAndReload(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	const yaml = "port: 8317\n# untouched\n"
	if errWrite := os.WriteFile(path, []byte(yaml), 0o600); errWrite != nil {
		t.Fatal(errWrite)
	}
	const handlers = 20
	all := make([]*Handler, handlers)
	results := make(chan serverIdentity, handlers*4)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for index := range all {
		h := &Handler{settings: configurationStore{path: path}}
		all[index] = h
		for range 4 {
			wg.Go(func() { <-start; results <- h.activeServerIdentity() })
		}
	}
	close(start)
	wg.Wait()
	close(results)
	want := all[0].activeServerIdentity()
	checkServerIdentity(t, want, true)
	for got := range results {
		if got != want {
			t.Fatalf("simultaneous handlers disagree: %+v and %+v", want, got)
		}
	}
	root := filepath.Join(dir, serverIdentityDirectory)
	files, errList := os.ReadDir(root)
	if errList != nil || len(files) != 1 || files[0].Name() != serverIdentityFile {
		t.Fatalf("unexpected state files: %v %v", files, errList)
	}
	idFile := filepath.Join(root, serverIdentityFile)
	info, errStat := os.Stat(idFile)
	if errStat != nil || runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
		t.Fatal("unsafe mode", errStat)
	}
	if raw, errRead := os.ReadFile(path); errRead != nil || string(raw) != yaml {
		t.Fatal("modified YAML", errRead)
	}
	if got := loadServerIdentity(filepath.Join(dir, "different.yaml")); got != want {
		t.Fatal("lost identity after restart")
	}
	if other := loadServerIdentity(filepath.Join(t.TempDir(), "config.yaml")); other.ID == want.ID {
		t.Fatal("different directories shared an ID")
	}
	if errWrite := os.WriteFile(idFile, []byte("unreadable after load"), 0o600); errWrite != nil {
		t.Fatal(errWrite)
	}
	if errSet := all[0].SetConfig(&config.Config{Port: 9000}); errSet != nil {
		t.Fatal(errSet)
	}
	if got := all[0].activeServerIdentity(); got != want {
		t.Fatal("reloaded identity during operation")
	}
	checkServerIdentity(t, loadServerIdentity(path), false)
}

func TestServerIdentityRefusesCorruptOrUnsafeRecords(t *testing.T) {
	for _, value := range []string{"", "not-a-uuid", uuid.Nil.String(), "d9428888-122b-11e1-b85c-61cd3cbb3210", "12345678-abcd-4321-0000-abcdefabc123", strings.Repeat("x", 100), "urn:uuid:" + uuid.NewString()} {
		dir := t.TempDir()
		root := filepath.Join(dir, serverIdentityDirectory)
		if errMkdir := os.Mkdir(root, 0o700); errMkdir != nil {
			t.Fatal(errMkdir)
		}
		record := filepath.Join(root, serverIdentityFile)
		if errWrite := os.WriteFile(record, []byte(value), 0o600); errWrite != nil {
			t.Fatal(errWrite)
		}
		h := &Handler{settings: configurationStore{path: filepath.Join(dir, "config.yaml")}}
		checkServerIdentity(t, h.activeServerIdentity(), false)
		if raw, errRead := os.ReadFile(record); errRead != nil || string(raw) != value {
			t.Fatal("overwrote corrupt identity", errRead)
		}
	}
	for _, name := range []string{"file-symlink", "directory-symlink", "non-regular", "blocked", "no-path"} {
		t.Run(name, func(t *testing.T) {
			dir, outside := t.TempDir(), t.TempDir()
			root := filepath.Join(dir, serverIdentityDirectory)
			path := filepath.Join(dir, "config.yaml")
			switch name {
			case "no-path":
				path = ""
			case "blocked":
				if errWrite := os.WriteFile(root, []byte("occupied"), 0o600); errWrite != nil {
					t.Fatal(errWrite)
				}
			case "non-regular":
				if errMkdir := os.MkdirAll(filepath.Join(root, serverIdentityFile), 0o700); errMkdir != nil {
					t.Fatal(errMkdir)
				}
			default:
				link := root
				if name == "file-symlink" {
					if errMkdir := os.Mkdir(root, 0o700); errMkdir != nil {
						t.Fatal(errMkdir)
					}
					link = filepath.Join(root, serverIdentityFile)
				}
				if errLink := os.Symlink(outside, link); errLink != nil {
					t.Skip("symlinks unavailable")
				}
			}
			h := &Handler{settings: configurationStore{path: path}}
			first := h.activeServerIdentity()
			checkServerIdentity(t, first, false)
			if h.activeServerIdentity() != first {
				t.Fatal("temporary identity changed on the same handler")
			}
			peer := &Handler{settings: configurationStore{path: path}}
			if peer.activeServerIdentity() == first {
				t.Fatal("temporary identity leaked between handlers")
			}
			if entries, errRead := os.ReadDir(outside); errRead != nil || len(entries) != 0 {
				t.Fatal("identity escaped config directory")
			}
		})
	}
}

func TestServerIdentityReadOnlyDirectory(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Unix permissions")
	}
	dir := t.TempDir()
	root := filepath.Join(dir, serverIdentityDirectory)
	if errMkdir := os.Mkdir(root, 0o500); errMkdir != nil {
		t.Fatal(errMkdir)
	}
	t.Cleanup(func() { _ = os.Chmod(root, 0o700) })
	if errProbe := os.WriteFile(filepath.Join(root, "probe"), nil, 0o600); errProbe == nil {
		t.Skip("write permission not enforced")
	}
	path := filepath.Join(dir, "config.yaml")
	checkServerIdentity(t, loadServerIdentity(path), false)
	if errChmod := os.Chmod(root, 0o700); errChmod != nil {
		t.Fatal(errChmod)
	}
	id := uuid.NewString()
	if errWrite := os.WriteFile(filepath.Join(root, serverIdentityFile), []byte(strings.ToUpper(id)+"\r\n"), 0o400); errWrite != nil {
		t.Fatal(errWrite)
	}
	if errChmod := os.Chmod(root, 0o500); errChmod != nil {
		t.Fatal(errChmod)
	}
	if got := loadServerIdentity(path); !got.Persistent || got.ID != id {
		t.Fatal("valid read-only record not adopted")
	}
}

func TestServerIdentityAuthorizedSnapshotAndPrecondition(t *testing.T) {
	dir := t.TempDir()
	hash, errHash := bcrypt.GenerateFromPassword([]byte("fixture-hash"), bcrypt.MinCost)
	if errHash != nil {
		t.Fatal(errHash)
	}
	cfg := &config.Config{}
	cfg.RemoteManagement.SecretKey = string(hash)
	h := &Handler{settings: configurationStore{draft: cfg, path: filepath.Join(dir, "cfg.yaml")}, access: managementAccess{envSecret: "fixture-env", localPassword: "fixture-local", failed: map[string]*attemptInfo{}}}
	engine := gin.New()
	g := engine.Group("/console/v0/management", h.Middleware())
	g.GET("/server/server-id", h.GetServerID)
	var mutations atomic.Int32
	mutate := func(c *gin.Context) {
		mutations.Add(1)
		setConfigETag(c, `"next"`)
		c.JSON(200, gin.H{"ok": true})
	}
	g.PATCH("/debug", mutate)
	g.GET("/codex-auth-url", mutate)
	g.POST("/oauth-callback", func(c *gin.Context) { c.Status(200) })
	engine.GET("/unprotected", h.GetServerID)
	request := func(method, path, key string, expected ...string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, "/console/v0/management"+path, nil)
		r.RemoteAddr = "127.0.0.1:9123"
		if key == "remote" {
			r.RemoteAddr = "192.0.2.1:9123"
		}
		if key == "fixture-env" {
			r.Header.Set("X-Management-Key", key)
		} else if key != "" {
			r.Header.Set("Authorization", "Bearer "+key)
		}
		for _, id := range expected {
			r.Header.Add(ExpectedServerIDHeader, id)
		}
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, r)
		return w
	}
	const idPath = "/server/server-id"
	for _, key := range []string{"", "bad", "remote"} {
		w := request("GET", idPath, key, "mismatch")
		if (w.Code != 401 && w.Code != 403) || w.Header().Get(ServerIDHeader) != "" || strings.Contains(w.Body.String(), "server-id") {
			t.Fatalf("unauthorized response: %d", w.Code)
		}
	}
	if _, errStat := os.Stat(filepath.Join(dir, serverIdentityDirectory)); !errors.Is(errStat, os.ErrNotExist) {
		t.Fatal("unauthorized request initialized identity")
	}
	w := httptest.NewRecorder()
	engine.ServeHTTP(w, httptest.NewRequest("GET", "/unprotected", nil))
	if w.Code != 403 || w.Header().Get(ServerIDHeader) != "" {
		t.Fatal("unguarded route leaked identity")
	}
	var identity serverIdentity
	for _, key := range []string{"fixture-local", "fixture-env", "fixture-hash"} {
		w = request("GET", idPath, key)
		var got serverIdentity
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &got) != nil || w.Header().Get(ServerIDHeader) != got.ID || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatal("request snapshot mismatch", w.Code)
		}
		checkServerIdentity(t, got, true)
		if identity.ID != "" && got != identity {
			t.Fatal("identity varies by auth method")
		}
		identity = got
	}
	for _, headers := range [][]string{{"wrong"}, {""}, {identity.ID, identity.ID}, {identity.ID + ", " + uuid.NewString()}} {
		w = request("PATCH", "/debug", "fixture-env", headers...)
		if w.Code != 409 || w.Header().Get(ServerIDHeader) != identity.ID || !strings.Contains(w.Body.String(), "server_id_mismatch") || mutations.Load() != 0 {
			t.Fatal("stale mutation reached handler", w.Code)
		}
	}
	if w = request("GET", "/codex-auth-url", "fixture-env", uuid.NewString()); w.Code != 409 || mutations.Load() != 0 {
		t.Fatal("GET started a side effect")
	}
	for _, headers := range [][]string{nil, {strings.ToUpper(identity.ID)}} {
		w = request("PATCH", "/debug", "fixture-env", headers...)
		if w.Code != 200 || w.Header().Get(ServerIDHeader) != identity.ID || w.Header().Get("ETag") != `"next"` {
			t.Fatal("legacy or matching write failed")
		}
	}
	if mutations.Load() != 2 {
		t.Fatal("wrong mutation count")
	}
	w = request("POST", "/oauth-callback", "fixture-env")
	if w.Code != 200 || w.Header().Get(ServerIDHeader) != "" {
		t.Fatal("callback exposed identity")
	}
}

// Independent startup processes must all adopt the published record. This
// also catches implementations that use only an in-process mutex.
func TestServerIdentityConcurrentProcesses(t *testing.T) {
	const childKey = "CPA_TEST_SERVER_ID_CHILD"
	if name := os.Getenv(childKey); name != "" {
		got := loadServerIdentity("config.yaml")
		checkServerIdentity(t, got, true)
		if errWrite := os.WriteFile(filepath.Base(name), []byte(got.ID), 0o600); errWrite != nil {
			t.Fatal(errWrite)
		}
		return
	}
	binary, errBinary := os.Executable()
	if errBinary != nil {
		t.Fatal(errBinary)
	}
	dir := t.TempDir()
	start := make(chan struct{})
	var wg sync.WaitGroup
	children := []string{"first", "second", "third"}
	for _, name := range children {
		wg.Go(func() {
			child := exec.CommandContext(t.Context(), binary, "-test.run=^TestServerIdentityConcurrentProcesses$")
			child.Dir = dir
			child.Env = []string{childKey + "=" + name, "TMPDIR=" + dir, "GOMAXPROCS=3", "HOME=" + dir}
			<-start
			if output, errRun := child.CombinedOutput(); errRun != nil {
				t.Errorf("child process: %v %s", errRun, output)
			}
		})
	}
	close(start)
	wg.Wait()
	want := loadServerIdentity(filepath.Join(dir, "config.yaml"))
	checkServerIdentity(t, want, true)
	for _, name := range children {
		raw, errRead := os.ReadFile(filepath.Join(dir, name))
		if errRead != nil || string(raw) != want.ID {
			t.Fatalf("child %s did not see the published ID: %v", name, errRead)
		}
	}
}

func TestServerIdentityTemporarySnapshot(t *testing.T) {
	h := &Handler{settings: configurationStore{draft: &config.Config{}}, access: managementAccess{envSecret: "temporary-fixture"}}
	engine := gin.New()
	engine.GET("/v0/management/server/server-id", h.Middleware(), h.GetServerID)
	for range 2 {
		r := httptest.NewRequest("GET", "/v0/management/server/server-id", nil)
		r.RemoteAddr = "127.0.0.1:8000"
		r.Header.Set("X-Management-Key", "temporary-fixture")
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, r)
		var body serverIdentity
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &body) != nil || w.Header().Get(ServerIDHeader) != body.ID || !strings.Contains(w.Body.String(), `"persistent":false`) {
			t.Fatal("temporary identity not reported")
		}
		checkServerIdentity(t, body, false)
	}
}
