package store

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"golang.org/x/text/encoding/unicode"
)

type mirrorObjectFixture struct {
	mu            sync.Mutex
	data          []byte
	etag          string
	reads, writes int
	conditions    []string
	fail          int
	noTag         bool
	seedWinner    []byte
}

func (f *mirrorObjectFixture) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == "GET" && r.URL.Query().Has("location") {
		w.Header().Set("Content-Type", "application/xml")
		_, _ = io.WriteString(w, "<LocationConstraint>us-east-1</LocationConstraint>")
		return
	}
	if r.URL.Path != "/test-bucket/team/config/config.yaml" {
		w.WriteHeader(400)
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	switch r.Method {
	case http.MethodGet:
		f.reads++
		if f.data == nil {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(404)
			_, _ = io.WriteString(w, "<Error><Code>NoSuchKey</Code><Message>Missing</Message></Error>")
			return
		}
		w.Header().Set("Content-Type", "application/x-yaml")
		w.Header().Set("Last-Modified", time.Unix(10000, 0).UTC().Format(http.TimeFormat))
		if !f.noTag {
			w.Header().Set("ETag", f.etag)
		}
		_, _ = w.Write(f.data)
	case http.MethodPut:
		f.writes++
		create, match := r.Header.Get("If-None-Match"), r.Header.Get("If-Match")
		f.conditions = append(f.conditions, create+match)
		if f.seedWinner != nil {
			f.data, f.etag, f.seedWinner = f.seedWinner, `"won"`, nil
		}
		if f.fail != 0 {
			w.WriteHeader(f.fail)
			_, _ = io.WriteString(w, "sensitive-placeholder")
			return
		}
		if (f.data == nil && create != "*") || (f.data != nil && (match != f.etag || match == "")) {
			w.WriteHeader(412)
			return
		}
		data, err := io.ReadAll(r.Body)
		if err != nil || r.Header.Get("Content-Type") != "application/x-yaml" {
			w.WriteHeader(400)
			return
		}
		f.data = data
		f.etag = fmt.Sprintf(`"object-%d"`, f.writes)
		if !f.noTag {
			w.Header().Set("ETag", f.etag)
		}
		w.WriteHeader(200)
	default:
		w.WriteHeader(405)
	}
}

func (f *mirrorObjectFixture) store(t *testing.T) *ObjectTokenStore {
	t.Helper()
	server := httptest.NewServer(f)
	t.Cleanup(server.Close)
	s := newObjectTokenStoreForServer(t, server.URL)
	s.cfg.Prefix = "team"
	return s
}

func (f *mirrorObjectFixture) check(t *testing.T, data []byte, reads, writes int, want ...string) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if !bytes.Equal(f.data, data) || f.reads != reads || f.writes != writes || strings.Join(f.conditions, ";") != strings.Join(want, ";") {
		t.Fatalf("unexpected object bytes or preconditions, %d reads, %d writes, %q", f.reads, f.writes, f.conditions)
	}
}

func TestConfigMirrorObjectRoundTrip(t *testing.T) {
	for _, format := range []string{"utf8", "utf16le", "utf16be"} {
		t.Run(format, func(t *testing.T) {
			data := []byte(mirrorDocument)
			if format != "utf8" {
				order := unicode.LittleEndian
				if format == "utf16be" {
					order = unicode.BigEndian
				}
				var err error
				data, err = unicode.UTF16(order, unicode.UseBOM).NewEncoder().Bytes(bytes.TrimPrefix(data, []byte("\xef\xbb\xbf")))
				if err != nil {
					t.Fatal(err)
				}
			}
			f := &mirrorObjectFixture{data: data, etag: `"old"`}
			s := f.store(t)
			if err := s.syncConfigFromBucket(t.Context(), ""); err != nil {
				t.Fatal(err)
			}
			requireMirrorBytes(t, s.configPath, data)
			if err := s.PersistConfig(t.Context()); err != nil {
				t.Fatal(err)
			}
			f.check(t, data, 1, 0)
			if err := config.SaveConfigPreserveCommentsUpdateNestedScalar(s.configPath, []string{"note"}, "007"); err != nil {
				t.Fatal(err)
			}
			updated, err := os.ReadFile(s.configPath)
			if err != nil || bytes.Equal(updated, data) {
				t.Fatal("missing scalar update")
			}
			if err = s.PersistConfig(t.Context()); err != nil {
				t.Fatal(err)
			}
			f.check(t, updated, 1, 1, `"old"`)
			reopened := f.store(t)
			if err = reopened.syncConfigFromBucket(t.Context(), ""); err != nil {
				t.Fatal(err)
			}
			requireMirrorBytes(t, reopened.configPath, updated)
			if err = os.WriteFile(s.configPath, data, 0600); err != nil {
				t.Fatal(err)
			}
			if err = s.PersistConfig(t.Context()); err != nil {
				t.Fatal(err)
			}
			f.check(t, data, 2, 2, `"old"`, `"object-1"`)
		})
	}
}

func TestConfigMirrorObjectConcurrentSeedAndStaleWriter(t *testing.T) {
	original := []byte(mirrorDocument)
	f := &mirrorObjectFixture{seedWinner: original}
	a := f.store(t)
	b := f.store(t)
	if err := a.syncConfigFromBucket(t.Context(), fixtureConfigPath(t, []byte("debug: false\n"))); err != nil {
		t.Fatal(err)
	}
	requireMirrorBytes(t, a.configPath, original)
	f.check(t, original, 2, 1, "*")
	if err := b.syncConfigFromBucket(t.Context(), ""); err != nil {
		t.Fatal(err)
	}
	edited := bytes.Replace(original, []byte("archive only"), []byte("editor A"), 1)
	if err := os.WriteFile(a.configPath, edited, 0600); err != nil {
		t.Fatal(err)
	}
	if err := a.PersistConfig(t.Context()); err != nil {
		t.Fatal(err)
	}
	stale := bytes.Replace(original, []byte("request-retry: 1"), []byte("request-retry: 2"), 1)
	if err := os.WriteFile(b.configPath, stale, 0600); err != nil {
		t.Fatal(err)
	}
	if err := b.PersistConfig(t.Context()); !errors.Is(err, errRemoteConfigChanged) {
		t.Fatalf("stale writer accepted: %v", err)
	}
	f.check(t, edited, 3, 3, "*", `"won"`, `"won"`)
	requireMirrorBytes(t, b.configPath, stale)
}

func TestConfigMirrorObjectInvalidStreamAndETag(t *testing.T) {
	good := []byte(mirrorDocument)
	for name, fixture := range map[string]*mirrorObjectFixture{
		"malformed": {data: []byte("debug: true\n---\nvalue: [sensitive-placeholder"), etag: `"old"`},
		"weak":      {data: good, etag: `W/"unsafe"`},
		"missing":   {data: good, noTag: true},
		"wildcard":  {data: good, etag: "*"},
	} {
		t.Run(name, func(t *testing.T) {
			store := fixture.store(t)
			if err := os.WriteFile(store.configPath, []byte("debug: false\n"), 0600); err != nil {
				t.Fatal(err)
			}
			if err := store.syncConfigFromBucket(t.Context(), ""); err == nil || strings.Contains(err.Error(), "sensitive-placeholder") {
				t.Fatalf("invalid mirror accepted or reflected: %v", err)
			}
			requireMirrorBytes(t, store.configPath, []byte("debug: false\n"))
		})
	}
	f := &mirrorObjectFixture{fail: 412}
	s := f.store(t)
	if err := s.syncConfigFromBucket(t.Context(), fixtureConfigPath(t, good)); !errors.Is(err, errRemoteConfigChanged) {
		t.Fatal("unbounded or ignored seed conflicts")
	}
	if _, err := os.Stat(s.configPath); !os.IsNotExist(err) {
		t.Fatal("a rejected seed was installed")
	}
	f.check(t, nil, 3, 3, "*", "*", "*")
}

func TestConfigMirrorObjectRejectedAndUncertainUpload(t *testing.T) {
	for _, status := range []int{400, 503, 0} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			data := []byte(mirrorDocument)
			f := &mirrorObjectFixture{data: data, etag: `"original"`, fail: status}
			s := f.store(t)
			if err := s.syncConfigFromBucket(t.Context(), ""); err != nil {
				t.Fatal(err)
			}
			f.mu.Lock()
			f.noTag = status == 0
			f.mu.Unlock()
			updated := append(bytes.Clone(data), '\n')
			if err := os.WriteFile(s.configPath, updated, 0600); err != nil {
				t.Fatal(err)
			}
			err := s.PersistConfig(t.Context())
			if err == nil || strings.Contains(err.Error(), "sensitive-placeholder") || strings.Contains(err.Error(), "X-Amz-") {
				t.Fatalf("unsafe upload error: %v", err)
			}
			if !bytes.Equal(s.configMirror.base.data, data) || s.configMirror.base.etag != `"original"` {
				t.Fatal("advanced uncertain version")
			}
			if status == 0 {
				data = updated
			}
			f.check(t, data, 1, 1, `"original"`)
			requireMirrorBytes(t, s.configPath, updated)
		})
	}
}

func TestConfigMirrorReconcileAfterLostAck(t *testing.T) {
	for _, tc := range []string{"same", "newer", "revert", "conflict", "retry-read"} {
		t.Run(tc, func(t *testing.T) {
			original := []byte("request-retry: 1\n---\narchive: original\n")
			second := []byte("request-retry: 2\n---\narchive: second\n")
			newer := []byte("request-retry: 3\n---\narchive: newer\n")
			peer := []byte("request-retry: 2\n---\narchive: peer\n")
			f := &mirrorObjectFixture{data: original, etag: `"v1"`}
			s := f.store(t)
			if err := s.syncConfigFromBucket(t.Context(), ""); err != nil {
				t.Fatal(err)
			}
			save := func(body []byte) error {
				if err := os.WriteFile(s.configPath, body, 0600); err != nil {
					t.Fatal(err)
				}
				return s.PersistConfig(t.Context())
			}
			f.mu.Lock()
			f.noTag = true
			f.mu.Unlock()
			if save(second) == nil {
				t.Fatal("claimed success on lost acknowledgement")
			}
			f.check(t, second, 1, 1, `"v1"`)
			if tc == "retry-read" && save(newer) == nil {
				t.Fatal("accepted unversioned read")
			}
			f.mu.Lock()
			f.noTag = false
			if tc == "conflict" {
				f.data = peer
				f.etag = `"v3"`
			}
			f.mu.Unlock()
			switch tc {
			case "conflict":
				if err := save(newer); !errors.Is(err, errRemoteConfigChanged) {
					t.Fatal(err)
				}
				f.check(t, peer, 2, 1, `"v1"`)
			case "same":
				if err := save(second); err != nil {
					t.Fatal(err)
				}
				f.check(t, second, 2, 1, `"v1"`)
			default:
				reads := 2
				if tc == "retry-read" {
					reads++
				}
				if tc == "revert" {
					newer = original
				}
				if err := save(newer); err != nil {
					t.Fatal(err)
				}
				f.check(t, newer, reads, 2, `"v1"`, `"object-1"`)
			}
		})
	}
}
