package store

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

// Finish the first request on the server after the client has timed out and
// the recovery GET has already returned the old version. No sleeps are used.
func TestConfigMirrorLateConditionalUpload(t *testing.T) {
	for _, mode := range []string{"same", "revert", "newer", "peer", "not-committed", "normalized"} {
		t.Run(mode, func(t *testing.T) {
			old := []byte("request-retry: 1\n---\narchive: old\n")
			attempt := []byte("request-retry: 2\n---\narchive: second\n")
			next := []byte("request-retry: 3\n---\narchive: next\n")
			peer := []byte("request-retry: 2\n---\narchive: peer\n")
			switch mode {
			case "same":
				next = attempt
			case "revert":
				next = old
			case "normalized":
				attempt = []byte("remote-management:\n  secret-key: demo-only\n---\narchive: second\n")
				next = attempt
			}
			f := &mirrorObjectFixture{data: old, etag: `"base"`}
			received, proceed, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(proceed) })
			var uploads atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPut {
					if uploads.Add(1) == 1 {
						body, errRead := io.ReadAll(r.Body)
						if errRead != nil {
							t.Error(errRead)
							return
						}
						close(received)
						<-proceed
						defer close(finished)
						if mode == "not-committed" {
							w.WriteHeader(http.StatusServiceUnavailable)
							return
						}
						if mode == "peer" {
							body = peer
						}
						r.Body = io.NopCloser(bytes.NewReader(body))
					} else {
						release()
						<-finished
					}
				}
				f.ServeHTTP(w, r)
			}))
			defer server.Close()
			defer release()
			s := newObjectTokenStoreForServer(t, server.URL)
			s.cfg.Prefix = "team"
			if err := s.syncConfigFromBucket(t.Context(), ""); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(s.configPath, attempt, 0600); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- s.PersistConfig(config.WithConfigSourceETag(ctx, config.SourceETag(attempt))) }()
			select {
			case <-received:
			case <-time.After(3 * time.Second):
				t.Fatal("server did not receive the upload")
			}
			cancel()
			select {
			case err := <-done:
				if err == nil {
					t.Fatal("missing acknowledgement treated as success")
				}
			case <-time.After(3 * time.Second):
				t.Fatal("canceled upload did not return")
			}
			if err := os.WriteFile(s.configPath, next, 0600); err != nil {
				t.Fatal(err)
			}
			err := s.PersistConfig(config.WithConfigSourceETag(t.Context(), config.SourceETag(next)))
			if mode == "peer" {
				if !errors.Is(err, errRemoteConfigChanged) {
					t.Fatal("did not preserve another writer's edit", err)
				}
				f.check(t, peer, 3, 2, `"base"`, `"base"`)
				requireMirrorBytes(t, s.configPath, next)
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if err = s.PersistConfig(t.Context()); err != nil {
				t.Fatal("repeat save", err)
			}
			switch mode {
			case "not-committed":
				f.check(t, next, 2, 1, `"base"`)
			case "same", "normalized":
				if mode == "normalized" {
					data, errRead := os.ReadFile(s.configPath)
					if errRead != nil || bytes.Contains(data, []byte("demo-only")) || !bytes.HasSuffix(data, []byte("---\narchive: second\n")) {
						t.Fatal("did not recover the exact prepared upload")
					}
					next = data
				}
				f.check(t, next, 3, 2, `"base"`, `"base"`)
			default:
				f.check(t, next, 3, 3, `"base"`, `"base"`, `"object-1"`)
			}
			requireMirrorBytes(t, s.configPath, next)
		})
	}
}

type uncertainConfigBackend struct {
	version  *remoteConfigVersion
	readHook func()
	writes   int
}

func (b *uncertainConfigBackend) readConfigVersion(context.Context) (*remoteConfigVersion, error) {
	if b.readHook != nil {
		b.readHook()
	}
	return b.version, nil
}
func (b *uncertainConfigBackend) writeConfigVersion(_ context.Context, base *remoteConfigVersion, data []byte) (*remoteConfigVersion, error) {
	b.writes++
	if !sameRemoteConfig(b.version, base) {
		return nil, errRemoteConfigChanged
	}
	if base != nil && bytes.Equal(data, base.data) {
		return base, nil
	}
	return nil, errors.New("ambiguous write")
}

func TestConfigMirrorKeepsUnsettledCandidates(t *testing.T) {
	old, one, two := []byte("port: 1001\n"), []byte("port: 1002\n"), []byte("port: 1003\n")
	for _, etag := range []string{"", `"content-tag"`} {
		t.Run("etag-"+etag, func(t *testing.T) {
			version := &remoteConfigVersion{data: old, etag: etag}
			backend := &uncertainConfigBackend{version: version}
			m := &configMirror{base: version}
			path := fixtureConfigPath(t, one)
			save := func(input []byte) error {
				if err := os.WriteFile(path, input, 0600); err != nil {
					t.Fatal(err)
				}
				return m.persist(config.WithConfigSourceETag(t.Context(), config.SourceETag(input)), path, backend)
			}
			if save(one) == nil || save(two) == nil {
				t.Fatal("unconfirmed write was accepted")
			}
			if err := save(old); !errors.Is(err, errConfigUnconfirmed) {
				t.Fatal("identical version cannot fence late writes", err)
			}
			backend.version = &remoteConfigVersion{data: one, etag: `"later"`}
			if err := save(one); err != nil || backend.writes != 3 {
				t.Fatal("older outstanding candidate was forgotten", err)
			}
		})
	}
}

func TestConfigMirrorRechecksSourceAfterRecoveryRead(t *testing.T) {
	old, next, later := []byte("port: 1001\n"), []byte("port: 1002\n"), []byte("port: 1003\n")
	path := fixtureConfigPath(t, next)
	v := &remoteConfigVersion{data: old}
	m := &configMirror{base: v}
	b := &uncertainConfigBackend{version: v}
	ctx := config.WithConfigSourceETag(t.Context(), config.SourceETag(next))
	if err := m.persist(ctx, path, b); err == nil {
		t.Fatal("expected uncertain upload")
	}
	b.readHook = func() {
		if err := config.WriteConfigFileFromSnapshot(path, next, later); err != nil {
			t.Fatal(err)
		}
	}
	if err := m.persist(ctx, path, b); !errors.Is(err, config.ErrConfigSourceChanged) || b.writes != 1 {
		t.Fatal("published after the source changed", err)
	}
	requireMirrorBytes(t, path, later)
}

func TestConfigMirrorResyncDoesNotDiscardUnresolvedWrite(t *testing.T) {
	old, candidate, local := []byte("port: 1001\n"), []byte("port: 1002\n"), []byte("port: 1003\n")
	path := fixtureConfigPath(t, candidate)
	v := &remoteConfigVersion{data: old, etag: `"base"`}
	m := &configMirror{base: v}
	b := &uncertainConfigBackend{version: v}
	if err := m.persist(t.Context(), path, b); err == nil {
		t.Fatal("expected uncertain upload")
	}
	if err := m.sync(t.Context(), path, "", b); !errors.Is(err, errConfigUnconfirmed) {
		t.Fatal("old version ended the recovery", err)
	}
	requireMirrorBytes(t, path, candidate)
	if err := os.WriteFile(path, local, 0600); err != nil {
		t.Fatal(err)
	}
	b.version = &remoteConfigVersion{data: candidate, etag: `"new"`}
	if err := m.sync(t.Context(), path, "", b); !errors.Is(err, errRemoteConfigChanged) {
		t.Fatal("sync overwrote an independent local edit", err)
	}
	requireMirrorBytes(t, path, local)
	if err := os.WriteFile(path, candidate, 0600); err != nil {
		t.Fatal(err)
	}
	if err := m.sync(t.Context(), path, "", b); err != nil || len(m.pending) != 0 || m.base != b.version {
		t.Fatal("exact upload did not settle", err)
	}
}
