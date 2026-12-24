package managementasset

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func testRelease(t *testing.T, content string, download func(*http.Request)) string {
	t.Helper()
	hash := sha256.Sum256([]byte(content))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/download" {
			if download != nil {
				download(r)
			}
			_, _ = w.Write([]byte(content))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"assets":[{"name":"management.html","browser_download_url":"http://%s/download","digest":"sha256:%x"}]}`, r.Host, hash)
	}))
	t.Cleanup(srv.Close)
	return srv.URL + "/repos/sample/panel/releases/latest"
}

func TestIndependentPanelTargetsUpdateImmediately(t *testing.T) {
	var downloads atomic.Int32
	fixture := testRelease(t, "sample", func(*http.Request) { downloads.Add(1) })
	for range 2 {
		dir := t.TempDir()
		u := &Updater{}
		u.configure(panelSource{dir: dir, repository: fixture})
		t.Cleanup(u.Close)
		if !u.Ensure() {
			t.Error("an independent destination was throttled")
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, ManagementFileName))
		if err != nil || string(data) != "sample" {
			t.Fatal("missing panel asset")
		}
	}
	if downloads.Load() != 2 {
		t.Errorf("downloads %d", downloads.Load())
	}
}

func TestPanelTargetRejectsOldDownloadAndRetiredWrite(t *testing.T) {
	dir := t.TempDir()
	entered, released := make(chan struct{}), make(chan struct{})
	first := testRelease(t, "outdated", func(r *http.Request) {
		close(entered)
		select {
		case <-r.Context().Done():
		case <-released:
		}
	})
	defer close(released)
	next := testRelease(t, "current", nil)
	u := &Updater{}
	defer u.Close()
	u.configure(panelSource{dir: dir, repository: first})
	old := u.target
	done := make(chan bool, 1)
	go func() { done <- u.Ensure() }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("first update did not start")
	}
	u.configure(panelSource{dir: dir, repository: next})
	if !u.Ensure() {
		t.Fatal("new target was throttled by old flight")
	}
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("old flight did not stop")
	}
	path := filepath.Join(dir, ManagementFileName)
	if err := old.atomicWriteFile(t.Context(), path, []byte("late")); err == nil {
		t.Fatal("stale writer replaced a new target")
	}
	contents, err := os.ReadFile(path)
	if err != nil || string(contents) != "current" {
		t.Fatal("current panel overwritten")
	}
}

func TestPanelBootstrapAndManualUpdateShareOneTarget(t *testing.T) {
	var downloads atomic.Int32
	fixture := testRelease(t, "current", func(*http.Request) { downloads.Add(1) })
	u := &Updater{}
	defer u.Close()
	source := panelSource{dir: t.TempDir(), repository: fixture, manualOnly: true}
	u.configure(source)
	if status := u.update(t.Context(), false, true); !status.AutoUpdateDisabled || downloads.Load() != 0 {
		t.Fatal("manual-only source checked automatically")
	}
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			if !u.Ensure() {
				t.Error("missing panel")
			}
		})
	}
	wg.Wait()
	if downloads.Load() != 1 {
		t.Fatalf("bootstrap downloads: %d", downloads.Load())
	}
	u.configure(source)
	if err := os.Remove(filepath.Join(source.dir, ManagementFileName)); err != nil {
		t.Fatal(err)
	}
	if u.Ensure() {
		t.Fatal("unchanged source lost its throttle")
	}
	if status := u.Update(t.Context()); !status.Updated || downloads.Load() != 2 {
		t.Fatalf("manual update: %s", status.Error)
	}
	source.disabled = true
	u.configure(source)
	if !u.Update(t.Context()).Disabled {
		t.Fatal("manual update ignored disabled panel")
	}
}

func TestPeriodicPanelWorkerStopsWithOwner(t *testing.T) {
	started, canceled := make(chan struct{}), make(chan struct{})
	fixture := testRelease(t, "current", func(r *http.Request) {
		close(started)
		select {
		case <-r.Context().Done():
			close(canceled)
		case <-time.After(4 * time.Second):
		}
	})
	u := &Updater{}
	defer u.Close()
	u.configure(panelSource{dir: t.TempDir(), repository: fixture})
	u.Start()
	u.Start()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("worker never started")
	}
	u.Close()
	select {
	case <-canceled:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not cancel the download")
	}
	u.Start()
	if status := u.Update(context.Background()); !status.Disabled {
		t.Fatal("stopped updater restarted")
	}
}
