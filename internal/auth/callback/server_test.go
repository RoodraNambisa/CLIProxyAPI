package callback

import (
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestListenerRunDoesNotLeakEventsAcrossRestarts(t *testing.T) {
	s := New(0, Pages{CallbackPath: "/example"})
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	defer s.Stop(t.Context())
	if !s.IsRunning() || s.Start() == nil {
		t.Fatal("unexpected listener state")
	}
	old := s.Source()
	oldHandler := s.active.server.Handler
	first := httptest.NewRecorder()
	oldHandler.ServeHTTP(first, httptest.NewRequest("GET", "/example?code=sample&state=old", nil))
	if first.Code != 302 || first.Header().Get("Location") != "/success" {
		t.Fatal(first.Code)
	}
	if err := s.Stop(t.Context()); err != nil || s.IsRunning() {
		t.Fatal(err)
	}
	if !errors.Is(old.Err(), http.ErrServerClosed) {
		t.Fatal("previous run didn't notify waiters")
	}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	if old.Results == s.Source().Results {
		t.Fatal("reused channel")
	}
	oldHandler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/example?code=late&state=old", nil))
	if _, err := s.WaitForCallback(0); !errors.Is(err, ErrTimeout) {
		t.Fatal("leaked old callback", err)
	}
	got := httptest.NewRecorder()
	s.active.server.Handler.ServeHTTP(got, httptest.NewRequest("GET", "/example?code=example&state=new", nil))
	result, err := s.WaitForCallback(time.Second)
	if err != nil || result.State != "new" || result.Code != "example" {
		t.Fatal("new callback was lost", err)
	}
}

func TestStopImmediatelyAfterStart(t *testing.T) {
	s := New(0, Pages{CallbackPath: "/callback"})
	for range 15 {
		if err := s.Start(); err != nil {
			t.Fatal(err)
		}
		source := s.Source()
		if err := s.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := s.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
		if source.Err() == nil {
			t.Fatal("shutdown did not finish serving")
		}
	}
}

func TestOccupiedCallbackPortIsSynchronous(t *testing.T) {
	// Bind the same address family and scope as Start. A loopback socket
	// can coexist with a wildcard listener on some platforms.
	listener, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	s := New(listener.Addr().(*net.TCPAddr).Port, Pages{CallbackPath: "/callback"})
	defer s.Stop(t.Context())
	if err := s.Start(); !errors.Is(err, ErrPortInUse) || s.IsRunning() {
		t.Fatal("expected immediate error", err)
	}
}

func TestProviderPageAndCallbackErrors(t *testing.T) {
	p := Pages{Success: "{{PLATFORM_URL}} {{SETUP_NOTICE}}", SetupNotice: "Setup {{PLATFORM_URL}}", PlatformURL: "https://example.com"}
	w := httptest.NewRecorder()
	p.success(w, httptest.NewRequest("GET", "/success?setup_required=true", nil))
	if !strings.Contains(w.Body.String(), "Setup https://example.com") {
		t.Fatal("missing setup notice")
	}
	for _, tc := range []struct{ query, reason string }{{"?state=sample", "no_code"}, {"?code=example", "no_state"}, {"?error=declined", "declined"}} {
		r := &listenerRun{results: make(chan Result, 1)}
		w := httptest.NewRecorder()
		r.receive(w, httptest.NewRequest("GET", "/callback"+tc.query, nil))
		if w.Code != http.StatusBadRequest || len(r.results) != 1 || (<-r.results).Error != tc.reason {
			t.Fatal(tc.reason)
		}
	}
}
