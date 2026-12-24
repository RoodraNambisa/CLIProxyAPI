// Package callback owns the lifetime of the local authorization listener.
// Providers retain their callback path, presentation and grant validation.
package callback

import (
	"context"
	"errors"
	"fmt"
	"html"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"syscall"
	"time"
)

var (
	ErrTimeout   = errors.New("timeout waiting for OAuth callback")
	ErrPortInUse = errors.New("callback port already in use")
)

// Result is one redirect. State validation belongs to the initiating provider.
type Result struct{ Code, State, Error string }

type Pages struct {
	CallbackPath string
	PlatformURL  string
	Success      string
	SetupNotice  string
}

type Server struct {
	mu     sync.Mutex
	port   int
	pages  Pages
	active *listenerRun
}

// Channels belong to a single start. Neither a late handler nor a buffered
// redirect can publish into the next run after a stop.
type listenerRun struct {
	server  *http.Server
	results chan Result
	stopped chan struct{}
	err     error
}

func New(port int, pages Pages) *Server { return &Server{port: port, pages: pages} }

func (s *Server) Start() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active != nil {
		return errors.New("server is already running")
	}
	listener, err := net.Listen("tcp", fmt.Sprintf(":%d", s.port))
	if err != nil {
		if errors.Is(err, syscall.EADDRINUSE) {
			return fmt.Errorf("port %d is already in use: %w", s.port, ErrPortInUse)
		}
		return err
	}
	mux := http.NewServeMux()
	run := &listenerRun{
		server: &http.Server{
			Addr: listener.Addr().String(), Handler: mux,
			ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second,
		},
		results: make(chan Result, 1), stopped: make(chan struct{}),
	}
	mux.HandleFunc(s.pages.CallbackPath, run.receive)
	mux.HandleFunc("/success", s.pages.success)
	s.active = run
	go run.serve(listener)
	return nil
}

func (r *listenerRun) serve(l net.Listener) {
	// Closing stopped publishes the terminal error to every waiter.
	r.err = r.server.Serve(l)
	close(r.stopped)
}

func (s *Server) Stop(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.active
	if r == nil {
		return nil
	}
	shutdown, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	err := r.server.Shutdown(shutdown)
	if err != nil {
		err = errors.Join(err, r.server.Close())
	}
	<-r.stopped
	s.active = nil
	return err
}

func (s *Server) IsRunning() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active == nil {
		return false
	}
	select {
	case <-s.active.stopped:
		return false
	default:
		return true
	}
}

// Source exposes one listener run to callers that race a redirect against
// a manual prompt. A provider with its own server can supply only Results.
type Source struct {
	Results <-chan Result
	Stopped <-chan struct{}
	run     *listenerRun
}

func (s *Server) Source() Source {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r := s.active; r != nil {
		return Source{r.results, r.stopped, r}
	}
	stopped := make(chan struct{})
	close(stopped)
	return Source{Stopped: stopped}
}

func (src Source) Err() error {
	select {
	case <-src.Stopped:
		if src.run == nil {
			return http.ErrServerClosed
		}
		return src.run.err
	default:
		return nil
	}
}

func (s *Server) WaitForCallback(timeout time.Duration) (*Result, error) {
	src := s.Source()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case result := <-src.Results:
		return &result, nil
	case <-src.Stopped:
		return nil, src.Err()
	case <-timer.C:
		return nil, ErrTimeout
	}
}

func (r *listenerRun) receive(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	q := req.URL.Query()
	res := Result{Code: q.Get("code"), State: q.Get("state")}
	message := ""
	switch {
	case q.Get("error") != "":
		res = Result{Error: q.Get("error")}
		message = "OAuth error: " + res.Error
	case res.Code == "":
		res = Result{Error: "no_code"}
		message = "No authorization code received"
	case res.State == "":
		res = Result{Error: "no_state"}
		message = "No state parameter received"
	}
	select {
	case r.results <- res:
	default:
	}
	if message != "" {
		http.Error(w, message, http.StatusBadRequest)
		return
	}
	http.Redirect(w, req, "/success", http.StatusFound)
}

func (p Pages) success(w http.ResponseWriter, req *http.Request) {
	q := req.URL.Query()
	target := p.PlatformURL
	if u, err := url.Parse(q.Get("platform_url")); err == nil && u.Host != "" && (u.Scheme == "https" || u.Scheme == "http") {
		target = u.String()
	}
	notice := ""
	if q.Get("setup_required") == "true" {
		notice = p.SetupNotice
	}
	body := strings.Replace(p.Success, "{{SETUP_NOTICE}}", notice, 1)
	body = strings.ReplaceAll(body, "{{PLATFORM_URL}}", html.EscapeString(target))
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(body))
}
