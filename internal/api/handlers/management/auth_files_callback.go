package management

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	log "github.com/sirupsen/logrus"
)

// One management instance owns its redirect listeners. A lease represents
// a single login and may be released more than once by cleanup paths.
type callbackForwarders struct {
	mu    sync.Mutex
	ports map[int]*callbackForwarder
}
type callbackForwarder struct {
	provider, target string
	refs             int
	server           *http.Server
	listener         net.Listener
	done             chan struct{}
}
type callbackLease struct {
	*callbackForwarder
	release func()
}

func (l *callbackLease) close() {
	if l != nil {
		l.release()
	}
}

func (f *callbackForwarders) acquire(port int, provider, targetBase string) (*callbackLease, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.ports == nil {
		f.ports = make(map[int]*callbackForwarder)
	}
	lease := func(forwarder *callbackForwarder) *callbackLease {
		forwarder.refs++
		return &callbackLease{callbackForwarder: forwarder, release: sync.OnceFunc(func() { f.release(port, forwarder) })}
	}
	// A second login on the same redirect port must not steal a sibling's
	// callback or leave it without a listener when the second login ends.
	if current := f.ports[port]; current != nil {
		if current.provider != provider || current.target != targetBase {
			return nil, errors.New("callback port already serves another target")
		}
		return lease(current), nil
	}

	addr := fmt.Sprintf("0.0.0.0:%d", port)
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("failed to listen on %s: %w", addr, err)
	}

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		target := targetBase
		if raw := r.URL.RawQuery; raw != "" {
			if strings.Contains(target, "?") {
				target = target + "&" + raw
			} else {
				target = target + "?" + raw
			}
		}
		w.Header().Set("Cache-Control", "no-store")
		http.Redirect(w, r, target, http.StatusFound)
	})

	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      5 * time.Second,
	}
	done := make(chan struct{})

	go func() {
		if errServe := srv.Serve(ln); errServe != nil && !errors.Is(errServe, http.ErrServerClosed) && !errors.Is(errServe, net.ErrClosed) {
			log.WithError(errServe).Warnf("callback forwarder for %s stopped unexpectedly", provider)
		}
		close(done)
	}()

	forwarder := &callbackForwarder{
		provider: provider,
		target:   targetBase,
		listener: ln,
		server:   srv,
		done:     done,
	}

	f.ports[port] = forwarder

	log.Infof("callback forwarder for %s listening on %s", provider, addr)

	return lease(forwarder), nil
}

func (f *callbackForwarders) release(port int, forwarder *callbackForwarder) {
	f.mu.Lock()
	forwarder.refs--
	if forwarder.refs > 0 {
		f.mu.Unlock()
		return
	}
	delete(f.ports, port)
	// Release the socket before a sibling can bind this port. Existing
	// connections drain outside the registry lock.
	_ = forwarder.listener.Close()
	f.mu.Unlock()
	stopForwarderInstance(port, forwarder)
}

func stopForwarderInstance(port int, forwarder *callbackForwarder) {
	if forwarder == nil || forwarder.server == nil {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := forwarder.server.Shutdown(ctx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		_ = forwarder.server.Close()
		log.WithError(err).Warnf("failed to shut down callback forwarder on port %d", port)
	}

	select {
	case <-forwarder.done:
	case <-time.After(2 * time.Second):
	}

	log.Infof("callback forwarder on port %d stopped", port)
}

func (h *Handler) managementCallbackURL(path string) (string, error) {
	return managementCallbackURL(h.currentConfig(), path)
}

func managementCallbackURL(cfg *config.Config, path string) (string, error) {
	if cfg == nil || cfg.Port <= 0 {
		return "", fmt.Errorf("server port is not configured")
	}
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	path = config.JoinManagementAccessPath(cfg.RemoteManagement.AccessPath, path)
	scheme := "http"
	if cfg.TLS.Enable {
		scheme = "https"
	}
	return fmt.Sprintf("%s://127.0.0.1:%d%s", scheme, cfg.Port, path), nil
}
