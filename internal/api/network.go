package api

import (
	"context"
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/api/middleware"
	log "github.com/sirupsen/logrus"
)

// Configure only before serving. Gin reads its trust list without a lock.
func configureTrustedProxies(engine *gin.Engine, trusted []string) {
	if err := engine.SetTrustedProxies(trusted); err != nil {
		_ = engine.SetTrustedProxies(nil)
		log.Warn("invalid trusted-proxies, ignoring forwarded client IPs")
	}
}

// The private solver dispatcher runs before Gin and has its own authentication.
func (s *Server) limitSolverBody(w http.ResponseWriter, r *http.Request) bool {
	if status := middleware.LimitWireBody(w, r, s.currentConfig().MaxRequestBodyBytes); status != 0 {
		http.Error(w, http.StatusText(status), status)
		return false
	}
	return true
}

func (s *Server) drainHTTP(ctx context.Context) error {
	drain, cancel := context.WithTimeout(ctx, s.currentConfig().HTTPShutdownTimeout())
	defer cancel()
	err := s.server.Shutdown(drain)
	if err != nil {
		// Shutdown stops accepting but leaves active connections open on timeout.
		// Close cancels their request contexts. Hijacked sockets have separate owners.
		errClose := s.server.Close()
		if ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
			log.Warn("HTTP drain budget exhausted, closed remaining connections")
			return errClose
		}
		return errors.Join(err, errClose)
	}
	return nil
}
