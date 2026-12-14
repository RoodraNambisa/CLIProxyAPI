package api

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/api/middleware"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	log "github.com/sirupsen/logrus"
)

// Report only the effective address and which headers were present. Keep
// the forwarding chain and the platform environment private.
func (s *Server) managementClientIP(c *gin.Context) {
	peer := c.RemoteIP()
	trust := s.startupProxyTrust
	result := gin.H{
		"peer_ip":           peer,
		"client_ip":         logging.ResolveClientIP(c),
		"peer_listed":       trust.contains(peer),
		"has_forwarded_for": strings.TrimSpace(c.GetHeader("X-Forwarded-For")) != "",
		"has_real_ip":       strings.TrimSpace(c.GetHeader("X-Real-IP")) != "",
		"restart_required":  trust.changed(s.mgmt.SavedTrustedProxies()),
	}
	if trust.automatic {
		result["zeabur_auto"] = true
	}
	c.Header("Cache-Control", "private, no-store")
	c.JSON(http.StatusOK, result)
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
