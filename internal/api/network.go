package api

import (
	"context"
	"errors"
	"net"
	"net/http"
	"slices"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/api/middleware"
	log "github.com/sirupsen/logrus"
)

// Configure only before serving. Gin reads its trust list without a lock.
func configureTrustedProxies(engine *gin.Engine, trusted []string) []string {
	if err := engine.SetTrustedProxies(trusted); err != nil {
		_ = engine.SetTrustedProxies(nil)
		log.Warn("invalid trusted-proxies, ignoring forwarded client IPs")
		return nil
	}
	return slices.Clone(trusted)
}

// Explain the current management request only. Gin remains the sole source
// of the client address. Never echo forwarding chains or use their contents
// to populate the proxy allowlist.
func (s *Server) managementClientIP(c *gin.Context) {
	peer := c.RemoteIP()
	ip := net.ParseIP(peer)
	listed := false
	for _, rule := range s.startupTrustedProxies {
		if _, block, err := net.ParseCIDR(rule); err == nil {
			listed = block.Contains(ip)
		} else {
			listed = ip != nil && ip.Equal(net.ParseIP(rule))
		}
		if listed {
			break
		}
	}
	cfg := s.currentConfig()
	c.Header("Cache-Control", "private, no-store")
	c.JSON(http.StatusOK, gin.H{
		"peer_ip":           peer,
		"client_ip":         c.ClientIP(),
		"peer_listed":       listed,
		"has_forwarded_for": strings.TrimSpace(c.GetHeader("X-Forwarded-For")) != "",
		"has_real_ip":       strings.TrimSpace(c.GetHeader("X-Real-IP")) != "",
		"restart_required":  cfg != nil && !slices.Equal(cfg.TrustedProxies, s.startupTrustedProxies),
	})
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
