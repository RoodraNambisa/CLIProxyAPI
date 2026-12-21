package management

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/buildinfo"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
)

// Middleware enforces access control for management endpoints.
// All requests (local and remote) require a valid management key.
// Additionally, remote access requires allow-remote-management=true.
func (h *Handler) Middleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Header("X-CPA-VERSION", buildinfo.Version)
		c.Header("X-CPA-COMMIT", buildinfo.Commit)
		c.Header("X-CPA-BUILD-DATE", buildinfo.BuildDate)

		clientIP := logging.ResolveClientIP(c)
		localClient := (clientIP == "127.0.0.1" || clientIP == "::1") && c.RemoteIP() == clientIP

		policy := h.accessPolicy(h.currentConfig())
		decision, left := h.access.authorize(policy, accessAttempt{ip: clientIP, local: localClient, provided: managementKeyFromHeaders(c)})
		switch decision {
		case accessAllowed:
			h.serveAuthenticatedManagement(c)
		case accessBlocked:
			seconds := int((left + time.Second - 1) / time.Second)
			c.Header("Retry-After", strconv.Itoa(seconds))
			c.Header("Cache-Control", "no-store")
			c.AbortWithStatusJSON(http.StatusForbidden, gin.H{
				"error":       fmt.Sprintf("IP banned due to too many failed attempts. Try again in %s", time.Duration(seconds)*time.Second),
				"code":        "management_ip_banned",
				"retry_after": seconds,
			})
		case accessRemoteDisabled:
			c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"error": "remote management disabled"})
		case accessUnconfigured:
			c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"error": "remote management key not set"})
		case accessKeyMissing:
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "missing management key"})
		default:
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "invalid management key"})
		}
	}
}

func (h *Handler) accessPolicy(snapshot *config.Config) accessPolicy {
	if snapshot == nil {
		return accessPolicy{}
	}
	published := &h.settings.published
	return accessPolicy{
		allowRemote: snapshot.RemoteManagement.AllowRemote,
		secretHash:  snapshot.RemoteManagement.SecretKey,
		isCurrent:   func() bool { return published.Load() == snapshot },
	}
}

func managementKeyFromHeaders(c *gin.Context) string {
	var provided string
	if ah := c.GetHeader("Authorization"); ah != "" {
		parts := strings.SplitN(ah, " ", 2)
		if len(parts) == 2 && strings.ToLower(parts[0]) == "bearer" {
			provided = parts[1]
		} else {
			provided = ah
		}
	}
	if provided == "" {
		provided = c.GetHeader("X-Management-Key")
	}
	return provided
}
