package management

import (
	"crypto/subtle"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/buildinfo"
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
		cfg := h.currentConfig()
		var allowRemote bool
		var secretHash string
		if cfg != nil {
			allowRemote = cfg.RemoteManagement.AllowRemote
			secretHash = cfg.RemoteManagement.SecretKey
		}
		envSecret := h.access.envSecret
		localPassword := h.access.local()
		allowRemote = allowRemote || h.access.allowRemoteOverride

		if !localClient {
			if left := h.access.blockedFor(clientIP, time.Now()); left > 0 {
				seconds := int((left + time.Second - 1) / time.Second)
				c.Header("Retry-After", strconv.Itoa(seconds))
				c.Header("Cache-Control", "no-store")
				c.AbortWithStatusJSON(http.StatusForbidden, gin.H{
					"error":       fmt.Sprintf("IP banned due to too many failed attempts. Try again in %s", time.Duration(seconds)*time.Second),
					"code":        "management_ip_banned",
					"retry_after": seconds,
				})
				return
			}

			if !allowRemote {
				c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"error": "remote management disabled"})
				return
			}
		}
		if secretHash == "" && envSecret == "" {
			c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"error": "remote management key not set"})
			return
		}

		// Accept either Authorization: Bearer <key> or X-Management-Key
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

		if provided == "" {
			if !localClient {
				h.access.failure(clientIP, time.Now())
			}
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "missing management key"})
			return
		}

		if localClient {
			if lp := localPassword; lp != "" {
				if subtle.ConstantTimeCompare([]byte(provided), []byte(lp)) == 1 {
					h.serveAuthenticatedManagement(c)
					return
				}
			}
		}

		validEnv := envSecret != "" && subtle.ConstantTimeCompare([]byte(provided), []byte(envSecret)) == 1
		if !validEnv && (secretHash == "" || !h.matchesManagementKey(cfg, provided)) {
			if !localClient {
				h.access.failure(clientIP, time.Now())
			}
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "invalid management key"})
			return
		}
		if !localClient {
			h.access.success(clientIP)
		}

		h.serveAuthenticatedManagement(c)
	}
}
