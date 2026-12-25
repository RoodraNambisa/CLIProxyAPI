package management

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/proxyutil"
)

type loginProxyKey struct{}
type loginProxy struct {
	URL  string `json:"proxy_url"`
	Save bool   `json:"save_proxy"`
}

// OAuthLoginProxy pins the login scope before reading a potentially slow body.
func (h *Handler) OAuthLoginProxy(start gin.HandlerFunc) gin.HandlerFunc {
	handler := WithOAuthLoginProxy(start)
	return func(c *gin.Context) { h.loginRequest(c); handler(c) }
}

// WithOAuthLoginProxy is registered for POST only. Userinfo must never enter
// the authorization URL, the state token or the management access log.
func WithOAuthLoginProxy(start gin.HandlerFunc) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Header("Cache-Control", "no-store")
		var proxy loginProxy
		c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 8192)
		if c.ShouldBindJSON(&proxy) != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid login proxy request"})
			return
		}
		proxy.URL = strings.TrimSpace(proxy.URL)
		setting, err := proxyutil.Parse(proxy.URL)
		if err != nil || setting.Mode == proxyutil.ModeInherit || isMaskedProxyURL(proxy.URL) || strings.ContainsAny(proxy.URL, "\r\n\x00") ||
			setting.URL != nil && (setting.URL.Hostname() == "" || setting.URL.RawQuery != "" || setting.URL.Fragment != "" || setting.URL.Path != "" && setting.URL.Path != "/") {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid login proxy"})
			return
		}
		if setting.Mode == proxyutil.ModeDirect {
			proxy.URL = "direct"
		}
		if _, _, errBuild := proxyutil.BuildHTTPTransport(proxy.URL); errBuild != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid login proxy"})
			return
		}
		c.Request = c.Request.WithContext(context.WithValue(c.Request.Context(), loginProxyKey{}, proxy))
		start(c)
	}
}

func (h *Handler) oauthLoginConfig(c *gin.Context) *config.Config {
	if h.lifetime.stopping() {
		return nil
	}
	cfg := h.loginRequest(c).config
	proxy, ok := c.Request.Context().Value(loginProxyKey{}).(loginProxy)
	if cfg == nil || !ok {
		return cfg
	}
	// The provider constructors read the embedded SDKConfig by value.
	scoped := *cfg
	scoped.ProxyURL = proxy.URL
	return &scoped
}

// Keep only stable categories. Provider and transport errors can contain
// full responses or request URLs even when no proxy override was selected.
func loginProxyError(ctx context.Context, err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	}
	if _, ok := ctx.Value(loginProxyKey{}).(loginProxy); ok {
		return errors.New("OAuth operation failed with the selected login proxy")
	}
	return errors.New("OAuth operation failed")
}

func (h *Handler) applyLoginProxy(ctx context.Context, record *coreauth.Auth) {
	proxy, ok := ctx.Value(loginProxyKey{}).(loginProxy)
	if !ok || record == nil {
		return
	}
	if record.Metadata == nil {
		record.Metadata = make(map[string]any)
	}
	// A login-only override must not replace the previous inference route.
	manager := h.coreAuthRuntimeManager()
	if manager != nil {
		if old, found := manager.GetByID(record.ID); found && old.Provider == record.Provider {
			record.Disabled = old.Disabled || old.Status == coreauth.StatusDisabled
			if !proxy.Save {
				record.ProxyURL = old.ProxyURL
				for _, field := range []string{"proxy_url", "proxy_region", coreauth.ProxyBindingMemoryKey} {
					if value, exists := old.Metadata[field]; exists {
						record.Metadata[field] = value
					}
				}
			}
		}
	}
	if proxy.Save {
		record.ProxyURL = proxy.URL
		record.Metadata["proxy_url"] = proxy.URL
		delete(record.Metadata, coreauth.ProxyBindingMemoryKey)
		delete(record.Metadata, "proxy_region")
		delete(record.Attributes, "proxy_region")
	}
}
