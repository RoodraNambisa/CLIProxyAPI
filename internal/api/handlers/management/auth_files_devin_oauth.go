package management

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/devin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/misc"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

type devinOAuthService interface {
	BuildAuthorizationURL(redirectURI, codeChallenge, state string) string
	ExchangeCodeForToken(ctx context.Context, code, codeVerifier string) (string, error)
	CreateAuthRecord(ctx context.Context, token string) (*coreauth.Auth, error)
}

func newDevinOAuthService(cfg *config.Config) devinOAuthService {
	client := util.SetProxy(&cfg.SDKConfig, &http.Client{Timeout: 30 * time.Second})
	return devin.NewDevinAuthService(client)
}

// devinCallbackURL builds the required loopback callback URL for Devin OAuth.
// Devin's authorization page strictly validates that redirect_uri matches
// http://127.0.0.1:<port>/callback (http protocol, 127.0.0.1 host, and /callback path).
func devinCallbackURL(cfg *config.Config) (string, error) {
	if cfg == nil || cfg.Port <= 0 {
		return "", fmt.Errorf("server port is not configured")
	}
	return fmt.Sprintf("http://127.0.0.1:%d/callback", cfg.Port), nil
}

// RequestDevinToken starts the same callback/status flow used by the other WebUI providers.
func (h *Handler) RequestDevinToken(c *gin.Context) {
	h.startDevinLogin(c, newDevinOAuthService)
}

func (h *Handler) startDevinLogin(c *gin.Context, factory func(*config.Config) devinOAuthService) {
	cfg := h.oauthLoginConfig(c)
	redirectURI, errRedirect := devinCallbackURL(cfg)
	if errRedirect != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "callback server unavailable"})
		return
	}
	pkceCodes, errPKCE := devin.GeneratePKCECodes()
	if errPKCE != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to generate PKCE codes"})
		return
	}
	state, errState := misc.GenerateRandomState()
	if errState != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to generate state parameter"})
		return
	}

	authSvc := factory(cfg)
	authURL := authSvc.BuildAuthorizationURL(redirectURI, pkceCodes.CodeChallenge, state)
	respPayload := gin.H{"status": "ok", "url": authURL, "state": state}
	c.Header("Cache-Control", "no-store")
	authDir := ""
	if cfg != nil {
		authDir = cfg.AuthDir
	}
	if !h.startDeviceLogin(c, state, "devin", func(ctx context.Context) { h.completeDevinOAuth(ctx, authDir, state, pkceCodes.CodeVerifier, authSvc) }) {
		return
	}
	c.JSON(http.StatusOK, respPayload)
}

func (h *Handler) completeDevinOAuth(saveCtx context.Context, authDir, state, codeVerifier string, authSvc devinOAuthService) {
	ctx, cancel := context.WithTimeout(saveCtx, 5*time.Minute)
	defer cancel()

	waitFile := filepath.Join(authDir, fmt.Sprintf(".oauth-devin-%s.oauth", state))
	defer func() {
		if errRemove := os.Remove(waitFile); errRemove != nil && !errors.Is(errRemove, os.ErrNotExist) {
			log.Warn("failed to remove Devin OAuth callback file")
		}
	}()
	result, errWait := h.oauth.waitDevinCallback(ctx, waitFile, state)
	if errWait != nil {
		if h.oauth.IsPending(state, "devin") {
			h.oauth.SetError(state, errWait.Error())
		}
		return
	}
	if !h.oauth.IsPending(state, "devin") {
		return
	}
	if result.State != state {
		h.oauth.SetError(state, "State code error")
		return
	}
	if result.Error != "" {
		h.oauth.SetError(state, "Devin authorization denied")
		return
	}
	if strings.TrimSpace(result.Code) == "" {
		h.oauth.SetError(state, "Missing authorization code")
		return
	}

	token, errExchange := authSvc.ExchangeCodeForToken(ctx, result.Code, codeVerifier)
	if errExchange != nil || strings.TrimSpace(token) == "" {
		// Upstream errors can contain tokens or authorization codes; never expose them.
		if h.oauth.IsPending(state, "devin") {
			h.oauth.SetError(state, "Failed to exchange authorization code for tokens")
		}
		return
	}
	if !h.oauth.IsPending(state, "devin") {
		return
	}
	record, errRecord := authSvc.CreateAuthRecord(ctx, token)
	if errRecord != nil {
		if h.oauth.IsPending(state, "devin") {
			h.oauth.SetError(state, "Failed to create Devin authentication record")
		}
		return
	}
	if ctx.Err() != nil {
		h.oauth.SetError(state, "Devin login expired or cancelled")
		return
	}
	if h.oauth.beginSave(state, "devin") != nil {
		return
	}
	// Saving is no longer pending. End the exchange before waiting for the
	// credential lock and keep the original login proxy on the save context.
	cancel()
	if _, errSave := h.saveChannelOAuthRecord(context.WithoutCancel(saveCtx), record); errSave != nil {
		h.oauth.SetError(state, "Failed to save authentication tokens")
		return
	}
	h.oauth.Complete(state)
	log.Info("Devin authentication successful")
}

func (sessions *oauthSessionStore) waitDevinCallback(ctx context.Context, path, state string) (*oauthCallbackFilePayload, error) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		if !sessions.IsPending(state, "devin") {
			return nil, errOAuthSessionNotPending
		}
		if ctx.Err() != nil {
			return nil, errors.New("Timeout waiting for OAuth callback")
		}
		data, errRead := os.ReadFile(path)
		if errRead == nil {
			var result oauthCallbackFilePayload
			if errDecode := json.Unmarshal(data, &result); errDecode != nil {
				return nil, errors.New("Invalid OAuth callback")
			}
			return &result, nil
		}
		if !errors.Is(errRead, os.ErrNotExist) {
			return nil, errors.New("Failed to read OAuth callback")
		}
		select {
		case <-ctx.Done():
			return nil, errors.New("Timeout waiting for OAuth callback")
		case <-ticker.C:
		}
	}
}
