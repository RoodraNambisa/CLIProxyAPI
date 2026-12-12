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
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/googleultra"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/misc"
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
)

func (h *Handler) RequestGoogleUltraToken(c *gin.Context) {
	cfg := h.oauthLoginConfig(c)
	if _, err := googleultra.ResolveClientSettings(cfg); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	state, errState := misc.GenerateRandomState()
	nonce, errNonce := googleultra.GenerateNonce()
	pkce, errPKCE := googleultra.GeneratePKCECodes()
	if errState != nil || errNonce != nil || errPKCE != nil {
		c.JSON(500, gin.H{"error": "failed to prepare Google AI Ultra login"})
		return
	}
	const provider = googleultra.ProviderID
	const port = googleultra.CallbackPort
	service := googleultra.NewGoogleUltraAuth(cfg, nil)
	redirect := fmt.Sprintf("http://127.0.0.1:%d%s", port, googleultra.CallbackPath)
	target := service.BuildAuthURL(state, nonce, redirect, pkce.CodeChallenge, googleultra.ShouldForceReconsent(cfg.AuthDir))
	var forwarder *callbackForwarder
	if isWebUIRequest(c) {
		callback, err := h.managementCallbackURL("/google-ultra/callback")
		if err == nil {
			forwarder, err = startCallbackForwarder(port, provider, callback)
		}
		if err != nil {
			c.JSON(503, gin.H{"error": "Google AI Ultra callback unavailable"})
			return
		}
	}
	h.mu.Lock()
	if h.cleanupCtx == nil || h.cleanupCancel == nil {
		h.mu.Unlock()
		if forwarder != nil {
			stopCallbackForwarderInstance(port, forwarder)
		}
		c.JSON(503, gin.H{"error": "login service unavailable"})
		return
	}
	ctx, cancel := context.WithTimeout(PopulateAuthContext(h.cleanupCtx, c), googleultra.SignInTimeout)
	h.cleanupWG.Add(1)
	h.mu.Unlock()
	RegisterOAuthSession(state, provider)
	go func() {
		defer h.cleanupWG.Done()
		defer cancel()
		if forwarder != nil {
			defer stopCallbackForwarderInstance(port, forwarder)
		}
		path := filepath.Join(cfg.AuthDir, fmt.Sprintf(".oauth-google-ultra-%s.oauth", state))
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				SetOAuthSessionError(state, "Google AI Ultra login expired")
				return
			case <-ticker.C:
			}
			if !IsOAuthSessionPending(state, provider) {
				return
			}
			data, err := os.ReadFile(path)
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err == nil {
				_ = os.Remove(path)
			}
			var cb oauthCallbackFilePayload
			if err != nil || json.Unmarshal(data, &cb) != nil || cb.State != state || cb.Error != "" || strings.TrimSpace(cb.Code) == "" {
				SetOAuthSessionError(state, "Invalid Google AI Ultra callback")
				return
			}
			exchange, stop := context.WithTimeout(ctx, googleultra.TokenTimeout)
			go watchOAuthSessionCancel(exchange, stop, state, provider)
			tokens, key, identity, err := service.ExchangeCode(exchange, cb.Code, pkce.CodeVerifier, redirect, nonce)
			stop()
			if !IsOAuthSessionPending(state, provider) {
				return
			}
			if err != nil {
				if errors.Is(err, googleultra.ErrScopeMissing) || errors.Is(err, googleultra.ErrMissingRefreshToken) {
					googleultra.MarkReconsentRequired(cfg.AuthDir)
				}
				SetOAuthSessionError(state, "Google AI Ultra token exchange failed")
				return
			}
			current := h.currentConfig()
			if current == nil || current.AuthDir != cfg.AuthDir || current.GoogleUltra != cfg.GoogleUltra || ctx.Err() != nil {
				SetOAuthSessionError(state, "Google AI Ultra login configuration changed")
				return
			}
			if beginOAuthSessionSave(state, provider) != nil {
				return
			}
			if _, errSave := h.saveChannelOAuthRecord(context.WithoutCancel(ctx), sdkAuth.BuildGoogleUltraLoginAuth(tokens, key, identity)); errSave != nil {
				SetOAuthSessionError(state, "Failed to save Google AI Ultra credential")
				return
			}
			googleultra.ClearReconsentRequired(cfg.AuthDir)
			CompleteOAuthSession(state)
			return
		}
	}()
	c.JSON(200, gin.H{"status": "ok", "url": target, "state": state, "expires_in": int(googleultra.SignInTimeout.Seconds())})
}

// PatchGoogleUltra accepts a write-only secret. Reusing it is allowed only
// when the OAuth client ID is unchanged.
func (h *Handler) PatchGoogleUltra(c *gin.Context) {
	var patch struct {
		ClientID     string `json:"client-id"`
		ClientSecret string `json:"client-secret"`
		Version      string `json:"client-version"`
	}
	if c.ShouldBindJSON(&patch) != nil {
		c.JSON(400, gin.H{"error": "invalid Google AI Ultra settings"})
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	candidate, err := config.Clone(h.cfg)
	if err != nil || candidate == nil {
		c.JSON(500, gin.H{"error": "configuration unavailable"})
		return
	}
	current := candidate.GoogleUltra
	next := config.GoogleUltraConfig{ClientID: strings.TrimSpace(patch.ClientID), ClientSecret: strings.TrimSpace(patch.ClientSecret), ClientVersion: strings.TrimSpace(patch.Version)}
	if next.ClientID == current.ClientID && next.ClientSecret == "" {
		next.ClientSecret = current.ClientSecret
	}
	candidate.GoogleUltra = next
	if _, err := googleultra.ResolveClientSettings(candidate); err != nil {
		c.JSON(400, gin.H{"error": err.Error()})
		return
	}
	previous := h.cfg
	h.cfg = candidate
	if !h.persistLocked(c) {
		h.cfg = previous
	}
}
