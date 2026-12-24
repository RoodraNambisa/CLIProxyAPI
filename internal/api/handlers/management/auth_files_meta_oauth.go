package management

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	metaauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/meta"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/misc"
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
)

func (h *Handler) RequestMetaToken(c *gin.Context) {

	cfg := h.oauthLoginConfig(c)
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	state, err := misc.GenerateRandomState()
	if err != nil {
		c.JSON(500, gin.H{"error": "failed to generate state"})
		return
	}
	authSvc := metaauth.NewMetaAuth(cfg)

	setup, releaseSetup := h.loginSetup(c)
	defer releaseSetup()
	deviceFlow, errStartDeviceFlow := authSvc.StartDeviceFlow(setup)
	if errStartDeviceFlow != nil {
		c.JSON(http.StatusBadGateway, gin.H{"error": "failed to start device authorization flow"})
		return
	}
	authURL := strings.TrimSpace(deviceFlow.VerificationURIComplete)
	if authURL == "" {
		authURL = strings.TrimSpace(deviceFlow.VerificationURI)
	}

	response := gin.H{"status": "ok", "url": authURL, "state": state, "flow": "device"}
	if userCode := strings.TrimSpace(deviceFlow.UserCode); userCode != "" {
		response["user_code"] = userCode
	}
	if deviceFlow.ExpiresIn > 0 {
		response["expires_in"] = deviceFlow.ExpiresIn
	} else {
		response["expires_in"] = int(metaauth.MaxPollDuration / time.Second)
	}

	if !h.startDeviceLogin(c, state, "meta", func(pollCtx context.Context) {
		ctx := context.WithoutCancel(pollCtx)

		bundle, errWaitForAuthorization := authSvc.WaitForAuthorization(pollCtx, deviceFlow)
		if errWaitForAuthorization != nil {
			if !h.oauth.IsPending(state, "meta") {
				return
			}

			h.oauth.SetError(state, "Authentication failed")
			return
		}
		if !h.oauth.IsPending(state, "meta") {
			return
		}

		tokenStorage := authSvc.CreateTokenStorage(bundle)
		if tokenStorage == nil || strings.TrimSpace(tokenStorage.AccessToken) == "" {

			h.oauth.SetError(state, "Failed to exchange token")
			return
		}

		record := sdkAuth.MetaAuthRecord(bundle, tokenStorage)
		if h.oauth.beginSave(state, "meta") != nil {
			return
		}
		if _, errSave := h.saveChannelOAuthRecord(ctx, record); errSave != nil {
			h.oauth.SetError(state, "Failed to save authentication tokens")
			return
		}
		h.oauth.Complete(state)
	}) {
		return
	}
	c.Header("Cache-Control", "no-store")
	c.JSON(http.StatusOK, response)
}
