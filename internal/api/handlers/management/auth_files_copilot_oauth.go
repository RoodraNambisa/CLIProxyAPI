package management

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/copilot"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/misc"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
)

func (h *Handler) RequestCopilotToken(c *gin.Context) {
	if flow := strings.TrimSpace(c.Query("flow")); flow != "" && flow != "device" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "flow must be device"})
		return
	}
	cfg := h.oauthLoginConfig(c)
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	client := util.SetProxy(&cfg.SDKConfig, &http.Client{Timeout: 30 * time.Second})
	h.startCopilotDeviceLogin(c, client)
}

func (h *Handler) startCopilotDeviceLogin(c *gin.Context, client *http.Client) {
	state, errState := misc.GenerateRandomState()
	if errState != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to generate OAuth state"})
		return
	}
	setup, releaseSetup := h.loginSetup(c)
	defer releaseSetup()
	device, errStart := copilot.StartDeviceFlow(setup, client)
	if errStart != nil {

		c.JSON(http.StatusBadGateway, gin.H{"error": "failed to start device authorization flow"})
		return
	}

	device.ExpiresIn = min(device.ExpiresIn, int(oauthSessionTTL/time.Second))

	response := gin.H{
		"status": "ok", "state": state, "flow": "device",
		"url": device.VerificationURI, "user_code": device.UserCode, "expires_in": device.ExpiresIn,
	}
	c.Header("Cache-Control", "no-store")

	if !h.startDeviceLogin(c, state, copilot.Provider, func(pollCtx context.Context) {
		ctx := context.WithoutCancel(pollCtx)

		record, errLogin := sdkAuth.CompleteCopilotDeviceLogin(pollCtx, client, device)
		if errLogin != nil {
			if h.oauth.IsPending(state, copilot.Provider) {

				h.oauth.SetError(state, "Authentication failed")
			}
			return
		}
		if err := h.oauth.beginSave(state, copilot.Provider); err != nil {
			return
		}
		if _, errSave := h.saveChannelOAuthRecord(ctx, record); errSave != nil {
			if errors.Is(errSave, errChannelLoginIdentity) {
				h.oauth.SetError(state, "Conflicting credential file")
			} else {
				h.oauth.SetError(state, "Failed to save authentication tokens")
			}
			return
		}
		h.oauth.Complete(state)
	}) {
		return
	}
	c.JSON(http.StatusOK, response)
}
