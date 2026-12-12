package management

import (
	"context"
	"maps"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/copilot"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/misc"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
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
	device, errStart := copilot.StartDeviceFlow(c.Request.Context(), client)
	if errStart != nil {

		c.JSON(http.StatusBadGateway, gin.H{"error": "failed to start device authorization flow"})
		return
	}

	device.ExpiresIn = min(device.ExpiresIn, int(oauthSessionTTL/time.Second))
	RegisterOAuthSession(state, copilot.Provider)
	response := gin.H{
		"status": "ok", "state": state, "flow": "device",
		"url": device.VerificationURI, "user_code": device.UserCode, "expires_in": device.ExpiresIn,
	}
	c.Header("Cache-Control", "no-store")
	ctx := PopulateAuthContext(context.Background(), c)
	go func() {
		pollCtx, cancelPoll := context.WithCancel(ctx)
		defer cancelPoll()
		go watchOAuthSessionCancel(pollCtx, cancelPoll, state, copilot.Provider)

		record, errLogin := sdkAuth.CompleteCopilotDeviceLogin(pollCtx, client, device)
		if errLogin != nil {
			if IsOAuthSessionPending(state, copilot.Provider) {

				SetOAuthSessionError(state, "Authentication failed")
			}
			return
		}
		if err := beginOAuthSessionSave(state, copilot.Provider); err != nil {
			return
		}
		if !h.preserveCopilotSettings(record) {
			SetOAuthSessionError(state, "Conflicting credential file")
			return
		}
		if _, errSave := h.saveTokenRecord(ctx, record); errSave != nil {
			SetOAuthSessionError(state, "Failed to save authentication tokens")
			return
		}
		CompleteOAuthSession(state)
	}()
	c.JSON(http.StatusOK, response)
}

// The stable account filename must retain the operator's settings on re-login.
func (h *Handler) preserveCopilotSettings(record *coreauth.Auth) bool {
	if m := h.coreAuthRuntimeManager(); m != nil {
		if old, ok := m.GetByID(record.ID); ok {
			if old.Provider != copilot.Provider || old.Metadata["account_id"] != record.Metadata["account_id"] {
				return false
			}
			maps.Copy(old.Metadata, record.Metadata)
			record.Metadata = old.Metadata
			record.Disabled = old.Disabled
			record.ProxyURL = old.ProxyURL
			record.Prefix = old.Prefix
		}
	}
	return true
}
