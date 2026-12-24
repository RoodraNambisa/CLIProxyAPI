package management

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/antigravity"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/claude"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/kimi"
	xaiauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/xai"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/misc"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

func (h *Handler) RequestAnthropicToken(c *gin.Context) {
	cfg := h.oauthLoginConfig(c)
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}

	fmt.Println("Initializing Claude authentication...")

	// Generate PKCE codes
	pkceCodes, err := claude.GeneratePKCECodes()
	if err != nil {
		log.Errorf("Failed to generate PKCE codes: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to generate PKCE codes"})
		return
	}

	// Generate random state parameter
	state, err := misc.GenerateRandomState()
	if err != nil {
		log.Errorf("Failed to generate state parameter: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to generate state parameter"})
		return
	}

	// Initialize Claude auth service
	anthropicAuth := claude.NewClaudeAuth(cfg)

	// Generate authorization URL (then override redirect_uri to reuse server port)
	authURL, state, err := anthropicAuth.GenerateAuthURL(state, pkceCodes)
	if err != nil {
		log.Errorf("Failed to generate authorization URL: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to generate authorization url"})
		return
	}

	isWebUI := isWebUIRequest(c)
	var forwarder *callbackForwarder
	if isWebUI {
		targetURL, errTarget := managementCallbackURL(cfg, "/anthropic/callback")
		if errTarget != nil {
			log.WithError(errTarget).Error("failed to compute anthropic callback target")
			c.JSON(http.StatusInternalServerError, gin.H{"error": "callback server unavailable"})
			return
		}
		var errStart error
		if forwarder, errStart = startCallbackForwarder(anthropicCallbackPort, "anthropic", targetURL); errStart != nil {
			log.WithError(errStart).Error("failed to start anthropic callback forwarder")
			c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to start callback server"})
			return
		}
	}

	if !h.startOAuthCodeLogin(c, "anthropic", state, anthropicCallbackPort, forwarder, func(ctx context.Context) {
		defer anthropicAuth.CloseLoginConnections()
		fmt.Println("Waiting for authentication callback...")
		resultMap, ok := h.oauth.waitCodeCallback(ctx, cfg.AuthDir, "anthropic", state)
		if !ok {
			return
		}
		if errStr := resultMap["error"]; errStr != "" {
			oauthErr := claude.NewOAuthError(errStr, "", http.StatusBadRequest)
			log.Error(claude.GetUserFriendlyMessage(oauthErr))
			h.oauth.SetError(state, "Bad request")
			return
		}
		if resultMap["state"] != state {
			authErr := claude.NewAuthenticationError(claude.ErrInvalidState, fmt.Errorf("expected %s, got %s", state, resultMap["state"]))
			log.Error(claude.GetUserFriendlyMessage(authErr))
			h.oauth.SetError(state, "State code error")
			return
		}

		// Parse code (Claude may append state after '#')
		rawCode := resultMap["code"]
		code := strings.Split(rawCode, "#")[0]

		// Exchange code for tokens using internal auth service
		bundle, errExchange := anthropicAuth.ExchangeCodeForTokens(ctx, code, state, pkceCodes)
		if errExchange != nil {
			authErr := claude.NewAuthenticationError(claude.ErrCodeExchangeFailed, errExchange)
			log.Errorf("Failed to exchange authorization code for tokens: %v", loginProxyError(ctx, authErr))
			h.oauth.SetError(state, "Failed to exchange authorization code for tokens")
			return
		}

		// Create token storage
		tokenStorage := anthropicAuth.CreateTokenStorage(bundle)
		record := &coreauth.Auth{
			ID:       fmt.Sprintf("claude-%s.json", tokenStorage.Email),
			Provider: "claude",
			FileName: fmt.Sprintf("claude-%s.json", tokenStorage.Email),
			Storage:  tokenStorage,
			Metadata: map[string]any{"email": tokenStorage.Email},
		}
		if ctx.Err() != nil || h.oauth.beginSave(state, "anthropic") != nil {
			return
		}
		savedPath, errSave := h.saveTokenRecord(context.WithoutCancel(ctx), record)
		if errSave != nil {
			log.Errorf("Failed to save authentication tokens: %v", loginProxyError(ctx, errSave))
			h.oauth.SetError(state, "Failed to save authentication tokens")
			return
		}

		fmt.Printf("Authentication successful! Token saved to %s\n", savedPath)
		if bundle.APIKey != "" {
			fmt.Println("API key obtained and saved")
		}
		fmt.Println("You can now use Claude services through this CLI")
		h.oauth.Complete(state)
	}) {
		return
	}

	c.JSON(200, gin.H{"status": "ok", "url": authURL, "state": state})
}

func (h *Handler) RequestCodexToken(c *gin.Context) {
	h.startCodexOAuth(c, nil, "", nil)
}

func (h *Handler) startCodexOAuth(c *gin.Context, target *codexRecoveryTarget, proxyURL string, exchange codexOAuthExchange) {
	c.Header("Cache-Control", "no-store")
	cfg := h.oauthLoginConfig(c)
	if cfg == nil {
		writeOAuthFailure(c, http.StatusServiceUnavailable, "oauth_unavailable", "configuration unavailable", true)
		return
	}

	fmt.Println("Initializing Codex authentication...")

	// Generate PKCE codes
	pkceCodes, err := codex.GeneratePKCECodes()
	if err != nil {
		log.Errorf("Failed to generate PKCE codes: %v", err)
		writeOAuthFailure(c, http.StatusInternalServerError, "oauth_pkce_failed", "failed to generate PKCE codes", true)
		return
	}

	// Generate random state parameter
	state, err := misc.GenerateRandomState()
	if err != nil {
		log.Errorf("Failed to generate state parameter: %v", err)
		writeOAuthFailure(c, http.StatusInternalServerError, "oauth_state_failed", "failed to generate state parameter", true)
		return
	}

	if target != nil {
		state = codexRecoveryStatePrefix + state
	}
	loginManager := h.loginRequest(c).manager
	loginStoreRevision, _ := loginManager.CodexLoginStoreVersion()
	loginDir := cfg.AuthDir
	openaiAuth := codex.NewCodexAuthWithProxyURL(cfg, proxyURL)
	if exchange == nil {
		exchange = openaiAuth.ExchangeCodeForTokens
	}

	// Generate authorization URL
	authURL, err := openaiAuth.GenerateAuthURL(state, pkceCodes)
	if err != nil {
		log.Errorf("Failed to generate authorization URL: %v", err)
		writeOAuthFailure(c, http.StatusInternalServerError, "oauth_url_failed", "failed to generate authorization url", true)
		return
	}

	isWebUI := isWebUIRequest(c)
	var forwarder *callbackForwarder
	if isWebUI {
		targetURL, errTarget := managementCallbackURL(cfg, "/codex/callback")
		if errTarget != nil {
			log.WithError(errTarget).Error("failed to compute codex callback target")
			writeOAuthFailure(c, http.StatusInternalServerError, "oauth_callback_unavailable", "callback server unavailable", true)
			return
		}
		var errStart error
		if forwarder, errStart = startCallbackForwarder(codexCallbackPort, "codex", targetURL); errStart != nil {
			log.WithError(errStart).Error("failed to start codex callback forwarder")
			writeOAuthFailure(c, http.StatusInternalServerError, "oauth_callback_unavailable", "failed to start callback server", true)
			return
		}
	}

	if !h.startOAuthCodeLogin(c, "codex", state, codexCallbackPort, forwarder, func(ctx context.Context) {
		defer openaiAuth.CloseIdleConnections()
		m, ok := h.oauth.waitCodeCallback(ctx, loginDir, "codex", state)
		if !ok {
			return
		}
		if m["error"] != "" || m["code"] == "" || m["state"] != state {
			h.oauth.SetError(state, "Invalid or denied authorization callback")
			return
		}
		if ctx.Err() != nil || !h.oauth.IsPending(state, "codex") {
			return
		}
		if target != nil {
			if _, current := h.currentCodexRecoveryAuth(target); !current {
				h.oauth.publishCodexRecovery(state, codexRecoveryResult{failure: errCodexRecoveryChanged})
				return
			}
		}
		bundle, errExchange := exchange(ctx, m["code"], pkceCodes)
		if errExchange != nil || bundle == nil {
			h.oauth.SetError(state, "Failed to exchange authorization code for tokens")
			return
		}
		if target != nil {
			h.completeCodexRecovery(ctx, state, target, openaiAuth.CreateTokenStorage(bundle))
			return
		}

		// Also validate injected exchanges before entering the save phase.
		now := time.Now().UTC()
		tokenStorage := openaiAuth.CreateTokenStorage(bundle)
		expiry, valid := codex.LoginExpiry(tokenStorage.AccessToken, tokenStorage.RefreshToken, tokenStorage.IDToken, tokenStorage.Expire, now)
		if !valid {
			h.oauth.SetError(state, "Invalid authorization token response")
			return
		}
		tokenStorage.Expire = expiry.Format(time.RFC3339Nano)
		tokenStorage.LastRefresh = now.Format(time.RFC3339)

		fileName, _ := tokenStorage.LoginFileName()
		record := &coreauth.Auth{
			ID:              fileName,
			Provider:        "codex",
			FileName:        fileName,
			Storage:         tokenStorage,
			LastRefreshedAt: now.Truncate(time.Second),
			Metadata: map[string]any{
				"type": "codex", "email": tokenStorage.Email, "account_id": tokenStorage.AccountID,
				"access_token": tokenStorage.AccessToken, "refresh_token": tokenStorage.RefreshToken,
				"id_token": tokenStorage.IDToken, "expired": tokenStorage.Expire, "last_refresh": tokenStorage.LastRefresh,
			},
		}
		if ctx.Err() != nil || h.oauth.beginSave(state, "codex") != nil {
			return
		}
		if failure := h.createCodexLogin(context.WithoutCancel(ctx), loginManager, loginStoreRevision, loginDir, record); failure != nil {
			h.oauth.publishCodexRecovery(state, codexRecoveryResult{failure: failure})
			return
		}
		h.oauth.Complete(state)
	}) {
		return
	}

	c.JSON(200, gin.H{"status": "ok", "url": authURL, "state": state})
}

func (h *Handler) RequestAntigravityToken(c *gin.Context) {
	cfg := h.oauthLoginConfig(c)
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}

	fmt.Println("Initializing Antigravity authentication...")

	authSvc := antigravity.NewAntigravityAuth(cfg, nil)

	state, errState := misc.GenerateRandomState()
	if errState != nil {
		log.Errorf("Failed to generate state parameter: %v", errState)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to generate state parameter"})
		return
	}

	redirectURI := fmt.Sprintf("http://localhost:%d/oauth-callback", antigravity.CallbackPort)
	authURL := authSvc.BuildAuthURL(state, redirectURI)

	isWebUI := isWebUIRequest(c)
	var forwarder *callbackForwarder
	if isWebUI {
		targetURL, errTarget := managementCallbackURL(cfg, "/antigravity/callback")
		if errTarget != nil {
			log.WithError(errTarget).Error("failed to compute antigravity callback target")
			c.JSON(http.StatusInternalServerError, gin.H{"error": "callback server unavailable"})
			return
		}
		var errStart error
		if forwarder, errStart = startCallbackForwarder(antigravity.CallbackPort, "antigravity", targetURL); errStart != nil {
			log.WithError(errStart).Error("failed to start antigravity callback forwarder")
			c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to start callback server"})
			return
		}
	}

	if !h.startOAuthCodeLogin(c, "antigravity", state, antigravity.CallbackPort, forwarder, func(ctx context.Context) {
		defer authSvc.CloseIdleConnections()
		payload, ok := h.oauth.waitCodeCallback(ctx, cfg.AuthDir, "antigravity", state)
		if !ok {
			return
		}
		if errStr := strings.TrimSpace(payload["error"]); errStr != "" {
			log.Errorf("Authentication failed: %s", errStr)
			h.oauth.SetError(state, "Authentication failed")
			return
		}
		if payloadState := strings.TrimSpace(payload["state"]); payloadState != "" && payloadState != state {
			log.Errorf("Authentication failed: state mismatch")
			h.oauth.SetError(state, "Authentication failed: state mismatch")
			return
		}
		authCode := strings.TrimSpace(payload["code"])
		if authCode == "" {
			log.Error("Authentication failed: code not found")
			h.oauth.SetError(state, "Authentication failed: code not found")
			return
		}

		tokenResp, errToken := authSvc.ExchangeCodeForTokens(ctx, authCode, redirectURI)
		if errToken != nil {
			log.Errorf("Failed to exchange token: %v", loginProxyError(ctx, errToken))
			h.oauth.SetError(state, "Failed to exchange token")
			return
		}

		accessToken := strings.TrimSpace(tokenResp.AccessToken)
		if accessToken == "" {
			log.Error("antigravity: token exchange returned empty access token")
			h.oauth.SetError(state, "Failed to exchange token")
			return
		}

		email, errInfo := authSvc.FetchUserInfo(ctx, accessToken)
		if errInfo != nil {
			log.Errorf("Failed to fetch user info: %v", loginProxyError(ctx, errInfo))
			h.oauth.SetError(state, "Failed to fetch user info")
			return
		}
		email = strings.TrimSpace(email)
		if email == "" {
			log.Error("antigravity: user info returned empty email")
			h.oauth.SetError(state, "Failed to fetch user info")
			return
		}

		projectID := ""
		if accessToken != "" {
			fetchedProjectID, errProject := authSvc.FetchProjectID(ctx, accessToken)
			if errProject != nil {
				log.Errorf("antigravity: failed to fetch project ID: %v", loginProxyError(ctx, errProject))
				h.oauth.SetError(state, "Failed to fetch project ID")
				return
			} else {
				projectID = strings.TrimSpace(fetchedProjectID)
				log.Infof("antigravity: obtained project ID %s", util.HideAPIKey(projectID))
			}
		}
		if projectID == "" {
			log.Error("antigravity: project ID discovery returned empty project")
			h.oauth.SetError(state, "Failed to fetch project ID")
			return
		}

		now := time.Now()
		metadata := map[string]any{
			"type":          "antigravity",
			"access_token":  tokenResp.AccessToken,
			"refresh_token": tokenResp.RefreshToken,
			"expires_in":    tokenResp.ExpiresIn,
			"timestamp":     now.UnixMilli(),
			"expired":       now.Add(time.Duration(tokenResp.ExpiresIn) * time.Second).Format(time.RFC3339),
		}
		if email != "" {
			metadata["email"] = email
		}
		if projectID != "" {
			metadata["project_id"] = projectID
		}

		fileName := antigravity.CredentialFileName(email)
		label := strings.TrimSpace(email)
		if label == "" {
			label = "antigravity"
		}

		record := &coreauth.Auth{
			ID:       fileName,
			Provider: "antigravity",
			FileName: fileName,
			Label:    label,
			Metadata: metadata,
		}
		if ctx.Err() != nil || h.oauth.beginSave(state, "antigravity") != nil {
			return
		}
		savedPath, errSave := h.saveTokenRecord(context.WithoutCancel(ctx), record)
		if errSave != nil {
			log.Errorf("Failed to save token to file: %v", loginProxyError(ctx, errSave))
			h.oauth.SetError(state, "Failed to save token to file")
			return
		}

		h.oauth.Complete(state)
		fmt.Printf("Authentication successful! Token saved to %s\n", savedPath)
		if projectID != "" {
			fmt.Printf("Using GCP project: %s\n", util.HideAPIKey(projectID))
		}
		fmt.Println("You can now use Antigravity services through this CLI")
	}) {
		return
	}

	c.JSON(200, gin.H{"status": "ok", "url": authURL, "state": state})
}

// RequestXAIToken starts the xAI OAuth device-code flow.
func (h *Handler) RequestXAIToken(c *gin.Context) {
	flow := strings.ToLower(strings.TrimSpace(c.Query("flow")))
	if flow == "pkce" {
		h.requestXAIPKCE(c)
		return
	}
	if flow != "" && flow != "device" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "flow must be device or pkce"})
		return
	}
	cfg := h.oauthLoginConfig(c)
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	setup, releaseSetup := h.loginSetup(c)
	defer releaseSetup()
	ctx := PopulateAuthContext(setup, c)

	fmt.Println("Initializing xAI authentication...")

	nonce, errState := misc.GenerateRandomState()
	if errState != nil {
		writeOAuthFailure(c, http.StatusInternalServerError, "oauth_unavailable", "login service unavailable", true)
		return
	}
	state := "xai-" + nonce
	authSvc := xaiauth.NewXAIAuth(cfg)
	deviceFlow, errStartDeviceFlow := authSvc.StartDeviceFlow(ctx)
	if errStartDeviceFlow != nil {
		log.Errorf("Failed to start xAI device flow: %v", loginProxyError(ctx, errStartDeviceFlow))
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to start device authorization flow"})
		return
	}
	authURL := strings.TrimSpace(deviceFlow.VerificationURIComplete)
	if authURL == "" {
		authURL = strings.TrimSpace(deviceFlow.VerificationURI)
	}

	if !h.startDeviceLogin(c, state, "xai", func(pollCtx context.Context) {
		ctx := context.WithoutCancel(pollCtx)

		fmt.Println("Waiting for xAI authentication...")
		bundle, errWaitForAuthorization := authSvc.WaitForAuthorization(pollCtx, deviceFlow)
		if errWaitForAuthorization != nil {
			if !h.oauth.IsPending(state, "xai") {
				return
			}
			log.Errorf("xAI authentication failed: %v", loginProxyError(ctx, errWaitForAuthorization))
			h.oauth.SetError(state, oauthSessionErrorWithCause("Authentication failed", loginProxyError(ctx, errWaitForAuthorization)))
			return
		}
		if !h.oauth.IsPending(state, "xai") {
			return
		}

		h.saveXAIAuthBundle(ctx, state, authSvc, bundle)
	}) {
		return
	}

	response := gin.H{"status": "ok", "url": authURL, "state": state, "flow": "device"}
	if userCode := strings.TrimSpace(deviceFlow.UserCode); userCode != "" {
		response["user_code"] = userCode
	}
	if deviceFlow.ExpiresIn > 0 {
		response["expires_in"] = deviceFlow.ExpiresIn
	} else {
		response["expires_in"] = int(xaiauth.MaxPollDuration / time.Second)
	}
	c.JSON(http.StatusOK, response)
}

func (h *Handler) RequestKimiToken(c *gin.Context) {
	cfg := h.oauthLoginConfig(c)
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	setup, releaseSetup := h.loginSetup(c)
	defer releaseSetup()
	ctx := PopulateAuthContext(setup, c)

	fmt.Println("Initializing Kimi authentication...")

	nonce, errState := misc.GenerateRandomState()
	if errState != nil {
		writeOAuthFailure(c, http.StatusInternalServerError, "oauth_unavailable", "login service unavailable", true)
		return
	}
	state := "kmi-" + nonce
	// Initialize Kimi auth service
	kimiAuth := kimi.NewKimiAuth(cfg)

	// Generate authorization URL
	deviceFlow, errStartDeviceFlow := kimiAuth.StartDeviceFlow(ctx)
	if errStartDeviceFlow != nil {
		log.Errorf("Failed to generate authorization URL: %v", loginProxyError(ctx, errStartDeviceFlow))
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to generate authorization url"})
		return
	}
	authURL := deviceFlow.VerificationURIComplete
	if authURL == "" {
		authURL = deviceFlow.VerificationURI
	}

	if !h.startDeviceLogin(c, state, "kimi", func(pollCtx context.Context) {
		ctx := context.WithoutCancel(pollCtx)
		fmt.Println("Waiting for authentication...")
		authBundle, errWaitForAuthorization := kimiAuth.WaitForAuthorization(pollCtx, deviceFlow)
		if !h.oauth.IsPending(state, "kimi") {
			return
		}
		if errWaitForAuthorization != nil {
			h.oauth.SetError(state, "Authentication failed")
			fmt.Printf("Authentication failed: %v\n", loginProxyError(ctx, errWaitForAuthorization))
			return
		}

		// Create token storage
		tokenStorage := kimiAuth.CreateTokenStorage(authBundle)

		metadata := map[string]any{
			"type":          "kimi",
			"access_token":  authBundle.TokenData.AccessToken,
			"refresh_token": authBundle.TokenData.RefreshToken,
			"token_type":    authBundle.TokenData.TokenType,
			"scope":         authBundle.TokenData.Scope,
			"timestamp":     time.Now().UnixMilli(),
		}
		if authBundle.TokenData.ExpiresAt > 0 {
			expired := time.Unix(authBundle.TokenData.ExpiresAt, 0).UTC().Format(time.RFC3339)
			metadata["expired"] = expired
		}
		if strings.TrimSpace(authBundle.DeviceID) != "" {
			metadata["device_id"] = strings.TrimSpace(authBundle.DeviceID)
		}

		fileName := fmt.Sprintf("kimi-%d.json", time.Now().UnixMilli())
		record := &coreauth.Auth{
			ID:       fileName,
			Provider: "kimi",
			FileName: fileName,
			Label:    "Kimi User",
			Storage:  tokenStorage,
			Metadata: metadata,
		}
		if errGuard := h.oauth.beginSave(state, "kimi"); errGuard != nil {
			return
		}
		savedPath, errSave := h.saveTokenRecord(ctx, record)
		if errSave != nil {
			log.Errorf("Failed to save authentication tokens: %v", loginProxyError(ctx, errSave))
			h.oauth.SetError(state, "Failed to save authentication tokens")
			return
		}

		fmt.Printf("Authentication successful! Token saved to %s\n", savedPath)
		fmt.Println("You can now use Kimi services through this CLI")
		h.oauth.Complete(state)
	}) {
		return
	}

	c.JSON(200, gin.H{"status": "ok", "url": authURL, "state": state})
}
