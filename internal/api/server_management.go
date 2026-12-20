package api

import (
	"context"
	"net/http"
	"os"
	"strings"

	"github.com/gin-gonic/gin"
	managementHandlers "github.com/router-for-me/CLIProxyAPI/v6/internal/api/handlers/management"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/managementasset"
	log "github.com/sirupsen/logrus"
)

func (s *Server) currentManagementAccessPrefix() string {
	current := s.currentConfig()
	if current == nil {
		return ""
	}
	return config.ManagementAccessPathPrefix(current.RemoteManagement.AccessPath)
}

// ReconcileChatGPTWebManualReloginOperations finalizes durable operations after auth loading completes.
func (s *Server) ReconcileChatGPTWebManualReloginOperations() error {
	if s == nil || s.mgmt == nil {
		return nil
	}
	return s.mgmt.ReconcileChatGPTWebManualReloginOperations()
}

func (s *Server) activeManagementPrefixMiddleware(registeredPrefix string) gin.HandlerFunc {
	return func(c *gin.Context) {
		if s.currentManagementAccessPrefix() != registeredPrefix {
			c.AbortWithStatus(http.StatusNotFound)
			return
		}
		c.Next()
	}
}

func (s *Server) registerManagementSurfaceRoutes() {
	if s == nil || s.engine == nil {
		return
	}
	prefix := s.currentManagementAccessPrefix()
	routes := []struct {
		path    string
		handler gin.HandlerFunc
	}{
		{config.JoinManagementAccessPath(prefix, "/management.html"), s.serveManagementControlPanel},
		{config.JoinManagementAccessPath(prefix, "/anthropic/callback"), s.oauthCallbackHandler("anthropic")},
		{config.JoinManagementAccessPath(prefix, "/codex/callback"), s.oauthCallbackHandler("codex")},
		{config.JoinManagementAccessPath(prefix, "/google-ultra/callback"), s.oauthCallbackHandler("google-ultra")},
		{config.JoinManagementAccessPath(prefix, "/antigravity/callback"), s.oauthCallbackHandler("antigravity")},
	}

	s.managementRoutesMu.Lock()
	defer s.managementRoutesMu.Unlock()
	for _, route := range routes {
		if _, exists := s.managementSurfacePaths[route.path]; exists {
			continue
		}
		s.managementSurfacePaths[route.path] = struct{}{}
		s.engine.GET(route.path, s.activeManagementPrefixMiddleware(prefix), route.handler)
	}
}

func (s *Server) oauthCallbackHandler(provider string) gin.HandlerFunc {
	return func(c *gin.Context) {
		code := c.Query("code")
		state := c.Query("state")
		errStr := c.Query("error")
		if errStr == "" {
			errStr = c.Query("error_description")
		}
		if current := s.currentConfig(); state != "" && current != nil {
			_, _ = managementHandlers.WriteOAuthCallbackFileForPendingSession(current.AuthDir, provider, state, code, errStr)
		}
		c.Header("Content-Type", "text/html; charset=utf-8")
		c.String(http.StatusOK, oauthCallbackSuccessHTML)
	}
}

func (s *Server) registerManagementRoutes() {
	if s == nil || s.engine == nil || s.mgmt == nil {
		return
	}
	prefix := s.currentManagementAccessPrefix()
	apiPrefix := config.JoinManagementAccessPath(prefix, "/v0/management")

	s.managementRoutesMu.Lock()
	if _, exists := s.managementAPIPrefixes[apiPrefix]; exists {
		s.managementRoutesMu.Unlock()
		return
	}
	s.managementAPIPrefixes[apiPrefix] = struct{}{}
	s.managementRoutesMu.Unlock()

	log.Infof("management routes registered at %s", apiPrefix)

	mgmt := s.engine.Group(apiPrefix)
	mgmt.Use(s.activeManagementPrefixMiddleware(prefix), s.managementAvailabilityMiddleware(), s.mgmt.Middleware(), s.startupManagementMiddleware(), s.mgmt.ConfigMutationMiddleware())
	s.registerManagementStatusAndUsage(mgmt)
	s.registerManagementServerSettings(mgmt)
	s.registerManagementNetworkAndQuota(mgmt)
	s.registerManagementAccessKeys(mgmt)
	s.registerManagementLogs(mgmt)
	s.registerManagementRouting(mgmt)
	s.registerManagementProviders(mgmt)
	s.registerManagementCredentials(mgmt)
	s.registerManagementWebAccounts(mgmt)
	s.registerManagementOAuth(mgmt)
}

func (s *Server) registerManagementStatusAndUsage(mgmt *gin.RouterGroup) {
	mgmt.GET("/server/server-id", s.mgmt.GetServerID)
	mgmt.GET("/startup/status", s.getStartupStatus)
	mgmt.GET("/network/client-ip", s.managementClientIP)
	mgmt.GET("/available-models", s.mgmt.GetAvailableModels)
	mgmt.GET("/usage", s.mgmt.GetUsageStatistics)
	mgmt.DELETE("/usage", s.mgmt.ClearUsageStatistics)
	mgmt.POST("/usage/prune", s.mgmt.PruneUsageHistory)
	mgmt.GET("/usage/prune/:task_id", s.mgmt.GetUsagePruneTask)
	mgmt.GET("/usage/meta", s.mgmt.GetUsageMeta)
	mgmt.GET("/usage/summary", s.mgmt.GetUsageSummary)
	mgmt.GET("/usage/details", s.mgmt.GetUsageDetails)
	mgmt.GET("/usage/failures/summary", s.mgmt.GetUsageFailureSummary)
	mgmt.GET("/usage/auths", s.mgmt.GetUsageAuthSummaries)
	mgmt.GET("/usage/facets", s.mgmt.GetUsageFacets)
	mgmt.GET("/usage/series", s.mgmt.GetUsageSeries)
	mgmt.GET("/usage/health", s.mgmt.GetUsageHealth)
	mgmt.GET("/usage/rates", s.mgmt.GetUsageRates)
	mgmt.GET("/admission/options", s.mgmt.GetAdmissionOptions)
	mgmt.GET("/usage/traffic", s.mgmt.GetTraffic)
	mgmt.POST("/auth-files/traffic", s.mgmt.GetCredentialTraffic)
	mgmt.GET("/provider-credentials/:id", s.mgmt.GetProviderCredential)
	mgmt.POST("/provider-credentials/:id/models", s.mgmt.DiscoverProviderCredentialModels)
	mgmt.POST("/provider-credentials", s.mgmt.CreateProviderCredential)
	mgmt.POST("/provider-credentials/models", s.mgmt.DiscoverProviderCredentialModels)
	mgmt.PATCH("/provider-credentials/:id", s.mgmt.PatchProviderCredential)
	mgmt.DELETE("/provider-credentials/:id", s.mgmt.DeleteProviderCredential)
	mgmt.POST("/auth-files/fill-order/preview", s.mgmt.PreviewFillOrder)
	mgmt.POST("/auth-files/fill-order/move", s.mgmt.MoveFillOrder)
	mgmt.POST("/api-keys/traffic", s.mgmt.GetKeyTraffic)
	mgmt.GET("/usage/tokens", s.mgmt.GetUsageTokens)
	mgmt.GET("/usage/costs", s.mgmt.GetUsageCosts)
	mgmt.GET("/usage/prices", s.mgmt.GetUsagePrices)
	mgmt.PUT("/usage/billing", s.mgmt.PutUsageBilling)
	mgmt.PUT("/usage/prices", s.mgmt.PutUsagePrices)
	mgmt.PATCH("/usage/prices", s.mgmt.PatchUsagePrices)
	mgmt.DELETE("/usage/prices", s.mgmt.DeleteUsagePrices)
	mgmt.DELETE("/usage/prices/*model", s.mgmt.DeleteUsagePrice)
	mgmt.GET("/usage/auths/:auth_index/models", s.mgmt.GetUsageAuthModelSummaries)
	mgmt.GET("/usage/auths/:auth_index", s.mgmt.GetUsageAuthSummary)
	mgmt.GET("/usage/export", s.mgmt.ExportUsageStatistics)
	mgmt.POST("/usage/import", s.mgmt.ImportUsageStatistics)
	mgmt.GET("/usage/storage-config", s.mgmt.GetUsageStorageConfig)
	mgmt.PUT("/usage/storage-config", s.mgmt.PutUsageStorageConfig)
	mgmt.PATCH("/usage/storage-config", s.mgmt.PutUsageStorageConfig)
}

func (s *Server) registerManagementServerSettings(mgmt *gin.RouterGroup) {
	mgmt.GET("/config", s.mgmt.GetConfig)
	mgmt.PATCH("/config", s.mgmt.ConfigField)
	mgmt.GET("/config/*path", s.mgmt.ConfigField)
	mgmt.PUT("/config/*path", s.mgmt.ConfigField)
	mgmt.PATCH("/config/*path", s.mgmt.ConfigField)
	mgmt.DELETE("/config/*path", s.mgmt.ConfigField)
	mgmt.GET("/config.yaml", s.mgmt.GetConfigYAML)
	mgmt.PUT("/config.yaml", s.mgmt.PutConfigYAML)
	mgmt.GET("/request-body-audit", s.mgmt.GetRequestBodyAudit)
	mgmt.PUT("/request-body-audit", s.mgmt.PutRequestBodyAudit)
	mgmt.GET("/latest-version", s.mgmt.GetLatestVersion)
	mgmt.GET("/control-panel/update", s.mgmt.GetControlPanelUpdate)
	mgmt.POST("/control-panel/update", s.mgmt.PostControlPanelUpdate)

	mgmt.GET("/debug", s.mgmt.GetDebug)
	mgmt.PUT("/debug", s.mgmt.PutDebug)
	mgmt.PATCH("/debug", s.mgmt.PutDebug)

	mgmt.GET("/pprof/config", s.mgmt.GetPprofConfig)
	mgmt.GET("/pprof/enable", s.mgmt.GetPprofEnable)
	mgmt.PUT("/pprof/enable", s.mgmt.PutPprofEnable)
	mgmt.PATCH("/pprof/enable", s.mgmt.PutPprofEnable)
	mgmt.GET("/pprof/addr", s.mgmt.GetPprofAddr)
	mgmt.PUT("/pprof/addr", s.mgmt.PutPprofAddr)
	mgmt.PATCH("/pprof/addr", s.mgmt.PutPprofAddr)
	mgmt.GET("/pprof/profile/:profile", s.mgmt.GetPprofProfile)
	mgmt.GET("/system/metrics", s.mgmt.GetSystemMetrics)
	mgmt.GET("/storage/history", s.mgmt.GetStorageHistory)
	mgmt.GET("/routing/diagnostics", s.mgmt.GetRoutingDiagnostics)
	mgmt.POST("/routing/diagnostics", s.mgmt.PreviewRouting)
	mgmt.PATCH("/routing/credentials", s.mgmt.ChangeRoutingCredentials)
	mgmt.POST("/routing/service-tier-preview", s.mgmt.PreviewServiceTier)
	mgmt.GET("/routing/session-bindings", s.mgmt.GetRoutingSessionBindings)
	mgmt.POST("/routing/session-bindings/unbind", s.mgmt.UnbindRoutingSession)

	mgmt.GET("/logging-to-file", s.mgmt.GetLoggingToFile)
	mgmt.PUT("/logging-to-file", s.mgmt.PutLoggingToFile)
	mgmt.PATCH("/logging-to-file", s.mgmt.PutLoggingToFile)

	mgmt.GET("/logs-max-total-size-mb", s.mgmt.GetLogsMaxTotalSizeMB)
	mgmt.PUT("/logs-max-total-size-mb", s.mgmt.PutLogsMaxTotalSizeMB)
	mgmt.PATCH("/logs-max-total-size-mb", s.mgmt.PutLogsMaxTotalSizeMB)
	mgmt.GET("/logs-retention-days", s.mgmt.GetLogsRetentionDays)
	mgmt.PUT("/logs-retention-days", s.mgmt.PutLogsRetentionDays)
	mgmt.PATCH("/logs-retention-days", s.mgmt.PutLogsRetentionDays)

	mgmt.GET("/error-logs-max-files", s.mgmt.GetErrorLogsMaxFiles)
	mgmt.PUT("/error-logs-max-files", s.mgmt.PutErrorLogsMaxFiles)
	mgmt.PATCH("/error-logs-max-files", s.mgmt.PutErrorLogsMaxFiles)

	mgmt.GET("/usage-statistics-enabled", s.mgmt.GetUsageStatisticsEnabled)
	mgmt.PUT("/usage-statistics-enabled", s.mgmt.PutUsageStatisticsEnabled)
	mgmt.PATCH("/usage-statistics-enabled", s.mgmt.PutUsageStatisticsEnabled)
}

func (s *Server) registerManagementNetworkAndQuota(mgmt *gin.RouterGroup) {
	mgmt.GET("/proxy-url", s.mgmt.GetProxyURL)
	mgmt.PUT("/proxy-url", s.mgmt.PutProxyURL)
	mgmt.PATCH("/proxy-url", s.mgmt.PutProxyURL)
	mgmt.DELETE("/proxy-url", s.mgmt.DeleteProxyURL)
	mgmt.GET("/proxy-url/check", s.mgmt.GetProxyURLCheck)
	mgmt.POST("/proxy-url/check", s.mgmt.PostProxyURLCheck)
	mgmt.GET("/proxy-health-check", s.mgmt.GetProxyHealthCheck)
	mgmt.PATCH("/proxy-health-check", s.mgmt.PatchProxyHealthCheck)
	mgmt.POST("/proxy-health-check/test", s.mgmt.PostProxyHealthCheckTest)
	mgmt.GET("/proxy-ip", s.mgmt.GetProxyIP)
	mgmt.PATCH("/proxy-ip", s.mgmt.PatchProxyIP)
	mgmt.GET("/proxy-ip/status", s.mgmt.GetProxyIPStatus)
	mgmt.GET("/proxy-ip/credentials", s.mgmt.GetProxyRegionCredentials)
	mgmt.POST("/proxy-ip/preview", s.mgmt.PreviewProxyIP)
	mgmt.POST("/proxy-ip/refresh", s.mgmt.RefreshProxyIP)
	mgmt.GET("/codex/time-context", s.mgmt.GetCodexTimeContext)
	mgmt.PATCH("/codex/time-context", s.mgmt.PatchCodexTimeContext)
	mgmt.GET("/proxy-pools", s.mgmt.GetProxyPools)
	mgmt.POST("/proxy-pools", s.mgmt.PostProxyPool)
	mgmt.PATCH("/proxy-pools/:name", s.mgmt.PatchProxyPool)
	mgmt.DELETE("/proxy-pools/:name", s.mgmt.DeleteProxyPool)
	mgmt.GET("/proxy-pools/:name/status", s.mgmt.GetProxyPoolStatus)
	mgmt.POST("/proxy-pools/:name/check", s.mgmt.CheckProxyPool)
	mgmt.POST("/proxy-pools/:name/check-tasks", s.mgmt.PostProxyPoolCheckTask)
	mgmt.GET("/proxy-pools/:name/check-tasks", s.mgmt.GetProxyPoolCheckTasks)
	mgmt.GET("/proxy-pools/:name/check-tasks/:task_id", s.mgmt.GetProxyPoolCheckTask)
	mgmt.GET("/proxy-rules", s.mgmt.GetProxyRules)
	mgmt.PUT("/proxy-rules", s.mgmt.PutProxyRules)
	mgmt.GET("/proxy-bindings", s.mgmt.GetProxyBindings)
	mgmt.POST("/proxy-bindings/rebind", s.mgmt.RebindProxyBindings)

	mgmt.POST("/api-call", s.mgmt.APICall)

	mgmt.GET("/quota-exceeded/switch-project", s.mgmt.GetSwitchProject)
	mgmt.PUT("/quota-exceeded/switch-project", s.mgmt.PutSwitchProject)
	mgmt.PATCH("/quota-exceeded/switch-project", s.mgmt.PutSwitchProject)

	mgmt.GET("/quota-exceeded/switch-preview-model", s.mgmt.GetSwitchPreviewModel)
	mgmt.PUT("/quota-exceeded/switch-preview-model", s.mgmt.PutSwitchPreviewModel)
	mgmt.PATCH("/quota-exceeded/switch-preview-model", s.mgmt.PutSwitchPreviewModel)
}

func (s *Server) registerManagementAccessKeys(mgmt *gin.RouterGroup) {
	mgmt.GET("/api-keys", s.mgmt.GetAPIKeys)
	mgmt.PUT("/api-keys", s.mgmt.PutAPIKeys)
	mgmt.PATCH("/api-keys", s.mgmt.PatchAPIKeys)
	mgmt.DELETE("/api-keys", s.mgmt.DeleteAPIKeys)
	mgmt.GET("/api-key-groups", s.mgmt.GetAPIKeyGroups)
	mgmt.PUT("/api-key-groups", s.mgmt.PutAPIKeyGroups)
	mgmt.PATCH("/api-key-groups", s.mgmt.PatchAPIKeyGroups)
	mgmt.DELETE("/api-key-groups", s.mgmt.DeleteAPIKeyGroups)

	mgmt.GET("/gemini-api-key", s.mgmt.GetGeminiKeys)
	mgmt.PUT("/gemini-api-key", s.mgmt.PutGeminiKeys)
	mgmt.PATCH("/gemini-api-key", s.mgmt.PatchGeminiKey)
	mgmt.DELETE("/gemini-api-key", s.mgmt.DeleteGeminiKey)

	mgmt.GET("/interactions-api-key", s.mgmt.GetInteractionsKeys)
	mgmt.PUT("/interactions-api-key", s.mgmt.PutInteractionsKeys)
	mgmt.PATCH("/interactions-api-key", s.mgmt.PatchInteractionsKey)
	mgmt.DELETE("/interactions-api-key", s.mgmt.DeleteInteractionsKey)
}

func (s *Server) registerManagementLogs(mgmt *gin.RouterGroup) {
	mgmt.GET("/logs", s.mgmt.GetLogs)
	s.mgmt.RegisterRequestCaptureRoutes(mgmt)
	mgmt.GET("/logs/status", s.mgmt.GetLogsStatus)
	mgmt.GET("/logs/requests", s.mgmt.ListRequestLogs)
	mgmt.GET("/logs/requests/:id", s.mgmt.GetStoredRequestLog)
	mgmt.GET("/logs/requests/:id/parts/:part", s.mgmt.GetStoredRequestPart)
	mgmt.GET("/logs/requests/:id/export", s.mgmt.ExportStoredRequestLog)
	mgmt.POST("/logs/prune/preview", s.mgmt.PreviewLogPrune)
	mgmt.GET("/logs/stream", s.mgmt.StreamLogs)
	mgmt.DELETE("/logs", s.mgmt.DeleteLogs)
	mgmt.POST("/logs/prune", s.mgmt.PruneLogHistory)
	mgmt.GET("/request-error-logs", s.mgmt.GetRequestErrorLogs)
	mgmt.GET("/request-error-logs/:name", s.mgmt.DownloadRequestErrorLog)
	mgmt.GET("/request-log-by-id/:id", s.mgmt.GetRequestLogByID)
	mgmt.GET("/request-log", s.mgmt.GetRequestLog)
	mgmt.PUT("/request-log", s.mgmt.PutRequestLog)
	mgmt.PATCH("/request-log", s.mgmt.PutRequestLog)
	mgmt.GET("/ws-auth", s.mgmt.GetWebsocketAuth)
	mgmt.PUT("/ws-auth", s.mgmt.PutWebsocketAuth)
	mgmt.PATCH("/ws-auth", s.mgmt.PutWebsocketAuth)
}

func (s *Server) registerManagementRouting(mgmt *gin.RouterGroup) {
	mgmt.GET("/request-retry", s.mgmt.GetRequestRetry)
	mgmt.PUT("/request-retry", s.mgmt.PutRequestRetry)
	mgmt.PATCH("/request-retry", s.mgmt.PutRequestRetry)
	mgmt.GET("/request-body-release", s.mgmt.GetRequestBodyRelease)
	mgmt.PUT("/request-body-release", s.mgmt.PutRequestBodyRelease)
	mgmt.PATCH("/request-body-release", s.mgmt.PutRequestBodyRelease)
	mgmt.GET("/non-retryable-errors", s.mgmt.GetNonRetryableErrors)
	mgmt.PUT("/non-retryable-errors", s.mgmt.PutNonRetryableErrors)
	mgmt.PATCH("/non-retryable-errors", s.mgmt.PutNonRetryableErrors)
	mgmt.GET("/auth-model-exclusions", s.mgmt.GetAuthModelExclusions)
	mgmt.PUT("/auth-model-exclusions", s.mgmt.PutAuthModelExclusions)
	mgmt.PATCH("/auth-model-exclusions", s.mgmt.PutAuthModelExclusions)
	mgmt.GET("/max-retry-credentials", s.mgmt.GetMaxRetryCredentials)
	mgmt.PUT("/max-retry-credentials", s.mgmt.PutMaxRetryCredentials)
	mgmt.PATCH("/max-retry-credentials", s.mgmt.PutMaxRetryCredentials)
	mgmt.GET("/max-retry-interval", s.mgmt.GetMaxRetryInterval)
	mgmt.PUT("/max-retry-interval", s.mgmt.PutMaxRetryInterval)
	mgmt.PATCH("/max-retry-interval", s.mgmt.PutMaxRetryInterval)

	mgmt.GET("/force-model-prefix", s.mgmt.GetForceModelPrefix)
	mgmt.PUT("/force-model-prefix", s.mgmt.PutForceModelPrefix)
	mgmt.PATCH("/force-model-prefix", s.mgmt.PutForceModelPrefix)

	mgmt.GET("/routing/strategy", s.mgmt.GetRoutingStrategy)
	mgmt.PUT("/routing/strategy", s.mgmt.PutRoutingStrategy)
	mgmt.PATCH("/routing/strategy", s.mgmt.PutRoutingStrategy)
	mgmt.GET("/routing/fill-first-range", s.mgmt.GetRoutingFillFirstRange)
	mgmt.PUT("/routing/fill-first-range", s.mgmt.PutRoutingFillFirstRange)
	mgmt.PATCH("/routing/fill-first-range", s.mgmt.PutRoutingFillFirstRange)
	mgmt.GET("/routing/fill-first-per-auth-rpm", s.mgmt.GetRoutingFillFirstPerAuthRPM)
	mgmt.PUT("/routing/fill-first-per-auth-rpm", s.mgmt.PutRoutingFillFirstPerAuthRPM)
	mgmt.PATCH("/routing/fill-first-per-auth-rpm", s.mgmt.PutRoutingFillFirstPerAuthRPM)
	mgmt.GET("/routing/per-auth-request-limit", s.mgmt.GetRoutingPerAuthRequestLimit)
	mgmt.PUT("/routing/per-auth-request-limit", s.mgmt.PutRoutingPerAuthRequestLimit)
	mgmt.PATCH("/routing/per-auth-request-limit", s.mgmt.PutRoutingPerAuthRequestLimit)
	mgmt.GET("/routing/per-auth-request-window-minutes", s.mgmt.GetRoutingPerAuthRequestWindowMinutes)
	mgmt.PUT("/routing/per-auth-request-window-minutes", s.mgmt.PutRoutingPerAuthRequestWindowMinutes)
	mgmt.PATCH("/routing/per-auth-request-window-minutes", s.mgmt.PutRoutingPerAuthRequestWindowMinutes)
	mgmt.GET("/routing/priority-overrides", s.mgmt.GetRoutingPriorityOverrides)
	mgmt.GET("/routing/credential-options", s.mgmt.GetRoutingCredentialOptions)
	mgmt.POST("/routing/credential-options", s.mgmt.LookupRoutingCredentials)
	mgmt.PUT("/routing/priority-overrides", s.mgmt.PutRoutingPriorityOverrides)
	mgmt.PATCH("/routing/priority-overrides", s.mgmt.PutRoutingPriorityOverrides)
}

func (s *Server) registerManagementProviders(mgmt *gin.RouterGroup) {
	mgmt.GET("/claude-api-key", s.mgmt.GetClaudeKeys)
	mgmt.PUT("/claude-api-key", s.mgmt.PutClaudeKeys)
	mgmt.PATCH("/claude-api-key", s.mgmt.PatchClaudeKey)
	mgmt.DELETE("/claude-api-key", s.mgmt.DeleteClaudeKey)

	mgmt.GET("/xai-api-key", s.mgmt.GetXAIKeys)
	mgmt.PUT("/xai-api-key", s.mgmt.PutXAIKeys)
	mgmt.PATCH("/xai-api-key", s.mgmt.PatchXAIKey)
	mgmt.DELETE("/xai-api-key", s.mgmt.DeleteXAIKey)
	mgmt.GET("/codex-api-key", s.mgmt.GetCodexKeys)
	mgmt.PUT("/codex-api-key", s.mgmt.PutCodexKeys)
	mgmt.PATCH("/codex-api-key", s.mgmt.PatchCodexKey)
	mgmt.DELETE("/codex-api-key", s.mgmt.DeleteCodexKey)

	mgmt.GET("/openai-compatibility", s.mgmt.GetOpenAICompat)
	mgmt.PUT("/openai-compatibility", s.mgmt.PutOpenAICompat)
	mgmt.PATCH("/openai-compatibility", s.mgmt.PatchOpenAICompat)
	mgmt.DELETE("/openai-compatibility", s.mgmt.DeleteOpenAICompat)

	mgmt.GET("/vertex-api-key", s.mgmt.GetVertexCompatKeys)
	mgmt.PUT("/vertex-api-key", s.mgmt.PutVertexCompatKeys)
	mgmt.PATCH("/vertex-api-key", s.mgmt.PatchVertexCompatKey)
	mgmt.DELETE("/vertex-api-key", s.mgmt.DeleteVertexCompatKey)

	mgmt.GET("/oauth-excluded-models", s.mgmt.GetOAuthExcludedModels)
	mgmt.PUT("/oauth-excluded-models", s.mgmt.PutOAuthExcludedModels)
	mgmt.PATCH("/oauth-excluded-models", s.mgmt.PatchOAuthExcludedModels)
	mgmt.DELETE("/oauth-excluded-models", s.mgmt.DeleteOAuthExcludedModels)

	mgmt.GET("/oauth-request-scoped-errors", s.mgmt.GetOAuthRequestScopedErrors)
	mgmt.PUT("/oauth-request-scoped-errors", s.mgmt.PutOAuthRequestScopedErrors)
	mgmt.PATCH("/oauth-request-scoped-errors", s.mgmt.PatchOAuthRequestScopedErrors)
	mgmt.DELETE("/oauth-request-scoped-errors", s.mgmt.DeleteOAuthRequestScopedErrors)

	mgmt.GET("/oauth-model-alias", s.mgmt.GetOAuthModelAlias)
	mgmt.PUT("/oauth-model-alias", s.mgmt.PutOAuthModelAlias)
	mgmt.PATCH("/oauth-model-alias", s.mgmt.PatchOAuthModelAlias)
	mgmt.DELETE("/oauth-model-alias", s.mgmt.DeleteOAuthModelAlias)
}

func (s *Server) registerManagementCredentials(mgmt *gin.RouterGroup) {
	mgmt.GET("/auth-files", s.mgmt.ListAuthFiles)
	mgmt.GET("/auth-files/selection", s.mgmt.ListAuthFileSelection)
	mgmt.GET("/auth-files/models", s.mgmt.GetAuthFileModels)
	mgmt.POST("/auth-files/xai/models/refresh", s.mgmt.RefreshXAIModels)
	mgmt.GET("/auth-files/xai/options", s.mgmt.GetXAIOptions)
	mgmt.POST("/auth-files/xai/headers/preview", s.mgmt.PreviewXAIHeaders)
	mgmt.POST("/auth-files/models/probe", s.mgmt.ProbeAuthFileModel)
	mgmt.POST("/auth-files/verify", s.mgmt.VerifyAuthFileInference)
	mgmt.POST("/auth-files/refresh", s.mgmt.RefreshAuthFiles)
	mgmt.POST("/auth-files/codex/reauthorize", s.mgmt.ReauthorizeCodexCredential)
	mgmt.POST("/auth-files/proxy/check", s.mgmt.CheckAuthFileProxy)
	mgmt.POST("/auth-files/codex/state", s.mgmt.CodexStateAction)
	mgmt.GET("/auth-files/codex/state", s.mgmt.GetCodexState)
	mgmt.GET("/auth-files/codex/state/options", s.mgmt.GetCodexStateOptions)
	mgmt.POST("/auth-files/codex/state/preview", s.mgmt.PreviewCodexState)
	mgmt.POST("/auth-files/codex/state/proxy/check", s.mgmt.CheckCodexStateProxy)
	mgmt.GET("/auth-files/response-model-rewrite", s.mgmt.GetAuthFileResponseModelRewrite)
	mgmt.GET("/auth-files/codex/response-guard/options", s.mgmt.GetCodexResponseGuardOptions)
	mgmt.POST("/auth-files/codex/response-guard/preview", s.mgmt.PreviewCodexResponseGuard)
	mgmt.POST("/auth-files/codex/identity/preview", s.mgmt.PreviewCodexIdentityPolicy)
	mgmt.GET("/auth-files/errors", s.mgmt.GetAuthFileErrorHistory)
	mgmt.GET("/model-definitions/:channel", s.mgmt.GetStaticModelDefinitions)
	mgmt.GET("/model-definitions/status", s.mgmt.ModelCatalogStatus)
	mgmt.POST("/model-definitions/refresh", s.mgmt.RefreshModelCatalogs)
	mgmt.GET("/auth-files/download", s.mgmt.DownloadAuthFile)
	mgmt.POST("/auth-files/archive", s.mgmt.DownloadAuthFilesArchive)
	mgmt.POST("/auth-files", s.mgmt.UploadAuthFile)
	mgmt.DELETE("/auth-files", s.mgmt.DeleteAuthFile)
	mgmt.POST("/auth-files/restore", s.mgmt.RestoreAuthFile)
	mgmt.GET("/auth-files/codex/plan-type-refresh", s.mgmt.GetCodexPlanTypeRefreshStatus)
	mgmt.POST("/auth-files/codex/plan-type-refresh", s.mgmt.StartCodexPlanTypeRefresh)
	mgmt.PATCH("/auth-files/codex/plan-type-refresh", s.mgmt.ControlCodexPlanTypeRefresh)
	mgmt.DELETE("/auth-files/codex/plan-type-refresh", s.mgmt.ClearCodexPlanTypeRefresh)
	mgmt.POST("/codex/agent-identity/conversion-tasks", s.mgmt.StartCodexAgentIdentityConversionTask)
	mgmt.GET("/codex/agent-identity/conversion-tasks/:id", s.mgmt.GetCodexAgentIdentityConversionTask)
	mgmt.DELETE("/codex/agent-identity/conversion-tasks/:id", s.mgmt.CancelCodexAgentIdentityConversionTask)
	mgmt.POST("/auth-files/cooldowns/clear", s.mgmt.ClearAllAuthCooldowns)
	mgmt.POST("/auth-files/cooldowns/clear-selected", s.mgmt.ClearSelectedAuthCooldowns)
	mgmt.PATCH("/auth-files/status", s.mgmt.PatchAuthFileStatus)
	mgmt.PATCH("/auth-files/fields", s.mgmt.PatchAuthFileFields)
	mgmt.PUT("/auth-files/content", s.mgmt.PutAuthFileContent)
	mgmt.POST("/vertex/import", s.mgmt.ImportVertexCredential)
}

func (s *Server) registerManagementWebAccounts(mgmt *gin.RouterGroup) {
	mgmt.POST("/chatgpt-web/login-tasks", s.mgmt.StartChatGPTWebLoginTask)
	mgmt.GET("/chatgpt-web/login-tasks/:id", s.mgmt.GetChatGPTWebLoginTask)
	mgmt.DELETE("/chatgpt-web/login-tasks/:id", s.mgmt.CancelChatGPTWebLoginTask)
	mgmt.POST("/chatgpt-web/import-tasks", s.mgmt.StartChatGPTWebImportTask)
	mgmt.GET("/chatgpt-web/import-tasks/:id", s.mgmt.GetChatGPTWebImportTask)
	mgmt.DELETE("/chatgpt-web/import-tasks/:id", s.mgmt.CancelChatGPTWebImportTask)
	mgmt.GET("/chatgpt-web/capabilities", s.mgmt.GetChatGPTWebCapabilities)
	mgmt.GET("/chatgpt-web/library-cleanup", s.mgmt.GetChatGPTWebLibraryCleanup)
	mgmt.POST("/chatgpt-web/library-cleanup", s.mgmt.StartChatGPTWebLibraryCleanup)
	mgmt.DELETE("/chatgpt-web/library-cleanup/:id", s.mgmt.CancelChatGPTWebLibraryCleanup)
	mgmt.GET("/chatgpt-web/import", s.mgmt.GetChatGPTWebImport)
	mgmt.PUT("/chatgpt-web/import", s.mgmt.PutChatGPTWebImport)
	mgmt.PATCH("/chatgpt-web/import", s.mgmt.PatchChatGPTWebImport)
	mgmt.POST("/chatgpt-web/conversion-tasks", s.mgmt.StartChatGPTWebConversionTask)
	mgmt.GET("/chatgpt-web/conversion-tasks/:id", s.mgmt.GetChatGPTWebConversionTask)
	mgmt.DELETE("/chatgpt-web/conversion-tasks/:id", s.mgmt.CancelChatGPTWebConversionTask)
	mgmt.POST("/chatgpt-web/auth-files/:name/relogin", s.mgmt.ReloginChatGPTWebAuth)
	mgmt.POST("/chatgpt-web/auth-files/:name/relogin-operations", s.mgmt.StartChatGPTWebReloginOperation)
	mgmt.GET("/chatgpt-web/relogin-operations/:id", s.mgmt.GetChatGPTWebReloginOperation)
	mgmt.GET("/chatgpt-web/auth-files/:name/relogin-operation", s.mgmt.FindChatGPTWebReloginOperation)
	mgmt.GET("/chatgpt-web/auto-delete-dead/stats", s.mgmt.GetChatGPTWebAutoDeleteDeadStats)
	mgmt.GET("/chatgpt-web/image-tasks", s.mgmt.GetChatGPTWebImageTasks)
	mgmt.DELETE("/chatgpt-web/image-tasks/:id", s.mgmt.CancelChatGPTWebImageTask)
	mgmt.GET("/chatgpt-web/sentinel", s.mgmt.GetChatGPTWebSentinel)
	mgmt.GET("/runtime/capabilities", s.mgmt.GetRuntimeCapabilities)
	mgmt.GET("/sentinel-solver", s.mgmt.GetSentinelSolver)
	mgmt.PATCH("/sentinel-solver", s.mgmt.PatchSentinelSolver)
	mgmt.POST("/sentinel-solver/test-node", s.mgmt.TestSentinelNode)
	mgmt.PUT("/chatgpt-web/sentinel", s.mgmt.PutChatGPTWebSentinel)
	mgmt.PATCH("/chatgpt-web/sentinel", s.mgmt.PatchChatGPTWebSentinel)
	mgmt.GET("/chatgpt-web/account-info", s.mgmt.GetChatGPTWebAccountInfo)
	mgmt.PUT("/chatgpt-web/account-info", s.mgmt.PutChatGPTWebAccountInfo)
	mgmt.PATCH("/chatgpt-web/account-info", s.mgmt.PatchChatGPTWebAccountInfo)
	mgmt.GET("/chatgpt-web/account-info/diagnostics", s.mgmt.GetChatGPTWebAccountInfoDiagnostics)
	mgmt.DELETE("/chatgpt-web/account-info/diagnostics", s.mgmt.ClearChatGPTWebAccountInfoDiagnostics)
	mgmt.GET("/chatgpt-web/account-info/raw-quota-responses", s.mgmt.GetChatGPTWebAccountInfoRawQuotaResponses)
	mgmt.DELETE("/chatgpt-web/account-info/raw-quota-responses", s.mgmt.ClearChatGPTWebAccountInfoRawQuotaResponses)
	mgmt.POST("/chatgpt-web/account-info/refresh-tasks", s.mgmt.StartChatGPTWebAccountInfoRefreshTask)
	mgmt.GET("/chatgpt-web/account-info/refresh-tasks/:id", s.mgmt.GetChatGPTWebAccountInfoRefreshTask)
	mgmt.DELETE("/chatgpt-web/account-info/refresh-tasks/:id", s.mgmt.CancelChatGPTWebAccountInfoRefreshTask)
	mgmt.GET("/chatgpt-web/usage-cache", s.mgmt.GetChatGPTWebUsageCache)
	mgmt.PUT("/chatgpt-web/usage-cache", s.mgmt.PutChatGPTWebUsageCache)
	mgmt.PATCH("/chatgpt-web/usage-cache", s.mgmt.PatchChatGPTWebUsageCache)
	mgmt.GET("/chatgpt-web/login-proxy", s.mgmt.GetChatGPTWebLoginProxy)
	mgmt.GET("/chatgpt-web/browser-region", s.mgmt.GetChatGPTWebBrowserRegion)
	mgmt.PATCH("/chatgpt-web/browser-region", s.mgmt.PatchChatGPTWebBrowserRegion)
	mgmt.GET("/chatgpt-web/browser-region/preview", s.mgmt.GetChatGPTWebBrowserRegionPreview)
	mgmt.POST("/chatgpt-web/browser-region/refresh", s.mgmt.RefreshChatGPTWebBrowserRegion)
	mgmt.PUT("/chatgpt-web/login-proxy", s.mgmt.PutChatGPTWebLoginProxy)
	mgmt.PATCH("/chatgpt-web/login-proxy", s.mgmt.PatchChatGPTWebLoginProxy)
}

func (s *Server) registerManagementOAuth(mgmt *gin.RouterGroup) {
	mgmt.GET("/anthropic-auth-url", s.mgmt.RequestAnthropicToken)
	mgmt.POST("/anthropic-auth-url", managementHandlers.WithOAuthLoginProxy(s.mgmt.RequestAnthropicToken))
	mgmt.GET("/gemini-cli-auth-url", s.mgmt.RequestGeminiCLIToken)
	mgmt.GET("/codex-auth-url", s.mgmt.RequestCodexToken)
	mgmt.POST("/codex-auth-url", managementHandlers.WithOAuthLoginProxy(s.mgmt.RequestCodexToken))
	mgmt.PATCH("/google-ultra", s.mgmt.PatchGoogleUltra)
	mgmt.GET("/google-ultra-auth-url", s.mgmt.RequestGoogleUltraToken)
	mgmt.POST("/google-ultra-auth-url", managementHandlers.WithOAuthLoginProxy(s.mgmt.RequestGoogleUltraToken))
	mgmt.GET("/antigravity-auth-url", s.mgmt.RequestAntigravityToken)
	mgmt.POST("/antigravity-auth-url", managementHandlers.WithOAuthLoginProxy(s.mgmt.RequestAntigravityToken))
	mgmt.GET("/meta-auth-url", s.mgmt.RequestMetaToken)
	mgmt.POST("/meta-auth-url", managementHandlers.WithOAuthLoginProxy(s.mgmt.RequestMetaToken))
	mgmt.GET("/devin-auth-url", s.mgmt.RequestDevinToken)
	mgmt.POST("/devin-auth-url", managementHandlers.WithOAuthLoginProxy(s.mgmt.RequestDevinToken))
	mgmt.GET("/kimi-auth-url", s.mgmt.RequestKimiToken)
	mgmt.POST("/kimi-auth-url", managementHandlers.WithOAuthLoginProxy(s.mgmt.RequestKimiToken))
	mgmt.GET("/copilot-auth-url", s.mgmt.RequestCopilotToken)
	mgmt.POST("/copilot-auth-url", managementHandlers.WithOAuthLoginProxy(s.mgmt.RequestCopilotToken))
	mgmt.GET("/xai-auth-url", s.mgmt.RequestXAIToken)
	mgmt.POST("/xai-auth-url", managementHandlers.WithOAuthLoginProxy(s.mgmt.RequestXAIToken))
	mgmt.POST("/oauth-callback", s.mgmt.PostOAuthCallback)
	mgmt.GET("/get-auth-status", s.mgmt.GetAuthStatus)
	mgmt.DELETE("/oauth-session", s.mgmt.CancelAuthSession)
}

func (s *Server) getStartupStatus(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	c.JSON(http.StatusOK, s.startupState.Snapshot())
}

func (s *Server) startupManagementMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		snapshot := s.startupState.Snapshot()
		if snapshot.Ready || (startupManagementMethodAvailable(c.Request.Method) && startupManagementPathAvailable(c.Request.URL.Path)) {
			c.Next()
			return
		}
		code, message := startupUnavailableResponse(snapshot)
		c.Header("Retry-After", "2")
		c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{
			"error":         message,
			"code":          code,
			"startup_phase": snapshot.Phase,
		})
	}
}

func startupManagementMethodAvailable(method string) bool {
	return method == http.MethodGet || method == http.MethodHead
}

func startupUnavailableResponse(snapshot StartupSnapshot) (code, message string) {
	if snapshot.Status == StartupStatusFailed || snapshot.Phase == StartupPhaseFailed {
		return "service_startup_failed", "service startup failed"
	}
	return "service_initializing", "service is initializing"
}

func startupManagementPathAvailable(path string) bool {
	const marker = "/v0/management"
	if index := strings.LastIndex(path, marker); index >= 0 {
		managementPath := path[index+len(marker):]
		if strings.HasPrefix(managementPath, "/usage/prune/") ||
			strings.HasPrefix(managementPath, "/chatgpt-web/relogin-operations/") ||
			strings.HasSuffix(managementPath, "/relogin-operation") {
			return true
		}
	}
	for _, suffix := range []string{
		"/startup/status",
		"/server/server-id",
		"/network/client-ip",
		"/proxy-ip",
		"/proxy-ip/status",
		"/proxy-ip/credentials",
		"/codex/time-context",
		"/chatgpt-web/browser-region",
		"/chatgpt-web/browser-region/preview",
		"/config",
		"/config.yaml",
		"/system/metrics",
		"/storage/history",
		"/latest-version",
		"/control-panel/update",
		"/debug",
		"/pprof/config",
		"/pprof/enable",
		"/pprof/addr",
		"/logging-to-file",
		"/logs-max-total-size-mb",
		"/logs-retention-days",
		"/error-logs-max-files",
		"/usage-statistics-enabled",
		"/usage/storage-config",
		"/logs",
		"/logs/stream",
	} {
		if strings.HasSuffix(path, suffix) {
			return true
		}
	}
	return false
}

func (s *Server) managementAvailabilityMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		if !s.managementRoutesEnabled.Load() {
			c.AbortWithStatus(http.StatusNotFound)
			return
		}
		c.Next()
	}
}

func (s *Server) serveManagementControlPanel(c *gin.Context) {
	cfg := s.currentConfig()
	if cfg == nil || cfg.RemoteManagement.DisableControlPanel {
		c.AbortWithStatus(http.StatusNotFound)
		return
	}
	filePath := managementasset.FilePath(s.configFilePath)
	if strings.TrimSpace(filePath) == "" {
		c.AbortWithStatus(http.StatusNotFound)
		return
	}

	if _, err := os.Stat(filePath); err != nil {
		if os.IsNotExist(err) {
			// Synchronously ensure management.html is available with a detached context.
			// Control panel bootstrap should not be canceled by client disconnects.
			if !managementasset.EnsureLatestManagementHTML(context.Background(), managementasset.StaticDir(s.configFilePath), cfg.ProxyURL, cfg.RemoteManagement.PanelGitHubRepository) {
				c.AbortWithStatus(http.StatusNotFound)
				return
			}
		} else {
			log.WithError(err).Error("failed to stat management control panel asset")
			c.AbortWithStatus(http.StatusInternalServerError)
			return
		}
	}

	s.managementPanel.ServeFile(c.Writer, c.Request, filePath)
}
