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
		if state != "" && s.mgmt != nil {
			_, _ = s.mgmt.SubmitOAuthCallback(provider, state, code, errStr)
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
	reports := s.mgmt.UsageReports()
	settings := s.mgmt.Settings()
	mgmt.GET("/server/server-id", s.mgmt.GetServerID)
	mgmt.GET("/startup/status", s.getStartupStatus)
	mgmt.GET("/network/client-ip", s.managementClientIP)
	mgmt.GET("/available-models", s.mgmt.GetAvailableModels)
	mgmt.GET("/usage", reports.GetUsageStatistics)
	mgmt.DELETE("/usage", s.mgmt.ClearUsageStatistics)
	mgmt.POST("/usage/prune", s.mgmt.PruneUsageHistory)
	mgmt.GET("/usage/prune/:task_id", s.mgmt.GetUsagePruneTask)
	mgmt.GET("/usage/meta", reports.GetUsageMeta)
	mgmt.GET("/usage/summary", reports.GetUsageSummary)
	mgmt.GET("/usage/details", reports.GetUsageDetails)
	mgmt.GET("/usage/failures/summary", reports.GetUsageFailureSummary)
	mgmt.GET("/usage/auths", reports.GetUsageAuthSummaries)
	mgmt.GET("/usage/facets", reports.GetUsageFacets)
	mgmt.GET("/usage/series", reports.GetUsageSeries)
	mgmt.GET("/usage/health", reports.GetUsageHealth)
	mgmt.GET("/usage/rates", reports.GetUsageRates)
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
	mgmt.GET("/usage/tokens", reports.GetUsageTokens)
	mgmt.GET("/usage/costs", reports.GetUsageCosts)
	mgmt.GET("/usage/prices", settings.GetUsagePrices)
	mgmt.PUT("/usage/billing", settings.PutUsageBilling)
	mgmt.PUT("/usage/prices", settings.PutUsagePrices)
	mgmt.PATCH("/usage/prices", settings.PatchUsagePrices)
	mgmt.DELETE("/usage/prices", settings.DeleteUsagePrices)
	mgmt.DELETE("/usage/prices/*model", settings.DeleteUsagePrice)
	mgmt.GET("/usage/auths/:auth_index/models", reports.GetUsageAuthModelSummaries)
	mgmt.GET("/usage/auths/:auth_index", reports.GetUsageAuthSummary)
	mgmt.GET("/usage/export", reports.ExportUsageStatistics)
	mgmt.POST("/usage/import", s.mgmt.ImportUsageStatistics)
	mgmt.GET("/usage/storage-config", settings.GetUsageStorageConfig)
	mgmt.PUT("/usage/storage-config", settings.PutUsageStorageConfig)
	mgmt.PATCH("/usage/storage-config", settings.PutUsageStorageConfig)
}

func (s *Server) registerManagementServerSettings(mgmt *gin.RouterGroup) {
	settings := s.mgmt.Settings()
	mgmt.GET("/config", s.mgmt.GetConfig)
	mgmt.PATCH("/config", s.mgmt.ConfigField)
	mgmt.GET("/config/*path", s.mgmt.ConfigField)
	mgmt.PUT("/config/*path", s.mgmt.ConfigField)
	mgmt.PATCH("/config/*path", s.mgmt.ConfigField)
	mgmt.DELETE("/config/*path", s.mgmt.ConfigField)
	mgmt.GET("/config.yaml", s.mgmt.GetConfigYAML)
	mgmt.PUT("/config.yaml", s.mgmt.PutConfigYAML)
	mgmt.GET("/request-body-audit", settings.GetRequestBodyAudit)
	mgmt.PUT("/request-body-audit", settings.PutRequestBodyAudit)
	mgmt.GET("/latest-version", s.mgmt.GetLatestVersion)
	mgmt.GET("/control-panel/update", s.mgmt.GetControlPanelUpdate)
	mgmt.POST("/control-panel/update", s.mgmt.PostControlPanelUpdate)

	mgmt.GET("/debug", settings.GetDebug)
	mgmt.PUT("/debug", settings.PutDebug)
	mgmt.PATCH("/debug", settings.PutDebug)

	mgmt.GET("/pprof/config", settings.GetPprofConfig)
	mgmt.GET("/pprof/enable", settings.GetPprofEnable)
	mgmt.PUT("/pprof/enable", settings.PutPprofEnable)
	mgmt.PATCH("/pprof/enable", settings.PutPprofEnable)
	mgmt.GET("/pprof/addr", settings.GetPprofAddr)
	mgmt.PUT("/pprof/addr", settings.PutPprofAddr)
	mgmt.PATCH("/pprof/addr", settings.PutPprofAddr)
	mgmt.GET("/pprof/profile/:profile", settings.GetPprofProfile)
	mgmt.GET("/system/metrics", s.mgmt.GetSystemMetrics)
	mgmt.GET("/storage/history", s.mgmt.GetStorageHistory)
	mgmt.GET("/routing/diagnostics", s.mgmt.GetRoutingDiagnostics)
	mgmt.POST("/routing/diagnostics", s.mgmt.PreviewRouting)
	mgmt.PATCH("/routing/credentials", s.mgmt.ChangeRoutingCredentials)
	mgmt.POST("/routing/service-tier-preview", s.mgmt.PreviewServiceTier)
	mgmt.GET("/routing/session-bindings", s.mgmt.GetRoutingSessionBindings)
	mgmt.POST("/routing/session-bindings/unbind", s.mgmt.UnbindRoutingSession)

	mgmt.GET("/logging-to-file", settings.GetLoggingToFile)
	mgmt.PUT("/logging-to-file", settings.PutLoggingToFile)
	mgmt.PATCH("/logging-to-file", settings.PutLoggingToFile)

	mgmt.GET("/logs-max-total-size-mb", settings.GetLogsMaxTotalSizeMB)
	mgmt.PUT("/logs-max-total-size-mb", settings.PutLogsMaxTotalSizeMB)
	mgmt.PATCH("/logs-max-total-size-mb", settings.PutLogsMaxTotalSizeMB)
	mgmt.GET("/logs-retention-days", settings.GetLogsRetentionDays)
	mgmt.PUT("/logs-retention-days", settings.PutLogsRetentionDays)
	mgmt.PATCH("/logs-retention-days", settings.PutLogsRetentionDays)

	mgmt.GET("/error-logs-max-files", settings.GetErrorLogsMaxFiles)
	mgmt.PUT("/error-logs-max-files", settings.PutErrorLogsMaxFiles)
	mgmt.PATCH("/error-logs-max-files", settings.PutErrorLogsMaxFiles)

	mgmt.GET("/usage-statistics-enabled", settings.GetUsageStatisticsEnabled)
	mgmt.PUT("/usage-statistics-enabled", settings.PutUsageStatisticsEnabled)
	mgmt.PATCH("/usage-statistics-enabled", settings.PutUsageStatisticsEnabled)
}

func (s *Server) registerManagementNetworkAndQuota(mgmt *gin.RouterGroup) {
	settings := s.mgmt.Settings()
	mgmt.GET("/proxy-url", settings.GetProxyURL)
	mgmt.PUT("/proxy-url", settings.PutProxyURL)
	mgmt.PATCH("/proxy-url", settings.PutProxyURL)
	mgmt.DELETE("/proxy-url", settings.DeleteProxyURL)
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

	mgmt.GET("/quota-exceeded/switch-project", settings.GetSwitchProject)
	mgmt.PUT("/quota-exceeded/switch-project", settings.PutSwitchProject)
	mgmt.PATCH("/quota-exceeded/switch-project", settings.PutSwitchProject)

	mgmt.GET("/quota-exceeded/switch-preview-model", settings.GetSwitchPreviewModel)
	mgmt.PUT("/quota-exceeded/switch-preview-model", settings.PutSwitchPreviewModel)
	mgmt.PATCH("/quota-exceeded/switch-preview-model", settings.PutSwitchPreviewModel)
}

func (s *Server) registerManagementAccessKeys(mgmt *gin.RouterGroup) {
	keys := s.mgmt.ProviderKeys()
	mgmt.GET("/api-keys", s.mgmt.GetAPIKeys)
	mgmt.PUT("/api-keys", s.mgmt.PutAPIKeys)
	mgmt.PATCH("/api-keys", s.mgmt.PatchAPIKeys)
	mgmt.DELETE("/api-keys", s.mgmt.DeleteAPIKeys)
	mgmt.GET("/api-key-groups", s.mgmt.GetAPIKeyGroups)
	mgmt.PUT("/api-key-groups", s.mgmt.PutAPIKeyGroups)
	mgmt.PATCH("/api-key-groups", s.mgmt.PatchAPIKeyGroups)
	mgmt.DELETE("/api-key-groups", s.mgmt.DeleteAPIKeyGroups)

	mgmt.GET("/gemini-api-key", keys.GetGeminiKeys)
	mgmt.PUT("/gemini-api-key", keys.PutGeminiKeys)
	mgmt.PATCH("/gemini-api-key", keys.PatchGeminiKey)
	mgmt.DELETE("/gemini-api-key", keys.DeleteGeminiKey)

	mgmt.GET("/interactions-api-key", keys.GetInteractionsKeys)
	mgmt.PUT("/interactions-api-key", keys.PutInteractionsKeys)
	mgmt.PATCH("/interactions-api-key", keys.PatchInteractionsKey)
	mgmt.DELETE("/interactions-api-key", keys.DeleteInteractionsKey)
}

func (s *Server) registerManagementLogs(mgmt *gin.RouterGroup) {
	settings := s.mgmt.Settings()
	logs := s.mgmt.Logs()
	mgmt.GET("/logs", logs.GetLogs)
	s.mgmt.RegisterRequestCaptureRoutes(mgmt)
	mgmt.GET("/logs/status", logs.GetLogsStatus)
	mgmt.GET("/logs/requests", logs.ListRequestLogs)
	mgmt.GET("/logs/requests/:id", logs.GetStoredRequestLog)
	mgmt.GET("/logs/requests/:id/parts/:part", logs.GetStoredRequestPart)
	mgmt.GET("/logs/requests/:id/export", logs.ExportStoredRequestLog)
	mgmt.POST("/logs/prune/preview", logs.PreviewLogPrune)
	mgmt.GET("/logs/stream", logs.StreamLogs)
	mgmt.DELETE("/logs", logs.DeleteLogs)
	mgmt.POST("/logs/prune", logs.PruneLogHistory)
	mgmt.GET("/request-error-logs", logs.GetRequestErrorLogs)
	mgmt.GET("/request-error-logs/:name", logs.DownloadRequestErrorLog)
	mgmt.GET("/request-log-by-id/:id", logs.GetRequestLogByID)
	mgmt.GET("/request-log", settings.GetRequestLog)
	mgmt.PUT("/request-log", settings.PutRequestLog)
	mgmt.PATCH("/request-log", settings.PutRequestLog)
	mgmt.GET("/ws-auth", settings.GetWebsocketAuth)
	mgmt.PUT("/ws-auth", settings.PutWebsocketAuth)
	mgmt.PATCH("/ws-auth", settings.PutWebsocketAuth)
}

func (s *Server) registerManagementRouting(mgmt *gin.RouterGroup) {
	settings := s.mgmt.Settings()
	mgmt.GET("/request-retry", settings.GetRequestRetry)
	mgmt.PUT("/request-retry", settings.PutRequestRetry)
	mgmt.PATCH("/request-retry", settings.PutRequestRetry)
	mgmt.GET("/request-body-release", settings.GetRequestBodyRelease)
	mgmt.PUT("/request-body-release", settings.PutRequestBodyRelease)
	mgmt.PATCH("/request-body-release", settings.PutRequestBodyRelease)
	mgmt.GET("/non-retryable-errors", settings.GetNonRetryableErrors)
	mgmt.PUT("/non-retryable-errors", settings.PutNonRetryableErrors)
	mgmt.PATCH("/non-retryable-errors", settings.PutNonRetryableErrors)
	mgmt.GET("/auth-model-exclusions", settings.GetAuthModelExclusions)
	mgmt.PUT("/auth-model-exclusions", settings.PutAuthModelExclusions)
	mgmt.PATCH("/auth-model-exclusions", settings.PutAuthModelExclusions)
	mgmt.GET("/max-retry-credentials", settings.GetMaxRetryCredentials)
	mgmt.PUT("/max-retry-credentials", settings.PutMaxRetryCredentials)
	mgmt.PATCH("/max-retry-credentials", settings.PutMaxRetryCredentials)
	mgmt.GET("/max-retry-interval", settings.GetMaxRetryInterval)
	mgmt.PUT("/max-retry-interval", settings.PutMaxRetryInterval)
	mgmt.PATCH("/max-retry-interval", settings.PutMaxRetryInterval)

	mgmt.GET("/force-model-prefix", settings.GetForceModelPrefix)
	mgmt.PUT("/force-model-prefix", settings.PutForceModelPrefix)
	mgmt.PATCH("/force-model-prefix", settings.PutForceModelPrefix)

	mgmt.GET("/routing/strategy", settings.GetRoutingStrategy)
	mgmt.PUT("/routing/strategy", settings.PutRoutingStrategy)
	mgmt.PATCH("/routing/strategy", settings.PutRoutingStrategy)
	mgmt.GET("/routing/fill-first-range", settings.GetRoutingFillFirstRange)
	mgmt.PUT("/routing/fill-first-range", settings.PutRoutingFillFirstRange)
	mgmt.PATCH("/routing/fill-first-range", settings.PutRoutingFillFirstRange)
	mgmt.GET("/routing/fill-first-per-auth-rpm", settings.GetRoutingFillFirstPerAuthRPM)
	mgmt.PUT("/routing/fill-first-per-auth-rpm", settings.PutRoutingFillFirstPerAuthRPM)
	mgmt.PATCH("/routing/fill-first-per-auth-rpm", settings.PutRoutingFillFirstPerAuthRPM)
	mgmt.GET("/routing/per-auth-request-limit", settings.GetRoutingPerAuthRequestLimit)
	mgmt.PUT("/routing/per-auth-request-limit", settings.PutRoutingPerAuthRequestLimit)
	mgmt.PATCH("/routing/per-auth-request-limit", settings.PutRoutingPerAuthRequestLimit)
	mgmt.GET("/routing/per-auth-request-window-minutes", settings.GetRoutingPerAuthRequestWindowMinutes)
	mgmt.PUT("/routing/per-auth-request-window-minutes", settings.PutRoutingPerAuthRequestWindowMinutes)
	mgmt.PATCH("/routing/per-auth-request-window-minutes", settings.PutRoutingPerAuthRequestWindowMinutes)
	mgmt.GET("/routing/priority-overrides", settings.GetRoutingPriorityOverrides)
	mgmt.GET("/routing/credential-options", s.mgmt.GetRoutingCredentialOptions)
	mgmt.POST("/routing/credential-options", s.mgmt.LookupRoutingCredentials)
	mgmt.PUT("/routing/priority-overrides", settings.PutRoutingPriorityOverrides)
	mgmt.PATCH("/routing/priority-overrides", settings.PutRoutingPriorityOverrides)
}

func (s *Server) registerManagementProviders(mgmt *gin.RouterGroup) {
	settings := s.mgmt.Settings()
	keys := s.mgmt.ProviderKeys()
	mgmt.GET("/claude-api-key", keys.GetClaudeKeys)
	mgmt.PUT("/claude-api-key", keys.PutClaudeKeys)
	mgmt.PATCH("/claude-api-key", keys.PatchClaudeKey)
	mgmt.DELETE("/claude-api-key", keys.DeleteClaudeKey)

	mgmt.GET("/xai-api-key", keys.GetXAIKeys)
	mgmt.PUT("/xai-api-key", keys.PutXAIKeys)
	mgmt.PATCH("/xai-api-key", keys.PatchXAIKey)
	mgmt.DELETE("/xai-api-key", keys.DeleteXAIKey)
	mgmt.GET("/codex-api-key", keys.GetCodexKeys)
	mgmt.PUT("/codex-api-key", keys.PutCodexKeys)
	mgmt.PATCH("/codex-api-key", keys.PatchCodexKey)
	mgmt.DELETE("/codex-api-key", keys.DeleteCodexKey)

	mgmt.GET("/openai-compatibility", keys.GetOpenAICompat)
	mgmt.PUT("/openai-compatibility", keys.PutOpenAICompat)
	mgmt.PATCH("/openai-compatibility", keys.PatchOpenAICompat)
	mgmt.DELETE("/openai-compatibility", keys.DeleteOpenAICompat)

	mgmt.GET("/vertex-api-key", keys.GetVertexCompatKeys)
	mgmt.PUT("/vertex-api-key", keys.PutVertexCompatKeys)
	mgmt.PATCH("/vertex-api-key", keys.PatchVertexCompatKey)
	mgmt.DELETE("/vertex-api-key", keys.DeleteVertexCompatKey)

	mgmt.GET("/oauth-excluded-models", settings.GetOAuthExcludedModels)
	mgmt.PUT("/oauth-excluded-models", settings.PutOAuthExcludedModels)
	mgmt.PATCH("/oauth-excluded-models", settings.PatchOAuthExcludedModels)
	mgmt.DELETE("/oauth-excluded-models", settings.DeleteOAuthExcludedModels)

	mgmt.GET("/oauth-request-scoped-errors", settings.GetOAuthRequestScopedErrors)
	mgmt.PUT("/oauth-request-scoped-errors", settings.PutOAuthRequestScopedErrors)
	mgmt.PATCH("/oauth-request-scoped-errors", settings.PatchOAuthRequestScopedErrors)
	mgmt.DELETE("/oauth-request-scoped-errors", settings.DeleteOAuthRequestScopedErrors)

	mgmt.GET("/oauth-model-alias", settings.GetOAuthModelAlias)
	mgmt.PUT("/oauth-model-alias", settings.PutOAuthModelAlias)
	mgmt.PATCH("/oauth-model-alias", settings.PatchOAuthModelAlias)
	mgmt.DELETE("/oauth-model-alias", settings.DeleteOAuthModelAlias)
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
	settings := s.mgmt.Settings()
	mgmt.GET("/anthropic-auth-url", s.mgmt.RequestAnthropicToken)
	mgmt.POST("/anthropic-auth-url", managementHandlers.WithOAuthLoginProxy(s.mgmt.RequestAnthropicToken))
	mgmt.GET("/gemini-cli-auth-url", s.mgmt.RequestGeminiCLIToken)
	mgmt.GET("/codex-auth-url", s.mgmt.RequestCodexToken)
	mgmt.POST("/codex-auth-url", managementHandlers.WithOAuthLoginProxy(s.mgmt.RequestCodexToken))
	mgmt.PATCH("/google-ultra", settings.PatchGoogleUltra)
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
