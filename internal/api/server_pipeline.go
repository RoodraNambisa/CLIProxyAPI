package api

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/api/middleware"
	codexlive "github.com/router-for-me/CLIProxyAPI/v6/internal/client/codex/live"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/codexvideo"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

// Register access logging before limits and compression. Request logging
// follows recovery and caller middleware, and precedes authentication.
func (s *Server) installHTTPPipeline(cfg *config.Config, optionState *serverOptionConfig) {
	engine := s.engine
	if owner := optionState.usageRuntime; owner != nil {
		owner.SetEnabled(cfg.UsageStatisticsEnabled)
		dispatcher := owner.Dispatcher()
		engine.Use(func(c *gin.Context) {
			// Direct Gin invocation bypasses http.Server.BaseContext.
			if coreusage.ManagerFromContext(c.Request.Context()) != dispatcher {
				c.Request = c.Request.WithContext(coreusage.WithManager(c.Request.Context(), dispatcher))
			}
		})
	}
	if optionState.isolated != nil {
		access, recovery := optionState.isolated.logs.Middleware()
		engine.Use(access, recovery)
	} else {
		engine.Use(logging.GinLogrusLogger(), logging.GinLogrusRecovery())
	}
	engine.Use(requestPolicyMiddleware(s.currentConfig))
	for _, mw := range optionState.extraMiddleware {
		engine.Use(mw)
	}
	if !cfg.CommercialMode && optionState.requestLoggerFactory != nil {
		s.requestLogger = optionState.requestLoggerFactory(cfg, s.configFilePath)
		if s.requestLogger != nil {
			engine.Use(middleware.RequestLoggingMiddleware(s.requestLogger, func() config.RequestBodyReleaseConfig {
				return s.currentConfig().RequestBodyRelease
			}))
			if _, both := s.requestLogger.(interface{ SetLoggingPolicy(bool, bool) }); !both {
				if setter, ok := s.requestLogger.(interface{ SetEnabled(bool) }); ok {
					s.loggerToggle = setter.SetEnabled
				}
			}
		}
	}
	engine.Use(corsMiddleware())
}

func requestPolicyMiddleware(currentConfig func() *config.Config) gin.HandlerFunc {
	return func(c *gin.Context) {
		current := currentConfig()
		limit := current.MaxRequestBodyBytes
		if c.Request.Method == http.MethodPost {
			switch c.FullPath() {
			case "/v1/live/sessions", "/v1/live/connections", "/v1/live/connections/:connection_id",
				"/v1/live/sessions/:session_id/fork", "/v1/realtime/client_secrets", "/v1/realtime/translations/client_secrets",
				"/v1/realtime/calls", "/v1/realtime/translations/calls":
				if limit <= 0 || limit > codexlive.MaxLiveEnvelope {
					limit = codexlive.MaxLiveEnvelope
				}
			case "/v1/files", "/v1/audio/transcriptions", "/v1/audio/translations":
				// The multipart handler enforces its own streaming cap after
				// reserving memory. Never pre-read chunked uploads here.
				uploadLimit := int64(codexvideo.MaxUploadBytes)
				if c.FullPath() != "/v1/files" {
					uploadLimit = codexlive.MaxAudioEnvelope
				}
				if limit <= 0 || limit > uploadLimit {
					limit = uploadLimit
				}
				if c.Request.ContentLength > limit {
					c.AbortWithStatusJSON(http.StatusRequestEntityTooLarge, gin.H{"error": gin.H{"type": "invalid_request_error", "message": "Upload exceeds request size limit"}})
					return
				}
				c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, limit)
				limit = 0
			}
		}
		if !middleware.CheckBodyLimit(c, limit) {
			return
		}
		middleware.CompressResponse(c, current.ResponseCompression)
	}
}
