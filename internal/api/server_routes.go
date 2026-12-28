package api

import (
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/api/middleware"
	codexlive "github.com/router-for-me/CLIProxyAPI/v6/internal/client/codex/live"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/client/musecode"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	executorhelps "github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers/claude"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers/gemini"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers/openai"
)

// setupRoutes configures the API routes for the server.
// It defines the endpoints and associates them with their respective handlers.
func (s *Server) setupRoutes() {
	healthzHandler := func(c *gin.Context) {
		if c.Request.Method == http.MethodHead {
			c.Status(http.StatusOK)
			return
		}

		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	}
	s.engine.GET("/healthz", healthzHandler)
	s.engine.HEAD("/healthz", healthzHandler)
	readyzHandler := func(c *gin.Context) {
		snapshot := s.startupState.Snapshot()
		if !snapshot.Ready {
			c.Header("Retry-After", "2")
			if c.Request.Method == http.MethodHead {
				c.Status(http.StatusServiceUnavailable)
				return
			}
			c.JSON(http.StatusServiceUnavailable, gin.H{
				"status": "initializing",
				"phase":  snapshot.Phase,
			})
			return
		}
		if c.Request.Method == http.MethodHead {
			c.Status(http.StatusOK)
			return
		}
		c.JSON(http.StatusOK, gin.H{"status": "ok", "phase": snapshot.Phase})
	}
	s.engine.GET("/readyz", readyzHandler)
	s.engine.HEAD("/readyz", readyzHandler)

	s.registerManagementSurfaceRoutes()
	openaiHandlers := openai.NewOpenAIAPIHandler(s.handlers)
	geminiHandlers := gemini.NewGeminiAPIHandler(s.handlers)
	claudeCodeHandlers := claude.NewClaudeCodeAPIHandler(s.handlers)
	openaiResponsesHandlers := openai.NewOpenAIResponsesAPIHandler(s.handlers)
	openaiResponsesHandlers.WebsocketAccess = s.accessManager
	if s.mgmt != nil {
		openaiResponsesHandlers.CaptureStore = s.mgmt.CaptureStore()
		if s.codexLive != nil {
			s.codexLive.CaptureStore = s.mgmt.CaptureStore()
		}
	}
	openaiImagesHandlers := openai.NewOpenAIImagesAPIHandler(s.handlers)
	codexSearchHandlers := handlers.NewCodexAlphaSearchAPIHandler(s.handlers)

	// Devin loopback and named callbacks share pending-session validation.
	s.engine.GET("/callback", s.oauthCallbackHandler("devin"))
	s.engine.GET("/devin/callback", s.oauthCallbackHandler("devin"))

	// Media setup has smaller limits than inference. Avoid buffering uploaded
	// media in request capture or the general-purpose decompressor.
	media := s.engine.Group("/v1", AuthMiddleware(s.accessManager, s.handlers.AuthManager))
	for _, path := range []string{"/live/connections", "/live/connections/:connection_id"} {
		media.POST(path, middleware.RequestBodyDecodingMiddleware(codexlive.MaxLiveEnvelope), s.proxyReadinessMiddleware(), s.codexLive.HandleProjectConnection)
	}
	media.GET("/live/sessions/:session_id/content", s.proxyReadinessMiddleware(), s.codexLive.HandleProjectContent)
	media.GET("/live/sessions/:session_id/fork", s.proxyReadinessMiddleware(), s.codexLive.HandleProjectForkWebsocket)
	media.POST("/live/sessions/:session_id/fork", middleware.RequestBodyDecodingMiddleware(codexlive.MaxLiveEnvelope), s.proxyReadinessMiddleware(), s.codexLive.HandleProjectForkWebRTC)
	media.GET("/live/sessions/:session_id/attach", s.proxyReadinessMiddleware(), s.codexLive.HandleProjectAttach)
	media.GET("/live/sessions", s.proxyReadinessMiddleware(), s.codexLive.HandleProjectLiveWebsocket)
	media.POST("/live/sessions", middleware.RequestBodyDecodingMiddleware(codexlive.MaxLiveEnvelope), s.proxyReadinessMiddleware(), s.requestBodyAuditMiddleware(), s.codexLive.HandleLiveSession)
	media.POST("/files", func(c *gin.Context) {
		encoding := strings.TrimSpace(strings.Join(c.Request.Header.Values("Content-Encoding"), ","))
		if encoding != "" && !strings.EqualFold(encoding, "identity") {
			c.AbortWithStatusJSON(http.StatusUnsupportedMediaType, gin.H{"error": gin.H{"type": "invalid_request_error", "message": "Use uncompressed multipart/form-data for MP4 uploads"}})
		}
	}, s.proxyReadinessMiddleware(), s.requestBodyAuditMiddleware(), openaiResponsesHandlers.UploadVideo)
	media.DELETE("/files/:file_id", s.proxyReadinessMiddleware(), openaiResponsesHandlers.DeleteVideo)

	// OpenAI compatible API routes
	v1 := s.engine.Group("/v1")
	v1.Use(AuthMiddleware(s.accessManager, s.handlers.AuthManager))
	v1.Use(s.captureMiddleware(), middleware.RequestBodyDecodingMiddleware(executorhelps.ChatGPTWebMaxRequestBytes))
	v1.Use(s.proxyReadinessMiddleware())
	v1.Use(s.requestBodyAuditMiddleware())
	{
		v1.GET("/models", s.unifiedModelsHandler(openaiHandlers, claudeCodeHandlers))
		v1.GET("/models/*model", s.unifiedModelsHandler(openaiHandlers, claudeCodeHandlers))
		v1.POST("/decisions", openaiHandlers.Decisions)
		v1.POST("/chat/completions", openaiHandlers.ChatCompletions)
		v1.POST("/completions", openaiHandlers.Completions)
		v1.POST("/messages", claudeCodeHandlers.ClaudeMessages)
		v1.POST("/messages/count_tokens", claudeCodeHandlers.ClaudeCountTokens)
		v1.POST("/interactions", geminiHandlers.Interactions)
		v1.GET("/responses", openaiResponsesHandlers.ResponsesWebsocket)
		media.POST("/realtime/client_secrets", middleware.RequestBodyDecodingMiddleware(codexlive.MaxLiveEnvelope), s.proxyReadinessMiddleware(), codexlive.MediaRoute(s.codexLive.CreateProjectRealtimeSecret, s.codexLive.CreateClientSecret))
		v1.POST("/realtime/sessions", s.codexLive.CreateLegacySession)
		v1.POST("/realtime/calls/:call_id/hangup", codexlive.MediaRoute(s.codexLive.HandleProjectRealtimeHangup, s.codexLive.HandleHangup))
		v1.POST("/realtime/transcription_sessions", s.codexLive.Unsupported("Transcription-only sessions"))
		v1.POST("/realtime/translations", s.codexLive.Unsupported("Realtime translations"))
		media.POST("/realtime/translations/client_secrets", middleware.RequestBodyDecodingMiddleware(codexlive.MaxLiveEnvelope), s.proxyReadinessMiddleware(), codexlive.MediaRoute(s.codexLive.CreateProjectTranslationSecret, nil))
		media.POST("/realtime/translations/calls", middleware.RequestBodyDecodingMiddleware(codexlive.MaxLiveEnvelope), s.proxyReadinessMiddleware(), codexlive.MediaRoute(s.codexLive.HandleProjectTranslationCall, nil))
		v1.POST("/realtime/calls/:call_id/accept", s.codexLive.Unsupported("SIP controls"))
		v1.POST("/realtime/calls/:call_id/reject", s.codexLive.Unsupported("SIP controls"))
		v1.POST("/realtime/calls/:call_id/refer", s.codexLive.Unsupported("SIP controls"))
		v1.POST("/responses", openaiResponsesHandlers.Responses)
		v1.POST("/responses/compact", openaiResponsesHandlers.Compact)
		v1.POST("/alpha/search", codexSearchHandlers.Search)
		v1.POST("/audio/speech", codexlive.MediaRoute(s.codexLive.HandleAudioSpeech, openaiHandlers.AudioSpeech))
		media.POST("/audio/transcriptions", s.proxyReadinessMiddleware(), codexlive.MediaRoute(s.codexLive.HandleAudioTranscriptions, nil))
		media.POST("/audio/translations", s.proxyReadinessMiddleware(), codexlive.MediaRoute(s.codexLive.HandleAudioTranslations, nil))
		v1.POST("/tts", openaiHandlers.XAITTS)
		v1.POST("/images/generations", openaiImagesHandlers.Generations)
		v1.POST("/images/edits", openaiImagesHandlers.Edits)
		v1.POST("/videos", openaiHandlers.XAIVideosGenerations)
		v1.POST("/videos/generations", openaiHandlers.XAIVideosGenerations)
		v1.POST("/videos/edits", openaiHandlers.XAIVideosEdits)
		v1.POST("/videos/extensions", openaiHandlers.XAIVideosExtensions)
		v1.GET("/videos/:request_id", openaiHandlers.XAIVideosRetrieve)
	}

	// The OpenAI-compatible video surface shares the native xAI handler and
	// credential bindings, including the same access and admission policies.
	videos := s.engine.Group("/openai/v1", AuthMiddleware(s.accessManager, s.handlers.AuthManager),
		s.captureMiddleware(), middleware.RequestBodyDecodingMiddleware(executorhelps.ChatGPTWebMaxRequestBytes),
		s.proxyReadinessMiddleware(), s.requestBodyAuditMiddleware())
	videos.POST("/videos", openaiHandlers.VideosCreate)
	videos.GET("/videos/:video_id", openaiHandlers.VideosRetrieve)
	videos.GET("/videos/:video_id/content", openaiHandlers.VideosContent)

	// Local temporary credentials are accepted only by native connection routes.
	liveV1 := s.engine.Group("/v1", s.codexLiveAuthMiddleware(), middleware.RequestBodyDecodingMiddleware(executorhelps.ChatGPTWebMaxRequestBytes), s.proxyReadinessMiddleware(), s.requestBodyAuditMiddleware())
	liveV1.GET("/realtime", codexlive.MediaRoute(s.codexLive.HandleProjectRealtimeWebsocket, s.codexLive.HandleRealtimeWebsocket))
	liveV1.GET("/realtime/translations", codexlive.MediaRoute(s.codexLive.HandleProjectTranslationWebsocket, s.codexLive.HandleTranslationWebsocket))
	liveV1.GET("/live", s.codexLive.HandleLiveWebsocket)
	liveV1.GET("/live/:call_id", s.codexLive.HandleSideband)
	liveV1.GET("/realtime/calls/:call_id", codexlive.MediaRoute(s.codexLive.HandleProjectRealtimeControl, s.codexLive.HandleSideband))
	liveV1.POST("/live", s.codexLive.HandleCall)
	liveV1.POST("/realtime", s.codexLive.HandleCall)
	liveV1.POST("/realtime/calls", codexlive.MediaRoute(s.codexLive.HandleProjectRealtimeCall, s.codexLive.HandleCall))

	// Codex CLI search alias uses the same authentication and request policies.
	codexDirect := s.engine.Group("/backend-api/codex", AuthMiddleware(s.accessManager, s.handlers.AuthManager), s.captureMiddleware(), middleware.RequestBodyDecodingMiddleware(executorhelps.ChatGPTWebMaxRequestBytes), s.proxyReadinessMiddleware(), s.requestBodyAuditMiddleware())
	codexDirect.POST("/alpha/search", codexSearchHandlers.Search)
	codexDirect.POST("/responses", openaiResponsesHandlers.Responses)
	codexDirect.GET("/responses", openaiResponsesHandlers.ResponsesWebsocket)
	codexDirect.POST("/responses/compact", openaiResponsesHandlers.Compact)

	// Muse Code uses the same client key, admission and body policies as /v1.
	muse := &handlers.MuseCodeHandler{BaseAPIHandler: s.handlers}
	museRoutes := s.engine.Group("/muse-code", AuthMiddleware(s.accessManager, s.handlers.AuthManager),
		s.captureMiddleware(), middleware.RequestBodyDecodingMiddleware(musecode.MaxBodySize), s.proxyReadinessMiddleware(), s.requestBodyAuditMiddleware())
	museRoutes.GET("/models", muse.Catalog)
	museRoutes.GET("/config", muse.Relay)
	museRoutes.POST("/search", muse.Relay)
	museRoutes.POST("/browser_open", muse.Relay)

	// Gemini compatible API routes
	v1beta := s.engine.Group("/v1beta")
	v1beta.Use(AuthMiddleware(s.accessManager, s.handlers.AuthManager))
	v1beta.Use(s.captureMiddleware(), middleware.RequestBodyDecodingMiddleware(executorhelps.ChatGPTWebMaxRequestBytes))
	v1beta.Use(s.proxyReadinessMiddleware())
	v1beta.Use(s.requestBodyAuditMiddleware())
	{
		v1beta.GET("/models", geminiHandlers.GeminiModels)
		v1beta.POST("/interactions", geminiHandlers.Interactions)
		v1beta.POST("/models/*action", geminiHandlers.GeminiHandler)
		v1beta.GET("/models/*action", geminiHandlers.GeminiGetHandler)
	}

	// Root endpoint
	s.engine.GET("/", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{
			"message": "CLI Proxy API Server",
			"endpoints": []string{
				"POST /v1/chat/completions",
				"POST /v1/completions",
				"GET /v1/models",
			},
		})
	})
	// Management routes are registered lazily by registerManagementRoutes when a secret is configured.
}

func (s *Server) proxyReadinessMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		snapshot := s.startupState.Snapshot()
		if snapshot.Ready {
			c.Next()
			return
		}
		code, message := startupUnavailableResponse(snapshot)
		c.Header("Retry-After", "2")
		c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{
			"error": gin.H{
				"message": message,
				"type":    "service_unavailable",
				"code":    code,
			},
			"startup_phase": snapshot.Phase,
		})
	}
}

func (s *Server) requestBodyAuditMiddleware() gin.HandlerFunc {
	return middleware.RequestBodyAuditMiddleware(func() config.RequestBodyAuditConfig {
		current := s.currentConfig()
		if current == nil {
			return config.RequestBodyAuditConfig{}
		}
		return current.RequestBodyAudit
	})
}

// AttachWebsocketRoute registers a websocket upgrade handler on the primary Gin engine.
// The handler is served as-is without additional middleware beyond the standard stack already configured.
func (s *Server) AttachWebsocketRoute(path string, handler http.Handler) {
	if s == nil || s.engine == nil || handler == nil {
		return
	}
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		trimmed = "/v1/ws"
	}
	if !strings.HasPrefix(trimmed, "/") {
		trimmed = "/" + trimmed
	}
	s.wsRouteMu.Lock()
	if _, exists := s.wsRoutes[trimmed]; exists {
		s.wsRouteMu.Unlock()
		return
	}
	s.wsRoutes[trimmed] = struct{}{}
	s.wsRouteMu.Unlock()

	authMiddleware := AuthMiddleware(s.accessManager)
	conditionalAuth := func(c *gin.Context) {
		if !s.wsAuthEnabled.Load() {
			c.Next()
			return
		}
		authMiddleware(c)
	}
	finalHandler := func(c *gin.Context) {
		handler.ServeHTTP(c.Writer, c.Request)
		c.Abort()
	}

	s.engine.GET(trimmed, conditionalAuth, s.proxyReadinessMiddleware(), finalHandler)
}

// unifiedModelsHandler creates a unified handler for the /v1/models endpoint
// that routes to different handlers based on the User-Agent header.
// If User-Agent starts with "claude-cli", it routes to Claude handler,
// otherwise it routes to OpenAI handler.
func (s *Server) unifiedModelsHandler(openaiHandler *openai.OpenAIAPIHandler, claudeHandler *claude.ClaudeCodeAPIHandler) gin.HandlerFunc {
	return func(c *gin.Context) {
		userAgent := c.GetHeader("User-Agent")

		// Route to Claude handler if User-Agent starts with "claude-cli"
		if strings.HasPrefix(userAgent, "claude-cli") {
			// log.Debugf("Routing /v1/models to Claude handler for User-Agent: %s", userAgent)
			claudeHandler.ClaudeModels(c)
		} else {
			// log.Debugf("Routing /v1/models to OpenAI handler for User-Agent: %s", userAgent)
			openaiHandler.OpenAIModels(c)
		}
	}
}
