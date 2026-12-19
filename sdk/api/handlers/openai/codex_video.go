package openai

import (
	"net/http"
	"slices"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/codexvideo"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	"github.com/tidwall/gjson"
)

func (h *OpenAIResponsesAPIHandler) videoEnabled() bool {
	cfg := h.ConfigSnapshot()
	return cfg != nil && cfg.Multimedia.CodexVideo && h.videos != nil
}

func (h *OpenAIResponsesAPIHandler) UploadVideo(c *gin.Context) {
	if !h.videoEnabled() || !handlers.ExecutionProviderAllowedForGin(c, "codex") {
		c.AbortWithStatus(http.StatusNotFound)
		return
	}
	h.videos.Upload(c)
}

func (h *OpenAIResponsesAPIHandler) DeleteVideo(c *gin.Context) {
	if h.videos == nil || !codexvideo.IsLocalID(c.Param("file_id")) {
		c.AbortWithStatus(http.StatusNotFound)
		return
	}
	// Allow an owner to release a staged file even after disabling uploads.
	h.videos.Delete(c)
}

func videoRequestError(c *gin.Context, status int, code, message string) {
	c.AbortWithStatusJSON(status, gin.H{"error": gin.H{"type": "invalid_request_error", "code": code, "message": message}})
}

func (h *OpenAIResponsesAPIHandler) handleStagedVideo(c *gin.Context, body []byte) bool {
	switch codexvideo.Inspect(body) {
	case codexvideo.Invalid:
		videoRequestError(c, 400, "invalid_video_request", "Use input_video_reference and video_read with matching execution modes")
		return true
	case codexvideo.Staged:
		// The local namespace is always reserved, even after a config reload.
	default:
		return false
	}
	if !h.videoEnabled() {
		videoRequestError(c, 400, "codex_video_disabled", "Local video uploads are disabled")
		return true
	}
	id, matched, err := codexvideo.Reference(body)
	if !matched || err != nil {
		videoRequestError(c, 400, "invalid_video_request", "Use a single local MP4 with user text and one server video_read tool in a non-streaming Responses request")
		return true
	}
	data, release, ok := h.videos.Acquire(c, id)
	if !ok {
		videoRequestError(c, 404, "video_file_not_found", "Video not found or expired on this instance")
		return true
	}
	defer release()
	model := gjson.GetBytes(body, "model").String()
	if !slices.Contains(util.GetProviderName(thinking.ParseSuffix(model).ModelName), "codex") {
		videoRequestError(c, 422, "unsupported_video_model", "Local video reads require a registered Codex OAuth model")
		return true
	}
	ctx, cancel := h.GetContextWithCancel(h, c, c.Request.Context())
	defer cancel()
	ctx = codexvideo.WithFile(ctx, id, data)
	c.Header("Content-Type", "application/json")
	stop := h.StartNonStreamingKeepAlive(c, ctx, model)
	out, headers, failure := h.ExecuteWithProviders(ctx, []string{"codex"}, h.HandlerType(), model, body, "")
	stop()
	if failure != nil {
		h.WriteErrorResponse(c, failure)
		return true
	}
	handlers.WriteUpstreamHeaders(c.Writer.Header(), headers)
	_, _ = c.Writer.Write(out)
	return true
}
