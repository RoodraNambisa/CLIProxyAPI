package handlers

import (
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/client/musecode"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

type MuseCodeHandler struct{ *BaseAPIHandler }

func (*MuseCodeHandler) HandlerType() string      { return musecode.Format }
func (*MuseCodeHandler) Models() []map[string]any { return nil }

// Catalog uses the same credential-scoped snapshot as the OpenAI model list.
// The client supports non-Meta models too, subject to the calling key's scope.
func (h *MuseCodeHandler) Catalog(c *gin.Context) {
	snapshot, scoped := h.RestrictedModelCatalog(c, "openai")
	var lookup func(string, string) *registry.ModelInfo
	if !scoped {
		directory := h.ModelDirectory()
		snapshot = directory.GetOpenAIModelCatalog()
		lookup = directory.GetModelInfo
	}
	data, err := musecode.MarshalCompact(musecode.BuildModelsResponse(musecode.ModelInputs(snapshot, lookup)))
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not encode Muse Code models"})
		return
	}
	c.Data(http.StatusOK, "application/json", data)
}

// Relay delegates credential acquisition, proxy selection, retries and
// unauthorized recovery to the ordinary v6 manager. No model is billed.
func (h *MuseCodeHandler) Relay(c *gin.Context) {
	path := c.Request.URL.Path
	if method := musecode.Method(path); method == "" || method != c.Request.Method {
		c.Status(http.StatusNotFound)
		return
	}
	if h == nil || h.BaseAPIHandler == nil || h.AuthManager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "Meta service unavailable"})
		return
	}
	ctx, cancel := h.GetContextWithCancel(h, c, c.Request.Context())
	defer cancel()
	providers, denied := restrictExecutionProviders(ctx, []string{"meta"})
	if denied != nil {
		h.WriteErrorResponse(c, denied)
		return
	}
	body, errRead := musecode.ReadLimitedBody(c.Request.Body)
	requestcapture.ObserveInput(c.Writer, body)
	ctx = requestcapture.Inherit(ctx, c.Request.Context())
	if errRead != nil {
		status := http.StatusBadRequest
		if errors.Is(errRead, musecode.ErrBodyTooLarge) {
			status = http.StatusRequestEntityTooLarge
		}
		c.JSON(status, gin.H{"error": "could not read Muse Code request"})
		return
	}
	meta := requestExecutionMetadata(ctx)
	ctx, _ = h.attachRequestBodyRelease(ctx, body, meta, false)
	opts := core.Options{
		SourceFormat: musecode.Format, Alt: path, Metadata: meta, OriginalRequest: body,
		Headers: musecode.RequestHeaders(c.Request.Header), Query: c.Request.URL.Query(),
	}
	resp, err := h.AuthManager.Execute(ctx, providers, core.Request{Payload: body}, opts)
	if err != nil {
		h.WriteErrorResponse(c, h.RewriteExecutionErrorResponseForContext(ctx, executionErrorMessage(err, providers, "")))
		return
	}
	musecode.WriteResponseHeaders(c.Writer.Header(), resp.Headers)
	ct := resp.Headers.Get("Content-Type")
	if ct == "" {
		ct = "application/json"
	}
	c.Data(resp.StatusCode, ct, resp.Payload)
}
