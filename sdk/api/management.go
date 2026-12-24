// Package api exposes helpers for embedding CLIProxyAPI.
//
// It wraps internal management handler types so external projects can integrate
// management endpoints without importing internal packages.
package api

import (
	"context"
	"net/http"

	"github.com/gin-gonic/gin"
	internalmanagement "github.com/router-for-me/CLIProxyAPI/v6/internal/api/handlers/management"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

// ManagementTokenRequester exposes a limited subset of management endpoints for requesting tokens.
type ManagementTokenRequester interface {
	RequestAnthropicToken(*gin.Context)
	// RequestGeminiCLIToken is retained for v6 source compatibility and always reports that the provider is gone.
	RequestGeminiCLIToken(*gin.Context)
	RequestCodexToken(*gin.Context)
	RequestAntigravityToken(*gin.Context)
	RequestKimiToken(*gin.Context)
	GetAuthStatus(c *gin.Context)
	PostOAuthCallback(c *gin.Context)
}

// ManagementLoginService owns a single host's token requests. It does not
// start the administrative console or its periodic cleanup worker.
type ManagementLoginService struct {
	handler *internalmanagement.Handler
}

// NewManagementTokenRequester creates a limited management handler exposing only token request endpoints.
func NewManagementTokenRequester(cfg *config.Config, manager *coreauth.Manager) ManagementTokenRequester {
	return NewManagementLoginService(cfg, manager)
}

// NewManagementLoginService allows an embedding host to stop interactive
// logins independently. The host must authenticate the routes it exposes.
func NewManagementLoginService(cfg *config.Config, manager *coreauth.Manager) *ManagementLoginService {
	return &ManagementLoginService{handler: internalmanagement.NewLoginHandler(cfg, manager)}
}

// Shutdown ends pending sessions and waits for operations already saving.
// A caller whose deadline expires can wait again with another context.
func (m *ManagementLoginService) Shutdown(ctx context.Context) error {
	return m.handler.ShutdownLogins(ctx)
}

// CancelAuthSession cancels a pending login by state before the save starts.
func (m *ManagementLoginService) CancelAuthSession(c *gin.Context) {
	m.handler.CancelAuthSession(c)
}

func (m *ManagementLoginService) RequestAnthropicToken(c *gin.Context) {
	m.handler.RequestAnthropicToken(c)
}

func (m *ManagementLoginService) RequestGeminiCLIToken(c *gin.Context) {
	c.JSON(http.StatusGone, gin.H{"error": "Gemini CLI OAuth is no longer supported"})
}

func (m *ManagementLoginService) RequestCodexToken(c *gin.Context) {
	m.handler.RequestCodexToken(c)
}

func (m *ManagementLoginService) RequestAntigravityToken(c *gin.Context) {
	m.handler.RequestAntigravityToken(c)
}

func (m *ManagementLoginService) RequestKimiToken(c *gin.Context) {
	m.handler.RequestKimiToken(c)
}

func (m *ManagementLoginService) GetAuthStatus(c *gin.Context) {
	m.handler.GetAuthStatus(c)
}

func (m *ManagementLoginService) PostOAuthCallback(c *gin.Context) {
	m.handler.PostOAuthCallback(c)
}

func (m *ManagementLoginService) RequestMetaToken(c *gin.Context) {
	m.handler.RequestMetaToken(c)
}

func (m *ManagementLoginService) RequestDevinToken(c *gin.Context) {
	m.handler.RequestDevinToken(c)
}

func (m *ManagementLoginService) RequestXAIToken(c *gin.Context) {
	m.handler.RequestXAIToken(c)
}

func (m *ManagementLoginService) RequestGoogleUltraToken(c *gin.Context) {
	m.handler.RequestGoogleUltraToken(c)
}

func (m *ManagementLoginService) RequestCopilotToken(c *gin.Context) {
	m.handler.RequestCopilotToken(c)
}
