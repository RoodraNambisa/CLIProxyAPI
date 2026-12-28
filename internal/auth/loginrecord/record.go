// Package loginrecord converts verified provider results to new credential
// records. Callers own the exchange, re-login merge policy and persistence.
package loginrecord

import (
	"fmt"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/antigravity"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/claude"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/kimi"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/xai"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// Claude uses the account email for both the SDK and management login paths.
func Claude(storage *claude.ClaudeTokenStorage) *coreauth.Auth {
	if storage == nil || strings.TrimSpace(storage.Email) == "" {
		return nil
	}
	name := fmt.Sprintf("claude-%s.json", storage.Email)
	return &coreauth.Auth{
		ID: name, FileName: name, Provider: "claude", Storage: storage,
		Metadata: map[string]any{"email": storage.Email},
	}
}

// Kimi uses the same instant for the historical file name and login timestamp.
func Kimi(storage *kimi.KimiTokenStorage, now time.Time) *coreauth.Auth {
	if storage == nil || strings.TrimSpace(storage.AccessToken) == "" {
		return nil
	}
	metadata := map[string]any{
		"type": "kimi", "access_token": storage.AccessToken, "refresh_token": storage.RefreshToken,
		"token_type": storage.TokenType, "scope": storage.Scope, "timestamp": now.UnixMilli(),
	}
	if storage.Expired != "" {
		metadata["expired"] = storage.Expired
	}
	if id := strings.TrimSpace(storage.DeviceID); id != "" {
		metadata["device_id"] = id
	}
	name := fmt.Sprintf("kimi-%d.json", now.UnixMilli())
	return &coreauth.Auth{
		ID: name, FileName: name, Provider: "kimi", Label: "Kimi User",
		Storage: storage, Metadata: metadata,
	}
}

// Antigravity requires both account and project discovery to have completed.
func Antigravity(tokens *antigravity.TokenResponse, email, project string, now time.Time) *coreauth.Auth {
	email, project = strings.TrimSpace(email), strings.TrimSpace(project)
	if tokens == nil || strings.TrimSpace(tokens.AccessToken) == "" || email == "" || project == "" {
		return nil
	}
	name := antigravity.CredentialFileName(email)
	record := &coreauth.Auth{
		ID: name, FileName: name, Provider: "antigravity", Label: email,
		Metadata: map[string]any{
			"type": "antigravity", "email": email, "project_id": project,
			"access_token": tokens.AccessToken, "refresh_token": tokens.RefreshToken,
			"expires_in": tokens.ExpiresIn, "timestamp": now.UnixMilli(),
			"expired": now.Add(time.Duration(tokens.ExpiresIn) * time.Second).Format(time.RFC3339),
		},
	}
	tokens.ApplyProfile(record.Metadata)
	return record
}

// XAI constructs the initial record. Existing routing preferences are applied
// separately when replacing an installed credential.
func XAI(storage *xai.TokenStorage) *coreauth.Auth {
	if storage == nil || strings.TrimSpace(storage.AccessToken) == "" {
		return nil
	}
	name := xai.CredentialFileName(storage.Email, storage.Subject)
	label := strings.TrimSpace(storage.Email)
	if label == "" {
		label = "xAI"
	}
	metadata := map[string]any{
		"type": "xai", "auth_kind": "oauth", "using_api": false, "websockets": false,
		"access_token": storage.AccessToken, "refresh_token": storage.RefreshToken,
		"id_token": storage.IDToken, "token_type": storage.TokenType,
		"expires_in": storage.ExpiresIn, "expired": storage.Expire, "last_refresh": storage.LastRefresh,
		"base_url": storage.BaseURL, "token_endpoint": storage.TokenEndpoint,
	}
	if storage.Email != "" {
		metadata["email"] = storage.Email
	}
	if storage.Subject != "" {
		metadata["sub"] = storage.Subject
	}
	return &coreauth.Auth{
		ID: name, FileName: name, Provider: "xai", Label: label, Storage: storage,
		Metadata: metadata,
		Attributes: map[string]string{
			"auth_kind": "oauth", "base_url": storage.BaseURL,
			"using_api": "false", "websockets": "false",
		},
	}
}
