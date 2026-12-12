package cliproxy

import (
	"path/filepath"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func resolveAuthFilePath(auth *coreauth.Auth, authDir string) string {
	if auth == nil {
		return ""
	}
	if auth.Attributes != nil && strings.EqualFold(strings.TrimSpace(auth.Attributes["runtime_only"]), "true") {
		return ""
	}
	path := ""
	if auth.Attributes != nil {
		path = strings.TrimSpace(auth.Attributes["path"])
	}
	if path == "" {
		path = strings.TrimSpace(auth.FileName)
	}
	if path == "" {
		return ""
	}
	if !filepath.IsAbs(path) {
		if strings.TrimSpace(authDir) == "" {
			return ""
		}
		path = filepath.Join(authDir, filepath.Base(path))
	}
	if abs, err := filepath.Abs(path); err == nil {
		path = abs
	}
	return path
}

func authExistsForUsage(auth *coreauth.Auth, authDir string) bool {
	if auth == nil {
		return false
	}
	if auth.Attributes != nil && strings.EqualFold(strings.TrimSpace(auth.Attributes["runtime_only"]), "true") {
		return true
	}
	_ = authDir
	return true
}

func authUpdateDeletionPath(auth *coreauth.Auth, authDir string) string {
	if auth == nil {
		return ""
	}
	return resolveAuthFilePath(auth, authDir)
}

func sameAuthFilePath(left, right string) bool {
	left = authfileguard.PathIdentity(left)
	right = authfileguard.PathIdentity(right)
	return left != "" && left == right
}

func authDeleteUpdateMatchesCurrentGeneration(update, current *coreauth.Auth) bool {
	if update == nil || update.Attributes == nil {
		return true
	}
	expectedHash := strings.TrimSpace(update.Attributes[coreauth.SourceHashAttributeKey])
	if expectedHash == "" {
		return true
	}
	if current == nil || current.Attributes == nil {
		return false
	}
	return strings.TrimSpace(current.Attributes[coreauth.SourceHashAttributeKey]) == expectedHash
}

func authUpdateIsMaintenanceDelete(auth *coreauth.Auth) bool {
	if auth == nil {
		return false
	}
	if authMaintenancePendingDelete(auth) {
		return true
	}
	if auth.Metadata == nil {
		return false
	}
	action, _ := auth.Metadata[authMaintenanceActionMetadataKey].(string)
	return strings.EqualFold(strings.TrimSpace(action), authMaintenanceDeleteAction)
}
