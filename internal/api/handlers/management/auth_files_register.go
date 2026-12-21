package management

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/credentialweight"
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func (op credentialOperation) registerAuthFromFile(ctx context.Context, path string, data []byte) error {
	if op.owner.manager == nil {
		return nil
	}
	retired, _, errParse := parseRetiredGeminiCLIAuthFile(data)
	if errParse != nil {
		return fmt.Errorf("invalid auth file: %w", errParse)
	}
	if retired {
		return nil
	}
	auth, err := op.buildAuthFromFileData(path, data)
	if err != nil {
		return err
	}
	return op.upsertAuthRecord(ctx, auth)
}

func parseRetiredGeminiCLIAuthFile(data []byte) (bool, map[string]any, error) {
	metadata := make(map[string]any)
	if errUnmarshal := json.Unmarshal(data, &metadata); errUnmarshal != nil {
		return false, nil, errUnmarshal
	}
	return coreauth.IsRetiredGeminiCLIAuthFileData(data), metadata, nil
}

func (op credentialOperation) rejectRetiredGeminiCLIAuthFileOperation(c *gin.Context, name string) bool {
	h := op.handler
	auth := op.findManagedAuth(name)
	if auth != nil {
		if isRuntimeOnlyAuth(auth) {
			return false
		}
		retired, errCheck := h.authBackedByRetiredGeminiCLIFile(auth)
		if errCheck != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "unable to verify auth file"})
			return true
		}
		if retired {
			c.JSON(http.StatusGone, gin.H{"error": errGeminiCLIAuthGone.Error()})
			return true
		}
		if backingName, managed := h.managedAuthBackingFileName(auth); managed && !isTopLevelManagedAuthName(backingName) {
			c.JSON(http.StatusBadRequest, gin.H{"error": errInvalidAuthFileName.Error()})
			return true
		}
		return false
	}
	if !strings.HasSuffix(strings.ToLower(strings.TrimSpace(name)), ".json") {
		return false
	}
	retired, errCheck := op.isRetiredGeminiCLIManagedFile(name)
	if errCheck != nil {
		status := http.StatusServiceUnavailable
		message := "unable to verify auth file"
		switch {
		case errors.Is(errCheck, errInvalidAuthFileName):
			status = http.StatusBadRequest
			message = errInvalidAuthFileName.Error()
		case errors.Is(errCheck, fs.ErrNotExist):
			status = http.StatusNotFound
			message = "auth file not found"
		}
		c.JSON(status, gin.H{"error": message})
		return true
	}
	if retired {
		c.JSON(http.StatusGone, gin.H{"error": errGeminiCLIAuthGone.Error()})
		return true
	}
	normalizedName, errNormalize := normalizeManagedAuthFileName(name)
	if errNormalize == nil && !isTopLevelManagedAuthName(normalizedName) {
		c.JSON(http.StatusBadRequest, gin.H{"error": errInvalidAuthFileName.Error()})
		return true
	}
	return false
}

func (op credentialOperation) isRetiredGeminiCLIManagedFile(name string) (bool, error) {
	h := op.handler
	data, _, _, errRead := h.readManagedAuthFile(name)
	if errRead != nil {
		return false, errRead
	}
	retired, _, errParse := parseRetiredGeminiCLIAuthFile(data)
	if errParse != nil {
		return false, errParse
	}
	return retired, nil
}

func (h *Handler) authBackedByRetiredGeminiCLIFile(auth *coreauth.Auth) (bool, error) {
	if auth == nil || isRuntimeOnlyAuth(auth) {
		return false, nil
	}
	if isProvablyConfigBackedAuth(auth) {
		return false, nil
	}
	root, lexicalAuthDir, authDir, errRoot := h.openManagedAuthRootSnapshot()
	if errRoot != nil {
		return false, errRoot
	}
	defer closeManagedAuthRoot(root)
	explicitPath := strings.TrimSpace(authAttribute(auth, "path")) != "" || strings.TrimSpace(authAttribute(auth, "source")) != ""
	name, managed := managedAuthBackingFileNameAtRoot(root, lexicalAuthDir, authDir, auth)
	if !managed {
		return false, nil
	}
	data, _, _, errRead := readManagedAuthFileAtRoot(root, authDir, name)
	if errRead != nil {
		if errors.Is(errRead, fs.ErrNotExist) && !explicitPath {
			return false, nil
		}
		return false, errRead
	}
	retired, _, errParse := parseRetiredGeminiCLIAuthFile(data)
	if errParse != nil {
		return false, errParse
	}
	return retired, nil
}

func isProvablyConfigBackedAuth(auth *coreauth.Auth) bool {
	if auth == nil || strings.TrimSpace(auth.FileName) != "" || strings.TrimSpace(authAttribute(auth, "path")) != "" {
		return false
	}

	const configSourcePrefix = "config:"
	source := strings.TrimSpace(authAttribute(auth, "source"))
	if len(source) <= len(configSourcePrefix) || !strings.EqualFold(source[:len(configSourcePrefix)], configSourcePrefix) || !strings.HasSuffix(source, "]") {
		return false
	}
	sourceIdentity := source[len(configSourcePrefix) : len(source)-1]
	openBracket := strings.LastIndexByte(sourceIdentity, '[')
	return openBracket > 0 && openBracket < len(sourceIdentity)-1
}

func (h *Handler) managedAuthBackingFileName(auth *coreauth.Auth) (string, bool) {
	if auth == nil || isRuntimeOnlyAuth(auth) {
		return "", false
	}
	root, lexicalAuthDir, authDir, errRoot := h.openManagedAuthRootSnapshot()
	if errRoot != nil {
		return "", false
	}
	defer closeManagedAuthRoot(root)
	return managedAuthBackingFileNameAtRoot(root, lexicalAuthDir, authDir, auth)
}

func managedAuthBackingFileNameAtRoot(root *os.Root, lexicalAuthDir, authDir string, auth *coreauth.Auth) (string, bool) {
	if auth == nil || isRuntimeOnlyAuth(auth) {
		return "", false
	}
	path := strings.TrimSpace(authAttribute(auth, "path"))
	if path != "" {
		if name, managed := managedAuthFileNameAtRoot(root, lexicalAuthDir, authDir, path); managed {
			return name, true
		}
		return "", false
	}
	fileName := strings.TrimSpace(auth.FileName)
	if name, managed := managedAuthFileNameAtRoot(root, lexicalAuthDir, authDir, fileName); managed {
		return name, true
	}
	if _, name, errResolve := resolveManagedAuthFilePathAtRoot(root, authDir, fileName); errResolve == nil {
		return name, true
	}
	return "", false
}

func (op credentialOperation) buildAuthFromFileData(path string, data []byte) (*coreauth.Auth, error) {
	h := op.handler
	if path == "" {
		return nil, fmt.Errorf("auth path is empty")
	}
	if data == nil {
		var err error
		data, err = os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("failed to read auth file: %w", err)
		}
	}
	metadata := make(map[string]any)
	if err := json.Unmarshal(data, &metadata); err != nil {
		return nil, fmt.Errorf("%w: %v", errInvalidAuthFileData, err)
	}
	if errWeight := credentialweight.ValidateMetadataJSON(data); errWeight != nil {
		return nil, fmt.Errorf("%w: %v", errInvalidAuthFileData, errWeight)
	}
	if errRules := coreauth.ValidateAuthRequestScopedErrors(&coreauth.Auth{Metadata: metadata}); errRules != nil {
		return nil, fmt.Errorf("%w: %v", errInvalidAuthFileData, errRules)
	}
	provider, _ := metadata["type"].(string)
	if provider == "" {
		provider = "unknown"
	}
	if codex.IsAgentIdentityMetadata(metadata) {
		if errValidate := codex.ValidateCompleteAgentIdentityMetadata(metadata); errValidate != nil {
			return nil, fmt.Errorf("%w: invalid Codex Agent Identity: %v", errInvalidAuthFileData, errValidate)
		}
	}
	label := provider
	if email, ok := metadata["email"].(string); ok && email != "" {
		label = email
	}
	lastRefresh, hasLastRefresh := extractLastRefreshTimestamp(metadata)

	authID := h.authIDForPath(path)
	if authID == "" {
		authID = path
	}
	attr := map[string]string{
		"path":   path,
		"source": path,
	}
	if rawPriority, ok := metadata["priority"]; ok {
		switch value := rawPriority.(type) {
		case float64:
			attr["priority"] = strconv.Itoa(int(value))
		case string:
			priority := strings.TrimSpace(value)
			if _, errPriority := strconv.Atoi(priority); errPriority == nil {
				attr["priority"] = priority
			}
		}
	}
	if strings.EqualFold(strings.TrimSpace(provider), "codex") {
		if planType := codex.EffectivePlanType(metadata); planType != "" {
			attr["plan_type"] = planType
		}
		attr[codex.FingerprintModeMetadataKey] = string(codex.EffectiveFingerprintMode(metadata))
	}
	disabled, _ := metadata["disabled"].(bool)
	status := coreauth.StatusActive
	statusMessage := ""
	if disabled {
		status = coreauth.StatusDisabled
	} else if strings.EqualFold(strings.TrimSpace(provider), "chatgpt-web") {
		state := (&coreauth.Auth{Provider: provider, Metadata: metadata}).LifecycleState()
		status = coreauth.RuntimeStatusForLifecycle(state)
		statusMessage = chatgptwebauth.SafeLifecycleReason(stringValue(metadata, "lifecycle_reason"))
	}
	auth := &coreauth.Auth{
		ID:            authID,
		Provider:      provider,
		FileName:      filepath.Base(path),
		Label:         label,
		Status:        status,
		StatusMessage: statusMessage,
		Disabled:      disabled,
		Attributes:    attr,
		Metadata:      metadata,
		CreatedAt:     time.Now(),
		UpdatedAt:     time.Now(),
	}
	coreauth.ApplyFileBackedGeminiAPIKey(auth)
	if err := coreauth.ValidateFileServiceTiers(auth); err != nil {
		return nil, fmt.Errorf("%w: %v", errInvalidAuthFileData, err)
	}
	if err := coreauth.ApplyCodexImageGenerationMetadata(auth); err != nil {
		return nil, fmt.Errorf("%w: %v", errInvalidAuthFileData, err)
	}
	if errBase := coreauth.ApplyCodexBaseURLMetadata(auth); errBase != nil {
		return nil, fmt.Errorf("%w: %v", errInvalidAuthFileData, errBase)
	}
	if errWeight := coreauth.ApplyAuthWeightMetadata(auth, metadata); errWeight != nil {
		return nil, fmt.Errorf("%w: %v", errInvalidAuthFileData, errWeight)
	}
	if hasLastRefresh {
		auth.LastRefreshedAt = lastRefresh
	}
	if err := coreauth.SetCanonicalSourceHashAttribute(auth); err != nil {
		return nil, fmt.Errorf("failed to canonicalize auth metadata: %w", err)
	}
	if errAliases := coreauth.PrepareCredentialAliases(auth); errAliases != nil {
		return nil, fmt.Errorf("%w: %v", errInvalidAuthFileData, errAliases)
	}
	if h != nil && op.owner.manager != nil {
		if existing, ok := op.owner.manager.GetByID(authID); ok {
			auth.CreatedAt = existing.CreatedAt
			if !hasLastRefresh {
				auth.LastRefreshedAt = existing.LastRefreshedAt
			}
			auth.NextRefreshAfter = existing.NextRefreshAfter
			auth.Runtime = existing.Runtime
		}
	}
	coreauth.ApplyCustomHeadersFromMetadata(auth)
	return auth, nil
}

func (op credentialOperation) upsertAuthRecord(ctx context.Context, auth *coreauth.Auth) error {
	h := op.handler
	if h == nil || op.owner.manager == nil || auth == nil {
		return nil
	}
	if existing, ok := op.owner.manager.GetByID(auth.ID); ok {
		auth.CreatedAt = existing.CreatedAt
		_, err := op.owner.manager.Update(ctx, auth)
		return err
	}
	_, err := op.owner.manager.Register(ctx, auth)
	return err
}

func (h *Handler) configuredAuthDirSnapshot() string {
	cfg := h.currentConfig()
	if cfg == nil {
		return ""
	}
	return cfg.AuthDir
}

// Only the compatibility store takes its base path from the handler. A
// manager-owned store is configured by its caller and may use a different root.
func setFallbackStoreDirectory(store, owned coreauth.Store, baseDir string) {
	if dirSetter, ok := store.(interface{ SetBaseDir(string) }); ok && owned == nil {
		dirSetter.SetBaseDir(baseDir)
	}
}

func (h *Handler) withTokenStore(owned coreauth.Store, operation func(coreauth.Store) error) error {
	if h == nil || operation == nil {
		return fmt.Errorf("token store unavailable")
	}
	h.tokenStoreMu.Lock()
	defer h.tokenStoreMu.Unlock()
	if owned != nil {
		return operation(owned)
	}

	h.mu.Lock()
	store := h.tokenStore
	if store == nil {
		store = sdkAuth.ServiceTokenStore("")
		h.tokenStore = store
	}
	h.mu.Unlock()
	if store == nil {
		return fmt.Errorf("token store unavailable")
	}
	return operation(store)
}

func (h *Handler) prepareTokenRecord(ctx context.Context, record *coreauth.Auth) error {
	if record == nil {
		return fmt.Errorf("token record is nil")
	}
	h.applyLoginProxy(ctx, record)
	if hook := h.credentialHooks().postAuth; hook != nil {
		if err := hook(ctx, record); err != nil {
			return fmt.Errorf("post-auth hook failed: %w", err)
		}
	}
	return nil
}

func (h *Handler) saveTokenRecord(ctx context.Context, record *coreauth.Auth) (string, error) {
	owner := h.routingSnapshot()
	owned, revision := owner.manager.CredentialStoreSnapshot()
	dir := h.configuredAuthDirSnapshot()
	if err := h.validateLoginOwner(ctx); err != nil {
		return "", err
	}
	if err := h.prepareTokenRecord(ctx, record); err != nil {
		return "", err
	}
	var savedPath string
	errSave := h.withTokenStore(owned, func(store coreauth.Store) error {
		_, current := owner.manager.CredentialStoreSnapshot()
		if h.routingSnapshot() != owner || current != revision || h.configuredAuthDirSnapshot() != dir {
			return errors.New("credential owner changed before save")
		}
		setFallbackStoreDirectory(store, owned, dir)
		var err error
		savedPath, err = store.Save(ctx, record)
		return err
	})
	return savedPath, errSave
}
