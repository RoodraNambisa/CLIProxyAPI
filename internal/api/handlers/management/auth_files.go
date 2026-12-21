package management

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/credentialweight"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
)

var lastRefreshKeys = []string{"last_refresh", "lastRefresh", "last_refreshed_at", "lastRefreshedAt"}

const (
	anthropicCallbackPort = 54545
	codexCallbackPort     = 1455
)

type callbackForwarder struct {
	target   string
	refs     int
	provider string
	server   *http.Server
	done     chan struct{}
}

var (
	callbackForwardersMu    sync.Mutex
	callbackForwarders      = make(map[int]*callbackForwarder)
	errAuthFileMustBeJSON   = errors.New("auth file must be .json")
	errInvalidAuthFileData  = errors.New("invalid auth file")
	errAuthFileNotFound     = errors.New("auth file not found")
	errInvalidAuthFileName  = errors.New("invalid auth file name")
	errChatGPTWebAuthUpload = errors.New("chatgpt web credentials must be created through login tasks")
	errGeminiCLIAuthGone    = errors.New("Gemini CLI credentials are no longer supported")
	errAuthFileQuarantined  = errors.New("auth file deletion is still pending")
	errCodexAuthRetained    = errors.New("credential is retained for Web dependents; restore it before uploading a replacement")
)

func extractLastRefreshTimestamp(meta map[string]any) (time.Time, bool) {
	if len(meta) == 0 {
		return time.Time{}, false
	}
	for _, key := range lastRefreshKeys {
		if val, ok := meta[key]; ok {
			if ts, ok1 := parseLastRefreshValue(val); ok1 {
				return ts, true
			}
		}
	}
	return time.Time{}, false
}

func parseLastRefreshValue(v any) (time.Time, bool) {
	switch val := v.(type) {
	case string:
		s := strings.TrimSpace(val)
		if s == "" {
			return time.Time{}, false
		}
		layouts := []string{time.RFC3339, time.RFC3339Nano, "2006-01-02 15:04:05", "2006-01-02T15:04:05Z07:00"}
		for _, layout := range layouts {
			if ts, err := time.Parse(layout, s); err == nil {
				return jsonSafeTimestamp(ts)
			}
		}
		if unix, err := strconv.ParseInt(s, 10, 64); err == nil && unix > 0 {
			return jsonSafeTimestamp(time.Unix(unix, 0))
		}
	case float64:
		if val <= 0 || val > 253402300799 {
			return time.Time{}, false
		}
		return jsonSafeTimestamp(time.Unix(int64(val), 0))
	case int64:
		if val <= 0 {
			return time.Time{}, false
		}
		return jsonSafeTimestamp(time.Unix(val, 0))
	case int:
		if val <= 0 {
			return time.Time{}, false
		}
		return jsonSafeTimestamp(time.Unix(int64(val), 0))
	case json.Number:
		if i, err := val.Int64(); err == nil && i > 0 {
			return jsonSafeTimestamp(time.Unix(i, 0))
		}
	}
	return time.Time{}, false
}

func jsonSafeTimestamp(timestamp time.Time) (time.Time, bool) {
	timestamp = timestamp.UTC()
	if year := timestamp.Year(); year < 0 || year > 9999 {
		return time.Time{}, false
	}
	return timestamp, true
}

func isWebUIRequest(c *gin.Context) bool {
	raw := strings.TrimSpace(c.Query("is_webui"))
	if raw == "" {
		return false
	}
	switch strings.ToLower(raw) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

func (h *Handler) ListAuthFiles(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	if h == nil {
		c.JSON(500, gin.H{"error": "handler not initialized"})
		return
	}
	paged, errPaged := parseAuthFilesPagedFlag(c)
	if errPaged != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": errPaged.Error()})
		return
	}
	var query authFilesListQuery
	if paged {
		var errQuery error
		if query, errQuery = parseAuthFilesListQuery(c, true); errQuery != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": errQuery.Error()})
			return
		}
	}
	view := h.credentialView()
	manager := view.manager
	storage := view.credentialFiles
	cfg := storage.config
	paginationEnabled := cfg != nil && cfg.RemoteManagement.AuthFilesPagination.Enabled
	if paged && paginationEnabled && manager != nil {
		view.listAuthFilesPaged(c, query)
		return
	}
	if manager == nil {
		view.listAuthFilesFromDisk(c)
		return
	}
	auths := manager.List()
	dependencyGraph := coreauth.BuildChatGPTWebDependencyGraph(auths)
	files := make([]gin.H, 0, len(auths))
	managedEntryIndexes := make(map[string]int, len(auths))
	managedEntryNames := make(map[string]int, len(auths))
	runtimeSummaries := view.authFileRuntimeSummariesForAuths(auths)
	now := time.Now()
	for _, auth := range auths {
		if auth.Attributes["config_id"] != "" && (c.Query("include_config") != "true" && (!isRuntimeOnlyAuth(auth) || auth.Disabled) || c.Query("source") == "file") || auth.Attributes["config_id"] == "" && c.Query("source") == "api" {
			continue
		}
		managedName, managed := storage.managedAuthBackingFileName(auth)
		if managed && !isTopLevelManagedAuthName(managedName) {
			continue
		}
		runtimeSummary := authFileRuntimeSummaryForAuth(auth, dependencyGraph, runtimeSummaries)
		if entry := view.buildAuthFileEntryAtWithRuntime(auth, now, runtimeSummary); entry != nil {
			applyChatGPTWebDependencySummary(entry, auth, dependencyGraph)
			if auth.Attributes["config_id"] != "" && c.Query("include_config") != "true" {
				entry["runtime_only"] = true
			}
			files = append(files, entry)
			if managed && managedName != "" {
				managedEntryIndexes[managedAuthNameKey(managedName)] = len(files) - 1
				managedEntryNames[managedName] = len(files) - 1
			}
		}
	}
	retiredFiles, errRetired := storage.listRetiredGeminiCLIAuthFilesExcluding(nil)
	if errRetired != nil {
		log.WithError(errRetired).Warn("failed to list retired Gemini CLI auth files")
	} else {
		for _, entry := range retiredFiles {
			name, _ := entry["name"].(string)
			index, exists := managedEntryIndexes[managedAuthNameKey(name)]
			if !exists {
				for managedName, managedIndex := range managedEntryNames {
					if storage.sameManagedAuthFile(managedName, name) {
						index = managedIndex
						exists = true
						break
					}
				}
			}
			if exists {
				files[index] = entry
				continue
			}
			files = append(files, entry)
		}
	}
	sort.Slice(files, func(i, j int) bool {
		nameI, _ := files[i]["name"].(string)
		nameJ, _ := files[j]["name"].(string)
		return strings.ToLower(nameI) < strings.ToLower(nameJ)
	})
	writeLegacyAuthFilesResponse(c, files, paged)
}

func (storage credentialFiles) listRetiredGeminiCLIAuthFilesExcluding(managedNames map[string]struct{}) ([]gin.H, error) {
	cfg := storage.config
	hasAuthDir := cfg != nil && strings.TrimSpace(cfg.AuthDir) != ""
	if !hasAuthDir {
		return nil, nil
	}
	root, _, authDir, errRoot := storage.openManagedAuthRootSnapshot()
	if errRoot != nil {
		if errors.Is(errRoot, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, errRoot
	}
	defer closeManagedAuthRoot(root)
	diskFiles, errList := listAuthJSONDiskFilesExcludingAtRoot(root, managedNames)
	if errList != nil {
		return nil, errList
	}
	files := make([]gin.H, 0)
	for _, diskFile := range diskFiles {
		path := filepath.Join(authDir, filepath.FromSlash(diskFile.Name))
		unlockPath := authfileguard.Lock(path)
		data, _, _, errRead := readManagedAuthFileAtRoot(root, authDir, diskFile.Name)
		if errRead != nil {
			unlockPath()
			continue
		}
		retired, metadata, errParse := parseRetiredGeminiCLIAuthFile(data)
		if errParse != nil || !retired {
			unlockPath()
			continue
		}
		authfileguard.MarkRetired(path)
		unlockPath()
		fileEntry := gin.H{
			"name":                 diskFile.Name,
			"size":                 diskFile.Info.Size(),
			"modtime":              diskFile.Info.ModTime(),
			"type":                 strings.TrimSpace(stringValue(metadata, "type")),
			"provider":             "gemini-cli",
			"email":                strings.TrimSpace(stringValue(metadata, "email")),
			"unsupported":          true,
			"retired":              true,
			"runtime_eligible":     false,
			"support_status":       "unsupported",
			"status":               "unsupported",
			"status_message":       "Gemini CLI is no longer supported",
			"cooldown_active":      false,
			"cooldown_model_count": 0,
		}
		if disabled, ok := metadata["disabled"].(bool); ok {
			fileEntry["disabled"] = disabled
		}
		files = append(files, fileEntry)
	}
	return files, nil
}

// List auth files from disk when the auth manager is unavailable.
func (view credentialView) listAuthFilesFromDisk(c *gin.Context) {
	storage := view.credentialFiles
	diskFiles, err := storage.listAuthJSONDiskFiles()
	if err != nil {
		c.JSON(500, gin.H{"error": fmt.Sprintf("failed to read auth dir: %v", err)})
		return
	}
	files := make([]gin.H, 0)
	dependencyAuths := make([]*coreauth.Auth, 0)
	dependencyAuthsByName := make(map[string]*coreauth.Auth)
	runtimeSummaries := view.authFileRuntimeSummaries()
	now := time.Now()
	for _, diskFile := range diskFiles {
		fileData := gin.H{
			"name":                 diskFile.Name,
			"size":                 diskFile.Info.Size(),
			"modtime":              diskFile.Info.ModTime(),
			"cooldown_active":      false,
			"cooldown_model_count": 0,
		}

		// Read file to get type field
		path, _, errPath := storage.resolveManagedAuthFilePath(diskFile.Name)
		if errPath == nil {
			unlockPath := authfileguard.Lock(path)
			data, _, _, errRead := storage.readManagedAuthFile(diskFile.Name)
			if errRead != nil {
				unlockPath()
				files = append(files, fileData)
				continue
			}
			typeValue := gjson.GetBytes(data, "type").String()
			emailValue := gjson.GetBytes(data, "email").String()
			fileData["type"] = typeValue
			fileData["email"] = emailValue
			var dependencyMetadata map[string]any
			if strings.EqualFold(strings.TrimSpace(typeValue), "chatgpt-web") || strings.EqualFold(strings.TrimSpace(typeValue), "codex") {
				_ = json.Unmarshal(data, &dependencyMetadata)
			}
			if retired, _, errParse := parseRetiredGeminiCLIAuthFile(data); errParse == nil && retired {
				authfileguard.MarkRetired(path)
				fileData["provider"] = "gemini-cli"
				fileData["unsupported"] = true
				fileData["retired"] = true
				fileData["runtime_eligible"] = false
				fileData["support_status"] = "unsupported"
				fileData["status"] = "unsupported"
				fileData["status_message"] = "Gemini CLI is no longer supported"
			}
			if strings.EqualFold(strings.TrimSpace(typeValue), "xai") {
				fileData["using_api"] = effectiveXAIUsingAPIFromJSON(data)
				fileData["websockets"] = jsonBoolField(data, "websockets")
				var metadata map[string]any
				if json.Unmarshal(data, &metadata) == nil {
					view.applyXAIUpstreamInfo(fileData, &coreauth.Auth{Provider: "xai", Metadata: metadata})
				}
			}
			if strings.EqualFold(strings.TrimSpace(typeValue), "codex") {
				diskAuth := &coreauth.Auth{Provider: "codex", Metadata: dependencyMetadata}
				applyCodexCredentialLifecycle(fileData, diskAuth, now, false, nil)
				applyServiceTierSummary(fileData, diskAuth)
				applyCodexImageGenerationSummary(fileData, diskAuth)
				view.applyCodexUpstreamInfo(fileData, diskAuth)
			}
			if strings.EqualFold(strings.TrimSpace(typeValue), "chatgpt-web") {
				if dependencyMetadata != nil {
					state := (&coreauth.Auth{Provider: typeValue, Metadata: dependencyMetadata}).LifecycleState()
					applyChatGPTWebMetadataSummary(fileData, dependencyMetadata, state, now)
					disabled, _ := dependencyMetadata["disabled"].(bool)
					fileData["disabled"] = disabled
					if credential, errParse := chatgptwebauth.ParseCredential(dependencyMetadata); errParse == nil {
						diskAuth := &coreauth.Auth{
							Provider: typeValue,
							Metadata: dependencyMetadata,
							Disabled: disabled,
						}
						applyAuthCooldownStatus(fileData, chatGPTWebQuotaCooldownStatus(diskAuth, credential, nil, now))
					}
					if disabled {
						fileData["status"] = coreauth.StatusDisabled
					} else {
						fileData["status"] = coreauth.RuntimeStatusForLifecycle(state)
					}
				}
			}
			if strings.EqualFold(strings.TrimSpace(typeValue), "codex") {
				if dependencyMetadata != nil {
					if planType := codex.EffectivePlanType(dependencyMetadata); planType != "" {
						fileData["plan_type"] = planType
					}
					applyCodexAuthModeSummary(fileData, dependencyMetadata, now)
					fileData[codex.FingerprintModeMetadataKey] = codex.EffectiveFingerprintMode(dependencyMetadata)
				}
			}
			if dependencyMetadata != nil {
				dependencyAuth := &coreauth.Auth{
					ID: storage.authIDForPath(path), Provider: typeValue, FileName: diskFile.Name, Metadata: dependencyMetadata,
				}
				dependencyAuths = append(dependencyAuths, dependencyAuth)
				dependencyAuthsByName[managedAuthNameKey(diskFile.Name)] = dependencyAuth
			}
			if rawWeight := gjson.GetBytes(data, "weight"); rawWeight.Exists() && credentialweight.ValidateMetadataJSON(data) == nil {
				if weight, errWeight := credentialweight.ParseValue(rawWeight.Value()); errWeight == nil {
					fileData["weight"] = weight
				}
			}
			if pv := gjson.GetBytes(data, "priority"); pv.Exists() {
				switch pv.Type {
				case gjson.Number:
					fileData["priority"] = int(pv.Int())
				case gjson.String:
					if parsed, errAtoi := strconv.Atoi(strings.TrimSpace(pv.String())); errAtoi == nil {
						fileData["priority"] = parsed
					}
				}
			}
			if nv := gjson.GetBytes(data, "note"); nv.Exists() && nv.Type == gjson.String {
				if trimmed := strings.TrimSpace(nv.String()); trimmed != "" {
					fileData["note"] = trimmed
				}
			}
			if summary := runtimeSummaries[storage.authIDForPath(path)]; summary.proxyBinding != nil {
				fileData["proxy_binding"] = *summary.proxyBinding
			}
			unlockPath()
		}

		files = append(files, fileData)
	}
	dependencyGraph := coreauth.BuildChatGPTWebDependencyGraph(dependencyAuths)
	for _, fileData := range files {
		name, _ := fileData["name"].(string)
		if auth := dependencyAuthsByName[managedAuthNameKey(name)]; auth != nil {
			if coreauth.ChatGPTWebLinkedSourceUID(auth) != "" {
				delete(fileData, "proxy_binding")
				if summary := authFileRuntimeSummaryForAuth(auth, dependencyGraph, runtimeSummaries); summary.proxyBinding != nil {
					fileData["proxy_binding"] = *summary.proxyBinding
				}
			}
			applyChatGPTWebDependencySummary(fileData, auth, dependencyGraph)
		}
	}
	writeLegacyAuthFilesResponse(c, files, authFilesPagedRequested(c))
}
