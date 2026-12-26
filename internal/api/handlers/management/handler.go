// Package management provides the management API handlers and middleware
// for configuring the server and managing auth files.
package management

import (
	"context"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/managementasset"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/proxypool"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/sentinelservice"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

type managementContextMutex struct {
	once      sync.Once
	semaphore chan struct{}
}

func (lock *managementContextMutex) lock(ctx context.Context) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	lock.once.Do(func() {
		lock.semaphore = make(chan struct{}, 1)
		lock.semaphore <- struct{}{}
	})
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-lock.semaphore:
	}
	if errContext := ctx.Err(); errContext != nil {
		lock.semaphore <- struct{}{}
		return nil, errContext
	}
	var unlockOnce sync.Once
	return func() {
		unlockOnce.Do(func() { lock.semaphore <- struct{}{} })
	}, nil
}

// attemptCleanupInterval controls how often stale IP entries are purged
const attemptCleanupInterval = 1 * time.Hour

// attemptMaxIdleTime controls how long an IP can be idle before cleanup
const attemptMaxIdleTime = 2 * time.Hour

const managementResponseFieldsKey = "management_response_fields"

// Handler aggregates config reference, persistence path and helpers.
type Handler struct {
	logs                  logResources
	isolated              bool
	tasks                 managementTasks
	captures              requestcapture.Store
	startupCommercialMode *bool
	serverIdentityOnce    sync.Once
	serverIdentity        serverIdentity
	credentialState       atomic.Pointer[credentialResources]
	sentinelSolver        *sentinelservice.Service
	sentinelOnly          bool
	settings              configurationStore
	panel                 managementasset.Updater
	mu                    sync.Mutex
	oauth                 oauthSessionStore
	access                managementAccess
	authManager           *coreauth.Manager
	usage                 usageManagement
	tokenStore            coreauth.Store
	hooks                 credentialHookStore
	proxyPoolManager      *proxypool.Manager
	runtimeConfigApplier  configApplier
	clientConfigUpdater   func(*config.Config) error
	agentIdentityBaseURL  string
	lifetime              managementLifetime
	cleanupStopOnce       sync.Once
}

// ConfigMutationMiddleware serializes management writes that replace runtime
// configuration. Operational mutations such as auth imports, deletes and
// refresh tasks intentionally remain outside this transaction.
func (h *Handler) ConfigMutationMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		if h == nil || !isManagementConfigMutation(c.Request.Method, c.FullPath()) {
			c.Next()
			return
		}
		unlock, ok := h.beginConfigWrite(c)
		if !ok {
			return
		}
		defer unlock()
		c.Next()
	}
}

func isManagementConfigMutation(method, fullPath string) bool {
	const marker = "/v0/management"
	if index := strings.Index(fullPath, marker); index >= 0 {
		fullPath = fullPath[index+len(marker):]
	}
	switch method {
	case http.MethodPut, http.MethodPatch:
		switch fullPath {
		case "/auth-files/codex/plan-type-refresh", "/auth-files/status", "/auth-files/fields", "/auth-files/content":
			return false
		default:
			return true
		}
	case http.MethodPost:
		return fullPath == "/proxy-pools" || fullPath == "/provider-credentials"
	case http.MethodDelete:
		if fullPath == "/usage/prices" || strings.HasPrefix(fullPath, "/usage/prices/") {
			return true
		}
		switch fullPath {
		case "/proxy-url", "/api-keys", "/api-key-groups", "/gemini-api-key",
			"/interactions-api-key", "/claude-api-key", "/codex-api-key",
			"/openai-compatibility", "/vertex-api-key", "/oauth-excluded-models",
			"/oauth-model-alias", "/oauth-request-scoped-errors", "/xai-api-key":
			return true
		}
		return strings.HasPrefix(fullPath, "/proxy-pools/") || strings.HasPrefix(fullPath, "/provider-credentials/")
	default:
		return false
	}
}

func (h *Handler) activeCommercialMode() bool {
	if h == nil {
		return false
	}
	if h.startupCommercialMode != nil {
		return *h.startupCommercialMode
	}
	cfg := h.currentConfig()
	return cfg != nil && cfg.CommercialMode
}

// NewHandler creates a new management handler instance.
func NewHandler(cfg *config.Config, configFilePath string, manager *coreauth.Manager) *Handler {
	return newHandler(cfg, configFilePath, manager, managementBindings{
		secret: strings.TrimSpace(os.Getenv("MANAGEMENT_PASSWORD")),
		store:  sdkAuth.ServiceTokenStore(""),
		logs:   logging.GlobalLiveLogBroker(),
	})
}

// NewLoginHandler supports embedded token requesters. No IP tracking,
// diagnostic subscriptions or console maintenance workers are required.
func NewLoginHandler(cfg *config.Config, manager *coreauth.Manager) *Handler {
	h := &Handler{
		settings:    configurationStore{draft: cfg},
		tasks:       managementTasks{disabled: true},
		authManager: manager,
		tokenStore:  sdkAuth.ServiceTokenStore(""),
	}
	if err := h.publishConfigSnapshot(cfg); err != nil {
		log.WithError(err).Error("failed to initialize login configuration snapshot")
	}
	return h
}

// NewIsolatedHandler binds management to a single service. Environment
// credentials, process catalog changes and process logs belong to its host.
func NewIsolatedHandler(cfg *config.Config, path string, manager *coreauth.Manager, broker *logging.LiveLogBroker) *Handler {
	return newHandler(cfg, path, manager, managementBindings{store: sdkAuth.NewFileTokenStore(), logs: broker, isolated: true})
}

type managementBindings struct {
	secret   string
	store    coreauth.Store
	logs     *logging.LiveLogBroker
	isolated bool
}

func newHandler(cfg *config.Config, configFilePath string, manager *coreauth.Manager, bindings managementBindings) *Handler {
	envSecret := bindings.secret
	bootCommercial := cfg != nil && cfg.CommercialMode
	h := &Handler{
		startupCommercialMode: &bootCommercial,
		settings:              configurationStore{draft: cfg, path: configFilePath},
		access:                managementAccess{failed: make(map[string]*attemptInfo), allowRemoteOverride: envSecret != "", envSecret: envSecret},
		authManager:           manager,
		usage:                 usageManagement{stats: usage.GetRequestStatistics()},
		tokenStore:            bindings.store,
		isolated:              bindings.isolated,
	}
	h.logs.liveLogs = bindings.logs
	tasks := h.tasks.ready()
	if cfg != nil {
		tasks.mutations.updateWorkerLimit(cfg.ChatGPTWeb.Import.Resolved().Workers)
	}
	if errJournal := tasks.logins.configureManualReloginJournal(
		chatGPTWebManualReloginJournalPath(configFilePath),
	); errJournal != nil {
		log.WithError(errJournal).Warn("failed to initialize manual ChatGPT Web re-login operation journal")
	}
	if errSnapshot := h.publishConfigSnapshot(cfg); errSnapshot != nil {
		log.WithError(errSnapshot).Error("failed to initialize management configuration snapshot")
	}
	h.panel.Configure(configFilePath, cfg)
	h.startAttemptCleanup()
	return h
}

// currentConfig returns the immutable configuration published for concurrent
// request readers. Callers must not mutate the returned value.
func (h *Handler) currentConfig() *config.Config {
	if h == nil {
		return nil
	}
	if snapshot := h.settings.published.Load(); snapshot != nil {
		return snapshot
	}
	// A few embedders construct Handler values directly. Lazily publish their
	// initial mutable configuration so those readers receive the same immutable
	// snapshot as handlers created through NewHandler.
	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	if snapshot := h.settings.published.Load(); snapshot != nil {
		return snapshot
	}
	snapshot, errClone := config.Clone(h.settings.draft)
	if errClone != nil {
		log.WithError(errClone).Error("failed to create management configuration snapshot")
		return nil
	}
	h.settings.bindConfigSource(snapshot)
	h.publishRuntimeSnapshot(snapshot)
	return snapshot
}

// publishConfigSnapshot clones the mutable management configuration before
// making it visible to concurrent request readers.
func (h *Handler) publishConfigSnapshot(cfg *config.Config) error {
	if h == nil {
		return nil
	}
	snapshot, errClone := config.Clone(cfg)
	if errClone != nil {
		return errClone
	}
	h.settings.bindConfigSource(snapshot)
	h.publishRuntimeSnapshot(snapshot)
	return nil
}

// startAttemptCleanup launches a background goroutine that periodically
// removes stale IP entries from failedAttempts to prevent memory leaks.
func (h *Handler) startAttemptCleanup() {
	ctx, ok := h.lifetime.begin()
	if !ok {
		return
	}
	go func() {
		defer h.lifetime.workers.Done()
		ticker := time.NewTicker(attemptCleanupInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				h.access.purgeStaleAttempts(time.Now())
				h.tasks.prune()
			case <-ctx.Done():
				return
			}
		}
	}()
}

// NewHandler creates a new management handler instance.
func NewHandlerWithoutConfigFilePath(cfg *config.Config, manager *coreauth.Manager) *Handler {
	return NewHandler(cfg, "", manager)
}

// SetConfig updates the in-memory config reference when the server hot-reloads.
func (h *Handler) SetConfig(cfg *config.Config) error {
	if h == nil {
		return nil
	}
	if h.isolated {
		if err := cfg.ValidateServiceUpdate(true); err != nil {
			return err
		}
	}
	h.settings.reload.Lock()
	defer h.settings.reload.Unlock()
	snapshot, errClone := config.Clone(cfg)
	if errClone != nil {
		return errClone
	}
	h.settings.bindConfigSource(snapshot)
	published, errPublished := config.Clone(snapshot)
	if errPublished != nil {
		return errPublished
	}
	h.mu.Lock()
	proxyPoolManager := h.proxyPoolManager
	h.mu.Unlock()
	mutationTasks := h.tasks.ready().mutations
	workers := config.DefaultChatGPTWebImportWorkers
	if snapshot != nil {
		workers = snapshot.ChatGPTWeb.Import.Resolved().Workers
	}
	if proxyPoolManager != nil {
		if errProxyConfig := proxyPoolManager.UpdateConfig(snapshot); errProxyConfig != nil {
			return errProxyConfig
		}
	}
	h.settings.mu.Lock()
	h.settings.draft = snapshot
	h.publishRuntimeSnapshot(published)
	h.settings.mu.Unlock()
	mutationTasks.updateWorkerLimit(workers)
	return nil
}

// SetRuntimeConfigApplier registers the service-owned runtime configuration
// transaction. The callback is always invoked without the handler mutex held.
func (h *Handler) SetRuntimeConfigApplier(apply func(context.Context, *config.Config) (config.RuntimeApplyResult, error)) {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.clientConfigUpdater = nil
	h.runtimeConfigApplier = apply
	h.mu.Unlock()
}

// SetAuthManager updates the auth manager reference used by management endpoints.
func (h *Handler) SetAuthManager(manager *coreauth.Manager) {
	if h == nil {
		return
	}
	h.mu.Lock()
	if h.authManager != manager {
		h.authManager = manager
		h.usage.rebindDirectory()
		h.credentialResources().resetDirectory()
		h.oauth.cancelPending(false)
	}
	h.mu.Unlock()
}

// SetProxyPoolManager updates the structured proxy runtime used by management endpoints.
func (h *Handler) SetProxyPoolManager(manager *proxypool.Manager) {
	if h == nil {
		return
	}
	// Serialize installations with SetConfig. Validate and prepare the pool
	// outside the handler lock, then switch bindings in one publication.
	h.settings.reload.Lock()
	defer h.settings.reload.Unlock()
	if manager != nil {
		if err := manager.UpdateConfig(h.currentConfig()); err != nil {
			log.WithError(err).Error("failed to initialize proxy pool runtime configuration")
			return
		}
	}
	h.mu.Lock()
	if h.proxyPoolManager != manager {
		h.credentialResources().retireBinding()
		h.proxyPoolManager = manager
	}
	h.mu.Unlock()
}

// SetLocalPassword configures the runtime-local password accepted for localhost requests.
func (h *Handler) SetLocalPassword(password string) {
	if h == nil {
		return
	}
	h.access.setLocal(password)
}
