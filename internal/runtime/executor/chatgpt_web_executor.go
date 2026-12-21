package executor

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/imagetasks"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/proxyregion"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/sentinelcompat"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
	"golang.org/x/sync/singleflight"
)

type chatGPTWebAuthService interface {
	Login(context.Context, chatgptwebauth.LoginInput) (*chatgptwebauth.Credential, error)
	LoginAcquisitionTimeout(chatgptwebauth.LoginInput) time.Duration
	Refresh(context.Context, chatgptwebauth.Credential, string) (*chatgptwebauth.Credential, error)
	RefreshSession(context.Context, chatgptwebauth.Credential, string) (*chatgptwebauth.Credential, error)
}

type chatGPTWebLoginGate struct {
	signal chan struct{}
	refs   int
}

// ChatGPTWebLoginCoordinator serializes account login transactions across
// executor replacements owned by one service.
type ChatGPTWebLoginCoordinator struct {
	capacity *chatGPTWebReloginExecutionGate
	direct   chan struct{}
	mu       sync.Mutex
	gates    map[string]*chatGPTWebLoginGate
}

// NewChatGPTWebLoginCoordinator creates an account login coordinator.
func NewChatGPTWebLoginCoordinator() *ChatGPTWebLoginCoordinator {
	return &ChatGPTWebLoginCoordinator{gates: make(map[string]*chatGPTWebLoginGate)}
}

const (
	chatGPTWebBackgroundReloginConcurrency = config.DefaultChatGPTWebAutoReloginWorkers
	chatGPTWebBackgroundReloginLogInterval = 3
	chatGPTWebBackgroundReloginMaxBackoff  = 5 * time.Minute
)

// Standalone executors created without a service coordinator retain the
// fixed process limit. This channel is never resized by service settings.
var chatGPTWebBackgroundReloginSlots = make(chan struct{}, chatGPTWebBackgroundReloginConcurrency)

type chatGPTWebReloginQueueWorkerContextKey struct{}

var (
	errChatGPTWebReloginOwnershipChanged = errors.New("chatgpt web re-login ownership changed")
	errChatGPTWebReloginAcquisitionLimit = errors.New("chatgpt web re-login acquisition deadline exceeded")
)

// ChatGPTWebExecutor manages ChatGPT Web credential refresh and re-login.
// Request protocol support is added separately from the credential lifecycle.
type ChatGPTWebExecutor struct {
	imageResources            *helps.ImageResources
	imageTasksOnce            sync.Once
	imageTasks                *imagetasks.Registry
	cfg                       atomic.Pointer[config.Config]
	configUpdateMu            sync.Mutex
	manager                   *cliproxyauth.Manager
	authService               chatGPTWebAuthService
	runtimeBaseURL            string
	runtimeRand               io.Reader
	imageInitialWait          time.Duration
	imagePollInterval         time.Duration
	imageSettleWait           time.Duration
	imageMaxPolls             int
	searchPollInterval        time.Duration
	searchMaxPolls            int
	streamInitialWait         time.Duration
	streamHeartbeat           time.Duration
	accountInfoTimeout        time.Duration
	remoteImageFetcher        chatGPTWebRemoteImageFetchFunc
	now                       func() time.Time
	reloginBackoff            func(int) time.Duration
	reloginSlotAcquired       func()
	reloginSlots              chan struct{}
	refreshGroup              singleflight.Group
	refreshWG                 sync.WaitGroup
	reloginMu                 sync.Mutex
	reloginFlights            map[string]*chatGPTWebReloginFlight
	reloginWG                 sync.WaitGroup
	loginCoordinator          *ChatGPTWebLoginCoordinator
	loginWG                   sync.WaitGroup
	sentinelRuntime           helps.ChatGPTWebSentinelRuntime
	sentinelCompute           *chatgptwebauth.SentinelComputePool
	browserRegion             *chatgptwebauth.BrowserRegionResolver
	personaOutcomeMu          sync.Mutex
	personaOutcomes           map[string]chatgptwebauth.PersonaOutcomeSnapshot
	usageCache                *helps.ChatGPTWebUsageCache
	accountInfo               *chatGPTWebAccountInfoRuntime
	sentinelSDKFetcherFactory func(*chatgptwebauth.Client, *chatgptwebauth.Credential) chatgptwebauth.SentinelSDKFetcher
	backgroundMu              sync.Mutex
	backgroundQueue           *chatGPTWebReloginQueue
	reloginReconcilePending   bool
	reloginReconcileRequested bool
	reloginReconcileFull      bool
	lifecycleCtx              context.Context
	lifecycleCancel           context.CancelFunc
	closed                    bool
}

// NewChatGPTWebExecutor creates a lifecycle-aware ChatGPT Web executor.
func NewChatGPTWebExecutor(cfg *config.Config, manager *cliproxyauth.Manager) *ChatGPTWebExecutor {
	return NewChatGPTWebExecutorWithLoginCoordinator(cfg, manager, nil)
}

// NewChatGPTWebExecutorWithLoginCoordinator creates an executor that shares
// account login serialization with other executor generations.
func NewChatGPTWebExecutorWithLoginCoordinator(cfg *config.Config, manager *cliproxyauth.Manager, coordinator *ChatGPTWebLoginCoordinator) *ChatGPTWebExecutor {
	if coordinator == nil {
		coordinator = NewChatGPTWebLoginCoordinator()
		coordinator.direct = chatGPTWebBackgroundReloginSlots
	}
	coordinator.mu.Lock()
	if coordinator.direct == nil {
		coordinator.direct = make(chan struct{}, chatGPTWebBackgroundReloginConcurrency)
	}
	slots := coordinator.direct
	coordinator.mu.Unlock()
	lifecycleCtx, lifecycleCancel := context.WithCancel(context.Background())
	var regions *proxyregion.Service
	if manager != nil {
		regions = manager.IPRegions()
	}
	browserRegion := chatgptwebauth.NewSharedBrowserRegionResolver(lifecycleCtx, regions)
	executor := &ChatGPTWebExecutor{
		imageResources:     helps.NewImageResources(),
		manager:            manager,
		authService:        chatgptwebauth.NewService(chatgptwebauth.Options{ResolveBrowserRegion: browserRegion.ResolveContext}),
		browserRegion:      browserRegion,
		runtimeBaseURL:     "https://chatgpt.com",
		runtimeRand:        rand.Reader,
		imageInitialWait:   10 * time.Second,
		imagePollInterval:  10 * time.Second,
		imageSettleWait:    5 * time.Second,
		imageMaxPolls:      chatGPTWebImageMaxPollAttempts,
		searchPollInterval: 750 * time.Millisecond,
		searchMaxPolls:     chatGPTWebSearchMaxPollAttempts,
		streamInitialWait:  time.Second,
		streamHeartbeat:    15 * time.Second,
		accountInfoTimeout: chatgptwebauth.DefaultAcquisitionTimeout,
		now:                time.Now,
		reloginBackoff:     chatGPTWebBackgroundReloginBackoff,
		reloginSlots:       slots,
		reloginFlights:     make(map[string]*chatGPTWebReloginFlight),
		loginCoordinator:   coordinator,
		sentinelRuntime:    helps.NewChatGPTWebSentinelRuntime(chatGPTWebSentinelRuntimeConfig(cfg)),
		sentinelCompute:    chatgptwebauth.NewSentinelComputePool(),
		personaOutcomes:    make(map[string]chatgptwebauth.PersonaOutcomeSnapshot),
		usageCache:         helps.NewChatGPTWebUsageCache(),
		lifecycleCtx:       lifecycleCtx,
		lifecycleCancel:    lifecycleCancel,
	}
	reloginPolicy := config.ChatGPTWebConfig{}.ResolvedAutoRelogin()
	if cfg != nil {
		reloginPolicy = cfg.ChatGPTWeb.ResolvedAutoRelogin()
	}
	executor.backgroundQueue = newChatGPTWebReloginQueue(executor, lifecycleCtx, reloginPolicy.Workers, reloginPolicy.QueueSize)
	executor.UpdateConfig(cfg)
	executor.accountInfo = newChatGPTWebAccountInfoRuntime(executor, executor.configSnapshot())
	executor.accountInfo.start()
	return executor
}

// Close cancels provider-owned acquisition work and waits for background
// re-login workers to exit.
func (e *ChatGPTWebExecutor) Close() error {
	if e == nil {
		return nil
	}
	e.backgroundMu.Lock()
	if !e.closed {
		e.closed = true
		if e.lifecycleCancel != nil {
			e.lifecycleCancel()
		}
	}
	e.backgroundMu.Unlock()
	e.imageTaskRegistry().Close()
	if e.browserRegion != nil {
		e.browserRegion.Close()
	}
	if e.accountInfo != nil {
		e.accountInfo.close()
	}
	e.refreshWG.Wait()
	if e.backgroundQueue != nil {
		e.backgroundQueue.close()
	}
	e.reloginWG.Wait()
	e.loginWG.Wait()
	if e.sentinelRuntime != nil {
		e.sentinelRuntime.Close()
	}
	if e.sentinelCompute != nil {
		e.sentinelCompute.Close()
	}
	if e.usageCache != nil {
		e.usageCache.Close()
	}
	return nil
}

// CloseAuthInstanceExecutionSessions clears account-info work owned by a
// removed or replaced credential runtime.
func (e *ChatGPTWebExecutor) CloseAuthInstanceExecutionSessions(authID string, authInstanceID string, reason string) {
	if e == nil {
		return
	}
	removeBackground := false
	switch strings.TrimSpace(reason) {
	case "auth_runtime_replaced", "auth_refreshed", "auth_delete_rolled_back":
		authInstanceID = strings.TrimSpace(authInstanceID)
		if authInstanceID == "" {
			return
		}
		removeBackground = true
	case "auth_removed", "auth_delete_uncertain", "auth_retired", "auth_reloaded",
		"auth_replaced", "auth_identity_changed", "auth_lifecycle_unavailable":
		removeBackground = true
	}
	if removeBackground && e.backgroundQueue != nil {
		e.backgroundQueue.removeAuthInstance(authID, authInstanceID)
	}
	if e.accountInfo == nil {
		return
	}
	switch strings.TrimSpace(reason) {
	case "auth_runtime_replaced", "auth_refreshed", "auth_delete_rolled_back",
		"auth_removed", "auth_delete_uncertain", "auth_retired", "auth_reloaded",
		"auth_replaced", "auth_identity_changed", "auth_lifecycle_unavailable":
		e.accountInfo.removeAuthInstance(authID, authInstanceID)
	}
}

// Identifier returns the provider identifier.
func (e *ChatGPTWebExecutor) Identifier() string { return chatgptwebauth.Provider }

// BrowserRegionPreview never allocates a proxy binding. Only explicit refresh
// requests enqueue provider-owned metadata work after a route is available.
func (e *ChatGPTWebExecutor) BrowserRegionPreview(auth *cliproxyauth.Auth, refresh bool) (chatgptwebauth.BrowserRegionSnapshot, string) {
	if e == nil || e.browserRegion == nil {
		return chatgptwebauth.BrowserRegionSnapshot{}, "unavailable"
	}
	if auth == nil || auth.Provider != chatgptwebauth.Provider {
		return chatgptwebauth.BrowserRegionSnapshot{}, "invalid_provider"
	}
	credential, err := chatgptwebauth.ParseCredential(auth.Metadata)
	if err != nil {
		return chatgptwebauth.BrowserRegionSnapshot{}, "credential_invalid"
	}
	chatgptwebauth.ResolveCredentialPersona(credential, auth.ID)
	routed := auth.Clone()
	if e.manager != nil {
		preview, errPreview := e.manager.PreviewProxyAuth(auth)
		if errPreview != nil || preview.Pending {
			s := e.browserRegion.Preview("unresolved:"+auth.ID, credential.Persona)
			s.Reason = "route_unresolved"
			return s, "route_unresolved"
		}
		routed.ProxyURL = preview.URL
		routed.RuntimeProxyURL = ""
		routed.RuntimeProxyBindingID = preview.BindingID
	}
	route := e.proxyURLForTarget(routed, e.chatGPTWebBaseURL())
	code := ""
	if refresh {
		code = e.browserRegion.Shared().Refresh(proxyregion.Route{ProxyURL: route, BindingID: routed.EffectiveProxyBindingID(), OwnerID: auth.ID, Scope: proxyregion.ScopeForTarget(e.chatGPTWebBaseURL())})
	}
	policy, errPolicy := e.browserRegionPolicy(auth)
	if errPolicy != nil {
		return chatgptwebauth.BrowserRegionSnapshot{}, "credential_invalid"
	}
	s := e.browserRegion.Apply(proxyregion.Route{ProxyURL: route, BindingID: routed.EffectiveProxyBindingID(), OwnerID: auth.ID, Scope: proxyregion.ScopeForTarget(e.chatGPTWebBaseURL())}, credential.Persona, &policy, false)
	return s, code
}

// UpdateConfig replaces the immutable runtime configuration snapshot without
// interrupting in-flight login or request operations.
func (e *ChatGPTWebExecutor) UpdateConfig(cfg *config.Config) {
	if e == nil {
		return
	}
	e.configUpdateMu.Lock()
	defer e.configUpdateMu.Unlock()
	if cfg == nil {
		e.cfg.Store(nil)
		if e.browserRegion != nil {
			e.browserRegion.UpdateConfig(config.ChatGPTWebConfig{})
		}
		e.configureImageAdmissions(config.ChatGPTWebImageConfig{}.Resolved())
		if e.backgroundQueue != nil {
			policy := config.ChatGPTWebConfig{}.ResolvedAutoRelogin()
			e.backgroundQueue.setConfig(false, policy.Workers, policy.QueueSize)
		}
		if e.sentinelRuntime != nil {
			e.sentinelRuntime.UpdateConfig(chatgptwebauth.SentinelRuntimeConfig{})
		}
		if e.sentinelCompute != nil {
			_ = e.sentinelCompute.UpdateConfig("local", config.ChatGPTWebSentinelConfig{}.Remote, chatgptwebauth.SentinelRuntimeConfig{})
		}
		if e.accountInfo != nil {
			e.accountInfo.updateConfig(nil)
		}
		return
	}
	snapshot, errClone := cloneChatGPTWebExecutorConfig(cfg)
	if errClone != nil {
		log.WithError(errClone).Error("chatgpt web executor: retain previous configuration after snapshot failure")
		return
	}
	if errValidate := snapshot.Images.ChatGPTWeb.Validate(); errValidate != nil {
		log.WithError(errValidate).Error("chatgpt web executor: retain previous configuration after image policy validation failure")
		return
	}
	policy, errPolicy := sentinelcompat.Compile(snapshot.ChatGPTWeb.Sentinel.GoVMCompatibility)
	if errPolicy != nil {
		log.WithError(errPolicy).Error("chatgpt web executor: retain previous configuration after Sentinel policy validation failure")
		return
	}
	if err := snapshot.ChatGPTWeb.Sentinel.Validate(); err != nil {
		log.WithError(err).Error("chatgpt web executor: retain previous Sentinel configuration")
		return
	}
	snapshot.ChatGPTWeb.Sentinel.GoVMPolicy = policy
	if err := snapshot.ChatGPTWeb.BrowserRegion.Validate(); err != nil {
		log.WithError(err).Error("chatgpt web executor: retain previous browser region configuration")
		return
	}
	e.cfg.Store(snapshot)
	if e.browserRegion != nil {
		e.browserRegion.UpdateConfig(snapshot.ChatGPTWeb)
	}
	e.configureImageAdmissions(snapshot.Images.ChatGPTWeb.Resolved())
	if e.backgroundQueue != nil {
		policy := snapshot.ChatGPTWeb.ResolvedAutoRelogin()
		e.backgroundQueue.setConfig(snapshot.ChatGPTWeb.AutoRelogin, policy.Workers, policy.QueueSize)
		// Constructor initialization runs before account-info and service hooks are
		// ready. Startup reconciliation is scheduled explicitly after bootstrap;
		// subsequent hot updates can reconcile immediately.
		if snapshot.ChatGPTWeb.AutoRelogin && e.accountInfo != nil {
			e.scheduleBackgroundReloginReconcile(false)
		}
	}
	if e.usageCache != nil {
		usageCache := snapshot.ChatGPTWeb.UsageCache.Resolved()
		retention := time.Duration(usageCache.OrphanRetentionMinutes) * time.Minute
		if errPrepare := e.usageCache.Prepare(usageCache.Path, retention); errPrepare != nil {
			log.WithError(errPrepare).Warn("chatgpt web executor: usage cache orphan cleanup failed")
		}
	}
	if e.sentinelRuntime != nil {
		e.sentinelRuntime.UpdateConfig(chatGPTWebSentinelRuntimeConfig(snapshot))
	}
	if e.sentinelCompute != nil {
		if err := e.sentinelCompute.UpdateConfig(snapshot.ChatGPTWeb.Sentinel.Mode, snapshot.ChatGPTWeb.Sentinel.Remote, chatGPTWebSentinelRuntimeConfig(snapshot)); err != nil {
			log.WithError(err).Error("chatgpt web executor: retain previous Sentinel compute configuration")
		}
	}
	if e.accountInfo != nil {
		e.accountInfo.updateConfig(snapshot)
		e.accountInfo.restoreImportAccountInfoIntents()
	}
}

func (e *ChatGPTWebExecutor) ImageResources() *helps.ImageResources {
	if e != nil && e.imageResources != nil {
		return e.imageResources
	}
	return helps.DefaultImageResources()
}

func (e *ChatGPTWebExecutor) configureImageAdmissions(resolved config.ResolvedChatGPTWebImageConfig) {
	capacityBytes, errCapacity := config.ChatGPTWebImageMegabytesToBytes(resolved.MemoryCapacityMegabytes)
	if errCapacity != nil {
		log.WithError(errCapacity).Error("chatgpt web executor: retain previous image memory capacity")
		return
	}
	resources := e.ImageResources()
	resources.Memory.Resize(capacityBytes)
	resources.Admissions.Configure(
		resolved.MaxInFlight,
		resolved.AdmissionQueueSize,
		resolved.MaxFinalizers,
	)
	resources.Admissions.ConfigureRuntime(
		resolved.MaxInFlight,
		resolved.PollConcurrency,
		resolved.MemoryFinalizerConcurrency,
	)
	resources.Admissions.ConfigurePollBreaker(
		resolved.PollStallBreakerEnabled,
		time.Duration(resolved.PollStallSeconds)*time.Second,
	)
}

func chatGPTWebSentinelRuntimeConfig(cfg *config.Config) chatgptwebauth.SentinelRuntimeConfig {
	if cfg == nil {
		return chatgptwebauth.SentinelRuntimeConfig{}
	}
	resolved := cfg.ChatGPTWeb.Sentinel.Resolved()
	return chatgptwebauth.SentinelRuntimeConfig{
		Compatibility: cfg.ChatGPTWeb.Sentinel.GoVMPolicy,
		Enabled:       resolved.SDKRuntimeEnabled,
		Workers:       resolved.SDKWorkers,
		QueueSize:     resolved.SDKQueueSize,
		CacheVersions: resolved.SDKCacheVersions,
	}
}

// SentinelComputeSnapshot reports remote computation separately from local SDK counters.
func (e *ChatGPTWebExecutor) SentinelComputeSnapshot() []chatgptwebauth.SentinelComputeNodeSnapshot {
	if e == nil {
		return nil
	}
	return e.sentinelCompute.Snapshot()
}

// SentinelSnapshot returns the currently applied SDK runtime state.
func (e *ChatGPTWebExecutor) SentinelSnapshot() chatgptwebauth.SentinelRuntimeSnapshot {
	if e == nil {
		return chatgptwebauth.SentinelRuntimeSnapshot{}
	}
	snapshot := chatgptwebauth.SentinelRuntimeSnapshot{}
	if e.sentinelRuntime != nil {
		snapshot = e.sentinelRuntime.Snapshot()
	}
	e.personaOutcomeMu.Lock()
	if len(e.personaOutcomes) > 0 {
		snapshot.PersonaOutcomes = make([]chatgptwebauth.PersonaOutcomeSnapshot, 0, len(e.personaOutcomes))
		for _, outcome := range e.personaOutcomes {
			snapshot.PersonaOutcomes = append(snapshot.PersonaOutcomes, outcome)
		}
	}
	e.personaOutcomeMu.Unlock()
	sort.Slice(snapshot.PersonaOutcomes, func(i, j int) bool {
		if snapshot.PersonaOutcomes[i].CatalogID != snapshot.PersonaOutcomes[j].CatalogID {
			return snapshot.PersonaOutcomes[i].CatalogID < snapshot.PersonaOutcomes[j].CatalogID
		}
		return snapshot.PersonaOutcomes[i].BrowserEnvironmentID < snapshot.PersonaOutcomes[j].BrowserEnvironmentID
	})
	return snapshot
}

func (e *ChatGPTWebExecutor) recordPersonaOutcome(auth *cliproxyauth.Auth, persona chatgptwebauth.Persona, err error) {
	if e == nil || auth == nil {
		return
	}
	var browserEnvironment chatgptwebauth.BrowserEnvironmentIdentity
	credential, errCredential := chatgptwebauth.ParseCredential(auth.Metadata)
	if errCredential == nil && credential != nil {
		if strings.TrimSpace(persona.CatalogID) == "" {
			persona = chatgptwebauth.ResolveCredentialPersona(credential, auth.ID)
		} else {
			credential.Persona = persona
		}
		browserEnvironment = chatgptwebauth.ResolveCredentialBrowserEnvironment(credential, auth.ID)
	}
	if strings.TrimSpace(persona.CatalogID) == "" {
		return
	}
	if strings.TrimSpace(browserEnvironment.CatalogID) == "" {
		fallbackCredential := &chatgptwebauth.Credential{Persona: persona}
		browserEnvironment = chatgptwebauth.ResolveCredentialBrowserEnvironment(fallbackCredential, auth.ID)
	}
	if strings.TrimSpace(browserEnvironment.CatalogID) == "" {
		return
	}
	key := persona.CatalogVersion + "\x00" + persona.CatalogID + "\x00" + browserEnvironment.CatalogID
	e.personaOutcomeMu.Lock()
	if e.personaOutcomes == nil {
		e.personaOutcomes = make(map[string]chatgptwebauth.PersonaOutcomeSnapshot)
	}
	outcome := e.personaOutcomes[key]
	if outcome.CatalogID == "" {
		outcome = chatgptwebauth.PersonaOutcomeSnapshot{
			CatalogVersion:       persona.CatalogVersion,
			CatalogID:            persona.CatalogID,
			TransportPersonaID:   persona.CatalogID,
			BrowserEnvironmentID: browserEnvironment.CatalogID,
			TLSProfile:           persona.Profile,
			UAMajor:              chatGPTWebUserAgentMajor(persona.UserAgent),
			Platform:             persona.Platform,
		}
	}
	switch {
	case err == nil:
		outcome.Success200++
	default:
		status, cloudflare, sentinel := chatGPTWebPersonaOutcomeError(err)
		switch {
		case status == http.StatusForbidden && cloudflare:
			outcome.Cloudflare403++
		case sentinel:
			outcome.SentinelReject++
		case status == http.StatusForbidden:
			outcome.Forbidden403++
		case status >= http.StatusBadRequest:
			outcome.HTTPError++
		default:
			outcome.Other++
		}
	}
	e.personaOutcomes[key] = outcome
	e.personaOutcomeMu.Unlock()
}

func chatGPTWebPersonaOutcomeError(err error) (int, bool, bool) {
	if err == nil {
		return 0, false, false
	}
	type diagnosticProvider interface {
		AuthErrorDiagnostic() *cliproxyauth.ErrorDiagnostic
	}
	var provider diagnosticProvider
	cloudflare := false
	sentinel := false
	if errors.As(err, &provider) && provider != nil {
		if diagnostic := provider.AuthErrorDiagnostic(); diagnostic != nil {
			cloudflare = diagnostic.Cloudflare
			stage := strings.ToLower(strings.TrimSpace(diagnostic.Stage))
			code := strings.ToLower(strings.TrimSpace(diagnostic.Code))
			sentinel = strings.HasPrefix(stage, "sentinel_") || strings.HasPrefix(code, "sentinel_") ||
				code == "invalid_proof_token" || code == "chat_requirements" || code == "chat_requirements_failed"
			if diagnostic.HTTPStatus != 0 {
				return diagnostic.HTTPStatus, cloudflare, sentinel
			}
		}
	}
	type statusCoder interface {
		StatusCode() int
	}
	var status statusCoder
	if errors.As(err, &status) && status != nil {
		return status.StatusCode(), cloudflare, sentinel
	}
	return 0, cloudflare, sentinel
}

// ImageUsagePolicySnapshot freezes accounting settings independently of the SDK configuration.
func (e *ChatGPTWebExecutor) ImageUsagePolicySnapshot() (string, map[string]string, string) {
	policy := config.ChatGPTWebImageUsageConfig{}
	if cfg := e.configSnapshot(); cfg != nil {
		policy = cfg.ChatGPTWeb.ImageUsage
	}
	return policy.ResolvedEstimationProfile(), policy.ResolvedModelProfiles(), policy.ResolvedAutoOutputQuality()
}

// UsageCacheSnapshot returns active storage and cumulative accounting outcomes.
func (e *ChatGPTWebExecutor) UsageCacheSnapshot() helps.ChatGPTWebUsageCacheSnapshot {
	if e == nil || e.usageCache == nil {
		return helps.ChatGPTWebUsageCacheSnapshot{}
	}
	return e.usageCache.Snapshot()
}

// chatGPTWebTLSOptions preserves a flow snapshot across configuration updates.
func (e *ChatGPTWebExecutor) chatGPTWebTLSOptions(ctx context.Context) chatgptwebauth.TLSOptions {
	cfg := e.configSnapshot()
	enabled := true
	if cfg != nil {
		enabled = cfg.ChatGPTWeb.TrustAnchorsEnabled()
	}
	return chatgptwebauth.TLSOptionsFromContext(ctx, chatgptwebauth.TLSOptions{TrustAnchorsEnabled: enabled})
}

func (e *ChatGPTWebExecutor) configSnapshot() *config.Config {
	if e == nil {
		return nil
	}
	return e.cfg.Load()
}

func cloneChatGPTWebExecutorConfig(cfg *config.Config) (*config.Config, error) {
	data, errMarshal := json.Marshal(cfg)
	if errMarshal != nil {
		return nil, fmt.Errorf("marshal configuration snapshot: %w", errMarshal)
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var snapshot config.Config
	if errDecode := decoder.Decode(&snapshot); errDecode != nil {
		return nil, fmt.Errorf("decode configuration snapshot: %w", errDecode)
	}
	restoreChatGPTWebRawPayloadBytes(snapshot.Payload.DefaultRaw, cfg.Payload.DefaultRaw)
	restoreChatGPTWebRawPayloadBytes(snapshot.Payload.OverrideRaw, cfg.Payload.OverrideRaw)
	return &snapshot, nil
}

func restoreChatGPTWebRawPayloadBytes(snapshot, source []config.PayloadRule) {
	for ruleIndex := range source {
		if ruleIndex >= len(snapshot) || snapshot[ruleIndex].Params == nil {
			continue
		}
		for key, value := range source[ruleIndex].Params {
			switch typed := value.(type) {
			case json.RawMessage:
				snapshot[ruleIndex].Params[key] = append(json.RawMessage(nil), typed...)
			case []byte:
				snapshot[ruleIndex].Params[key] = append([]byte(nil), typed...)
			}
		}
	}
}
