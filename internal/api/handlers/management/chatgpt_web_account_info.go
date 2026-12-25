package management

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

const (
	chatGPTWebAccountInfoMaxRequestBytes = 1 << 20
)

type chatGPTWebAccountInfoController interface {
	AccountInfoSnapshot() chatgptwebauth.AccountInfoRuntimeSnapshot
	AccountInfoDiagnosticsSnapshot() chatgptwebauth.AccountInfoDiagnosticsSnapshot
	ClearAccountInfoDiagnostics() chatgptwebauth.AccountInfoDiagnosticsSnapshot
	AccountInfoAuthState(string) chatgptwebauth.AccountInfoAuthRuntimeState
	UpdateConfig(*config.Config)
}

type chatGPTWebAccountInfoRawQuotaController interface {
	AccountInfoRawQuotaResponsesSnapshot() chatgptwebauth.AccountInfoRawQuotaResponsesSnapshot
	ClearAccountInfoRawQuotaResponses() chatgptwebauth.AccountInfoRawQuotaResponsesSnapshot
}

type chatGPTWebAccountInfoRecoveryStateController interface {
	AccountInfoRecoveryStates() map[string]string
}

type chatGPTWebAccountInfoResponse struct {
	SupportsCredentialRevisions bool                                       `json:"supports_credential_revisions"`
	Config                      config.ResolvedChatGPTWebAccountInfoConfig `json:"config"`
	Runtime                     chatgptwebauth.AccountInfoRuntimeSnapshot  `json:"runtime"`
	RefreshPersistence          coreauth.RefreshPersistenceMetricsSnapshot `json:"refresh_persistence"`
}

type chatGPTWebAccountInfoConfigRequest struct {
	AutoRefreshEnabled      json.RawMessage `json:"auto-refresh-enabled"`
	DiagnosticsEnabled      json.RawMessage `json:"diagnostics-enabled"`
	RawQuotaResponseEnabled json.RawMessage `json:"raw-quota-response-enabled"`
	RefreshWorkers          json.RawMessage `json:"refresh-workers"`
	RefreshQueueSize        json.RawMessage `json:"refresh-queue-size"`
	RefreshTTLMinutes       json.RawMessage `json:"refresh-ttl-minutes"`
	PeriodicRefreshMinutes  json.RawMessage `json:"periodic-refresh-minutes"`
	RecoveryJitterSeconds   json.RawMessage `json:"recovery-jitter-seconds"`
	MaxRetries              json.RawMessage `json:"max-retries"`
}

type chatGPTWebAccountInfoRefreshRequest struct {
	Revisions credentialRevisions `json:"credential_revisions,omitzero"`
	Names     []string            `json:"names"`
	Force     bool                `json:"force"`
}

// GetChatGPTWebAccountInfo returns the effective refresh configuration and runtime state.
func (h *Handler) GetChatGPTWebAccountInfo(c *gin.Context) {
	if h == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	view := h.credentialView()
	cfg := view.config
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	resolved := cfg.ChatGPTWeb.AccountInfo.Resolved()
	manager := view.manager
	var snapshot chatgptwebauth.AccountInfoRuntimeSnapshot
	if controller, ok := chatGPTWebAccountInfoControllerForManager(manager); ok {
		snapshot = controller.AccountInfoSnapshot()
	}
	if snapshot.FailureCounts == nil {
		snapshot.FailureCounts = make(map[string]uint64)
	}
	if snapshot.RecoveryStateCounts == nil {
		snapshot.RecoveryStateCounts = make(map[string]int)
	}
	if snapshot.MaxAutomaticAttempts < 1 {
		snapshot.MaxAutomaticAttempts = min(
			resolved.MaxRetries,
			chatgptwebauth.AccountInfoRecoveryMaxAutomaticRetryCount,
		) + 1
	}
	var persistence coreauth.RefreshPersistenceMetricsSnapshot
	if manager != nil {
		persistence = manager.RefreshPersistenceMetrics()
	}
	c.JSON(http.StatusOK, chatGPTWebAccountInfoResponse{
		SupportsCredentialRevisions: true,
		Config:                      resolved,
		Runtime:                     snapshot,
		RefreshPersistence:          persistence,
	})
}

// PutChatGPTWebAccountInfo replaces all account profile refresh settings.
func (h *Handler) PutChatGPTWebAccountInfo(c *gin.Context) {
	h.updateChatGPTWebAccountInfo(c, true)
}

// PatchChatGPTWebAccountInfo updates supplied account profile refresh settings.
func (h *Handler) PatchChatGPTWebAccountInfo(c *gin.Context) {
	h.updateChatGPTWebAccountInfo(c, false)
}

// GetChatGPTWebAccountInfoDiagnostics returns the bounded in-memory failures.
func (h *Handler) GetChatGPTWebAccountInfoDiagnostics(c *gin.Context) {
	h.accountDiagnostics(c, false)
}

// ClearChatGPTWebAccountInfoDiagnostics removes all in-memory failures.
func (h *Handler) ClearChatGPTWebAccountInfoDiagnostics(c *gin.Context) {
	h.accountDiagnostics(c, true)
}

// GetChatGPTWebAccountInfoRawQuotaResponses returns bounded in-memory conversation/init bodies.
func (h *Handler) GetChatGPTWebAccountInfoRawQuotaResponses(c *gin.Context) {
	h.accountQuotaResponses(c, false)
}

// ClearChatGPTWebAccountInfoRawQuotaResponses removes captured conversation/init bodies.
func (h *Handler) ClearChatGPTWebAccountInfoRawQuotaResponses(c *gin.Context) {
	h.accountQuotaResponses(c, true)
}

func (h *Handler) updateChatGPTWebAccountInfo(c *gin.Context, replace bool) {
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, chatGPTWebAccountInfoMaxRequestBytes)
	request, errRequest := decodeChatGPTWebAccountInfoConfigRequest(c)
	if errRequest != nil {
		c.JSON(chatGPTWebAccountInfoRequestErrorStatus(errRequest), gin.H{"error": errRequest.Error()})
		return
	}
	if replace && !request.complete() {
		c.JSON(http.StatusBadRequest, gin.H{"error": "all account-info fields are required"})
		return
	}
	if h == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	h.changeSetting(c, func(draft *config.Config) bool {
		previous := draft.ChatGPTWeb.AccountInfo
		candidate := previous
		if replace {
			candidate = config.ChatGPTWebAccountInfoConfig{}
		}
		if errApply := request.apply(&candidate); errApply != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": errApply.Error()})
			return false
		}
		if errValidate := candidate.Validate(); errValidate != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": errValidate.Error()})
			return false
		}
		draft.ChatGPTWeb.AccountInfo = candidate
		return true
	})
}

// StartChatGPTWebAccountInfoRefreshTask queues bounded profile and quota refreshes.
func (h *Handler) StartChatGPTWebAccountInfoRefreshTask(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	if h == nil {
		c.JSON(http.StatusServiceUnavailable, taskRequestError("account_info_unavailable", "chatgpt web account info is unavailable"))
		return
	}
	op := h.credentialTaskOperation()
	tasks := accountInfoTasksFor(op.owner.manager, op.lifetime, op.storeRevision)
	if tasks == nil || h.lifetime.stopping() {
		c.JSON(http.StatusServiceUnavailable, taskRequestError("account_info_unavailable", "chatgpt web account info is unavailable"))
		return
	}
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, chatGPTWebAccountInfoMaxRequestBytes)
	request, errRequest := decodeChatGPTWebAccountInfoRefreshRequest(c)
	if errRequest != nil {
		status := chatGPTWebAccountInfoRequestErrorStatus(errRequest)
		code := "account_info_invalid_request"
		if status == http.StatusRequestEntityTooLarge {
			code = "account_info_request_too_large"
		}
		c.JSON(status, taskRequestError(code, errRequest.Error()))
		return
	}
	if !op.currentTaskTarget() {
		writeAccountInfoTargetChanged(c)
		return
	}
	targets, errTargets := op.resolveChatGPTWebAccountInfoTargets(request.Names, request.Revisions)
	if credentialSelectionChanged(errTargets) || !op.currentTaskTarget() {
		writeAccountInfoTargetChanged(c)
		return
	}
	if errTargets != nil {
		c.JSON(http.StatusBadRequest, taskRequestError("account_info_invalid_targets", errTargets.Error()))
		return
	}
	task, errStart := tasks.StartAccountInfoRefreshTask(targets, request.Force)
	if !op.currentTaskTarget() {
		writeAccountInfoTargetChanged(c)
		return
	}
	if errStart != nil {
		if errors.Is(errStart, chatgptwebauth.ErrAccountInfoAutoRefreshDisabled) {
			c.JSON(http.StatusConflict, taskRequestError("account_info_auto_refresh_disabled", errStart.Error()))
			return
		}
		if errors.Is(errStart, chatgptwebauth.ErrAccountInfoTaskLimitReached) {
			c.JSON(http.StatusTooManyRequests, taskRequestError("account_info_task_limit", errStart.Error()))
			return
		}
		c.JSON(http.StatusServiceUnavailable, taskRequestError("account_info_unavailable", errStart.Error()))
		return
	}
	if task == nil {
		c.JSON(http.StatusServiceUnavailable, taskRequestError("account_info_unavailable", "chatgpt web account info is unavailable"))
		return
	}
	c.JSON(http.StatusAccepted, accountInfoTaskResponse(task))
}

func writeAccountInfoTargetChanged(c *gin.Context) {
	failure := taskRequestError("account_info_credential_changed", editConflict)
	failure["error_category"] = "credential_changed"
	c.JSON(http.StatusConflict, failure)
}

// GetChatGPTWebAccountInfoRefreshTask returns one refresh task snapshot.
func (h *Handler) GetChatGPTWebAccountInfoRefreshTask(c *gin.Context) {
	h.accountInfoRefreshTask(c, false)
}

// CancelChatGPTWebAccountInfoRefreshTask cancels one pending or running refresh task.
func (h *Handler) CancelChatGPTWebAccountInfoRefreshTask(c *gin.Context) {
	h.accountInfoRefreshTask(c, true)
}

func (h *Handler) accountInfoRefreshTask(c *gin.Context, cancel bool) {
	c.Header("Cache-Control", "no-store")
	view := h.credentialView()
	tasks := accountInfoTasksFor(view.manager, view.binding.lifetime, view.binding.storeRevision)
	if tasks == nil {
		c.JSON(http.StatusServiceUnavailable, taskRequestError("account_info_unavailable", "chatgpt web account info is unavailable"))
		return
	}
	read := tasks.AccountInfoRefreshTask
	if cancel {
		read = tasks.CancelAccountInfoRefreshTask
	}
	task, found := read(c.Param("id"))
	if !found || task == nil || view.binding.lifetime.Err() != nil {
		c.JSON(http.StatusNotFound, taskRequestError("account_info_task_not_found", "chatgpt web account info refresh task not found"))
		return
	}
	c.JSON(http.StatusOK, accountInfoTaskResponse(task))
}

// A provider that supports snapshots need not expose its task queue.
// Never fall back to an unscoped task lookup on a shared executor.
func accountInfoTasksFor(manager *coreauth.Manager, owner context.Context, storeRevision uint64) chatgptwebauth.AccountInfoTasks {
	if manager == nil {
		return nil
	}
	registered, _ := manager.Executor(chatgptwebauth.Provider)
	provider, ok := registered.(interface {
		AccountInfoTasksFor(context.Context, uint64) chatgptwebauth.AccountInfoTasks
	})
	if !ok {
		return nil
	}
	return provider.AccountInfoTasksFor(owner, storeRevision)
}

func (op credentialOperation) resolveChatGPTWebAccountInfoTargets(names []string, revisions credentialRevisions) ([]chatgptwebauth.AccountInfoRefreshTarget, error) {
	seen := make(map[string]struct{}, len(names))
	uniqueNames := make([]string, 0, len(names))
	for _, name := range names {
		name = strings.TrimSpace(name)
		if name == "" || isUnsafeAuthFileName(name) {
			return nil, errors.New("names contains an invalid auth file name")
		}
		key := managedAuthNameKey(name)
		if _, duplicate := seen[key]; duplicate {
			continue
		}
		seen[key] = struct{}{}
		if len(seen) > chatgptwebauth.AccountInfoMaxTargets {
			return nil, fmt.Errorf("at most %d auth file names are allowed", chatgptwebauth.AccountInfoMaxTargets)
		}
		uniqueNames = append(uniqueNames, name)
	}
	if len(uniqueNames) == 0 {
		return nil, errors.New("at least one auth file name is required")
	}
	if !revisions.covers(uniqueNames) {
		return nil, errors.New("credential_revisions must contain one revision per selected name")
	}
	targets := make([]chatgptwebauth.AccountInfoRefreshTarget, 0, len(uniqueNames))
	for _, name := range uniqueNames {
		target := chatgptwebauth.AccountInfoRefreshTarget{Name: name}
		auth := op.findManagedAuthWithManager(name, op.owner.manager)
		isWeb := auth != nil && strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider)
		if revisions != nil && (!isWeb || !matchesEditTarget(auth, revisions[name], "")) {
			return nil, errEditConflict
		}
		if isWeb {
			target.AuthID = auth.ID
			target.AuthInstanceID = auth.RuntimeInstanceID()
			target.AuthIndex = auth.EnsureIndex()
		}
		targets = append(targets, target)
	}
	return targets, nil
}

func chatGPTWebAccountInfoControllerForManager(manager *coreauth.Manager) (chatGPTWebAccountInfoController, bool) {
	if manager == nil {
		return nil, false
	}
	registered, ok := manager.Executor(chatgptwebauth.Provider)
	if !ok || registered == nil {
		return nil, false
	}
	controller, ok := registered.(chatGPTWebAccountInfoController)
	return controller, ok
}

func decodeChatGPTWebAccountInfoConfigRequest(c *gin.Context) (chatGPTWebAccountInfoConfigRequest, error) {
	var request chatGPTWebAccountInfoConfigRequest
	if errDecode := decodeStrictJSONBody(c, &request); errDecode != nil {
		return request, errDecode
	}
	return request, nil
}

func decodeChatGPTWebAccountInfoRefreshRequest(c *gin.Context) (chatGPTWebAccountInfoRefreshRequest, error) {
	var request chatGPTWebAccountInfoRefreshRequest
	if errDecode := decodeStrictJSONBody(c, &request); errDecode != nil {
		return request, errDecode
	}
	return request, nil
}

func decodeStrictJSONBody(c *gin.Context, target any) error {
	if c == nil || c.Request == nil || c.Request.Body == nil {
		return errors.New("invalid body")
	}
	var raw json.RawMessage
	decoder := json.NewDecoder(c.Request.Body)
	if errDecode := decoder.Decode(&raw); errDecode != nil {
		return fmt.Errorf("invalid body: %w", errDecode)
	}
	if errTrailing := decoder.Decode(&struct{}{}); errTrailing != io.EOF {
		if errTrailing != nil {
			return fmt.Errorf("invalid body: %w", errTrailing)
		}
		return errors.New("invalid body")
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) < 2 || trimmed[0] != '{' || trimmed[len(trimmed)-1] != '}' {
		return errors.New("invalid body: object required")
	}
	requestDecoder := json.NewDecoder(bytes.NewReader(trimmed))
	requestDecoder.DisallowUnknownFields()
	if errDecode := requestDecoder.Decode(target); errDecode != nil {
		return fmt.Errorf("invalid body: %w", errDecode)
	}
	return nil
}

func chatGPTWebAccountInfoRequestErrorStatus(err error) int {
	var maxBytesError *http.MaxBytesError
	if errors.As(err, &maxBytesError) {
		return http.StatusRequestEntityTooLarge
	}
	return http.StatusBadRequest
}

func (request chatGPTWebAccountInfoConfigRequest) complete() bool {
	return len(request.RefreshWorkers) > 0 &&
		len(request.RefreshQueueSize) > 0 &&
		len(request.RefreshTTLMinutes) > 0 &&
		len(request.RecoveryJitterSeconds) > 0 &&
		len(request.MaxRetries) > 0
}

func (request chatGPTWebAccountInfoConfigRequest) apply(candidate *config.ChatGPTWebAccountInfoConfig) error {
	if candidate == nil {
		return errors.New("configuration unavailable")
	}
	if len(request.AutoRefreshEnabled) > 0 {
		value, errValue := decodeSentinelBool(request.AutoRefreshEnabled)
		if errValue != nil {
			return errors.New("invalid auto-refresh-enabled")
		}
		candidate.AutoRefreshEnabled = &value
	}
	if len(request.DiagnosticsEnabled) > 0 {
		value, errValue := decodeSentinelBool(request.DiagnosticsEnabled)
		if errValue != nil {
			return errors.New("invalid diagnostics-enabled")
		}
		candidate.DiagnosticsEnabled = &value
	}
	if len(request.RawQuotaResponseEnabled) > 0 {
		value, errValue := decodeSentinelBool(request.RawQuotaResponseEnabled)
		if errValue != nil {
			return errors.New("invalid raw-quota-response-enabled")
		}
		candidate.RawQuotaResponseEnabled = &value
	}
	fields := []struct {
		name   string
		raw    json.RawMessage
		target **int
	}{
		{name: "refresh-workers", raw: request.RefreshWorkers, target: &candidate.RefreshWorkers},
		{name: "refresh-queue-size", raw: request.RefreshQueueSize, target: &candidate.RefreshQueueSize},
		{name: "refresh-ttl-minutes", raw: request.RefreshTTLMinutes, target: &candidate.RefreshTTLMinutes},
		{name: "periodic-refresh-minutes", raw: request.PeriodicRefreshMinutes, target: &candidate.PeriodicRefreshMinutes},
		{name: "recovery-jitter-seconds", raw: request.RecoveryJitterSeconds, target: &candidate.RecoveryJitterSeconds},
		{name: "max-retries", raw: request.MaxRetries, target: &candidate.MaxRetries},
	}
	for _, field := range fields {
		if len(field.raw) == 0 {
			continue
		}
		value, errValue := decodeSentinelInt(field.raw)
		if errValue != nil {
			return fmt.Errorf("invalid %s", field.name)
		}
		fieldValue := value
		*field.target = &fieldValue
	}
	return nil
}
