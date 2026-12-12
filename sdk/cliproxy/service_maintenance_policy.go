package cliproxy

import (
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
	log "github.com/sirupsen/logrus"
)

func (s *Service) snapshotAuthMaintenanceConfig() (config.AuthMaintenanceConfig, string) {
	if s == nil {
		return config.AuthMaintenanceConfig{
			ScanIntervalSeconds:         defaultMaintenanceScanIntervalSeconds,
			DeleteIntervalSeconds:       defaultMaintenanceDeleteIntervalSeconds,
			QuotaStrikeThreshold:        defaultMaintenanceQuotaStrikeThreshold,
			DisableQuotaStrikeThreshold: defaultMaintenanceQuotaStrikeThreshold,
		}, ""
	}
	cfg := s.currentConfig()
	if cfg == nil {
		return config.AuthMaintenanceConfig{
			ScanIntervalSeconds:         defaultMaintenanceScanIntervalSeconds,
			DeleteIntervalSeconds:       defaultMaintenanceDeleteIntervalSeconds,
			QuotaStrikeThreshold:        defaultMaintenanceQuotaStrikeThreshold,
			DisableQuotaStrikeThreshold: defaultMaintenanceQuotaStrikeThreshold,
		}, ""
	}
	maintenance := cfg.AuthMaintenance
	if maintenance.ScanIntervalSeconds <= 0 {
		maintenance.ScanIntervalSeconds = defaultMaintenanceScanIntervalSeconds
	}
	if maintenance.DeleteIntervalSeconds <= 0 {
		maintenance.DeleteIntervalSeconds = defaultMaintenanceDeleteIntervalSeconds
	}
	if maintenance.QuotaStrikeThreshold <= 0 {
		maintenance.QuotaStrikeThreshold = defaultMaintenanceQuotaStrikeThreshold
	}
	if maintenance.DisableQuotaStrikeThreshold <= 0 {
		maintenance.DisableQuotaStrikeThreshold = defaultMaintenanceQuotaStrikeThreshold
	}
	return maintenance, strings.TrimSpace(cfg.AuthDir)
}

type chatGPTWebDeadAuthDeletePolicy struct {
	enabled    bool
	priorities []int
}

func (s *Service) snapshotChatGPTWebDeadAuthDeletePolicy() chatGPTWebDeadAuthDeletePolicy {
	cfg := s.currentConfig()
	if cfg == nil {
		return chatGPTWebDeadAuthDeletePolicy{}
	}
	return chatGPTWebDeadAuthDeletePolicy{
		enabled:    cfg.ChatGPTWeb.AutoDeleteDeadAuths,
		priorities: append([]int(nil), cfg.ChatGPTWeb.AutoDeleteDeadPriorities...),
	}
}

func (policy chatGPTWebDeadAuthDeletePolicy) matchesPriority(priority int) bool {
	if !policy.enabled {
		return false
	}
	if len(policy.priorities) == 0 {
		return true
	}
	for _, allowed := range policy.priorities {
		if allowed == priority {
			return true
		}
	}
	return false
}

func chatGPTWebDeadAuthDeletePoliciesEqual(first, second chatGPTWebDeadAuthDeletePolicy) bool {
	if first.enabled != second.enabled || len(first.priorities) != len(second.priorities) {
		return false
	}
	for index := range first.priorities {
		if first.priorities[index] != second.priorities[index] {
			return false
		}
	}
	return true
}

func authMaintenanceConfigsEqual(first, second config.AuthMaintenanceConfig) bool {
	return first.Enable == second.Enable &&
		first.ScanIntervalSeconds == second.ScanIntervalSeconds &&
		first.DeleteIntervalSeconds == second.DeleteIntervalSeconds &&
		slices.Equal(first.DeleteStatusCodes, second.DeleteStatusCodes) &&
		slices.Equal(first.DisableStatusCodes, second.DisableStatusCodes) &&
		first.DeleteQuotaExceeded == second.DeleteQuotaExceeded &&
		first.QuotaStrikeThreshold == second.QuotaStrikeThreshold &&
		first.DisableQuotaExceeded == second.DisableQuotaExceeded &&
		first.DisableQuotaStrikeThreshold == second.DisableQuotaStrikeThreshold
}

func (s *Service) warnAuthMaintenanceConfig(cfg config.AuthMaintenanceConfig) {
	if !cfg.Enable {
		return
	}
	if cfg.DeleteQuotaExceeded && cfg.DisableQuotaExceeded {
		log.Warn("auth maintenance: delete-quota-exceeded and disable-quota-exceeded are both enabled; delete policy takes precedence and disable-only handling is skipped")
	}
}

func containsStatusCode(codes []int, want int) bool {
	if want == 0 {
		return false
	}
	for _, code := range codes {
		if code == want {
			return true
		}
	}
	return false
}

func authMaintenancePendingDelete(auth *coreauth.Auth) bool {
	if auth == nil || auth.Metadata == nil {
		return false
	}
	raw, ok := auth.Metadata[authMaintenancePendingDeleteMetadataKey]
	if !ok {
		return false
	}
	switch value := raw.(type) {
	case bool:
		return value
	case string:
		return strings.EqualFold(strings.TrimSpace(value), "true")
	default:
		return false
	}
}

func authMaintenanceReason(auth *coreauth.Auth) string {
	if auth == nil || auth.Metadata == nil {
		return ""
	}
	value, _ := auth.Metadata[authMaintenanceReasonMetadataKey].(string)
	return strings.TrimSpace(value)
}

func authMaintenanceStatusCode(auth *coreauth.Auth, result *coreauth.Result) int {
	statusCode := 0
	if result != nil && result.Error != nil && result.Error.HTTPStatus > 0 {
		statusCode = result.Error.HTTPStatus
	} else if auth != nil {
		if auth.LastError != nil && auth.LastError.HTTPStatus > 0 {
			statusCode = auth.LastError.HTTPStatus
		} else {
			switch strings.ToLower(strings.TrimSpace(auth.StatusMessage)) {
			case "unauthorized":
				statusCode = 401
			case "payment_required":
				statusCode = 402
			case "not_found":
				statusCode = 404
			case "quota exhausted":
				statusCode = 429
			}
		}
	}
	if statusCode == http.StatusTooManyRequests && chatGPTWebImageOnlyMaintenanceResult(auth, result) {
		return 0
	}
	return statusCode
}

func chatGPTWebImageOnlyMaintenanceResult(auth *coreauth.Auth, result *coreauth.Result) bool {
	if auth == nil || !strings.EqualFold(strings.TrimSpace(auth.Provider), chatgptwebauth.Provider) {
		return false
	}
	if result != nil {
		return chatGPTWebRegisteredImageModel(auth, result.Model)
	}
	if auth.LastError == nil {
		return false
	}
	explicitImageQuota := strings.EqualFold(strings.TrimSpace(auth.LastError.Code), "chatgpt_web_image_quota")
	if auth.LastError.HTTPStatus != http.StatusTooManyRequests {
		return explicitImageQuota
	}
	var (
		imageMatch      bool
		imageMatchAt    time.Time
		nonImageMatch   bool
		nonImageMatchAt time.Time
	)
	for model, state := range auth.ModelStates {
		if state == nil ||
			state.LastError == nil ||
			state.LastError.HTTPStatus != http.StatusTooManyRequests ||
			!authMaintenanceErrorsEqual(state.LastError, auth.LastError) {
			continue
		}
		if chatGPTWebRegisteredImageModel(auth, model) {
			imageMatch = true
			if state.UpdatedAt.After(imageMatchAt) {
				imageMatchAt = state.UpdatedAt
			}
			continue
		}
		nonImageMatch = true
		if state.UpdatedAt.After(nonImageMatchAt) {
			nonImageMatchAt = state.UpdatedAt
		}
	}
	if !imageMatch {
		return explicitImageQuota && !nonImageMatch
	}
	return !nonImageMatch || imageMatchAt.After(nonImageMatchAt)
}

func chatGPTWebRegisteredImageModel(auth *coreauth.Auth, model string) bool {
	if auth == nil {
		return false
	}
	model = strings.TrimSpace(model)
	if strings.EqualFold(model, chatgptwebauth.ImageModel) {
		return true
	}
	for _, info := range registry.GetGlobalRegistry().GetModelsForClient(auth.ID) {
		if info != nil &&
			info.Type == registry.OpenAIImageModelType &&
			strings.EqualFold(strings.TrimSpace(info.ID), model) {
			return true
		}
	}
	return false
}

func authMaintenanceErrorsEqual(first, second *coreauth.Error) bool {
	if first == nil || second == nil {
		return false
	}
	return first.HTTPStatus == second.HTTPStatus &&
		strings.EqualFold(strings.TrimSpace(first.Code), strings.TrimSpace(second.Code)) &&
		strings.TrimSpace(first.Message) == strings.TrimSpace(second.Message)
}

func authEligibleForChatGPTWebDeadDelete(auth *coreauth.Auth, policy chatGPTWebDeadAuthDeletePolicy) (string, bool) {
	if !isNativeChatGPTWebAuth(auth) || auth.LifecycleState() != coreauth.LifecycleStateDead {
		return "", false
	}
	if !chatgptwebauth.DeadLifecycleDeletionAllowed(auth.Metadata) {
		return "", false
	}
	priority := 0
	if auth.Attributes != nil {
		if parsed, errParse := strconv.Atoi(strings.TrimSpace(auth.Attributes["priority"])); errParse == nil {
			priority = parsed
		}
	}
	if !policy.matchesPriority(priority) {
		return "", false
	}
	reason := ""
	if auth.Metadata != nil {
		if value, ok := auth.Metadata["lifecycle_reason"].(string); ok {
			reason = chatgptwebauth.SafeLifecycleReason(value)
		}
	}
	if reason == "" {
		reason = coreauth.LifecycleStateDead
	}
	return "chatgpt_web_dead_" + reason, true
}

func authEligibleForMaintenanceDelete(auth *coreauth.Auth, result *coreauth.Result, cfg config.AuthMaintenanceConfig) (string, bool) {
	if reason := authMaintenanceReason(auth); authMaintenancePendingDelete(auth) {
		if reason == "" {
			reason = "pending_delete"
		}
		return reason, true
	}
	if auth == nil || auth.Disabled || auth.Status == coreauth.StatusDisabled {
		return "", false
	}
	if statusCode := authMaintenanceStatusCode(auth, result); containsStatusCode(cfg.DeleteStatusCodes, statusCode) {
		return fmt.Sprintf("http_%d", statusCode), true
	}
	if cfg.DeleteQuotaExceeded && auth.HasAccountMaintenanceQuotaExceeded() && auth.Quota.StrikeCount >= cfg.QuotaStrikeThreshold {
		return fmt.Sprintf("quota_delete_%d", auth.Quota.StrikeCount), true
	}
	return "", false
}

func authEligibleForMaintenanceDisable(auth *coreauth.Auth, result *coreauth.Result, cfg config.AuthMaintenanceConfig) (string, bool) {
	if auth == nil || auth.Disabled || auth.Status == coreauth.StatusDisabled {
		return "", false
	}
	statusCode := authMaintenanceStatusCode(auth, result)
	if containsStatusCode(cfg.DeleteStatusCodes, statusCode) {
		return "", false
	}
	if containsStatusCode(cfg.DisableStatusCodes, statusCode) {
		return fmt.Sprintf("http_%d", statusCode), true
	}
	if cfg.DeleteQuotaExceeded && cfg.DisableQuotaExceeded {
		return "", false
	}
	if cfg.DisableQuotaExceeded && auth.HasAccountMaintenanceQuotaExceeded() && auth.Quota.StrikeCount >= cfg.DisableQuotaStrikeThreshold {
		return fmt.Sprintf("quota_disable_%d", auth.Quota.StrikeCount), true
	}
	return "", false
}

func (s *Service) ensureAuthMaintenanceQueue() {
	if s == nil {
		return
	}
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	if s.maintenancePending == nil {
		s.maintenancePending = make(map[string]struct{})
	}
	if s.maintenanceGeneration == nil {
		s.maintenanceGeneration = make(map[string]uint64)
	}
	if s.maintenanceStaged == nil {
		s.maintenanceStaged = make(map[string]int)
	}
	if s.maintenanceDeleteGenerations == nil {
		s.maintenanceDeleteGenerations = make(map[string]*authfileguard.DeleteGeneration)
	}
	if s.maintenanceDeleteClearing == nil {
		s.maintenanceDeleteClearing = make(map[string]*authfileguard.DeleteGeneration)
	}
	if s.maintenanceWake == nil {
		s.maintenanceWake = make(chan struct{}, 1)
	}
	if s.maintenanceDirtySet == nil {
		s.maintenanceDirtySet = make(map[string]struct{})
	}
}
