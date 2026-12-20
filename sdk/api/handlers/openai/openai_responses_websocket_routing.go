package openai

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	executorhelps "github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/gjson"
)

// Routing decisions are made against the owner of the selected transcript.
// A capable route may still send a full replay after normalization.
type responsesWebsocketRoute struct {
	pinnedAuthID      string
	fixed             bool
	allowIncremental  bool
	interruptedParent *interruptedResponse
	parentDelivered   bool
	replay            bool
	sameScope         bool
}

func (s *responsesWebsocketConnection) planRoute(h *OpenAIResponsesAPIHandler, conversation *responsesWebsocketConversation, payload []byte, fixedTargetID string, warmParent bool) responsesWebsocketRoute {
	socket := s.socket
	// A steering owner was checked before prepare. If an unbind raced
	// admission, keep its signal attached until the turn finishes.
	if fixedTargetID == "" && socket.bound.AuthID == "" {
		conversation.releaseUnboundPin()
	}
	pin := conversation.pinnedAuthID
	if socket.bound.AuthID != "" {
		pin = socket.bound.AuthID
	}
	if fixedTargetID != "" {
		pin = fixedTargetID
	}
	allow := false
	var instanceID string
	if pin != "" && h != nil && h.AuthManager != nil {
		model := strings.TrimSpace(gjson.GetBytes(payload, "model").String())
		if model == "" {
			model = strings.TrimSpace(gjson.GetBytes(conversation.lastRequest, "model").String())
		}
		model = util.ResolveAutoModel(thinking.ParseSuffix(model).ModelName)
		if a, ok := h.AuthManager.GetByID(pin); ok && (a.ID == fixedTargetID || h.AuthManager.WebsocketRouteReady(a, model)) {
			instanceID = a.RuntimeInstanceID()
			allow = websocketUpstreamSupportsIncrementalInput(a.Attributes, a.Metadata)
		} else {
			// Model changes can require a new credential and full history.
			pin = ""
		}
	}
	parent := gjson.GetBytes(payload, "previous_response_id")
	previousID := strings.TrimSpace(parent.String())
	resume := s.conversations.resume
	if resume != nil && previousID != resume.id {
		resume = nil
	}
	sameScope := s.conversations.upstreamScope == conversation.scope.Key()
	var parentDelivered bool
	if allow {
		sameModel := socket.bound.AuthID != "" || !conversation.modelChanged(payload)
		canReuseScope := s.conversations.upstreamScope == "" || sameScope
		sameOwner := conversation.responseAuthID == "" || pin == conversation.responseAuthID
		owned, delivered := conversation.responseReference(previousID)
		knownParent := previousID == "" || owned || previousID == socket.waiting
		allow = sameModel && canReuseScope && sameOwner && knownParent
		if resume != nil {
			allow = sameScope && parent.Str == previousID && resume.matches(conversation, payload, pin, instanceID, s.epoch)
			delivered = false
		}
		// This evidence is for duplicate suppression only. A late control still
		// needs the most recent successful terminal in handleTurn.
		parentDelivered = allow && sameScope && delivered && parent.Str == previousID &&
			pin == socket.bound.AuthID && pin == conversation.responseAuthID
	}
	return responsesWebsocketRoute{
		interruptedParent: resume,
		pinnedAuthID:      pin, fixed: fixedTargetID != "", allowIncremental: allow, sameScope: sameScope,
		parentDelivered: parentDelivered,
		replay:          previousID != "" || warmParent || gjson.GetBytes(payload, "type").Str == wsRequestTypeAppend,
	}
}

func (s *responsesWebsocketConnection) bindTurn(ctx context.Context, conversation *responsesWebsocketConversation, route responsesWebsocketRoute, input responsesWebsocketTurnInput) (context.Context, *cliproxyexecutor.WebsocketTurn) {
	turn := &cliproxyexecutor.WebsocketTurn{
		Steering: s.socket.steering, InitialSteer: input.initialSteer,
		InitialParentDelivered: len(input.initialSteer) != 0 && route.parentDelivered,
		PreviousAuthID:         conversation.responseAuthID, Transfer: "full",
		AllowRecovery: !route.fixed && !s.socket.steering,
	}
	if turn.Steering && route.sameScope && s.socket.bound.AuthID != "" && route.pinnedAuthID == s.socket.bound.AuthID &&
		route.pinnedAuthID == conversation.responseAuthID {
		turn.PreviousTerminalIDs = s.socket.steerTerminalIDs(conversation)
	}
	if !route.fixed && conversation.affinity != nil {
		turn.Affinity.Store(conversation.affinity)
	}
	s.socket.turn = turn
	ctx = cliproxyexecutor.WithWebsocketTurn(ctx, turn)
	ctx = executorhelps.WithCodexWebsocketInputEpoch(ctx, s.epoch, input.epoch)
	ctx = cliproxyexecutor.WithDownstreamWebsocket(ctx)
	incremental := strings.TrimSpace(gjson.GetBytes(input.request, "previous_response_id").String()) != ""
	if incremental {
		turn.Transfer = "incremental"
		turn.TrackDelivery = turn.AllowRecovery
		if route.interruptedParent != nil {
			turn.RecoveryReason = cliproxyexecutor.WSRecoveryReasonInterrupted
		}
	} else if conversation.replayReason != 0 && !route.replay {
		turn.Transfer = "client_replay"
		turn.RecoveryReason = conversation.replayReason
	} else if route.replay {
		turn.Transfer = "replay"
	}
	if s.socket.bound.AuthID != "" || incremental {
		ctx = cliproxyexecutor.WithRequiredUpstreamWebsocket(ctx)
	}
	ctx = handlers.WithExecutionSessionID(ctx, s.id)
	// Only replayable standalone requests may move before output.
	if route.pinnedAuthID != "" {
		if route.fixed || s.socket.steering || incremental {
			ctx = handlers.WithPinnedAuthID(ctx, route.pinnedAuthID)
		} else {
			turn.PreferredAuthID = route.pinnedAuthID
		}
	}
	return ctx, turn
}

// Freeze only IDs from this binding. The socket's interrupt window may
// advance while the upstream reader is already processing the next child.
func (s *responsesSocket) steerTerminalIDs(conversation *responsesWebsocketConversation) []string {
	ids := make([]string, 0, len(s.recentTerminals)+1+len(conversation.earlierResponses))
	for _, id := range s.recentTerminals {
		if id != "" {
			ids = append(ids, id)
		}
	}
	if conversation.lastDelivered {
		ids = append(ids, conversation.lastResponseID)
	}
	for _, ref := range conversation.earlierResponses {
		if ref.delivered {
			ids = append(ids, ref.id)
		}
	}
	return ids
}

// Remember which credential was actually attempted even if forwarding
// failed. HTTP fallback cannot establish a native continuation.
func (r responsesWebsocketRoute) recordSelection(h *OpenAIResponsesAPIHandler, conversation *responsesWebsocketConversation, turn *cliproxyexecutor.WebsocketTurn, selected *string) {
	conversation.lastAttemptedAuthID = r.pinnedAuthID
	if selected == nil {
		return
	}
	conversation.lastAttemptedAuthID = *selected
	conversation.pinnedAuthID = ""
	if turn.UsedHTTPFallback() {
		return
	}
	if *selected == r.pinnedAuthID && r.allowIncremental {
		conversation.pinnedAuthID = *selected
	} else if a, ok := h.AuthManager.GetByID(*selected); ok && websocketUpstreamSupportsIncrementalInput(a.Attributes, a.Metadata) {
		conversation.pinnedAuthID = *selected
	}
}

func (r responsesWebsocketRoute) settlePin(conversation *responsesWebsocketConversation, turn *cliproxyexecutor.WebsocketTurn, boundID string, failure *interfaces.ErrorMessage) {
	if boundID != "" {
		conversation.pinnedAuthID = boundID
	} else if shouldClearResponsesWebsocketPinnedAuth(conversation.pinnedAuthID, conversation.lastAttemptedAuthID, failure) {
		conversation.pinnedAuthID = ""
	}
	if !r.fixed && conversation.pinnedAuthID != "" {
		conversation.affinity = turn.Affinity.Load()
	} else {
		conversation.affinity = nil
	}
}

func websocketUpstreamSupportsIncrementalInput(attributes map[string]string, metadata map[string]any) bool {
	if len(attributes) > 0 {
		if raw := strings.TrimSpace(attributes["websockets"]); raw != "" {
			parsed, errParse := strconv.ParseBool(raw)
			if errParse == nil {
				return parsed
			}
		}
	}
	if len(metadata) == 0 {
		return false
	}
	raw, ok := metadata["websockets"]
	if !ok || raw == nil {
		return false
	}
	switch value := raw.(type) {
	case bool:
		return value
	case string:
		parsed, errParse := strconv.ParseBool(strings.TrimSpace(value))
		if errParse == nil {
			return parsed
		}
	default:
	}
	return false
}

func (h *OpenAIResponsesAPIHandler) websocketUpstreamSupportsIncrementalInputForModel(modelName string) bool {
	if h == nil || h.AuthManager == nil {
		return false
	}

	resolvedModelName := modelName
	initialSuffix := thinking.ParseSuffix(modelName)
	if initialSuffix.ModelName == "auto" {
		resolvedBase := util.ResolveAutoModel(initialSuffix.ModelName)
		if initialSuffix.HasSuffix {
			resolvedModelName = fmt.Sprintf("%s(%s)", resolvedBase, initialSuffix.RawSuffix)
		} else {
			resolvedModelName = resolvedBase
		}
	} else {
		resolvedModelName = util.ResolveAutoModel(modelName)
	}

	parsed := thinking.ParseSuffix(resolvedModelName)
	baseModel := strings.TrimSpace(parsed.ModelName)
	providers := util.GetProviderName(baseModel)
	if len(providers) == 0 && baseModel != resolvedModelName {
		providers = util.GetProviderName(resolvedModelName)
	}
	if len(providers) == 0 {
		return false
	}

	providerSet := make(map[string]struct{}, len(providers))
	for i := 0; i < len(providers); i++ {
		providerKey := strings.TrimSpace(strings.ToLower(providers[i]))
		if providerKey == "" {
			continue
		}
		providerSet[providerKey] = struct{}{}
	}
	if len(providerSet) == 0 {
		return false
	}

	modelKey := baseModel
	if modelKey == "" {
		modelKey = strings.TrimSpace(resolvedModelName)
	}
	registryRef := registry.GetGlobalRegistry()
	now := time.Now()
	auths := h.AuthManager.AuthsForProviders(providers...)
	for i := 0; i < len(auths); i++ {
		auth := auths[i]
		if auth == nil {
			continue
		}
		providerKey := strings.TrimSpace(strings.ToLower(auth.Provider))
		if _, ok := providerSet[providerKey]; !ok {
			continue
		}
		if modelKey != "" && registryRef != nil && !registryRef.ClientSupportsModel(auth.ID, modelKey) {
			continue
		}
		if !responsesWebsocketAuthAvailableForModel(auth, modelKey, now) {
			continue
		}
		if websocketUpstreamSupportsIncrementalInput(auth.Attributes, auth.Metadata) {
			return true
		}
	}
	return false
}

func responsesWebsocketAuthAvailableForModel(auth *coreauth.Auth, modelName string, now time.Time) bool {
	if auth == nil {
		return false
	}
	if auth.Disabled || auth.Status == coreauth.StatusDisabled {
		return false
	}
	if modelName != "" && len(auth.ModelStates) > 0 {
		state, ok := auth.ModelStates[modelName]
		if (!ok || state == nil) && modelName != "" {
			baseModel := strings.TrimSpace(thinking.ParseSuffix(modelName).ModelName)
			if baseModel != "" && baseModel != modelName {
				state, ok = auth.ModelStates[baseModel]
			}
		}
		if ok && state != nil {
			if state.Status == coreauth.StatusDisabled {
				return false
			}
			if state.Unavailable && !state.NextRetryAfter.IsZero() && state.NextRetryAfter.After(now) {
				return false
			}
			return true
		}
	}
	if auth.Unavailable && !auth.NextRetryAfter.IsZero() && auth.NextRetryAfter.After(now) {
		return false
	}
	return true
}

func shouldClearResponsesWebsocketPinnedAuth(pinnedAuthID, lastAttemptedAuthID string, errMsg *interfaces.ErrorMessage) bool {
	pinnedAuthID = strings.TrimSpace(pinnedAuthID)
	if pinnedAuthID == "" {
		return false
	}
	lastAttemptedAuthID = strings.TrimSpace(lastAttemptedAuthID)
	if lastAttemptedAuthID != "" && lastAttemptedAuthID != pinnedAuthID {
		return true
	}
	return shouldReleaseResponsesWebsocketPinnedAuth(errMsg)
}

func shouldReleaseResponsesWebsocketPinnedAuth(errMsg *interfaces.ErrorMessage) bool {
	if errMsg == nil || handlers.IsCloudflareSignatureBlock(errMsg) {
		return false
	}
	if errMsg.Error != nil {
		var skipAuthResult interface{ SkipAuthResult() bool }
		if errors.As(errMsg.Error, &skipAuthResult) && skipAuthResult.SkipAuthResult() {
			var retryOtherAuth interface{ RetryOtherAuth() bool }
			if !errors.As(errMsg.Error, &retryOtherAuth) || !retryOtherAuth.RetryOtherAuth() {
				return false
			}
		}
	}
	status := handlers.OriginalErrorStatusCode(errMsg)
	if status == http.StatusNotFound {
		original := &coreauth.Error{HTTPStatus: status, Message: handlers.OriginalErrorText(errMsg)}
		if !coreauth.IsRequestFaultError(original) {
			return true
		}
	}
	switch status {
	case http.StatusUnauthorized, http.StatusPaymentRequired, http.StatusForbidden, http.StatusRequestTimeout, http.StatusTooManyRequests, http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	message := strings.ToLower(strings.TrimSpace(handlers.OriginalErrorText(errMsg)))
	if message == "" {
		return false
	}
	retryableMarkers := []string{
		"stream closed before response.completed",
		"previous_response_not_found",
		"ws_failed",
		"upstream stream closed before first payload",
		"empty_stream",
	}
	for _, marker := range retryableMarkers {
		if strings.Contains(message, marker) {
			return true
		}
	}
	return false
}
