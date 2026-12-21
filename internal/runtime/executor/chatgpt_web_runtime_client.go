package executor

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"time"

	fhttp "github.com/bogdanfinn/fhttp"
	"github.com/google/uuid"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/imagetasks"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/proxyregion"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/sentinelcompat"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
)

func (e *ChatGPTWebExecutor) newRuntimeClient(auth *cliproxyauth.Auth) (*chatgptwebauth.Client, *chatgptwebauth.Credential, error) {
	return e.newRuntimeClientForAcquisition(auth, false)
}

func (e *ChatGPTWebExecutor) newRuntimeClientForRequest(ctx context.Context, auth *cliproxyauth.Auth) (*chatgptwebauth.Client, *chatgptwebauth.Credential, error) {
	if cliproxyexecutor.ImageRequestBudgetFromContext(ctx).Limit("chatgpt-web") > 0 {
		return e.newRuntimeClientForAcquisition(auth, false, ctx)
	}
	return e.newRuntimeClientWithTLSOptions(auth, false, e.chatGPTWebTLSOptions(ctx))
}

func (e *ChatGPTWebExecutor) newRuntimeClientForAcquisition(auth *cliproxyauth.Auth, acquisition bool, requestContexts ...context.Context) (*chatgptwebauth.Client, *chatgptwebauth.Credential, error) {
	var ctx context.Context
	if len(requestContexts) > 0 {
		ctx = requestContexts[0]
	}
	return e.newRuntimeClientWithTLSOptions(auth, acquisition, e.chatGPTWebTLSOptions(ctx), requestContexts...)
}

func (e *ChatGPTWebExecutor) newRuntimeClientWithTLSOptions(auth *cliproxyauth.Auth, acquisition bool, tlsOptions chatgptwebauth.TLSOptions, requestContexts ...context.Context) (*chatgptwebauth.Client, *chatgptwebauth.Credential, error) {
	if auth == nil {
		return nil, nil, errors.New("chatgpt web credential is nil")
	}
	credential, err := chatgptwebauth.ParseCredential(auth.Metadata)
	if err != nil {
		return nil, nil, fmt.Errorf("parse chatgpt web credential: %w", err)
	}
	chatgptwebauth.ResolveCredentialPersona(credential, auth.ID)
	if strings.TrimSpace(credential.AccessToken) == "" {
		return nil, nil, statusErr{code: http.StatusUnauthorized, msg: "chatgpt web access token is empty"}
	}
	expiresAt, hasExpiry := auth.AccessTokenExpirationTime()
	if hasExpiry && !expiresAt.After(e.currentTime()) {
		return nil, nil, &chatgptwebauth.AccessTokenExpiredError{}
	}
	if err = chatgptwebauth.EnsureCredentialRuntimeIDsForURL(credential, chatgptwebauth.CredentialRuntimeIdentityReader(auth.ID, credential), e.chatGPTWebBaseURL()); err != nil {
		return nil, nil, fmt.Errorf("initialize chatgpt web browser identity: %w", err)
	}
	var client *chatgptwebauth.Client
	if len(requestContexts) > 0 {
		client, err = chatgptwebauth.NewRequestClient(requestContexts[0], credential.Persona,
			e.proxyURLForTarget(auth, e.chatGPTWebBaseURL()), credential.Cookies, false, tlsOptions)
	} else if acquisition {
		client, err = chatgptwebauth.NewAccessTokenAcquisitionClient(
			credential.Persona,
			e.proxyURLForTarget(auth, e.chatGPTWebBaseURL()),
			credential.Cookies,
			e.accountInfoTimeout,
			tlsOptions,
		)
	} else {
		client, err = chatgptwebauth.NewAccessTokenClient(
			credential.Persona,
			e.proxyURLForTarget(auth, e.chatGPTWebBaseURL()),
			credential.Cookies,
			tlsOptions,
		)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("create chatgpt web browser client: %w", err)
	}
	if hasExpiry {
		client.SetAccessTokenExpiry(credential.AccessToken, expiresAt, e.currentTime)
	}
	timezone := e.chatGPTWebTimezone()
	if e.browserRegion != nil {
		policy, policyErr := e.browserRegionPolicy(auth)
		if policyErr != nil {
			client.CloseIdleConnections()
			return nil, nil, policyErr
		}
		regionCtx := context.Background()
		if len(requestContexts) > 0 {
			regionCtx = requestContexts[0]
		}
		err = client.SetBrowserRegion(e.browserRegion.ApplyContext(regionCtx, proxyregion.Route{ProxyURL: client.ProxyURL(), BindingID: auth.EffectiveProxyBindingID(), OwnerID: auth.ID, Scope: proxyregion.ScopeForTarget(e.chatGPTWebBaseURL())}, credential.Persona, &policy, true))
	} else {
		err = client.SetBrowserTimezone(chatgptwebauth.BrowserTimezone{Name: timezone.Timezone, OffsetMinutes: timezone.OffsetMinutes})
	}
	if err != nil {
		client.CloseIdleConnections()
		return nil, nil, err
	}
	baseURL := e.chatGPTWebBaseURL()
	deviceID := strings.TrimSpace(credential.DeviceID)
	if err = client.SetCookie(baseURL, "oai-did", deviceID); err != nil {
		client.CloseIdleConnections()
		return nil, nil, err
	}
	return client, credential, nil
}

func (e *ChatGPTWebExecutor) finishChatGPTWebRuntimeClient(ctx context.Context, auth *cliproxyauth.Auth, credential *chatgptwebauth.Credential, client *chatgptwebauth.Client) {
	if client == nil {
		return
	}
	defer client.CloseIdleConnections()
	if e == nil || e.manager == nil || auth == nil || credential == nil {
		return
	}
	cookies := client.ExportCookies()
	persona := client.Persona()
	if reflect.DeepEqual(credential.Cookies, cookies) &&
		reflect.DeepEqual(credential.Persona, persona) &&
		chatGPTWebMetadataString(auth.Metadata, "device_id") == credential.DeviceID &&
		chatGPTWebMetadataString(auth.Metadata, "session_id") == credential.SessionID {
		return
	}
	persistCtx := context.Background()
	if ctx != nil {
		persistCtx = context.WithoutCancel(ctx)
	}
	baselineCookies := append([]chatgptwebauth.Cookie(nil), credential.Cookies...)
	_, _, errUpdate := e.manager.MutateRuntimeMetadataIfCurrent(persistCtx, auth, func(current *cliproxyauth.Auth) {
		currentCookies := baselineCookies
		if currentCredential, errParse := chatgptwebauth.ParseCredential(current.Metadata); errParse == nil {
			currentCookies = currentCredential.Cookies
		}
		if current.Metadata == nil {
			current.Metadata = make(map[string]any)
		}
		current.Metadata["cookies"] = mergeChatGPTWebCookieDelta(currentCookies, baselineCookies, cookies)
		current.Metadata["persona"] = persona
		current.Metadata["device_id"] = credential.DeviceID
		current.Metadata["session_id"] = credential.SessionID
	})
	if errUpdate != nil {
		log.WithField("auth_id", auth.ID).Warnf("chatgpt web executor: persist runtime session: %v", errUpdate)
	}
}

func mergeChatGPTWebCookieDelta(current, baseline, next []chatgptwebauth.Cookie) []chatgptwebauth.Cookie {
	return chatgptwebauth.MergeCookieDelta(current, baseline, next)
}

func chatGPTWebMetadataString(metadata map[string]any, key string) string {
	if metadata == nil {
		return ""
	}
	value, _ := metadata[key].(string)
	return strings.TrimSpace(value)
}

// FetchModels refreshes the authenticated ChatGPT Web model catalog.
func (e *ChatGPTWebExecutor) FetchModels(ctx context.Context, auth *cliproxyauth.Auth) (models []chatgptwebauth.CatalogModel, errResult error) {
	ctx = chatgptwebauth.WithTLSOptions(ctx, e.chatGPTWebTLSOptions(ctx))
	defer func() {
		if e.manager != nil {
			errResult = e.manager.RecoverChatGPTWebUnauthorizedInBackground(ctx, auth, errResult)
		}
	}()
	client, credential, err := e.newRuntimeClientWithTLSOptions(auth, false, e.chatGPTWebTLSOptions(ctx))
	if err != nil {
		return nil, err
	}
	defer e.finishChatGPTWebRuntimeClient(ctx, auth, credential, client)
	bootstrapPath := "/"
	bootstrapHeaders := e.chatGPTWebHeaders(credential, bootstrapPath, nil)
	response, err := e.doChatGPTWebBootstrapRequest(
		ctx,
		client,
		credential,
		e.chatGPTWebBaseURL()+bootstrapPath,
		bootstrapHeaders,
	)
	if err != nil {
		helps.RecordAPIResponseError(ctx, e.configSnapshot(), err)
		return nil, err
	}
	bootstrap, err := readChatGPTWebResponseBody(response, chatGPTWebMaxHTMLBodyBytes)
	if err != nil {
		helps.RecordAPIResponseError(ctx, e.configSnapshot(), err)
		return nil, err
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return nil, newChatGPTWebStatusError(response.StatusCode, bootstrapPath, bootstrap, response.Header)
	}
	path := "/backend-api/models?history_and_training_disabled=false"
	headers := e.chatGPTWebHeaders(credential, path, map[string]string{
		"x-openai-target-path":  "/backend-api/models",
		"x-openai-target-route": "/backend-api/models",
	})
	response, err = e.doChatGPTWebBootstrapRequest(
		ctx,
		client,
		credential,
		e.chatGPTWebBaseURL()+path,
		headers,
	)
	if err != nil {
		helps.RecordAPIResponseError(ctx, e.configSnapshot(), err)
		return nil, err
	}
	payload, err := readChatGPTWebResponseBody(response, chatGPTWebMaxJSONBodyBytes)
	if err != nil {
		helps.RecordAPIResponseError(ctx, e.configSnapshot(), err)
		return nil, err
	}
	sanitizedPayload := chatGPTWebResponseLogBody(path, payload)
	helps.AppendAPIResponseChunk(ctx, e.configSnapshot(), sanitizedPayload)
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return nil, newChatGPTWebStatusError(response.StatusCode, path, payload, response.Header)
	}
	return chatgptwebauth.DecodeCatalog(payload)
}

func (e *ChatGPTWebExecutor) executeChatGPTWebText(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, prepared *chatGPTWebPreparedRequest) (chatGPTWebTextResult, http.Header, error) {
	if chatGPTWebRequestUsesSearch(prepared) {
		return e.executeChatGPTWebSearch(ctx, client, credential, prepared)
	}
	response, accumulator, err := e.openChatGPTWebConversation(ctx, client, credential, prepared)
	if err != nil {
		return chatGPTWebTextResult{}, nil, err
	}
	defer func() {
		if errClose := response.Body.Close(); errClose != nil {
			log.Errorf("chatgpt web executor: close response body: %v", errClose)
		}
	}()
	err = consumeChatGPTWebConversation(ctx, response.Body, accumulator, nil)
	if challengeErr := chatGPTWebStreamChallengeError(response); challengeErr != nil {
		return chatGPTWebTextResult{}, nil, challengeErr
	}
	if err != nil {
		return chatGPTWebTextResult{}, nil, chatGPTWebCommittedRequestError(ctx, chatGPTWebUpstreamProtocolError(ctx, err))
	}
	return chatGPTWebTextResult{Text: accumulator.Text()}, cloneChatGPTWebHeaders(response.Header), nil
}

func (e *ChatGPTWebExecutor) openChatGPTWebConversation(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, prepared *chatGPTWebPreparedRequest) (*fhttp.Response, *helps.ChatGPTWebConversationAccumulator, error) {
	requirements, err := e.chatGPTWebRequirements(ctx, client, credential, prepared.sentinelPolicy)
	if err != nil {
		return nil, nil, err
	}
	messages, err := e.buildChatGPTWebConversationMessages(ctx, client, credential, prepared.request.Messages, prepared.usageProjection)
	if err != nil {
		return nil, nil, err
	}
	path := "/backend-api/conversation"
	timezone := e.chatGPTWebTimezoneForClient(client)
	body := map[string]any{
		"action":                        "next",
		"messages":                      messages,
		"model":                         prepared.request.Model,
		"parent_message_id":             uuid.NewString(),
		"conversation_mode":             map[string]any{"kind": "primary_assistant"},
		"conversation_origin":           nil,
		"force_paragen":                 false,
		"force_paragen_model_slug":      "",
		"force_rate_limit":              false,
		"force_use_sse":                 true,
		"history_and_training_disabled": true,
		"reset_rate_limits":             false,
		"suggestions":                   []any{},
		"supported_encodings":           []any{},
		"system_hints":                  []any{},
		"timezone":                      timezone.Timezone,
		"timezone_offset_min":           timezone.OffsetMinutes,
		"variant_purpose":               "comparison_implicit",
		"websocket_request_id":          uuid.NewString(),
		"client_contextual_info":        chatGPTWebClientContext(),
	}
	if effort := normalizeChatGPTWebThinkingEffort(prepared.request.ReasoningEffort); effort != "" {
		body["thinking_effort"] = effort
	}
	headers := e.chatGPTWebHeaders(credential, path, map[string]string{
		"accept":       "text/event-stream",
		"content-type": "application/json",
		"openai-sentinel-chat-requirements-token": requirements.Token,
		"openai-sentinel-proof-token":             requirements.ProofToken,
		"openai-sentinel-turnstile-token":         requirements.TurnstileToken,
		"openai-sentinel-so-token":                requirements.SOToken,
	})
	response, err := e.doChatGPTWebJSONStream(ctx, client, credential, path, headers, body)
	if err != nil {
		return nil, nil, err
	}
	accumulator := helps.NewChatGPTWebConversationAccumulator(prepared.request.Messages)
	prepared.releaseRequestBody()
	return response, accumulator, nil
}

func chatGPTWebSentinelPolicy(cfg *config.Config) *sentinelcompat.Policy {
	if cfg == nil {
		return nil
	}
	return cfg.ChatGPTWeb.Sentinel.GoVMPolicy
}

func (e *ChatGPTWebExecutor) chatGPTWebRequirements(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, policies ...*sentinelcompat.Policy) (chatGPTWebRequirements, error) {
	policy := chatGPTWebSentinelPolicy(e.configSnapshot())
	if len(policies) > 0 {
		policy = policies[0]
	}
	// Observe on transitions and return so errors and cancellation are included.
	// These child phases are already included in the image requirements total.
	phase := ""
	phaseStarted := time.Now()
	setPhase := func(name string) {
		if phase != "" {
			cliproxyexecutor.ObserveRequestPhaseContext(ctx, phase, phaseStarted)
		}
		phase = name
		phaseStarted = time.Now()
		imagetasks.SetStage(ctx, name)
	}
	defer func() { cliproxyexecutor.ObserveRequestPhaseContext(ctx, phase, phaseStarted) }()
	setPhase(cliproxyexecutor.ImagePhaseRequirementsBootstrap)
	baseURL := e.chatGPTWebBaseURL()
	bootstrap, err := e.readWebBootstrap(ctx, client, credential, baseURL)
	if err != nil {
		return chatGPTWebRequirements{}, err
	}
	setPhase(cliproxyexecutor.ImagePhaseRequirementsLocal)
	sources, dataBuild := chatgptwebauth.ParseConversationPoWResources(bootstrap)
	sdkResource := chatgptwebauth.ParseConversationSentinelSDKResource(bootstrap)
	if sdkResource.URL == "" {
		sdkResource = chatgptwebauth.DefaultConversationSentinelSDKResource()
	}
	timezone := e.chatGPTWebTimezoneForClient(client)
	sentinelEnvironment := chatgptwebauth.ConversationTurnstileEnvironment{
		Locale:                client.BrowserLocale(),
		Compatibility:         policy,
		Persona:               credential.Persona,
		BrowserEnvironment:    chatgptwebauth.ResolveCredentialBrowserEnvironment(credential, ""),
		DeviceID:              credential.DeviceID,
		PageStartedAt:         e.now(),
		ScriptSources:         sources,
		Location:              strings.TrimRight(baseURL, "/") + "/",
		Timezone:              timezone.Timezone,
		TimezoneOffsetMinutes: timezone.OffsetMinutes,
	}
	var remoteCompute *chatgptwebauth.SentinelComputeSession
	var pToken string
	computeScope := chatgptwebauth.SentinelComputeScope(ctx)
	if e.sentinelCompute.Enabled(computeScope) {
		computeFetcher := e.chatGPTWebSentinelSDKFetcher(client, credential)
		if e.sentinelSDKFetcherFactory != nil {
			computeFetcher = e.sentinelSDKFetcherFactory(client, credential)
		}
		remoteCompute, err = e.sentinelCompute.Begin(ctx, computeScope, chatgptwebauth.SentinelComputeInput{
			Format: "conversation", Environment: chatgptwebauth.ComputeEnvironment(sentinelEnvironment), DataBuild: dataBuild,
			Flow: "conversation", Clock: e.now(), SDKURL: sdkResource.URL, SDKSHA256: sdkResource.SHA256, SDKIntegrityRequired: sdkResource.IntegrityRequired,
		}, chatgptwebauth.SentinelComputeHooks{Reader: e.runtimeRand, Now: e.now, Fetcher: computeFetcher})
		if err != nil {
			return chatGPTWebRequirements{}, err
		}
		defer remoteCompute.Close()
		pToken = remoteCompute.RequirementsToken()
	} else {
		pToken, err = chatgptwebauth.BuildConversationRequirementsTokenWithEnvironment(sentinelEnvironment, sources, dataBuild, e.runtimeRand, e.now)
	}
	if err != nil {
		return chatGPTWebRequirements{}, chatGPTWebLocalProtocolError(
			http.StatusBadGateway,
			"build chatgpt web requirements token: "+err.Error(),
		)
	}
	prepare, err := e.readWebPreparation(ctx, client, credential, pToken, setPhase)
	if err != nil {
		return chatGPTWebRequirements{}, err
	}
	sdkFetcher := e.chatGPTWebSentinelSDKFetcher(client, credential)
	if e.sentinelSDKFetcherFactory != nil {
		sdkFetcher = e.sentinelSDKFetcherFactory(client, credential)
	}
	sdkRequest := chatgptwebauth.SentinelSDKRequest{
		BaseURL:           baseURL,
		SDKURL:            sdkResource.URL,
		ScriptSources:     sources,
		ExpectedSHA256:    sdkResource.SHA256,
		IntegrityRequired: sdkResource.IntegrityRequired,
		TransportKey:      chatGPTWebSentinelTransportKey(client),
		Challenge:         prepare,
		RequirementsToken: pToken,
		Environment:       sentinelEnvironment,
		DeviceID:          credential.DeviceID,
		Flow:              "conversation",
		Fetcher:           sdkFetcher,
	}
	var observer helps.ChatGPTWebSentinelObserver
	var observerErr error
	soRequired := requiredJSONFlag(prepare, "so", "required")
	proofToken := ""
	turnstileToken := ""
	if remoteCompute != nil {
		setPhase(cliproxyexecutor.ImagePhaseRequirementsObserver)
		computed, computeErr := remoteCompute.Solve(ctx, chatgptwebauth.ComputeChallenge(prepare, true))
		if computeErr != nil {
			return chatGPTWebRequirements{}, computeErr
		}
		proofToken, turnstileToken = computed.ProofToken, computed.TurnstileToken
		observer = remoteCompute
	} else {
		if e.sentinelRuntime != nil {
			setPhase(cliproxyexecutor.ImagePhaseRequirementsObserver)
			observer, err = e.sentinelRuntime.BeginObserver(ctx, sdkRequest)
			if err != nil {
				if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || (ctx != nil && ctx.Err() != nil) {
					return chatGPTWebRequirements{}, err
				}
				observerErr = err
			}
		}
		if observer != nil {
			defer func() {
				setPhase(cliproxyexecutor.ImagePhaseRequirementsCleanup)
				observer.Close()
			}()
		}
		if requiredJSONFlag(prepare, "proofofwork", "required") {
			setPhase(cliproxyexecutor.ImagePhaseRequirementsProof)
			proof, _ := prepare["proofofwork"].(map[string]any)
			proofToken, err = chatgptwebauth.BuildConversationProofTokenWithEnvironment(
				ctx,
				chatGPTWebAnyString(proof["seed"]),
				chatGPTWebAnyString(proof["difficulty"]),
				sentinelEnvironment, sources, dataBuild, e.runtimeRand, e.now,
			)
			if err != nil {
				if ctx != nil && ctx.Err() != nil {
					return chatGPTWebRequirements{}, ctx.Err()
				}
				return chatGPTWebRequirements{}, chatGPTWebLocalProtocolError(
					http.StatusBadGateway,
					"build chatgpt web proof token: "+err.Error(),
				)
			}
		}
		if requiredJSONFlag(prepare, "turnstile", "required") {
			setPhase(cliproxyexecutor.ImagePhaseRequirementsTurnstile)
			turnstile, _ := prepare["turnstile"].(map[string]any)
			dx := chatGPTWebAnyString(turnstile["dx"])
			if dx == "" {
				return chatGPTWebRequirements{}, chatGPTWebTurnstileProtocolError(
					"ChatGPT Web Turnstile challenge is missing dx",
				)
			}
			goRequest := chatgptwebauth.ConversationTurnstileSolveRequest{
				DX:                dx,
				RequirementsToken: pToken,
				Environment:       sentinelEnvironment,
				Reader:            e.runtimeRand,
				Now:               e.now,
			}
			if e.sentinelRuntime == nil {
				turnstileToken, err = chatgptwebauth.BuildConversationTurnstileTokenWithEnvironment(
					ctx, dx, pToken, sentinelEnvironment, e.runtimeRand, e.now,
				)
			} else {
				turnstileToken, err = e.sentinelRuntime.SolveTurnstile(ctx, goRequest, sdkRequest, observer)
			}
			if err != nil {
				if ctx != nil && ctx.Err() != nil {
					return chatGPTWebRequirements{}, ctx.Err()
				}
				var runtimeErr *chatgptwebauth.SentinelRuntimeError
				if errors.As(err, &runtimeErr) {
					return chatGPTWebRequirements{}, chatGPTWebSentinelRuntimeProtocolError(runtimeErr)
				}
				log.Warn("chatgpt web executor: Turnstile challenge solve failed")
				return chatGPTWebRequirements{}, chatGPTWebTurnstileProtocolError(
					"ChatGPT Web Turnstile challenge could not be solved",
				)
			}
		}
	}
	finalizePath := "/backend-api/sentinel/chat-requirements/finalize"
	setPhase(cliproxyexecutor.ImagePhaseRequirementsFinalize)
	_, finalizeData, err := e.doChatGPTWebJSON(ctx, client, credential, finalizePath, map[string]any{
		"prepare_token": chatGPTWebAnyString(prepare["prepare_token"]),
		"proofofwork":   proofToken,
		"turnstile":     turnstileToken,
	})
	if err != nil {
		return chatGPTWebRequirements{}, classifyWebRequirementsRejection(err, turnstileToken != "", soRequired)
	}
	setPhase(cliproxyexecutor.ImagePhaseRequirementsParse)
	reply, err := decodeWebRequirements(finalizeData, proofToken, turnstileToken)
	if err != nil {
		return chatGPTWebRequirements{}, err
	}
	if reply.SOToken == "" && soRequired {
		if observer == nil {
			if observerErr != nil {
				return chatGPTWebRequirements{}, chatGPTWebSentinelObserverProtocolError(observerErr)
			}
			return chatGPTWebRequirements{}, chatGPTWebSentinelObserverProtocolError(&chatgptwebauth.SentinelRuntimeError{
				Code: "sentinel_session_observer_unavailable",
				Err:  errors.New("Sentinel Session Observer is unavailable"),
			})
		}
		setPhase(cliproxyexecutor.ImagePhaseRequirementsSnapshot)
		reply.SOToken, err = observer.Snapshot(ctx)
		if err != nil {
			if ctx != nil && ctx.Err() != nil {
				return chatGPTWebRequirements{}, ctx.Err()
			}
			return chatGPTWebRequirements{}, chatGPTWebSentinelObserverProtocolError(err)
		}
	}
	return reply, nil
}

// Keep phase accounting and transport ownership outside the decoding logic.
func (e *ChatGPTWebExecutor) readWebBootstrap(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, baseURL string) ([]byte, error) {
	bootstrapPath := "/"
	bootstrapHeaders := e.chatGPTWebHeaders(credential, bootstrapPath, nil)
	var response *fhttp.Response
	var bootstrap []byte
	var err error
	if chatgptwebauth.SentinelComputeScope(ctx) == "images" {
		response, bootstrap, err = e.fetchChatGPTWebImageBootstrap(ctx, client, credential, baseURL+bootstrapPath, bootstrapHeaders)
	} else {
		response, err = e.doChatGPTWebBootstrapRequest(ctx, client, credential, baseURL+bootstrapPath, bootstrapHeaders)
		if err == nil {
			bootstrap, err = readChatGPTWebResponseBody(response, chatGPTWebMaxHTMLBodyBytes)
		}
	}
	if err != nil {
		helps.RecordAPIResponseError(ctx, e.configSnapshot(), err)
		return nil, err
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return nil, newChatGPTWebStatusError(response.StatusCode, bootstrapPath, bootstrap, response.Header)
	}
	return bootstrap, nil
}

func (e *ChatGPTWebExecutor) readWebPreparation(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, pToken string, setPhase func(string)) (map[string]any, error) {
	preparePath := "/backend-api/sentinel/chat-requirements/prepare"
	setPhase(cliproxyexecutor.ImagePhaseRequirementsPrepare)
	_, prepareData, err := e.doChatGPTWebJSON(ctx, client, credential, preparePath, map[string]any{"p": pToken})
	if err != nil {
		return nil, err
	}
	setPhase(cliproxyexecutor.ImagePhaseRequirementsParse)
	var prepare map[string]any
	if err := json.Unmarshal(prepareData, &prepare); err != nil {
		return nil, chatGPTWebLocalProtocolError(
			http.StatusBadGateway,
			"decode chatgpt web requirements prepare: "+err.Error(),
		)
	}
	if requiredJSONFlag(prepare, "arkose", "required") {
		return nil, chatGPTWebLocalProtocolError(
			http.StatusForbidden,
			"chatgpt web requires an unsupported Arkose challenge",
		)
	}
	return prepare, nil
}

func classifyWebRequirementsRejection(err error, submitted, soRequired bool) error {
	if submitted && chatGPTWebTurnstileFinalizeRejection(err) {
		log.WithError(err).Warn("chatgpt web executor: upstream rejected Turnstile token")
		return chatGPTWebTurnstileProtocolError(
			"ChatGPT Web rejected the generated Turnstile token",
		)
	}
	if soRequired && chatGPTWebSentinelFinalizeRejection(err) {
		log.WithError(err).Warn("chatgpt web executor: upstream rejected Session Observer token")
		return chatGPTWebSentinelObserverProtocolError(
			errors.New("ChatGPT Web rejected the generated Session Observer token"),
		)
	}
	return err
}

func decodeWebRequirements(finalizeData []byte, proofToken, turnstileToken string) (chatGPTWebRequirements, error) {
	var finalize map[string]any
	if err := json.Unmarshal(finalizeData, &finalize); err != nil {
		return chatGPTWebRequirements{}, chatGPTWebLocalProtocolError(
			http.StatusBadGateway,
			"decode chatgpt web requirements finalize: "+err.Error(),
		)
	}
	token, _ := finalize["token"].(string)
	token = strings.TrimSpace(token)
	if token == "" {
		return chatGPTWebRequirements{}, chatGPTWebLocalProtocolError(
			http.StatusBadGateway,
			"chatgpt web requirements response is missing token",
		)
	}
	finalizedTurnstileToken := ""
	if value, ok := finalize["turnstile_token"].(string); ok {
		finalizedTurnstileToken = strings.TrimSpace(value)
	}
	if finalizedTurnstileToken == "" {
		finalizedTurnstileToken = turnstileToken
	}
	soToken, _ := finalize["so_token"].(string)
	soToken = strings.TrimSpace(soToken)
	return chatGPTWebRequirements{
		Token:          token,
		ProofToken:     proofToken,
		TurnstileToken: finalizedTurnstileToken,
		SOToken:        soToken,
	}, nil
}

func chatGPTWebSentinelTransportKey(client *chatgptwebauth.Client) string {
	if client == nil {
		return "default"
	}
	persona, _ := json.Marshal(client.Persona())
	digest := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%s\x00%t", client.ProxyURL(), persona, client.TLSOptions().TrustAnchorsEnabled)))
	return fmt.Sprintf("%x", digest[:])
}

func (e *ChatGPTWebExecutor) chatGPTWebSentinelSDKFetcher(client *chatgptwebauth.Client, credential *chatgptwebauth.Credential) chatgptwebauth.SentinelSDKFetcher {
	return func(ctx context.Context, targetURL string, maxBytes int64) ([]byte, string, string, error) {
		if client == nil {
			return nil, "", "", errors.New("chatgpt web SDK client is nil")
		}
		// Source fetches can outlive an individual waiter but must stop when their
		// own shared-fetch context is cancelled.
		var sdkClient *chatgptwebauth.Client
		var errClient error
		if client.RequestScoped() {
			sdkClient, errClient = chatgptwebauth.NewRequestClient(ctx, client.Persona(), client.ProxyURL(), nil, true, client.TLSOptions())
		} else {
			sdkClient, errClient = chatgptwebauth.NewClient(client.Persona(), client.ProxyURL(), nil, client.TLSOptions())
		}
		if errClient != nil {
			return nil, "", "", fmt.Errorf("create cookie-free Sentinel SDK client: %w", errClient)
		}
		defer sdkClient.CloseIdleConnections()
		headers := map[string]string{
			"accept":         "text/javascript,application/javascript;q=0.9,*/*;q=0.1",
			"referer":        e.chatGPTWebBaseURL() + "/",
			"sec-fetch-dest": "script",
			"sec-fetch-mode": "no-cors",
			"sec-fetch-site": "cross-site",
		}
		response, err := e.doChatGPTWebBootstrapRequest(ctx, sdkClient, nil, targetURL, headers)
		if err != nil {
			return nil, "", "", err
		}
		if response.StatusCode < 200 || response.StatusCode >= 300 {
			body := readAndCloseChatGPTWebErrorBody(response.Body)
			return nil, "", "", newChatGPTWebStatusError(response.StatusCode, "/sentinel/sdk.js", body, response.Header)
		}
		if maxBytes < 1 || maxBytes > int64(^uint(0)>>1) {
			_ = response.Body.Close()
			return nil, "", "", errors.New("Sentinel SDK response limit is invalid")
		}
		data, err := readChatGPTWebSuccessBody(response.Body, int(maxBytes))
		contentType := response.Header.Get("Content-Type")
		finalURL := targetURL
		if response.Request != nil && response.Request.URL != nil {
			finalURL = response.Request.URL.String()
		}
		if errClose := response.Body.Close(); err == nil && errClose != nil {
			err = errClose
		}
		return data, contentType, finalURL, err
	}
}

func chatGPTWebSentinelRuntimeProtocolError(err error) statusErr {
	code := "sentinel_sdk_unavailable"
	statusCode := http.StatusServiceUnavailable
	message := "ChatGPT Web Sentinel SDK is temporarily unavailable"
	var runtimeErr *chatgptwebauth.SentinelRuntimeError
	var retryAfter *time.Duration
	if errors.As(err, &runtimeErr) {
		if strings.TrimSpace(runtimeErr.Code) != "" {
			code = strings.TrimSpace(runtimeErr.Code)
		}
		if runtimeErr.RetryAfter > 0 {
			value := runtimeErr.RetryAfter
			retryAfter = &value
		}
	}
	if code == "sentinel_session_observer_unavailable" {
		statusCode = http.StatusBadGateway
		message = "ChatGPT Web Sentinel Session Observer is temporarily unavailable"
	}
	payload, marshalErr := json.Marshal(map[string]any{
		"error": map[string]any{
			"message": message,
			"type":    "upstream_protocol_error",
			"code":    code,
		},
	})
	if marshalErr != nil {
		payload = []byte(code)
	}
	return statusErr{
		code:           statusCode,
		msg:            string(payload),
		retryAfter:     retryAfter,
		skipAuthResult: true,
	}
}

func chatGPTWebSentinelObserverProtocolError(err error) statusErr {
	var runtimeErr *chatgptwebauth.SentinelRuntimeError
	if errors.As(err, &runtimeErr) && strings.TrimSpace(runtimeErr.Code) == "sentinel_sdk_busy" {
		return chatGPTWebSentinelRuntimeProtocolError(err)
	}
	retryAfter := time.Duration(0)
	if runtimeErr != nil {
		retryAfter = runtimeErr.RetryAfter
	}
	return chatGPTWebSentinelRuntimeProtocolError(&chatgptwebauth.SentinelRuntimeError{
		Code:       "sentinel_session_observer_unavailable",
		RetryAfter: retryAfter,
		Err:        err,
	})
}

func chatGPTWebTurnstileFinalizeRejection(err error) bool {
	var upstreamErr chatGPTWebHTTPError
	if errors.As(err, &upstreamErr) && upstreamErr.turnstileFinalizeRejection {
		return true
	}
	var status interface{ StatusCode() int }
	if !errors.As(err, &status) {
		return false
	}
	if status.StatusCode() != http.StatusBadRequest && status.StatusCode() != http.StatusForbidden {
		return false
	}
	return strings.Contains(strings.ToLower(err.Error()), "turnstile")
}

func chatGPTWebSentinelFinalizeRejection(err error) bool {
	var upstreamErr chatGPTWebHTTPError
	if errors.As(err, &upstreamErr) && upstreamErr.sentinelFinalizeRejection {
		return true
	}
	var status interface{ StatusCode() int }
	if !errors.As(err, &status) {
		return false
	}
	if status.StatusCode() != http.StatusBadRequest && status.StatusCode() != http.StatusForbidden {
		return false
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "sentinel") || strings.Contains(lower, "session observer") ||
		strings.Contains(lower, "so_token") || strings.Contains(lower, "so-token")
}
