package executor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	fhttp "github.com/bogdanfinn/fhttp"
	fhttptrace "github.com/bogdanfinn/fhttp/httptrace"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/imagetasks"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/gjson"
)

func (e *ChatGPTWebExecutor) fetchChatGPTWebImageBootstrap(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, target string, headers map[string]string) (*fhttp.Response, []byte, error) {
	policy, _ := cliproxyexecutor.ImageBootstrapPolicyFromContext(ctx)
	for attempt := 0; ; attempt++ {
		if ctx.Err() != nil {
			return nil, nil, cliproxyexecutor.ImageRequestContextError(ctx, context.Cause(ctx))
		}
		if attempt > 0 {
			imagetasks.SetStage(ctx, cliproxyexecutor.ImagePhaseBootstrapRetryWait)
			started := time.Now()
			timer := time.NewTimer(helps.ChatGPTWebBootstrapRetryDelay(attempt))
			select {
			case <-ctx.Done():
				timer.Stop()
				cliproxyexecutor.ObserveRequestPhaseContext(ctx, cliproxyexecutor.ImagePhaseBootstrapRetryWait, started)
				return nil, nil, cliproxyexecutor.ImageRequestContextError(ctx, context.Cause(ctx))
			case <-timer.C:
			}
			cliproxyexecutor.ObserveRequestPhaseContext(ctx, cliproxyexecutor.ImagePhaseBootstrapRetryWait, started)
		}
		if ctx.Err() != nil {
			return nil, nil, cliproxyexecutor.ImageRequestContextError(ctx, context.Cause(ctx))
		}
		helps.RequestImageResources(ctx).Admissions.ObserveBootstrapAttempt(attempt > 0)
		if handle := imagetasks.FromContext(ctx); handle != nil {
			handle.SetBootstrapAttempt(attempt+1, policy.Retries+1)
		}
		response, body, err, timedOut := func() (*fhttp.Response, []byte, error, bool) {
			attemptCtx := ctx
			cancel := func() {}
			if policy.Timeout > 0 {
				attemptCtx, cancel = context.WithTimeout(ctx, policy.Timeout)
			}
			defer cancel()
			attemptClient := client
			if policy.Enabled() {
				var errClient error
				attemptClient, errClient = client.NewBootstrapAttempt(attemptCtx)
				if errClient != nil {
					return nil, nil, errClient, false
				}
				defer func() { attemptClient.CloseActiveAcquisitionConnections(); attemptClient.CloseIdleConnections() }()
			}
			response, errRequest := e.doChatGPTWebBootstrapRequest(attemptCtx, attemptClient, credential, target, headers, true)
			var body []byte
			if errRequest == nil {
				imagetasks.SetStage(ctx, cliproxyexecutor.ImagePhaseBootstrapBody)
				started := time.Now()
				body, errRequest = readChatGPTWebResponseBody(response, chatGPTWebMaxHTMLBodyBytes)
				cliproxyexecutor.ObserveRequestPhaseContext(ctx, cliproxyexecutor.ImagePhaseBootstrapBody, started)
			}
			timedOut := policy.Timeout > 0 && errors.Is(attemptCtx.Err(), context.DeadlineExceeded) && ctx.Err() == nil
			if timedOut {
				helps.RequestImageResources(ctx).Admissions.ObserveBootstrapTimeout()
			}
			// A received HTTP rejection keeps its existing classification, even if
			// its error body could not be read before the phase deadline.
			if response != nil && (response.StatusCode < 200 || response.StatusCode >= 300) {
				return response, body, errRequest, false
			}
			if timedOut {
				errRequest = errors.Join(context.DeadlineExceeded, errRequest)
			}
			return response, body, errRequest, timedOut
		}()
		if ctx.Err() != nil {
			return nil, nil, cliproxyexecutor.ImageRequestContextError(ctx, context.Cause(ctx))
		}
		if err == nil {
			if attempt > 0 && response.StatusCode >= 200 && response.StatusCode < 300 {
				helps.RequestImageResources(ctx).Admissions.ObserveBootstrapRetrySuccess()
			}
			return response, body, nil
		}
		if !policy.Enabled() || !helps.ChatGPTWebBootstrapRetryable(err) {
			return response, body, err
		}
		if attempt >= policy.Retries {
			return nil, nil, &cliproxyexecutor.ImageBootstrapError{Cause: chatGPTWebTransportDiagnosticError(err, target), Timeout: timedOut}
		}
	}
}

func (e *ChatGPTWebExecutor) doChatGPTWebBootstrapRequest(
	ctx context.Context,
	client *chatgptwebauth.Client,
	credential *chatgptwebauth.Credential,
	targetURL string,
	headers map[string]string,
	observeBootstrap ...bool,
) (*fhttp.Response, error) {
	if client == nil {
		return nil, errors.New("chatgpt web bootstrap client is nil")
	}
	originalURL, err := url.Parse(strings.TrimSpace(targetURL))
	if err != nil || originalURL == nil || originalURL.Scheme == "" || originalURL.Host == "" {
		return nil, errors.New("chatgpt web bootstrap URL is invalid")
	}
	currentURL := originalURL
	observe := len(observeBootstrap) > 0 && observeBootstrap[0]
	for redirects := 0; ; redirects++ {
		started := time.Now()
		if observe {
			imagetasks.SetStage(ctx, cliproxyexecutor.ImagePhaseBootstrapHTTP)
		}
		e.recordChatGPTWebRequest(ctx, credential, http.MethodGet, currentURL.String(), headers, nil)
		response, errRequest := client.DoNoRedirectStream(ctx, http.MethodGet, currentURL.String(), headers, nil)
		if observe {
			cliproxyexecutor.ObserveRequestPhaseContext(ctx, cliproxyexecutor.ImagePhaseBootstrapHTTP, started)
		}
		if errRequest != nil {
			return nil, chatGPTWebTransportDiagnosticError(errRequest, currentURL.String())
		}
		helps.RecordAPIResponseMetadata(ctx, e.configSnapshot(), response.StatusCode, chatGPTWebResponseLogHeaders(response.Header))
		if !chatGPTWebBootstrapRedirectStatus(response.StatusCode) {
			return response, nil
		}
		location := strings.TrimSpace(response.Header.Get("Location"))
		if location == "" {
			return response, nil
		}
		nextURL, errLocation := currentURL.Parse(location)
		if errLocation != nil || !sameChatGPTWebAssetOrigin(originalURL, nextURL) {
			return response, nil
		}
		if redirects >= chatGPTWebMaxBootstrapRedirects {
			_ = response.Body.Close()
			return nil, fmt.Errorf("chatgpt web redirect chain exceeds %d hops", chatGPTWebMaxBootstrapRedirects)
		}
		started = time.Now()
		if observe {
			imagetasks.SetStage(ctx, cliproxyexecutor.ImagePhaseBootstrapBody)
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, chatGPTWebMaxErrorBodyBytes))
		if observe {
			cliproxyexecutor.ObserveRequestPhaseContext(ctx, cliproxyexecutor.ImagePhaseBootstrapBody, started)
		}
		if errClose := response.Body.Close(); errClose != nil {
			return nil, fmt.Errorf("close chatgpt web bootstrap redirect response: %w", errClose)
		}
		currentURL = nextURL
	}
}

func chatGPTWebBootstrapRedirectStatus(status int) bool {
	switch status {
	case http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther,
		http.StatusTemporaryRedirect, http.StatusPermanentRedirect:
		return true
	default:
		return false
	}
}

func (e *ChatGPTWebExecutor) doChatGPTWebJSON(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, path string, body any) (*fhttp.Response, []byte, error) {
	return e.doChatGPTWebJSONWithMaxBody(ctx, client, credential, path, body, chatGPTWebMaxJSONBodyBytes)
}

func (e *ChatGPTWebExecutor) doChatGPTWebJSONWithMaxBody(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, path string, body any, maxBodyBytes int) (*fhttp.Response, []byte, error) {
	headers := e.chatGPTWebHeaders(credential, path, map[string]string{
		"accept":       "application/json",
		"content-type": "application/json",
	})
	return e.doChatGPTWebJSONWithHeadersAndMaxBody(ctx, client, credential, path, headers, body, maxBodyBytes)
}

func (e *ChatGPTWebExecutor) doChatGPTWebJSONWithHeaders(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, path string, headers map[string]string, body any) (*fhttp.Response, []byte, error) {
	return e.doChatGPTWebJSONWithHeadersAndMaxBody(ctx, client, credential, path, headers, body, chatGPTWebMaxJSONBodyBytes)
}

func (e *ChatGPTWebExecutor) doChatGPTWebJSONWithHeadersAndMaxBody(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, path string, headers map[string]string, body any, maxBodyBytes int) (*fhttp.Response, []byte, error) {
	payload, _ := json.Marshal(body)
	e.recordChatGPTWebRequest(ctx, credential, http.MethodPost, path, headers, payload)
	response, err := client.DoJSONStream(ctx, http.MethodPost, e.chatGPTWebBaseURL()+path, headers, body)
	if err != nil {
		helps.RecordAPIResponseError(ctx, e.configSnapshot(), err)
		return nil, nil, chatGPTWebTransportDiagnosticError(err, path)
	}
	helps.RecordAPIResponseMetadata(ctx, e.configSnapshot(), response.StatusCode, chatGPTWebResponseLogHeaders(response.Header))
	data, err := readChatGPTWebResponseBody(response, maxBodyBytes)
	if err != nil {
		helps.RecordAPIResponseError(ctx, e.configSnapshot(), err)
		return response, nil, chatGPTWebTransportDiagnosticError(err, path)
	}
	sanitizedData := chatGPTWebResponseLogBody(path, data)
	helps.AppendAPIResponseChunk(ctx, e.configSnapshot(), sanitizedData)
	if challengeErr := newChatGPTWebChallengeResponseError(response.StatusCode, path, data, response.Header); challengeErr != nil {
		return response, data, challengeErr
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return response, data, newChatGPTWebStatusError(response.StatusCode, path, data, response.Header)
	}
	return response, data, nil
}

func (e *ChatGPTWebExecutor) doChatGPTWebJSONStream(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, path string, headers map[string]string, body any) (*fhttp.Response, error) {
	payload, _ := json.Marshal(body)
	e.recordChatGPTWebRequest(ctx, credential, http.MethodPost, path, headers, payload)
	traceCtx := ctx
	if traceCtx == nil {
		traceCtx = context.Background()
	}
	var requestWritten atomic.Bool
	traceCtx = fhttptrace.WithClientTrace(traceCtx, &fhttptrace.ClientTrace{
		WroteRequest: func(fhttptrace.WroteRequestInfo) {
			requestWritten.Store(true)
		},
	})
	response, err := client.DoJSONStream(traceCtx, http.MethodPost, e.chatGPTWebBaseURL()+path, headers, body)
	if err != nil {
		helps.RecordAPIResponseError(ctx, e.configSnapshot(), err)
		if requestWritten.Load() {
			err = chatGPTWebCommittedRequestError(ctx, err)
		}
		return nil, chatGPTWebTransportDiagnosticError(err, path)
	}
	helps.RecordAPIResponseMetadata(ctx, e.configSnapshot(), response.StatusCode, chatGPTWebResponseLogHeaders(response.Header))
	if challengeErr := newChatGPTWebChallengeResponseError(response.StatusCode, path, nil, response.Header); challengeErr != nil {
		data := readAndCloseChatGPTWebErrorBody(response.Body)
		challengeErr = newChatGPTWebChallengeResponseError(response.StatusCode, path, data, response.Header)
		return nil, challengeErr
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		data := readAndCloseChatGPTWebErrorBody(response.Body)
		sanitizedData := chatGPTWebResponseLogBody(path, data)
		helps.AppendAPIResponseChunk(ctx, e.configSnapshot(), sanitizedData)
		return nil, newChatGPTWebStatusError(response.StatusCode, path, data, response.Header)
	}
	wrapChatGPTWebChallengeInspectingBody(response, path)
	return response, nil
}

func wrapChatGPTWebChallengeInspectingBody(response *fhttp.Response, path string) {
	if response == nil || response.Body == nil || response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		return
	}
	contentType := strings.ToLower(strings.TrimSpace(response.Header.Get("Content-Type")))
	cfMitigated := strings.ToLower(strings.TrimSpace(response.Header.Get("cf-mitigated")))
	if !strings.Contains(contentType, "text/html") && (cfMitigated == "" || cfMitigated == "none") {
		return
	}
	response.Body = &chatGPTWebChallengeInspectingBody{
		ReadCloser: response.Body,
		status:     response.StatusCode,
		path:       path,
		headers:    response.Header,
	}
}

func chatGPTWebStreamChallengeError(response *fhttp.Response) error {
	if response == nil {
		return nil
	}
	body, ok := response.Body.(*chatGPTWebChallengeInspectingBody)
	if !ok {
		return nil
	}
	return body.challengeError()
}

func readChatGPTWebResponseBody(response *fhttp.Response, maxSuccessBytes int) ([]byte, error) {
	if response == nil || response.Body == nil {
		return nil, errors.New("chatgpt web response body is nil")
	}
	if response.StatusCode >= 200 && response.StatusCode < 300 &&
		response.ContentLength > int64(maxSuccessBytes) {
		_ = response.Body.Close()
		return nil, chatGPTWebResponseBodyLimitError(maxSuccessBytes)
	}
	var (
		payload []byte
		errRead error
	)
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return readAndCloseChatGPTWebErrorBody(response.Body), nil
	} else {
		payload, errRead = readChatGPTWebSuccessBody(response.Body, maxSuccessBytes)
	}
	errClose := response.Body.Close()
	if errRead != nil {
		return nil, errRead
	}
	if errClose != nil {
		return nil, fmt.Errorf("close chatgpt web response body: %w", errClose)
	}
	return payload, nil
}

func readAndCloseChatGPTWebErrorBody(body io.ReadCloser) []byte {
	if body == nil {
		return []byte("<upstream-error-body-unavailable>")
	}
	payload, errRead := readChatGPTWebErrorBody(body)
	_ = body.Close()
	if errRead != nil {
		return []byte("<upstream-error-body-unavailable>")
	}
	return payload
}

func readChatGPTWebSuccessBody(body io.Reader, maxBytes int) ([]byte, error) {
	if body == nil {
		return nil, errors.New("chatgpt web response body is nil")
	}
	if maxBytes < 1 {
		return nil, errors.New("chatgpt web response body limit is invalid")
	}
	payload, err := io.ReadAll(io.LimitReader(body, int64(maxBytes)+1))
	if err != nil {
		return nil, fmt.Errorf("read chatgpt web response body: %w", err)
	}
	if len(payload) > maxBytes {
		return nil, chatGPTWebResponseBodyLimitError(maxBytes)
	}
	return payload, nil
}

func chatGPTWebResponseBodyLimitError(maxBytes int) error {
	return statusErr{
		code:           http.StatusBadGateway,
		msg:            fmt.Sprintf("chatgpt web response body exceeds %d bytes", maxBytes),
		skipAuthResult: true,
	}
}

func readChatGPTWebErrorBody(body io.Reader) ([]byte, error) {
	if body == nil {
		return nil, errors.New("chatgpt web response body is nil")
	}
	payload, err := io.ReadAll(io.LimitReader(body, chatGPTWebMaxErrorBodyBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read chatgpt web error body: %w", err)
	}
	if len(payload) > chatGPTWebMaxErrorBodyBytes {
		return []byte("<upstream-error-body-truncated>"), nil
	}
	return payload, nil
}

func consumeChatGPTWebConversation(ctx context.Context, body io.Reader, accumulator *helps.ChatGPTWebConversationAccumulator, onDelta func(string) bool) error {
	decoder := helps.NewChatGPTWebSSEDecoder(chatGPTWebSSEMaxFrameBytes)
	buffer := make([]byte, 32<<10)
	applyPayload := func(payload []byte) (bool, error) {
		eventType := normalizeChatGPTWebErrorClassification(gjson.GetBytes(payload, "type").String())
		eventCode := normalizeChatGPTWebErrorClassification(gjson.GetBytes(payload, "code").String())
		if gjson.GetBytes(payload, "error").Exists() || eventType == "error" ||
			eventCode == "account_deleted" || eventCode == "account_deactivated" {
			if authError := chatgptwebauth.ClassifyPermanentAccountResponse(http.StatusForbidden, payload); authError != nil {
				return false, newChatGPTWebStatusError(http.StatusForbidden, "/backend-api/conversation", payload, nil)
			}
		}
		delta, done, err := accumulator.Apply(payload)
		if err != nil {
			return false, err
		}
		if delta != "" && onDelta != nil && !onDelta(delta) {
			if ctx != nil && ctx.Err() != nil {
				return false, ctx.Err()
			}
			return false, context.Canceled
		}
		return done, nil
	}
	for {
		count, errRead := body.Read(buffer)
		if count > 0 {
			payloads, err := decoder.Feed(buffer[:count], false)
			if err != nil {
				return err
			}
			for _, payload := range payloads {
				done, err := applyPayload(payload)
				if err != nil {
					return err
				}
				if done {
					return nil
				}
			}
		}
		if errRead != nil {
			if !errors.Is(errRead, io.EOF) {
				return errRead
			}
			payloads, err := decoder.Feed(nil, true)
			if err != nil {
				return err
			}
			for _, payload := range payloads {
				done, errApply := applyPayload(payload)
				if errApply != nil {
					return errApply
				}
				if done {
					return nil
				}
			}
			return helps.IncompleteStreamError("chatgpt web")
		}
	}
}
