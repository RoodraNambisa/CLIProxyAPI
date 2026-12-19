package helps

import (
	"bytes"
	"context"
	"net/http"
	"strings"

	codexauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/codexvideo"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/jsondoc"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

// FrameCodexVideoSSE terminates a translated line when the downstream handler
// expects complete SSE frames. The bridge has already suppressed private events.
func FrameCodexVideoSSE(line []byte) []byte {
	if len(line) == 0 {
		return nil
	}
	if data, ok := bytes.CutPrefix(line, []byte("data:")); ok {
		data = bytes.TrimSpace(data)
		if kind := gjson.GetBytes(data, "type").Str; kind != "" && !strings.ContainsAny(kind, "\r\n\x00") {
			return common.AppendSSEEventBytes(nil, kind, data, 2)
		}
	}
	return append(line, '\n', '\n')
}

// SanitizeCodexVideoFailure projects both error representations after the
// transport classified the original status, quota scope and retry hints.
func SanitizeCodexVideoFailure(bridge *codexvideo.ClientBridge, message, body *string) {
	if bridge == nil {
		return
	}
	*message = string(bridge.SanitizeError([]byte(*message)))
	if *body != "" {
		*body = string(bridge.SanitizeError([]byte(*body)))
	}
}

// PrepareCodexVideo leaves API-key traffic in the public Responses format.
// An official OAuth connection needs a stateless bridge for client tools.
// Staged uploads are reserved for Execute's bounded, account-bound loop.
func PrepareCodexVideo(ctx context.Context, cfg *config.Config, auth *coreauth.Auth, req *core.Request, opts *core.Options) (*codexvideo.ClientBridge, error) {
	if codexvideo.File(ctx) != nil {
		return nil, codexvideo.ErrUnsupported
	}
	if opts.SourceFormat != translator.FormatOpenAIResponse && opts.SourceFormat != translator.FormatCodex {
		return nil, nil
	}
	mode := codexvideo.Inspect(req.Payload)
	if mode == codexvideo.None {
		return nil, nil
	}
	if opts.Alt != "" || mode == codexvideo.Invalid || mode == codexvideo.Staged {
		return nil, codexvideo.ErrUnsupported
	}
	if codexUsesAPIKeyAuth(auth) {
		return nil, nil
	}
	if mode != codexvideo.Client || !coreauth.IsOfficialCodexVideoOAuth(auth, cfg) {
		return nil, codexvideo.ErrUnsupported
	}
	payload, bridge, err := codexvideo.PrepareClient(req.Payload)
	if err != nil {
		return nil, err
	}
	if bridge == nil {
		return nil, codexvideo.ErrUnsupported
	}
	req.Payload, opts.OriginalRequest = payload, payload
	return bridge, nil
}

// ValidateCodexVideo checks what will actually be sent, after all request
// policies and header overrides. Do not re-insert anything a policy removed.
func ValidateCodexVideo(ctx context.Context, auth *coreauth.Auth, req core.Request, opts core.Options, httpReq *http.Request, final []byte, turn *codexvideo.Turn, bridge *codexvideo.ClientBridge) error {
	if turn != nil {
		token, _ := auth.Metadata["access_token"].(string)
		if httpReq == nil || !videoDestination(httpReq, token, codexauth.EffectiveRequestAccountID(auth.Metadata), auth.Attributes) {
			return codexvideo.ErrUnsupported
		}
		if err := turn.Prepare(ctx, jsondoc.NewDoc(final)); err != nil {
			return err
		}
		// The user requested the final answer. Do not retain the extracted
		// frames in a temporary request capture as a side effect of inference.
		*httpReq = *httpReq.WithContext(requestcapture.WithoutHTTPAttempt(httpReq.Context()))
		return nil
	}
	if bridge != nil {
		return bridge.Validate(final)
	}
	if (opts.SourceFormat == translator.FormatOpenAIResponse || opts.SourceFormat == translator.FormatCodex) && codexUsesAPIKeyAuth(auth) && codexvideo.Inspect(req.Payload) != codexvideo.None {
		return codexvideo.ValidateNative(req.Payload, final)
	}
	return nil
}

func videoDestination(req *http.Request, token, account string, attrs map[string]string) bool {
	if req.URL == nil || req.URL.String() != config.DefaultCodexBaseURL+"/responses" || (req.Host != "" && !strings.EqualFold(req.Host, req.URL.Host)) ||
		strings.TrimSpace(token) == "" || strings.TrimSpace(account) == "" {
		return false
	}
	// Normal OAuth header generation overwrites explicit Authorization
	// settings. Fail closed on conflicting identities before uploading data.
	for k, value := range attrs {
		if strings.EqualFold(k, "header:Authorization") && strings.TrimSpace(value) != "Bearer "+token {
			return false
		}
	}
	// Reject duplicate fields even if a non-canonical header name was used.
	authCount, accountCount := 0, 0
	for k, v := range req.Header {
		switch {
		case strings.EqualFold(k, "Authorization"):
			if len(v) != 1 || v[0] != "Bearer "+token {
				return false
			}
			authCount++
		case strings.EqualFold(k, "Chatgpt-Account-Id"):
			if len(v) != 1 || v[0] != account {
				return false
			}
			accountCount++
		case strings.EqualFold(k, "Host"):
			if len(v) != 1 || !strings.EqualFold(v[0], req.URL.Host) {
				return false
			}
		}
	}
	return authCount == 1 && accountCount == 1
}

// VideoHTTPClient copies the client so disabling redirects only affects
// the active video exchange. Keep the selected transport, proxy and limits.
func VideoHTTPClient(client *http.Client) *http.Client {
	c := *client
	c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &c
}

// AddVideoRoundUsage sums completed (not cumulative) upstream responses.
// Optional modality counters keep absent and reported zero distinct.
func AddVideoRoundUsage(total *usage.Detail, payload []byte) {
	d := ParseOpenAIUsage(payload)
	total.InputTokens += d.InputTokens
	total.OutputTokens += d.OutputTokens
	total.TotalTokens += d.TotalTokens
	total.ReasoningTokens += d.ReasoningTokens
	total.CachedTokens += d.CachedTokens
	total.CacheCreationTokens += d.CacheCreationTokens
	preserveResponseMetadata(&d, *total)
	total.ResponseModel = d.ResponseModel
	total.ResponseServiceTier = d.ResponseServiceTier
	add := func(dst **int64, src *int64) {
		if src == nil {
			return
		}
		if *dst == nil {
			*dst = src
		} else {
			**dst += *src
		}
	}
	add(&total.TextInputTokens, d.TextInputTokens)
	add(&total.ImageInputTokens, d.ImageInputTokens)
	add(&total.AudioInputTokens, d.AudioInputTokens)
	add(&total.CachedTextTokens, d.CachedTextTokens)
	add(&total.CachedImageTokens, d.CachedImageTokens)
	add(&total.CachedAudioTokens, d.CachedAudioTokens)
	add(&total.TextOutputTokens, d.TextOutputTokens)
	add(&total.ImageOutputTokens, d.ImageOutputTokens)
	add(&total.AudioOutputTokens, d.AudioOutputTokens)
}
