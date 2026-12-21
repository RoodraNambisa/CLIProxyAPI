package executor

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/client/musecode"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	x "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	tr "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

func (*MetaExecutor) RequestToFormat(x.Request, x.Options) tr.Format { return tr.FormatCodex }

type metaAttempt struct {
	req x.Request

	original, body []byte
	client         tr.Format
	reporter       *helps.UsageReporter
	response       *http.Response
}

func (e *MetaExecutor) prepareMeta(a *auth.Auth, req x.Request, opts x.Options) (*metaAttempt, error) {
	if opts.Alt == "responses/compact" {
		return nil, statusErr{code: 501, msg: "/responses/compact not supported"}
	}
	model := thinking.ParseSuffix(req.Model).ModelName
	p := &metaAttempt{req: req, original: opts.OriginalRequest, client: x.ResponseFormatOrSource(opts)}
	if len(p.original) == 0 {
		p.original = req.Payload
	}
	if p.client == "" {
		p.client = tr.FormatOpenAIResponse
	}
	from := opts.SourceFormat
	convert := func(raw []byte) ([]byte, error) {
		body := raw
		if from != "" && from != tr.FormatOpenAIResponse && from != tr.FormatCodex {
			if !tr.HasRequestTransformer(from, tr.FormatCodex) {
				return nil, statusErr{code: 400, msg: "meta: unsupported input protocol"}
			}
			var err error
			body, err = tr.TranslateRequestChecked(from, tr.FormatCodex, model, raw, true)
			if err != nil {
				return nil, err
			}
			if from == tr.FormatOpenAI {
				body = helps.RestoreMetaAudio(body, raw)
			}
		}
		return helps.NormalizeMetaRequest(body, raw, model), nil
	}
	wire, err := convert(req.Payload)
	if err != nil {
		return nil, err
	}
	original := wire
	if !bytes.Equal(p.original, req.Payload) {
		if original, err = convert(p.original); err != nil {
			return nil, err
		}
	}
	info := a.ModelCatalog().LookupModelInfo(model, "meta")
	if info == nil {
		for _, m := range registry.GetMetaModels() {
			if m.ID == model {
				info = m
				break
			}
		}
	}
	summary := helps.RequestSummaryConfig(wire, req, opts, from.String(), "codex")
	wire, err = thinking.ApplyThinkingWithModelInfoAndSummary(wire, req.Payload, req.Model, from.String(), "codex", "meta", info, summary)
	if err != nil {
		return nil, err
	}
	wire = helps.EnsureMetaMuseToolNamespace(helps.SanitizeMetaWebSearchTools(normalizeCodexInstructions(wire)))
	p.body = helps.ApplyPayloadConfigWithRequest(e.cfg, model, "meta", from.String(), "", wire, original, helps.PayloadRequestedModel(opts, req.Model), helps.PayloadRequestPath(opts), opts.Headers)
	return p, nil
}

func (e *MetaExecutor) openMeta(ctx context.Context, a *auth.Auth, req x.Request, opts x.Options, stream bool) (*metaAttempt, error) {
	p, err := e.prepareMeta(a, req, opts)
	if err != nil {
		return nil, err
	}
	account, err := e.ensureAuth(ctx, a)
	if err != nil {
		return nil, err
	}
	base, token := metaCreds(account)
	target := strings.TrimRight(base, "/") + "/responses"
	wire, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(p.body))
	if err != nil {
		return nil, err
	}
	applyMetaAPIHeaders(wire, account, token, true, opts.Headers, gjson.GetBytes(p.body, "model").String())
	p.reporter = helps.NewExecutorUsageReporter(ctx, e, thinking.ParseSuffix(req.Model).ModelName, account, stream)
	p.reporter.SetTranslatedReasoningEffort(p.body, "codex")
	headers := wire.Header.Clone()
	headers.Del("Authorization")
	helps.RecordAPIRequest(ctx, e.cfg, helps.UpstreamRequestLog{URL: target, Method: http.MethodPost, Headers: headers, Body: p.body, Provider: e.Identifier(), AuthID: account.ID, AuthLabel: account.Label})
	client := p.reporter.TrackHTTPClient(helps.MetaClient(ctx, e.cfg, account))
	p.response, err = requestcapture.TrackHTTP(client, wire, nil).Do(wire)
	if err != nil {
		helps.RecordAPIResponseError(ctx, e.cfg, err)
		p.reporter.PublishFailure(ctx, err)
		return nil, err
	}
	resp := p.response
	helps.RecordAPIResponseMetadata(ctx, e.cfg, resp.StatusCode, resp.Header.Clone())
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		defer p.close()
		raw, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		if readErr != nil {
			err = readErr
		} else {
			err = wrapMetaUpstreamError(resp.StatusCode, raw, resp.Header)
		}
		p.reporter.PublishFailure(ctx, err)
		return nil, err
	}
	return p, nil
}

func (p *metaAttempt) close() {
	if err := p.response.Body.Close(); err != nil {
		log.Debug("meta: response close failed")
	}
}

func (e *MetaExecutor) Execute(ctx context.Context, a *auth.Auth, req x.Request, opts x.Options) (resp x.Response, err error) {
	if opts.SourceFormat == musecode.Format {
		return e.executeMuseCode(ctx, a, req, opts)
	}
	p, err := e.openMeta(ctx, a, req, opts, false)
	if err != nil {
		return resp, err
	}
	defer p.close()
	defer p.reporter.TrackFailure(ctx, &err)
	terminal, err := e.readMeta(ctx, p, nil)
	if err != nil {
		return resp, err
	}
	var state any
	out := tr.TranslateNonStream(ctx, tr.FormatCodex, p.client, req.Model, p.original, p.body, terminal, &state)
	if len(out) == 0 {
		return resp, statusErr{code: 502, msg: "meta: no translated response"}
	}
	if p.client == tr.FormatOpenAIResponse {
		out = helps.EnsureResponsesUsageDetails(out)
	}
	p.reporter.EnsurePublished(ctx)
	return x.Response{Payload: out, Headers: p.response.Header.Clone()}, nil
}

func (e *MetaExecutor) ExecuteStream(ctx context.Context, a *auth.Auth, req x.Request, opts x.Options) (*x.StreamResult, error) {
	p, err := e.openMeta(ctx, a, req, opts, true)
	if err != nil {
		return nil, err
	}
	out := make(chan x.StreamChunk)
	go func() {
		defer close(out)
		defer p.close()
		_, errRead := e.readMeta(ctx, p, out)
		if errRead != nil {
			p.reporter.PublishFailure(ctx, errRead)
			select {
			case out <- x.StreamChunk{Err: errRead}:
			case <-ctx.Done():
			}
			return
		}
		p.reporter.EnsurePublished(ctx)
	}()
	return &x.StreamResult{Headers: p.response.Header.Clone(), Chunks: out}, nil
}

// Both client modes consume the same upstream SSE stream. Stop on its terminal
// event so a persistent connection cannot delay the last chunk or usage record.
func (e *MetaExecutor) readMeta(ctx context.Context, p *metaAttempt, out chan<- x.StreamChunk) ([]byte, error) {
	scanner := bufio.NewScanner(p.response.Body)
	scanner.Buffer(nil, codexSSEMaxFrameBytes)
	var state any
	items := make(map[int64][]byte)
	var fallback [][]byte
	var storedBytes int
	var eventName string
	var flat []byte
	for scanner.Scan() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			eventName = ""
			continue
		}
		if value, ok := bytes.CutPrefix(line, metaEventTag); ok {
			eventName = string(bytes.TrimSpace(value))
			continue
		}
		data, sse := bytes.CutPrefix(line, dataTag)
		if !sse {
			if line[0] != '{' && flat == nil {
				continue
			}
			if len(flat)+len(line) > codexSSEMaxFrameBytes {
				return nil, statusErr{code: 502, msg: "meta: response too large"}
			}
			flat = append(flat, line...)
			if !gjson.ValidBytes(flat) {
				continue
			}
			data = flat
		}
		data = bytes.TrimSpace(data)
		if len(data) == 0 || bytes.Equal(data, []byte("[DONE]")) {
			continue
		}
		typ := gjson.GetBytes(data, "type").String()
		if isMetaSubscriptionUsageEvent(typ, data) || typ == "" && eventName == metaSubscriptionUsageEventType {
			eventName = ""
			continue
		}
		if !gjson.ValidBytes(data) {
			return nil, statusErr{code: 502, msg: "meta: invalid event data"}
		}
		if typ == "" && eventName != "" {
			typ = eventName
			data, _ = sjson.SetBytes(data, "type", typ)
		}
		eventName = ""
		if err := metaStreamEventError(data, typ, p.response.Header); err != nil {
			detail, ok := helps.ParseCodexUsage(data)
			if !ok {
				detail = helps.ParseOpenAIUsage(data)
			}
			p.reporter.PublishFailureWithUsage(ctx, detail, err)
			return nil, err
		}
		if typ == "" {
			if wrapped, ok := metaAsCompletedEvent(data); ok {
				data = wrapped
				typ = "response.completed"
			}
		}
		if typ == "response.output_item.done" {
			storedBytes += len(data)
			if storedBytes > codexSSEMaxFrameBytes {
				return nil, statusErr{code: 502, msg: "meta: output items too large"}
			}
			collectCodexOutputItemDone(data, items, &fallback)
		}
		terminal := isMetaTerminalResponseEvent(typ)
		if terminal {
			data = patchCodexCompletedOutput(data, items, fallback)
			if out == nil || p.client != tr.FormatOpenAIResponse {
				typ, data = normalizeMetaTerminalEventForTranslation(data, typ)
			}
		}
		if detail, ok := helps.ParseCodexUsage(data); ok {
			p.reporter.Observe(detail)
		}
		helps.AppendAPIResponseChunk(ctx, e.cfg, data)
		if out != nil {
			var frames [][]byte
			if p.client == tr.FormatOpenAIResponse || p.client == tr.FormatCodex {
				frames = [][]byte{common.SSEEventData(typ, data)}
			} else {
				frames = tr.TranslateStream(ctx, tr.FormatCodex, p.client, p.req.Model, p.original, p.body, append([]byte("data: "), data...), &state)
			}
			for _, chunk := range frames {
				if len(chunk) == 0 {
					continue
				}
				select {
				case out <- x.StreamChunk{Payload: chunk}:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
		}
		if terminal {
			return data, nil
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := scanner.Err(); err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	return nil, statusErr{code: 502, msg: "meta: upstream stream closed before terminal event"}
}

func (e *MetaExecutor) CountTokens(_ context.Context, a *auth.Auth, req x.Request, opts x.Options) (x.Response, error) {
	p, err := e.prepareMeta(a, req, opts)
	if err != nil {
		return x.Response{}, err
	}
	enc, err := helps.TokenizerForModel(req.Model)
	if err != nil {
		return x.Response{}, err
	}
	n, err := countCodexInputTokens(enc, p.body)
	if err != nil {
		return x.Response{}, fmt.Errorf("meta: estimate input tokens: %w", err)
	}
	body := common.ClaudeInputTokensJSON(n)
	if p.client == tr.FormatGemini {
		body = common.GeminiTokenCountJSON(n)
	}
	if p.client == tr.FormatOpenAI {
		body = helps.BuildOpenAIUsageJSON(n)
	}
	return x.Response{Payload: body, Headers: http.Header{"X-Cpa-Token-Count": {"estimated"}}}, nil
}
