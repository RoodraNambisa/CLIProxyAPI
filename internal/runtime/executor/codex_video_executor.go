package executor

import (
	"context"
	"strings"

	codexauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/codexvideo"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

// One admission, proxy, credential, cancellation context and Usage record
// cover the upload and all the internal video_read rounds.
func (e *CodexExecutor) executeHostedVideo(ctx context.Context, auth *coreauth.Auth, req core.Request, opts core.Options, reporter *helps.UsageReporter) (core.Response, error) {
	if e.cfg == nil || !e.cfg.Multimedia.CodexVideo || opts.SourceFormat != translator.FormatOpenAIResponse || opts.Stream || opts.Alt != "" || core.DownstreamWebsocket(ctx) || !coreauth.IsOfficialCodexVideoOAuth(auth, e.cfg) {
		return core.Response{}, codexvideo.ErrUnsupported
	}
	token, _ := codexCreds(auth, e.cfg)
	if strings.TrimSpace(token) == "" {
		return core.Response{}, codexvideo.ErrUnsupported
	}
	remote := codexvideo.Remote{Client: helps.VideoHTTPClient(e.newCodexHTTPClient(ctx, auth, false)), Token: token, AccountID: codexauth.EffectiveRequestAccountID(auth.Metadata)}
	var last core.Response
	var observed usage.Detail
	payload, err := codexvideo.Run(ctx, req.Payload, remote, func(body []byte, video *codexvideo.Turn) ([]byte, error) {
		req.Payload, opts.OriginalRequest = body, body
		resp, errTurn := e.executeCodexTurn(ctx, auth, req, opts, reporter, video)
		if errTurn != nil {
			return nil, errTurn
		}
		last = resp
		helps.AddVideoRoundUsage(&observed, resp.Payload)
		return resp.Payload, nil
	})
	if err != nil {
		// Discarding provisional usage is correct for an interrupted stream,
		// but completed inference rounds have already been billed.
		reporter.PublishFailureWithUsage(ctx, observed, err)
		return core.Response{}, err
	}
	reporter.Publish(ctx, observed)
	last.Payload = payload
	return last, nil
}
