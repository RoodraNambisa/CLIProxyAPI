package auth

import (
	"context"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// providerDispatch is the selected provider boundary for all retry paths.
// It owns local continuation state but cannot select or mutate credentials.
type providerDispatch struct {
	summaries responseSummaries
}

func prepareImageVariant(auth *Auth, req *executor.Request, opts *executor.Options) error {
	*req, *opts = executor.PrepareImageRequestForProvider(auth.Provider, *req, *opts)
	executor.ObserveImageResponseProvider(auth.Provider, *opts)
	return executor.ImageRequestBudgetFromOptions(*opts).Select(auth.Provider)
}

func (d *providerDispatch) unary(ctx context.Context, provider ProviderExecutor, auth *Auth, req executor.Request, opts executor.Options) (executor.Response, error) {
	defer opts.AuthRequestSlot.FinishReservation()()
	if err := prepareImageVariant(auth, &req, &opts); err != nil {
		return executor.Response{}, err
	}
	ctx, captureAttempt := requestcapture.WithAttempt(ctx, auth.Index, auth.Provider, req.Model)
	summarize, err := d.summaries.prepare(ctx, &req, &opts)
	if err != nil {
		captureAttempt.End(err)
		return executor.Response{}, err
	}
	if summarize {
		response, errSummary := d.summaries.run(ctx, provider, auth, req, opts)
		captureAttempt.End(errSummary)
		return response, errSummary
	}
	response, err := provider.Execute(ctx, auth, req, opts)
	err = executor.ImageRequestContextError(ctx, err)
	captureAttempt.End(err)
	return response, err
}

func (d *providerDispatch) stream(ctx context.Context, provider ProviderExecutor, auth *Auth, req executor.Request, opts executor.Options) (*executor.StreamResult, error) {
	if err := prepareImageVariant(auth, &req, &opts); err != nil {
		return nil, err
	}
	summarize, err := d.summaries.prepare(ctx, &req, &opts)
	if err != nil {
		return nil, err
	}
	if summarize {
		response, errSummary := d.summaries.run(ctx, provider, auth, req, opts)
		if errSummary != nil {
			return nil, errSummary
		}
		marker, _ := opts.Metadata[executor.StreamTerminalMarkerMetadataKey].(bool)
		return streamCompaction(ctx, response, marker)
	}
	result, err := provider.ExecuteStream(ctx, auth, req, opts)
	return result, executor.ImageRequestContextError(ctx, err)
}
