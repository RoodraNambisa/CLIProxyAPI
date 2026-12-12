package auth

import (
	"context"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func executeProviderRequest(ctx context.Context, provider ProviderExecutor, auth *Auth, req executor.Request, opts executor.Options) (executor.Response, error) {
	defer opts.AuthRequestSlot.FinishReservation()()
	req, opts = executor.PrepareImageRequestForProvider(auth.Provider, req, opts)
	executor.ObserveImageResponseProvider(auth.Provider, opts)
	if err := executor.ImageRequestBudgetFromOptions(opts).Select(auth.Provider); err != nil {
		return executor.Response{}, err
	}
	summarize, err := prepareResponsesCompaction(ctx, &req, &opts)
	if err != nil {
		return executor.Response{}, err
	}
	if summarize {
		return runResponsesSummary(ctx, provider, auth, req, opts)
	}
	response, err := provider.Execute(ctx, auth, req, opts)
	return response, executor.ImageRequestContextError(ctx, err)
}

func executeProviderStream(ctx context.Context, provider ProviderExecutor, auth *Auth, req executor.Request, opts executor.Options) (*executor.StreamResult, error) {
	req, opts = executor.PrepareImageRequestForProvider(auth.Provider, req, opts)
	executor.ObserveImageResponseProvider(auth.Provider, opts)
	if err := executor.ImageRequestBudgetFromOptions(opts).Select(auth.Provider); err != nil {
		return nil, err
	}
	summarize, err := prepareResponsesCompaction(ctx, &req, &opts)
	if err != nil {
		return nil, err
	}
	if summarize {
		response, errSummary := runResponsesSummary(ctx, provider, auth, req, opts)
		if errSummary != nil {
			return nil, errSummary
		}
		marker, _ := opts.Metadata[executor.StreamTerminalMarkerMetadataKey].(bool)
		return streamCompaction(ctx, response, marker)
	}
	result, err := provider.ExecuteStream(ctx, auth, req, opts)
	return result, executor.ImageRequestContextError(ctx, err)
}
