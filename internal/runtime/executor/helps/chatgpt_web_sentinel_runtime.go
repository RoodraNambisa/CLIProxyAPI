package helps

import (
	"context"
	"errors"

	sentinelcore "github.com/router-for-me/CLIProxyAPI/v6/internal/sentinel"
)

// ChatGPTWebSentinelObserver is the request-scoped Session Observer handle.
type ChatGPTWebSentinelObserver = sentinelcore.ObserverHandle

// ChatGPTWebSentinelRuntime isolates executor orchestration from the SDK runtime.
type ChatGPTWebSentinelRuntime interface {
	Close()
	UpdateConfig(sentinelcore.RuntimeConfig)
	Snapshot() sentinelcore.RuntimeSnapshot
	BeginObserver(context.Context, sentinelcore.SDKRequest) (ChatGPTWebSentinelObserver, error)
	SolveTurnstile(context.Context, sentinelcore.ConversationTurnstileSolveRequest, sentinelcore.SDKRequest, ChatGPTWebSentinelObserver) (string, error)
}

type chatGPTWebSentinelRuntime struct {
	manager *sentinelcore.RuntimeManager
}

// NewChatGPTWebSentinelRuntime creates the production Sentinel runtime adapter.
func NewChatGPTWebSentinelRuntime(config sentinelcore.RuntimeConfig) ChatGPTWebSentinelRuntime {
	return &chatGPTWebSentinelRuntime{manager: sentinelcore.NewRuntimeManager(config)}
}

func (runtime *chatGPTWebSentinelRuntime) Close() {
	if runtime != nil && runtime.manager != nil {
		runtime.manager.Close()
	}
}

func (runtime *chatGPTWebSentinelRuntime) UpdateConfig(config sentinelcore.RuntimeConfig) {
	if runtime != nil && runtime.manager != nil {
		runtime.manager.UpdateConfig(config)
	}
}

func (runtime *chatGPTWebSentinelRuntime) Snapshot() sentinelcore.RuntimeSnapshot {
	if runtime == nil || runtime.manager == nil {
		return sentinelcore.RuntimeSnapshot{}
	}
	return runtime.manager.Snapshot()
}

func (runtime *chatGPTWebSentinelRuntime) BeginObserver(ctx context.Context, request sentinelcore.SDKRequest) (ChatGPTWebSentinelObserver, error) {
	if runtime == nil || runtime.manager == nil {
		return nil, nil
	}
	observer, err := runtime.manager.BeginObserver(ctx, request)
	// A typed nil observer would otherwise become a non-nil interface.
	if observer == nil {
		return nil, err
	}
	return observer, err
}

func (runtime *chatGPTWebSentinelRuntime) SolveTurnstile(
	ctx context.Context,
	goRequest sentinelcore.ConversationTurnstileSolveRequest,
	sdkRequest sentinelcore.SDKRequest,
	observer ChatGPTWebSentinelObserver,
) (string, error) {
	if runtime == nil || runtime.manager == nil {
		return sentinelcore.BuildConversationTurnstileTokenWithEnvironment(
			ctx,
			goRequest.DX,
			goRequest.RequirementsToken,
			goRequest.Environment,
			goRequest.Reader,
			goRequest.Now,
		)
	}
	var nativeObserver *sentinelcore.Observer
	if observer != nil {
		var ok bool
		nativeObserver, ok = observer.(*sentinelcore.Observer)
		if !ok {
			return "", errors.New("invalid ChatGPT Web Sentinel observer")
		}
	}
	return runtime.manager.SolveTurnstile(ctx, goRequest, sdkRequest, nativeObserver)
}
