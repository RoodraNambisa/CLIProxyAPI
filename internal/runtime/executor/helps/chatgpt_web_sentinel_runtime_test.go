package helps

import (
	"testing"

	sentinelcore "github.com/router-for-me/CLIProxyAPI/v6/internal/sentinel"
)

func TestChatGPTWebSentinelNoObserverIsNil(t *testing.T) {
	runtime := NewChatGPTWebSentinelRuntime(sentinelcore.RuntimeConfig{})
	t.Cleanup(runtime.Close)
	observer, err := runtime.BeginObserver(t.Context(), sentinelcore.SDKRequest{})
	if err != nil || observer != nil {
		t.Fatalf("unused observer: %T, %v", observer, err)
	}
}
