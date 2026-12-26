package executor

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	sentinelcore "github.com/router-for-me/CLIProxyAPI/v6/internal/sentinel"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestChatGPTWebComputeFailureCannotPublishRelogin(t *testing.T) {
	for _, name := range []string{"manual", "background"} {
		t.Run(name, func(t *testing.T) {
			manager := cliproxyauth.NewManager(nil, nil, nil)
			expected := registerChatGPTWebPendingAuth(t, manager, "compute-failure")
			before, _ := manager.GetByID(expected.ID)
			cause := &sentinelcore.ComputeError{Code: "unavailable", Retryable: true}
			fake := &fakeChatGPTWebAuthService{}
			fake.loginFn = func(_ context.Context, in chatgptwebauth.LoginInput) (*chatgptwebauth.Credential, error) {
				// A partial result plus a nested deadline must not be treated as an
				// account failure, even with an independently implemented login backend.
				result := in.Credential.Clone()
				result.LifecycleReason = "unexpected"
				return result, &chatgptwebauth.AuthError{Code: "sentinel_compute_unavailable", State: chatgptwebauth.LifecycleReloginPending, Cause: errors.Join(cause, context.DeadlineExceeded)}
			}
			limit := 1
			executor := NewChatGPTWebExecutor(&config.Config{ChatGPTWeb: config.ChatGPTWebConfig{AutoRelogin: true, AutoReloginMaxRetries: &limit}}, manager)
			executor.authService = fake
			executor.reloginBackoff = func(int) time.Duration { return 0 }
			t.Cleanup(func() { _ = executor.Close() })
			if name == "manual" {
				updated, current, err := executor.reloginCurrentWithMode(t.Context(), expected, reloginManual)
				if updated != nil || current || !errors.Is(err, cause) {
					t.Errorf("unexpected result, installed=%v, current=%v, original cause=%v", updated != nil, current, errors.Is(err, cause))
				}
			} else {
				executor.runBackgroundRelogin(expected)
			}
			after, ok := manager.GetByID(expected.ID)
			if !ok || !reflect.DeepEqual(before.Metadata, after.Metadata) || !reflect.DeepEqual(before.LastError, after.LastError) || !before.UpdatedAt.Equal(after.UpdatedAt) {
				t.Error("infrastructure failure changed account state")
			}
			if calls := fake.loginCalls.Load(); calls != 1 {
				t.Errorf("started %d login attempts", calls)
			}
		})
	}
}
