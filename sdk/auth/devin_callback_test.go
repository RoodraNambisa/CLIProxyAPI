package auth

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	devinauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/devin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestDevinManualInputCancelsCallbackWaiter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stopped := make(chan struct{})
		wait := func(ctx context.Context, _ time.Duration) (*devinauth.OAuthResult, error) {
			defer close(stopped)
			<-ctx.Done()
			return nil, ctx.Err()
		}
		code, token, err := waitForDevinInput(t.Context(), func(string) (string, error) { return "test-code", nil }, "fixture", wait)
		if err != nil || code != "test-code" || token != "" {
			t.Fatal("wrong input selected")
		}
		synctest.Wait()
		select {
		case <-stopped:
		default:
			t.Fatal("callback waiter outlived manual login")
		}
	})
}

func TestDevinCallbackAfterEmptyPromptChecksState(t *testing.T) {
	for _, state := range []string{"expected", "different"} {
		t.Run(state, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				prompted := make(chan struct{})
				wait := func(ctx context.Context, _ time.Duration) (*devinauth.OAuthResult, error) {
					<-prompted
					return &devinauth.OAuthResult{State: state, Code: "code"}, nil
				}
				code, _, err := waitForDevinInput(t.Context(), func(string) (string, error) { close(prompted); return "", nil }, "expected", wait)
				if state == "expected" && (err != nil || code != "code") {
					t.Fatal("valid callback was lost")
				}
				if state != "expected" && (err == nil || code != "") {
					t.Fatal("unexpected state accepted")
				}
			})
		})
	}
}

func TestDevinCancelledLoginDoesNotPrompt(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	opts := &LoginOptions{NoBrowser: true, Prompt: func(string) (string, error) { t.Error("prompt for cancelled login"); return "", nil }}
	if _, err := NewDevinAuthenticator().Login(ctx, &config.Config{}, opts); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
