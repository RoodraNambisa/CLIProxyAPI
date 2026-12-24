package auth

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/callback"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestCancelledProviderDoesNotBeginLogin(t *testing.T) {
	providers := []Authenticator{NewCodexAuthenticator(), NewClaudeAuthenticator(), NewAntigravityAuthenticator(), NewGoogleUltraAuthenticator(), NewKimiAuthenticator(), NewXAIAuthenticator(), CopilotAuthenticator{}, NewMetaAuthenticator(), NewDevinAuthenticator()}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, p := range providers {
		t.Run(p.Provider(), func(t *testing.T) {
			opts := &LoginOptions{NoBrowser: true, Prompt: func(string) (string, error) { t.Error("unexpected prompt"); return "", nil }}
			if _, err := p.Login(ctx, &config.Config{}, opts); !errors.Is(err, context.Canceled) {
				t.Fatalf("provider did not stop before initialization: %v", err)
			}
		})
	}
}

func TestCallbackWaitCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			_, err := (callbackWait{timeout: 5 * time.Minute}).receive(ctx, callback.Source{}, &LoginOptions{})
			done <- err
		}()
		synctest.Wait()
		start := time.Now()
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) || time.Since(start) != 0 {
			t.Fatalf("delayed cancellation: %v", err)
		}
	})
}

func TestCallbackInputs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pending := make(chan callback.Result, 1)
		source := callback.Source{Results: pending}
		cfg := callbackWait{label: "Example", timeout: time.Minute}
		ctx := t.Context()
		r, err := cfg.receive(ctx, source, &LoginOptions{Prompt: func(string) (string, error) { return "?code=sample&state=example", nil }})
		if err != nil || r.Code != "sample" || r.State != "example" {
			t.Fatal("manual redirect lost")
		}
		r, err = cfg.receive(ctx, source, &LoginOptions{Prompt: func(string) (string, error) {
			pending <- callback.Result{State: "example", Code: "later"}
			return "", nil
		}})
		if err != nil || r.Code != "later" {
			t.Fatal("ignored later redirect")
		}
		_, err = cfg.receive(ctx, source, &LoginOptions{})
		if !errors.Is(err, callback.ErrTimeout) {
			t.Fatal("timeout lost", err)
		}
		fixture := errors.New("fixture")
		_, err = cfg.receive(ctx, source, &LoginOptions{Prompt: func(string) (string, error) { return "", fixture }})
		if !errors.Is(err, fixture) {
			t.Fatal("prompt error lost", err)
		}
		cfg.checkInput = func(string) error { return fixture }
		_, err = cfg.receive(ctx, source, &LoginOptions{Prompt: func(string) (string, error) { return "?code=sample", nil }})
		if !errors.Is(err, fixture) {
			t.Fatal("provider input check skipped", err)
		}
	})
}
