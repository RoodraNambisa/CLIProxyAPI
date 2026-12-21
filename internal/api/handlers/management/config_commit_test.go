package management

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"os"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestConfigurationCompensationUsesOriginalTarget(t *testing.T) {
	const source = "request-retry: 1\n" + configFieldTail
	for _, path := range []string{"/request-retry", "/config/request-retry"} {
		t.Run(path, func(t *testing.T) {
			h, router := configFieldRouter(t, source, false)
			var first, second int
			h.SetRuntimeConfigApplier(func(_ context.Context, candidate *config.Config) (config.RuntimeApplyResult, error) {
				first++
				if first == 1 {
					h.SetRuntimeConfigApplier(func(context.Context, *config.Config) (config.RuntimeApplyResult, error) {
						second++
						return config.RuntimeApplyResult{Applied: true}, nil
					})
					return config.RuntimeApplyResult{}, errors.New("fixture internal value")
				}
				if candidate.RequestRetry != 1 {
					t.Error("wrong compensation snapshot")
				}
				return config.RuntimeApplyResult{Applied: true}, nil
			})
			method, body := "PATCH", `{"value":4}`
			if path == "/config/request-retry" {
				method, body = "PUT", "4"
			}
			resp := configFieldRequest(router, method, path, body)
			if resp.Code != http.StatusInternalServerError || bytes.Contains(resp.Body.Bytes(), []byte("fixture internal value")) {
				t.Fatalf("failure response=%d", resp.Code)
			}
			if first != 2 || second != 0 {
				t.Fatalf("rollback changed runtime target: %d original, %d replacement", first, second)
			}
			if data, err := os.ReadFile(h.settings.path); err != nil || string(data) != source || h.currentConfig().RequestRetry != 1 {
				t.Fatal("failure did not restore source and runtime")
			}
			requireConfigFieldStatus(t, configFieldRequest(router, method, path, body), 200)
			if second != 1 {
				t.Fatal("fresh request retained the old applier")
			}
		})
	}
}

func TestConfigurationFailureContainsPanickingAdapter(t *testing.T) {
	const source = "request-retry: 1\n" + configFieldTail
	for _, repeat := range []bool{false, true} {
		h, router := configFieldRouter(t, source, false)
		calls := 0
		h.SetRuntimeConfigApplier(func(_ context.Context, candidate *config.Config) (config.RuntimeApplyResult, error) {
			calls++
			if repeat || calls == 1 {
				panic("sensitive fixture")
			}
			return config.RuntimeApplyResult{Applied: true}, nil
		})
		resp := configFieldRequest(router, "PATCH", "/request-retry", `{"value":4}`)
		code := "runtime_update_failed"
		if repeat {
			code = "rollback_failed"
		}
		if calls != 2 || resp.Code != http.StatusInternalServerError || bytes.Contains(resp.Body.Bytes(), []byte("sensitive fixture")) || !bytes.Contains(resp.Body.Bytes(), []byte(code)) {
			t.Fatalf("unexpected response %d, calls %d", resp.Code, calls)
		}
		if data, err := os.ReadFile(h.settings.path); err != nil || string(data) != source || h.currentConfig().RequestRetry != 1 {
			t.Fatal("failed to restore the original source")
		}
		h.SetRuntimeConfigApplier(nil)
		requireConfigFieldStatus(t, configFieldRequest(router, "PATCH", "/request-retry", `{"value":3}`), 200)
	}
}
