package executor

import (
	"fmt"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
)

func TestWebExecutorConfigExcludesUnrelatedKeys(t *testing.T) {
	cfg := &config.Config{CommercialMode: true}
	cfg.APIKeys = []string{"example-client"}
	cfg.RequestLog = true
	cfg.ProxyURL = "http://proxy.invalid"
	cfg.ChatGPTWeb.AutoRelogin = true
	cfg.Images.ChatGPTWeb.IgnoreUnsupportedParams = true
	e := &ChatGPTWebExecutor{imageResources: helps.NewImageResources()}
	defer e.Close()
	e.UpdateConfig(cfg)
	snapshot := e.configSnapshot()
	if snapshot == nil || !snapshot.CommercialMode || !snapshot.RequestLog || snapshot.ProxyURL != cfg.ProxyURL || !snapshot.Images.ChatGPTWeb.IgnoreUnsupportedParams || !snapshot.ChatGPTWeb.AutoRelogin {
		t.Fatal("missing runtime policy")
	}
	if len(snapshot.APIKeys) > 0 {
		t.Fatal("web executor retained downstream authentication keys")
	}
}

func BenchmarkWebExecutorReload(b *testing.B) {
	for _, count := range []int{0, 10000} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			cfg := &config.Config{}
			cfg.APIKeys = make([]string, count)
			for i := range cfg.APIKeys {
				cfg.APIKeys[i] = fmt.Sprintf("sample-%d", i)
			}
			e := &ChatGPTWebExecutor{imageResources: helps.NewImageResources()}
			defer e.Close()
			b.ReportAllocs()
			for b.Loop() {
				e.UpdateConfig(cfg)
				if e.configSnapshot() == nil {
					b.Fatal("snapshot failed")
				}
			}
		})
	}
}
