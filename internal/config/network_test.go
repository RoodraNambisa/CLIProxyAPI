package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestNetworkConfigRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("port: 8317\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ResponseCompression.Enabled || cfg.ResponseCompression.Threshold() != 1024 || cfg.Codex.RequestCompressionThreshold() != 1024 || cfg.Codex.WebsocketCompression != nil || cfg.TLSHandshakeTimeout() != 0 || cfg.HTTPShutdownTimeout() != 30*time.Second || cfg.MaxRequestBodyBytes != 0 || len(cfg.TrustedProxies) > 0 {
		t.Fatal("unexpected legacy behavior")
	}
	zero, off := 0, false
	cfg.ResponseCompression.MinBytes = &zero
	cfg.Codex.UpstreamRequestCompressionMinBytes = &zero
	cfg.Codex.WebsocketCompression = &off
	cfg.ShutdownTimeoutSeconds = 45
	cfg.TLSHandshakeTimeoutSeconds = 7
	cfg.MaxRequestBodyBytes = 12345
	cfg.TrustedProxies = []string{"127.0.0.1", "2001:db8::/48"}
	save := func() {
		t.Helper()
		if err := SaveConfigPreserveComments(path, cfg); err != nil {
			t.Fatal(err)
		}
		cfg, err = LoadConfig(path)
		if err != nil {
			t.Fatal(err)
		}
	}
	save()
	if cfg.ResponseCompression.Threshold() != 0 || cfg.Codex.RequestCompressionThreshold() != 0 || cfg.Codex.WebsocketCompression == nil || *cfg.Codex.WebsocketCompression || cfg.HTTPShutdownTimeout() != 45*time.Second || cfg.TLSHandshakeTimeout() != 7*time.Second || cfg.MaxRequestBodyBytes != 12345 || len(cfg.TrustedProxies) != 2 {
		t.Fatal("network configuration did not survive save")
	}
	cfg.ResponseCompression.MinBytes = nil
	cfg.Codex.UpstreamRequestCompressionMinBytes = nil
	cfg.Codex.WebsocketCompression = nil
	cfg.TrustedProxies = nil
	save()
	if cfg.ResponseCompression.Threshold() != 1024 || cfg.Codex.RequestCompressionThreshold() != 1024 || cfg.Codex.WebsocketCompression != nil || len(cfg.TrustedProxies) > 0 {
		t.Fatal("network settings did not reset")
	}
}

func TestNetworkConfigRejectsInvalidSettings(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	for _, input := range []string{"trusted-proxies: [invalid]", "trusted-proxies: [192.0.2.1/33]", "max-request-body-bytes: -1", "shutdown-timeout: 3601", "tls-handshake-timeout-seconds: -1", "response-compression: {min-bytes: 1048577}", "codex: {upstream-request-compression-min-bytes: -1}"} {
		if err := os.WriteFile(path, []byte(input), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := LoadConfig(path); err == nil {
			t.Errorf("accepted %q", input)
		}
	}
}
