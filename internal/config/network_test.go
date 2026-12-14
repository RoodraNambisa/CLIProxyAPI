package config

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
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
	if cfg.ResponseCompression.Enabled || cfg.ResponseCompression.Threshold() != 1024 || cfg.Codex.RequestCompressionThreshold() != 1024 || cfg.Codex.WebsocketCompression != nil || cfg.TLSHandshakeTimeout() != 0 || cfg.HTTPShutdownTimeout() != 30*time.Second || cfg.MaxRequestBodyBytes != 0 || cfg.TrustedProxies != nil {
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
	if cfg.ResponseCompression.Threshold() != 1024 || cfg.Codex.RequestCompressionThreshold() != 1024 || cfg.Codex.WebsocketCompression != nil || cfg.TrustedProxies != nil {
		t.Fatal("network settings did not reset")
	}
}

func TestTrustedProxiesSliceAndJSONCompatibility(t *testing.T) {
	for _, values := range [][]string{nil, {}, {"192.0.2.8", "2001:db8::/48"}} {
		cfg := Config{TrustedProxies: values}
		var assigned []string = cfg.TrustedProxies
		if !reflect.DeepEqual(assigned, values) {
			t.Fatalf("slice conversion changed %#v", values)
		}
		data, err := json.Marshal(cfg)
		if err != nil {
			t.Fatal(err)
		}
		var fields map[string]json.RawMessage
		if err = json.Unmarshal(data, &fields); err != nil {
			t.Fatal(err)
		}
		want, err := json.Marshal(values)
		if err != nil {
			t.Fatal(err)
		}
		if got := fields["trusted-proxies"]; !bytes.Equal(got, want) {
			t.Fatalf("JSON trusted-proxies = %s, want %s", got, want)
		}
	}
}

func TestTrustedProxiesSnapshots(t *testing.T) {
	for _, tc := range []struct {
		name, input string
		want        []string
	}{
		{"missing", "port: 8317\n", nil},
		{"empty", "trusted-proxies: []\n", []string{}},
		{"null", "trusted-proxies: null\n", []string{}},
		{"merged null", "defaults: &d {trusted-proxies: ~}\n<<: *d\n", []string{}},
		{"override", "<<: {trusted-proxies: [192.0.2.8]}\ntrusted-proxies:\n", []string{}},
		{"manual", "trusted-proxies: [192.0.2.8, '2001:db8::/48']\n", []string{"192.0.2.8", "2001:db8::/48"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			check := func(stage string, got []string) {
				t.Helper()
				if !reflect.DeepEqual(got, tc.want) {
					t.Fatalf("%s: got %#v, want %#v", stage, got, tc.want)
				}
			}
			cfg, err := ParseConfigBytes([]byte(tc.input))
			if err != nil {
				t.Fatal(err)
			}
			check("parsed", cfg.TrustedProxies)
			clone, err := Clone(cfg)
			if err != nil {
				t.Fatal(err)
			}
			check("cloned", clone.TrustedProxies)
			if len(clone.TrustedProxies) != 0 {
				clone.TrustedProxies[0] = "192.0.2.9"
				check("source after modifying clone", cfg.TrustedProxies)
			}
			// Watcher snapshots and the runtime digest use YAML directly.
			data, err := yaml.Marshal(cfg)
			if err != nil {
				t.Fatal(err)
			}
			var snapshot Config
			if err = yaml.Unmarshal(data, &snapshot); err != nil {
				t.Fatal(err)
			}
			check("YAML snapshot", snapshot.TrustedProxies)
		})
	}
}

func TestTrustedProxiesSaveTransitions(t *testing.T) {
	for _, mode := range []string{"complete", "changes"} {
		t.Run(mode, func(t *testing.T) {
			source := []byte("port: 8317\nfuture: keep # extension\n")
			path := streamFixture(t, source)
			manual := []string{"192.0.2.8", "2001:db8::/48"}
			// Repeated values exercise saves that only toggle an unrelated field.
			for i, want := range []TrustedProxyList{nil, {}, {}, manual, manual, {}, nil, manual, nil} {
				previous, err := LoadConfig(path)
				if err != nil {
					t.Fatal(err)
				}
				next, err := Clone(previous)
				if err != nil {
					t.Fatal(err)
				}
				next.Debug = !previous.Debug
				if !reflect.DeepEqual(previous.TrustedProxies, want) {
					next.TrustedProxies = want
				}
				if mode == "complete" {
					err = SaveConfigPreserveComments(path, next)
				} else {
					err = SaveConfigChangesFromSnapshot(path, next, previous, source)
				}
				if err != nil {
					t.Fatalf("save %d: %v", i, err)
				}
				source, err = os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Contains(source, []byte("future: keep # extension")) {
					t.Fatalf("save %d lost the unknown setting or its comment", i)
				}
				got, err := ParseConfigSnapshot(source)
				if err != nil {
					t.Fatal(err)
				}
				if got.Debug != next.Debug || !reflect.DeepEqual(got.TrustedProxies, want) {
					t.Fatalf("save %d: debug=%t proxies=%#v, want %t and %#v", i, got.Debug, got.TrustedProxies, next.Debug, want)
				}
			}
		})
	}
}

func TestTrustedProxiesSaveKeepsSharedYAML(t *testing.T) {
	const shared = "trusted-proxies: &p [192.0.2.8]\nfuture: *p\n"
	const inherited = "future: &p [192.0.2.8]\n<<: {trusted-proxies: *p}\n"
	for _, tc := range []struct {
		name, input string
		want        TrustedProxyList
	}{
		{"clear shared list", shared, []string{}},
		{"replace shared list", shared, []string{"192.0.2.9"}},
		{"reset inherited list", inherited, nil},
		{"disable inherited list", inherited, []string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := streamFixture(t, []byte(tc.input))
			cfg, err := LoadConfig(path)
			if err != nil {
				t.Fatal(err)
			}
			cfg.TrustedProxies = tc.want
			if err = SaveConfigPreserveComments(path, cfg); err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			var saved struct {
				Future []string
				Config `yaml:",inline"`
			}
			if err = yaml.Unmarshal(data, &saved); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(saved.Future, []string{"192.0.2.8"}) || !reflect.DeepEqual(saved.TrustedProxies, tc.want) {
				t.Fatalf("future=%#v proxies=%#v, want [192.0.2.8] and %#v", saved.Future, saved.TrustedProxies, tc.want)
			}
		})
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
