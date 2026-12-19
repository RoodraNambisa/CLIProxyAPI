package codex

import (
	"strings"
	"testing"
)

func TestSoftwareIdentityRejectsControlCharactersAndPreservesClientVersions(t *testing.T) {
	for _, bad := range []string{"\x00", "\x7f", "\r", "\n", "\x01"} {
		for _, candidate := range []string{bad + DefaultUserAgent, DefaultUserAgent + bad, "codex-tui/0.153.4 (Linux;" + bad + " x86_64)"} {
			if ValidSoftwareIdentityUserAgent(candidate) || ResolveSoftwareIdentity(candidate).UserAgent != DefaultUserAgent {
				t.Fatalf("accepted invalid header %q", candidate)
			}
		}
	}
	for _, tc := range []struct{ candidate, want string }{
		{"Codex Desktop/0.153.4 (Mac OS; arm64) (Codex Desktop; 26.901.51231)", "Codex Desktop/0.153.4 (Mac OS; arm64) (Codex Desktop; 26.901.51231)"},
		{"codex-tui/0.143.9 (Linux) term (codex-tui; 0.143.9)", "codex-tui/" + DefaultClientVersion + " (Linux) term (codex-tui; " + DefaultClientVersion + ")"},
		{"Codex Desktop/0.143.9 (Mac OS) (Codex Desktop; 26.901.51231)", "Codex Desktop/" + DefaultClientVersion + " (Mac OS) (Codex Desktop; 26.901.51231)"},
		{"codex-tui/0.143.9 (Linux) (other-client; 0.143.9)", "codex-tui/" + DefaultClientVersion + " (Linux) (other-client; 0.143.9)"},
	} {
		got := ResolveSoftwareIdentity(tc.candidate)
		if got.UserAgent != tc.want || got.Originator != strings.SplitN(tc.candidate, "/", 2)[0] {
			t.Fatalf("identity = %+v, want %s", got, tc.want)
		}
	}
}

func TestResolveSoftwareIdentity(t *testing.T) {
	tests := []struct {
		name        string
		userAgent   string
		wantAgent   string
		wantOrigin  string
		wantVersion string
	}{
		{
			name:        "default",
			wantAgent:   DefaultUserAgent,
			wantOrigin:  DefaultOriginator,
			wantVersion: DefaultClientVersion,
		},
		{
			name:        "supported custom client",
			userAgent:   "codex-tui/0.148.0-alpha.9 (Mac OS 26.5.0; arm64) Terminal/1.0",
			wantAgent:   "codex-tui/0.148.0-alpha.9 (Mac OS 26.5.0; arm64) Terminal/1.0",
			wantOrigin:  "codex-tui",
			wantVersion: "0.148.0-alpha.9",
		},
		{
			name:        "old version keeps client shape",
			userAgent:   "codex-tui/0.143.9 (Linux; x86_64) tmux/3.5",
			wantAgent:   "codex-tui/" + DefaultClientVersion + " (Linux; x86_64) tmux/3.5",
			wantOrigin:  "codex-tui",
			wantVersion: DefaultClientVersion,
		},
		{
			name:        "minimum prerelease is upgraded",
			userAgent:   "codex-tui/0.144.0-alpha.1 (Linux; arm64)",
			wantAgent:   "codex-tui/" + DefaultClientVersion + " (Linux; arm64)",
			wantOrigin:  "codex-tui",
			wantVersion: DefaultClientVersion,
		},
		{
			name:        "invalid falls back",
			userAgent:   "custom-client",
			wantAgent:   DefaultUserAgent,
			wantOrigin:  DefaultOriginator,
			wantVersion: DefaultClientVersion,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ResolveSoftwareIdentity(tt.userAgent)
			if got.UserAgent != tt.wantAgent || got.Originator != tt.wantOrigin || got.Version != tt.wantVersion {
				t.Fatalf("ResolveSoftwareIdentity() = %#v, want agent=%q origin=%q version=%q", got, tt.wantAgent, tt.wantOrigin, tt.wantVersion)
			}
		})
	}
}

func TestResolveSoftwareIdentityForAstraKeepsGenericFloorAndClientSuffix(t *testing.T) {
	old := "my-codex/0.148.0 (Linux; arm64) tmux/3.5"
	if got := ResolveSoftwareIdentityForModel(old, "gpt-5.4"); got.UserAgent != old {
		t.Fatal("generic compatibility floor was raised")
	}
	if got := ResolveSoftwareIdentityForModel(old, "gpt-6-astra"); got.UserAgent != "my-codex/"+DefaultClientVersion+" (Linux; arm64) tmux/3.5" || got.Originator != "my-codex" || got.Version != DefaultClientVersion {
		t.Fatal("Astra identity did not preserve the client shape")
	}
	current := "my-codex/0.153.0 (Linux; arm64) tmux/3.5"
	if got := ResolveSoftwareIdentityForModel(current, "gpt-6-astra"); got.UserAgent != current {
		t.Fatal("supported explicit version was replaced")
	}
}

func TestModelResolutionChecksBothHandshakeVersions(t *testing.T) {
	for _, tc := range []struct {
		userAgentVersion string
		headerVersion    string
		model            string
		want             bool
	}{
		{"0.148.0", "0.148.0", "gpt-5.4", true},
		{"0.148.0", "0.153.4", "gpt-6-astra", false},
		{"0.153.4", "0.148.0", "gpt-6-astra", false},
		{"0.153.4", "", "gpt-6-astra", false},
		{"0.153.4", "0.153.4 suffix", "gpt-6-astra", false},
		{"0.153.4", "0.153.4+", "gpt-6-astra", false},
		{"0.153.0-alpha", "0.153.0", "gpt-6-astra", false},
		{"0.153.0", "0.153.0-alpha", "gpt-6-astra", false},
		{"0.153.0", "0.153.0", "gpt-6-astra", true},
		{"0.176.9", "0.179.0", "gpt-6.3-astra", false},
		{"0.179.0", "0.176.9", "gpt-6.3-astra", false},
		{"0.177.0", "0.177.0", "gpt-6.3-astra", true},
		{"0.155.0", "0.155.0", "gpt-6-luna", true},
		{"0.154.0-beta", "0.154.0-beta", "gpt-6-astra", true},
	} {
		identity := SoftwareIdentity{UserAgent: "local-codex/" + tc.userAgentVersion + " (Linux) tmux", Version: tc.headerVersion}
		resolved := ResolveSoftwareIdentityForModel(identity.UserAgent, tc.model)
		if got := resolved.UserAgent == identity.UserAgent && resolved.Version == identity.Version; got != tc.want {
			t.Fatalf("versions %q/%q for %s: got %t, want %t", tc.userAgentVersion, tc.headerVersion, tc.model, got, tc.want)
		}
	}
}

func TestCodexModelVersionFloor(t *testing.T) {
	for _, tc := range []struct{ model, input, want string }{
		{"gpt-6.3-astra", "0.153.4", DefaultClientVersion},
		{" GPT-6.3-ASTRA ", "0.177.0-alpha.1", DefaultClientVersion},
		{"gpt-6.3-astra", "0.177.0", "0.177.0"},
		{"gpt-6.3-astra", "0.199.0", "0.199.0"},
		{"gpt-6-luna", "0.154.9", DefaultClientVersion},
		{"gpt-6-luna", "0.155.0", "0.155.0"},
		{"gpt-6.2-astra", "0.165.0", DefaultClientVersion},
		{"gpt-6.2-sol", "0.166.0", "0.166.0"},
		{"gpt-5.4", "0.143.9", DefaultClientVersion},
		{"custom-gpt-6.3-astra", "0.153.4", "0.153.4"},
	} {
		got := ResolveSoftwareIdentityForModel("local/"+tc.input, tc.model)
		if got.Version != tc.want || got.UserAgent != "local/"+tc.want || ResolveSoftwareIdentityForModel(got.UserAgent, tc.model) != got {
			t.Errorf("model %s version %s: got %+v, want %s", tc.model, tc.input, got, tc.want)
		}
	}
}

func TestCatalogVersionFloorHandlesPartialAndFutureCatalogs(t *testing.T) {
	for _, tc := range []struct{ embedded, current, want string }{
		{"0.177.0", "", "0.177.0"},
		{"0.177.0", "invalid", "0.177.0"},
		{"0.177.0", "0.179.0+", "0.177.0"},
		{"0.177.0", "0.179.0-alpha..1", "0.177.0"},
		{"0.177.0", "0.179.0-Not a version", "0.177.0"},
		{"0.177.0", "0.156.0", "0.177.0"},
		{"0.177.0", "0.178.0", "0.178.0"},
		{"", "0.170.0", "0.170.0"},
		{"0.177.0", "9.0.0", DefaultClientVersion},
		{"", "", MinimumCompatibleUserAgentVersion},
	} {
		want, ok := parseCodexSoftwareVersion(tc.want)
		if got := catalogVersionFloor(tc.embedded, tc.current); !ok || got != want {
			t.Fatalf("embedded %q current %q: got %+v want %s", tc.embedded, tc.current, got, tc.want)
		}
	}
}

func BenchmarkCodexVersionFloor(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		minimumSoftwareVersionForModel("gpt-6.3-astra")
	}
}
