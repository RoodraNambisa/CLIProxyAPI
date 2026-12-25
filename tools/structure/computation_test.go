package main

import (
	"testing"
)

func TestComputeBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name, file, source string
		want               int
	}{
		{"node depends on provider", "internal/sentinelservice/node.go", "import _ \"" + modulePrefix + "internal/auth/chatgptweb\"", 1},
		{"engine depends on storage", "internal/sentinel/runtime.go", "import _ \"" + modulePrefix + "internal/store\"", 1},
		{"indirect service dependency", "internal/sentinelconfig/config.go", "import _ \"" + modulePrefix + "sdk/cliproxy\"", 1},
		{"profile imports account", "internal/browserprofile/persona.go", "import \"" + modulePrefix + "internal/auth/chatgptweb\"", 1},
		{"profile client", "internal/browserprofile/config.go", "import \"net/http\"", 1},
		{"Web adapter", "internal/auth/chatgptweb/sentinel_adapter.go", "import \"" + modulePrefix + "internal/sentinel\"", 0},
		{"concrete login dependency", "internal/auth/chatgptweb/service.go", "import \"" + modulePrefix + "internal/sentinel\"", 1},
		{"global SDK client", "internal/sentinel/compute.go", "import \"net/http\"\nvar computeSDKHTTP=&http.Client{}", 1},
		{"renamed HTTP type", "internal/sentinel/compute.go", "import h \"net/http\"\nvar shared *h.Transport", 1},
		{"default client", "internal/auth/chatgptweb/adapter.go", "import h \"net/http\"\nvar shared=h.DefaultClient", 1},
		{"shared pool", "internal/sentinel/binding.go", "var pool = NewComputePool()", 1},
		{"shared generation", "internal/sentinel/service.go", "var state *computeGeneration", 1},
		{"factory", "internal/sentinel/session.go", "import \"net/http\"\nvar source=func()*http.Client{return &http.Client{}}", 0},
		{"local", "internal/sentinel/session.go", "import \"net/http\"\nfunc open(){client:=&http.Client{};_=client}", 0},
		{"core profile", "internal/sentinel/session.go", "import \"" + modulePrefix + "internal/browserprofile\"", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var r report
			if err := r.scan(tc.file, []byte("package sample\n"+tc.source)); err != nil {
				t.Fatal(err)
			}
			if len(r.findings) != tc.want {
				t.Fatalf("got %v, want %d findings", r.findings, tc.want)
			}
		})
	}
}
