package main

import "testing"

func TestModuleBoundaries(t *testing.T) {
	const reg = modulePrefix + "internal/registry"
	for _, tc := range []struct {
		name, dir, src string
		want           int
	}{
		{"global access through alias", "sdk/cliproxy/auth", "import r \"" + reg + "\"\nvar lookup = r.GetGlobalRegistry", 1},
		{"global access through dot import", "sdk/cliproxy/auth", "import . \"" + reg + "\"", 1},
		{"allowed SDK wiring", "sdk/cliproxy/auth", "import r \"" + reg + "\"\nfunc defaultModelRegistry() any {return r.GetGlobalRegistry()}", 0},
		{"unrelated selector", "sdk/cliproxy/auth", "func resolve(other Client){other.GetGlobalRegistry()}", 0},
		{"scheduler parent", "sdk/cliproxy/auth", "type schedulerAttempt struct{ owner *Manager }", 1},
		{"credential parent", "sdk/cliproxy/auth", "type credentialDirectory struct{ owner *Manager }", 1},
		{"method dependency", "sdk/cliproxy", "func(q *modelSyncQueue)run(fn func(*Service)){}", 1},
		{"value receiver", "sdk/cliproxy", "func(q maintenanceQueue)lease() map[string]Service{return nil}", 1},
		{"unrelated type", "sdk/cliproxy", "type maintenanceQueue struct{ client *other.Service }", 0},
		{"transport import", "internal/usage", "import _ \"" + modulePrefix + "internal/api/handlers/management\"", 1},
		{"executor implementation", "internal/registry", "import impl \"" + modulePrefix + "internal/runtime/executor\"", 1},
		{"executor contract", "sdk/cliproxy/usage", "import contract \"" + modulePrefix + "sdk/cliproxy/executor\"", 0},
		{"lookalike import", "internal/usage", "import \"" + modulePrefix + "internal/apikey\"", 0},
		{"HTTP in reporting", "internal/usage", "import \"github.com/gin-gonic/gin\"", 1},
		{"usage coordinator", "internal/usage", "type detailLookup struct{ *RequestStatistics }", 1},
		{"handler in store", "internal/api/handlers/management", "type configurationStore struct{new func() *Handler}", 1},
		{"narrow callback", "internal/api/handlers/management", "type configurationStore struct{read func() string}", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var r report
			if err := r.scan(tc.dir+"/sample.go", []byte("package sample\n"+tc.src)); err != nil {
				t.Fatal(err)
			}
			if len(r.findings) != tc.want {
				t.Fatalf("findings = %+v, want %d", r.findings, tc.want)
			}
			for _, f := range r.findings {
				if f.metric != boundaryMetric || f.line < 2 || f.function == "" {
					t.Fatalf("missing diagnostic: %+v", f)
				}
			}
		})
	}
}
