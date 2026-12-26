package main

import "testing"

func TestModuleBoundaries(t *testing.T) {
	const reg = modulePrefix + "internal/registry"
	const auth = modulePrefix + "sdk/cliproxy/auth"
	for _, tc := range []struct {
		name, dir, src string
		want           int
	}{
		{"global access through alias", "sdk/cliproxy/auth", "import r \"" + reg + "\"\nvar lookup = r.GetGlobalRegistry", 1},
		{"global access through dot import", "sdk/cliproxy/auth", "import . \"" + reg + "\"", 1},
		{"allowed SDK wiring", "sdk/cliproxy/auth", "import r \"" + reg + "\"\nfunc defaultModelRegistry() any {return r.GetGlobalRegistry()}", 0},
		{"unrelated selector", "sdk/cliproxy/auth", "func resolve(other Client){other.GetGlobalRegistry()}", 0},
		{"stream feedback boundary", "sdk/cliproxy/auth", "type streamDelivery struct{parent *Manager}", 1},
		{"shared stream body", "sdk/cliproxy/auth", "var captured *streamBodies", 1},
		{"shared account queue", "internal/runtime/executor", "var queue accountInfoReadyQueue", 1},
		{"scheduler parent", "sdk/cliproxy/auth", "type schedulerAttempt struct{ owner *Manager }", 1},
		{"credential parent", "sdk/cliproxy/auth", "type credentialDirectory struct{ owner *Manager }", 1},
		{"method dependency", "sdk/cliproxy", "func(q *modelSyncQueue)run(fn func(*Service)){}", 1},
		{"value receiver", "sdk/cliproxy", "func(q maintenanceQueue)lease() map[string]Service{return nil}", 1},
		{"unrelated type", "sdk/cliproxy", "type maintenanceQueue struct{ client *other.Service }", 0},
		{"draft HTTP coupling", "internal/credentialedit", "import _ \"net/http\"", 1},
		{"draft adapter coupling", "internal/credentialedit", "import \"" + modulePrefix + "internal/api\"", 1},
		{"draft storage coupling", "internal/credentialedit", "import s \"" + modulePrefix + "internal/store\"", 1},
		{"draft manager coupling", "internal/credentialedit", "import c \"" + modulePrefix + "sdk/cliproxy/auth\"", 1},
		{"paths independent of usage", "internal/pathlock", "import _ \"" + modulePrefix + "internal/usage\"", 1},
		{"path utilities", "internal/pathlock", "import _ \"path/filepath\"", 0},
		{"draft model", "internal/credentialedit", "import \"" + modulePrefix + "internal/config\"", 0},
		{"retained history handler", "internal/api/handlers/management", "type usageHistoryOperation struct{owner *Handler}", 1},
		{"list snapshot handler", "internal/api/handlers/management", "type providerListSnapshot struct{owner *Handler}", 1},
		{"change retains manager", "sdk/cliproxy/auth", "type credentialChange struct{owner *Manager}", 1},
		{"transport import", "internal/usage", "import _ \"" + modulePrefix + "internal/api/handlers/management\"", 1},
		{"executor implementation", "internal/registry", "import impl \"" + modulePrefix + "internal/runtime/executor\"", 1},
		{"executor contract", "sdk/cliproxy/usage", "import contract \"" + modulePrefix + "sdk/cliproxy/executor\"", 0},
		{"lookalike import", "internal/usage", "import \"" + modulePrefix + "internal/apikey\"", 0},
		{"HTTP in reporting", "internal/usage", "import \"github.com/gin-gonic/gin\"", 1},
		{"usage coordinator", "internal/usage", "type detailLookup struct{ *RequestStatistics }", 1},
		{"handler in store", "internal/api/handlers/management", "type configurationStore struct{new func() *Handler}", 1},
		{"retained executor coordinator", "sdk/cliproxy/auth", "type executorDirectory struct{owner *Manager}", 1},
		{"scheduler policy backreference", "sdk/cliproxy/auth", "func (*prioritySelection) pick(m *Manager){}", 1},
		{"task handler", "internal/api/handlers/management", "type webCredentialWork struct{open func() *Handler}", 1},
		{"report handler", "internal/api/handlers/management", "type usageReport struct{*Handler}", 1},
		{"capture handler", "internal/api/handlers/management", "type captureEndpoints struct{h *Handler}", 1},
		{"cleanup job retains directory owner", "sdk/cliproxy/auth", "type libraryCleanupJob struct{owner *Manager}", 1},
		{"maintenance callback retains manager", "sdk/cliproxy/auth", "type maintenanceRunner func(*Manager)error", 1},
		{"cleanup task holds manager at package scope", "sdk/cliproxy/auth", "var shared LibraryCleanupManager", 1},
		{"cleanup request retains handler", "internal/api/handlers/management", "type libraryCleanupRequest struct{owner *Handler}", 1},
		{"web login commit depends on concrete manager", "internal/runtime/executor", "import a \"" + auth + "\"\ntype webReloginCommit struct{owner *a.Manager}", 1},
		{"web worker takes concrete manager", "internal/runtime/executor", "import \"" + auth + "\"\nfunc (chatGPTWebReloginFlights) accept(*auth.Manager){}", 1},
		{"web worker takes credential", "internal/runtime/executor", "import \"" + auth + "\"\nfunc (chatGPTWebReloginFlights) accept(*auth.Auth){}", 0},
		{"web executor adapter owns manager", "internal/runtime/executor", "import a \"" + auth + "\"\ntype ChatGPTWebExecutor struct{owner *a.Manager}", 0},
		{"web login table retains executor", "internal/runtime/executor", "type chatGPTWebReloginFlights struct{owner *ChatGPTWebExecutor}", 1},
		{"web login commit retains executor", "internal/runtime/executor", "func (webReloginCommit) save(e *ChatGPTWebExecutor){}", 1},
		{"web login commit uses conditional writes", "internal/runtime/executor", "type webReloginCommit struct{directory webReloginDirectory}", 0},
		{"shared login table", "internal/runtime/executor", "var shared chatGPTWebReloginFlights", 1},
		{"web queue retains executor", "internal/runtime/executor", "type chatGPTWebReloginQueue struct{executor *ChatGPTWebExecutor}", 1},
		{"web queue capability", "internal/runtime/executor", "type chatGPTWebReloginQueue struct{target chatGPTWebReloginTarget}", 0},
		{"shared session aliases", "internal/cache", "var aliases = NewCodexIdentityAliases()", 1},
		{"shared session type", "internal/runtime/executor", "var sessions map[string]*codexWebsocketSessionStore", 1},
		{"shared runtime literal", "internal/runtime/executor", "var runtime = &SessionRuntime{}", 1},
		{"shared summary allocation", "sdk/cliproxy/auth", "var all = new(responseSummaries)", 1},
		{"shared tool cache", "sdk/api/handlers/openai", "var cache = newWebsocketToolPairRegistry()", 1},
		{"local runtime", "internal/runtime/executor", "func build(){var sessions SessionRuntime}", 0},
		{"account refresh parent", "internal/runtime/executor", "type chatGPTWebAccountInfoRuntime struct{owner *ChatGPTWebExecutor}", 1},
		{"account access parent", "internal/runtime/executor", "type accountInfoAccess struct{owner *ChatGPTWebExecutor}", 1},
		{"shared account task", "internal/runtime/executor", "var tasks *accountInfoTaskScope", 1},
		{"runtime factory", "internal/runtime/executor", "var build = func()*SessionRuntime{return &SessionRuntime{}}", 0},
		{"SDK login target owner", "sdk/auth", "type loginTarget struct{ parent *Manager }", 1},
		{"SDK login state", "sdk/auth", "var login = new(Manager)", 1},
		{"provider login SDK", "internal/auth/abc", "import _ \"" + modulePrefix + "sdk/auth\"", 1},
		{"provider callback", "internal/auth/abc", "import _ \"" + modulePrefix + "internal/auth/callback\"", 0},
		{"callback depends on provider", "internal/auth/callback", "import _ \"" + modulePrefix + "internal/auth/abc\"", 1},
		{"callback listener", "internal/auth/callback", "var pending *listenerRun", 1},
		{"provider service", "internal/auth/abc", "import _ \"" + modulePrefix + "sdk/cliproxy\"", 1},
		{"provider contract", "sdk/auth", "import _ \"" + modulePrefix + "sdk/cliproxy/auth\"", 0},
		{"SDK command", "sdk/auth", "import _ \"" + modulePrefix + "internal/cmd\"", 1},
		{"task state", "internal/api/handlers/management", "var tasks = newChatGPTWebLoginTaskManager()", 1},
		{"task lease", "internal/api/handlers/management", "type credentialTaskLease struct{fn func(*Handler)}", 1},
		{"OAuth worker", "internal/api/handlers/management", "type loginWorker struct{owner *Handler}", 1},
		{"shared callbacks", "internal/api/handlers/management", "var ports = &callbackForwarders{}", 1},
		{"shared replay", "internal/runtime/executor/helps", "var cached map[string]*codexReplayHistory", 1},
		{"panel service", "internal/managementasset", "import _ \"" + modulePrefix + "internal/api\"", 1},
		{"panel updater", "internal/managementasset", "var updater Updater", 1},
		{"computation service", "internal/sentinelservice", "import _ \"github.com/gin-gonic/gin\"", 1},
		{"service constructor", "internal/sentinelservice", "var listener, err = New(cfg)", 1},
		{"provider factory", "sdk/auth", "var build = NewManager", 0},
		{"shared login", "sdk/auth", "var login = NewManager(store)", 1},
		{"shared service", "internal/sentinelservice", "var listener = &Service{}", 1},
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
