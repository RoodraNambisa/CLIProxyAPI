package main

import (
	"go/ast"
	"go/token"
	"go/types"
	"path"
	"slices"
	"strconv"
	"strings"
)

const boundaryMetric = "module boundary"
const modulePrefix = "github.com/router-for-me/CLIProxyAPI/v6/"

// Components may use a narrow interface or callback. Reintroducing their
// coordinator as a dependency would make them impossible to test in isolation.
type ownershipRule struct {
	coordinator string
	components  []string
}

var loginAndBatchState = []string{
	"loginWorker", "oauthSession", "oauthSessionStore", "callbackForwarders", "callbackForwarder", "callbackLease",
	"credentialTaskOperation", "credentialTaskLease", "chatGPTWebLoginTaskManager", "chatGPTWebMutationTaskManager", "codexAgentIdentityTaskManager",
}

// Queue and account workers consume capabilities. Only the executor
// adapter needs the complete credential manager.
var webWorkerState = []string{
	"chatGPTWebWork", "ChatGPTWebLoginCoordinator", "chatGPTWebReloginQueue",
	"chatGPTWebReloginFlights", "chatGPTWebReloginFlight", "webReloginCommit",
	"chatGPTWebAccountInfoRuntime", "accountInfoAccess", "accountInfoTaskScope",
	"accountInfoWaitList", "accountInfoReadyQueue", "accountInfoScheduleQueue",
}
var webWorkerComponents = slices.Concat(webWorkerState, []string{
	"chatGPTWebReloginTarget", "webReloginDirectory", "accountInfoDirectory", "accountInfoSource",
})

var ownershipRules = map[string]ownershipRule{
	webAuthPackage:              {"Service", webLoginComponents},
	"internal/runtime/executor": {"ChatGPTWebExecutor", webWorkerComponents},
	"sdk/auth":                  {"Manager", []string{"loginTarget", "callbackWait"}},
	"sdk/cliproxy": {"Service", []string{
		"modelSyncQueue", "maintenanceQueue", "modelOperationLocks", "usageWriterLoop", "usageRestoreState", "serviceLifetime",
	}},
	"sdk/cliproxy/auth": {"Manager", []string{
		"credentialDirectory", "credentialStorage", "credentialChange", "credentialUpdate", "credentialRemoval", "removalPlan", "retainedSource", "updatePublication", "lifecycleHooks", "hookList", "credentialReader", "credentialWriter", "authTransports",
		"authMaintenanceState", "maintenanceCall", "maintenanceRunner", "libraryCleanupJob", "LibraryCleanupTarget",
		"executorDirectory", "executorLifecycle", "executorRetirement", "providerDispatch", "responseSummaries", "streamAttempt", "streamDelivery", "streamBodies",
		"refreshCoordinatorState", "refreshScheduleSource", "authAutoRefreshLoop", "persistenceGate", "resultPipeline",
		"requestRounds", "authScheduler", "schedulerAttempt", "candidateRules", "prioritySelection", "compatibilitySelection", "recoveryPreview", "weightedRequestReservation",
		"modelLookup", "modelResolver", "previewInputs", "previewScope", "providerPolicy", "outcomePolicy",
	}},
	"internal/usage": {"RequestStatistics", []string{"detailLookup", "retainedWindow", "usageTimeline", "usageQueries", "historyState"}},
	"internal/api/handlers/management": {"Handler", slices.Concat(loginAndBatchState, []string{
		"configurationStore", "configTransaction", "configPublication", "SettingsEndpoints", "ProviderKeysEndpoints",
		"managementAccess", "managementTasks", "managementLifetime", "libraryCleanupRequest", "providerListSnapshot", "planRefreshController",
		"credentialHookStore", "credentialOperation", "credentialEdit", "credentialView", "credentialDiagnostics", "credentialBinding", "accountDisclosure",
		"webCredentialWork", "webMutationBatch", "identityConversion", "loginOwner", "captureEndpoints", "LogEndpoints", "logResources", "logReaderSlots", "queuedCredential",
		"usageManagement", "usageHistoryOperation", "usageReport", "UsageReports", "usageDirectory", "usageQueryCaches",
	})},
}

// These types carry mutable state for one service or one request. Check
// package variables only. Local values, types and factory signatures are fine.
var scopedRuntimeTypes = map[string][]string{
	"internal/sentinel":               {"ComputePool", "ComputeServer", "ComputeSession", "RuntimeManager", "computeGeneration", "computeSDKSource", "LoginSession"},
	webAuthPackage:                    slices.Concat([]string{"Service", "LoginService", "Client"}, webLoginComponents),
	"internal/cache":                  {"CodexIdentityAliases"},
	"internal/auth/callback":          {"Server", "listenerRun", "Source"},
	"sdk/auth":                        {"Manager", "loginTarget", "callbackWait"},
	"internal/sentinelservice":        {"Service"},
	"internal/managementasset":        {"Updater", "updateTarget", "FileServer"},
	"internal/runtime/executor/helps": {"codexReplayHistory"},
	"sdk/cliproxy/auth":               {"executorDirectory", "authMaintenanceState", "maintenanceCall", "libraryCleanupJob", "LibraryCleanupManager", "responseSummaries", "streamDelivery", "streamAttempt", "streamBodies", "authScheduler", "credentialDirectory", "authTransports", "resultPipeline", "lifecycleHooks", "hookList"},
	"sdk/api/handlers/openai":         {"websocketToolPairRegistry", "websocketToolPairState"},
	"internal/runtime/executor":       slices.Concat(webWorkerState, []string{"SessionRuntime", "codexWebsocketSessionStore", "xaiWebsocketIDStateStore", "codexTurnStateOriginTracker"}),
	"internal/api/handlers/management": slices.Concat(loginAndBatchState, []string{
		"usageQueryCaches", "credentialBinding", "managementTasks", "logResources", "logReaderSlots", "serverIdentity", "managementAccess", "credentialResources",
	}),
}

// Keep this scan source-based like the existing structure checks. It inspects
// explicit types and imports, including files for other target platforms.
// It cannot infer types behind aliases or the objects captured by callbacks.
func (r *report) checkBoundaries(file string, f *ast.File, line func(token.Pos) int) {
	dir := path.Dir(file)
	rule, checkOwner := ownershipRules[dir]
	provider := dir == "internal/auth" || strings.HasPrefix(dir, "internal/auth/")
	independent := provider || dir == "sdk/auth" || dir == "internal/sentinelservice" || dir == "internal/managementasset"
	core := dir == "internal/credentialedit" || dir == "internal/usage" || dir == "internal/registry" || dir == "sdk/cliproxy/auth" || dir == "sdk/cliproxy/usage"
	scoped := scopedRuntimeTypes[dir]
	if !checkOwner && !core && !independent && len(scoped) == 0 && dir != "internal/pathlock" &&
		dir != "internal/browserprofile" && dir != "internal/sentinelconfig" && dir != "internal/sentinelcompat" && dir != "internal/sentinelcontract" {
		return
	}
	add := func(reason string, pos token.Pos) {
		r.findings = append(r.findings, finding{file, reason, boundaryMetric, line(pos), 1})
	}
	computeBoundary(file, f, add)
	checkLoginBoundaries(dir, f, add)
	registryName := ""
	var webDirectory ownershipRule
	for _, imp := range f.Imports {
		id, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			continue
		}
		if dir == "internal/pathlock" && strings.HasPrefix(id, modulePrefix) {
			add("file coordination must remain independent of application packages", imp.Pos())
		}
		if independent && forbiddenServiceImport(dir, id, provider) {
			add("service-independent package imports "+id, imp.Pos())
		}
		if core && transportImport(id) {
			add("core imports "+id, imp.Pos())
		}
		if dir == "internal/credentialedit" && (id == "net/http" || id == "github.com/gin-gonic/gin" ||
			moduleImport(id, "internal/store") || moduleImport(id, "sdk/cliproxy")) {
			add("credential edits must not depend on transport, persistence or service state", imp.Pos())
		}
		if dir == "internal/usage" && id == "github.com/gin-gonic/gin" && path.Base(file) != "request_metadata.go" {
			add("read HTTP metadata in request_metadata.go", imp.Pos())
		}
		if dir == "internal/runtime/executor" && id == modulePrefix+"sdk/cliproxy/auth" {
			name := "auth"
			if imp.Name != nil {
				name = imp.Name.Name
			}
			if name == "." {
				add("use a qualified credential manager import", imp.Pos())
			} else if name != "_" {
				webDirectory = ownershipRule{name + ".Manager", webWorkerComponents}
			}
		}
		if dir == "sdk/cliproxy/auth" && id == modulePrefix+"internal/registry" {
			registryName = "registry"
			if imp.Name != nil {
				registryName = imp.Name.Name
			}
			if registryName == "." {
				add("use a qualified registry import", imp.Pos())
			}
		}
	}
	for _, decl := range f.Decls {
		checkScopedVariables(dir, scoped, decl, add)
		if registryName != "" && !defaultRegistryConstructor(decl) {
			ast.Inspect(decl, func(n ast.Node) bool {
				sel, ok := n.(*ast.SelectorExpr)
				if ok && sel.Sel.Name == "GetGlobalRegistry" {
					if ident, ok := ast.Unparen(sel.X).(*ast.Ident); ok && ident.Name == registryName {
						add("inject the model registry through defaultModelRegistry", sel.Pos())
					}
				}
				return true
			})
		}
		if webDirectory.coordinator != "" {
			webDirectory.checkDeclaration(decl, add)
		}
		if checkOwner {
			rule.checkDeclaration(decl, add)
		}
	}
}

// Adapters compose these packages. Provider and callback code cannot own
// the API, command, or service that invokes them. SDK contracts remain available.
func forbiddenServiceImport(dir, id string, provider bool) bool {
	if dir == "internal/auth/callback" && strings.HasPrefix(id, modulePrefix) {
		return true
	}
	return transportImport(id) || moduleImport(id, "internal/cmd") || id == modulePrefix+"sdk/cliproxy" ||
		id == "github.com/gin-gonic/gin" || (provider && moduleImport(id, "sdk/auth"))
}

func moduleImport(id, prefix string) bool {
	return id == modulePrefix+prefix || strings.HasPrefix(id, modulePrefix+prefix+"/")
}

func transportImport(id string) bool {
	for _, prefix := range []string{"internal/api", "sdk/api", "internal/runtime/executor"} {
		if moduleImport(id, prefix) {
			return true
		}
	}
	return false
}

func defaultRegistryConstructor(d ast.Decl) bool {
	fn, ok := d.(*ast.FuncDecl)
	return ok && fn.Recv == nil && fn.Name.Name == "defaultModelRegistry"
}

func (rule ownershipRule) checkDeclaration(decl ast.Decl, add func(string, token.Pos)) {
	check := func(component string, node ast.Node) {
		if !slices.Contains(rule.components, component) {
			return
		}
		ast.Inspect(node, func(n ast.Node) bool {
			switch v := n.(type) {
			case *ast.SelectorExpr:
				return false // Foreign packages can have a type with the same name.
			case *ast.Field:
				if dependsOn(v.Type, rule.coordinator) {
					add(component+" must not depend on "+rule.coordinator, v.Pos())
					return false
				}
			}
			return true
		})
	}
	switch d := decl.(type) {
	case *ast.GenDecl:
		for _, spec := range d.Specs {
			if typ, ok := spec.(*ast.TypeSpec); ok {
				check(typ.Name.Name, typ.Type)
			}
		}
	case *ast.FuncDecl:
		if d.Recv != nil && len(d.Recv.List) > 0 {
			check(strings.TrimPrefix(types.ExprString(d.Recv.List[0].Type), "*"), d.Type)
		}
	}
}

func dependsOn(node ast.Expr, name string) bool {
	found := false
	ast.Inspect(node, func(n ast.Node) bool {
		switch v := n.(type) {
		case *ast.SelectorExpr:
			if pkg, ok := ast.Unparen(v.X).(*ast.Ident); ok && name == pkg.Name+"."+v.Sel.Name {
				found = true
			}
			return false
		case *ast.Ident:
			found = found || v.Name == name
		}
		return !found
	})
	return found
}

// Catch explicit types and constructor calls. A factory reference or
// function literal's locals do not create an instance at package scope.
func checkScopedVariables(dir string, names []string, decl ast.Decl, add func(string, token.Pos)) {
	vars, ok := decl.(*ast.GenDecl)
	if !ok || vars.Tok != token.VAR || len(names) == 0 {
		return
	}
	for _, spec := range vars.Specs {
		item, ok := spec.(*ast.ValueSpec)
		if !ok {
			continue
		}
		check := func(expr ast.Expr) {
			if expr == nil {
				return
			}
			ast.Inspect(expr, func(n ast.Node) bool {
				switch v := n.(type) {
				case *ast.FuncLit, *ast.FuncType, *ast.SelectorExpr:
					return false
				case *ast.CallExpr:
					fn, ok := ast.Unparen(v.Fun).(*ast.Ident)
					if ok && scopedConstructor(dir, names, fn.Name) {
						add(fn.Name+" needs an explicit runtime owner", fn.Pos())
						return false
					}
				case *ast.Ident:
					if slices.Contains(names, v.Name) {
						add(v.Name+" needs an explicit runtime owner", v.Pos())
						return false
					}
				}
				return true
			})
		}
		check(item.Type)
		for _, value := range item.Values {
			check(value)
		}
	}
}

func scopedConstructor(dir string, types []string, name string) bool {
	if name == "New" {
		return dir == "internal/auth/callback" || dir == "internal/sentinelservice"
	}
	for _, typ := range types {
		suffix := strings.ToUpper(typ[:1]) + typ[1:]
		if name == "new"+suffix || name == "New"+suffix {
			return true
		}
	}
	return false
}
