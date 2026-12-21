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

var ownershipRules = map[string]ownershipRule{
	"sdk/cliproxy":                     {"Service", []string{"modelSyncQueue", "maintenanceQueue", "modelOperationLocks", "usageWriterLoop", "usageRestoreState"}},
	"sdk/cliproxy/auth":                {"Manager", []string{"credentialDirectory", "credentialChange", "credentialReader", "credentialWriter", "authTransports", "refreshCoordinatorState", "persistenceGate", "resultPipeline", "schedulerAttempt", "candidateRules"}},
	"internal/usage":                   {"RequestStatistics", []string{"detailLookup", "retainedWindow", "usageTimeline", "usageQueries", "historyState"}},
	"internal/api/handlers/management": {"Handler", []string{"configurationStore", "managementAccess", "managementTasks", "managementLifetime", "providerListSnapshot", "usageHistoryOperation", "planRefreshController", "credentialHookStore", "usageManagement"}},
}

// Keep this scan source-based like the existing structure checks. It inspects
// explicit types and imports, including files for other target platforms.
// It cannot infer types behind aliases or the objects captured by callbacks.
func (r *report) checkBoundaries(file string, f *ast.File, line func(token.Pos) int) {
	dir := path.Dir(file)
	rule, checkOwner := ownershipRules[dir]
	core := dir == "internal/credentialedit" || dir == "internal/usage" || dir == "internal/registry" || dir == "sdk/cliproxy/auth" || dir == "sdk/cliproxy/usage"
	if !checkOwner && !core {
		return
	}
	add := func(reason string, pos token.Pos) {
		r.findings = append(r.findings, finding{file, reason, boundaryMetric, line(pos), 1})
	}
	registryName := ""
	for _, imp := range f.Imports {
		id, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			continue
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
		if checkOwner {
			rule.checkDeclaration(decl, add)
		}
	}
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
			return false
		case *ast.Ident:
			found = found || v.Name == name
		}
		return !found
	})
	return found
}
