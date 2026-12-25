package main

import (
	"go/ast"
	"go/token"
	"path"
	"strconv"
	"strings"
)

// A standalone node must build without account clients or credential
// storage. Check the complete set of shared application dependencies so
// that adding an indirect dependency through a value package is caught.
func computeBoundary(file string, f *ast.File, add func(string, token.Pos)) {
	dir := path.Dir(file)
	web := dir == "internal/auth/chatgptweb"
	switch dir {
	case "internal/sentinel", "internal/sentinelservice", "internal/sentinelcompat", "internal/sentinelconfig", "internal/browserprofile", "internal/auth/chatgptweb":
	default:
		return
	}
	for _, imp := range f.Imports {
		id, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			continue
		}
		if web && moduleImport(id, "internal/sentinel") && path.Base(file) != "sentinel_adapter.go" {
			add("route Web authentication through the Sentinel adapter", imp.Pos())
		} else if !web && strings.HasPrefix(id, modulePrefix) && !computeDependency(dir, strings.TrimPrefix(id, modulePrefix)) {
			add("unexpected computation dependency "+id, imp.Pos())
		}
		if id == "net/http" || id == "github.com/bogdanfinn/fhttp" {
			if dir == "internal/browserprofile" {
				add("browser profile values must not own HTTP transport", imp.Pos())
				continue
			}
			name := "http"
			if imp.Name != nil {
				name = imp.Name.Name
			}
			if name == "." {
				add("use a qualified HTTP import", imp.Pos())
				continue
			}
			for _, decl := range f.Decls {
				checkSharedHTTP(decl, name, add)
			}
		}
	}
}

func computeDependency(dir, id string) bool {
	switch dir {
	case "internal/sentinelservice":
		return id == "internal/sentinel" || id == "internal/sentinelconfig" || id == "internal/browserprofile"
	case "internal/sentinel":
		return id == "internal/browserprofile" || id == "internal/sentinelcompat" || id == "internal/sentinelconfig"
	case "internal/sentinelconfig":
		return id == "internal/sentinelcompat"
	}
	return false
}

// This is a syntax check. Leave constructors and request-scoped locals alone.
func checkSharedHTTP(decl ast.Decl, name string, add func(string, token.Pos)) {
	d, ok := decl.(*ast.GenDecl)
	if !ok || d.Tok != token.VAR {
		return
	}
	ast.Inspect(d, func(n ast.Node) bool {
		switch v := n.(type) {
		case *ast.FuncLit, *ast.FuncType:
			return false
		case *ast.SelectorExpr:
			qualifier, ok := ast.Unparen(v.X).(*ast.Ident)
			if !ok || qualifier.Name != name {
				return true
			}
			switch v.Sel.Name {
			case "Client", "Transport", "RoundTripper", "DefaultClient", "DefaultTransport":
				add("HTTP clients and connection pools need an instance owner", v.Pos())
			}
			return false
		}
		return true
	})
}
