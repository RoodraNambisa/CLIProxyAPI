// Command structure reports maintainability hotspots without building the server.
// Run from the repository root. -base flags only new or growing hotspots.
package main

import (
	"cmp"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
)

const (
	fileLimit         = 1000
	functionLimit     = 300
	branchLimit       = 80
	longFunctionLines = 200
	longBranchLimit   = 40
	longBranchMetric  = "long function branch score"
)

type finding struct {
	file, function, metric string
	line, value            int
}

type report struct {
	files, functions int
	findings         []finding
}

func (r *report) scan(path string, src []byte) error {
	fs := token.NewFileSet()
	f, err := parser.ParseFile(fs, path, src, parser.ParseComments|parser.SkipObjectResolution)
	if err != nil {
		return err
	}
	if ast.IsGenerated(f) {
		return nil
	}
	r.files++
	if size := fs.File(f.Pos()).LineCount(); size >= fileLimit {
		r.findings = append(r.findings, finding{path, "", "file lines", 1, size})
	}
	line := func(p token.Pos) int { return fs.PositionFor(p, false).Line }
	r.checkBoundaries(path, f, line)
	// Named closures in the same scope have independent histories. Moving
	// complexity from one sibling to another must not share an allowance.
	closures := make(map[*ast.FuncLit]string)
	bind := func(name *ast.Ident, value ast.Expr) {
		if fn, ok := ast.Unparen(value).(*ast.FuncLit); ok && name != nil && name.Name != "_" {
			closures[fn] = name.Name
		}
	}
	var visit func(ast.Node, string)
	visit = func(root ast.Node, parent string) {
		branches := 1
		ast.Inspect(root, func(node ast.Node) bool {
			if node == root {
				return true
			}
			switch n := node.(type) {
			case *ast.FuncDecl:
				name := n.Name.Name
				if n.Recv != nil {
					name = strings.TrimPrefix(types.ExprString(n.Recv.List[0].Type), "*") + "." + name
				}
				if n.Body != nil {
					visit(n, name)
				}
				return false
			case *ast.AssignStmt:
				if len(n.Lhs) == len(n.Rhs) {
					for i, lhs := range n.Lhs {
						name, _ := ast.Unparen(lhs).(*ast.Ident)
						bind(name, n.Rhs[i])
					}
				}
			case *ast.ValueSpec:
				if len(n.Names) == len(n.Values) {
					for i, name := range n.Names {
						bind(name, n.Values[i])
					}
				}
			case *ast.FuncLit:
				name := closures[n]
				if name == "" {
					name = "(func)"
				}
				if parent != "" {
					name = parent + "." + name
				}
				visit(n, name)
				return false
			case *ast.IfStmt, *ast.RangeStmt, *ast.ForStmt:
				branches++
			case *ast.CaseClause:
				if n.List != nil {
					branches++
				}
			case *ast.CommClause:
				if n.Comm != nil {
					branches++
				}
			case *ast.BinaryExpr:
				if n.Op == token.LAND || n.Op == token.LOR {
					branches++
				}
			}
			return true
		})
		if parent == "" {
			return
		}
		r.functions++
		start := line(root.Pos())
		size := line(root.End()) - start + 1
		if size >= functionLimit {
			r.findings = append(r.findings, finding{path, parent, "function lines", start, size})
		}
		if branches >= branchLimit {
			r.findings = append(r.findings, finding{path, parent, "branch score", start, branches})
		} else if size >= longFunctionLines && branches >= longBranchLimit {
			r.findings = append(r.findings, finding{path, parent, longBranchMetric, start, branches})
		}
	}
	visit(f, "")
	return nil
}

func currentReport() (report, error) {
	var r report
	for _, root := range []string{"cmd", "internal", "sdk"} {
		err := filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() {
				if entry.Name() == "testdata" || entry.Name() == "vendor" || strings.HasPrefix(entry.Name(), ".") {
					return filepath.SkipDir
				}
				return nil
			}
			if !entry.Type().IsRegular() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			src, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			return r.scan(filepath.ToSlash(path), src)
		})
		if err != nil {
			return r, err
		}
	}
	return r, nil
}

func git(args ...string) ([]byte, error) {
	b, err := exec.Command("git", args...).Output()
	if err != nil {
		return nil, fmt.Errorf("git %s: %w", strings.Join(args, " "), err)
	}
	return b, nil
}

// Parse only the base files with findings in the working tree. Missing paths
// count as new. A missing ref, unreadable blob or invalid Go file is an error.
func baseReport(ref string, findings []finding) (report, error) {
	var r report
	hash, err := git("rev-parse", "--verify", "--end-of-options", ref+"^{commit}")
	if err != nil {
		return r, err
	}
	commit := strings.TrimSpace(string(hash))
	list, err := git("ls-tree", "-r", "--name-only", "-z", commit)
	if err != nil {
		return r, err
	}
	exists := make(map[string]bool)
	for _, path := range strings.Split(string(list), "\x00") {
		exists[path] = true
	}
	for _, f := range findings {
		if !exists[f.file] {
			continue
		}
		delete(exists, f.file)
		src, err := git("cat-file", "blob", commit+":"+f.file)
		if err != nil {
			return r, err
		}
		if err := r.scan(f.file, src); err != nil {
			return r, err
		}
	}
	return r, nil
}

// Compare equal names by descending size so adding a short callback or
// moving a declaration within its file cannot shift unrelated baselines.
func regressions(current, base []finding) []finding {
	type key struct{ file, name, metric string }
	allowance := map[key][]int{}
	for _, f := range base {
		k := key{f.file, f.function, f.metric}
		allowance[k] = append(allowance[k], f.value)
	}
	for _, values := range allowance {
		slices.Sort(values)
	}
	ordered := slices.Clone(current)
	slices.SortStableFunc(ordered, func(a, b finding) int { return cmp.Compare(b.value, a.value) })
	var result []finding
	for _, f := range ordered {
		k := key{f.file, f.function, f.metric}
		v := allowance[k]
		if len(v) == 0 || f.value > v[len(v)-1] {
			result = append(result, f)
			continue
		}
		allowance[k] = v[:len(v)-1]
	}
	return result
}

func run(base string, top int, check bool) (bool, error) {
	r, err := currentReport()
	if err != nil {
		return false, err
	}
	previous := report{}
	if base != "" {
		previous, err = baseReport(base, r.findings)
		if err != nil {
			return false, err
		}
	}
	rows := regressions(r.findings, previous.findings)
	fmt.Printf("%d files, %d functions. Thresholds: %d file lines, %d function lines, %d branch score, %d branch score for functions of %d+ lines.\n", r.files, r.functions, fileLimit, functionLimit, branchLimit, longBranchLimit, longFunctionLines)
	if base != "" {
		fmt.Printf("New or larger since %s: %d\n", base, len(rows))
	}
	for _, metric := range []string{"file lines", "function lines", "branch score", longBranchMetric, boundaryMetric} {
		count := 0
		for _, f := range rows {
			if f.metric != metric {
				continue
			}
			count++
			if top <= 0 || count <= top {
				fmt.Printf("%-14s %5d  %s:%d %s\n", metric, f.value, f.file, f.line, f.function)
			}
		}
		fmt.Printf("%s: %d findings\n", metric, count)
	}
	return (check || base != "") && len(rows) > 0, nil
}

func main() {
	base := flag.String("base", "", "compare against a local Git revision and fail on regressions")
	check := flag.Bool("check", false, "fail on any reported finding, even without a Git baseline")
	top := flag.Int("top", 10, "show N examples per metric (0 for all)")
	flag.Parse()
	if flag.NArg() != 0 || *top < 0 {
		flag.Usage()
		os.Exit(2)
	}
	failed, err := run(*base, *top, *check)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if failed {
		os.Exit(1)
	}
}
