package analyzers

import (
	"go/ast"
	"go/token"
	"go/types"
	"path/filepath"
	"strconv"
	"strings"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/inspect"
	"golang.org/x/tools/go/ast/inspector"
)

// UngatedSkipAnalyzer flags t.Skip/t.Skipf/t.SkipNow calls in Postgres/RLS tests
// that do not fail closed when AO_REQUIRE_POSTGRES_TESTS is set.
var UngatedSkipAnalyzer = &analysis.Analyzer{
	Name:     "ungatedskip",
	Doc:      "forbids ungated t.Skip in Postgres/RLS tests that omit AO_REQUIRE_POSTGRES_TESTS fail-closed checks",
	Requires: []*analysis.Analyzer{inspect.Analyzer},
	Run:      runUngatedSkip,
}

func runUngatedSkip(pass *analysis.Pass) (any, error) {
	insp, ok := pass.ResultOf[inspect.Analyzer].(*inspector.Inspector)
	if !ok {
		return nil, nil
	}
	insp.Preorder([]ast.Node{(*ast.FuncDecl)(nil)}, func(n ast.Node) {
		fd, ok := n.(*ast.FuncDecl)
		if !ok || fd.Body == nil || !isTestFile(pass, fd.Pos()) {
			return
		}
		fileName := strings.ToLower(filepath.Base(pass.Fset.Position(fd.Pos()).Filename))
		fnName := strings.ToLower(fd.Name.Name)

		isPostgresContext := strings.Contains(fileName, "postgres") ||
			strings.Contains(fileName, "rls") ||
			strings.Contains(fnName, "postgres") ||
			strings.Contains(fnName, "rls") ||
			blockContainsStringLiteral(fd.Body, "AO_TEST_POSTGRES_URL")
		if !isPostgresContext {
			return
		}
		if blockContainsStringLiteral(fd.Body, "AO_REQUIRE_POSTGRES_TESTS") {
			return
		}

		ast.Inspect(fd.Body, func(child ast.Node) bool {
			call, ok := child.(*ast.CallExpr)
			if !ok {
				return true
			}
			if isTestingSkipCall(pass.TypesInfo, call) {
				pass.Report(analysis.Diagnostic{
					Pos: call.Pos(),
					End: call.End(),
					Message: "Postgres/RLS test calls t.Skip without checking AO_REQUIRE_POSTGRES_TESTS; " +
						"fail closed with t.Fatalf when AO_REQUIRE_POSTGRES_TESTS=1 (AGENTS.md, docs/REVIEW_BASELINE.md §1)",
				})
			}
			return true
		})
	})
	return nil, nil
}

func blockContainsStringLiteral(root ast.Node, needle string) bool {
	found := false
	ast.Inspect(root, func(n ast.Node) bool {
		if found {
			return false
		}
		lit, ok := n.(*ast.BasicLit)
		if !ok || lit.Kind != token.STRING {
			return true
		}
		if val, err := strconv.Unquote(lit.Value); err == nil && strings.Contains(val, needle) {
			found = true
			return false
		}
		return true
	})
	return found
}

func isTestingSkipCall(info *types.Info, call *ast.CallExpr) bool {
	sel, ok := unwrapParens(call.Fun).(*ast.SelectorExpr)
	if !ok {
		return false
	}
	switch sel.Sel.Name {
	case "Skip", "Skipf", "SkipNow":
	default:
		return false
	}
	selInfo := info.Selections[sel]
	if selInfo == nil {
		return false
	}
	named := derefNamed(selInfo.Recv())
	if named == nil || named.Obj() == nil || named.Obj().Pkg() == nil {
		return false
	}
	if named.Obj().Pkg().Path() != "testing" {
		return false
	}
	switch named.Obj().Name() {
	case "T", "B", "F", "TB", "common":
		return true
	default:
		return false
	}
}
