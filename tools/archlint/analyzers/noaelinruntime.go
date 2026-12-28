package analyzers

import (
	"go/ast"
	"go/constant"
	"go/token"
	"go/types"
	"strconv"
	"strings"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/inspect"
	"golang.org/x/tools/go/ast/inspector"
)

// NoAELInRuntimeAnalyzer enforces PRODUCT.md Invariant #12 and AEL constraint
// `ao_runtime_tool_agnostic`: ao runtime binaries and shared libraries must
// never invoke the `ael` binary or parse `.ael/kcl.mod` / `.ael/ael.pins`.
var NoAELInRuntimeAnalyzer = &analysis.Analyzer{
	Name:     "noaelinruntime",
	Doc:      "forbids invoking ael binaries or inspecting .ael/kcl.mod or .ael/ael.pins from ao runtime code",
	Requires: []*analysis.Analyzer{inspect.Analyzer},
	Run:      runNoAELInRuntime,
}

var forbiddenAELRuntimeNeedles = []string{
	".ael/kcl.mod",
	".ael/ael.pins",
	"ael --no-daemon",
}

func runNoAELInRuntime(pass *analysis.Pass) (any, error) {
	pkgPath := pass.Pkg.Path()
	if strings.Contains(pkgPath, "/internal/archtest") ||
		strings.Contains(pkgPath, "/tools/archlint") ||
		strings.Contains(pkgPath, "/deploy/") {
		return nil, nil
	}

	insp, ok := pass.ResultOf[inspect.Analyzer].(*inspector.Inspector)
	if !ok {
		return nil, nil
	}
	insp.Preorder([]ast.Node{(*ast.CallExpr)(nil), (*ast.BasicLit)(nil)}, func(n ast.Node) {
		if isTestFile(pass, n.Pos()) {
			return
		}
		switch node := n.(type) {
		case *ast.CallExpr:
			cmdArg, ok := execCommandBinaryArg(pass.TypesInfo, node)
			if !ok {
				return
			}
			if val, ok := evalStringConst(pass.TypesInfo, cmdArg); ok && strings.TrimSpace(val) == "ael" {
				pass.Report(analysis.Diagnostic{
					Pos: node.Pos(),
					End: node.End(),
					Message: "ao runtime code must not execute the ael binary; keep ao 100% target-repo-tool-agnostic " +
						"(PRODUCT.md Invariant #12, .ael constraint ao_runtime_tool_agnostic)",
				})
			}
		case *ast.BasicLit:
			if node.Kind != token.STRING {
				return
			}
			val, err := strconv.Unquote(node.Value)
			if err != nil {
				return
			}
			lower := strings.ToLower(val)
			for _, needle := range forbiddenAELRuntimeNeedles {
				if strings.Contains(lower, needle) {
					pass.Report(analysis.Diagnostic{
						Pos: node.Pos(),
						End: node.End(),
						Message: "ao runtime code must not inspect " + needle + "; keep ao 100% target-repo-tool-agnostic " +
							"(PRODUCT.md Invariant #12, .ael constraint ao_runtime_tool_agnostic)",
					})
					return
				}
			}
		}
	})
	return nil, nil
}

func execCommandBinaryArg(info *types.Info, call *ast.CallExpr) (ast.Expr, bool) {
	sel, ok := unwrapParens(call.Fun).(*ast.SelectorExpr)
	if !ok {
		return nil, false
	}
	fn, ok := info.Uses[sel.Sel].(*types.Func)
	if !ok || fn.Pkg() == nil || fn.Pkg().Path() != "os/exec" {
		return nil, false
	}
	switch fn.Name() {
	case "Command":
		if len(call.Args) >= 1 {
			return call.Args[0], true
		}
	case "CommandContext":
		if len(call.Args) >= 2 {
			return call.Args[1], true
		}
	}
	return nil, false
}

func evalStringConst(info *types.Info, expr ast.Expr) (string, bool) {
	if info == nil || expr == nil {
		return "", false
	}
	tv, ok := info.Types[expr]
	if !ok || tv.Value == nil || tv.Value.Kind() != constant.String {
		return "", false
	}
	return constant.StringVal(tv.Value), true
}
