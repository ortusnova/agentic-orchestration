package analyzers

import (
	"go/ast"
	"go/constant"
	"go/types"
	"strings"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/inspect"
	"golang.org/x/tools/go/ast/inspector"
)

// HTTPErrLeakAnalyzer flags HTTP 5xx error responses that pass raw err.Error()
// directly to http.Error or writeError/writeJSONError helpers.
var HTTPErrLeakAnalyzer = &analysis.Analyzer{
	Name:     "httperrleak",
	Doc:      "forbids exposing raw err.Error() on HTTP 5xx responses",
	Requires: []*analysis.Analyzer{inspect.Analyzer},
	Run:      runHTTPErrLeak,
}

func runHTTPErrLeak(pass *analysis.Pass) (any, error) {
	if isFakeFixturePkg(pass.Pkg.Path()) {
		return nil, nil
	}

	insp, ok := pass.ResultOf[inspect.Analyzer].(*inspector.Inspector)
	if !ok {
		return nil, nil
	}
	insp.Preorder([]ast.Node{(*ast.CallExpr)(nil)}, func(n ast.Node) {
		call, ok := n.(*ast.CallExpr)
		if !ok || isTestFile(pass, call.Pos()) {
			return
		}

		statusIdx, msgIdx, ok := matchHTTPErrorCall(pass.TypesInfo, call)
		if !ok || statusIdx >= len(call.Args) || msgIdx >= len(call.Args) {
			return
		}

		status, ok := evalIntConstant(pass.TypesInfo, call.Args[statusIdx])
		if !ok || status < 500 {
			return
		}

		if exprCallsErrorMethod(pass.TypesInfo, call.Args[msgIdx]) {
			pass.Report(analysis.Diagnostic{
				Pos: call.Args[msgIdx].Pos(),
				End: call.Args[msgIdx].End(),
				Message: "HTTP 5xx response leaks raw err.Error(); route errors through the canonical domain error mapper " +
					"instead (PRODUCT.md Invariant #6 & #12, docs/REVIEW_BASELINE.md §2)",
			})
		}
	})
	return nil, nil
}

func matchHTTPErrorCall(info *types.Info, call *ast.CallExpr) (statusIdx, msgIdx int, ok bool) {
	switch fun := unwrapParens(call.Fun).(type) {
	case *ast.SelectorExpr:
		if fn, isFunc := info.Uses[fun.Sel].(*types.Func); isFunc && fn.Pkg() != nil {
			if fn.Pkg().Path() == "net/http" && fn.Name() == "Error" {
				// http.Error(w, msg, code)
				return 2, 1, true
			}
		}
		name := fun.Sel.Name
		if isWriteErrorHelperName(name) {
			return inferStatusAndMsgArgs(info, call)
		}
	case *ast.Ident:
		if isWriteErrorHelperName(fun.Name) {
			return inferStatusAndMsgArgs(info, call)
		}
	}
	return 0, 0, false
}

func isWriteErrorHelperName(name string) bool {
	lower := strings.ToLower(name)
	return lower == "writeerror" || lower == "writejsonerror" || lower == "writeapierror"
}

func inferStatusAndMsgArgs(info *types.Info, call *ast.CallExpr) (statusIdx, msgIdx int, ok bool) {
	statusIdx = -1
	msgIdx = -1
	for i, arg := range call.Args {
		if statusIdx < 0 {
			if _, isInt := evalIntConstant(info, arg); isInt {
				statusIdx = i
				continue
			}
		}
		if t := info.TypeOf(arg); t != nil {
			if b, isBasic := t.Underlying().(*types.Basic); isBasic && b.Kind() == types.String {
				// Prefer the last string argument (helpers often take (w, status, code, message)).
				msgIdx = i
			}
		}
	}
	if statusIdx >= 0 && msgIdx >= 0 {
		return statusIdx, msgIdx, true
	}
	return 0, 0, false
}

func evalIntConstant(info *types.Info, expr ast.Expr) (int64, bool) {
	if info == nil || expr == nil {
		return 0, false
	}
	tv, ok := info.Types[expr]
	if !ok || tv.Value == nil || tv.Value.Kind() != constant.Int {
		return 0, false
	}
	return constant.Int64Val(tv.Value)
}

func exprCallsErrorMethod(info *types.Info, expr ast.Expr) bool {
	found := false
	ast.Inspect(expr, func(n ast.Node) bool {
		if found {
			return false
		}
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		sel, ok := unwrapParens(call.Fun).(*ast.SelectorExpr)
		if !ok || sel.Sel.Name != "Error" || len(call.Args) != 0 {
			return true
		}
		if selInfo := info.Selections[sel]; selInfo != nil {
			if fn, ok := selInfo.Obj().(*types.Func); ok && fn.Name() == "Error" {
				if isErrorInterfaceType(selInfo.Recv()) {
					found = true
					return false
				}
			}
		}
		return true
	})
	return found
}

func isErrorInterfaceType(t types.Type) bool {
	if t == nil {
		return false
	}
	errType, ok := types.Universe.Lookup("error").Type().Underlying().(*types.Interface)
	if !ok {
		return false
	}
	return types.Implements(t, errType)
}
