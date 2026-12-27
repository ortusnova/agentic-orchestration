package analyzers

import (
	"go/ast"
	"go/types"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/inspect"
	"golang.org/x/tools/go/ast/inspector"
)

// HandlerGoroutineAnalyzer flags untracked `go ...` statements inside HTTP
// handler functions (`func(http.ResponseWriter, *http.Request)`) in non-test code.
var HandlerGoroutineAnalyzer = &analysis.Analyzer{
	Name:     "handlergoroutine",
	Doc:      "forbids untracked goroutines spawned directly inside HTTP handlers",
	Requires: []*analysis.Analyzer{inspect.Analyzer},
	Run:      runHandlerGoroutine,
}

func runHandlerGoroutine(pass *analysis.Pass) (any, error) {
	if isFakeFixturePkg(pass.Pkg.Path()) {
		return nil, nil
	}

	insp, ok := pass.ResultOf[inspect.Analyzer].(*inspector.Inspector)
	if !ok {
		return nil, nil
	}
	insp.Preorder([]ast.Node{(*ast.FuncDecl)(nil), (*ast.FuncLit)(nil)}, func(n ast.Node) {
		var (
			sig  *types.Signature
			body *ast.BlockStmt
		)
		switch fn := n.(type) {
		case *ast.FuncDecl:
			if fn.Body == nil || isTestFile(pass, fn.Pos()) {
				return
			}
			obj, ok := pass.TypesInfo.Defs[fn.Name].(*types.Func)
			if !ok {
				return
			}
			sig, _ = obj.Type().(*types.Signature)
			body = fn.Body
		case *ast.FuncLit:
			if fn.Body == nil || isTestFile(pass, fn.Pos()) {
				return
			}
			sig, _ = pass.TypesInfo.TypeOf(fn).(*types.Signature)
			body = fn.Body
		}

		if !isHTTPHandlerSignature(sig) {
			return
		}

		ast.Inspect(body, func(child ast.Node) bool {
			// Do not descend into nested FuncLits; they will be checked separately if
			// they are handlers, and callbacks passed to errgroup/WaitGroup are tracked.
			if _, isLit := child.(*ast.FuncLit); isLit {
				return false
			}
			goStmt, ok := child.(*ast.GoStmt)
			if !ok {
				return true
			}
			pass.Report(analysis.Diagnostic{
				Pos: goStmt.Pos(),
				End: goStmt.End(),
				Message: "untracked goroutine spawned directly inside HTTP handler; " +
					"bind async work to a lifecycle context with errgroup.Group or sync.WaitGroup and panic recovery " +
					"(PRODUCT.md Invariant #11, AGENTS.md)",
			})
			return true
		})
	})
	return nil, nil
}

func isHTTPHandlerSignature(sig *types.Signature) bool {
	if sig == nil || sig.Results().Len() != 0 || sig.Params().Len() != 2 {
		return false
	}
	return isNamedNetHTTPType(sig.Params().At(0).Type(), "ResponseWriter", false) &&
		isNamedNetHTTPType(sig.Params().At(1).Type(), "Request", true)
}

func isNamedNetHTTPType(t types.Type, wantName string, wantPtr bool) bool {
	if wantPtr {
		ptr, ok := t.(*types.Pointer)
		if !ok {
			return false
		}
		t = ptr.Elem()
	}
	named, ok := t.(*types.Named)
	if !ok || named.Obj() == nil || named.Obj().Pkg() == nil {
		return false
	}
	return named.Obj().Pkg().Path() == "net/http" && named.Obj().Name() == wantName
}
