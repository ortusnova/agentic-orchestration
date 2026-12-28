package analyzers

import (
	"go/ast"
	"go/token"
	"go/types"
	"strconv"
	"strings"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/inspect"
	"golang.org/x/tools/go/ast/inspector"
)

// OutboundHTTPAnalyzer flags zero-value http.Client{} literals and http.Server{}
// literals missing ReadHeaderTimeout in non-test production code.
var OutboundHTTPAnalyzer = &analysis.Analyzer{
	Name:     "outboundhttp",
	Doc:      "forbids zero-value http.Client{} and http.Server{} without ReadHeaderTimeout outside pkg/httpx",
	Requires: []*analysis.Analyzer{inspect.Analyzer},
	Run:      runOutboundHTTP,
}

func runOutboundHTTP(pass *analysis.Pass) (any, error) {
	pkgPath := pass.Pkg.Path()
	if strings.HasSuffix(pkgPath, "/pkg/httpx") || isFakeFixturePkg(pkgPath) {
		return nil, nil
	}

	fileHasTimeImport := make(map[*token.File]bool, len(pass.Files))
	for _, f := range pass.Files {
		tf := pass.Fset.File(f.Pos())
		if tf == nil {
			continue
		}
		for _, imp := range f.Imports {
			if unq, err := strconv.Unquote(imp.Path.Value); err == nil && unq == "time" && imp.Name == nil {
				fileHasTimeImport[tf] = true
				break
			}
		}
	}

	insp, ok := pass.ResultOf[inspect.Analyzer].(*inspector.Inspector)
	if !ok {
		return nil, nil
	}
	insp.Preorder([]ast.Node{(*ast.CompositeLit)(nil)}, func(n ast.Node) {
		lit, ok := n.(*ast.CompositeLit)
		if !ok || isTestFile(pass, lit.Pos()) {
			return
		}
		t := pass.TypesInfo.TypeOf(lit)
		named := derefNamed(t)
		if named == nil || named.Obj() == nil || named.Obj().Pkg() == nil {
			return
		}
		if named.Obj().Pkg().Path() != "net/http" {
			return
		}

		switch named.Obj().Name() {
		case "Client":
			if len(lit.Elts) == 0 {
				pass.Report(analysis.Diagnostic{
					Pos: lit.Pos(),
					End: lit.End(),
					Message: "zero-value http.Client{} has no timeouts or SSRF/redirect guards; " +
						"use pkg/httpx.NewOutboundClient(...) or set explicit Timeout/Transport (PRODUCT.md Invariant #6 & #8)",
				})
			}
		case "Server":
			if !compositeLitHasField(lit, "ReadHeaderTimeout") {
				diag := analysis.Diagnostic{
					Pos: lit.Pos(),
					End: lit.End(),
					Message: "http.Server literal omits ReadHeaderTimeout; " +
						"use pkg/httpx.NewServer(...) or set ReadHeaderTimeout explicitly (PRODUCT.md Invariant #6)",
				}
				if tf := pass.Fset.File(lit.Pos()); tf != nil && fileHasTimeImport[tf] {
					diag.SuggestedFixes = []analysis.SuggestedFix{suggestReadHeaderTimeout(pass, lit)}
				}
				pass.Report(diag)
			}
		}
	})
	return nil, nil
}

func derefNamed(t types.Type) *types.Named {
	if t == nil {
		return nil
	}
	if ptr, ok := t.(*types.Pointer); ok {
		t = ptr.Elem()
	}
	named, _ := t.(*types.Named)
	return named
}

func compositeLitHasField(lit *ast.CompositeLit, field string) bool {
	for _, elt := range lit.Elts {
		kv, ok := elt.(*ast.KeyValueExpr)
		if !ok {
			continue
		}
		if ident, ok := kv.Key.(*ast.Ident); ok && ident.Name == field {
			return true
		}
	}
	return false
}

func suggestReadHeaderTimeout(pass *analysis.Pass, lit *ast.CompositeLit) analysis.SuggestedFix {
	if len(lit.Elts) == 0 {
		return analysis.SuggestedFix{
			Message: "add ReadHeaderTimeout: 10 * time.Second",
			TextEdits: []analysis.TextEdit{{
				Pos:     lit.Lbrace + 1,
				End:     lit.Rbrace,
				NewText: []byte("ReadHeaderTimeout: 10 * time.Second"),
			}},
		}
	}
	lLine := pass.Fset.Position(lit.Lbrace).Line
	rLine := pass.Fset.Position(lit.Rbrace).Line
	last := lit.Elts[len(lit.Elts)-1]
	if lLine == rLine {
		return analysis.SuggestedFix{
			Message: "add ReadHeaderTimeout: 10 * time.Second",
			TextEdits: []analysis.TextEdit{{
				Pos:     last.End(),
				End:     lit.Rbrace,
				NewText: []byte(", ReadHeaderTimeout: 10 * time.Second"),
			}},
		}
	}
	return analysis.SuggestedFix{
		Message: "add ReadHeaderTimeout: 10 * time.Second",
		TextEdits: []analysis.TextEdit{{
			Pos:     lit.Rbrace,
			End:     lit.Rbrace,
			NewText: []byte("\tReadHeaderTimeout: 10 * time.Second,\n"),
		}},
	}
}
