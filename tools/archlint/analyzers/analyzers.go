// Package analyzers implements custom go/analysis checks enforcing
// agentic-orchestration's PRODUCT.md invariants and canonical Go conventions
// (docs/go-architecture-conventions.md) with actionable remediation messages
// and SuggestedFixes (-fix).
package analyzers

import (
	"go/ast"
	"go/token"
	"strings"

	"golang.org/x/tools/go/analysis"
)

// All returns the canonical ordered set of archlint analyzers.
func All() []*analysis.Analyzer {
	return []*analysis.Analyzer{
		OutboundHTTPAnalyzer,
		HTTPErrLeakAnalyzer,
		HandlerGoroutineAnalyzer,
		UngatedSkipAnalyzer,
		DomainValidateAnalyzer,
		NoAELInRuntimeAnalyzer,
		ConfigCutoffAnalyzer,
	}
}

func isTestFile(pass *analysis.Pass, pos token.Pos) bool {
	if !pos.IsValid() {
		return false
	}
	return strings.HasSuffix(pass.Fset.Position(pos).Filename, "_test.go")
}

func isFakeFixturePkg(pkgPath string) bool {
	return strings.Contains(pkgPath, "/deploy/kind/fixtures/fake-")
}

func unwrapParens(expr ast.Expr) ast.Expr {
	for {
		p, ok := expr.(*ast.ParenExpr)
		if !ok {
			return expr
		}
		expr = p.X
	}
}
