package analyzers

import (
	"go/ast"
	"go/types"
	"strings"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/passes/inspect"
	"golang.org/x/tools/go/ast/inspector"
)

// ConfigCutoffAnalyzer flags runtime function calls that pass a DefaultMax* /
// Default*Cutoff* / Default*Threshold* / Default*Cap* / Default*Limit* constant
// directly as an argument instead of plumbing a configured value (with Default*
// used strictly as a flag/env/config fallback).
var ConfigCutoffAnalyzer = &analysis.Analyzer{
	Name:     "configcutoff",
	Doc:      "forbids passing DefaultMax*/Default*Cutoff*/Default*Threshold* constants directly to runtime calls instead of wiring config",
	Requires: []*analysis.Analyzer{inspect.Analyzer},
	Run:      runConfigCutoff,
}

func runConfigCutoff(pass *analysis.Pass) (any, error) {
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
		if isAllowedDefaultArgCallee(pass, call) {
			return
		}
		for _, arg := range call.Args {
			ident := unwrapDefaultCutoffIdent(pass, arg)
			if ident == nil {
				continue
			}
			pass.Report(analysis.Diagnostic{
				Pos: ident.Pos(),
				End: ident.End(),
				Message: "hardcoded operational default constant " + ident.Name +
					" passed directly to runtime call; plumb a configured value from config/flags/env and apply " +
					ident.Name + " only as a fallback default (AGENTS.md Golden Path: Operational thresholds, cutoffs & limits)",
			})
		}
	})
	return nil, nil
}

func isAllowedDefaultArgCallee(pass *analysis.Pass, call *ast.CallExpr) bool {
	var fnName, pkgPath string
	switch fun := unwrapParens(call.Fun).(type) {
	case *ast.Ident:
		fnName = fun.Name
		if obj := pass.TypesInfo.Uses[fun]; obj != nil && obj.Pkg() != nil {
			pkgPath = obj.Pkg().Path()
		}
	case *ast.SelectorExpr:
		fnName = fun.Sel.Name
		if obj := pass.TypesInfo.Uses[fun.Sel]; obj != nil && obj.Pkg() != nil {
			pkgPath = obj.Pkg().Path()
		}
	}
	// Flag registration and env fallback helpers are the canonical places to wire
	// Default* fallback constants.
	if pkgPath == "flag" {
		return true
	}
	if strings.HasPrefix(fnName, "parse") && strings.Contains(fnName, "Env") {
		return true
	}
	if fnName == "max" || fnName == "min" {
		return true
	}
	if fnName == "SameOriginCheckRedirect" && strings.HasSuffix(pkgPath, "/pkg/httpx") {
		return true
	}
	return false
}

func unwrapDefaultCutoffIdent(pass *analysis.Pass, expr ast.Expr) *ast.Ident {
	expr = unwrapParens(expr)
	var ident *ast.Ident
	switch e := expr.(type) {
	case *ast.Ident:
		ident = e
	case *ast.SelectorExpr:
		ident = e.Sel
	default:
		return nil
	}
	obj, ok := pass.TypesInfo.Uses[ident].(*types.Const)
	if !ok || obj == nil {
		return nil
	}
	if !isOperationalCutoffConstName(ident.Name) {
		return nil
	}
	return ident
}

func isOperationalCutoffConstName(name string) bool {
	if !strings.HasPrefix(name, "Default") || len(name) <= len("Default") {
		return false
	}
	rest := name[len("Default"):]
	if strings.HasPrefix(rest, "Max") && len(rest) > len("Max") {
		return true
	}
	for _, kw := range []string{"Cutoff", "Threshold", "Cap", "Limit"} {
		if strings.Contains(rest, kw) {
			return true
		}
	}
	return false
}
