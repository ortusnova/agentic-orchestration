package analyzers

import (
	"fmt"
	"go/ast"
	"go/token"
	"go/types"
	"strings"

	"golang.org/x/tools/go/analysis"
)

// DomainValidateAnalyzer enforces that every exported persisted domain entity
// struct in control-plane/internal/api/domain implements a Validate(...) error
// method, and offers a machine-applicable -fix stub when missing.
var DomainValidateAnalyzer = &analysis.Analyzer{
	Name: "domainvalidate",
	Doc:  "enforces that exported persisted domain entities implement Validate(...) error with -fix stub",
	Run:  runDomainValidate,
}

var nonEntityDomainNames = map[string]bool{
	"Error":     true,
	"Principal": true,
}

var nonEntityDomainSuffixes = []string{
	"Claims",
	"Config",
	"Evaluation",
	"Filter",
	"Input",
	"Options",
	"Output",
	"Params",
	"Request",
	"Response",
	"Result",
	"Review",
	"Summary",
}

func runDomainValidate(pass *analysis.Pass) (any, error) {
	pkgPath := pass.Pkg.Path()
	if pkgPath != "domain" && !strings.HasSuffix(pkgPath, "/internal/api/domain") {
		return nil, nil
	}

	for _, file := range pass.Files {
		if isTestFile(pass, file.Pos()) {
			continue
		}
		for _, decl := range file.Decls {
			gd, ok := decl.(*ast.GenDecl)
			if !ok || gd.Tok != token.TYPE {
				continue
			}
			for _, spec := range gd.Specs {
				ts, ok := spec.(*ast.TypeSpec)
				if !ok || !ts.Name.IsExported() {
					continue
				}
				if _, isStruct := ts.Type.(*ast.StructType); !isStruct {
					continue
				}
				if isNonEntityDomainType(ts.Name.Name) {
					continue
				}
				obj, ok := pass.TypesInfo.Defs[ts.Name].(*types.TypeName)
				if !ok {
					continue
				}
				if hasValidateReturningError(obj.Type()) {
					continue
				}

				insertPos := gd.End()
				stub := fmt.Sprintf(
					"\n\n// Validate enforces fail-closed invariants on a %s.\nfunc (v %s) Validate() error {\n\treturn NewError(ErrCodeValidation, %q)\n}",
					ts.Name.Name,
					ts.Name.Name,
					ts.Name.Name+".Validate is not implemented",
				)
				pass.Report(analysis.Diagnostic{
					Pos: ts.Name.Pos(),
					End: ts.Name.End(),
					Message: fmt.Sprintf(
						"domain entity %s must implement Validate() error (see docs/go-architecture-conventions.md and PRODUCT.md Invariant #3)",
						ts.Name.Name,
					),
					SuggestedFixes: []analysis.SuggestedFix{{
						Message: fmt.Sprintf("add Validate() error stub for %s", ts.Name.Name),
						TextEdits: []analysis.TextEdit{{
							Pos:     insertPos,
							End:     insertPos,
							NewText: []byte(stub),
						}},
					}},
				})
			}
		}
	}
	return nil, nil
}

func isNonEntityDomainType(name string) bool {
	if nonEntityDomainNames[name] {
		return true
	}
	for _, suffix := range nonEntityDomainSuffixes {
		if strings.HasSuffix(name, suffix) {
			return true
		}
	}
	return false
}

func hasValidateReturningError(t types.Type) bool {
	for _, candidate := range []types.Type{t, types.NewPointer(t)} {
		mset := types.NewMethodSet(candidate)
		for sel := range mset.Methods() {
			if sel.Obj().Name() != "Validate" {
				continue
			}
			sig, ok := sel.Type().(*types.Signature)
			if !ok || sig.Results().Len() == 0 {
				continue
			}
			last := sig.Results().At(sig.Results().Len() - 1).Type()
			if last.String() == "error" {
				return true
			}
		}
	}
	return false
}
