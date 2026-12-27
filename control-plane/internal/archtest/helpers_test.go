package archtest_test

import (
	"go/ast"
	"go/constant"
	"go/token"
	"go/types"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"

	"golang.org/x/tools/go/packages"
)

// pkgExprIndex holds resolved go/types + AST declarations for a package so
// architecture tests can resolve local middleware variables, closures, and
// helper functions without untyped identifier string heuristics.
type pkgExprIndex struct {
	pkg         *packages.Package
	info        *types.Info
	funcDecls   map[*types.Func]*ast.FuncDecl
	varBindings map[*types.Var][]ast.Expr
}

func newPkgExprIndex(pkg *packages.Package) *pkgExprIndex {
	idx := &pkgExprIndex{
		pkg:         pkg,
		info:        pkg.TypesInfo,
		funcDecls:   indexFuncDecls(pkg),
		varBindings: make(map[*types.Var][]ast.Expr),
	}
	for _, file := range pkg.Syntax {
		ast.Inspect(file, func(n ast.Node) bool {
			switch node := n.(type) {
			case *ast.AssignStmt:
				if len(node.Lhs) != len(node.Rhs) {
					return true
				}
				for i, lhs := range node.Lhs {
					ident, ok := lhs.(*ast.Ident)
					if !ok || ident.Name == "_" {
						continue
					}
					if v := resolvedVar(pkg.TypesInfo, ident); v != nil {
						idx.varBindings[v] = append(idx.varBindings[v], node.Rhs[i])
					}
				}
			case *ast.ValueSpec:
				if len(node.Names) != len(node.Values) {
					return true
				}
				for i, name := range node.Names {
					if name.Name == "_" {
						continue
					}
					if v := resolvedVar(pkg.TypesInfo, name); v != nil {
						idx.varBindings[v] = append(idx.varBindings[v], node.Values[i])
					}
				}
			}
			return true
		})
	}
	return idx
}

func resolvedVar(info *types.Info, ident *ast.Ident) *types.Var {
	if obj, ok := info.Defs[ident].(*types.Var); ok {
		return obj
	}
	if obj, ok := info.Uses[ident].(*types.Var); ok {
		return obj
	}
	return nil
}

func indexFuncDecls(pkg *packages.Package) map[*types.Func]*ast.FuncDecl {
	out := make(map[*types.Func]*ast.FuncDecl)
	for _, file := range pkg.Syntax {
		for _, decl := range file.Decls {
			fd, ok := decl.(*ast.FuncDecl)
			if !ok {
				continue
			}
			if fn, ok := pkg.TypesInfo.Defs[fd.Name].(*types.Func); ok {
				out[fn] = fd
			}
		}
	}
	return out
}

// blockingAuthMethods are the *Authenticator middleware methods that actually
// reject unauthenticated requests (fail-closed 401/403). Non-blocking
// Authenticate and CSRF-only RequireOrigin/RequireCSRF are intentionally
// excluded.
var blockingAuthMethods = map[string]struct{}{
	"Protect":              {},
	"RequireAuthenticated": {},
	"RequireRole":          {},
	"RequireOperator":      {},
	"RequirePlanner":       {},
	"RequireApprover":      {},
	"RequireTenantContext": {},
}

func authenticatorMethodName(info *types.Info, expr ast.Expr) (string, bool) {
	sel, ok := expr.(*ast.SelectorExpr)
	if !ok {
		return "", false
	}
	selection := info.Selections[sel]
	if selection == nil {
		return "", false
	}
	fn, ok := selection.Obj().(*types.Func)
	if !ok || fn.Pkg() == nil || fn.Pkg().Path() != apiHTTPPkgPath {
		return "", false
	}
	named, ok := declaredRecvNamed(fn)
	if !ok || named.Obj().Pkg() == nil || named.Obj().Pkg().Path() != apiHTTPPkgPath || named.Obj().Name() != "Authenticator" {
		return "", false
	}
	return fn.Name(), true
}

func isAPIHTTPChainCall(info *types.Info, call *ast.CallExpr) bool {
	switch fun := call.Fun.(type) {
	case *ast.Ident:
		fn, ok := info.Uses[fun].(*types.Func)
		return ok && fn.Pkg() != nil && fn.Pkg().Path() == apiHTTPPkgPath && fn.Name() == "Chain"
	case *ast.SelectorExpr:
		fn, ok := info.Uses[fun.Sel].(*types.Func)
		return ok && fn.Pkg() != nil && fn.Pkg().Path() == apiHTTPPkgPath && fn.Name() == "Chain"
	default:
		return false
	}
}

func isHTTPHandlerFuncConversion(info *types.Info, call *ast.CallExpr) bool {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	obj := info.Uses[sel.Sel]
	if obj == nil || obj.Pkg() == nil || obj.Pkg().Path() != "net/http" {
		return false
	}
	return obj.Name() == "HandlerFunc"
}

// exprHasBlockingAuth resolves expr using go/types + AST (including local
// variables, curried middleware variables, closures, and helper functions) and
// reports whether every non-fail-closed execution path wraps the handler in a
// blocking *Authenticator middleware.
func exprHasBlockingAuth(
	idx *pkgExprIndex,
	expr ast.Expr,
	env map[*types.Var]ast.Expr,
	visited map[types.Object]bool,
) bool {
	expr = unwrapParens(expr)
	if expr == nil {
		return false
	}
	// Never descend into an uncalled inline func literal; auth must wrap the
	// handler expression itself, not live in one branch of a closure.
	if _, isFuncLit := expr.(*ast.FuncLit); isFuncLit {
		return false
	}

	switch node := expr.(type) {
	case *ast.SelectorExpr:
		if method, ok := authenticatorMethodName(idx.info, node); ok {
			_, isBlocking := blockingAuthMethods[method]
			return isBlocking
		}
		return false

	case *ast.Ident:
		v, ok := idx.info.Uses[node].(*types.Var)
		if !ok {
			return false
		}
		if bound, ok := env[v]; ok {
			return exprHasBlockingAuth(idx, bound, env, visited)
		}
		if visited[v] {
			return false
		}
		bindings := idx.varBindings[v]
		if len(bindings) == 0 {
			return false
		}
		nextVisited := cloneVisited(visited)
		nextVisited[v] = true
		for _, b := range bindings {
			if !exprHasBlockingAuth(idx, b, env, nextVisited) {
				return false
			}
		}
		return true

	case *ast.CallExpr:
		// 1. Direct blocking *Authenticator method call: auth.Protect(...),
		// auth.RequireOperator(...), auth.RequireApprover(mfa), etc.
		if method, ok := authenticatorMethodName(idx.info, node.Fun); ok {
			if _, isBlocking := blockingAuthMethods[method]; isBlocking {
				return true
			}
			// Non-blocking Authenticate does NOT provide auth; CSRF wrappers
			// (RequireOrigin, RequireCSRF) wrap an inner handler that may carry auth.
			if (method == "RequireOrigin" || method == "RequireCSRF") && len(node.Args) > 0 {
				return exprHasBlockingAuth(idx, node.Args[0], env, visited)
			}
			return false
		}

		// 2. api/http.Chain(h, mws...) satisfies auth if any middleware or h does.
		if isAPIHTTPChainCall(idx.info, node) {
			for _, arg := range node.Args {
				if exprHasBlockingAuth(idx, arg, env, visited) {
					return true
				}
			}
			return false
		}

		// 3. http.HandlerFunc(inner) passes through to inner.
		if isHTTPHandlerFuncConversion(idx.info, node) && len(node.Args) == 1 {
			return exprHasBlockingAuth(idx, node.Args[0], env, visited)
		}

		// 4. Curried middleware call like auth.RequireApprover(mfa)(h) or
		// overrideRole(h): check if the callee expression itself resolves to a
		// blocking middleware.
		if exprHasBlockingAuth(idx, node.Fun, env, visited) {
			return true
		}

		// 5. Local wrapper closure or helper function call like protect(h, ...),
		// requireRead(h), requireMutation(h): resolve its body and verify every
		// return path either wraps with blocking auth or returns a self-contained
		// fail-closed rejection literal that never references any handler param.
		if wrapperReturnsSatisfy(idx, node, env, visited, exprHasBlockingAuth) {
			return true
		}

		return false
	}
	return false
}

// exprHasCSRFWrapper resolves expr using go/types + AST (with parameter
// substitution for closures/helpers such as protect(..., requireCSRF, ...))
// and reports whether every non-fail-closed path enforces CSRF origin
// validation via RequireOrigin, RequireCSRF, or Protect(..., RequireCSRF: true).
func exprHasCSRFWrapper(
	idx *pkgExprIndex,
	expr ast.Expr,
	env map[*types.Var]ast.Expr,
	visited map[types.Object]bool,
) bool {
	expr = unwrapParens(expr)
	if expr == nil {
		return false
	}
	if _, isFuncLit := expr.(*ast.FuncLit); isFuncLit {
		return false
	}

	switch node := expr.(type) {
	case *ast.SelectorExpr:
		if method, ok := authenticatorMethodName(idx.info, node); ok {
			return method == "RequireOrigin" || method == "RequireCSRF"
		}
		return false

	case *ast.Ident:
		v, ok := idx.info.Uses[node].(*types.Var)
		if !ok {
			return false
		}
		if bound, ok := env[v]; ok {
			return exprHasCSRFWrapper(idx, bound, env, visited)
		}
		if visited[v] {
			return false
		}
		bindings := idx.varBindings[v]
		if len(bindings) == 0 {
			return false
		}
		nextVisited := cloneVisited(visited)
		nextVisited[v] = true
		for _, b := range bindings {
			if !exprHasCSRFWrapper(idx, b, env, nextVisited) {
				return false
			}
		}
		return true

	case *ast.CallExpr:
		if method, ok := authenticatorMethodName(idx.info, node.Fun); ok {
			switch method {
			case "RequireOrigin", "RequireCSRF":
				return true
			case "Protect":
				if len(node.Args) >= 2 && protectOptsRequireCSRF(idx.info, node.Args[1], env) {
					return true
				}
				if len(node.Args) >= 1 {
					return exprHasCSRFWrapper(idx, node.Args[0], env, visited)
				}
				return false
			default:
				// Auth wrappers like RequireOperator(inner) may wrap a CSRF wrapper.
				if len(node.Args) > 0 {
					return exprHasCSRFWrapper(idx, node.Args[0], env, visited)
				}
				return false
			}
		}

		if isAPIHTTPChainCall(idx.info, node) {
			for _, arg := range node.Args {
				if exprHasCSRFWrapper(idx, arg, env, visited) {
					return true
				}
			}
			return false
		}

		if isHTTPHandlerFuncConversion(idx.info, node) && len(node.Args) == 1 {
			return exprHasCSRFWrapper(idx, node.Args[0], env, visited)
		}

		if exprHasCSRFWrapper(idx, node.Fun, env, visited) {
			return true
		}

		if wrapperReturnsSatisfy(idx, node, env, visited, exprHasCSRFWrapper) {
			return true
		}

		// Curried call like auth.RequireApprover(mfa)(auth.RequireOrigin(h)):
		// check wrapped handler argument as well.
		if _, isCallFun := unwrapParens(node.Fun).(*ast.CallExpr); isCallFun && len(node.Args) == 1 {
			return exprHasCSRFWrapper(idx, node.Args[0], env, visited)
		}

		return false
	}
	return false
}

func protectOptsRequireCSRF(info *types.Info, optsExpr ast.Expr, env map[*types.Var]ast.Expr) bool {
	lit, ok := unwrapParens(optsExpr).(*ast.CompositeLit)
	if !ok {
		return false
	}
	for _, elt := range lit.Elts {
		kv, ok := elt.(*ast.KeyValueExpr)
		if !ok {
			continue
		}
		key, ok := kv.Key.(*ast.Ident)
		if !ok || key.Name != "RequireCSRF" {
			continue
		}
		val := resolveEnvExpr(info, kv.Value, env)
		return evalBoolConstantTrue(info, val)
	}
	return false
}

func resolveEnvExpr(info *types.Info, expr ast.Expr, env map[*types.Var]ast.Expr) ast.Expr {
	expr = unwrapParens(expr)
	if ident, ok := expr.(*ast.Ident); ok {
		if v, ok := info.Uses[ident].(*types.Var); ok {
			if bound, ok := env[v]; ok {
				return unwrapParens(bound)
			}
		}
	}
	return expr
}

type exprPredicate func(idx *pkgExprIndex, expr ast.Expr, env map[*types.Var]ast.Expr, visited map[types.Object]bool) bool

// wrapperReturnsSatisfy resolves a call to a local closure variable or package
// helper function and verifies that:
//  1. Every binding / function body has at least one return statement.
//  2. At least one return statement satisfies pred.
//  3. Every remaining return statement is a self-contained fail-closed
//     rejection literal (http.HandlerFunc(func(...) { ... })) that never
//     references any handler-typed parameter, directly or via local variable
//     aliases.
func wrapperReturnsSatisfy(
	idx *pkgExprIndex,
	call *ast.CallExpr,
	env map[*types.Var]ast.Expr,
	visited map[types.Object]bool,
	pred exprPredicate,
) bool {
	fun := unwrapParens(call.Fun)
	switch f := fun.(type) {
	case *ast.Ident:
		switch obj := idx.info.Uses[f].(type) {
		case *types.Var:
			if visited[obj] {
				return false
			}
			bindings := idx.varBindings[obj]
			if len(bindings) == 0 {
				return false
			}
			nextVisited := cloneVisited(visited)
			nextVisited[obj] = true
			for _, b := range bindings {
				fl, ok := unwrapParens(b).(*ast.FuncLit)
				if !ok {
					return false
				}
				if !funcBodyReturnsSatisfy(idx, fl.Type, fl.Body, call.Args, env, nextVisited, pred) {
					return false
				}
			}
			return true

		case *types.Func:
			if obj.Pkg() == nil || obj.Pkg().Path() != apiHTTPPkgPath || visited[obj] {
				return false
			}
			decl := idx.funcDecls[obj]
			if decl == nil || decl.Body == nil {
				return false
			}
			nextVisited := cloneVisited(visited)
			nextVisited[obj] = true
			return funcBodyReturnsSatisfy(idx, decl.Type, decl.Body, call.Args, env, nextVisited, pred)
		}

	case *ast.SelectorExpr:
		if sel := idx.info.Selections[f]; sel != nil {
			if fn, ok := sel.Obj().(*types.Func); ok && fn.Pkg() != nil && fn.Pkg().Path() == apiHTTPPkgPath && !visited[fn] {
				decl := idx.funcDecls[fn]
				if decl == nil || decl.Body == nil {
					return false
				}
				nextVisited := cloneVisited(visited)
				nextVisited[fn] = true
				return funcBodyReturnsSatisfy(idx, decl.Type, decl.Body, call.Args, env, nextVisited, pred)
			}
		}
	}
	return false
}

func funcBodyReturnsSatisfy(
	idx *pkgExprIndex,
	ft *ast.FuncType,
	body *ast.BlockStmt,
	args []ast.Expr,
	parentEnv map[*types.Var]ast.Expr,
	visited map[types.Object]bool,
	pred exprPredicate,
) bool {
	if ft == nil || body == nil {
		return false
	}
	childEnv := make(map[*types.Var]ast.Expr, len(parentEnv)+len(args))
	maps.Copy(childEnv, parentEnv)
	handlerParams := make(map[*types.Var]bool)
	paramIdx := 0
	if ft.Params != nil {
		for _, field := range ft.Params.List {
			for _, name := range field.Names {
				if v, ok := idx.info.Defs[name].(*types.Var); ok {
					if paramIdx < len(args) {
						childEnv[v] = resolveEnvExpr(idx.info, args[paramIdx], parentEnv)
					}
					if isHTTPHandlerParamType(v.Type()) {
						handlerParams[v] = true
					}
				}
				paramIdx++
			}
			if len(field.Names) == 0 {
				paramIdx++
			}
		}
	}

	returns := collectTopLevelReturns(body)
	if len(returns) == 0 {
		return false
	}
	matchedAny := false
	for _, ret := range returns {
		if len(ret.Results) != 1 {
			return false
		}
		resExpr := ret.Results[0]
		if pred(idx, resExpr, childEnv, visited) {
			matchedAny = true
			continue
		}
		// Only allow a self-contained fail-closed rejection literal of the form
		// `http.HandlerFunc(func(...) { ... })` that never references any
		// handler-typed parameter (even through local variable aliases).
		if !isSelfContainedFailClosedHandlerLiteral(idx, resExpr, handlerParams) {
			return false
		}
	}
	return matchedAny
}

func isSelfContainedFailClosedHandlerLiteral(idx *pkgExprIndex, expr ast.Expr, handlerParams map[*types.Var]bool) bool {
	call, ok := unwrapParens(expr).(*ast.CallExpr)
	if !ok || !isHTTPHandlerFuncConversion(idx.info, call) || len(call.Args) != 1 {
		return false
	}
	fl, ok := unwrapParens(call.Args[0]).(*ast.FuncLit)
	if !ok || fl.Body == nil {
		return false
	}
	return !exprReferencesAnyVar(idx, fl.Body, handlerParams)
}

func collectTopLevelReturns(body *ast.BlockStmt) []*ast.ReturnStmt {
	var returns []*ast.ReturnStmt
	ast.Inspect(body, func(n ast.Node) bool {
		if n == nil {
			return false
		}
		if _, isFuncLit := n.(*ast.FuncLit); isFuncLit {
			return false
		}
		if ret, ok := n.(*ast.ReturnStmt); ok {
			returns = append(returns, ret)
			return false
		}
		return true
	})
	return returns
}

func isHTTPHandlerParamType(t types.Type) bool {
	if t == nil {
		return false
	}
	for _, cand := range []types.Type{t, t.Underlying()} {
		if cand == nil {
			continue
		}
		s := cand.String()
		if strings.HasSuffix(s, "net/http.Handler") ||
			strings.HasSuffix(s, "net/http.HandlerFunc") ||
			strings.Contains(s, "func(net/http.ResponseWriter, *net/http.Request)") {
			return true
		}
		if sig, ok := cand.(*types.Signature); ok && sig.Params().Len() == 2 && sig.Results().Len() == 0 {
			p0 := sig.Params().At(0).Type().String()
			p1 := sig.Params().At(1).Type().String()
			if strings.HasSuffix(p0, "net/http.ResponseWriter") && strings.HasSuffix(p1, "*net/http.Request") {
				return true
			}
		}
		if iface, ok := cand.(*types.Interface); ok {
			for m := range iface.Methods() {
				if m.Name() == "ServeHTTP" {
					return true
				}
			}
		}
	}
	return false
}

// exprReferencesAnyVar reports whether node references any variable in vars
// directly OR transitively through local variable bindings (e.g. unwrapped := fn).
func exprReferencesAnyVar(idx *pkgExprIndex, node ast.Node, vars map[*types.Var]bool) bool {
	if len(vars) == 0 {
		return true
	}
	visited := make(map[*types.Var]bool)
	var walk func(ast.Node) bool
	walk = func(root ast.Node) bool {
		found := false
		ast.Inspect(root, func(n ast.Node) bool {
			if found {
				return false
			}
			ident, ok := n.(*ast.Ident)
			if !ok {
				return true
			}
			v, ok := idx.info.Uses[ident].(*types.Var)
			if !ok {
				return true
			}
			if vars[v] {
				found = true
				return false
			}
			if !visited[v] {
				visited[v] = true
				for _, b := range idx.varBindings[v] {
					if walk(b) {
						found = true
						return false
					}
				}
			}
			return true
		})
		return found
	}
	return walk(node)
}

// handlerCallsInternalCSRF walks the call graph within api/http starting from
// handlerExpr (including inline closures and local handler vars like wsPost)
// and reports whether it transitively invokes (*Authenticator).RequireOrigin,
// (*Authenticator).RequireCSRF, or (*Authenticator).checkOrigin.
func handlerCallsInternalCSRF(idx *pkgExprIndex, handlerExpr ast.Expr) bool {
	visited := make(map[types.Object]bool)
	var walkNode func(ast.Node) bool
	walkNode = func(root ast.Node) bool {
		found := false
		ast.Inspect(root, func(n ast.Node) bool {
			if found {
				return false
			}
			switch node := n.(type) {
			case *ast.SelectorExpr:
				if method, ok := authenticatorMethodName(idx.info, node); ok {
					if method == "RequireOrigin" || method == "RequireCSRF" || method == "checkOrigin" {
						found = true
						return false
					}
				}
				if sel := idx.info.Selections[node]; sel != nil {
					if fn, ok := sel.Obj().(*types.Func); ok && fn.Pkg() != nil && fn.Pkg().Path() == apiHTTPPkgPath && !visited[fn] {
						visited[fn] = true
						if decl := idx.funcDecls[fn]; decl != nil && decl.Body != nil {
							if walkNode(decl.Body) {
								found = true
								return false
							}
						}
					}
				}
			case *ast.Ident:
				switch obj := idx.info.Uses[node].(type) {
				case *types.Func:
					if obj.Pkg() != nil && obj.Pkg().Path() == apiHTTPPkgPath && !visited[obj] {
						visited[obj] = true
						if decl := idx.funcDecls[obj]; decl != nil && decl.Body != nil {
							if walkNode(decl.Body) {
								found = true
								return false
							}
						}
					}
				case *types.Var:
					if !visited[obj] {
						visited[obj] = true
						for _, b := range idx.varBindings[obj] {
							if walkNode(b) {
								found = true
								return false
							}
						}
					}
				}
			}
			return true
		})
		return found
	}
	return walkNode(handlerExpr)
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

func cloneVisited(in map[types.Object]bool) map[types.Object]bool {
	out := make(map[types.Object]bool, len(in)+1)
	maps.Copy(out, in)
	return out
}

// typedRouterRegistration represents a resolved call to (*TypedRouter).HandleTenant,
// HandleTenantFunc, HandlePublic, or HandlePublicFunc in control-plane/internal/api/http.
type typedRouterRegistration struct {
	isTenant    bool
	method      string
	patternExpr ast.Expr
	policyExpr  ast.Expr // RouteSecurity for HandleTenant*; justification string for HandlePublic*
	handlerExpr ast.Expr
}

// resolveTypedRouterCall matches calls to (*apihttp.TypedRouter).HandleTenant,
// HandleTenantFunc, HandlePublic, and HandlePublicFunc using go/types
// resolution against the method's declared receiver type (catching type
// aliases, embedded *TypedRouter wrappers, and method-expression calls).
func resolveTypedRouterCall(info *types.Info, call *ast.CallExpr) (typedRouterRegistration, bool) {
	sel, ok := unwrapParens(call.Fun).(*ast.SelectorExpr)
	if !ok {
		return typedRouterRegistration{}, false
	}
	selection := info.Selections[sel]
	if selection == nil {
		return typedRouterRegistration{}, false
	}
	fn, ok := selection.Obj().(*types.Func)
	if !ok || fn.Pkg() == nil || fn.Pkg().Path() != apiHTTPPkgPath {
		return typedRouterRegistration{}, false
	}
	named, ok := declaredRecvNamed(fn)
	if !ok || named.Obj().Pkg() == nil || named.Obj().Pkg().Path() != apiHTTPPkgPath || named.Obj().Name() != "TypedRouter" {
		return typedRouterRegistration{}, false
	}
	argOffset := 0
	if selection.Kind() == types.MethodExpr {
		argOffset = 1
	}
	if len(call.Args) != argOffset+3 {
		return typedRouterRegistration{}, false
	}
	switch fn.Name() {
	case "HandleTenant", "HandleTenantFunc":
		return typedRouterRegistration{
			isTenant:    true,
			method:      fn.Name(),
			patternExpr: call.Args[argOffset],
			policyExpr:  call.Args[argOffset+1],
			handlerExpr: call.Args[argOffset+2],
		}, true
	case "HandlePublic", "HandlePublicFunc":
		return typedRouterRegistration{
			isTenant:    false,
			method:      fn.Name(),
			patternExpr: call.Args[argOffset],
			policyExpr:  call.Args[argOffset+1],
			handlerExpr: call.Args[argOffset+2],
		}, true
	default:
		return typedRouterRegistration{}, false
	}
}

// routeSecurityBoolFieldIsFalse reports whether expr is a keyed RouteSecurity
// composite literal in which fieldName is either omitted (zero-value false) or
// explicitly set to constant false. Non-literal expressions, positional
// literals, and non-constant bool expressions fail closed (return false).
func routeSecurityBoolFieldIsFalse(info *types.Info, expr ast.Expr, fieldName string) bool {
	lit, ok := unwrapParens(expr).(*ast.CompositeLit)
	if !ok {
		return false
	}
	named, ok := namedStructType(info.TypeOf(lit))
	if !ok || named.Obj().Pkg() == nil || named.Obj().Pkg().Path() != apiHTTPPkgPath || named.Obj().Name() != "RouteSecurity" {
		return false
	}
	for _, elt := range lit.Elts {
		kv, ok := elt.(*ast.KeyValueExpr)
		if !ok {
			// Positional RouteSecurity literals are rejected fail-closed so
			// security bypass flags can never be smuggled positionally.
			return false
		}
		key, ok := kv.Key.(*ast.Ident)
		if !ok || key.Name != fieldName {
			continue
		}
		tv, ok := info.Types[kv.Value]
		if !ok || tv.Value == nil || tv.Value.Kind() != constant.Bool {
			return false
		}
		return !constant.BoolVal(tv.Value)
	}
	return true
}

// routeSecurityEnforcesDefaultCSRF reports whether a RouteSecurity expression
// passed to HandleTenant / HandleTenantFunc statically guarantees that
// CSRFExempt is false.
func routeSecurityEnforcesDefaultCSRF(info *types.Info, expr ast.Expr) bool {
	return routeSecurityBoolFieldIsFalse(info, expr, "CSRFExempt")
}

// routeSecurityEnforcesTenantContext reports whether a RouteSecurity expression
// passed to HandleTenant / HandleTenantFunc statically guarantees that
// SkipTenantContext is false.
func routeSecurityEnforcesTenantContext(info *types.Info, expr ast.Expr) bool {
	return routeSecurityBoolFieldIsFalse(info, expr, "SkipTenantContext")
}

// enclosingTypedRouterMethod returns the method name when decl is a method
// declared on apihttp.TypedRouter (or *apihttp.TypedRouter).
func enclosingTypedRouterMethod(info *types.Info, decl ast.Decl) (string, bool) {
	fd, ok := decl.(*ast.FuncDecl)
	if !ok || fd.Name == nil {
		return "", false
	}
	fn, ok := info.Defs[fd.Name].(*types.Func)
	if !ok {
		return "", false
	}
	named, ok := declaredRecvNamed(fn)
	if !ok || named.Obj().Pkg() == nil || named.Obj().Pkg().Path() != apiHTTPPkgPath || named.Obj().Name() != "TypedRouter" {
		return "", false
	}
	return fd.Name.Name, true
}

// verifyTypedRouterImplementation mechanically verifies via go/types + AST
// that (*TypedRouter).HandleTenant in control-plane/internal/api/http genuinely
// wraps handlers in blocking *Authenticator middleware (Protect and
// RequireAuthenticated) and CSRF middleware (RequireCSRF) on every execution
// path into r.mux.Handle.
func verifyTypedRouterImplementation(idx *pkgExprIndex) []string {
	var handleTenantFn *types.Func
	for fn := range idx.funcDecls {
		if fn.Name() != "HandleTenant" {
			continue
		}
		if named, ok := declaredRecvNamed(fn); ok && named.Obj().Name() == "TypedRouter" {
			handleTenantFn = fn
			break
		}
	}
	if handleTenantFn == nil {
		return []string{"(*TypedRouter).HandleTenant method not found in internal/api/http"}
	}
	decl := idx.funcDecls[handleTenantFn]
	if decl == nil || decl.Body == nil {
		return []string{"(*TypedRouter).HandleTenant has empty body"}
	}

	var violations []string
	muxHandleCalls := 0
	ast.Inspect(decl.Body, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		sm, ok := resolveServeMuxCall(idx.info, call)
		if !ok {
			return true
		}
		muxHandleCalls++
		if !exprHasBlockingAuth(idx, sm.handlerExpr, nil, nil) {
			violations = append(violations, "(*TypedRouter).HandleTenant registers handler on ServeMux without blocking *Authenticator middleware on all paths")
		}
		return true
	})
	if muxHandleCalls == 0 {
		violations = append(violations, "(*TypedRouter).HandleTenant does not register on ServeMux")
	}

	// Verify Protect and RequireCSRF are both referenced inside HandleTenant's call graph.
	callsProtect := false
	callsRequireCSRF := false
	var walkBody func(ast.Node, map[*types.Func]bool)
	walkBody = func(root ast.Node, visited map[*types.Func]bool) {
		ast.Inspect(root, func(n ast.Node) bool {
			sel, ok := n.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			if method, ok := authenticatorMethodName(idx.info, sel); ok {
				if method == "Protect" {
					callsProtect = true
				}
				if method == "RequireCSRF" || method == "RequireOrigin" {
					callsRequireCSRF = true
				}
			}
			if selection := idx.info.Selections[sel]; selection != nil {
				if callee, ok := selection.Obj().(*types.Func); ok &&
					callee.Pkg() != nil && callee.Pkg().Path() == apiHTTPPkgPath &&
					!visited[callee] {
					visited[callee] = true
					if d := idx.funcDecls[callee]; d != nil && d.Body != nil {
						walkBody(d.Body, visited)
					}
				}
			}
			return true
		})
	}
	walkBody(decl.Body, map[*types.Func]bool{handleTenantFn: true})
	if !callsProtect {
		violations = append(violations, "(*TypedRouter).HandleTenant must delegate default tenant-scoped routes to (*Authenticator).Protect")
	}
	if !callsRequireCSRF {
		violations = append(violations, "(*TypedRouter).HandleTenant must enforce (*Authenticator).RequireCSRF / RequireOrigin")
	}
	return violations
}

// serveMuxRegistration represents a resolved call to (*net/http.ServeMux).Handle,
// (*net/http.ServeMux).HandleFunc, net/http.Handle, or net/http.HandleFunc.
type serveMuxRegistration struct {
	patternExpr ast.Expr
	handlerExpr ast.Expr
}

// resolveServeMuxCall matches BOTH (*net/http.ServeMux).Handle/HandleFunc
// (including type aliases, embedded *http.ServeMux structs, and method
// expressions with receiver-first argument offset) AND package-level
// net/http.Handle/HandleFunc (http.DefaultServeMux).
func resolveServeMuxCall(info *types.Info, call *ast.CallExpr) (serveMuxRegistration, bool) {
	switch fun := unwrapParens(call.Fun).(type) {
	case *ast.SelectorExpr:
		if selection := info.Selections[fun]; selection != nil {
			fn, ok := selection.Obj().(*types.Func)
			if !ok || fn.Pkg() == nil || fn.Pkg().Path() != "net/http" {
				return serveMuxRegistration{}, false
			}
			if fn.Name() != "Handle" && fn.Name() != "HandleFunc" {
				return serveMuxRegistration{}, false
			}
			named, ok := declaredRecvNamed(fn)
			if !ok || named.Obj().Pkg() == nil || named.Obj().Pkg().Path() != "net/http" || named.Obj().Name() != "ServeMux" {
				return serveMuxRegistration{}, false
			}
			argOffset := 0
			if selection.Kind() == types.MethodExpr {
				argOffset = 1
			}
			if len(call.Args) < argOffset+2 {
				return serveMuxRegistration{}, false
			}
			return serveMuxRegistration{
				patternExpr: call.Args[argOffset],
				handlerExpr: call.Args[argOffset+1],
			}, true
		}
		// Package-level http.Handle / http.HandleFunc (DefaultServeMux).
		if fn, ok := info.Uses[fun.Sel].(*types.Func); ok && fn.Pkg() != nil && fn.Pkg().Path() == "net/http" {
			if (fn.Name() == "Handle" || fn.Name() == "HandleFunc") && len(call.Args) >= 2 {
				return serveMuxRegistration{
					patternExpr: call.Args[0],
					handlerExpr: call.Args[1],
				}, true
			}
		}
	case *ast.Ident:
		// Dot-imported Handle / HandleFunc from net/http.
		if fn, ok := info.Uses[fun].(*types.Func); ok && fn.Pkg() != nil && fn.Pkg().Path() == "net/http" {
			if (fn.Name() == "Handle" || fn.Name() == "HandleFunc") && len(call.Args) >= 2 {
				return serveMuxRegistration{
					patternExpr: call.Args[0],
					handlerExpr: call.Args[1],
				}, true
			}
		}
	}
	return serveMuxRegistration{}, false
}

// isServeMuxRegistration matches BOTH (*net/http.ServeMux).Handle/HandleFunc
// AND package-level net/http.Handle/HandleFunc (http.DefaultServeMux).
func isServeMuxRegistration(info *types.Info, call *ast.CallExpr) bool {
	_, ok := resolveServeMuxCall(info, call)
	return ok
}

// isMutatingHTTPPattern reports whether a Go 1.22+ ServeMux pattern can match
// state-changing HTTP methods. Methodless patterns (e.g. "/api/v1/foo") match
// ALL methods (including POST/PUT/PATCH/DELETE) and therefore return true
// fail-closed; only explicit GET, HEAD, and OPTIONS patterns return false.
func isMutatingHTTPPattern(pattern string) bool {
	fields := strings.Fields(pattern)
	if len(fields) < 2 {
		return true
	}
	switch strings.ToUpper(fields[0]) {
	case "GET", "HEAD", "OPTIONS":
		return false
	default:
		return true
	}
}

func evalStringConstant(info *types.Info, expr ast.Expr) (string, bool) {
	tv, ok := info.Types[expr]
	if !ok || tv.Value == nil || tv.Value.Kind() != constant.String {
		return "", false
	}
	return constant.StringVal(tv.Value), true
}

func evalBoolConstantTrue(info *types.Info, expr ast.Expr) bool {
	tv, ok := info.Types[expr]
	if !ok || tv.Value == nil || tv.Value.Kind() != constant.Bool {
		return false
	}
	return constant.BoolVal(tv.Value)
}

func isBoolType(t types.Type) bool {
	basic, ok := t.Underlying().(*types.Basic)
	return ok && basic.Kind() == types.Bool
}

func resolvedPackageFunc(info *types.Info, call *ast.CallExpr) (string, bool) {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return "", false
	}
	fn, ok := info.Uses[sel.Sel].(*types.Func)
	if !ok || fn.Pkg() == nil {
		return "", false
	}
	return fn.Pkg().Path() + "." + fn.Name(), true
}

func declaredRecvNamed(fn *types.Func) (*types.Named, bool) {
	if fn == nil {
		return nil, false
	}
	sig, ok := fn.Type().(*types.Signature)
	if !ok || sig.Recv() == nil {
		return nil, false
	}
	return namedStructType(sig.Recv().Type())
}

func namedStructType(t types.Type) (*types.Named, bool) {
	if t == nil {
		return nil, false
	}
	t = types.Unalias(t)
	if ptr, ok := t.(*types.Pointer); ok {
		t = types.Unalias(ptr.Elem())
	}
	named, ok := t.(*types.Named)
	return named, ok
}

func referencesFieldNamed(node ast.Node, name string) bool {
	found := false
	ast.Inspect(node, func(n ast.Node) bool {
		if found {
			return false
		}
		if sel, ok := n.(*ast.SelectorExpr); ok && sel.Sel.Name == name {
			found = true
			return false
		}
		return true
	})
	return found
}

func hasKey(m map[string]struct{}, k string) bool {
	_, ok := m[k]
	return ok
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// repoMethodInfo describes one exported method on a *Repo struct in store/tenant.
type repoMethodInfo struct {
	key     string // e.g. "CatalogRepo.ListProviderRoutes"
	repo    string // e.g. "CatalogRepo"
	isWrite bool   // true if method invokes ExecContext OR Query*Context with SQL DML
}

// indexTenantRepoMethods dynamically discovers ALL *Repo struct types in
// store/tenant (or a synthetic tenant store package in unit tests) and
// classifies each exported method structurally as read vs write by inspecting
// whether it transitively invokes DBTX.ExecContext OR invokes
// QueryRowContext/QueryContext with DML SQL (INSERT INTO, UPDATE, DELETE FROM).
func indexTenantRepoMethods(tenantPkg *packages.Package) map[string]repoMethodInfo {
	idx := newPkgExprIndex(tenantPkg)
	decls := idx.funcDecls
	tenantPkgPath := tenantPkg.PkgPath

	repoTypes := make(map[string]bool)
	for _, name := range tenantPkg.Types.Scope().Names() {
		if !strings.HasSuffix(name, "Repo") {
			continue
		}
		obj := tenantPkg.Types.Scope().Lookup(name)
		tn, ok := obj.(*types.TypeName)
		if !ok {
			continue
		}
		if _, ok := tn.Type().Underlying().(*types.Struct); ok {
			repoTypes[name] = true
		}
	}

	var fnWrites func(fn *types.Func, visited map[*types.Func]bool) bool
	fnWrites = func(fn *types.Func, visited map[*types.Func]bool) bool {
		if visited[fn] {
			return false
		}
		visited[fn] = true
		decl := decls[fn]
		if decl == nil || decl.Body == nil {
			return false
		}
		writes := false
		ast.Inspect(decl.Body, func(n ast.Node) bool {
			if writes {
				return false
			}
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			selection := tenantPkg.TypesInfo.Selections[sel]
			if selection == nil {
				return true
			}
			callee, ok := selection.Obj().(*types.Func)
			if !ok {
				return true
			}
			switch callee.Name() {
			case "ExecContext":
				writes = true
				return false
			case "QueryRowContext", "QueryContext":
				if len(call.Args) >= 2 && sqlExprContainsDML(idx, call.Args[1], make(map[*types.Var]bool)) {
					writes = true
					return false
				}
			}
			if callee.Pkg() != nil && callee.Pkg().Path() == tenantPkgPath {
				if fnWrites(callee, visited) {
					writes = true
					return false
				}
			}
			return true
		})
		return writes
	}

	out := make(map[string]repoMethodInfo)
	for fn := range decls {
		if !fn.Exported() {
			continue
		}
		sig, ok := fn.Type().(*types.Signature)
		if !ok || sig.Recv() == nil {
			continue
		}
		named, ok := namedStructType(sig.Recv().Type())
		if !ok || !repoTypes[named.Obj().Name()] {
			continue
		}
		key := named.Obj().Name() + "." + fn.Name()
		out[key] = repoMethodInfo{
			key:     key,
			repo:    named.Obj().Name(),
			isWrite: fnWrites(fn, make(map[*types.Func]bool)),
		}
	}
	return out
}

// sqlExprContainsDML reports whether any string constant or literal reachable
// from a SQL query expression (including through local variables and helper
// wrappers such as r.rebind(query)) contains SQL DML (INSERT INTO, UPDATE,
// DELETE FROM).
func sqlExprContainsDML(idx *pkgExprIndex, expr ast.Expr, visited map[*types.Var]bool) bool {
	if expr == nil {
		return false
	}
	if s, ok := evalStringConstant(idx.info, expr); ok && sqlStringContainsDML(s) {
		return true
	}
	found := false
	ast.Inspect(expr, func(n ast.Node) bool {
		if found {
			return false
		}
		switch node := n.(type) {
		case *ast.BasicLit:
			if node.Kind == token.STRING {
				if unq, err := strconv.Unquote(node.Value); err == nil && sqlStringContainsDML(unq) {
					found = true
					return false
				}
			}
		case *ast.Ident:
			if v, ok := idx.info.Uses[node].(*types.Var); ok && !visited[v] {
				visited[v] = true
				for _, b := range idx.varBindings[v] {
					if sqlExprContainsDML(idx, b, visited) {
						found = true
						return false
					}
				}
			}
		}
		return true
	})
	return found
}

func sqlStringContainsDML(raw string) bool {
	// Collapse arbitrary whitespace/newlines to single spaces and uppercase so
	// multi-line raw string SQL like "INSERT\n\tINTO foo ... RETURNING id"
	// matches reliably.
	fields := strings.Fields(strings.ToUpper(raw))
	for i, tok := range fields {
		switch tok {
		case "INSERT":
			if i+1 < len(fields) && fields[i+1] == "INTO" {
				return true
			}
		case "DELETE":
			if i+1 < len(fields) && fields[i+1] == "FROM" {
				return true
			}
		case "UPDATE":
			// Distinguish SQL `UPDATE <table> SET ...` from column names or
			// `ON CONFLICT ... DO UPDATE` (both are writes anyway; ignore
			// `FOR UPDATE` row locking on SELECT).
			if i == 0 || fields[i-1] != "FOR" {
				if i+1 < len(fields) && fields[i+1] != "AT" {
					return true
				}
			}
		}
	}
	return false
}

// resolvedTenantRepoMethod returns "<RepoType>.<Method>" for any call targeting
// a discovered *Repo struct in tenantPkgPath.
func resolvedTenantRepoMethod(info *types.Info, call *ast.CallExpr, tenantPkgPath string, knownMethods map[string]repoMethodInfo) (string, bool) {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return "", false
	}
	selection := info.Selections[sel]
	if selection == nil {
		return "", false
	}
	fn, ok := selection.Obj().(*types.Func)
	if !ok || fn.Pkg() == nil || fn.Pkg().Path() != tenantPkgPath {
		return "", false
	}
	named, ok := namedStructType(selection.Recv())
	if !ok {
		return "", false
	}
	key := named.Obj().Name() + "." + fn.Name()
	if _, exists := knownMethods[key]; !exists {
		return "", false
	}
	return key, true
}

// buildInterfaceMethodImpls maps each interface method in module packages to
// all concrete *types.Func implementations in targetPkgs so multi-hop traversal
// can cross narrow DI interfaces (e.g., romcp.PlanningStateProvider,
// store/service interfaces).
func buildInterfaceMethodImpls(allPkgs []*packages.Package, targetPkgs []*packages.Package) map[*types.Func][]*types.Func {
	var concreteTypes []types.Type
	for _, pkg := range targetPkgs {
		if pkg == nil {
			continue
		}
		scope := pkg.Types.Scope()
		for _, name := range scope.Names() {
			tn, ok := scope.Lookup(name).(*types.TypeName)
			if !ok {
				continue
			}
			if _, isIface := tn.Type().Underlying().(*types.Interface); isIface {
				continue
			}
			concreteTypes = append(concreteTypes, tn.Type(), types.NewPointer(tn.Type()))
		}
	}

	impls := make(map[*types.Func][]*types.Func)
	for _, pkg := range allPkgs {
		if pkg == nil || !strings.HasPrefix(pkg.PkgPath, cpModulePath) {
			continue
		}
		scope := pkg.Types.Scope()
		for _, name := range scope.Names() {
			tn, ok := scope.Lookup(name).(*types.TypeName)
			if !ok {
				continue
			}
			iface, ok := tn.Type().Underlying().(*types.Interface)
			if !ok || iface.NumMethods() == 0 {
				continue
			}
			for _, ct := range concreteTypes {
				if !types.Implements(ct, iface) {
					continue
				}
				for m := range iface.Methods() {
					sel := types.NewMethodSet(ct).Lookup(m.Pkg(), m.Name())
					if sel == nil {
						continue
					}
					if implFn, ok := sel.Obj().(*types.Func); ok {
						if !slices.Contains(impls[m], implFn) {
							impls[m] = append(impls[m], implFn)
						}
					}
				}
			}
		}
	}
	return impls
}

// isDirectStoreTxCall reports whether call invokes .WithTx, .Read, or .System
// on a control-plane store or store runner interface (ignoring unrelated
// .Read calls such as crypto/rand.Read or io.Reader.Read).
func isDirectStoreTxCall(info *types.Info, call *ast.CallExpr) bool {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	name := sel.Sel.Name
	if name != "WithTx" && name != "Read" && name != "System" {
		return false
	}
	selection := info.Selections[sel]
	if selection == nil {
		return false
	}
	fn, ok := selection.Obj().(*types.Func)
	if !ok {
		return false
	}
	sig, ok := fn.Type().(*types.Signature)
	if !ok {
		return false
	}
	// Check if any parameter is a callback taking tenant.Repos or system.Repos.
	for param := range sig.Params().Variables() {
		cbSig, ok := param.Type().Underlying().(*types.Signature)
		if !ok || cbSig.Params().Len() != 1 {
			continue
		}
		argNamed, ok := namedStructType(cbSig.Params().At(0).Type())
		if !ok || argNamed.Obj().Pkg() == nil {
			continue
		}
		argPkg := argNamed.Obj().Pkg().Path()
		if (argPkg == tenantStorePath || argPkg == systemStorePath) && argNamed.Obj().Name() == "Repos" {
			return true
		}
	}
	return false
}
